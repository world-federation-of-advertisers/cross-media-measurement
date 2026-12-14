// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.api.client.http.HttpHeaders
import com.google.api.client.http.HttpResponseException
import com.google.cloud.ReadChannel
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KmsClient
import com.google.protobuf.Timestamp
import java.nio.ByteBuffer
import java.security.GeneralSecurityException
import java.time.LocalDate
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.InvalidInput
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

class ImpressionDeletionBatchStagerTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `plans a request from staged plaintext beyond the sizing guidance`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES)
      val storage: Storage = mock()
      val channel: ReadChannel = mock()
      val id = BlobId.of("input", "requests/sample/ids.csv", 1L)
      whenever(storage.reader(id, Storage.BlobSourceOption.generationMatch())).thenReturn(channel)
      val csv = ("reference_bucket\n" + "4000000000\n".repeat(1_600_000)).encodeToByteArray()
      val input = ByteBuffer.wrap(csv)
      whenever(channel.read(any<ByteBuffer>())).thenAnswer {
        if (!input.hasRemaining()) {
          -1
        } else {
          val target = it.getArgument<ByteBuffer>(0)
          val count = minOf(input.remaining(), target.remaining())
          target.put(csv, input.position(), count)
          input.position(input.position() + count)
          count
        }
      }
      fixture.readOverride =
        StagedImpressionScrubIdFile(storage, "input", "requests", mock(), "unused")::read

      val plan = fixture.stager.plan(fixture.deletion, 1)

      assertThat(fixture.manifests.getPlan()?.dispatch).isEqualTo(plan)
      assertThat(fixture.checked).isEmpty()
    }

  @Test
  fun `matching live and readable archived generations stage once for a retried batch`() =
    runBlocking<Unit> {
      val fixture = Fixture(PURGE_ARCHIVED_FILES)
      val stager = fixture.stager
      val plan = stager.plan(fixture.deletion, 1)

      assertThat(stager.stage(fixture.deletion, plan, 0, 1)).isTrue()
      assertThat(stager.stage(fixture.deletion, plan, 0, 2)).isTrue()

      assertThat(fixture.checked).containsExactly(3L to false, 2L to true)
    }

  @Test
  fun `delete archives mode does not read retired impression data`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES)
      val plan = fixture.stager.plan(fixture.deletion, 1)
      assertThat(fixture.stager.stage(fixture.deletion, plan, 0, 1)).isTrue()

      assertThat(fixture.checked).containsExactly(3L to false)
    }

  @Test
  fun `a transient input read retries but a missing exact generation rejects before planning`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES)
      val storage: Storage = mock()
      val id = BlobId.of("input", "requests/sample/ids.csv", 1L)
      whenever(storage.reader(id, Storage.BlobSourceOption.generationMatch()))
        .thenThrow(StorageException(503, "Temporary failure"))
        .thenThrow(StorageException(404, "Missing generation"))
      fixture.readOverride =
        StagedImpressionScrubIdFile(storage, "input", "requests", mock(), "unused")::read
      var recordedState = ImpressionDeletion.State.PREPARING
      val requests =
        object : ImpressionDeletionCoordinator.Requests {
          override suspend fun get(name: String): ImpressionDeletion =
            fixture.deletion.toBuilder().setState(recordedState).build()

          override suspend fun advance(
            current: ImpressionDeletion,
            state: ImpressionDeletion.State,
            workItemAttemptNumber: Int?,
          ): ImpressionDeletion {
            assertThat(current.state).isEqualTo(recordedState)
            assertThat(workItemAttemptNumber).isNull()
            recordedState = state
            return current.toBuilder().setState(state).build()
          }
        }
      val coordinator =
        ImpressionDeletionCoordinator(requests, { error("Unexpected dispatch") }, fixture.stager)
      val task = ImpressionDeletionTasks.plan(fixture.deletion.name)
      val transient = assertFailsWith<StorageException> { coordinator.run(task, 1) }
      assertThat(transient.code).isEqualTo(503)
      assertThat(recordedState).isEqualTo(ImpressionDeletion.State.PREPARING)
      val missing = assertFailsWith<InvalidInput> { coordinator.run(task, 2) }
      assertThat(missing).hasMessageThat().contains("staged ID file generation")
      assertThat(recordedState).isEqualTo(ImpressionDeletion.State.REJECTED)
      assertThat(fixture.manifests.getPlan()).isNull()
      assertThat(fixture.checked).isEmpty()
    }

  @Test
  fun `an archive-only deletion batch does not reread the ID list`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES, hasLive = false)
      val plan = fixture.stager.plan(fixture.deletion, 1)
      fixture.readOverride = { error("There are no readable generations in this batch") }

      assertThat(fixture.stager.stage(fixture.deletion, plan, 0, 1)).isTrue()
      assertThat(fixture.checked).isEmpty()
    }

  @Test
  fun `permanent preflight errors do not seal a plan`() =
    runBlocking<Unit> {
      val fixture = Fixture(PURGE_ARCHIVED_FILES)
      fixture.input = "wrong_header\nvalue\n"
      assertFailsWith<InvalidInput> { fixture.stager.plan(fixture.deletion, 1) }
      assertThat(fixture.manifests.getPlan()).isNull()
      assertThat(fixture.checked).isEmpty()
    }

  @Test
  fun `a match column cannot indirectly clear a protected identity column`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES)
      fixture.scrubConfiguration = overlappingIdentityConfig()
      val error = assertFailsWith<InvalidInput> { fixture.stager.plan(fixture.deletion, 1) }
      assertThat(error).hasMessageThat().contains("also used for protected impression data")
      assertThat(fixture.manifests.getPlan()).isNull()
      assertThat(fixture.checked).isEmpty()
    }

  @Test
  fun `a sealed plan rechecks the identity policy on both planning retry and staging`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES)
      val stager = fixture.stager
      val plan = stager.plan(fixture.deletion, 1)
      fixture.scrubConfiguration = overlappingIdentityConfig()

      val planningError =
        assertFailsWith<IllegalStateException> { stager.plan(fixture.deletion, 2) }
      assertThat(planningError).hasMessageThat().contains("also used for protected impression data")
      val stagingError =
        assertFailsWith<IllegalStateException> { stager.stage(fixture.deletion, plan, 0, 1) }
      assertThat(stagingError).hasMessageThat().contains("also used for protected impression data")
      assertThat(fixture.manifests.getPlan()?.dispatch).isEqualTo(plan)
      assertThat(fixture.checked).isEmpty()

      fixture.scrubConfiguration = null
      assertThat(stager.stage(fixture.deletion, plan, 0, 2)).isTrue()
      assertThat(fixture.checked).containsExactly(3L to false)
    }

  @Test
  fun `rank cleanup without provider rank storage is rejected before staging`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES, useInventoryWithoutRankStorage = true)
      val request = fixture.deletion.toBuilder().setPurgeRankMaps(true).build()
      val error = assertFailsWith<InvalidInput> { fixture.stager.plan(request, 1) }

      assertThat(error).hasMessageThat().contains("no rank map storage configured")
      assertThat(fixture.manifests.getPlan()).isNull()
      assertThat(fixture.checked).isEmpty()
    }

  @Test
  fun `temporary KMS errors leave an encrypted deletion retryable`() =
    runBlocking<Unit> {
      val failures =
        listOf(
          Triple(503, "UNAVAILABLE", "KMS unavailable"),
          Triple(400, "FAILED_PRECONDITION", "The key is disabled"),
          Triple(400, "INVALID_ARGUMENT", "The ciphertext failed the CRC32C checksum"),
        )
      for ((code, status, message) in failures) {
        val fixture = Fixture(DELETE_ARCHIVED_FILES)
        fixture.kmsFailure(code, status, message)

        val error =
          assertFailsWith<GeneralSecurityException> {
            fixture.stager.plan(fixture.encryptedRequest, 1)
          }
        val kmsError =
          generateSequence<Throwable>(error) { it.cause }
            .filterIsInstance<HttpResponseException>()
            .single()
        assertThat(kmsError.statusCode).isEqualTo(code)
        assertThat(fixture.manifests.getPlan()).isNull()
      }
    }

  @Test
  fun `invalid KMS ciphertext rejects the request before any files are staged`() =
    runBlocking<Unit> {
      val fixture = Fixture(DELETE_ARCHIVED_FILES)
      fixture.kmsFailure(400, "INVALID_ARGUMENT", "Decryption failed: the ciphertext is invalid.")

      assertFailsWith<InvalidInput> { fixture.stager.plan(fixture.encryptedRequest, 1) }
      assertThat(fixture.manifests.getPlan()).isNull()
      assertThat(fixture.checked).isEmpty()
    }

  private fun overlappingIdentityConfig(): ImpressionScrubConfiguration {
    val labelerConfig = temp.newFile()
    labelerConfig.writeText(
      """
      configs {
        data_provider: "dataProviders/sample"
        model_line_configs {
          key: "labeling"
          value {
            labeler_input_field_mapping {
              field_path: "event_id.id"
              scalar { column: "event_id" }
            }
            labeler_input_field_mapping {
              field_path: "profile_info.email_user_info.user_id"
              scalar { column: "bucket" }
            }
            labeler_input_field_mapping {
              field_path: "profile_info.phone_user_info.user_id"
              scalar { column: "shared" }
            }
          }
        }
        model_line_configs {
          key: "reporting"
          value {
            labeler_input_field_mapping {
              field_path: "event_id.id"
              scalar { column: "event_id" }
            }
            required_entity_key_field_mapping { key: "campaign" value: "shared" }
          }
        }
      }
      """
        .trimIndent()
    )
    val config = temp.newFile()
    config.writeText(
      "providers=sample\n" +
        "sample.event-id-columns=event_id\n" +
        "vid-labeling-config=${labelerConfig.path}\n"
    )
    return ImpressionScrubConfiguration.load(mock<Storage>(), config.path)
  }

  private class Fixture(
    action: ArchivedFilesAction,
    hasLive: Boolean = true,
    useInventoryWithoutRankStorage: Boolean = false,
  ) {
    val deletion =
      ImpressionDeletion.newBuilder()
        .setCreateTime(Timestamp.newBuilder().setSeconds(100).build())
        .setName("dataProviders/sample/impressionDeletions/sample")
        .setReferenceBucketColumn("bucket")
        .setInputFile(
          ImpressionDeletion.InputFile.newBuilder()
            .setUri("gs://input/requests/sample/ids.csv")
            .setGeneration(1L)
            .setFormat(InputFormat.PLAINTEXT)
        )
        .setArchivedFilesAction(action)
        .build()

    var input = "reference_bucket\nvalue\n"
    var readOverride: (suspend (ImpressionScrubRequest) -> ByteArray)? = null
    private var inputReader: suspend (ImpressionScrubRequest) -> ByteArray = {
      input.encodeToByteArray()
    }
    val encryptedRequest: ImpressionDeletion =
      deletion
        .toBuilder()
        .setInputFile(
          deletion.inputFile
            .toBuilder()
            .setUri("gs://input/requests/sample/encrypted")
            .setFormat(InputFormat.EDP_KMS)
        )
        .build()

    fun kmsFailure(code: Int, status: String, message: String) {
      val storage: Storage = mock()
      val channel: ReadChannel = mock()
      whenever(channel.read(any<ByteBuffer>())).thenReturn(-1)
      val id = BlobId.of("input", "requests/sample/encrypted", 1L)
      whenever(storage.reader(id, Storage.BlobSourceOption.generationMatch())).thenReturn(channel)

      val response =
        HttpResponseException.Builder(code, status, HttpHeaders())
          .setContent("""{"error":{"code":$code,"status":"$status","message":"$message"}}""")
          .build()
      val failure =
        GeneralSecurityException(
          "Tink decrypt failure",
          IllegalStateException("HTTP client error", response),
        )
      val kms: KmsClient = mock()
      val aead: Aead = mock()
      val key = "gcp-kms://test-key"
      whenever(kms.getAead(key)).thenReturn(aead)
      whenever(aead.decrypt(any(), any())).thenThrow(failure)
      inputReader = StagedImpressionScrubIdFile(storage, "input", "requests", kms, key)::read
    }

    var scrubConfiguration: ImpressionScrubConfiguration? = null
    val checked = mutableListOf<Pair<Long, Boolean>>()
    val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
    val stager =
      ImpressionDeletionBatchStager(
        files =
          object : ImpressionScrubFiles {
            override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
              readOverride?.invoke(request) ?: inputReader(request)

            override suspend fun stageParquet(
              original: ScrubObjectVersion,
              scope: ImpressionScrubScope.ReferenceBuckets,
              buckets: Set<String>,
              attempt: ImpressionScrubAttempt,
            ): ScrubObjectVersion {
              assertThat(buckets).containsExactly("value")
              assertThat(attempt.rawStagingPath.first()).isEqualTo("batched")
              checked += original.generation to false
              return ScrubObjectVersion("gs://private/staged/live.parquet", 4)
            }

            override suspend fun stageArchivedParquet(
              original: ScrubObjectVersion,
              scope: ImpressionScrubScope.ReferenceBuckets,
              buckets: Set<String>,
              attempt: ImpressionScrubAttempt,
            ): ScrubObjectVersion? {
              checked += original.generation to true
              return null
            }
          },
        config = ImpressionDeletionBatchConfiguration(),
        maxFilesInParallel = 2,
        contextFor = { _, request ->
          val inventory =
            if (useInventoryWithoutRankStorage) {
              GcsImpressionScrubInventory(
                  request.scope,
                  source = ObjectPrefix("raw", "impressions"),
                  staging = ObjectPrefix("private", "staging"),
                  storage = mock(),
                  uploads = mock(),
                  files = mock(),
                  ranks = mock(),
                  rankSource = null,
                  eventIdColumns = setOf("event_id"),
                  verifiedNoSoftDeletedCopies = emptySet(),
                )
                .streamRawFileFamilies()
            } else {
              flowOf(
                ImpressionScrubFileFamily(
                  "gs://data/raw/d1.parquet",
                  LocalDate.of(2026, 12, 2),
                  if (hasLive) Generation(3, 10) else null,
                  listOf(Generation(2, 9), Generation(1, 8, isSoftDeleted = true)),
                )
              )
            }
          val provider = request.scope.dataProvider
          ImpressionDeletionBatchStager.Context(
            manifests = manifests,
            inventory = inventory,
            eligibleColumns =
              scrubConfiguration?.referenceBucketColumns?.getValue(provider) ?: setOf("bucket"),
            protectedEventIdColumns =
              scrubConfiguration?.eventIdColumnsByProvider?.getValue(provider) ?: setOf("event_id"),
            protectedIdentityColumns =
              scrubConfiguration?.protectedIdentityColumns?.getValue(provider).orEmpty(),
            canPreserveArchives = true,
            canPurgeRankMaps = false,
            cleanupStaging = { error("Staging should not clean up") },
            firstUnmappedRankModelLine = { error("This fixture does not use rank storage") },
          )
        },
        publisher = { _, _, _, _, _ -> error("Staging should not publish or clean up") },
      )
  }
}
