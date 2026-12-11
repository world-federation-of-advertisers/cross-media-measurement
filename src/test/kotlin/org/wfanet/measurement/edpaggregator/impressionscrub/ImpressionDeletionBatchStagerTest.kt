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

import com.google.cloud.ReadChannel
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import java.nio.ByteBuffer
import java.time.LocalDate
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.InvalidInput
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

class ImpressionDeletionBatchStagerTest {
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
          ): ImpressionDeletion {
            assertThat(current.state).isEqualTo(recordedState)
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

  private class Fixture(action: ArchivedFilesAction, hasLive: Boolean = true) {
    val deletion =
      ImpressionDeletion.newBuilder()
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
    val checked = mutableListOf<Pair<Long, Boolean>>()
    val manifests =
      ImpressionDeletionManifests(
        object : ImpressionDeletionManifests.Objects {
          private val objects = mutableMapOf<String, ByteArray>()

          override suspend fun read(key: String): ByteArray? = objects[key]

          override suspend fun create(key: String, value: ByteArray): ByteArray =
            objects.getOrPut(key) { value }
        }
      )
    val stager =
      ImpressionDeletionBatchStager(
        files =
          object : ImpressionScrubFiles {
            override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
              readOverride?.invoke(request) ?: input.encodeToByteArray()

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
        contextFor = { _, _ ->
          ImpressionDeletionBatchStager.Context(
            manifests = manifests,
            inventory =
              flowOf(
                ImpressionScrubFileFamily(
                  "gs://data/raw/d1.parquet",
                  LocalDate.of(2026, 12, 2),
                  if (hasLive) Generation(3, 10) else null,
                  listOf(Generation(2, 9), Generation(1, 8, isSoftDeleted = true)),
                )
              ),
            eligibleColumns = setOf("bucket"),
            protectedEventIdColumns = setOf("event_id"),
            canPreserveArchives = true,
            cleanupStaging = { error("Staging should not clean up") },
          )
        },
        publisher = { _, _, _, _, _ -> error("Staging should not publish or clean up") },
      )
  }
}
