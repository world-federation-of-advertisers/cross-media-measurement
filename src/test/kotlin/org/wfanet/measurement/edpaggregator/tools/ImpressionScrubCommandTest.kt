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

package org.wfanet.measurement.edpaggregator.tools

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import java.io.PrintWriter
import java.io.StringWriter
import java.time.OffsetDateTime
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.kotlin.any
import org.mockito.kotlin.argThat
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyNoInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionTasks
import org.wfanet.measurement.edpaggregator.impressionscrub.ScrubObjectVersion
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.EnsureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.GetWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import picocli.CommandLine

class ImpressionScrubCommandTest {
  @get:Rule val temporaryFolder = TemporaryFolder()
  private val storage: Storage = mock()
  private val id = BlobId.of("test-staging", "test-prefix/edp/request")
  private val current: Blob = mock()

  @Test
  fun `stages plaintext and ciphertext byte for byte`() {
    whenever(storage.create(any<BlobInfo>(), any<ByteArray>(), any<Storage.BlobTargetOption>()))
      .thenReturn(current)
    val plaintext = "vid\n12345\n".encodeToByteArray()
    val ciphertext = byteArrayOf(0, -1, 24, 32, 0, 4)

    assertThat(stageImpressionScrubFile(storage, id, input(plaintext), InputFormat.PLAINTEXT))
      .isSameInstanceAs(current)
    assertThat(stageImpressionScrubFile(storage, id, input(ciphertext), InputFormat.EDP_KMS))
      .isSameInstanceAs(current)

    val contents = argumentCaptor<ByteArray>()
    verify(storage, times(2))
      .create(any<BlobInfo>(), contents.capture(), eq(Storage.BlobTargetOption.doesNotExist()))
    assertThat(contents.firstValue).isEqualTo(plaintext)
    assertThat(contents.secondValue).isEqualTo(ciphertext)
  }

  @Test
  fun `only identical staged bytes may reuse a request ID`() {
    val existingId = BlobId.of(id.bucket, id.name, 17L)
    val plaintext = "vid\n12345\n".encodeToByteArray()
    whenever(storage.create(any<BlobInfo>(), any<ByteArray>(), any<Storage.BlobTargetOption>()))
      .thenThrow(StorageException(412, "Object exists"))
    whenever(storage.get(id)).thenReturn(current)
    whenever(current.size).thenReturn(plaintext.size.toLong())
    whenever(current.blobId).thenReturn(existingId)
    whenever(storage.readAllBytes(existingId, Storage.BlobSourceOption.generationMatch()))
      .thenReturn(plaintext)

    assertThat(stageImpressionScrubFile(storage, id, input(plaintext), InputFormat.PLAINTEXT))
      .isSameInstanceAs(current)
    assertThrows(IllegalArgumentException::class.java) {
      stageImpressionScrubFile(
        storage,
        id,
        input("vid\n98765\n".encodeToByteArray()),
        InputFormat.PLAINTEXT,
      )
    }
  }

  @Test
  fun `requires exactly one scrub target`() {
    val options =
      arrayOf(
        "--tls-cert-file=cert.pem",
        "--tls-key-file=key.pem",
        "--cert-collection-file=roots.pem",
        "--secure-computation-public-api-target=localhost:8443",
        "--data-provider=dataProviders/edp1",
        "--input-file=ids.csv",
        "--scrub-storage-config=deployment.properties",
        "--input-format=plaintext",
        "--staging-prefix=gs://sample/staging",
        "--request-id=2dad4cd7-007b-4e64-a59b-e3b2ecad109e",
      )
    val column = "--reference-bucket-column=reference_bucket"
    val removedModelFlag = "--model-line=modelProviders/mp/modelSuites/ms/modelLines/ml"

    val purgeArchives = "--purge-archived-files"
    val deleteArchives = "--delete-archived-files"
    assertThrows(CommandLine.MissingParameterException::class.java) {
      CommandLine(ImpressionScrubCommand()).parseArgs(*options, column)
    }
    CommandLine(ImpressionScrubCommand())
      .parseArgs(*options, column, "--purge-rank-maps", purgeArchives)
    CommandLine(ImpressionScrubCommand()).parseArgs(*options, column, purgeArchives)
    CommandLine(ImpressionScrubCommand()).parseArgs(*options, column, deleteArchives)
    assertThrows(CommandLine.MutuallyExclusiveArgsException::class.java) {
      CommandLine(ImpressionScrubCommand())
        .parseArgs(*options, column, purgeArchives, deleteArchives)
    }
    assertThrows(CommandLine.ParameterException::class.java) {
      CommandLine(ImpressionScrubCommand())
        .parseArgs(*options, column, purgeArchives, removedModelFlag)
    }
    assertThrows(CommandLine.ParameterException::class.java) {
      CommandLine(ImpressionScrubCommand()).parseArgs(*options, deleteArchives)
    }
  }

  @Test
  fun `launcher reuses a successful WorkItem only for the original options`() {
    val requestId = "2dad4cd7-007b-4e64-a59b-e3b2ecad109e"
    val name = "workItems/impression-scrub-" + requestId
    val input = input("reference_bucket\n42\n".encodeToByteArray()).toFile()
    val stagedId = BlobId.of("test-staging", "test-prefix/edp/impression-scrub-" + requestId, 17L)
    whenever(
        storage.create(
          argThat<BlobInfo> { this.name == stagedId.name },
          any<ByteArray>(),
          any<Storage.BlobTargetOption>(),
        )
      )
      .thenReturn(current)
      .thenThrow(StorageException(412, "Object exists"))
    whenever(
        storage.create(
          argThat<BlobInfo> { this.name == "test-prefix-deletion-control/edp" },
          any<ByteArray>(),
          any<Storage.BlobTargetOption>(),
        )
      )
      .thenReturn(current)
    whenever(storage.get(BlobId.of(stagedId.bucket, stagedId.name))).thenReturn(current)
    whenever(current.bucket).thenReturn(stagedId.bucket)
    whenever(current.name).thenReturn(stagedId.name)
    whenever(current.generation).thenReturn(stagedId.generation)
    whenever(current.blobId).thenReturn(stagedId)
    whenever(current.size).thenReturn(input.length())
    whenever(current.createTimeOffsetDateTime)
      .thenReturn(OffsetDateTime.parse("2026-11-30T12:00:00Z"))
    whenever(storage.readAllBytes(stagedId, Storage.BlobSourceOption.generationMatch()))
      .thenReturn(input.readBytes())

    var saved: WorkItem? = null
    val service =
      object : WorkItemsCoroutineImplBase() {
        override suspend fun ensureWorkItem(request: EnsureWorkItemRequest): WorkItem {
          if (saved != null) throw Status.FAILED_PRECONDITION.asException()
          val created =
            request.workItem.toBuilder().setName(name).setState(WorkItem.State.RUNNING).build()
          saved = created.toBuilder().setState(WorkItem.State.SUCCEEDED).build()
          return created
        }

        override suspend fun getWorkItem(request: GetWorkItemRequest): WorkItem {
          assertThat(request.name).isEqualTo(name)
          return saved ?: throw Status.NOT_FOUND.asException()
        }
      }
    val serverName = InProcessServerBuilder.generateName()
    val server = InProcessServerBuilder.forName(serverName).addService(service).build().start()
    val options =
      arrayOf(
        "--tls-cert-file=cert.pem",
        "--tls-key-file=key.pem",
        "--cert-collection-file=roots.pem",
        "--secure-computation-public-api-target=localhost",
        "--data-provider=dataProviders/edp",
        "--input-file=" + input.absolutePath,
        "--scrub-storage-config=" + deploymentConfig(),
        "--input-format=plaintext",
        "--staging-prefix=gs://test-staging/test-prefix",
        "--request-id=" + requestId,
        "--delete-archived-files",
      )
    fun submit(column: String): Pair<Int, String> {
      val output = StringWriter()
      val exit =
        main(
          options + ("--reference-bucket-column=" + column),
          ImpressionScrubCommand({ storage }) { _, _, _ ->
            InProcessChannelBuilder.forName(serverName).build()
          },
          PrintWriter(output),
          PrintWriter(StringWriter()),
        )
      return exit to output.toString().trim()
    }
    try {
      assertThat(submit("bucket")).isEqualTo(0 to (name + " RUNNING"))
      assertThat(submit("bucket")).isEqualTo(0 to (name + " SUCCEEDED"))
      val (exit, output) = submit("different_bucket")
      assertThat(exit).isNotEqualTo(0)
      assertThat(output).isEmpty()
      verify(storage, times(2)).readAllBytes(stagedId, Storage.BlobSourceOption.generationMatch())
    } finally {
      server.shutdownNow()
    }
  }

  @Test
  fun `rejects an unrelated column without staging or calling the API`() {
    val file = input("reference_bucket\n42\n".encodeToByteArray())
    val errors = StringWriter()
    val cli =
      CommandLine(ImpressionScrubCommand({ storage }) { _, _, _ -> error("Unexpected RPC") })
    cli.err = PrintWriter(errors)

    val exit =
      cli.execute(
        "--tls-cert-file=cert.pem",
        "--tls-key-file=key.pem",
        "--cert-collection-file=roots.pem",
        "--secure-computation-public-api-target=localhost",
        "--data-provider=dataProviders/edp",
        "--input-file=$file",
        "--scrub-storage-config=${deploymentConfig()}",
        "--input-format=plaintext",
        "--staging-prefix=gs://test-staging/test-prefix",
        "--request-id=2dad4cd7-007b-4e64-a59b-e3b2ecad109e",
        "--delete-archived-files",
        "--reference-bucket-column=campaign",
      )

    assertThat(exit).isNotEqualTo(0)
    assertThat(errors.toString()).contains("VID labeler identity column")
    verifyNoInteractions(storage)
  }

  @Test
  fun batchedSubmissionCanResumeAfterFailedEnqueue() =
    runBlocking<Unit> {
      val id = "deletion-test"
      val provider = "dataProviders/edp"
      val name = "$provider/impressionDeletions/$id"
      val expectedInput = ScrubObjectVersion("gs://staging/edp/file", 17)
      val inputs = mutableListOf<CreateImpressionDeletionRequest>()
      var state = ImpressionDeletion.State.PREPARING
      val service =
        object : ImpressionDeletionServiceCoroutineImplBase() {
          override suspend fun createImpressionDeletion(
            request: CreateImpressionDeletionRequest
          ): ImpressionDeletion {
            inputs += request
            return request.impressionDeletion.toBuilder().setName(name).setState(state).build()
          }
        }
      val serverName = InProcessServerBuilder.generateName()
      val server = InProcessServerBuilder.forName(serverName).addService(service).build().start()
      val channel = InProcessChannelBuilder.forName(serverName).build()
      val dispatched = mutableListOf<ImpressionDeletionTask>()
      val tasks =
        ImpressionDeletionCoordinator.Tasks { task ->
          dispatched += task
          if (dispatched.size == 1) throw Status.UNAVAILABLE.asException()
        }
      suspend fun submit() =
        submitBatchedDeletion(
          ImpressionDeletionServiceCoroutineStub(channel),
          tasks,
          id,
          impressionScrubParams {
            dataProvider = provider
            inputFormat = InputFormat.PLAINTEXT
            referenceBucketColumn = "bucket"
          },
          expectedInput,
          ArchivedFilesAction.DELETE_ARCHIVED_FILES,
        )

      try {
        try {
          submit()
          error("Expected the first enqueue to fail")
        } catch (e: StatusException) {
          assertThat(e.status.code).isEqualTo(Status.Code.UNAVAILABLE)
        }
        assertThat(submit().state).isEqualTo(ImpressionDeletion.State.PREPARING)
        state = ImpressionDeletion.State.SUCCEEDED
        assertThat(submit().state).isEqualTo(ImpressionDeletion.State.SUCCEEDED)
        val original = inputs.first()
        assertThat(original.impressionDeletionId).isEqualTo(id)
        assertThat(original.impressionDeletion.inputFile.generation).isEqualTo(17)
        assertThat(inputs).containsExactly(original, original, original)
        val planner = ImpressionDeletionTasks.plan(name)
        assertThat(dispatched).containsExactly(planner, planner)
      } finally {
        channel.shutdownNow()
        server.shutdownNow()
      }
    }

  @Test
  fun invalidBatchedPlaintextIsRejectedBeforeStaging() {
    assertThrows(IllegalArgumentException::class.java) {
      stageImpressionScrubFile(
        storage,
        id,
        input("invalid_header\n123\n".encodeToByteArray()),
        InputFormat.PLAINTEXT,
        validatePlaintext = true,
      )
    }
    verifyNoInteractions(storage)
  }

  private fun deploymentConfig(): String {
    val labeler =
      temporaryFolder.newFile().apply {
        writeText(
          """
          configs {
            data_provider: "dataProviders/edp"
            model_line_configs {
              key: "ml"
              value {
                labeler_input_field_mapping {
                  field_path: "event_id.id"
                  scalar { column: "event_id" }
                }
                labeler_input_field_mapping {
                  field_path: "profile_info.proprietary_id_space_1_user_info.user_id"
                  composite_identity { columns: "bucket" columns: "different_bucket" }
                }
                required_entity_key_field_mapping { key: "campaign" value: "campaign" }
              }
            }
          }
          """
            .trimIndent()
        )
      }
    return temporaryFolder
      .newFile()
      .apply {
        writeText(
          "providers=edp\nedp.event-id-columns=event_id\nvid-labeling-config=${labeler.absolutePath}\n"
        )
      }
      .absolutePath
  }

  private fun input(contents: ByteArray) =
    temporaryFolder.newFile().apply { writeBytes(contents) }.toPath()
}
