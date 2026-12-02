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
import com.google.cloud.storage.StorageOptions
import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusException
import java.io.PrintWriter
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.TlsFlags
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubSubmissionGate
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionDeletionTaskQueue
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionTasks
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubConfiguration
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubIdList
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubWorkItems
import org.wfanet.measurement.edpaggregator.impressionscrub.ScrubObjectVersion
import org.wfanet.measurement.edpaggregator.impressionscrub.StagedImpressionScrubIdFile
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.ensureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.storage.SelectedStorageClient
import picocli.CommandLine
import picocli.CommandLine.ArgGroup
import picocli.CommandLine.Command
import picocli.CommandLine.ITypeConverter
import picocli.CommandLine.Mixin
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Spec

@Command(
  name = "impression-scrub",
  description = ["Submits a staged ID file to the EDPA impression scrub queue."],
  mixinStandardHelpOptions = true,
)
class ImpressionScrubCommand
internal constructor(
  private val storageProvider: () -> Storage,
  private val channelFactory: (String, TlsFlags, String?) -> ManagedChannel,
) : Runnable {
  constructor() : this({ StorageOptions.getDefaultInstance().service }, ::buildSubmissionChannel)

  @Spec private lateinit var commandSpec: CommandSpec

  @Mixin private lateinit var tls: TlsFlags

  @Option(names = ["--secure-computation-public-api-target"], required = true)
  private lateinit var apiTarget: String

  @Option(names = ["--secure-computation-public-api-cert-host"])
  private var certHost: String? = null

  @Option(
    names = ["--metadata-storage-public-api-target"],
    description = ["Required when batched impression deletion is enabled."],
  )
  private var metadataTarget: String? = null

  @Option(names = ["--metadata-storage-public-api-cert-host"])
  private var metadataCertHost: String? = null

  @Option(names = ["--data-provider"], required = true) private lateinit var dataProvider: String

  @Option(names = ["--input-file"], required = true) private lateinit var inputFile: Path

  @Option(
    names = ["--input-format"],
    description = ["File encoding: plaintext or edp-kms."],
    required = true,
    converter = [InputFormatConverter::class],
  )
  private lateinit var inputFormat: InputFormat

  @Option(
    names = ["--staging-prefix"],
    description = ["Configured GCS prefix for scrub submissions."],
    required = true,
  )
  private lateinit var stagingPrefix: String

  @Option(
    names = ["--request-id"],
    description = ["A UUID identifying this submission. Reuse it when retrying the same request."],
    required = true,
  )
  private lateinit var requestId: UUID

  @Option(names = ["--reference-bucket-column"], required = true)
  private lateinit var parquetColumn: String

  @Option(
    names = ["--scrub-storage-config"],
    description = ["The deployment's scrub storage configuration, as a local path or gs:// URI."],
    required = true,
  )
  private lateinit var configuration: String

  @Option(
    names = ["--purge-rank-maps"],
    description =
      ["Also remove the matching event fingerprints from all of the provider's rank maps."],
  )
  private var purgeRanks = false

  @ArgGroup(exclusive = true, multiplicity = "1") private lateinit var archives: ArchiveOptions

  class ArchiveOptions {
    @Option(
      names = ["--purge-archived-files"],
      description = ["Clear matching identifiers in archived files and keep their other data."],
    )
    var purge = false

    @Option(
      names = ["--delete-archived-files"],
      description =
        ["Delete entire archived files in the selected scope, even if they do not match."],
    )
    var delete = false
  }

  class InputFormatConverter : ITypeConverter<InputFormat> {
    override fun convert(value: String): InputFormat =
      when (value) {
        "plaintext" -> InputFormat.PLAINTEXT
        "edp-kms" -> InputFormat.EDP_KMS
        else -> throw IllegalArgumentException("Expected plaintext or edp-kms")
      }
  }

  override fun run() {
    check(archives.purge != archives.delete) { "Choose exactly one archive option" }
    val archiveAction =
      if (archives.purge) ArchivedFilesAction.PURGE_ARCHIVED_FILES
      else ArchivedFilesAction.DELETE_ARCHIVED_FILES
    val edp = requireNotNull(DataProviderKey.fromName(dataProvider)) { "Invalid DataProvider" }
    val prefix = SelectedStorageClient.parseBlobUri(stagingPrefix)
    require(prefix.scheme == "gs" && prefix.key.isNotBlank()) {
      "The staging prefix must be a GCS prefix"
    }
    val params = impressionScrubParams {
      dataProvider = edp.toName()
      inputFormat = this@ImpressionScrubCommand.inputFormat
      require(parquetColumn.isNotBlank()) { "A Parquet column is required" }
      referenceBucketColumn = parquetColumn
      purgeRankMaps = purgeRanks
    }
    require(Files.isRegularFile(inputFile)) { "The input must be a local file" }

    val storage = storageProvider()
    val config = ImpressionScrubConfiguration.load(storage, configuration)
    require(config.referenceBucketColumns[edp.toName()]?.contains(parquetColumn) == true) {
      "The requested column is not configured as a VID labeler identity column for the DataProvider"
    }
    val batched =
      config.properties.getProperty("batched-deletion-enabled", "false").toBooleanStrict()
    require(batched == !metadataTarget.isNullOrBlank()) {
      "Use the Metadata Storage public API target only for a deployment configured for batched deletion"
    }
    val channel = channelFactory(apiTarget, tls, certHost)
    var metadataChannel: ManagedChannel? = null
    try {
      metadataChannel = metadataTarget?.let { channelFactory(it, tls, metadataCertHost) }
      runBlocking {
        val name = "impression-scrub-" + requestId
        val key = prefix.key.trimEnd('/') + "/" + edp.dataProviderId + "/" + name
        val id = BlobId.of(prefix.bucket, key)
        val staged =
          withContext(Dispatchers.IO) {
            stageImpressionScrubFile(
              storage,
              id,
              inputFile,
              inputFormat,
              validatePlaintext = batched,
            )
          }
        val version =
          ScrubObjectVersion("gs://" + staged.bucket + "/" + staged.name, staged.generation)
        val workItems = WorkItemsCoroutineStub(channel)
        val publicMetadata = metadataChannel
        if (publicMetadata != null) {
          val result =
            submitBatchedDeletion(
              ImpressionDeletionServiceCoroutineStub(publicMetadata),
              GrpcImpressionDeletionTaskQueue(workItems),
              name,
              params,
              version,
              archiveAction,
            )
          commandSpec.commandLine().out.println(result.name + " " + result.state.name)
          return@runBlocking
        }
        val request =
          ImpressionScrubWorkItems.createRequest(
            name,
            params,
            version,
            checkNotNull(staged.createTimeOffsetDateTime).toInstant().toProtoTime(),
            archiveAction,
          )
        val result =
          submitImpressionScrubWorkItem(
            workItems,
            GcsImpressionScrubSubmissionGate(storage, prefix.bucket, prefix.key),
            request,
          )
        commandSpec.commandLine().out.println(result.name + " " + result.state.name)
      }
    } finally {
      metadataChannel?.shutdown()
      channel.shutdown()
      metadataChannel?.awaitTermination(5, TimeUnit.SECONDS)
      channel.awaitTermination(5, TimeUnit.SECONDS)
    }
  }
}

private fun buildSubmissionChannel(
  apiTarget: String,
  tls: TlsFlags,
  certHost: String?,
): ManagedChannel {
  val signingCerts =
    SigningCerts.fromPemFiles(
      certificateFile = tls.certFile,
      privateKeyFile = tls.privateKeyFile,
      trustedCertCollectionFile = tls.certCollectionFile,
    )
  return buildMutualTlsChannel(apiTarget, signingCerts, certHost)
}

internal suspend fun submitBatchedDeletion(
  metadata: ImpressionDeletionServiceCoroutineStub,
  tasks: ImpressionDeletionCoordinator.Tasks,
  requestId: String,
  params: ImpressionScrubParams,
  staged: ScrubObjectVersion,
  archiveAction: ArchivedFilesAction,
): ImpressionDeletion {
  val names = params.dataProvider + "/impressionDeletions/" + requestId
  val deletion =
    metadata
      .withDeadlineAfter(30, TimeUnit.SECONDS)
      .createImpressionDeletion(
        CreateImpressionDeletionRequest.newBuilder()
          .setParent(params.dataProvider)
          .setImpressionDeletionId(requestId)
          .setImpressionDeletion(
            ImpressionDeletion.newBuilder()
              .setReferenceBucketColumn(params.referenceBucketColumn)
              .setPurgeRankMaps(params.purgeRankMaps)
              .setArchivedFilesAction(archiveAction)
              .setInputFile(
                ImpressionDeletion.InputFile.newBuilder()
                  .setUri(staged.uri)
                  .setGeneration(staged.generation)
                  .setFormat(params.inputFormat)
              )
          )
          .build()
      )
  check(deletion.name == names) { "The Metadata Storage API returned a different deletion" }
  if (deletion.state == ImpressionDeletion.State.PREPARING) {
    tasks.ensure(ImpressionDeletionTasks.plan(deletion.name))
  }
  return deletion
}

internal suspend fun submitImpressionScrubWorkItem(
  workItems: WorkItemsCoroutineStub,
  gate: GcsImpressionScrubSubmissionGate,
  request: CreateWorkItemRequest,
): WorkItem {
  val existing = getImpressionScrubWorkItem(workItems, "workItems/" + request.workItemId)
  if (existing != null) {
    require(existing.matches(request)) {
      "This request ID is already associated with different options or input"
    }
    // A retry of an already completed request must work even if another request now owns the gate.
    if (existing.state in setOf(WorkItem.State.SUCCEEDED, WorkItem.State.FAILED)) return existing
  }
  gate.reserve(request) { getImpressionScrubWorkItem(workItems, it) }
  return ensureImpressionScrubWorkItem(workItems, request)
}

private suspend fun getImpressionScrubWorkItem(
  workItems: WorkItemsCoroutineStub,
  name: String,
): WorkItem? =
  try {
    workItems.getWorkItem(getWorkItemRequest { this.name = name })
  } catch (e: StatusException) {
    if (e.status.code != Status.Code.NOT_FOUND) throw e
    null
  }

private fun WorkItem.matches(request: CreateWorkItemRequest): Boolean =
  queue == request.workItem.queue &&
    workItemParams == request.workItem.workItemParams &&
    serializationKey == request.workItem.serializationKey

internal suspend fun ensureImpressionScrubWorkItem(
  workItems: WorkItemsCoroutineStub,
  submission: CreateWorkItemRequest,
): WorkItem {
  try {
    return workItems.ensureWorkItem(
      ensureWorkItemRequest {
        workItemId = submission.workItemId
        workItem = submission.workItem
      }
    )
  } catch (e: StatusException) {
    if (e.status.code != Status.Code.FAILED_PRECONDITION) throw e
    // Ensure rejects terminal WorkItems, including a successful submission whose response was
    // lost.
    val existing =
      try {
        workItems.getWorkItem(getWorkItemRequest { name = "workItems/" + submission.workItemId })
      } catch (_: StatusException) {
        throw e
      }
    if (
      existing.state !in setOf(WorkItem.State.SUCCEEDED, WorkItem.State.FAILED) ||
        !existing.matches(submission)
    ) {
      throw e
    }
    return existing
  }
}

internal fun stageImpressionScrubFile(
  storage: Storage,
  id: BlobId,
  inputFile: Path,
  inputFormat: InputFormat,
  validatePlaintext: Boolean = false,
): Blob {
  val limit =
    if (inputFormat == InputFormat.EDP_KMS) StagedImpressionScrubIdFile.MAX_KMS_CIPHERTEXT_BYTES
    else 16 * 1024 * 1024
  val bytes = Files.newInputStream(inputFile).use { it.readNBytes(limit + 1) }
  require(bytes.size in 1..limit) { "The ID file is empty or exceeds the size limit" }
  if (validatePlaintext && inputFormat == InputFormat.PLAINTEXT) {
    ImpressionScrubIdList.read(bytes, "reference_bucket")
  }
  return try {
    storage.create(
      BlobInfo.newBuilder(id).setContentType("application/octet-stream").build(),
      bytes,
      Storage.BlobTargetOption.doesNotExist(),
    )
  } catch (e: StorageException) {
    if (e.code != 412) throw e
    val existing = checkNotNull(storage.get(id)) { "The staged request disappeared" }
    require(
      existing.size == bytes.size.toLong() &&
        storage
          .readAllBytes(existing.blobId, Storage.BlobSourceOption.generationMatch())
          .contentEquals(bytes)
    ) {
      "This request ID is already associated with a different file"
    }
    existing
  }
}

fun main(args: Array<String>) {
  val status = main(args, ImpressionScrubCommand())
  if (status != 0) {
    exitProcess(status)
  }
}

/** Runs the installed command with optional output sinks and injectable service dependencies. */
internal fun main(
  args: Array<String>,
  command: ImpressionScrubCommand,
  out: PrintWriter? = null,
  err: PrintWriter? = null,
): Int =
  CommandLine(command)
    .apply {
      if (out != null) this.out = out
      if (err != null) this.err = err
    }
    .execute(*args)
