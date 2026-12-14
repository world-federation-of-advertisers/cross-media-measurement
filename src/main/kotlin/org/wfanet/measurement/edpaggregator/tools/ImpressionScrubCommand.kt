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
import java.io.PrintWriter
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.TlsFlags
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionDeletionTaskQueue
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionTasks
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubConfiguration
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubIdList
import org.wfanet.measurement.edpaggregator.impressionscrub.ScrubObjectVersion
import org.wfanet.measurement.edpaggregator.impressionscrub.StagedImpressionScrubIdFile
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import picocli.CommandLine
import picocli.CommandLine.ArgGroup
import picocli.CommandLine.Command
import picocli.CommandLine.ITypeConverter
import picocli.CommandLine.Mixin
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Spec

private const val METADATA_RPC_TIMEOUT_SECONDS = 30L

@Command(
  name = "impression-scrub",
  description = ["Submits and tracks reference bucket deletions."],
  mixinStandardHelpOptions = true,
)
private class ImpressionScrubLauncher

private class MetadataStorageFlags {
  @Option(
    names = ["--metadata-storage-public-api-target"],
    description = ["Public EDPA Metadata Storage API target."],
    required = true,
  )
  lateinit var target: String

  @Option(names = ["--metadata-storage-public-api-cert-host"]) var certHost: String? = null
}

@Command(
  name = "submit",
  description = ["Submits a reference bucket deletion to EDPA Metadata Storage."],
  mixinStandardHelpOptions = true,
)
class ImpressionScrubCommand
internal constructor(
  private val storageProvider: () -> Storage,
  private val validatedConfig: ImpressionScrubConfiguration? = null,
  internal val channelFactory: (String, TlsFlags, String?) -> ManagedChannel,
) : Runnable {
  constructor() :
    this({ StorageOptions.getDefaultInstance().service }, channelFactory = ::buildSubmissionChannel)

  /** Reuses a config snapshot checked by a synthetic deployment test. */
  constructor(
    storage: Storage,
    config: ImpressionScrubConfiguration,
  ) : this({ storage }, config, ::buildSubmissionChannel)

  @Spec private lateinit var commandSpec: CommandSpec

  @Mixin private lateinit var tls: TlsFlags

  @Option(names = ["--secure-computation-public-api-target"], required = true)
  private lateinit var apiTarget: String

  @Option(names = ["--secure-computation-public-api-cert-host"])
  private var certHost: String? = null

  @Mixin private lateinit var metadata: MetadataStorageFlags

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
    description = ["Also remove the submitted IDs from rank maps keyed by the selected column."],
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
    val params = impressionScrubParams {
      dataProvider = edp.toName()
      inputFormat = this@ImpressionScrubCommand.inputFormat
      require(parquetColumn.isNotBlank()) { "A Parquet column is required" }
      referenceBucketColumn = parquetColumn
      purgeRankMaps = purgeRanks
    }
    require(Files.isRegularFile(inputFile)) { "The input must be a local file" }

    val storage = storageProvider()
    val config = validatedConfig ?: ImpressionScrubConfiguration.load(storage, configuration)
    require(config.referenceBucketColumns[edp.toName()]?.contains(parquetColumn) == true) {
      "The requested column is not configured as a VID labeler identity column for the DataProvider"
    }
    val prefix = config.inputPrefix
    require(config.protectedIdentityColumns.getValue(edp.toName()).isEmpty()) {
      "A labeler identity column is also used for protected impression data"
    }
    val channel = channelFactory(apiTarget, tls, certHost)
    var metadataChannel: ManagedChannel? = null
    try {
      val publicMetadata = channelFactory(metadata.target, tls, metadata.certHost)
      metadataChannel = publicMetadata
      runBlocking {
        val name = "impression-scrub-" + requestId
        val key = "${prefix.key}/${edp.dataProviderId}/$name"
        val id = BlobId.of(prefix.bucket, key)
        val staged =
          withContext(Dispatchers.IO) {
            stageImpressionScrubFile(storage, id, inputFile, inputFormat)
          }
        val version =
          ScrubObjectVersion("gs://" + staged.bucket + "/" + staged.name, staged.generation)
        val result =
          submitBatchedDeletion(
            ImpressionDeletionServiceCoroutineStub(publicMetadata),
            GrpcImpressionDeletionTaskQueue(WorkItemsCoroutineStub(channel)),
            name,
            params,
            version,
            archiveAction,
            onEnqueueFailure = { accepted ->
              commandSpec
                .commandLine()
                .err
                .println(
                  "Deletion ${accepted.name} was accepted, but planning could not be queued. " +
                    "Retry with the same --request-id=$requestId and the same input file."
                )
            },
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

@Command(
  name = "status",
  description = ["Reads the current state of a deletion from EDPA Metadata Storage."],
  mixinStandardHelpOptions = true,
)
private class ImpressionDeletionStatusCommand(
  private val channelFactory: (String, TlsFlags, String?) -> ManagedChannel
) : Runnable {
  @Spec private lateinit var commandSpec: CommandSpec

  @Mixin private lateinit var tls: TlsFlags

  @Mixin private lateinit var metadata: MetadataStorageFlags

  @Option(
    names = ["--deletion"],
    description = ["The deletion resource name printed by submit."],
    required = true,
  )
  private lateinit var name: String

  override fun run() {
    val channel = channelFactory(metadata.target, tls, metadata.certHost)
    try {
      val deletion = runBlocking {
        ImpressionDeletionServiceCoroutineStub(channel)
          .withDeadlineAfter(METADATA_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .getImpressionDeletion(GetImpressionDeletionRequest.newBuilder().setName(name).build())
      }
      commandSpec.commandLine().out.println(deletion.name + " " + deletion.state.name)
    } finally {
      channel.shutdown()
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
  onEnqueueFailure: (ImpressionDeletion) -> Unit = {},
): ImpressionDeletion {
  val names = params.dataProvider + "/impressionDeletions/" + requestId
  val deletion =
    metadata
      .withDeadlineAfter(METADATA_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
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
    try {
      tasks.ensure(ImpressionDeletionTasks.plan(deletion.name))
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      onEnqueueFailure(deletion)
      throw e
    }
  }
  return deletion
}

internal fun stageImpressionScrubFile(
  storage: Storage,
  id: BlobId,
  inputFile: Path,
  inputFormat: InputFormat,
): Blob {
  val bytes =
    if (inputFormat == InputFormat.EDP_KMS) {
      val limit = StagedImpressionScrubIdFile.MAX_KMS_CIPHERTEXT_BYTES
      Files.newInputStream(inputFile)
        .use { it.readNBytes(limit + 1) }
        .also {
          require(it.size in 1..limit) {
            "The encrypted ID file is empty or exceeds the size limit"
          }
        }
    } else {
      Files.readAllBytes(inputFile).also { require(it.isNotEmpty()) { "The ID file is empty" } }
    }
  if (inputFormat == InputFormat.PLAINTEXT) {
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
  commandLine(args, command)
    .apply {
      if (out != null) this.out = out
      if (err != null) this.err = err
    }
    .execute(*args)

private fun commandLine(args: Array<String>, submit: ImpressionScrubCommand): CommandLine {
  val firstArg = args.firstOrNull()
  // Keep accepting the original submission syntax, where flags follow the executable directly.
  if (firstArg?.startsWith("--") == true && firstArg !in setOf("--help", "--version")) {
    return CommandLine(submit)
  }
  return CommandLine(ImpressionScrubLauncher())
    .addSubcommand("submit", submit)
    .addSubcommand("status", ImpressionDeletionStatusCommand(submit.channelFactory))
}
