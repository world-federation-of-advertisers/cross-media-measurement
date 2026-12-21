/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.io.File
import java.nio.file.Files
import java.nio.file.attribute.BasicFileAttributes
import java.util.logging.Logger
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelShardsGrpcKt
import org.wfanet.measurement.common.EnvVars
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfig
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.rawimpressions.gcsHadoopConfiguration
import org.wfanet.measurement.edpaggregator.rawimpressions.readEventDateFromFooter
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadCorrectionCandidateRequest
import org.wfanet.measurement.edpaggregator.vidlabeling.RawImpressionBlobMetadata
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatchSequencer
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatcher
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMetadataReader
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.storage.ParquetStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

/** Assembles the existing dispatcher using its process-owned channel cache. */
internal class VidLabelingDispatcherRuntime {
  fun createDispatcher(
    dataProvider: String,
    doneBlobPath: String,
    overrideModelLines: List<String> = emptyList(),
    recoverySourceUpload: String? = null,
    evictionOperationId: String? = null,
    beforeRpc: (suspend () -> Unit)? = null,
  ): VidLabelingDispatcher {
    val rpcThrottlers =
      if (beforeRpc == null) Companion.rpcThrottlers
      else {
        fun guarded(delegate: Throttler) =
          object : Throttler {
            override suspend fun <T> onReady(block: suspend () -> T): T =
              delegate.onReady {
                beforeRpc()
                block()
              }
          }
        VidLabelingRpcThrottlers(
          Companion.rpcThrottlers.kingdom,
          Companion.rpcThrottlers.metadataRead,
          guarded(Companion.rpcThrottlers.metadataWrite),
          guarded(Companion.rpcThrottlers.controlPlane),
        )
      }
    val config: VidLabelingConfig =
      vidLabelingConfigsByDataProvider[dataProvider]
        ?: throw IllegalArgumentException(
          "No VidLabelingConfig found for data provider: ${dataProvider}"
        )

    val storageClient: StorageClient = createStorageClient(doneBlobPath)
    val readBlobMetadata = createBlobMetadataReader(doneBlobPath)
    val parquetStorageClient: ParquetStorageClient = createParquetStorageClient(doneBlobPath)
    val grpcTelemetry = GrpcTelemetry.create(Instrumentation.openTelemetry)

    val modelLinesStub =
      ModelLinesGrpcKt.ModelLinesCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.modelLinesConnection,
          modelLinesTarget,
          modelLinesCertHost,
          grpcTelemetry,
        )
      )

    val modelRolloutsStub =
      ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.modelRolloutsConnection,
          modelRolloutsTarget,
          modelRolloutsCertHost,
          grpcTelemetry,
        )
      )

    val modelShardsStub =
      ModelShardsGrpcKt.ModelShardsCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.modelShardsConnection,
          modelShardsTarget,
          modelShardsCertHost,
          grpcTelemetry,
        )
      )

    val rawImpressionUploadChannel =
      VidLabelingFunctionHelpers.createInstrumentedChannel(
        config.rawImpressionMetadataStorageConnection,
        rawImpressionUploadTarget,
        rawImpressionUploadCertHost,
        grpcTelemetry,
      )
    val rawImpressionUploadStub =
      RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val rawImpressionUploadFilesStub =
      RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val rawImpressionUploadModelLineStub =
      RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val correctionCandidateStub =
      RawImpressionUploadCorrectionCandidateServiceGrpcKt
        .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(rawImpressionUploadChannel)
    val rankIndexBlobStub =
      RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(rawImpressionUploadChannel)
    val uploadHealingOperationStub =
      UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    // PoolAssignmentJobService is served by the same RawImpressionMetadata storage deployment.
    val poolAssignmentJobStub =
      PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    // VidLabelingJobService is served by the same RawImpressionMetadata storage deployment.
    val vidLabelingJobStub =
      VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(rawImpressionUploadChannel)
    val workItemsStub =
      WorkItemsGrpcKt.WorkItemsCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.controlPlaneConnection,
          controlPlaneTarget,
          controlPlaneCertHost,
          grpcTelemetry,
        )
      )

    require(config.numberOfShards > 0) {
      "number_of_shards must be positive for data provider: ${config.dataProvider}"
    }
    // Fail fast on per-model-line config the TEE would otherwise only reject at Phase-2.
    requireValidModelLineConfigs(config)
    // Fail fast on the bin-packing cap the memoized path only rejects inside the TEE.
    requireValidMaxFileBatchSizeBytes(config)
    val modelLineConfigs =
      VidLabelingFunctionHelpers.convertModelLineConfigs(config.modelLineConfigsMap)

    val dispatchSequencer =
      VidLabelingDispatchSequencer(
        rawImpressionUploadStub = rawImpressionUploadStub,
        rawImpressionUploadModelLineStub = rawImpressionUploadModelLineStub,
        rankIndexBlobStub = rankIndexBlobStub,
        uploadHealingOperationStub = uploadHealingOperationStub,
        workItemsStub = workItemsStub,
        poolAssignmentJobStub = poolAssignmentJobStub,
        modelRolloutsStub = modelRolloutsStub,
        modelShardsStub = modelShardsStub,
        modelLinesStub = modelLinesStub,
        dataProviderName = config.dataProvider,
        vidLabelerParamsTemplate = VidLabelingFunctionHelpers.buildVidLabelerParamsTemplate(config),
        subpoolAssignerParamsTemplate =
          VidLabelingFunctionHelpers.buildSubpoolAssignerParamsTemplate(config),
        queueName = vidLabelerQueueName,
        poolAssignerQueueName = poolAssignerQueueName,
        numberOfShards = config.numberOfShards,
        modelLineConfigs = modelLineConfigs,
        rawImpressionUploadFileStub = rawImpressionUploadFilesStub,
        vidLabelingJobStub = vidLabelingJobStub,
        maxFileBatchSizeBytes = config.maxFileBatchSizeBytes,
        rpcThrottlers = rpcThrottlers,
        validateEventTemplateVersion = { modelLineConfig, version ->
          VidLabelingFunctionHelpers.validateEventTemplateVersion(
            modelLineConfig,
            version,
            config.rawImpressionsStorageParams.gcs.projectId,
          )
        },
      )

    val dispatcher =
      VidLabelingDispatcher(
        storageClient = storageClient,
        readEventDate = { blobUri ->
          val parquetBlobPath =
            if (fileSystemPath.isNullOrEmpty()) {
              blobUri
            } else {
              SelectedStorageClient.parseBlobUri(blobUri).key
            }
          readEventDateFromFooter(parquetStorageClient, parquetBlobPath)
        },
        readBlobMetadata = readBlobMetadata,
        rawImpressionUploadStub = rawImpressionUploadStub,
        rawImpressionUploadFilesStub = rawImpressionUploadFilesStub,
        correctionDetectionStub = correctionCandidateStub,
        rawImpressionUploadModelLineStub = rawImpressionUploadModelLineStub,
        rankIndexBlobStub = rankIndexBlobStub,
        modelLinesStub = modelLinesStub,
        dispatchSequencer = dispatchSequencer,
        dataProviderName = config.dataProvider,
        modelSuiteName = config.modelSuite,
        overrideModelLines = overrideModelLines,
        recoverySourceUpload = recoverySourceUpload,
        recoveryOperationId = evictionOperationId,
        modelLineConfigs = modelLineConfigs,
        footerReadConcurrency =
          VidLabelingDispatcher.resolveFooterReadConcurrency(
            System.getenv(VidLabelingDispatcher.FOOTER_READ_CONCURRENCY_ENV)
          ),
        rpcThrottlers = rpcThrottlers,
        getHealingOperation = { name ->
          try {
            VidLabelingMetadataReader.getHealingOperationWithSteps(
              uploadHealingOperationStub,
              name,
              rpcThrottlers.metadataRead,
            )
          } catch (e: StatusException) {
            if (e.status.code == Status.Code.NOT_FOUND) null else throw e
          }
        },
        readBlobVersionMetadata = createBlobVersionMetadataReader(doneBlobPath, readBlobMetadata),
        getCorrectionCandidate = { name ->
          correctionCandidateStub.getRawImpressionUploadCorrectionCandidate(
            getRawImpressionUploadCorrectionCandidateRequest { this.name = name }
          )
        },
      )

    return dispatcher
  }

  fun controlPlaneClients(
    dataProvider: String
  ): Pair<
    WorkItemsGrpcKt.WorkItemsCoroutineStub,
    WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub,
  > {
    val config =
      vidLabelingConfigsByDataProvider[dataProvider] ?: vidLabelingConfigs.configsList.first()
    val channel =
      VidLabelingFunctionHelpers.createInstrumentedChannel(
        config.controlPlaneConnection,
        controlPlaneTarget,
        controlPlaneCertHost,
        GrpcTelemetry.create(Instrumentation.openTelemetry),
      )
    return WorkItemsGrpcKt.WorkItemsCoroutineStub(channel) to
      WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub(channel)
  }

  suspend fun validateSource(input: VidLabelingDispatchInput): Boolean {
    val config =
      requireNotNull(vidLabelingConfigsByDataProvider[input.appParams.dataProvider]) {
        "No VID labeling configuration for this provider"
      }
    val uri = SelectedStorageClient.parseBlobUri(input.source.dataPath)
    if (fileSystemPath.isNullOrEmpty()) {
      require(
        config.rawImpressionsStorageParams.hasGcs() &&
          uri.scheme == "gs" &&
          uri.bucket == config.rawImpressionsStorageParams.gcs.bucketName &&
          config.rawImpressionsBlobPrefix.isNotEmpty() &&
          uri.key.startsWith(config.rawImpressionsBlobPrefix.trimEnd('/') + "/") &&
          uri.key.substringAfterLast('/') == "done"
      ) {
        "Source lies outside the provider's raw input path"
      }
    }
    val currentReader = createBlobMetadataReader(input.source.dataPath)
    val metadata =
      if (!fileSystemPath.isNullOrEmpty()) currentReader(uri.key)
      else
        try {
          createBlobVersionMetadataReader(input.source.dataPath, currentReader)(
            uri.key,
            input.source.generation,
          )
        } catch (e: MissingRetainedBlobVersionException) {
          // Ordinary notifications may outlive an overwritten, unretained generation.
          // Recovery must still find and validate the authorized exact version.
          if (
            !input.appParams.hasRecovery() &&
              currentReader(uri.key).generation != input.source.generation
          )
            return false
          throw e
        }
    if (!input.appParams.hasRecovery() && metadata.generation != input.source.generation)
      return false
    require(metadata.generation == input.source.generation) {
      "Dispatch source generation does not match storage"
    }
    require(metadata.createTime == input.source.createTime.toInstant()) {
      "Dispatch source creation time does not match storage"
    }
    return true
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private const val DATA_WATCHER_PATH_HEADER: String = "X-DataWatcher-Path"
    private const val DATA_WATCHER_GENERATION_HEADER: String = "X-DataWatcher-Generation"
    private const val OVERRIDE_MODEL_LINES_HEADER: String = "X-Override-Model-Lines"
    private const val RECOVERY_SOURCE_UPLOAD_HEADER: String = "X-Recovery-Source-Upload"
    private const val EVICTION_OPERATION_ID_HEADER: String = "X-Eviction-Operation-Id"
    private const val GOOGLE_PROJECT_ID_ENV = "GOOGLE_PROJECT_ID"

    private val modelLinesTarget: String = EnvVars.checkNotNullOrEmpty("MODEL_LINES_TARGET")
    private val modelLinesCertHost: String? = System.getenv("MODEL_LINES_CERT_HOST")
    private val modelRolloutsTarget: String = EnvVars.checkNotNullOrEmpty("MODEL_ROLLOUTS_TARGET")
    private val modelRolloutsCertHost: String? = System.getenv("MODEL_ROLLOUTS_CERT_HOST")
    private val modelShardsTarget: String = EnvVars.checkNotNullOrEmpty("MODEL_SHARDS_TARGET")
    private val modelShardsCertHost: String? = System.getenv("MODEL_SHARDS_CERT_HOST")
    private val rawImpressionUploadTarget: String =
      EnvVars.checkNotNullOrEmpty("RAW_IMPRESSION_UPLOAD_TARGET")
    private val rawImpressionUploadCertHost: String? =
      System.getenv("RAW_IMPRESSION_UPLOAD_CERT_HOST")
    private val controlPlaneTarget: String = EnvVars.checkNotNullOrEmpty("CONTROL_PLANE_TARGET")
    private val controlPlaneCertHost: String? = System.getenv("CONTROL_PLANE_CERT_HOST")
    private val vidLabelerQueueName: String = EnvVars.checkNotNullOrEmpty("VID_LABELER_QUEUE_NAME")
    private val poolAssignerQueueName: String =
      EnvVars.checkNotNullOrEmpty("POOL_ASSIGNER_QUEUE_NAME")

    private val fileSystemPath: String? = System.getenv("VID_LABELING_DISPATCHER_FILE_SYSTEM_PATH")

    private val configBlobKey: String = EnvVars.checkNotNullOrEmpty("CONFIG_BLOB_KEY")

    private val rpcThrottlers: VidLabelingRpcThrottlers by lazy {
      VidLabelingRpcThrottlersEnvironment.load()
    }

    private val vidLabelingConfigs: VidLabelingConfigs by lazy {
      runBlocking {
        EdpAggregatorConfig.getConfigAsProtoMessage(
          configBlobKey,
          VidLabelingConfigs.getDefaultInstance(),
        )
      }
    }

    private val vidLabelingConfigsByDataProvider: Map<String, VidLabelingConfig> by lazy {
      vidLabelingConfigs.configsList.associateBy { it.dataProvider }
    }

    /**
     * Builds a [ParquetStorageClient] over the raw-impression storage for footer-only reads (no
     * decryption). Mirrors [createStorageClient]'s FileSystem/GCS mode selection.
     */
    private fun createParquetStorageClient(doneBlobPath: String): ParquetStorageClient {
      return if (!fileSystemPath.isNullOrEmpty()) {
        ParquetStorageClient(
          Configuration(),
          Path(EnvVars.checkIsPath("VID_LABELING_DISPATCHER_FILE_SYSTEM_PATH")),
        )
      } else {
        val doneBlobUri = SelectedStorageClient.parseBlobUri(doneBlobPath)
        val projectId =
          requireNotNull(System.getenv(GOOGLE_PROJECT_ID_ENV)?.takeIf { it.isNotEmpty() }) {
            "$GOOGLE_PROJECT_ID_ENV must be set for GCS footer reads"
          }
        ParquetStorageClient(gcsHadoopConfiguration(projectId), Path("gs://${doneBlobUri.bucket}"))
      }
    }

    private fun createStorageClient(doneBlobPath: String): StorageClient {
      return if (!fileSystemPath.isNullOrEmpty()) {
        FileSystemStorageClient(
          File(EnvVars.checkIsPath("VID_LABELING_DISPATCHER_FILE_SYSTEM_PATH"))
        )
      } else {
        val doneBlobUri = SelectedStorageClient.parseBlobUri(doneBlobPath)
        GcsStorageClient(
          StorageOptions.newBuilder()
            .also { builder ->
              val projectId = System.getenv(GOOGLE_PROJECT_ID_ENV)
              if (!projectId.isNullOrEmpty()) {
                builder.setProjectId(projectId)
              }
            }
            .build()
            .service,
          doneBlobUri.bucket,
        )
      }
    }

    private fun createBlobMetadataReader(
      doneBlobPath: String
    ): suspend (String) -> RawImpressionBlobMetadata {
      if (!fileSystemPath.isNullOrEmpty()) {
        val storageRoot = File(EnvVars.checkIsPath("VID_LABELING_DISPATCHER_FILE_SYSTEM_PATH"))
        return { blobKey ->
          withContext(Dispatchers.IO) {
            val blobFile = storageRoot.resolve(blobKey)
            val attributes =
              Files.readAttributes(blobFile.toPath(), BasicFileAttributes::class.java)
            check(attributes.isRegularFile) {
              "Raw impression file disappeared before registration: $blobKey"
            }
            val generation = attributes.lastModifiedTime().toMillis()
            check(generation > 0L) { "Raw impression file has no modification time: $blobKey" }
            RawImpressionBlobMetadata(
              generation = generation,
              sizeBytes = attributes.size(),
              createTime = attributes.creationTime().toInstant(),
            )
          }
        }
      }
      val doneBlobUri = SelectedStorageClient.parseBlobUri(doneBlobPath)
      val storage: Storage =
        StorageOptions.newBuilder()
          .also { builder ->
            val projectId = System.getenv(GOOGLE_PROJECT_ID_ENV)
            if (!projectId.isNullOrEmpty()) {
              builder.setProjectId(projectId)
            }
          }
          .build()
          .service
      return { blobKey ->
        withContext(Dispatchers.IO) {
          val blob =
            checkNotNull(storage.get(BlobId.of(doneBlobUri.bucket, blobKey))) {
              "Raw impression blob disappeared before registration: $blobKey"
            }
          RawImpressionBlobMetadata(
            generation = blob.generation,
            sizeBytes = blob.size,
            createTime = blob.createTimeOffsetDateTime.toInstant(),
          )
        }
      }
    }

    private fun createBlobVersionMetadataReader(
      doneBlobPath: String,
      currentReader: suspend (String) -> RawImpressionBlobMetadata,
    ): suspend (String, Long) -> RawImpressionBlobMetadata {
      if (!fileSystemPath.isNullOrEmpty()) {
        return { key, generation ->
          currentReader(key).also {
            check(it.generation == generation) { "The retained raw-object version is unavailable" }
          }
        }
      }
      val doneBlobUri = SelectedStorageClient.parseBlobUri(doneBlobPath)
      val storage =
        StorageOptions.newBuilder()
          .also { builder ->
            System.getenv(GOOGLE_PROJECT_ID_ENV)
              ?.takeIf { it.isNotEmpty() }
              ?.let { builder.setProjectId(it) }
          }
          .build()
          .service
      return { key, generation ->
        withContext(Dispatchers.IO) {
          val blob =
            storage.get(BlobId.of(doneBlobUri.bucket, key, generation))
              ?: throw MissingRetainedBlobVersionException()
          RawImpressionBlobMetadata(
            blob.generation,
            blob.size,
            blob.createTimeOffsetDateTime.toInstant(),
          )
        }
      }
    }
  }
}

private class MissingRetainedBlobVersionException :
  IllegalStateException("The retained raw-object version is unavailable")
