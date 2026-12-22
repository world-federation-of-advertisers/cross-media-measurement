/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability

import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.StorageOptions
import io.grpc.ClientInterceptors
import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import io.opentelemetry.context.Context
import io.opentelemetry.extension.kotlin.asContextElement
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.io.File
import java.time.Clock
import java.time.Duration
import java.time.ZoneId
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventGroupActivitiesGrpcKt.EventGroupActivitiesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelLineEventTemplateVersions
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.common.EnvVars
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.grpcStatusCode
import org.wfanet.measurement.common.grpc.withShutdownTimeout
import org.wfanet.measurement.common.telemetry.XmmTraceAttributes
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfigs
import org.wfanet.measurement.config.edpaggregator.TransportLayerSecurityParams
import org.wfanet.measurement.edpaggregator.ConfigLoader
import org.wfanet.measurement.edpaggregator.ModelLineCutover
import org.wfanet.measurement.edpaggregator.dataavailability.CmmsEventGroupActivityPublisher
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySync
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySyncLeaseRunner
import org.wfanet.measurement.edpaggregator.dataavailability.EventGroupActivityPublisherMetrics
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadValidation
import org.wfanet.measurement.edpaggregator.dataavailability.GenerationMatchedBlobMetadataUpdater
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcDataAvailabilitySyncLeaseClient
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcManagedDoneObjectResolver
import org.wfanet.measurement.edpaggregator.dataavailability.ObsoleteDataAvailabilityWorkItemException
import org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling.VidLabelingRpcThrottlersEnvironment
import org.wfanet.measurement.edpaggregator.telemetry.EdpaTelemetry
import org.wfanet.measurement.edpaggregator.telemetry.Tracing
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineAvailabilitySynchronizedRequest
import org.wfanet.measurement.edpaggregator.vidlabeling.RequestIds
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.deploy.gcloud.workitems.WorkItemCloudFunction
import org.wfanet.measurement.securecomputation.deploy.gcloud.workitems.WorkItemInvocation
import org.wfanet.measurement.storage.BlobMetadataStorageClient
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

private data class ChannelKey(
  val tls: TransportLayerSecurityParams,
  val target: String,
  val hostName: String?,
)

data class GrpcChannels(
  val cmmsChannel: ManagedChannel,
  val impressionMetadataChannel: ManagedChannel,
)

private data class StorageAccess(
  val client: BlobMetadataStorageClient,
  val generationMatchedMetadataUpdater: GenerationMatchedBlobMetadataUpdater?,
)

internal data class TriggerDataSource(
  val storage: org.wfanet.measurement.config.edpaggregator.StorageParams,
  val edpImpressionPath: String,
)

internal fun selectTriggerDataSource(
  config: DataAvailabilitySyncConfig,
  doneBlobPath: String,
  fileSystemEnabled: Boolean = false,
): TriggerDataSource {
  val doneBlobUri = SelectedStorageClient.parseBlobUri(doneBlobPath)
  val candidates = buildList {
    add(TriggerDataSource(config.dataAvailabilityStorage, config.edpImpressionPath))
    config.externalImpressionPath.takeIf(String::isNotEmpty)?.let {
      add(TriggerDataSource(config.dataAvailabilityStorage, it))
    }
    config.vidLabeledImpressionPath.takeIf(String::isNotEmpty)?.let {
      add(TriggerDataSource(config.dataAvailabilityStorage, it))
    }
    config.modelLineDataSourcesMap.values.forEach { source ->
      add(TriggerDataSource(source.storage, source.edpImpressionPath))
    }
  }
  return requireNotNull(
    candidates
      .distinct()
      .filter { candidate ->
        val pathMatches =
          candidate.edpImpressionPath.isEmpty() ||
            doneBlobUri.key.startsWith("${candidate.edpImpressionPath}/")
        if (fileSystemEnabled) {
          pathMatches
        } else {
          candidate.storage.hasGcs() &&
            doneBlobUri.scheme == "gs" &&
            doneBlobUri.bucket == candidate.storage.gcs.bucketName &&
            pathMatches
        }
      }
      .maxByOrNull { it.edpImpressionPath.length }
  ) {
    "Done object $doneBlobPath is outside every configured impression data source"
  }
}

private fun Throwable.grpcStatusCodeFromCauseChain(): Status.Code? {
  var current: Throwable? = this
  while (current != null) {
    val statusCode = current.grpcStatusCode()
    if (statusCode != null) {
      return statusCode
    }
    current = current.cause
  }
  return null
}

/**
 * Cloud Function that synchronizes data availability state between ImpressionMetadataStorage and
 * the Kingdom.
 *
 * Invoked by DataWatcher for externally produced data or by a durable `WorkItem` for internally
 * labeled data. The function reads the new availability, synchronizes it with
 * ImpressionMetadataStorage, and updates the impression availability interval in the Kingdom.
 *
 * The "done" blob is expected to be written to the bucket under the prefix:
 * `/edp/<edp_name>/<unique_identifier>/[optional subfolder]`.
 *
 * ## Environment Variables
 * - `KINGDOM_TARGET`: Required. Target endpoint for the Kingdom service.
 * - `KINGDOM_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `CHANNEL_SHUTDOWN_DURATION_SECONDS`: Optional. gRPC channel shutdown timeout (default: 3s).
 * - `IMPRESSION_METADATA_TARGET`: Required. Target endpoint for the Impression Metadata service.
 * - `IMPRESSION_METADATA_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `SECURE_COMPUTATION_CONTROL_PLANE_TARGET`: Required for WorkItem processing. Target endpoint
 *   for the Secure Computation public API.
 * - `SECURE_COMPUTATION_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `DATA_AVAILABILITY_FILE_SYSTEM_PATH`: Optional. If set, enables `FileSystemStorageClient`
 *   instead of GCS. Used only in testing.
 *
 * ## Configuration
 * - DataWatcher requests provide a [DataAvailabilitySyncConfig] in the request body.
 * - WorkItems select a configured data provider from their application parameters.
 * - gRPC channels are created with mutual TLS using the provided certificate files.
 */
class DataAvailabilitySyncFunction() : WorkItemCloudFunction() {
  override fun isWorkItemRequest(request: HttpRequest): Boolean {
    logger.fine("Starting DataAvailabilitySyncFunction")
    return !request.getFirstHeader(DATA_WATHCER_PATH_HEADER).isPresent
  }

  override fun flushTelemetry() {
    EdpaTelemetry.flush()
  }

  override fun handleFailure(error: Exception, response: HttpResponse) {
    if (error.grpcStatusCodeFromCauseChain() in RETRYABLE_GRPC_STATUS_CODES) {
      logger.log(Level.WARNING, "Transient downstream gRPC failure", error)
      response.setStatusCode(503)
    } else {
      throw error
    }
  }

  private val fileSystemMetadata = ConcurrentHashMap<Pair<String, String>, FileSystemBlobMetadata>()

  private data class FileSystemBlobMetadata(
    val createTime: java.time.Instant?,
    val metadata: Map<String, String>,
  )

  init {
    EdpaTelemetry.ensureInitialized()
  }

  override fun serviceLegacyRequest(request: HttpRequest, response: HttpResponse) {
    val doneBlobPath = request.getFirstHeader(DATA_WATHCER_PATH_HEADER).get()
    val requestBody = request.reader.readText()
    val requestConfig =
      ConfigLoader.buildDataAvailabilitySyncConfig(requestBody, runtimeConfigs.configsList)
    val dataAvailabilitySyncConfig =
      trustedLegacyConfig(requestConfig, runtimeConfigs.configsList, fileSystemPath.isNullOrEmpty())
    if (
      dataAvailabilitySyncConfig.hasExternalLabeledValidation() &&
        SelectedStorageClient.parseBlobUri(doneBlobPath).key.substringAfterLast('/') != "done"
    ) {
      response.setStatusCode(400)
      response.writer.write("External availability requires a finalized done object")
      return
    }

    val dataAvailabilitySync = runBlocking {
      buildDataAvailabilitySync(
        externalSyncConfig(dataAvailabilitySyncConfig),
        doneBlobPath = doneBlobPath,
        availabilityImpressionPaths = availabilityImpressionPaths(dataAvailabilitySyncConfig),
      )
    }

    Tracing.withW3CTraceContext(request) {
      val generation =
        parseDataWatcherGeneration(
          request
            .getFirstHeader(VidLabelingTraceAttributes.DATA_WATCHER_GENERATION_HEADER)
            .orElse(null)
        )
      val objectIdentity = VidLabelingTraceAttributes.gcsObjectIdentity(doneBlobPath, generation)
      val attributes =
        Attributes.builder()
          .put(
            VidLabelingTraceAttributes.DATA_PROVIDER_NAME,
            dataAvailabilitySyncConfig.dataProvider,
          )
          .put(XmmTraceAttributes.LIFECYCLE_STAGE, "data_availability_sync")
          .put(XmmTraceAttributes.OUTCOME, "started")
          .also { builder ->
            request
              .getFirstHeader(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_HEADER)
              .ifPresent { builder.put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME, it) }
            request.getFirstHeader(VidLabelingTraceAttributes.MODEL_LINE_HEADER).ifPresent {
              builder.put(VidLabelingTraceAttributes.MODEL_LINE_NAME, it)
            }
            request.getFirstHeader(VidLabelingTraceAttributes.VID_LABELING_JOB_HEADER).ifPresent {
              builder.put(VidLabelingTraceAttributes.VID_LABELING_JOB_NAME, it)
            }
            builder
              .put(VidLabelingTraceAttributes.GCS_OBJECT_PATH_HASH, objectIdentity.pathHash)
              .put(VidLabelingTraceAttributes.GCS_OBJECT_GENERATION, objectIdentity.generation)
          }
          .build()
      Tracing.trace("edpa.data_availability.sync", attributes) {
        val outcome =
          runBlocking(Context.current().asContextElement()) {
            buildDataAvailabilitySyncLeaseRunner(dataAvailabilitySyncConfig).run(
              dataAvailabilitySyncConfig.dataProvider
            ) { lease ->
              val marker =
                if (dataAvailabilitySyncConfig.hasExternalLabeledValidation()) {
                  val path = SelectedStorageClient.parseBlobUri(doneBlobPath)
                  val source =
                    selectTriggerDataSource(
                      externalSyncConfig(dataAvailabilitySyncConfig),
                      doneBlobPath,
                    )
                  val blob = createStorageAccess(source.storage).client.getBlob(path.key)
                  checkNotNull(blob as? ConditionalOperationStorageClient.Blob) {
                    "Finalized upload marker is missing"
                  }
                } else null
              val syncGeneration = marker?.freshnessToken?.toLongOrNull() ?: generation
              require(marker == null || generation == 0L || generation == syncGeneration) {
                "Legacy request refers to a different marker generation"
              }
              dataAvailabilitySync.sync(
                doneBlobPath,
                dataAvailabilitySyncLease = lease.name,
                ensureLeaseActive = lease::invoke,
                doneBlobGeneration = syncGeneration,
                externalDoneBlobCreateTime = marker?.createTime,
              )
            }
          }
        Span.current().setAttribute(XmmTraceAttributes.OUTCOME, outcome.name.lowercase())
      }
    }
  }

  override suspend fun createWorkItemInvocation(workItem: WorkItem): WorkItemInvocation {
    val input = DataAvailabilitySyncWorkItem.parse(workItem)
    val providerConfig =
      runtimeConfigs.configsList.single { it.dataProvider == input.appParams.dataProvider }
    val internalPath = providerConfig.vidLabeledImpressionPath
    // Use the deployed policy even for managed triggers: they can extend external coverage.
    if (!input.isExternal) {
      require(internalPath.isNotBlank()) {
        "vid_labeled_impression_path is required for VID labeling WorkItems on " +
          providerConfig.dataProvider
      }
    }
    val config = providerConfig
    val grpcChannels = getOrCreateSharedChannels(config)
    val grpcTelemetry = GrpcTelemetry.create(Instrumentation.openTelemetry)
    val instrumentedMetadataChannel =
      ClientInterceptors.intercept(
        grpcChannels.impressionMetadataChannel,
        grpcTelemetry.newClientInterceptor(),
      )
    val instrumentedControlPlaneChannel =
      ClientInterceptors.intercept(
        getOrCreateSecureComputationChannel(config),
        grpcTelemetry.newClientInterceptor(),
      )
    val rawImpressionUploadFilesStub =
      RawImpressionUploadFileServiceCoroutineStub(instrumentedMetadataChannel)
    val rawImpressionUploadModelLinesStub =
      RawImpressionUploadModelLineServiceCoroutineStub(instrumentedMetadataChannel)
    val processor =
      DataAvailabilitySyncWorkItemProcessor(
        WorkItemsCoroutineStub(instrumentedControlPlaneChannel),
        WorkItemAttemptsCoroutineStub(instrumentedControlPlaneChannel),
        DataAvailabilitySyncLeaseRunner(
          GrpcDataAvailabilitySyncLeaseClient(
            DataAvailabilitySyncLeaseServiceCoroutineStub(instrumentedMetadataChannel)
          ),
          renewalDelay = { delay(it) },
        ),
        synchronize = { workItem, lease, onStage ->
          val discoveryMode =
            if (workItem.isExternal) {
              DataAvailabilitySync.DiscoveryMode.FolderScan
            } else {
              val rawImpressionBlobUris =
                listRawImpressionBlobUris(rawImpressionUploadFilesStub, workItem, globalThrottler)
              check(rawImpressionBlobUris.isNotEmpty()) {
                "No RawImpressionUploadFile rows matched the WorkItem event date"
              }
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                rawImpressionUpload = workItem.appParams.triggeringRawImpressionUpload,
                rawImpressionBlobUris = rawImpressionBlobUris,
                modelLine = workItem.appParams.modelLine,
                eventDate = workItem.eventDate,
              )
            }
          buildDataAvailabilitySync(
              if (workItem.isExternal) externalSyncConfig(config) else config,
              doneBlobPath = workItem.doneBlobUri,
              availabilityImpressionPaths =
                (availabilityImpressionPaths(providerConfig) + config.edpImpressionPath).distinct(),
            )
            .sync(
              workItem.doneBlobUri,
              dataAvailabilitySyncLease = lease.name,
              doneBlobGeneration = workItem.doneBlobGeneration,
              externalDoneBlobCreateTime =
                workItem.doneBlobCreateTime.takeIf {
                  workItem.isExternal && fileSystemPath.isNullOrEmpty()
                },
              discoveryMode = discoveryMode,
              onStage = onStage,
              ensureLeaseActive = lease::invoke,
            )
        },
        verifyDoneObject = { workItem ->
          if (workItem.appParams.triggeringRawImpressionUpload.isNotEmpty()) {
            val parent =
              try {
                globalThrottler.onReady {
                  rawImpressionUploadModelLinesStub.getRawImpressionUploadModelLine(
                    getRawImpressionUploadModelLineRequest {
                      name = workItem.rawImpressionUploadModelLineName
                    }
                  )
                }
              } catch (e: StatusException) {
                if (e.status.code == Status.Code.NOT_FOUND) {
                  throw IllegalArgumentException("WorkItem source model line does not exist", e)
                }
                throw IllegalStateException("Unable to read WorkItem source model line", e)
              }
            require(
              parent.name == workItem.rawImpressionUploadModelLineName &&
                parent.name.substringBefore("/rawImpressionUploadModelLines/") ==
                  workItem.appParams.triggeringRawImpressionUpload
            ) {
              "WorkItem source upload does not match its parent"
            }
            require(parent.cmmsModelLine == workItem.appParams.modelLine) {
              "WorkItem model line does not match its parent"
            }
            if (
              parent.state == RawImpressionUploadModelLine.State.FAILED &&
                parent.failureReason == RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
            ) {
              throw ObsoleteDataAvailabilityWorkItemException()
            }
            check(
              parent.state == RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING ||
                parent.state == RawImpressionUploadModelLine.State.COMPLETED
            ) {
              "WorkItem parent is not ready for availability synchronization"
            }
          }
          verifyWorkItemDoneObject(workItem, config)
        },
        markAvailabilitySynchronized = { workItem ->
          rawImpressionUploadModelLinesStub
            .markRawImpressionUploadModelLineAvailabilitySynchronized(
              markRawImpressionUploadModelLineAvailabilitySynchronizedRequest {
                name = workItem.rawImpressionUploadModelLineName
                eventDate = workItem.appParams.eventDate
                requestId =
                  RequestIds.forMarkRawImpressionUploadModelLineAvailabilitySynchronized(
                    workItem.rawImpressionUploadModelLineName,
                    workItem.eventDate.toString(),
                  )
              }
            )
        },
      )
    return processor.createInvocation(input, close = {})
  }

  private fun verifyWorkItemDoneObject(
    workItem: DataAvailabilitySyncWorkItem,
    config: DataAvailabilitySyncConfig,
  ) {
    val doneBlobUri = SelectedStorageClient.parseBlobUri(workItem.doneBlobUri)
    val sourceConfig = if (workItem.isExternal) externalSyncConfig(config) else config
    val triggerDataSource =
      selectTriggerDataSource(
        sourceConfig,
        workItem.doneBlobUri,
        fileSystemEnabled = !fileSystemPath.isNullOrEmpty(),
      )
    if (!workItem.isExternal) {
      val modelSource = config.modelLineDataSourcesMap[workItem.appParams.modelLine]
      if (modelSource != null) {
        require(
          triggerDataSource.edpImpressionPath == modelSource.edpImpressionPath &&
            triggerDataSource.storage.storageCase == modelSource.storage.storageCase &&
            (!modelSource.storage.hasGcs() ||
              triggerDataSource.storage.gcs.bucketName == modelSource.storage.gcs.bucketName)
        ) {
          "WorkItem source does not match its configured model-line data source"
        }
      }
    }
    if (workItem.isExternal) {
      require(doneBlobUri.scheme == "gs") { "External done object must use gs://" }
      require(doneBlobUri.bucket == triggerDataSource.storage.gcs.bucketName) {
        "External done object is outside the configured bucket"
      }
      val internalPath = config.vidLabeledImpressionPath
      require(
        internalPath.isEmpty() ||
          triggerDataSource.storage.gcs.bucketName !=
            config.dataAvailabilityStorage.gcs.bucketName ||
          (triggerDataSource.edpImpressionPath != internalPath &&
            !triggerDataSource.edpImpressionPath.startsWith("$internalPath/"))
      ) {
        "External done object is inside the VID Labeler output prefix"
      }
      val sourcePrefix = triggerDataSource.edpImpressionPath.trimEnd('/')
      val prefix = if (sourcePrefix.isEmpty()) "model-line/" else "$sourcePrefix/model-line/"
      require(doneBlobUri.key.startsWith(prefix)) {
        "External done object is outside the configured labeled-output prefix"
      }
      val parts = doneBlobUri.key.removePrefix(prefix).split('/')
      require(
        parts.size == 3 &&
          parts[0].isNotEmpty() &&
          parts[2] == "done" &&
          runCatching { java.time.LocalDate.parse(parts[1]) }.isSuccess
      ) {
        "External done object must identify a model line and event date"
      }
    }
    if (!fileSystemPath.isNullOrEmpty()) return
    require(doneBlobUri.scheme == "gs") { "WorkItem done object must use gs://" }
    val gcsConfig = triggerDataSource.storage.gcs
    val storage =
      StorageOptions.newBuilder()
        .also { builder ->
          gcsConfig.projectId.takeIf(String::isNotEmpty)?.let { builder.setProjectId(it) }
        }
        .build()
        .service
    val blob = storage.get(BlobId.of(gcsConfig.bucketName, doneBlobUri.key))
    validateWorkItemDoneObjectGeneration(blob?.generation, workItem.doneBlobGeneration)
  }

  private fun externalSyncConfig(config: DataAvailabilitySyncConfig): DataAvailabilitySyncConfig =
    if (config.externalImpressionPath.isEmpty()) config
    else config.toBuilder().setEdpImpressionPath(config.externalImpressionPath).build()

  private fun availabilityImpressionPaths(config: DataAvailabilitySyncConfig): List<String> =
    listOfNotNull(
        config.externalImpressionPath.ifEmpty { config.edpImpressionPath },
        config.vidLabeledImpressionPath.takeIf(String::isNotEmpty),
      )
      .distinct()

  private suspend fun buildDataAvailabilitySync(
    dataAvailabilitySyncConfig: DataAvailabilitySyncConfig,
    doneBlobPath: String? = null,
    availabilityImpressionPaths: List<String> =
      availabilityImpressionPaths(dataAvailabilitySyncConfig),
  ): DataAvailabilitySync {
    val triggerDataSource =
      doneBlobPath?.let {
        selectTriggerDataSource(
          dataAvailabilitySyncConfig,
          it,
          fileSystemEnabled = !fileSystemPath.isNullOrEmpty(),
        )
      }
        ?: TriggerDataSource(
          dataAvailabilitySyncConfig.dataAvailabilityStorage,
          dataAvailabilitySyncConfig.edpImpressionPath,
        )
    val storageAccess = createStorageAccess(triggerDataSource.storage)
    val grpcChannels = getOrCreateSharedChannels(dataAvailabilitySyncConfig)
    val grpcTelemetry = GrpcTelemetry.create(Instrumentation.openTelemetry)
    val instrumentedCmmsChannel =
      ClientInterceptors.intercept(grpcChannels.cmmsChannel, grpcTelemetry.newClientInterceptor())
    val eventGroupActivityPublisher =
      dataAvailabilitySyncConfig.eventGroupActivityPublishing
        .takeIf { dataAvailabilitySyncConfig.hasEventGroupActivityPublishing() }
        ?.let { publishingConfig ->
          val marketTimeZoneId = publishingConfig.marketTimeZone.id
          require(marketTimeZoneId.isNotEmpty()) {
            "event_group_activity_publishing.market_time_zone.id must not be empty"
          }
          require(publishingConfig.eventGroupMapBlobUri.isNotEmpty()) {
            "event_group_activity_publishing.event_group_map_blob_uri must not be empty"
          }
          val eventGroupMapBlobUri =
            SelectedStorageClient.parseBlobUri(publishingConfig.eventGroupMapBlobUri)
          val eventGroupMapStorageClient =
            MesosRecordIoStorageClient(
              SelectedStorageClient(
                blobUri = eventGroupMapBlobUri,
                rootDirectory =
                  if (publishingConfig.eventGroupMapStorage.hasFileSystem()) {
                    File(
                      checkNotNull(fileSystemPath) {
                        "DATA_AVAILABILITY_FILE_SYSTEM_PATH must be set for file storage"
                      }
                    )
                  } else {
                    null
                  },
                projectId = publishingConfig.eventGroupMapStorage.gcs.projectId,
              )
            )
          CmmsEventGroupActivityPublisher(
            EventGroupActivitiesCoroutineStub(instrumentedCmmsChannel),
            eventGroupMapStorageClient,
            eventGroupMapBlobUri.key,
            dataAvailabilitySyncConfig.dataProvider,
            ZoneId.of(marketTimeZoneId),
            EventGroupActivityPublisherMetrics(Instrumentation.meter),
            throttler = globalThrottler,
          )
        }
    val instrumentedMetadataChannel =
      ClientInterceptors.intercept(
        grpcChannels.impressionMetadataChannel,
        grpcTelemetry.newClientInterceptor(),
      )
    val modelLines = ModelLinesCoroutineStub(instrumentedCmmsChannel)
    val validation =
      ExternalLabeledUploadValidation.fromConfig(
        dataAvailabilitySyncConfig,
        { bucket -> GcsStorageClient(StorageOptions.getDefaultInstance().service, bucket) },
      ) { modelLine ->
        globalThrottler.resolveModelVersion {
          ModelLineEventTemplateVersions.resolve(
            modelLines.getModelLine(getModelLineRequest { name = modelLine })
          )
        }
      }
    return DataAvailabilitySync(
      triggerDataSource.edpImpressionPath,
      storageAccess.client,
      DataProvidersCoroutineStub(instrumentedCmmsChannel),
      ImpressionMetadataServiceCoroutineStub(
        ClientInterceptors.intercept(
          grpcChannels.impressionMetadataChannel,
          grpcTelemetry.newClientInterceptor(),
        )
      ),
      dataAvailabilitySyncConfig.dataProvider,
      globalThrottler,
      impressionMetadataBatchSize = impressionMetadataBatchSize,
      errorIfGapsExist = dataAvailabilitySyncConfig.errorIfGapsExist,
      modelLineCutovers =
        dataAvailabilitySyncConfig.modelLineCutoversList.map(ModelLineCutover::from),
      modelLineDataSources =
        dataAvailabilitySyncConfig.modelLineDataSourcesMap.mapValues { (_, source) ->
          DataAvailabilitySync.ModelLineDataSource(
            storageClient = createStorageAccess(source.storage).client,
            edpImpressionPath = source.edpImpressionPath,
            storageBaseUri = "gs://${source.storage.gcs.bucketName}",
          )
        },
      modelLineMap =
        dataAvailabilitySyncConfig.modelLineMapMap.mapValues { it.value.modelLinesList },
      hiddenModelLines = dataAvailabilitySyncConfig.hiddenModelLinesList.toSet(),
      publishEventGroupActivities = eventGroupActivityPublisher?.let { it::publish },
      availabilityImpressionPaths =
        (availabilityImpressionPaths + triggerDataSource.edpImpressionPath).distinct(),
      generationMatchedMetadataUpdater = storageAccess.generationMatchedMetadataUpdater,
      externalValidation = validation,
      managedDoneObjectResolver = {
        GrpcManagedDoneObjectResolver(
          dataAvailabilitySyncConfig.dataProvider,
          RawImpressionUploadServiceCoroutineStub(instrumentedMetadataChannel),
          RawImpressionUploadModelLineServiceCoroutineStub(instrumentedMetadataChannel),
          RawImpressionUploadFileServiceCoroutineStub(instrumentedMetadataChannel),
          VidLabelingJobServiceCoroutineStub(instrumentedMetadataChannel),
          ownerReadThrottler,
        )
      },
    )
  }

  private fun buildDataAvailabilitySyncLeaseRunner(
    dataAvailabilitySyncConfig: DataAvailabilitySyncConfig
  ): DataAvailabilitySyncLeaseRunner {
    val grpcTelemetry = GrpcTelemetry.create(Instrumentation.openTelemetry)
    val instrumentedMetadataChannel =
      ClientInterceptors.intercept(
        getOrCreateSharedChannels(dataAvailabilitySyncConfig).impressionMetadataChannel,
        grpcTelemetry.newClientInterceptor(),
      )
    return DataAvailabilitySyncLeaseRunner(
      GrpcDataAvailabilitySyncLeaseClient(
        DataAvailabilitySyncLeaseServiceCoroutineStub(instrumentedMetadataChannel)
      ),
      renewalDelay = { delay(it) },
    )
  }

  /** Creates a storage client and matching metadata updater for the configured backend. */
  private fun createStorageAccess(
    storageParams: org.wfanet.measurement.config.edpaggregator.StorageParams
  ): StorageAccess {
    return if (!fileSystemPath.isNullOrEmpty()) {
      val delegate =
        FileSystemStorageClient(File(EnvVars.checkIsPath("DATA_AVAILABILITY_FILE_SYSTEM_PATH")))
      StorageAccess(FileSystemBlobMetadataStorageClient(delegate, fileSystemMetadata), null)
    } else {
      val gcsConfig = storageParams.gcs
      val storage =
        StorageOptions.newBuilder()
          .also {
            if (gcsConfig.projectId.isNotEmpty()) {
              it.setProjectId(gcsConfig.projectId)
            }
          }
          .build()
          .service
      StorageAccess(
        GcsStorageClient(storage, gcsConfig.bucketName),
        GcsGenerationMatchedBlobMetadataUpdater(storage, gcsConfig.bucketName),
      )
    }
  }

  /** Provides custom metadata for the filesystem backend used by function tests. */
  private class FileSystemBlobMetadataStorageClient(
    private val delegate: ConditionalOperationStorageClient,
    private val storedMetadata: ConcurrentHashMap<Pair<String, String>, FileSystemBlobMetadata>,
  ) : BlobMetadataStorageClient, ConditionalOperationStorageClient by delegate {
    override suspend fun getBlob(blobKey: String): StorageClient.Blob? =
      delegate.getBlob(blobKey)?.let(::wrap)

    override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> =
      delegate.listBlobs(prefix).map(::wrap)

    override suspend fun updateBlobMetadata(
      blobKey: String,
      customCreateTime: java.time.Instant?,
      metadata: Map<String, String>,
    ) {
      val blob = checkNotNull(delegate.getBlob(blobKey)) { "Metadata target does not exist" }
      val version = blob as ConditionalOperationStorageClient.Blob
      storedMetadata.compute(blobKey to version.freshnessToken) { _, previous ->
        FileSystemBlobMetadata(
          customCreateTime ?: previous?.createTime,
          previous?.metadata.orEmpty() + metadata,
        )
      }
    }

    private fun wrap(blob: StorageClient.Blob): StorageClient.Blob {
      val version = blob as ConditionalOperationStorageClient.Blob
      val saved = storedMetadata[blob.blobKey to version.freshnessToken]
      return object : ConditionalOperationStorageClient.Blob by version {
        override val metadata = version.metadata + saved?.metadata.orEmpty()
        override val createTime = saved?.createTime ?: version.createTime
      }
    }
  }

  companion object {
    private val RETRYABLE_GRPC_STATUS_CODES =
      setOf(
        Status.Code.ABORTED,
        Status.Code.DEADLINE_EXCEEDED,
        Status.Code.RESOURCE_EXHAUSTED,
        Status.Code.UNAVAILABLE,
      )
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private const val CHANNEL_SHUTDOWN_DURATION_SECONDS: Long = 3L
    private const val THROTTLER_DURATION_MILLIS = 1000L
    private val throttlerDuration =
      Duration.ofMillis(System.getenv("THROTTLER_MILLIS")?.toLong() ?: THROTTLER_DURATION_MILLIS)

    private const val DATA_WATHCER_PATH_HEADER: String = "X-DataWatcher-Path"

    private val kingdomTarget = EnvVars.checkNotNullOrEmpty("KINGDOM_TARGET")
    private val kingdomCertHost: String? = System.getenv("KINGDOM_CERT_HOST")
    private val channelShutdownDuration =
      Duration.ofSeconds(
        System.getenv("CHANNEL_SHUTDOWN_DURATION_SECONDS")?.toLong()
          ?: CHANNEL_SHUTDOWN_DURATION_SECONDS
      )

    private val impressionMetadataTarget = EnvVars.checkNotNullOrEmpty("IMPRESSION_METADATA_TARGET")
    private val impressionMetadataCertHost: String? = System.getenv("IMPRESSION_METADATA_CERT_HOST")

    private val secureComputationControlPlaneTarget: String? =
      System.getenv("SECURE_COMPUTATION_CONTROL_PLANE_TARGET")
    private val secureComputationCertHost: String? = System.getenv("SECURE_COMPUTATION_CERT_HOST")

    private val fileSystemPath: String? = System.getenv("DATA_AVAILABILITY_FILE_SYSTEM_PATH")

    private val globalThrottler =
      DataAvailabilitySyncThrottler(Clock.systemUTC(), throttlerDuration)
    private val ownerReadThrottler by lazy {
      VidLabelingRpcThrottlersEnvironment.load().metadataRead
    }
    private const val DEFAULT_IMPRESSION_METADATA_BATCH_SIZE = 100
    private val impressionMetadataBatchSize =
      System.getenv("IMPRESSION_METADATA_BATCH_SIZE")?.toIntOrNull()?.takeIf { it > 0 }
        ?: DEFAULT_IMPRESSION_METADATA_BATCH_SIZE

    private val channelCache = ConcurrentHashMap<ChannelKey, ManagedChannel>()

    private val configBlobKey: String =
      requireNotNull(System.getenv("CONFIG_BLOB_KEY")) {
        "CONFIG_BLOB_KEY environment variable must be set"
      }
    private val runtimeConfigs: DataAvailabilitySyncConfigs = runBlocking {
      EdpAggregatorConfig.getConfigAsProtoMessage(
        configBlobKey,
        DataAvailabilitySyncConfigs.getDefaultInstance(),
      )
    }

    /**
     * Creates a gRPC [ManagedChannel] configured with mutual TLS authentication.
     *
     * This function loads the client certificate, private key, and trusted root certificates from
     * the file paths defined in [connecionParams]. It then uses these credentials to build a secure
     * channel to the given [target].
     *
     * Optionally, a [hostName] can be provided to override the default authority used for TLS host
     * verification.
     *
     * The returned channel is configured with a shutdown timeout defined by
     * [channelShutdownDuration].
     *
     * @param connecionParams the TLS parameters containing file paths for the client certificate,
     *   private key, and certificate collection.
     * @param target the server target (e.g., "host:port") to connect to.
     * @param hostName an optional hostname override for TLS verification.
     * @return a [ManagedChannel] secured with mutual TLS authentication.
     * @throws IllegalArgumentException if any required certificate file path is missing or invalid.
     */
    // @TODO(@marcopremier): This function should be reused across Cloud Functions.
    fun createPublicChannel(
      connecionParams: TransportLayerSecurityParams,
      target: String,
      hostName: String?,
    ): ManagedChannel {
      val signingCerts =
        SigningCerts.fromPemFiles(
          certificateFile = checkNotNull(File(connecionParams.certFilePath)),
          privateKeyFile = checkNotNull(File(connecionParams.privateKeyFilePath)),
          trustedCertCollectionFile = checkNotNull(File(connecionParams.certCollectionFilePath)),
        )
      val publicChannel =
        buildMutualTlsChannel(target, signingCerts, hostName)
          .withShutdownTimeout(channelShutdownDuration)

      return publicChannel
    }

    /**
     * Retrieves gRPC channels for CMMS and ImpressionMetadata based on the TLS configuration in
     * [dataAvailabilitySyncConfig].
     *
     * Channels are cached and keyed by their TLS parameters, target, and optional hostname
     * override. A new channel is created only when no matching entry exists in the cache.
     *
     * @return A pair of [ManagedChannel] instances for (CMMS, ImpressionMetadata).
     */
    fun getOrCreateSharedChannels(
      dataAvailabilitySyncConfig: DataAvailabilitySyncConfig
    ): GrpcChannels {
      val cmmsChannelKey =
        ChannelKey(dataAvailabilitySyncConfig.cmmsConnection, kingdomTarget, kingdomCertHost)
      val impressionsChannelKey =
        ChannelKey(
          dataAvailabilitySyncConfig.impressionMetadataStorageConnection,
          impressionMetadataTarget,
          impressionMetadataCertHost,
        )

      val cmmsChannel =
        channelCache.computeIfAbsent(cmmsChannelKey) {
          logger.info("Creating new CMMS channel for TLS params: $cmmsChannelKey")
          createPublicChannel(
            dataAvailabilitySyncConfig.cmmsConnection,
            kingdomTarget,
            kingdomCertHost,
          )
        }

      val impressionChannel =
        channelCache.computeIfAbsent(impressionsChannelKey) {
          logger.info(
            "Creating new ImpressionMetadata channel for TLS params: $impressionsChannelKey"
          )
          createPublicChannel(
            dataAvailabilitySyncConfig.impressionMetadataStorageConnection,
            impressionMetadataTarget,
            impressionMetadataCertHost,
          )
        }

      return GrpcChannels(cmmsChannel = cmmsChannel, impressionMetadataChannel = impressionChannel)
    }

    fun getOrCreateSecureComputationChannel(
      dataAvailabilitySyncConfig: DataAvailabilitySyncConfig
    ): ManagedChannel {
      val target =
        requireNotNull(secureComputationControlPlaneTarget) {
          "SECURE_COMPUTATION_CONTROL_PLANE_TARGET is required for WorkItem processing"
        }
      val connection = requireSecureComputationControlPlaneConnection(dataAvailabilitySyncConfig)
      val channelKey = ChannelKey(connection, target, secureComputationCertHost)
      return channelCache.computeIfAbsent(channelKey) {
        createPublicChannel(connection, target, secureComputationCertHost)
      }
    }
  }
}

internal fun requireSecureComputationControlPlaneConnection(
  config: DataAvailabilitySyncConfig
): TransportLayerSecurityParams {
  require(config.hasSecureComputationControlPlaneConnection()) {
    "secure_computation_control_plane_connection is required for WorkItem processing"
  }
  return config.secureComputationControlPlaneConnection
}

internal suspend fun listRawImpressionBlobUris(
  stub: RawImpressionUploadFileServiceCoroutineStub,
  workItem: DataAvailabilitySyncWorkItem,
  throttler: Throttler,
): List<String> {
  val blobUris = mutableListOf<String>()
  var pageToken = ""
  do {
    val response =
      throttler.onReady {
        stub.listRawImpressionUploadFiles(
          listRawImpressionUploadFilesRequest {
            parent = workItem.appParams.triggeringRawImpressionUpload
            pageSize = RAW_IMPRESSION_UPLOAD_FILE_PAGE_SIZE
            this.pageToken = pageToken
          }
        )
      }
    blobUris +=
      response.rawImpressionUploadFilesList
        .filter { it.eventDate.toLocalDate() == workItem.eventDate }
        .map { it.blobUri }
    pageToken = response.nextPageToken
  } while (pageToken.isNotEmpty())
  return blobUris.distinct()
}

private const val RAW_IMPRESSION_UPLOAD_FILE_PAGE_SIZE = 1000

internal fun parseDataWatcherGeneration(value: String?): Long {
  val generation =
    requireNotNull(value?.toLongOrNull()) {
      "${VidLabelingTraceAttributes.DATA_WATCHER_GENERATION_HEADER} must contain a generation"
    }
  require(generation > 0L) {
    "${VidLabelingTraceAttributes.DATA_WATCHER_GENERATION_HEADER} must be positive"
  }
  return generation
}

internal fun validateWorkItemDoneObjectGeneration(actual: Long?, expected: Long) {
  require(actual == expected) { "WorkItem done object generation is not available" }
}

/** Keeps the model read independent of a publication that is waiting for its result. */
internal class DataAvailabilitySyncThrottler(clock: Clock, interval: Duration) : Throttler {
  private val sync = MinimumIntervalThrottler(clock, interval)
  private val modelRead = MinimumIntervalThrottler(clock, interval)

  override suspend fun <T> onReady(block: suspend () -> T): T = sync.onReady(block)

  suspend fun resolveModelVersion(read: suspend () -> Int): Int = modelRead.onReady(read)
}

/** Legacy callers cannot override the deployed provider's storage, TLS, or validation policy. */
internal fun trustedLegacyConfig(
  request: DataAvailabilitySyncConfig,
  deployed: List<DataAvailabilitySyncConfig>,
  useCloudStorage: Boolean = true,
): DataAvailabilitySyncConfig {
  if (!useCloudStorage && deployed.none { it.hasExternalLabeledValidation() }) {
    return request.toBuilder().clearExternalLabeledValidation().build()
  }
  val config =
    deployed.singleOrNull { it.dataProvider == request.dataProvider }
      ?: throw IllegalArgumentException("DataProvider has no deployed availability configuration")
  return config
}
