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

import com.google.cloud.functions.HttpFunction
import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.cloud.storage.StorageOptions
import com.google.type.Date
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.io.IOException
import java.time.Duration
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.EnvVars
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.edpaggregator.DataWatcherConfigTypes
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfig
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.config.securecomputation.DataWatcherConfig
import org.wfanet.measurement.edpaggregator.service.RawImpressionUploadKey
import org.wfanet.measurement.edpaggregator.service.UploadHealingOperationKey
import org.wfanet.measurement.edpaggregator.telemetry.EdpaTelemetry
import org.wfanet.measurement.edpaggregator.telemetry.Tracing
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItemPublisher
import org.wfanet.measurement.edpaggregator.vidlabeling.RawImpressionUploadManifestClassifier
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingScheduledRunMetrics
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.CorrectionManifestReader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneBlobReplayer
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneObjectMetadata
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneObjectMetadataReader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.EvictUploader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.GrpcCorrectionCandidateCleaner
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.GrpcHealingOperationStore
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.RawImpressionUploadCorrectionPlanner
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.RecoverUploader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.VidLabelingHealingController
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.VidLabelingHealingControllerEventSink
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.datawatcher.DataWatcher
import org.wfanet.measurement.securecomputation.datawatcher.WatchedBlobs

/** Scheduled Cloud Function for automatic VID-labeling correction progression. */
class VidLabelingHealingControllerFunction(
  private val scheduledMetrics: VidLabelingScheduledRunMetrics = VidLabelingScheduledRunMetrics(),
  private val runController: suspend () -> VidLabelingHealingController.RunResult = {
    controller.run()
  },
) : HttpFunction {
  override fun service(request: HttpRequest, response: HttpResponse) {
    var completed = false
    try {
      val result =
        Tracing.withW3CTraceContext(request) {
          runBlocking {
            Tracing.traceSuspending("VidLabelingHealingControllerFunction") { runController() }
          }
        }
      completed = result.failedDataProviders == 0 && result.recoveryChecksCompleted
      response.setStatusCode(204)
    } finally {
      scheduledMetrics.record(VidLabelingScheduledRunMetrics.Task.HEALING, null, completed)
      EdpaTelemetry.flush()
    }
  }

  companion object {
    init {
      EdpaTelemetry.ensureInitialized()
    }

    private val storage: Storage by lazy { StorageOptions.getDefaultInstance().service }
    private val grpcTelemetry by lazy { GrpcTelemetry.create(Instrumentation.openTelemetry) }
    private val rawApiTarget by lazy { EnvVars.checkNotNullOrEmpty("RAW_IMPRESSION_UPLOAD_TARGET") }
    private val rawApiCertHost by lazy { System.getenv("RAW_IMPRESSION_UPLOAD_CERT_HOST") }
    private val controlPlaneTarget by lazy { EnvVars.checkNotNullOrEmpty("CONTROL_PLANE_TARGET") }
    private val controlPlaneCertHost by lazy { System.getenv("CONTROL_PLANE_CERT_HOST") }
    private val retention by lazy {
      Duration.ofDays(System.getenv("HEALING_RETENTION_DAYS")?.toLong() ?: 90L)
    }
    private val stallTimeout by lazy {
      Duration.ofMinutes(System.getenv("HEALING_STALL_MINUTES")?.toLong() ?: 60L)
    }

    private val vidLabelingConfigs: List<VidLabelingConfig> by lazy {
      runBlocking {
          EdpAggregatorConfig.getConfigAsProtoMessage(
            EnvVars.checkNotNullOrEmpty("CONFIG_BLOB_KEY"),
            VidLabelingConfigs.getDefaultInstance(),
          )
        }
        .configsList
        .also { require(it.isNotEmpty()) { "VidLabelingConfigs must not be empty" } }
    }
    private val dataWatcherConfig: DataWatcherConfig by lazy {
      runBlocking {
        EdpAggregatorConfig.getConfigAsProtoMessage(
          EnvVars.checkNotNullOrEmpty("DATA_WATCHER_CONFIG_BLOB_KEY"),
          DataWatcherConfig.getDefaultInstance(),
          DataWatcherConfigTypes.registry,
        )
      }
    }

    private val rpcThrottlers by lazy { VidLabelingRpcThrottlersEnvironment.load() }

    private val controller: VidLabelingHealingController by lazy {
      val firstConfig = vidLabelingConfigs.first()
      require(
        vidLabelingConfigs.all {
          it.rawImpressionMetadataStorageConnection ==
            firstConfig.rawImpressionMetadataStorageConnection
        }
      ) {
        "Healing controller requires one shared RawImpressionMetadata endpoint"
      }
      val rawChannel =
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          firstConfig.rawImpressionMetadataStorageConnection,
          rawApiTarget,
          rawApiCertHost,
          grpcTelemetry,
        )
      val uploads = RawImpressionUploadServiceCoroutineStub(rawChannel)
      val files = RawImpressionUploadFileServiceCoroutineStub(rawChannel)
      val modelLines = RawImpressionUploadModelLineServiceCoroutineStub(rawChannel)
      val ranks = RankIndexBlobServiceCoroutineStub(rawChannel)
      val impressionMetadata = ImpressionMetadataServiceCoroutineStub(rawChannel)
      val candidates = RawImpressionUploadCorrectionCandidateServiceCoroutineStub(rawChannel)
      val candidateCleaner = GrpcCorrectionCandidateCleaner(candidates, rpcThrottlers)
      val operations = UploadHealingOperationServiceCoroutineStub(rawChannel)
      val operationStore = GrpcHealingOperationStore(operations, rpcThrottlers)
      val labeledOutputStore = GcsLabeledOutputStore(storage)
      val workItemsClients =
        vidLabelingConfigs.associate { config ->
          val controlPlaneChannel =
            VidLabelingFunctionHelpers.createInstrumentedChannel(
              config.controlPlaneConnection,
              controlPlaneTarget,
              controlPlaneCertHost,
              grpcTelemetry,
            )
          config.dataProvider to WorkItemsCoroutineStub(controlPlaneChannel)
        }
      val watchers =
        workItemsClients.mapValues { (_, workItemsClient) ->
          DataWatcher(
            workItemsClient,
            dataWatcherConfig.watchedPathsList,
            controlPlaneThrottler = rpcThrottlers.controlPlane,
          )
        }
      val evictors =
        vidLabelingConfigs.associate { config ->
          config.dataProvider to
            EvictUploader(
              uploads,
              modelLines,
              ranks,
              files,
              impressionMetadata,
              labeledOutputPrefix(config),
              labeledOutputStore::getGeneration,
              labeledOutputStore::delete,
              labeledOutputStore::readBlobDetails,
              labeledOutputStore::listGenerations,
              rpcThrottlers = rpcThrottlers,
            )
        }
      val recoverUploader =
        RecoverUploader(
          uploads,
          modelLines,
          ranks,
          getHealingOperation = { name ->
            rpcThrottlers.metadataRead.onReady {
              operations.getUploadHealingOperation(
                getUploadHealingOperationRequest { this.name = name }
              )
            }
          },
          rewriteDoneBlob = GcsDoneBlobRecoveryWriter(storage)::rewrite,
          rpcThrottlers = rpcThrottlers,
        )
      return@lazy VidLabelingHealingController(
        vidLabelingConfigs.map {
          VidLabelingHealingController.DataProviderConfig(
            it.dataProvider,
            labeledOutputPrefix(it),
            retention,
            stallTimeout,
          )
        },
        candidates,
        candidateCleaner,
        operationStore,
        uploads,
        files,
        modelLines,
        ranks,
        plannerFactory = { config ->
          RawImpressionUploadCorrectionPlanner(
            planCorrection = { owners, cutoff, operationId ->
              evictors.getValue(config.name).planCorrection(owners, cutoff, operationId)
            }
          )
        },
        evictionExecutorFactory = { evictors.getValue(it.name) },
        manifestReader = GcsCorrectionManifestReader(storage),
        doneBlobReplayerFactory = { config ->
          DataWatcherDoneBlobReplayer(
            watchers.getValue(config.name),
            GcsDoneObjectMetadataReader(storage)::readVersion,
            rpcThrottlers.metadataRead,
          )
        },
        recoveryExecutorFactory = { recoverUploader },
        dataAvailabilitySyncWorkItemPublisher =
          DataAvailabilitySyncWorkItemPublisher(
            createWorkItem = { dataProvider, request ->
              workItemsClients.getValue(dataProvider).createWorkItem(request)
            },
            controlPlaneThrottler = rpcThrottlers.controlPlane,
            getWorkItem = { dataProvider, name ->
              workItemsClients
                .getValue(dataProvider)
                .getWorkItem(getWorkItemRequest { this.name = name })
            },
            retryWorkItem = { dataProvider, request ->
              workItemsClients.getValue(dataProvider).retryWorkItem(request)
            },
          ),
        doneObjectMetadataReader = GcsDoneObjectMetadataReader(storage),
        traceContextProvider = Tracing::currentW3CTraceContext,
        eventSink = HealingMetrics(),
        rpcThrottlers = rpcThrottlers,
      )
    }

    private fun labeledOutputPrefix(config: VidLabelingConfig): String {
      require(config.vidLabeledImpressionsStorageParams.hasGcs())
      return "gs://${config.vidLabeledImpressionsStorageParams.gcs.bucketName}/" +
        config.edpImpressionPath.trim('/')
    }
  }
}

internal class GcsDoneObjectMetadataReader(private val storage: Storage) :
  DoneObjectMetadataReader {
  suspend fun readVersion(uri: String, generation: Long): DoneObjectMetadata? {
    val parsed = GcsUri.parse(uri)
    return withContext(Dispatchers.IO) {
      val blob =
        try {
          storage.get(BlobId.of(parsed.bucket, parsed.key, generation))
        } catch (e: StorageException) {
          if (e.isRetryable) throw IOException("Unable to read approved done-object metadata", e)
          throw e
        }
      blob?.let {
        DoneObjectMetadata(it.generation, checkNotNull(it.createTimeOffsetDateTime).toInstant())
      }
    }
  }

  override suspend fun read(uri: String): DoneObjectMetadata? {
    val parsed = GcsUri.parse(uri)
    return withContext(Dispatchers.IO) {
      storage.get(BlobId.of(parsed.bucket, parsed.key))?.let { blob ->
        DoneObjectMetadata(
          blob.generation,
          checkNotNull(blob.createTimeOffsetDateTime) { "Done object metadata has no create time" }
            .toInstant(),
        )
      }
    }
  }
}

internal class GcsLabeledOutputStore(private val storage: Storage) {
  suspend fun getGeneration(uri: String): Long? =
    withContext(Dispatchers.IO) {
      val parsed = GcsUri.parse(uri)
      storage.get(BlobId.of(parsed.bucket, parsed.key))?.generation
    }

  suspend fun readBlobDetails(uri: String, generation: Long): BlobDetails? =
    withContext(Dispatchers.IO) {
      val parsed = GcsUri.parse(uri)
      try {
        BlobDetails.parseFrom(
          storage.readAllBytes(BlobId.of(parsed.bucket, parsed.key, generation))
        )
      } catch (e: StorageException) {
        if (e.code != 404) throw e
        null
      }
    }

  suspend fun delete(uri: String, generation: Long): Boolean =
    withContext(Dispatchers.IO) {
      val parsed = GcsUri.parse(uri)
      storage.delete(BlobId.of(parsed.bucket, parsed.key, generation))
    }

  /** Returns the live generation of every object whose URI starts with [prefixUri]. */
  suspend fun listGenerations(prefixUri: String): Map<String, Long> =
    withContext(Dispatchers.IO) {
      val parsed = GcsUri.parse(prefixUri)
      storage
        .list(parsed.bucket, Storage.BlobListOption.prefix(parsed.key))
        .iterateAll()
        .associate { "gs://${parsed.bucket}/${it.name}" to it.generation }
    }
}

/** Writes retry-safe recovery generations for raw done objects. */
internal class GcsDoneBlobRecoveryWriter(private val storage: Storage) {
  suspend fun rewrite(
    doneBlobUri: String,
    expectedGeneration: Long,
    metadata: Map<String, String>,
  ): Long =
    withContext(Dispatchers.IO) {
      val done = GcsUri.parse(doneBlobUri)
      val blobId = BlobId.of(done.bucket, done.key)
      val current = checkNotNull(storage.get(blobId)) { "$doneBlobUri does not exist" }
      val currentMetadata = current.metadata.orEmpty()
      val legacyOperationName =
        RawImpressionUploadKey.fromName(
            currentMetadata[WatchedBlobs.RECOVERY_SOURCE_UPLOAD_KEY].orEmpty()
          )
          ?.let { source ->
            currentMetadata[WatchedBlobs.EVICTION_OPERATION_ID_KEY]
              ?.takeIf { it.isNotEmpty() }
              ?.let { UploadHealingOperationKey(source.parentKey, it).toName() }
          }
      val matchingRecovery =
        current.generation > 0L &&
          current.generation != expectedGeneration &&
          metadata.all { (key, value) ->
            currentMetadata[key] == value ||
              key == WatchedBlobs.UPLOAD_HEALING_OPERATION_KEY &&
                key !in currentMetadata &&
                legacyOperationName == value
          }
      check(current.generation == expectedGeneration || matchingRecovery) {
        "$doneBlobUri is at generation ${current.generation}, not $expectedGeneration"
      }
      if (matchingRecovery) return@withContext current.generation
      currentCoroutineContext().ensureActive()
      val blobInfo = BlobInfo.newBuilder(blobId).setMetadata(currentMetadata + metadata).build()
      storage
        .create(
          blobInfo,
          ByteArray(0),
          Storage.BlobTargetOption.generationMatch(current.generation),
        )
        .generation
    }
}

internal class GcsCorrectionManifestReader(private val storage: Storage) :
  CorrectionManifestReader {
  override suspend fun read(
    doneBlobUri: String,
    doneBlobGeneration: Long,
    persistedManifest: Collection<RawImpressionUploadManifestClassifier.File>,
  ): Collection<RawImpressionUploadManifestClassifier.File> =
    withContext(Dispatchers.IO) {
      val done = GcsUri.parse(doneBlobUri)
      val current =
        checkNotNull(storage.get(done.bucket, done.key)) { "$doneBlobUri does not exist" }
      check(current.generation == doneBlobGeneration) { "$doneBlobUri generation changed" }
      val prefix =
        done.key.substringBeforeLast('/', missingDelimiterValue = "").let {
          if (it.isEmpty()) "" else "$it/"
        }
      val persistedByIdentity = persistedManifest.associateBy { it.blobUri to it.blobGeneration }
      val manifest =
        storage
          .list(done.bucket, Storage.BlobListOption.prefix(prefix))
          .iterateAll()
          .asSequence()
          .filterNot { it.name.substringAfterLast('/').equals("done", ignoreCase = true) }
          .map {
            val blobUri = "gs://${done.bucket}/${it.name}"
            RawImpressionUploadManifestClassifier.File(
              blobUri,
              it.generation,
              persistedByIdentity[blobUri to it.generation]?.eventDate
                ?: com.google.type.Date.getDefaultInstance(),
            )
          }
          .toList()
      val rechecked =
        checkNotNull(storage.get(done.bucket, done.key)) { "$doneBlobUri does not exist" }
      check(rechecked.generation == doneBlobGeneration) { "$doneBlobUri generation changed" }
      manifest
    }

  override suspend fun readPersisted(
    doneBlobUri: String,
    doneBlobGeneration: Long,
    persistedManifest: Collection<RawImpressionUploadManifestClassifier.File>,
  ): Collection<RawImpressionUploadManifestClassifier.File> =
    withContext(Dispatchers.IO) {
      val done = GcsUri.parse(doneBlobUri)
      val marker =
        checkNotNull(storage.get(BlobId.of(done.bucket, done.key, doneBlobGeneration))) {
          "The approved done-object version is unavailable"
        }
      check(marker.generation == doneBlobGeneration) { "Approved done-object identity changed" }
      val markerCreateTime = checkNotNull(marker.createTimeOffsetDateTime).toInstant()
      val prefix =
        done.key.substringBeforeLast('/', missingDelimiterValue = "").let {
          if (it.isEmpty()) "" else "$it/"
        }
      check(persistedManifest.map { it.blobUri }.distinct().size == persistedManifest.size) {
        "The approved manifest contains duplicate object URIs"
      }
      for (file in persistedManifest) {
        val uri = GcsUri.parse(file.blobUri)
        require(
          file.blobGeneration > 0L &&
            uri.bucket == done.bucket &&
            uri.key.startsWith(prefix) &&
            uri.key != done.key
        ) {
          "Approved input does not identify one version in the source directory"
        }
        val blob =
          checkNotNull(storage.get(BlobId.of(uri.bucket, uri.key, file.blobGeneration))) {
            "An approved raw-object version is unavailable"
          }
        check(blob.generation == file.blobGeneration) { "Approved raw-object identity changed" }
        check(checkNotNull(blob.createTimeOffsetDateTime).toInstant() <= markerCreateTime) {
          "An approved raw object is newer than its done marker"
        }
      }
      persistedManifest
    }
}

internal class DataWatcherDoneBlobReplayer(
  private val dataWatcher: DataWatcher,
  private val readVersion: suspend (String, Long) -> DoneObjectMetadata?,
  private val throttler: org.wfanet.measurement.common.throttler.Throttler,
) : DoneBlobReplayer {
  override suspend fun replay(request: DoneBlobReplayer.Request) {
    val operationId =
      requireNotNull(UploadHealingOperationKey.fromName(request.uploadHealingOperation))
        .uploadHealingOperationId
    val metadata =
      checkNotNull(
        throttler.onReady { readVersion(request.doneBlobUri, request.doneBlobGeneration) }
      ) {
        "The approved done-object generation is unavailable"
      }
    check(metadata.generation == request.doneBlobGeneration) {
      "Approved done-object identity changed"
    }
    dataWatcher.receivePath(
      request.doneBlobUri,
      mapOf(
        DataWatcher.GENERATION_METADATA_KEY to request.doneBlobGeneration.toString(),
        DataWatcher.CREATE_TIME_METADATA_KEY to metadata.createTime.toString(),
        DataWatcher.EVENT_TYPE_METADATA_KEY to DataWatcher.FINALIZED_EVENT_TYPE,
        WatchedBlobs.OVERRIDE_MODEL_LINES_KEY to request.cmmsModelLines.joinToString(","),
        WatchedBlobs.RECOVERY_SOURCE_UPLOAD_KEY to request.sourceRawImpressionUpload,
        WatchedBlobs.EVICTION_OPERATION_ID_KEY to operationId,
        WatchedBlobs.UPLOAD_HEALING_OPERATION_KEY to request.uploadHealingOperation,
      ),
    )
  }
}

private class HealingMetrics : VidLabelingHealingControllerEventSink {
  private val counters: Map<VidLabelingHealingControllerEventSink.Event.Type, LongCounter> =
    VidLabelingHealingControllerEventSink.Event.Type.entries.associateWith { type ->
      Instrumentation.meter
        .counterBuilder("edpa.vid_labeling.healing.${type.name.lowercase()}")
        .setDescription("VID-labeling healing controller ${type.name.lowercase()} events")
        .build()
    }

  override fun record(event: VidLabelingHealingControllerEventSink.Event) {
    counters.getValue(event.type).add(1L, Attributes.of(DATA_PROVIDER, event.dataProvider))
  }

  companion object {
    private val DATA_PROVIDER = AttributeKey.stringKey("data_provider")
  }
}

internal data class GcsUri(val bucket: String, val key: String) {
  companion object {
    fun parse(uri: String): GcsUri {
      require(uri.startsWith("gs://")) { "Expected a gs:// URI" }
      val value = uri.removePrefix("gs://")
      val separator = value.indexOf('/')
      require(separator > 0 && separator < value.lastIndex) { "Malformed GCS URI" }
      return GcsUri(value.substring(0, separator), value.substring(separator + 1))
    }
  }
}
