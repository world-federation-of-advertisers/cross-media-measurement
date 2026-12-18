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
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import io.grpc.Channel
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.net.URI
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import java.util.HexFormat
import java.util.concurrent.TimeUnit
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelShardsGrpcKt
import org.wfanet.measurement.common.EnvVars
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfig
import org.wfanet.measurement.config.edpaggregator.VidLabelingConfigs
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.telemetry.EdpaTelemetry
import org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingOperationsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexPublicationAttemptsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingStepsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRankIndexPublicationAttemptCleanedRequest
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatchSequencer
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMonitor
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingScheduledRunMetrics
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.storage.StorageClient

/**
 * Cloud Function that drives VID labeling dispatch sequencing and monitors pipeline health.
 *
 * Invoked by Cloud Scheduler jobs against this one endpoint, selected by the `mode` query parameter
 * (anything else is rejected with HTTP 400):
 * - `?mode=dispatch` runs [VidLabelingMonitor.runDispatch] on the configured fallback schedule:
 *   every five minutes for CMMS development/cloud tests, or 1–4 times per day for long-lived
 *   deployments. It starts eligible work after fast-path dispatch retries are exhausted.
 * - `?mode=health` on a slow cadence (~daily, matching the DataAvailabilityMonitor) runs
 *   [VidLabelingMonitor.runHealth] only: staleness/failure monitoring, stuck-phase recovery, and
 *   data-quality checks. Recovery wants a slow, well-spaced clock so it never races an in-flight
 *   last-out.
 * - `?mode=cleanup` scans intermediate objects when the separate, opt-in cleanup is configured.
 *
 * For each configured [VidLabelingConfig] it builds one [VidLabelingMonitor] keyed on the config's
 * `DataProvider` and runs the selected cadence.
 *
 * Unlike [VidLabelingDispatcherFunction], this function is not triggered by a DataWatcher "done"
 * blob. It lists uploads through the `RawImpressionUploadService` metadata API. In `dispatch` mode
 * it reads no storage; in `health` mode the data-quality checks additionally crawl the
 * raw-impression and labeled-impression storage buckets to reconcile metadata against storage.
 *
 * ## Environment Variables
 * - `EDPA_CONFIG_STORAGE_BUCKET`: Required. URI prefix for the config storage bucket.
 * - `CONFIG_BLOB_KEY`: Required. Blob key for the [VidLabelingConfigs] textproto.
 * - `CONTROL_PLANE_TARGET`: Required. Target endpoint for the Secure Computation control plane.
 * - `CONTROL_PLANE_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `MODEL_LINES_TARGET`: Required. Target endpoint for the VID Repository ModelLines service (used
 *   to resolve the active window for memoized model lines).
 * - `MODEL_LINES_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `MODEL_ROLLOUTS_TARGET`: Required. Target endpoint for the VID Repository ModelRollouts
 *   service.
 * - `MODEL_ROLLOUTS_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `MODEL_SHARDS_TARGET`: Required. Target endpoint for the VID Repository ModelShards service.
 * - `MODEL_SHARDS_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `RAW_IMPRESSION_UPLOAD_TARGET`: Required. Target endpoint for the `RawImpressionUploadService`,
 *   `RawImpressionUploadModelLineService`, `RawImpressionUploadCorrectionCandidateService`, and
 *   `PoolAssignmentJobService`.
 * - `RAW_IMPRESSION_UPLOAD_CERT_HOST`: Optional. Overrides TLS authority for testing.
 * - `VID_LABELER_QUEUE_NAME`: Required. Resource name of the Phase-2 VidLabeler Secure Computation
 *   queue.
 * - `POOL_ASSIGNER_QUEUE_NAME`: Required. Resource name of the Phase-0 SubpoolAssigner Secure
 *   Computation queue (memoized model lines).
 * - `CHANNEL_SHUTDOWN_DURATION_SECONDS`: Optional. gRPC channel shutdown timeout (default: 3s).
 * - `VID_LABELING_*_RPC_MIN_INTERVAL`: Optional. Minimum intervals for the four outbound RPC
 *   throttlers.
 *
 * The staleness threshold (after which a non-terminal upload is flagged as stuck) is set per
 * `DataProvider` via the `staleness_threshold` field on each [VidLabelingConfig].
 *
 * Configuration is loaded eagerly at class initialization via [runBlocking]. If the config blob is
 * unavailable at startup, the Cloud Function class will fail to load (fail-fast).
 */
/** Cadence the [VidLabelingMonitorFunction] runs, selected by the `mode` query parameter. */
enum class MonitorMode {
  DISPATCH,
  HEALTH,
  CLEANUP,
}

/**
 * Maps the `mode` query parameter to a [MonitorMode], or null if it is missing or unrecognized (the
 * function rejects that with HTTP 400).
 */
fun parseMonitorMode(rawMode: String?): MonitorMode? =
  when (rawMode) {
    "dispatch" -> MonitorMode.DISPATCH
    "health" -> MonitorMode.HEALTH
    "cleanup" -> MonitorMode.CLEANUP
    else -> null
  }

/** Returns true to delete, false to report, or null if cleanup is disabled. */
fun parseCleanupDelete(mode: String?): Boolean? =
  when (mode) {
    "report" -> false
    "delete" -> true
    else -> null
  }

private val monitorRunLogger = Logger.getLogger(VidLabelingMonitorFunction::class.java.name)

private data class RunOutcome(val hasIssues: Boolean, val completed: Boolean)

private suspend fun runScheduledMonitor(
  configs: List<VidLabelingConfig>,
  mode: MonitorMode,
  metrics: VidLabelingScheduledRunMetrics,
  runConfig: suspend (VidLabelingConfig, MonitorMode) -> RunOutcome,
): Boolean {
  val task =
    when (mode) {
      MonitorMode.DISPATCH -> VidLabelingScheduledRunMetrics.Task.DISPATCH
      MonitorMode.HEALTH -> VidLabelingScheduledRunMetrics.Task.HEALTH
      MonitorMode.CLEANUP -> error("Cleanup uses a separate storage scan")
    }
  var hasIssues = false
  for (config in configs) {
    val outcome =
      try {
        runConfig(config, mode)
      } catch (e: Exception) {
        monitorRunLogger.log(Level.SEVERE, "Monitor failed for ${config.dataProvider}", e)
        RunOutcome(hasIssues = true, completed = false)
      }
    metrics.record(task, config.dataProvider, outcome.completed)
    hasIssues = hasIssues || outcome.hasIssues
  }
  return hasIssues
}

class VidLabelingMonitorFunction
internal constructor(
  private val scheduledMetrics: VidLabelingScheduledRunMetrics,
  private val configs: () -> List<VidLabelingConfig>,
  private val monitorFactory: (suspend (VidLabelingConfig) -> VidLabelingMonitor)?,
) : HttpFunction {
  constructor() : this(defaultScheduledMetrics(), defaultConfigs(), null)

  override fun service(request: HttpRequest, response: HttpResponse) {
    try {
      val mode: MonitorMode? = parseMonitorMode(request.getFirstQueryParameter("mode").orElse(null))
      if (mode == null) {
        logger.warning("Rejecting request with missing or invalid 'mode' query parameter")
        response.setStatusCode(400)
        response.writer.write("Query parameter 'mode' must be 'dispatch', 'health', or 'cleanup'.")
        return
      }
      logger.info("Starting VidLabelingMonitorFunction in $mode mode")

      if (mode == MonitorMode.CLEANUP) {
        serveCleanup(response)
        return
      }

      // HttpFunction.service is synchronous; runBlocking bridges to suspend functions.
      // Each config is isolated: one DataProvider's failure (e.g. a config that fails the
      // require() checks, or a backend error) is logged and treated as an issue, but does not abort
      // monitoring for the other DataProviders.
      val hasAnyIssues = runBlocking {
        runScheduledMonitor(configs(), mode, scheduledMetrics, ::runMonitorForConfig)
      }

      // Always return 200 on a completed run. Pipeline issues (stuck/failed uploads, data-quality
      // signals, exhausted recovery, dispatch errors) are surfaced via OpenTelemetry metrics and
      // SEVERE logs, not the HTTP status: returning 500 for them makes Cloud Scheduler retry the
      // whole run (re-dispatch, re-run recovery). HTTP 500 is reserved for a genuine function
      // failure (the catch below). Mirrors DataAvailabilityMonitorFunction.
      response.setStatusCode(200)
      response.writer.write(
        if (hasAnyIssues) "VID labeling pipeline issues detected. See metrics and logs."
        else "All VID labeling uploads healthy."
      )
    } catch (e: Exception) {
      logger.log(Level.SEVERE, "Error in VidLabelingMonitorFunction", e)
      response.setStatusCode(500)
      response.writer.write("Internal error: ${e.message}")
    } finally {
      EdpaTelemetry.flush()
    }
  }

  private fun serveCleanup(response: HttpResponse) {
    val delete = parseCleanupDelete(System.getenv("VID_INTERMEDIATE_CLEANUP_MODE"))
    if (delete == null) {
      response.setStatusCode(404)
      response.writer.write("VID intermediate cleanup is disabled.")
      return
    }
    try {
      runBlocking { runCleanup(delete) }
      response.setStatusCode(200)
      response.writer.write("VID intermediate cleanup scan finished. See metrics for outcomes.")
    } catch (e: Exception) {
      logger.log(Level.WARNING, "VID intermediate cleanup failed", e)
      response.setStatusCode(500)
      response.writer.write("VID intermediate cleanup failed.")
    }
  }

  private suspend fun runCleanup(delete: Boolean) {
    val configBucket =
      URI(EnvVars.checkNotNullOrEmpty("EDPA_CONFIG_STORAGE_BUCKET")).let {
        require(it.scheme == "gs")
        requireNotNull(it.host)
      }
    val policy =
      VidIntermediateCleanupPolicy(
        grace = Duration.ofDays(cleanupInt("GRACE_DAYS", 7, 7..365).toLong()),
        pageSize = cleanupInt("PAGE_SIZE", 100, 1..1000),
        maxPages = cleanupInt("MAX_PAGES", 16, 1..100),
        duration = Duration.ofSeconds(cleanupInt("SECONDS", 60, 15..90).toLong()),
        delete = delete,
      )
    val grpcTelemetry = GrpcTelemetry.create(Instrumentation.openTelemetry)
    val configs = configs()
    val scope =
      configs
        .flatMap { config ->
          listOf(
            config.vidRankMapStorageParams.gcs.bucketName,
            config.subpoolMapStorageParams.gcs.bucketName,
          )
        }
        .filter { it.isNotEmpty() }
        .distinct()
        .associateWith { bucket ->
          val entries =
            configs
              .filter { config ->
                bucket == config.vidRankMapStorageParams.gcs.bucketName ||
                  bucket == config.subpoolMapStorageParams.gcs.bucketName
              }
              .groupBy { it.dataProvider }
          // The same provider cannot be resolved against more than one metadata authority.
          if (
            entries.values.any { group ->
              group.map { it.rawImpressionMetadataStorageConnection }.distinct().size != 1
            }
          ) {
            emptyList()
          } else
            entries.map { (provider, group) ->
              CleanupSource(
                provider,
                // A bad provider certificate must not stop other buckets from making progress.
                channelResult =
                  lazy {
                    try {
                      Result.success(
                        VidLabelingFunctionHelpers.createInstrumentedChannel(
                          group.first().rawImpressionMetadataStorageConnection,
                          RuntimeConfig.rawImpressionUploadTarget,
                          RuntimeConfig.rawImpressionUploadCertHost,
                          grpcTelemetry,
                        )
                      )
                    } catch (e: Exception) {
                      Result.failure(e)
                    }
                  },
                rankStorageRoots =
                  group
                    .asSequence()
                    .filter { it.vidRankMapStorageParams.gcs.bucketName == bucket }
                    .map(VidLabelingFunctionHelpers::rankMapStorageRoot)
                    .toSet(),
                phaseZero = group.any { it.subpoolMapStorageParams.gcs.bucketName == bucket },
              )
            }
        }
    val storage =
      StorageOptions.newBuilder()
        .setRetrySettings(
          StorageOptions.getDefaultRetrySettings()
            .toBuilder()
            .setInitialRpcTimeoutDuration(Duration.ofSeconds(4))
            .setMaxRpcTimeoutDuration(Duration.ofSeconds(4))
            .setTotalTimeoutDuration(Duration.ofSeconds(4))
            .setMaxAttempts(1)
            .build()
        )
        .build()
        .service
    VidIntermediateCleanupJob(storage, configBucket, policy, scope).run()
  }

  private suspend fun createMonitor(config: VidLabelingConfig): VidLabelingMonitor {
    require(config.numberOfShards > 0) {
      "number_of_shards must be positive for data provider: ${config.dataProvider}"
    }
    requireValidStalenessThreshold(config)
    // Fail fast on per-model-line config the TEE would otherwise only reject at Phase-2.
    requireValidModelLineConfigs(config)
    // Fail fast on the bin-packing cap the memoized path only rejects inside the TEE.
    requireValidMaxFileBatchSizeBytes(config)
    requireValidRawImpressionsBlobPrefix(config)

    val grpcTelemetry = GrpcTelemetry.create(Instrumentation.openTelemetry)

    val workItemsStub =
      WorkItemsGrpcKt.WorkItemsCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.controlPlaneConnection,
          RuntimeConfig.controlPlaneTarget,
          RuntimeConfig.controlPlaneCertHost,
          grpcTelemetry,
        )
      )

    val modelRolloutsStub =
      ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.modelRolloutsConnection,
          RuntimeConfig.modelRolloutsTarget,
          RuntimeConfig.modelRolloutsCertHost,
          grpcTelemetry,
        )
      )

    val modelShardsStub =
      ModelShardsGrpcKt.ModelShardsCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.modelShardsConnection,
          RuntimeConfig.modelShardsTarget,
          RuntimeConfig.modelShardsCertHost,
          grpcTelemetry,
        )
      )

    val modelLinesStub =
      ModelLinesGrpcKt.ModelLinesCoroutineStub(
        VidLabelingFunctionHelpers.createInstrumentedChannel(
          config.modelLinesConnection,
          RuntimeConfig.modelLinesTarget,
          RuntimeConfig.modelLinesCertHost,
          grpcTelemetry,
        )
      )

    val rawImpressionUploadChannel =
      VidLabelingFunctionHelpers.createInstrumentedChannel(
        config.rawImpressionMetadataStorageConnection,
        RuntimeConfig.rawImpressionUploadTarget,
        RuntimeConfig.rawImpressionUploadCertHost,
        grpcTelemetry,
      )
    val rawImpressionUploadStub =
      RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val uploadHealingOperationStub =
      UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val rankIndexBlobStub =
      RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(rawImpressionUploadChannel)
    val rawImpressionUploadModelLineStub =
      RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    // PoolAssignmentJobService is served by the same RawImpressionMetadata storage deployment.
    val poolAssignmentJobStub =
      PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val rawImpressionUploadFileStub =
      RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(
        rawImpressionUploadChannel
      )
    val correctionCandidateStub =
      RawImpressionUploadCorrectionCandidateServiceGrpcKt
        .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(rawImpressionUploadChannel)
    // VidLabelingJobService is served by the same RawImpressionMetadata storage deployment.
    val vidLabelingJobStub =
      VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(rawImpressionUploadChannel)
    // RankerJobService is served by the same RawImpressionMetadata storage deployment.
    val rankerJobStub =
      RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(rawImpressionUploadChannel)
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
        queueName = RuntimeConfig.vidLabelerQueueName,
        poolAssignerQueueName = RuntimeConfig.poolAssignerQueueName,
        numberOfShards = config.numberOfShards,
        modelLineConfigs =
          VidLabelingFunctionHelpers.convertModelLineConfigs(config.modelLineConfigsMap),
        rawImpressionUploadFileStub = rawImpressionUploadFileStub,
        vidLabelingJobStub = vidLabelingJobStub,
        maxFileBatchSizeBytes = config.maxFileBatchSizeBytes,
        rpcThrottlers = RuntimeConfig.rpcThrottlers,
        validateEventTemplateVersion = { modelLineConfig, version ->
          VidLabelingFunctionHelpers.validateEventTemplateVersion(
            modelLineConfig,
            version,
            config.rawImpressionsStorageParams.gcs.projectId,
          )
        },
      )

    val vidLabeledBucket = config.vidLabeledImpressionsStorageParams.gcs.bucketName
    val vidLabeledStorage: Storage by lazy {
      createGoogleCloudStorage(config.vidLabeledImpressionsStorageParams.gcs.projectId)
    }
    val vidLabeledImpressionsBlobPrefix = "gs://$vidLabeledBucket/${config.edpImpressionPath}"
    return VidLabelingMonitor(
      rawImpressionUploadStub = rawImpressionUploadStub,
      rawImpressionUploadModelLineStub = rawImpressionUploadModelLineStub,
      dispatchSequencer = dispatchSequencer,
      dataProviderName = config.dataProvider,
      stalenessThreshold = config.stalenessThreshold.toDuration(),
      rawImpressionsStorageRootUri = "gs://${config.rawImpressionsStorageParams.gcs.bucketName}",
      rawImpressionsBlobPrefix = config.rawImpressionsBlobPrefix,
      rawInputQuietPeriod = config.stalenessThreshold.toDuration(),
      rawImpressionsExcludedBlobPrefixes = rawImpressionsExcludedBlobPrefixes(config),
      correctionCandidateStub = correctionCandidateStub,
      rawImpressionUploadFileStub = rawImpressionUploadFileStub,
      rawImpressionsStorageClientProvider = {
        createStorageClient(
          config.rawImpressionsStorageParams.gcs.bucketName,
          config.rawImpressionsStorageParams.gcs.projectId,
        )
      },
      vidLabeledImpressionsStorageClientProvider = {
        GcsStorageClient(vidLabeledStorage, vidLabeledBucket)
      },
      poolAssignmentJobStub = poolAssignmentJobStub,
      rankerJobStub = rankerJobStub,
      vidLabelingJobStub = vidLabelingJobStub,
      workItemsStub = workItemsStub,
      uploadHealingOperationStub = uploadHealingOperationStub,
      vidLabeledImpressionsBlobPrefix = vidLabeledImpressionsBlobPrefix,
      rpcThrottlers = RuntimeConfig.rpcThrottlers,
    )
  }

  private suspend fun runMonitorForConfig(
    config: VidLabelingConfig,
    mode: MonitorMode,
  ): RunOutcome {
    val monitor = monitorFactory?.invoke(config) ?: createMonitor(config)
    return when (mode) {
      MonitorMode.DISPATCH -> {
        val result = monitor.runDispatch()
        if (result.dispatchedUpload != null) {
          logger.info("Dispatched ${result.dispatchedUpload} for ${config.dataProvider}")
        }
        RunOutcome(
          hasIssues = result.dispatchError,
          completed = !result.dispatchError && !result.availabilityCheckFailed,
        )
      }
      MonitorMode.HEALTH -> {
        val result = monitor.runHealth()
        RunOutcome(
          hasIssues = result.hasIssues,
          completed =
            !result.dataQualityCheckFailed &&
              !result.availabilityCheckFailed &&
              !result.phaseRecoveryCheckFailed,
        )
      }
      MonitorMode.CLEANUP -> error("Cleanup uses a separate storage scan")
    }
  }

  private fun rawImpressionsExcludedBlobPrefixes(config: VidLabelingConfig): Set<String> {
    val rawBucket = config.rawImpressionsStorageParams.gcs.bucketName
    val rawPrefix = config.rawImpressionsBlobPrefix
    return buildSet {
      for (otherConfig in RuntimeConfig.monitorConfigs.configsList) {
        if (
          otherConfig.vidLabeledImpressionsStorageParams.hasGcs() &&
            otherConfig.vidLabeledImpressionsStorageParams.gcs.bucketName == rawBucket &&
            otherConfig.edpImpressionPath.startsWith("$rawPrefix/")
        ) {
          add(otherConfig.edpImpressionPath)
        }
        if (
          otherConfig.dataProvider != config.dataProvider &&
            otherConfig.rawImpressionsStorageParams.hasGcs() &&
            otherConfig.rawImpressionsStorageParams.gcs.bucketName == rawBucket &&
            otherConfig.rawImpressionsBlobPrefix.startsWith("$rawPrefix/")
        ) {
          add(otherConfig.rawImpressionsBlobPrefix)
        }
      }
    }
  }

  companion object {

    private fun cleanupInt(suffix: String, default: Int, valid: IntRange): Int {
      val raw = System.getenv("VID_INTERMEDIATE_CLEANUP_$suffix") ?: return default
      return requireNotNull(raw.toIntOrNull()).also { require(it in valid) }
    }

    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private fun defaultScheduledMetrics(): VidLabelingScheduledRunMetrics {
      RuntimeConfig.monitorConfigs
      EdpaTelemetry.ensureInitialized()
      return VidLabelingScheduledRunMetrics()
    }

    private fun defaultConfigs(): () -> List<VidLabelingConfig> {
      val configs = RuntimeConfig.monitorConfigs.configsList
      return { configs }
    }

    private object RuntimeConfig {
      val controlPlaneTarget: String = EnvVars.checkNotNullOrEmpty("CONTROL_PLANE_TARGET")
      val controlPlaneCertHost: String? = System.getenv("CONTROL_PLANE_CERT_HOST")
      val modelLinesTarget: String = EnvVars.checkNotNullOrEmpty("MODEL_LINES_TARGET")
      val modelLinesCertHost: String? = System.getenv("MODEL_LINES_CERT_HOST")
      val modelRolloutsTarget: String = EnvVars.checkNotNullOrEmpty("MODEL_ROLLOUTS_TARGET")
      val modelRolloutsCertHost: String? = System.getenv("MODEL_ROLLOUTS_CERT_HOST")
      val modelShardsTarget: String = EnvVars.checkNotNullOrEmpty("MODEL_SHARDS_TARGET")
      val modelShardsCertHost: String? = System.getenv("MODEL_SHARDS_CERT_HOST")
      val rawImpressionUploadTarget: String =
        EnvVars.checkNotNullOrEmpty("RAW_IMPRESSION_UPLOAD_TARGET")
      val rawImpressionUploadCertHost: String? = System.getenv("RAW_IMPRESSION_UPLOAD_CERT_HOST")
      // TODO(world-federation-of-advertisers/cross-media-measurement#4108): Support per-EDP queue
      //   routing by sourcing the queue name from the per-DataProvider VidLabelingConfig instead of
      //   this single process-wide env var.
      val vidLabelerQueueName: String = EnvVars.checkNotNullOrEmpty("VID_LABELER_QUEUE_NAME")
      val poolAssignerQueueName: String = EnvVars.checkNotNullOrEmpty("POOL_ASSIGNER_QUEUE_NAME")

      private val configBlobKey: String = EnvVars.checkNotNullOrEmpty("CONFIG_BLOB_KEY")

      val rpcThrottlers: VidLabelingRpcThrottlers by lazy {
        VidLabelingRpcThrottlersEnvironment.load()
      }

      /**
       * Eagerly loaded at class init via [runBlocking]. Cloud Functions initialize the class on the
       * framework's classloading thread before serving the first request, making this effectively
       * the application startup phase. If the config blob is unavailable, the class will fail to
       * load (fail-fast), causing the Cloud Function to reject all requests with a load error.
       */
      val monitorConfigs: VidLabelingConfigs = runBlocking {
        EdpAggregatorConfig.getConfigAsProtoMessage(
          configBlobKey,
          VidLabelingConfigs.getDefaultInstance(),
        )
      }
    }

    /** Builds a bucket-rooted [StorageClient] for the data-quality crawl. */
    private fun createStorageClient(bucketName: String, projectId: String): StorageClient {
      return GcsStorageClient(createGoogleCloudStorage(projectId), bucketName)
    }

    private fun createGoogleCloudStorage(projectId: String): Storage =
      StorageOptions.newBuilder()
        .also { builder ->
          if (projectId.isNotEmpty()) {
            builder.setProjectId(projectId)
          }
        }
        .build()
        .service
  }
}

internal data class CleanupSource(
  val provider: String,
  private val channelResult: Lazy<Result<Channel>>,
  val rankStorageRoots: Set<String>,
  val phaseZero: Boolean,
) {
  val channel: Channel
    get() = channelResult.value.getOrThrow()
}

/** Runs one sweep; all owner lookups live only as long as this invocation. */
internal class VidIntermediateCleanupJob(
  storage: Storage,
  configBucket: String,
  private val policy: VidIntermediateCleanupPolicy,
  private val scope: Map<String, List<CleanupSource>>,
  private val clock: () -> Instant = Instant::now,
) {
  private val store =
    GcsVidIntermediateCleanupStore(storage, configBucket, reportOnly = !policy.delete)

  suspend fun run() {
    val uploads = mutableMapOf<Pair<String, String>, ResolvedUpload?>()
    val heldByHealing = mutableSetOf<Triple<String, String, String>>()
    VidIntermediateCleanup(
        store,
        policy,
        clock = clock,
        authorize = { bucket, group ->
          withTimeoutOrNull(12_000) {
            val owner = group.first().owner
            val uploadKey = bucket to owner.uploadId
            val wasResolved = uploads.containsKey(uploadKey)
            val resolved =
              if (wasResolved) uploads[uploadKey]
              else {
                resolveUpload(scope.getValue(bucket).filter { it.phaseZero }, owner.uploadId).also {
                  uploads[uploadKey] = it
                }
              }
            if (resolved == null) return@withTimeoutOrNull emptySet()
            val lineKey = Triple(bucket, resolved.upload.name, owner.modelLineId)
            if (lineKey in heldByHealing) return@withTimeoutOrNull emptySet()
            val line =
              findCleanupModelLine(resolved.source, resolved.upload.name, owner.modelLineId)
                ?: return@withTimeoutOrNull emptySet()
            buildSet {
              if (
                resolved.source.phaseZero &&
                  (line.state == RawImpressionUploadModelLine.State.COMPLETED ||
                    (line.state == RawImpressionUploadModelLine.State.FAILED &&
                      line.failureReason ==
                        RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT))
              ) {
                // A fresh proof covers only this group. A later group may belong to newly
                // active healing, including an operation newly linked from the upload.
                val upload =
                  if (wasResolved) readUpload(resolved.source, resolved.upload.name)
                  else resolved.upload
                if (!upload.registrationComplete) return@buildSet
                // A positive hold can safely be reused. An absence of healing authorizes
                // only this batch and must never be reused for a later destructive dispatch.
                if (isReferencedByHealing(resolved.source, upload, line)) {
                  heldByHealing += lineKey
                } else {
                  val expected =
                    HexFormat.of()
                      .formatHex(
                        MessageDigest.getInstance("SHA-256")
                          .digest(
                            "${upload.name}\u0000${line.cmmsModelLine}".toByteArray(Charsets.UTF_8)
                          )
                      )
                  group.filterToCandidates(this, expected)
                }
              }
            }
          } ?: error("VID cleanup proof exceeded its time budget")
        },
      )
      .reconcile(
        scope
          .filterValues { entries -> entries.any { it.phaseZero } }
          .keys
          .flatMap { VidIntermediateCleanup.partitions(it) },
        scope.flatMap { (bucket, entries) ->
          entries
            .filter { it.rankStorageRoots.isNotEmpty() }
            .map { RankCleanupPartition(it.provider, bucket, it.rankStorageRoots) }
        },
        markRankCleaned = ::markRankCleaned,
        listExpiredRanks = ::listExpiredRankDestinations,
      )
  }

  private fun List<VidIntermediateCleanup.Candidate>.filterToCandidates(
    result: MutableSet<IntermediateGeneration>,
    expectedDigest: String,
  ) {
    for (candidate in this) {
      val digest = candidate.owner.runDigest
      if (digest == null || digest == expectedDigest) result.add(candidate.generation)
    }
  }

  private suspend fun listExpiredRankDestinations(
    partition: RankCleanupPartition,
    token: String,
    size: Int,
  ): RankCleanupPage {
    val source = scope.getValue(partition.bucket).single { it.provider == partition.dataProvider }
    val response =
      try {
        RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(source.channel)
          .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .listRankIndexPublicationAttempts(
            listRankIndexPublicationAttemptsRequest {
              parent = "${partition.dataProvider}/rawImpressionUploads/-"
              filter = "state = EXPIRED AND storage_bucket = \"${partition.bucket}\""
              pageSize = size
              pageToken = token
            }
          )
      } catch (e: StatusException) {
        if (token.isNotEmpty() && e.status.code == Status.Code.INVALID_ARGUMENT) {
          throw InvalidIntermediateCursor()
        }
        throw e
      }
    val prefix = "${partition.dataProvider}/rawImpressionUploads/"
    return RankCleanupPage(
      response.rankIndexPublicationAttemptsList
        .filter { it.name.startsWith(prefix) }
        .map { RankCleanupAttempt(it.name, it.snapshotUri, it.dayOnlyUri, it.cleanupReady) },
      response.nextPageToken,
    )
  }

  private suspend fun markRankCleaned(partition: RankCleanupPartition, name: String) {
    val source = scope.getValue(partition.bucket).single { it.provider == partition.dataProvider }
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(source.channel)
      .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      .markRankIndexPublicationAttemptCleaned(
        markRankIndexPublicationAttemptCleanedRequest { this.name = name }
      )
  }

  private data class ResolvedUpload(val source: CleanupSource, val upload: RawImpressionUpload)

  private suspend fun readUpload(source: CleanupSource, name: String): RawImpressionUpload {
    val upload =
      RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(source.channel)
        .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        .getRawImpressionUpload(getRawImpressionUploadRequest { this.name = name })
    check(upload.name == name)
    return upload
  }

  private suspend fun resolveUpload(sources: List<CleanupSource>, id: String): ResolvedUpload? {
    // Object names contain only leaf IDs. Require one unambiguous owning authority.
    var owner: ResolvedUpload? = null
    for (source in sources) {
      val name = "${source.provider}/rawImpressionUploads/$id"
      val upload =
        try {
          readUpload(source, name)
        } catch (e: Exception) {
          if (Status.fromThrowable(e).code != Status.Code.NOT_FOUND) throw e
          continue
        }
      if (owner != null) return null
      owner = ResolvedUpload(source, upload)
    }
    return owner
  }

  private suspend fun findCleanupModelLine(
    source: CleanupSource,
    upload: String,
    leaf: String,
  ): RawImpressionUploadModelLine? {
    val stub =
      RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
        source.channel
      )
    var found: RawImpressionUploadModelLine? = null
    var token = ""
    do {
      val page =
        stub
          .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .listRawImpressionUploadModelLines(
            listRawImpressionUploadModelLinesRequest {
              parent = upload
              pageSize = CLEANUP_METADATA_PAGE_SIZE
              pageToken = token
            }
          )
      for (candidate in page.rawImpressionUploadModelLinesList) {
        if (candidate.cmmsModelLine.substringAfterLast('/') != leaf) continue
        if (found != null) return null
        found = candidate
      }
      check(page.nextPageToken.isEmpty() || page.nextPageToken != token)
      token = page.nextPageToken
    } while (token.isNotEmpty())
    return found
  }

  private suspend fun isReferencedByHealing(
    source: CleanupSource,
    upload: RawImpressionUpload,
    line: RawImpressionUploadModelLine,
  ): Boolean {
    val stub =
      UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(source.channel)
    if (upload.uploadHealingOperation.isNotEmpty()) {
      val operation =
        stub
          .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .getUploadHealingOperation(
            getUploadHealingOperationRequest { name = upload.uploadHealingOperation }
          )
      if (operation.state != UploadHealingOperation.State.COMPLETE) return true
    }
    val active =
      UploadHealingOperation.State.values().filter {
        it != UploadHealingOperation.State.COMPLETE &&
          it != UploadHealingOperation.State.STATE_UNSPECIFIED &&
          it != UploadHealingOperation.State.UNRECOGNIZED
      }
    var token = ""
    do {
      val page =
        stub
          .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
          .listUploadHealingOperations(
            listUploadHealingOperationsRequest {
              parent = source.provider
              pageSize = CLEANUP_METADATA_PAGE_SIZE
              pageToken = token
              filter = ListUploadHealingOperationsRequestKt.filter { stateIn += active }
            }
          )
      for (operation in page.uploadHealingOperationsList) {
        var stepsToken = ""
        val seenStepTokens = mutableSetOf<String>()
        do {
          val steps =
            stub
              .withDeadlineAfter(CLEANUP_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .listUploadHealingSteps(
                listUploadHealingStepsRequest {
                  parent = operation.name
                  pageToken = stepsToken
                }
              )
          if (
            steps.uploadHealingStepsList.any { step ->
              step.cmmsModelLine == line.cmmsModelLine &&
                (step.rawImpressionUploadModelLine == line.name ||
                  step.sourceRawImpressionUpload == upload.name ||
                  step.recoveryPredecessorRawImpressionUpload == upload.name ||
                  step.replacementRawImpressionUpload == upload.name)
            }
          )
            return true
          stepsToken = steps.nextPageToken
          check(stepsToken.isEmpty() || seenStepTokens.add(stepsToken))
        } while (stepsToken.isNotEmpty())
      }
      check(page.nextPageToken.isEmpty() || page.nextPageToken != token)
      token = page.nextPageToken
    } while (token.isNotEmpty())
    return false
  }

  companion object {
    private const val CLEANUP_RPC_TIMEOUT_SECONDS = 2L
    private const val CLEANUP_METADATA_PAGE_SIZE = 100
  }
}
