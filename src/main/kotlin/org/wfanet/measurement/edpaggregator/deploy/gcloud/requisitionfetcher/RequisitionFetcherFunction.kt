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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.requisitionfetcher

import com.google.cloud.ServiceOptions
import com.google.cloud.functions.HttpFunction
import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import io.grpc.Channel
import io.grpc.ClientInterceptors
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import io.opentelemetry.context.Context
import io.opentelemetry.extension.kotlin.asContextElement
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.io.File
import java.time.Clock
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.runBlocking
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.common.EnvVars
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.tink.loadPrivateKey
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig.getConfigAsProtoMessage
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.withShutdownTimeout
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.config.edpaggregator.DataProviderRequisitionConfig
import org.wfanet.measurement.config.edpaggregator.RequisitionFetcherConfig
import org.wfanet.measurement.config.edpaggregator.RequisitionWorkItemDispatchConfig
import org.wfanet.measurement.config.edpaggregator.TransportLayerSecurityParams
import org.wfanet.measurement.edpaggregator.ModelLineCutover
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionFetcher
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionGrouperByReportId
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionsValidator
import org.wfanet.measurement.edpaggregator.requisitionfetcher.SecureComputationRequisitionWorkItemDispatcher
import org.wfanet.measurement.edpaggregator.requisitionfetcher.StoragePathPrefixes
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ResultsFulfillerParamsValidator
import org.wfanet.measurement.edpaggregator.telemetry.EdpaTelemetry
import org.wfanet.measurement.edpaggregator.telemetry.Tracing.trace
import org.wfanet.measurement.edpaggregator.telemetry.Tracing.withW3CTraceContext
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

/**
 * A Google Cloud Function that fetches and stores requisitions for each configured data provider.
 *
 * ## Environment Variables
 * - `REQUISITION_FILE_SYSTEM_PATH`: Optional. If set, requisitions are written to this local
 *   filesystem path. If unset, the function defaults to writing to GCS using configuration in the
 *   proto.
 * - `KINGDOM_TARGET`: Required. The gRPC target address for the Kingdom services.
 * - `KINGDOM_CERT_HOST`: Optional. The server name to verify in the Kingdom service's TLS
 *   certificate. Useful when the hostname in the certificate does not match the `KINGDOM_TARGET`.
 * - `GRPC_REQUEST_INTERVAL`: Optional. Minimum interval between Kingdom mutation RPCs (e.g.
 *   `refuseRequisition`). Default `1s`.
 * - `KINGDOM_LIST_REQUEST_INTERVAL`: Optional. Process-scoped minimum interval between Kingdom
 *   ListRequisitions calls across providers, including resized-page retries. Default `250ms`.
 *   Transport retries follow the gRPC channel policy.
 * - `KINGDOM_EVENT_GROUP_REQUEST_INTERVAL`: Optional. Minimum interval between Kingdom
 *   `getEventGroup` RPCs. Default `50ms`.
 * - `METADATA_REQUEST_INTERVAL`: Optional. Minimum interval between Requisition Metadata Service
 *   RPCs. Default `100ms`.
 * - `SECURE_COMPUTATION_CONTROL_PLANE_TARGET`: Required when direct WorkItem dispatch is
 *   configured.
 * - `SECURE_COMPUTATION_CONTROL_PLANE_CERT_HOST`: Optional. Server name for the Secure Computation
 *   Control Plane TLS certificate.
 * - `CONTROL_PLANE_REQUEST_INTERVAL`: Optional. Minimum interval between Secure Computation Control
 *   Plane RPCs. Default `100ms`.
 * - `FLUSH_INTERVAL`: Optional. Wall-clock period between forced drains of every open report
 *   buffer; the primary dispatch trigger. Default `5m`.
 * - `MAX_TOTAL_BUFFERED_BYTES`: Optional. Global upper bound on the serialized byte total across
 *   all open report buffers; a memory backstop that flushes every buffer immediately when reached.
 *   Default `268435456` (256 MiB). Bytes-based rather than count-based because per-requisition size
 *   varies widely.
 * - `MAX_REQUISITIONS_PER_GROUP`: Optional. Maximum requisitions per grouped-requisitions blob and
 *   its metadata batch; a report with more is written across multiple groups. Default `1000`.
 * - `PAGE_SIZE`: Optional. Starting page size for `listRequisitions`. If a page exceeds the gRPC
 *   inbound message size limit (gRPC `RESOURCE_EXHAUSTED`), the page size is halved and the page is
 *   retried, down to a floor of 1.
 *
 * The RequisitionFetcher config's `requisition_refusal_duration` controls when old unfulfilled
 * Requisitions are refused. If omitted, it defaults to 48 hours.
 */
class RequisitionFetcherFunction : HttpFunction {
  private val channels = ConcurrentHashMap<ChannelKey, Channel>()
  private val checkpointStorage = ConcurrentHashMap<String, Storage>()

  override fun service(request: HttpRequest, response: HttpResponse) =
    withW3CTraceContext(request) { handleRequest(response) }

  private fun handleRequest(response: HttpResponse) {
    try {
      try {
        validateStorageNamespaces()
      } catch (e: Exception) {
        val errorMessage = "Invalid config: failed to validate requisition storage namespaces"
        logger.log(Level.SEVERE, errorMessage, e)
        response.setStatusCode(500)
        response.writer.write(errorMessage)
        return
      }
      val errors = mutableListOf<String>()
      for (dataProviderConfig in requisitionFetcherConfig.configsList) {
        val result: Result<Unit> = processDataProvider(dataProviderConfig)
        val failure = result.exceptionOrNull()
        if (failure != null) {
          val errorMsg =
            if (failure is IllegalArgumentException) {
              "Invalid config for data provider: ${dataProviderConfig.dataProvider}"
            } else {
              "Failed to fetch and store requisitions for ${dataProviderConfig.dataProvider}"
            }
          errors.add(errorMsg)
          logger.log(Level.SEVERE, errorMsg, failure)
        }
      }

      if (errors.isNotEmpty()) {
        response.setStatusCode(500)
        response.writer.write("Completed with errors:\n" + errors.joinToString("\n"))
      } else {
        response.setStatusCode(200)
        response.writer.write("All requisitions fetched successfully")
      }
    } finally {
      // Critical for Cloud Functions: flush metrics before function freezes
      EdpaTelemetry.flush()
    }
  }

  /**
   * Executes the requisition fetch workflow for a single data provider and aggregates telemetry.
   *
   * @param dataProviderConfig configuration for the data provider.
   * @return a [Result] capturing success or the failure that occurred.
   */
  private fun processDataProvider(dataProviderConfig: DataProviderRequisitionConfig): Result<Unit> =
    withDataProviderTelemetry(dataProviderConfig.dataProvider) {
      val dispatchConfig =
        requireNotNull(
          dataProviderConfig.workItemDispatch.takeIf { dataProviderConfig.hasWorkItemDispatch() }
        ) {
          "Missing 'work_item_dispatch' for data provider: ${dataProviderConfig.dataProvider}."
        }
      validateConfig(dataProviderConfig, dispatchConfig)
      val requisitionFetcher = createRequisitionFetcher(dataProviderConfig, dispatchConfig)
      runBlocking(Context.current().asContextElement()) {
        requisitionFetcher.fetchAndStoreRequisitions()
      }
    }

  private fun validateStorageNamespaces() {
    val namespaces = buildList {
      for (dataProviderConfig in requisitionFetcherConfig.configsList) {
        val storageUriPrefix = createRequisitionBlobPrefix(dataProviderConfig)
        val dispatchConfig =
          requireNotNull(
            dataProviderConfig.workItemDispatch.takeIf { dataProviderConfig.hasWorkItemDispatch() }
          ) {
            "Missing 'work_item_dispatch' for data provider: ${dataProviderConfig.dataProvider}."
          }
        add(
          StoragePathPrefixes.Namespace(
            storageUriPrefix,
            dispatchConfig.storagePathPrefix,
            "direct-dispatch path for ${dataProviderConfig.dataProvider}",
          )
        )
      }
    }
    StoragePathPrefixes.requireDisjoint(namespaces)
  }

  private fun withDataProviderTelemetry(dataProviderName: String, block: () -> Unit): Result<Unit> =
    trace(
      spanName = SPAN_DATA_PROVIDER_EXECUTION,
      attributes = Attributes.of(ATTR_DATA_PROVIDER_KEY, dataProviderName),
    ) {
      val span = Span.current()
      return@trace try {
        block()
        span.addEvent(
          EVENT_DATA_PROVIDER_COMPLETED,
          Attributes.of(ATTR_DATA_PROVIDER_KEY, dataProviderName, ATTR_STATUS_KEY, STATUS_SUCCESS),
        )
        Result.success(Unit)
      } catch (e: Exception) {
        span.addEvent(
          EVENT_DATA_PROVIDER_FAILED,
          Attributes.of(
            ATTR_DATA_PROVIDER_KEY,
            dataProviderName,
            ATTR_STATUS_KEY,
            STATUS_FAILURE,
            ATTR_ERROR_TYPE_KEY,
            e::class.simpleName ?: e::class.java.simpleName ?: e::class.java.name,
          ),
        )
        Result.failure(e)
      }
    }

  /**
   * Creates a [RequisitionFetcher] instance for the given data provider configuration.
   *
   * @param dataProviderConfig The configuration for a single data provider.
   * @param dispatchConfig direct WorkItem dispatch configuration.
   * @return A fully initialized [RequisitionFetcher] ready to fetch and store requisitions for the
   *   data provider.
   */
  private fun createRequisitionFetcher(
    dataProviderConfig: DataProviderRequisitionConfig,
    dispatchConfig: RequisitionWorkItemDispatchConfig,
  ): RequisitionFetcher {
    val storageClient = createStorageClient(dataProviderConfig)
    val checkpoint =
      if (fileSystemPath.isNullOrEmpty()) {
        val gcs = dataProviderConfig.requisitionStorage.gcs
        GcsFetcherPassCheckpoint(
          {
            checkpointStorage.computeIfAbsent(gcs.projectId) { projectId ->
              StorageOptions.newBuilder()
                .also { if (projectId.isNotEmpty()) it.setProjectId(projectId) }
                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                .build()
                .service
            }
          },
          gcs.bucketName,
          dataProviderConfig.dataProvider,
        )
      } else {
        null
      }
    val requisitionBlobPrefix = createRequisitionBlobPrefix(dataProviderConfig)
    val instrumentedCmmsChannel =
      createInstrumentedChannel(dataProviderConfig.cmmsConnection, kingdomTarget, kingdomCertHost)
    val instrumentedMetadataChannel =
      createInstrumentedChannel(
        dataProviderConfig.requisitionMetadataStorageConnection,
        metadataStorageTarget,
        metadataStorageCertHost,
      )

    val requisitionsStub = RequisitionsCoroutineStub(instrumentedCmmsChannel)
    val requisitionMetadataStub =
      RequisitionMetadataServiceCoroutineStub(instrumentedMetadataChannel)
    val eventGroupsStub = EventGroupsCoroutineStub(instrumentedCmmsChannel)
    val edpPrivateKey = checkNotNull(File(dataProviderConfig.edpPrivateKeyPath))

    val requisitionsValidator =
      RequisitionsValidator(
        privateEncryptionKey = loadPrivateKey(edpPrivateKey),
        allowMixedEventGroupSelectors =
          dispatchConfig.resultsFulfillerParams.hasEventGroupReferenceIdEntityKeyMapping(),
      )

    val kingdomMutationThrottler = MinimumIntervalThrottler(Clock.systemUTC(), grpcRequestInterval)
    val kingdomEventGroupThrottler =
      MinimumIntervalThrottler(Clock.systemUTC(), kingdomEventGroupRequestInterval)
    val metadataThrottler = MinimumIntervalThrottler(Clock.systemUTC(), metadataRequestInterval)
    val target =
      requireNotNull(secureComputationControlPlaneTarget) {
        "SECURE_COMPUTATION_CONTROL_PLANE_TARGET is required for direct dispatch"
      }
    val channel =
      createInstrumentedChannel(
        dispatchConfig.controlPlaneConnection,
        target,
        secureComputationControlPlaneCertHost,
      )
    val workItemDispatcher =
      SecureComputationRequisitionWorkItemDispatcher(
        workItemsStub = WorkItemsCoroutineStub(channel),
        queue = dispatchConfig.queue,
        resultsFulfillerParams = dispatchConfig.resultsFulfillerParams,
        controlPlaneThrottler =
          MinimumIntervalThrottler(Clock.systemUTC(), controlPlaneRequestInterval),
      )

    val requisitionGrouper =
      RequisitionGrouperByReportId(
        requisitionValidator = requisitionsValidator,
        requisitionsClient = requisitionsStub,
        eventGroupsClient = eventGroupsStub,
        kingdomMutationThrottler = kingdomMutationThrottler,
        kingdomEventGroupThrottler = kingdomEventGroupThrottler,
      )

    return RequisitionFetcher(
      requisitionsStub = requisitionsStub,
      requisitionMetadataStub = requisitionMetadataStub,
      storageClient = storageClient,
      dataProviderName = dataProviderConfig.dataProvider,
      directStoragePathPrefix = dispatchConfig.storagePathPrefix,
      blobUriPrefix = requisitionBlobPrefix,
      requisitionValidator = requisitionsValidator,
      requisitionGrouper = requisitionGrouper,
      metadataThrottler = metadataThrottler,
      kingdomListThrottler = kingdomListThrottler,
      workItemDispatcher = workItemDispatcher,
      requisitionRefusalDuration = requisitionRefusalDuration,
      clock = Clock.systemUTC(),
      modelLineCutovers = dispatchConfig.modelLineCutoversList.map(ModelLineCutover::from),
      legacyModelLineMap = dispatchConfig.resultsFulfillerParams.modelLineMapMap,
      kingdomModelLines =
        ResultsFulfillerParamsValidator.kingdomModelLines(dispatchConfig.resultsFulfillerParams),
      responsePageSize = pageSize,
      flushInterval = flushInterval,
      maxTotalBufferedBytes = maxTotalBufferedBytes,
      maxRequisitionsPerGroup = maxRequisitionsPerGroup,
      checkpointPass = checkpoint?.let { it::record },
    )
  }

  /**
   * Creates a [StorageClient] based on the current environment and the provided data provider
   * configuration.
   *
   * @param dataProviderConfig The configuration object for a `DataProvider`.
   * @return A [StorageClient] instance, either for local file system access or GCS access.
   */
  private fun createStorageClient(
    dataProviderConfig: DataProviderRequisitionConfig
  ): StorageClient {
    return if (!fileSystemPath.isNullOrEmpty()) {
      FileSystemStorageClient(File(EnvVars.checkIsPath("REQUISITION_FILE_SYSTEM_PATH")))
    } else {
      val gcsConfig = dataProviderConfig.requisitionStorage.gcs
      GcsStorageClient(
        StorageOptions.newBuilder()
          .also {
            if (gcsConfig.projectId.isNotEmpty()) {
              it.setProjectId(gcsConfig.projectId)
            }
          }
          .build()
          .service,
        gcsConfig.bucketName,
      )
    }
  }

  private fun createRequisitionBlobPrefix(
    dataProviderConfig: DataProviderRequisitionConfig
  ): String {
    return if (!fileSystemPath.isNullOrEmpty()) {
      "$fileSystemPath"
    } else {
      val gcsConfig = dataProviderConfig.requisitionStorage.gcs
      "gs://${gcsConfig.bucketName}"
    }
  }

  /**
   * Creates an instrumented gRPC channel with mutual TLS and OpenTelemetry tracing.
   *
   * @param tlsParams The TLS security parameters containing certificate paths.
   * @param target The gRPC target address.
   * @param certHost Optional server name to verify in the TLS certificate.
   * @return An instrumented gRPC channel ready for use with stubs.
   */
  private fun createInstrumentedChannel(
    tlsParams: TransportLayerSecurityParams,
    target: String,
    certHost: String?,
  ): Channel {
    return channels.computeIfAbsent(ChannelKey(tlsParams, target, certHost)) { key ->
      val signingCerts = loadSigningCerts(key.tlsParams)
      val channel =
        buildMutualTlsChannel(key.target, signingCerts, key.certHost)
          .withShutdownTimeout(channelShutdownDuration)
      ClientInterceptors.intercept(channel, grpcTelemetry.newClientInterceptor())
    }
  }

  private data class ChannelKey(
    val tlsParams: TransportLayerSecurityParams,
    val target: String,
    val certHost: String?,
  )

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private val ATTR_DATA_PROVIDER_KEY = AttributeKey.stringKey("data_provider_name")
    private val ATTR_STATUS_KEY = AttributeKey.stringKey("status")
    private val ATTR_ERROR_TYPE_KEY = AttributeKey.stringKey("error_type")
    private const val STATUS_SUCCESS = "success"
    private const val STATUS_FAILURE = "failure"
    private const val SPAN_DATA_PROVIDER_EXECUTION = "requisition_fetcher.data_provider"
    private const val EVENT_DATA_PROVIDER_COMPLETED = "requisition_fetcher.data_provider_completed"
    private const val EVENT_DATA_PROVIDER_FAILED = "requisition_fetcher.data_provider_failed"
    private val kingdomTarget = EnvVars.checkNotNullOrEmpty("KINGDOM_TARGET")
    private val metadataStorageTarget = EnvVars.checkNotNullOrEmpty("METADATA_STORAGE_TARGET")
    private val kingdomCertHost: String? = System.getenv("KINGDOM_CERT_HOST")
    private val metadataStorageCertHost: String? = System.getenv("METADATA_STORAGE_CERT_HOST")
    private val secureComputationControlPlaneTarget: String? =
      System.getenv("SECURE_COMPUTATION_CONTROL_PLANE_TARGET")
    private val secureComputationControlPlaneCertHost: String? =
      System.getenv("SECURE_COMPUTATION_CONTROL_PLANE_CERT_HOST")
    private val fileSystemPath: String? = System.getenv("REQUISITION_FILE_SYSTEM_PATH")

    private val kingdomListThrottler =
      MinimumIntervalThrottler(
        Clock.systemUTC(),
        (System.getenv("KINGDOM_LIST_REQUEST_INTERVAL") ?: DEFAULT_KINGDOM_LIST_REQUEST_INTERVAL)
          .toDuration(),
      )
    private const val DEFAULT_KINGDOM_LIST_REQUEST_INTERVAL = "250ms"
    private const val DEFAULT_GRPC_REQUEST_INTERVAL = "1s"
    private const val DEFAULT_KINGDOM_EVENT_GROUP_REQUEST_INTERVAL = "50ms"
    private const val DEFAULT_METADATA_REQUEST_INTERVAL = "100ms"
    private const val DEFAULT_CONTROL_PLANE_REQUEST_INTERVAL = "100ms"
    private const val DEFAULT_FLUSH_INTERVAL = "5m"

    private val grpcRequestInterval: Duration =
      (System.getenv("GRPC_REQUEST_INTERVAL") ?: DEFAULT_GRPC_REQUEST_INTERVAL).toDuration()
    private val kingdomEventGroupRequestInterval: Duration =
      (System.getenv("KINGDOM_EVENT_GROUP_REQUEST_INTERVAL")
          ?: DEFAULT_KINGDOM_EVENT_GROUP_REQUEST_INTERVAL)
        .toDuration()
    private val metadataRequestInterval: Duration =
      (System.getenv("METADATA_REQUEST_INTERVAL") ?: DEFAULT_METADATA_REQUEST_INTERVAL).toDuration()
    private val controlPlaneRequestInterval: Duration =
      (System.getenv("CONTROL_PLANE_REQUEST_INTERVAL") ?: DEFAULT_CONTROL_PLANE_REQUEST_INTERVAL)
        .toDuration()

    private val flushInterval: Duration =
      (System.getenv("FLUSH_INTERVAL") ?: DEFAULT_FLUSH_INTERVAL).toDuration()

    private val maxTotalBufferedBytes: Long =
      System.getenv("MAX_TOTAL_BUFFERED_BYTES")?.toLongOrNull()
        ?: RequisitionFetcher.DEFAULT_MAX_TOTAL_BUFFERED_BYTES

    private val maxRequisitionsPerGroup: Int =
      System.getenv("MAX_REQUISITIONS_PER_GROUP")?.toIntOrNull()
        ?: RequisitionFetcher.DEFAULT_MAX_REQUISITIONS_PER_GROUP

    private const val DEFAULT_PAGE_SIZE = 50

    init {
      EdpaTelemetry.ensureInitialized()
    }

    /**
     * OpenTelemetry gRPC instrumentation using the global instance initialized by [EdpaTelemetry].
     */
    private val grpcTelemetry by lazy { GrpcTelemetry.create(Instrumentation.openTelemetry) }

    val pageSize = run {
      val envPageSize = System.getenv("PAGE_SIZE")
      if (!envPageSize.isNullOrEmpty()) {
        envPageSize.toInt()
      } else {
        DEFAULT_PAGE_SIZE
      }
    }

    private const val GRPC_CHANNEL_SHUTDOWN_DURATION_SECONDS: Long = 3L
    private val channelShutdownDuration =
      Duration.ofSeconds(
        System.getenv("GRPC_CHANNEL_SHUTDOWN_DURATION_SECONDS")?.toLong()
          ?: GRPC_CHANNEL_SHUTDOWN_DURATION_SECONDS
      )

    private const val CONFIG_BLOB_KEY = "requisition-fetcher-config.textproto"
    private val requisitionFetcherConfig by lazy {
      runBlocking {
        getConfigAsProtoMessage(CONFIG_BLOB_KEY, RequisitionFetcherConfig.getDefaultInstance())
      }
    }
    private val requisitionRefusalDuration by lazy {
      RequisitionFetcherConfigValidator.requisitionRefusalDuration(requisitionFetcherConfig)
    }

    /**
     * Loads [SigningCerts] from PEM-encoded certificate, private key, and trusted certificate
     * collection files specified in the given [dataProviderConfig].
     *
     * @param transportLayerSecurityParams The connection param object.
     * @return A [SigningCerts] instance loaded from the specified PEM files.
     * @throws IllegalStateException if any of the required file paths are missing in the
     *   configuration.
     */
    private fun loadSigningCerts(
      transportLayerSecurityParams: TransportLayerSecurityParams
    ): SigningCerts {
      return SigningCerts.fromPemFiles(
        certificateFile = checkNotNull(File(transportLayerSecurityParams.certFilePath)),
        privateKeyFile = checkNotNull(File(transportLayerSecurityParams.privateKeyFilePath)),
        trustedCertCollectionFile =
          checkNotNull(File(transportLayerSecurityParams.certCollectionFilePath)),
      )
    }

    private fun validateConfig(
      dataProviderConfig: DataProviderRequisitionConfig,
      dispatchConfig: RequisitionWorkItemDispatchConfig,
    ) {
      require(dataProviderConfig.dataProvider.isNotBlank()) { "Missing 'data_provider' in config." }

      require(dataProviderConfig.hasRequisitionStorage()) {
        "Missing 'requisition_storage' in config for data provider: ${dataProviderConfig.dataProvider}."
      }

      require(
        dataProviderConfig.requisitionStorage.hasGcs() ||
          dataProviderConfig.requisitionStorage.hasFileSystem()
      ) {
        "Invalid 'requisition_storage': must specify either GCS or FileSystem storage for data provider: ${dataProviderConfig.dataProvider}."
      }

      require(deprecatedStoragePathPrefix(dataProviderConfig).isEmpty()) {
        "Deprecated top-level 'storage_path_prefix' must not be set for data provider: " +
          "${dataProviderConfig.dataProvider}."
      }

      require(dataProviderConfig.edpPrivateKeyPath.isNotBlank()) {
        "Missing 'edp_private_key_path' for data provider: ${dataProviderConfig.dataProvider}."
      }

      require(dataProviderConfig.hasCmmsConnection()) {
        "Missing 'cmms_connection' for data provider: ${dataProviderConfig.dataProvider}."
      }

      val tls = dataProviderConfig.cmmsConnection
      require(tls.certFilePath.isNotBlank()) {
        "Missing 'cert_file_path' in cmms_connection for data provider: ${dataProviderConfig.dataProvider}."
      }
      require(tls.privateKeyFilePath.isNotBlank()) {
        "Missing 'private_key_file_path' in cmms_connection for data provider: ${dataProviderConfig.dataProvider}."
      }
      require(tls.certCollectionFilePath.isNotBlank()) {
        "Missing 'cert_collection_file_path' in cmms_connection for data provider: ${dataProviderConfig.dataProvider}."
      }

      require(!secureComputationControlPlaneTarget.isNullOrBlank()) {
        "Missing Secure Computation control-plane target for direct dispatch."
      }
      require(dispatchConfig.storagePathPrefix.isNotBlank()) {
        "Missing 'storage_path_prefix' in direct-dispatch config for data provider: ${dataProviderConfig.dataProvider}."
      }
      require(dispatchConfig.queue.isNotBlank()) {
        "Missing 'queue' in direct-dispatch config for data provider: ${dataProviderConfig.dataProvider}."
      }
      require(dispatchConfig.hasResultsFulfillerParams()) {
        "Missing 'results_fulfiller_params' in direct-dispatch config for data provider: ${dataProviderConfig.dataProvider}."
      }
      ResultsFulfillerParamsValidator.validate(
        dispatchConfig.resultsFulfillerParams,
        dataProviderConfig.dataProvider,
      )
      require(dispatchConfig.hasControlPlaneConnection()) {
        "Missing 'control_plane_connection' in direct-dispatch config for data provider: ${dataProviderConfig.dataProvider}."
      }
      val controlPlaneTls = dispatchConfig.controlPlaneConnection
      require(controlPlaneTls.certFilePath.isNotBlank()) {
        "Missing 'cert_file_path' in direct-dispatch control_plane_connection for data provider: ${dataProviderConfig.dataProvider}."
      }
      require(controlPlaneTls.privateKeyFilePath.isNotBlank()) {
        "Missing 'private_key_file_path' in direct-dispatch control_plane_connection for data provider: ${dataProviderConfig.dataProvider}."
      }
      require(controlPlaneTls.certCollectionFilePath.isNotBlank()) {
        "Missing 'cert_collection_file_path' in direct-dispatch control_plane_connection for data provider: ${dataProviderConfig.dataProvider}."
      }
    }

    private fun deprecatedStoragePathPrefix(config: DataProviderRequisitionConfig): String =
      config.getField(DEPRECATED_STORAGE_PATH_PREFIX_FIELD) as String

    private val DEPRECATED_STORAGE_PATH_PREFIX_FIELD =
      checkNotNull(DataProviderRequisitionConfig.getDescriptor().findFieldByNumber(3))
  }
}
