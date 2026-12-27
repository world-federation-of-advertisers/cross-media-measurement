/*
 * Copyright 2023 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.reporting.service.api.v2alpha

import com.github.benmanes.caffeine.cache.Caffeine
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.ByteString
import com.google.protobuf.CodedOutputStream
import com.google.protobuf.Duration as ProtoDuration
import com.google.protobuf.duration
import com.google.protobuf.kotlin.unpack
import com.google.protobuf.util.Durations
import com.google.protobuf.util.Timestamps
import com.google.type.Interval
import io.grpc.Context
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.grpc.kotlin.GrpcContextElement
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import java.io.File
import java.security.PrivateKey
import java.security.SignatureException
import java.security.cert.CertPathValidatorException
import java.security.cert.X509Certificate
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.collections.map
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.math.max
import kotlin.math.min
import kotlin.math.sqrt
import kotlin.random.Random
import kotlin.text.isNullOrBlank
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.asExecutor
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.count
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.flow.transform
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import org.jetbrains.annotations.BlockingExecutor
import org.jetbrains.annotations.NonBlockingExecutor
import org.wfanet.measurement.access.client.v1alpha.Authorization
import org.wfanet.measurement.access.client.v1alpha.check
import org.wfanet.measurement.api.ApiKeyCredentials
import org.wfanet.measurement.api.v2alpha.BatchCreateMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.BatchGetMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.Certificate
import org.wfanet.measurement.api.v2alpha.CertificatesGrpcKt.CertificatesCoroutineStub
import org.wfanet.measurement.api.v2alpha.CreateMeasurementRequest
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.EventGroupKey as CmmsEventGroupKey
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementConsumer
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumersGrpcKt.MeasurementConsumersCoroutineStub
import org.wfanet.measurement.api.v2alpha.MeasurementKey
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.api.v2alpha.MeasurementKt.dataProviderEntry
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.reportingMetadata
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.RequisitionSpec.EventGroupEntry
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt
import org.wfanet.measurement.api.v2alpha.SignedMessage
import org.wfanet.measurement.api.v2alpha.batchCreateMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.batchGetMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.batchGetMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.createMeasurementRequest
import org.wfanet.measurement.api.v2alpha.getCertificateRequest
import org.wfanet.measurement.api.v2alpha.getDataProviderRequest
import org.wfanet.measurement.api.v2alpha.getMeasurementConsumerRequest
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.v2alpha.measurement
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.requisitionSpec
import org.wfanet.measurement.api.v2alpha.unpack
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.LoadingCache
import org.wfanet.measurement.common.api.ResourceIds
import org.wfanet.measurement.common.api.grpc.BatchSizeErrors
import org.wfanet.measurement.common.api.grpc.batchResourcesWithAdaptiveBatchSize
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.crypto.Hashing
import org.wfanet.measurement.common.crypto.PrivateKeyHandle
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.authorityKeyIdentifier
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.crypto.readPrivateKey
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.grpc.failGrpc
import org.wfanet.measurement.common.grpc.grpcRequire
import org.wfanet.measurement.common.grpc.grpcRequireNotNull
import org.wfanet.measurement.common.readByteString
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.telemetry.ReportTraceLogging
import org.wfanet.measurement.common.telemetry.ReportTracing
import org.wfanet.measurement.config.reporting.MeasurementConsumerConfigs
import org.wfanet.measurement.config.reporting.MetricSpecConfig
import org.wfanet.measurement.consent.client.measurementconsumer.decryptResult
import org.wfanet.measurement.consent.client.measurementconsumer.encryptRequisitionSpec
import org.wfanet.measurement.consent.client.measurementconsumer.signMeasurementSpec
import org.wfanet.measurement.consent.client.measurementconsumer.signRequisitionSpec
import org.wfanet.measurement.consent.client.measurementconsumer.verifyEncryptionPublicKey
import org.wfanet.measurement.consent.client.measurementconsumer.verifyResult
import org.wfanet.measurement.internal.reporting.v2.BatchGetReportingSetsResponse
import org.wfanet.measurement.internal.reporting.v2.BatchSetCmmsMeasurementIdsRequest.MeasurementIds
import org.wfanet.measurement.internal.reporting.v2.BatchSetCmmsMeasurementIdsRequestKt.measurementIds
import org.wfanet.measurement.internal.reporting.v2.BatchSetMeasurementFailuresRequestKt.measurementFailure
import org.wfanet.measurement.internal.reporting.v2.BatchSetMeasurementResultsRequest
import org.wfanet.measurement.internal.reporting.v2.BatchSetMeasurementResultsRequestKt.measurementResult
import org.wfanet.measurement.internal.reporting.v2.CreateMetricRequest as InternalCreateMetricRequest
import org.wfanet.measurement.internal.reporting.v2.CustomDirectMethodology
import org.wfanet.measurement.internal.reporting.v2.Measurement as InternalMeasurement
import org.wfanet.measurement.internal.reporting.v2.MeasurementKt as InternalMeasurementKt
import org.wfanet.measurement.internal.reporting.v2.MeasurementsGrpcKt.MeasurementsCoroutineStub as InternalMeasurementsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.Metric as InternalMetric
import org.wfanet.measurement.internal.reporting.v2.Metric.WeightedMeasurement
import org.wfanet.measurement.internal.reporting.v2.MetricKt as InternalMetricKt
import org.wfanet.measurement.internal.reporting.v2.MetricKt.weightedMeasurement
import org.wfanet.measurement.internal.reporting.v2.MetricSpec as InternalMetricSpec
import org.wfanet.measurement.internal.reporting.v2.MetricsGrpcKt.MetricsCoroutineStub as InternalMetricsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ReportingSet as InternalReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetsGrpcKt.ReportingSetsCoroutineStub as InternalReportingSetsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.StreamMetricsRequest
import org.wfanet.measurement.internal.reporting.v2.batchCreateMetricsRequest as internalBatchCreateMetricsRequest
import org.wfanet.measurement.internal.reporting.v2.batchGetMetricsRequest
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.batchSetCmmsMeasurementIdsRequest
import org.wfanet.measurement.internal.reporting.v2.batchSetMeasurementFailuresRequest
import org.wfanet.measurement.internal.reporting.v2.batchSetMeasurementResultsRequest
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.createMetricRequest as internalCreateMetricRequest
import org.wfanet.measurement.internal.reporting.v2.invalidateMetricRequest
import org.wfanet.measurement.internal.reporting.v2.measurement as internalMeasurement
import org.wfanet.measurement.internal.reporting.v2.metric as internalMetric
import org.wfanet.measurement.measurementconsumer.stats.CustomDirectFrequencyMethodology
import org.wfanet.measurement.measurementconsumer.stats.CustomDirectScalarMethodology
import org.wfanet.measurement.measurementconsumer.stats.DeterministicMethodology
import org.wfanet.measurement.measurementconsumer.stats.FrequencyMeasurementParams
import org.wfanet.measurement.measurementconsumer.stats.FrequencyMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.FrequencyMethodology
import org.wfanet.measurement.measurementconsumer.stats.FrequencyMetricVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.FrequencyVariances
import org.wfanet.measurement.measurementconsumer.stats.HonestMajorityShareShuffleMethodology
import org.wfanet.measurement.measurementconsumer.stats.ImpressionMeasurementParams
import org.wfanet.measurement.measurementconsumer.stats.ImpressionMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.ImpressionMethodology
import org.wfanet.measurement.measurementconsumer.stats.ImpressionMetricVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.LiquidLegionsSketchMethodology
import org.wfanet.measurement.measurementconsumer.stats.LiquidLegionsV2Methodology
import org.wfanet.measurement.measurementconsumer.stats.Methodology
import org.wfanet.measurement.measurementconsumer.stats.NoiseMechanism as StatsNoiseMechanism
import org.wfanet.measurement.measurementconsumer.stats.ReachMeasurementParams
import org.wfanet.measurement.measurementconsumer.stats.ReachMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.ReachMethodology
import org.wfanet.measurement.measurementconsumer.stats.ReachMetricVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.Variances
import org.wfanet.measurement.measurementconsumer.stats.WatchDurationMeasurementParams
import org.wfanet.measurement.measurementconsumer.stats.WatchDurationMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.WatchDurationMethodology
import org.wfanet.measurement.measurementconsumer.stats.WatchDurationMetricVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.WeightedFrequencyMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.WeightedImpressionMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.WeightedReachMeasurementVarianceParams
import org.wfanet.measurement.measurementconsumer.stats.WeightedWatchDurationMeasurementVarianceParams
import org.wfanet.measurement.reporting.service.api.EncryptionKeyPairStore
import org.wfanet.measurement.reporting.service.api.InvalidFieldValueException
import org.wfanet.measurement.reporting.service.api.InvalidMetricStateTransitionException
import org.wfanet.measurement.reporting.service.api.MetricNotFoundException
import org.wfanet.measurement.reporting.service.api.ModelLineNotFoundException
import org.wfanet.measurement.reporting.service.api.RequiredFieldNotSetException
import org.wfanet.measurement.reporting.service.api.submitBatchRequests
import org.wfanet.measurement.reporting.service.internal.Errors as InternalErrors
import org.wfanet.measurement.reporting.v2alpha.BatchCreateMetricsRequest
import org.wfanet.measurement.reporting.v2alpha.BatchCreateMetricsResponse
import org.wfanet.measurement.reporting.v2alpha.BatchGetMetricsRequest
import org.wfanet.measurement.reporting.v2alpha.BatchGetMetricsResponse
import org.wfanet.measurement.reporting.v2alpha.CreateMetricRequest
import org.wfanet.measurement.reporting.v2alpha.GetMetricRequest
import org.wfanet.measurement.reporting.v2alpha.InvalidateMetricRequest
import org.wfanet.measurement.reporting.v2alpha.ListMetricsPageToken
import org.wfanet.measurement.reporting.v2alpha.ListMetricsPageTokenKt.previousPageEnd
import org.wfanet.measurement.reporting.v2alpha.ListMetricsRequest
import org.wfanet.measurement.reporting.v2alpha.ListMetricsResponse
import org.wfanet.measurement.reporting.v2alpha.Metric
import org.wfanet.measurement.reporting.v2alpha.MetricKt.failure
import org.wfanet.measurement.reporting.v2alpha.MetricResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.HistogramResultKt.bin
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.HistogramResultKt.binResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.histogramResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.impressionCountResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.populationCountResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.reachAndFrequencyResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.reachResult
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt.watchDurationResult
import org.wfanet.measurement.reporting.v2alpha.MetricsGrpcKt.MetricsCoroutineImplBase
import org.wfanet.measurement.reporting.v2alpha.batchCreateMetricsResponse
import org.wfanet.measurement.reporting.v2alpha.batchGetMetricsResponse
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.listMetricsPageToken
import org.wfanet.measurement.reporting.v2alpha.listMetricsResponse
import org.wfanet.measurement.reporting.v2alpha.metric
import org.wfanet.measurement.reporting.v2alpha.metricResult
import org.wfanet.measurement.reporting.v2alpha.univariateStatistics

private const val MAX_BATCH_SIZE = 1000
private const val METRIC_SYNC_LOG_BATCH_SIZE = 50
private const val MIN_PAGE_SIZE = 1
private const val DEFAULT_PAGE_SIZE = 50
private const val MAX_PAGE_SIZE = 1000
private const val NANOS_PER_SECOND = 1_000_000_000
private const val BATCH_KINGDOM_MEASUREMENTS_LIMIT = 50
private const val KINGDOM_CREATE_BATCH_TARGET_BYTES = 3 * 1024 * 1024
private const val BATCH_GET_REPORTING_SETS_LIMIT = 1000
private const val BATCH_SET_CMMS_MEASUREMENT_IDS_LIMIT = 1000
private val ACKNOWLEDGED_MEASUREMENT_LINK_TIMEOUT = Duration.ofSeconds(30)
private const val BATCH_SET_MEASUREMENT_RESULTS_LIMIT = 1000
private const val BATCH_SET_MEASUREMENT_FAILURES_LIMIT = 1000
private const val CMMS_ERROR_DOMAIN = "halo.wfanet.org"
private const val CMMS_FIELD_NAME_KEY = "fieldName"
private const val REQUIRED_FIELD_NOT_SET_REASON = "REQUIRED_FIELD_NOT_SET"
private val CMMS_BATCH_MODEL_LINE_FIELD =
  Regex("""requests\[(\d+)]\.measurement\.measurement_spec\.model_line""")

private class MeasurementSyncException(val measurementNames: Set<String>, cause: Throwable) :
  RuntimeException(cause)

class MetricsService(
  private val metricSpecConfig: MetricSpecConfig,
  private val measurementConsumerConfigs: MeasurementConsumerConfigs,
  private val internalReportingSetsStub: InternalReportingSetsCoroutineStub,
  private val internalMetricsStub: InternalMetricsCoroutineStub,
  private val variances: Variances,
  internalMeasurementsStub: InternalMeasurementsCoroutineStub,
  dataProvidersStub: DataProvidersCoroutineStub,
  measurementsStub: MeasurementsCoroutineStub,
  certificatesStub: CertificatesCoroutineStub,
  measurementConsumersStub: MeasurementConsumersCoroutineStub,
  private val kingdomModelLinesStub: ModelLinesCoroutineStub,
  private val authorization: Authorization,
  encryptionKeyPairStore: EncryptionKeyPairStore,
  private val secureRandom: Random,
  signingPrivateKeyDir: File,
  trustedCertificates: Map<ByteString, X509Certificate>,
  private val defaultVidModelLine: String,
  private val measurementConsumerModelLines: Map<String, String>,
  populationDataProvider: String,
  certificateCacheExpirationDuration: Duration = Duration.ofMinutes(60),
  dataProviderCacheExpirationDuration: Duration = Duration.ofMinutes(60),
  keyReaderContext: @BlockingExecutor CoroutineContext = Dispatchers.IO,
  cacheLoaderContext: @NonBlockingExecutor CoroutineContext = Dispatchers.Default,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  kingdomMeasurementBatchConcurrency: Int,
  kingdomMeasurementCreateBatchSize: Int,
  kingdomMeasurementGetBatchSize: Int,
  private val logMeasurementValues: Boolean,
) : MetricsCoroutineImplBase(coroutineContext) {
  init {
    require(kingdomMeasurementCreateBatchSize in 1..BATCH_KINGDOM_MEASUREMENTS_LIMIT) {
      "kingdomMeasurementCreateBatchSize must be between 1 and $BATCH_KINGDOM_MEASUREMENTS_LIMIT"
    }
    require(kingdomMeasurementGetBatchSize in 1..BATCH_KINGDOM_MEASUREMENTS_LIMIT) {
      "kingdomMeasurementGetBatchSize must be between 1 and $BATCH_KINGDOM_MEASUREMENTS_LIMIT"
    }
  }

  private data class DataProviderInfo(
    val dataProviderName: String,
    val publicKey: SignedMessage,
    val certificateName: String,
  )

  private val measurementSupplier =
    MeasurementSupplier(
      internalMeasurementsStub,
      measurementsStub,
      dataProvidersStub,
      certificatesStub,
      measurementConsumersStub,
      encryptionKeyPairStore,
      secureRandom,
      signingPrivateKeyDir,
      trustedCertificates,
      certificateCacheExpirationDuration = certificateCacheExpirationDuration,
      dataProviderCacheExpirationDuration = dataProviderCacheExpirationDuration,
      keyReaderContext,
      cacheLoaderContext,
      populationDataProvider,
      kingdomMeasurementBatchConcurrency,
      kingdomMeasurementCreateBatchSize,
      kingdomMeasurementGetBatchSize,
    )

  private class MeasurementSupplier(
    private val internalMeasurementsStub: InternalMeasurementsCoroutineStub,
    private val measurementsStub: MeasurementsCoroutineStub,
    private val dataProvidersStub: DataProvidersCoroutineStub,
    private val certificatesStub: CertificatesCoroutineStub,
    private val measurementConsumersStub: MeasurementConsumersCoroutineStub,
    private val encryptionKeyPairStore: EncryptionKeyPairStore,
    private val secureRandom: Random,
    private val signingPrivateKeyDir: File,
    private val trustedCertificates: Map<ByteString, X509Certificate>,
    certificateCacheExpirationDuration: Duration,
    dataProviderCacheExpirationDuration: Duration,
    private val keyReaderContext: @BlockingExecutor CoroutineContext = Dispatchers.IO,
    cacheLoaderContext: @NonBlockingExecutor CoroutineContext = Dispatchers.Default,
    private val populationDataProvider: String,
    private val kingdomMeasurementBatchConcurrency: Int,
    private val kingdomMeasurementCreateBatchSize: Int,
    private val kingdomMeasurementGetBatchSize: Int,
  ) {
    data class RunningMetric(
      val internalMetric: InternalMetric,
      val effectiveModelLineName: String,
      val requestMetricFieldPath: String,
    ) {
      init {
        require(internalMetric.state == InternalMetric.State.RUNNING)
      }
    }

    // Shared by every incoming Metrics RPC: outer Report parallelism must not multiply this limit.
    private val kingdomRpcSemaphore = Semaphore(kingdomMeasurementBatchConcurrency)
    // Reserve a slot before building an encrypted request and keep it through acknowledged linkage.
    private val preparingCreateBatches = Semaphore(kingdomMeasurementBatchConcurrency)

    private data class ResourceNameApiAuthenticationKey(
      val name: String,
      val apiAuthenticationKey: String,
    )

    private data class PendingCmmsMeasurement(
      val request: CreateMeasurementRequest,
      val requestMetricFieldPath: String,
    )

    private val certificateCache: LoadingCache<ResourceNameApiAuthenticationKey, Certificate> =
      LoadingCache(
        Caffeine.newBuilder()
          .expireAfterWrite(certificateCacheExpirationDuration)
          .executor(
            (cacheLoaderContext[ContinuationInterceptor] as CoroutineDispatcher).asExecutor()
          )
          .buildAsync()
      ) { key ->
        getCertificate(name = key.name, apiAuthenticationKey = key.apiAuthenticationKey)
      }

    private val dataProviderCache: LoadingCache<ResourceNameApiAuthenticationKey, DataProvider> =
      LoadingCache(
        Caffeine.newBuilder()
          .expireAfterWrite(dataProviderCacheExpirationDuration)
          .executor(
            (cacheLoaderContext[ContinuationInterceptor] as CoroutineDispatcher).asExecutor()
          )
          .buildAsync()
      ) { key ->
        getDataProvider(name = key.name, apiAuthenticationKey = key.apiAuthenticationKey)
      }

    /** Creates CMM public [Measurement]s from a list of [InternalMetric]. */
    suspend fun createCmmsMeasurements(
      runningMetrics: Iterable<RunningMetric>,
      internalPrimitiveReportingSetMap: Map<String, InternalReportingSet>,
      measurementConsumerCreds: MeasurementConsumerCredentials,
    ) {
      val pendingMeasurements = buildList {
        for (runningMetric in runningMetrics) {
          for (weightedMeasurement in runningMetric.internalMetric.weightedMeasurementsList) {
            if (weightedMeasurement.measurement.cmmsMeasurementId.isEmpty()) {
              add(weightedMeasurement.measurement to runningMetric)
            }
          }
        }
      }
      val preparation =
        try {
          val measurementConsumer: MeasurementConsumer =
            getMeasurementConsumer(measurementConsumerCreds)
          val dataProviderNames = mutableSetOf<String>()
          for (internalPrimitiveReportingSet in internalPrimitiveReportingSetMap.values) {
            for (eventGroupKey in internalPrimitiveReportingSet.primitive.eventGroupKeysList) {
              dataProviderNames.add(DataProviderKey(eventGroupKey.cmmsDataProviderId).toName())
            }
          }
          val dataProviderInfoMap: Map<String, DataProviderInfo> =
            buildDataProviderInfoMap(measurementConsumerCreds.callCredentials, dataProviderNames)
          val measurementConsumerSigningKey =
            getMeasurementConsumerSigningKey(measurementConsumerCreds)
          MeasurementPreparation(
            measurementConsumer,
            dataProviderInfoMap,
            measurementConsumerSigningKey,
          )
        } catch (e: CancellationException) {
          throw e
        } catch (e: Exception) {
          for ((internalMeasurement, runningMetric) in pendingMeasurements) {
            ReportTracing.recordFailure(
              spanName = "reporting.measurement.preparation_failed",
              attributes = measurementCreationTraceAttributes(internalMeasurement, runningMetric),
              error = e,
            )
          }
          throw e
        }
      if (pendingMeasurements.isEmpty()) {
        return
      }

      val traceAttributesByRequestId =
        pendingMeasurements.associate { (internalMeasurement, runningMetric) ->
          internalMeasurement.cmmsCreateMeasurementRequestId to
            measurementCreationTraceAttributes(internalMeasurement, runningMetric)
        }

      val requisitionEvents =
        Caffeine.newBuilder()
          .maximumWeight(2000)
          .weigher { _: RequisitionEventsKey, entries: Map<DataProviderKey, List<EventGroupEntry>>
            ->
            1 + entries.values.sumOf { it.size }
          }
          .build<RequisitionEventsKey, Map<DataProviderKey, List<EventGroupEntry>>>()
      fun getRequisitionEvents(
        measurement: InternalMeasurement
      ): Map<DataProviderKey, List<EventGroupEntry>> {
        val key =
          RequisitionEventsKey(measurement.timeInterval, measurement.primitiveReportingSetBasesList)
        return requisitionEvents.get(key) {
          groupEventGroupEntriesByDataProvider(measurement, internalPrimitiveReportingSetMap)
        }
      }

      val prepare: suspend (Pair<InternalMeasurement, RunningMetric>) -> PendingCmmsMeasurement =
        { (internalMeasurement, runningMetric) ->
          PendingCmmsMeasurement(
            request =
              ReportTracing.traceSuspending(
                spanName = "reporting.measurement.prepare",
                attributes = measurementCreationTraceAttributes(internalMeasurement, runningMetric),
              ) {
                buildCreateMeasurementRequest(
                    internalMeasurement,
                    runningMetric,
                    ::getRequisitionEvents,
                    preparation.measurementConsumer,
                    measurementConsumerCreds,
                    preparation.dataProviderInfoMap,
                    preparation.measurementConsumerSigningKey,
                  )
                  .also { Span.current().setAttribute(ReportTraceAttributes.OUTCOME, "prepared") }
              },
            requestMetricFieldPath = runningMetric.requestMetricFieldPath,
          )
        }

      // Set CMMS measurement IDs.
      val linkageSemaphore = Semaphore(3)
      val callBatchSetCmmsMeasurementIdsRpc: suspend (List<MeasurementIds>) -> Unit = { items ->
        try {
          batchSetCmmsMeasurementIds(
            measurementConsumerCreds.resourceKey.measurementConsumerId,
            items,
          )
        } catch (e: CancellationException) {
          throw e
        } catch (e: Exception) {
          for (item in items) {
            ReportTracing.recordFailure(
              spanName = "reporting.measurement.linkage_failed",
              attributes =
                measurementLinkageTraceAttributes(
                  item,
                  measurementConsumerCreds.resourceKey.measurementConsumerId,
                  traceAttributesByRequestId,
                ),
              error = e,
            )
          }
          throw e
        }
        for (item in items) {
          ReportTracing.traceSuspending(
            spanName = "reporting.measurement.linked",
            attributes =
              measurementLinkageTraceAttributes(
                item,
                measurementConsumerCreds.resourceKey.measurementConsumerId,
                traceAttributesByRequestId,
              ),
          ) {
            Span.current().setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
          }
        }
      }

      val writeIds: suspend (List<MeasurementIds>) -> Unit = { ids ->
        ReportTracing.traceSuspending("reporting.measurement.linkage_batch") {
          val started = System.nanoTime()
          linkageSemaphore.withPermit {
            Span.current()
              .setAttribute("xmm.queue_wait_ms", (System.nanoTime() - started) / 1e6)
              .setAttribute("xmm.batch_count", ids.size.toLong())
            for (batch in ids.chunked(BATCH_SET_CMMS_MEASUREMENT_IDS_LIMIT)) {
              callBatchSetCmmsMeasurementIdsRpc(batch)
            }
          }
        }
      }
      val linker =
        if (pendingMeasurements.size > kingdomMeasurementCreateBatchSize) {
          AcknowledgedIdBatcher(writeIds)
        } else {
          null
        }

      val batchSize = AtomicInteger(kingdomMeasurementCreateBatchSize)
      val linkAcknowledgedMeasurements: suspend (List<Measurement>) -> Unit = { measurements ->
        // Save before Flow's emission cancellation check can discard an acknowledged response.
        // Only this bounded linkage is protected; subsequent creates still stop on cancellation.
        val ids =
          measurements.map {
            measurementIds {
              cmmsCreateMeasurementRequestId = it.measurementReferenceId
              cmmsMeasurementId = MeasurementKey.fromName(it.name)!!.measurementId
            }
          }
        // A sibling failure or caller cancellation must not interrupt saving acknowledged
        // IDs.
        // Fork the gRPC context as well as the Job; bound the save, including semaphore
        // waits.
        val linked =
          withContext(NonCancellable + GrpcContextElement(Context.current().fork())) {
            withTimeoutOrNull(ACKNOWLEDGED_MEASUREMENT_LINK_TIMEOUT.toMillis()) {
              if (linker == null) writeIds(ids) else linker.save(ids)
            }
          }
        // Restore caller/sibling cancellation before another create, retaining its failure.
        currentCoroutineContext().ensureActive()
        if (linked == null) {
          throw Status.DEADLINE_EXCEEDED.withDescription("Timed out linking created measurements.")
            .asRuntimeException()
        }
      }
      val createStub =
        measurementsStub.withCallCredentials(measurementConsumerCreds.callCredentials)
      val callBatchCreateMeasurementsRpc: suspend (List<PendingCmmsMeasurement>) -> Unit =
        { items ->
          var linkageFailed = false
          batchCreateCmmsMeasurements(
              createStub,
              measurementConsumerCreds,
              items,
              batchSize,
              onBatchSucceeded = { measurements ->
                try {
                  linkAcknowledgedMeasurements(measurements)
                } catch (e: Exception) {
                  linkageFailed = true
                  throw e
                }
              },
            )
            .catch { e ->
              // Linkage reports its own failure; do not label it as a failed Kingdom create.
              if (linkageFailed || e is CancellationException) {
                throw e
              }
              for (item in items) {
                ReportTracing.recordFailure(
                  spanName = "reporting.measurement.creation_failed",
                  attributes = checkNotNull(traceAttributesByRequestId[item.request.requestId]),
                  error = e,
                )
              }
              throw e
            }
            .collect {}
        }

      dispatchMeasurementCreateBatches(
        pendingMeasurements,
        measurementConsumerCreds.resourceKey.toName(),
        prepare,
        callBatchCreateMeasurementsRpc,
      )
    }

    private suspend fun dispatchMeasurementCreateBatches(
      pendingMeasurements: List<Pair<InternalMeasurement, RunningMetric>>,
      parent: String,
      prepare: suspend (Pair<InternalMeasurement, RunningMetric>) -> PendingCmmsMeasurement,
      createBatch: suspend (List<PendingCmmsMeasurement>) -> Unit,
    ) = coroutineScope {
      val parentBytes =
        CodedOutputStream.computeStringSize(
          BatchCreateMeasurementsRequest.PARENT_FIELD_NUMBER,
          parent,
        )
      for (chunk in pendingMeasurements.chunked(kingdomMeasurementCreateBatchSize)) {
        launch {
          ReportTracing.traceSuspending("reporting.measurement.prepared_batch") {
            val started = System.nanoTime()
            preparingCreateBatches.withPermit {
              Span.current().setAttribute("xmm.queue_wait_ms", (System.nanoTime() - started) / 1e6)
              val batch = ArrayList<PendingCmmsMeasurement>(chunk.size)
              var batchBytes = parentBytes
              for (item in chunk) {
                val prepared = prepare(item)
                val bytes =
                  CodedOutputStream.computeMessageSize(
                    BatchCreateMeasurementsRequest.REQUESTS_FIELD_NUMBER,
                    prepared.request,
                  )
                // The slot retains at most a packed request and the next Measurement being
                // prepared.
                if (batch.isNotEmpty() && bytes > KINGDOM_CREATE_BATCH_TARGET_BYTES - batchBytes) {
                  createBatch(batch)
                  batch.clear()
                  batchBytes = parentBytes
                }
                batch.add(prepared)
                batchBytes += bytes
              }
              if (batch.isNotEmpty()) {
                createBatch(batch)
              }
            }
          }
        }
      }
    }

    private data class RequisitionEventsKey(
      val timeInterval: Interval,
      val bases: List<InternalReportingSet.PrimitiveReportingSetBasis>,
    )

    /** Groups IDs from independently acknowledged Kingdom calls within one Metrics RPC. */
    private class AcknowledgedIdBatcher(private val write: suspend (List<MeasurementIds>) -> Unit) {
      private class Save(val ids: List<MeasurementIds>) {
        val done = CompletableDeferred<Unit>()
      }

      private class Batch(val saves: MutableList<Save>)

      private val mutex = Mutex()
      private var pending: Batch? = null

      suspend fun save(ids: List<MeasurementIds>) {
        val save = Save(ids)
        val owner =
          mutex.withLock {
            val active = pending
            if (active == null) {
              Batch(mutableListOf(save)).also { pending = it }
            } else {
              active.saves.add(save)
              null
            }
          }
        if (owner != null) {
          flush(owner)
        }
        save.done.await()
      }

      private suspend fun flush(batch: Batch) {
        try {
          // Let already-runnable acknowledgements join without imposing a timer on a lone write.
          yield()
          mutex.withLock { pending = null }
          if (batch.saves.size > 1) {
            try {
              write(batch.saves.flatMap { it.ids }.distinct())
              batch.saves.forEach { it.done.complete(Unit) }
              return
            } catch (e: CancellationException) {
              throw e
            } catch (_: Exception) {
              // A failed combined write must not prevent each original acknowledgement from saving
              // its IDs. Replaying the same IDs is idempotent.
            }
          }
          for (save in batch.saves) {
            try {
              write(save.ids)
              save.done.complete(Unit)
            } catch (e: CancellationException) {
              throw e
            } catch (e: Exception) {
              save.done.completeExceptionally(e)
            }
          }
        } catch (e: CancellationException) {
          // The caller's protected linkage timeout can expire before or after the batch detaches.
          // Report the failure to its waiters and free the slot for later acknowledgements.
          withContext(NonCancellable) {
            mutex.withLock { if (pending === batch) pending = null }
            val failure =
              Status.DEADLINE_EXCEEDED.withDescription("Timed out linking created measurements.")
                .withCause(e)
                .asRuntimeException()
            batch.saves.forEach { it.done.completeExceptionally(failure) }
          }
          throw e
        }
      }
    }

    private fun measurementCreationTraceAttributes(
      internalMeasurement: InternalMeasurement,
      runningMetric: RunningMetric,
    ): Attributes {
      val metric = runningMetric.internalMetric
      return Attributes.builder()
        .put(ReportTraceAttributes.LIFECYCLE_STAGE, "measurement_creation")
        .put(ReportTraceAttributes.OUTCOME, "started")
        .put(
          ReportTraceAttributes.MEASUREMENT_REQUEST_ID,
          internalMeasurement.cmmsCreateMeasurementRequestId,
        )
        .put(
          ReportTraceAttributes.METRIC_NAME,
          MetricKey(metric.cmmsMeasurementConsumerId, metric.externalMetricId).toName(),
        )
        .also { builder ->
          if (metric.details.containingReport.isNotEmpty()) {
            builder.put(ReportTraceAttributes.REPORT_NAME, metric.details.containingReport)
          }
          if (metric.details.basicReport.isNotEmpty()) {
            builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, metric.details.basicReport)
          }
        }
        .build()
    }

    private fun measurementLinkageTraceAttributes(
      measurementIds: MeasurementIds,
      cmmsMeasurementConsumerId: String,
      traceAttributesByRequestId: Map<String, Attributes>,
    ): Attributes {
      return (traceAttributesByRequestId[measurementIds.cmmsCreateMeasurementRequestId]
          ?: Attributes.empty())
        .toBuilder()
        .put(ReportTraceAttributes.LIFECYCLE_STAGE, "measurement_linkage")
        .put(
          ReportTraceAttributes.MEASUREMENT_REQUEST_ID,
          measurementIds.cmmsCreateMeasurementRequestId,
        )
        .put(
          ReportTraceAttributes.MEASUREMENT_NAME,
          MeasurementKey(
              measurementConsumerId = cmmsMeasurementConsumerId,
              measurementId = measurementIds.cmmsMeasurementId,
            )
            .toName(),
        )
        .put(ReportTraceAttributes.OUTCOME, "started")
        .build()
    }

    private data class MeasurementPreparation(
      val measurementConsumer: MeasurementConsumer,
      val dataProviderInfoMap: Map<String, DataProviderInfo>,
      val measurementConsumerSigningKey: SigningKeyHandle,
    )

    /** Sets a batch of CMMS [MeasurementIds] to the [InternalMeasurement] table. */
    private suspend fun batchSetCmmsMeasurementIds(
      cmmsMeasurementConsumerId: String,
      measurementIds: List<MeasurementIds>,
    ) {
      try {
        internalMeasurementsStub.batchSetCmmsMeasurementIds(
          batchSetCmmsMeasurementIdsRequest {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.measurementIds += measurementIds
          }
        )
      } catch (e: StatusException) {
        throw Exception("Unable to set the CMMS measurement IDs for the measurements.", e)
      }
    }

    /**
     * Creates CMMS measurements, saving each acknowledged batch before emission and the next RPC.
     *
     * The adaptive helper can retry an ambiguous transport cancellation before any size error is
     * observed. Requests are prepared once; stable request IDs and identical payloads make replay
     * safe even if Kingdom committed a create before its response was lost.
     */
    private fun batchCreateCmmsMeasurements(
      createStub: MeasurementsCoroutineStub,
      measurementConsumerCreds: MeasurementConsumerCredentials,
      pendingCmmsMeasurements: List<PendingCmmsMeasurement>,
      batchSize: AtomicInteger,
      onBatchSucceeded: suspend (List<Measurement>) -> Unit,
    ): Flow<List<Measurement>> {
      return createStub
        .batchResourcesWithAdaptiveBatchSize(
          items = pendingCmmsMeasurements,
          startingBatchSize = minOf(pendingCmmsMeasurements.size, batchSize.get()),
          onBatchSucceeded = onBatchSucceeded,
          onBatchSizeReduced = { oldSize, newSize ->
            batchSize.updateAndGet { minOf(it, newSize) }
            logger.info(
              "Reducing Kingdom BatchCreateMeasurements from $oldSize to $newSize after a message-size error"
            )
          },
        ) { items ->
          // Reuse the original requests: Kingdom may have committed before the response failed.
          val measurements =
            try {
              val request = batchCreateMeasurementsRequest {
                parent = measurementConsumerCreds.resourceKey.toName()
                requests += items.map { it.request }
              }
              // An oversized request can close the connection and interrupt unrelated creates.
              // Let the existing adaptive retry split the batch before any RPC uses that stream.
              BatchSizeErrors.checkMessageSize(request)
              if (items.size > 1 && request.serializedSize > KINGDOM_CREATE_BATCH_TARGET_BYTES) {
                val error = BatchSizeErrors.asPublicException()
                throw error.status.asException(error.trailers)
              }
              val queuedAt = System.nanoTime()
              kingdomRpcSemaphore.withPermit {
                val started = System.nanoTime()
                val response = batchCreateMeasurements(request)
                // Keep the receipt-to-linkage path free of new cancellation checkpoints.
                if (Span.current().isRecording) {
                  ReportTracing.recordSuccess(
                    "reporting.measurement.kingdom_create_batch",
                    Attributes.builder()
                      .put("xmm.queue_wait_ms", (started - queuedAt) / 1e6)
                      .put("xmm.rpc_ms", (System.nanoTime() - started) / 1e6)
                      .put("xmm.batch_count", items.size.toLong())
                      .put("xmm.request_bytes", request.serializedSize.toLong())
                      .put("xmm.response_bytes", response.serializedSize.toLong())
                      .build(),
                  )
                }
                response.measurementsList
              }
            } catch (e: StatusException) {
              if (e.status.code == Status.Code.INVALID_ARGUMENT) {
                throw translateInvalidArgument(e, items)
              }
              throw e
            }
          measurements.mapIndexed { index, measurement ->
            if (measurement.measurementReferenceId.isEmpty() && index < items.size) {
              measurement
                .toBuilder()
                .setMeasurementReferenceId(items[index].request.requestId)
                .build()
            } else {
              measurement
            }
          }
        }
        .catch { e ->
          if (e !is StatusException) {
            throw e
          }
          throw when (e.status.code) {
              Status.Code.PERMISSION_DENIED ->
                Status.PERMISSION_DENIED.withDescription(
                  "Cannot create CMMS Measurements for another MeasurementConsumer."
                )
              Status.Code.FAILED_PRECONDITION ->
                Status.FAILED_PRECONDITION.withDescription("Failed precondition.")
              Status.Code.NOT_FOUND ->
                Status.NOT_FOUND.withDescription(
                  "${measurementConsumerCreds.resourceKey.toName()} is not found."
                )
              else -> Status.UNKNOWN.withDescription("Unable to create CMMS Measurements.")
            }
            .withCause(e)
            .asRuntimeException()
        }
    }

    private fun translateInvalidArgument(
      exception: StatusException,
      pendingCmmsMeasurements: List<PendingCmmsMeasurement>,
    ): StatusRuntimeException {
      val errorInfo = exception.errorInfo
      if (
        errorInfo?.domain == CMMS_ERROR_DOMAIN && errorInfo.reason == REQUIRED_FIELD_NOT_SET_REASON
      ) {
        val cmmsFieldName = errorInfo.metadataMap[CMMS_FIELD_NAME_KEY]
        val requestIndex =
          cmmsFieldName
            ?.let { CMMS_BATCH_MODEL_LINE_FIELD.matchEntire(it) }
            ?.groupValues
            ?.get(1)
            ?.toIntOrNull()
        val requestMetricFieldPath =
          requestIndex?.let { pendingCmmsMeasurements.getOrNull(it) }?.requestMetricFieldPath
        if (requestMetricFieldPath != null) {
          return RequiredFieldNotSetException("$requestMetricFieldPath.model_line", exception)
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }

      return Status.INVALID_ARGUMENT.withDescription("Required field unspecified or invalid.")
        .withCause(exception)
        .asRuntimeException()
    }

    /** Builds a CMMS [CreateMeasurementRequest]. */
    private suspend fun buildCreateMeasurementRequest(
      internalMeasurement: InternalMeasurement,
      runningMetric: RunningMetric,
      getRequisitionEvents: (InternalMeasurement) -> Map<DataProviderKey, List<EventGroupEntry>>,
      measurementConsumer: MeasurementConsumer,
      measurementConsumerCreds: MeasurementConsumerCredentials,
      dataProviderInfoMap: Map<String, DataProviderInfo>,
      measurementConsumerSigningKey: SigningKeyHandle,
    ): CreateMeasurementRequest {
      val internalMetric: InternalMetric = runningMetric.internalMetric
      val packedMeasurementEncryptionPublicKey = measurementConsumer.publicKey.message

      return createMeasurementRequest {
        parent = measurementConsumer.name
        measurement = measurement {
          measurementConsumerCertificate = measurementConsumerCreds.signingCertificateKey.toName()

          if (internalMetric.metricSpec.hasPopulationCount()) {
            dataProviders +=
              buildPopulationDataProviderEntry(
                packedMeasurementEncryptionPublicKey,
                measurementConsumerSigningKey,
                internalMeasurement,
                measurementConsumerCreds,
                internalMetric,
              )
          } else {
            dataProviders +=
              buildDataProviderEntries(
                getRequisitionEvents(internalMeasurement),
                packedMeasurementEncryptionPublicKey,
                measurementConsumerSigningKey,
                dataProviderInfoMap,
              )
          }

          val unsignedMeasurementSpec: MeasurementSpec =
            buildUnsignedMeasurementSpec(
              packedMeasurementEncryptionPublicKey,
              dataProviders.map { it.value.nonceHash },
              runningMetric,
            )

          measurementSpec =
            signMeasurementSpec(unsignedMeasurementSpec, measurementConsumerSigningKey)
          // To help map reporting measurements to cmms measurements.
          measurementReferenceId = internalMeasurement.cmmsCreateMeasurementRequestId
        }
        requestId = internalMeasurement.cmmsCreateMeasurementRequestId
      }
    }

    /** Gets a [SigningKeyHandle] for [measurementConsumerCreds]. */
    private suspend fun getMeasurementConsumerSigningKey(
      measurementConsumerCreds: MeasurementConsumerCredentials
    ): SigningKeyHandle {
      // TODO: Factor this out to a separate class similar to EncryptionKeyPairStore.
      val signingPrivateKeyDer: ByteString =
        withContext(keyReaderContext) {
          signingPrivateKeyDir
            .resolve(measurementConsumerCreds.signingPrivateKeyPath)
            .readByteString()
        }
      val measurementConsumerCertificate: X509Certificate =
        readCertificate(getSigningCertificateDer(measurementConsumerCreds))
      val signingPrivateKey: PrivateKey =
        readPrivateKey(signingPrivateKeyDer, measurementConsumerCertificate.publicKey.algorithm)

      return SigningKeyHandle(measurementConsumerCertificate, signingPrivateKey)
    }

    /** Builds an unsigned [MeasurementSpec]. */
    private fun buildUnsignedMeasurementSpec(
      packedMeasurementEncryptionPublicKey: ProtoAny,
      nonceHashes: List<ByteString>,
      runningMetric: RunningMetric,
    ): MeasurementSpec {
      val isSingleDataProvider: Boolean = nonceHashes.size == 1
      val metric = runningMetric.internalMetric
      val metricSpec = metric.metricSpec
      Span.current()
        .setAttribute(ReportTraceAttributes.REPORT_NAME, metric.details.containingReport)
        .setAttribute(
          ReportTraceAttributes.METRIC_NAME,
          MetricKey(metric.cmmsMeasurementConsumerId, metric.externalMetricId).toName(),
        )
        .also { span ->
          if (metric.details.basicReport.isNotBlank()) {
            span.setAttribute(ReportTraceAttributes.BASIC_REPORT_NAME, metric.details.basicReport)
          }
        }

      return measurementSpec {
        measurementPublicKey = packedMeasurementEncryptionPublicKey
        this.nonceHashes += nonceHashes

        @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
        when (metricSpec.typeCase) {
          InternalMetricSpec.TypeCase.REACH -> {
            val reachPair = metricSpec.reach.toReach(isSingleDataProvider)
            reach = reachPair.first
            vidSamplingInterval = reachPair.second
          }
          InternalMetricSpec.TypeCase.REACH_AND_FREQUENCY -> {
            val reachAndFrequencyPair =
              metricSpec.reachAndFrequency.toReachAndFrequency(isSingleDataProvider)
            reachAndFrequency = reachAndFrequencyPair.first
            vidSamplingInterval = reachAndFrequencyPair.second
          }
          InternalMetricSpec.TypeCase.IMPRESSION_COUNT -> {
            val impressionPair = metricSpec.impressionCount.toImpression()
            impression = impressionPair.first
            vidSamplingInterval = impressionPair.second
          }
          InternalMetricSpec.TypeCase.WATCH_DURATION -> {
            val durationPair = metricSpec.watchDuration.toDuration()
            duration = durationPair.first
            vidSamplingInterval = durationPair.second
          }
          InternalMetricSpec.TypeCase.POPULATION_COUNT -> {
            population = MeasurementSpec.Population.getDefaultInstance()
          }
          InternalMetricSpec.TypeCase.TYPE_NOT_SET ->
            failGrpc(status = Status.FAILED_PRECONDITION, cause = IllegalStateException()) {
              "Unset metric type should've already raised error."
            }
        }
        modelLine = runningMetric.effectiveModelLineName

        // Add reporting metadata
        reportingMetadata = reportingMetadata {
          report = metric.details.containingReport
          basicReport = metric.details.basicReport
          if (metric.details.hasReportInterval()) {
            reportInterval = metric.details.reportInterval
          }
          this.metric =
            MetricKey(metric.cmmsMeasurementConsumerId, metric.externalMetricId).toName()
        }
      }
    }

    /** Builds a [Map] of [DataProvider] name to [DataProviderInfo]. */
    private suspend fun buildDataProviderInfoMap(
      callCredentials: ApiKeyCredentials,
      dataProviderNames: Collection<String>,
    ): Map<String, DataProviderInfo> {
      val dataProviderInfoMap = mutableMapOf<String, DataProviderInfo>()

      if (dataProviderNames.isEmpty()) {
        return dataProviderInfoMap
      }

      val deferredDataProviderInfoList = mutableListOf<Deferred<DataProviderInfo>>()
      coroutineScope {
        for (dataProviderName in dataProviderNames) {
          deferredDataProviderInfoList.add(
            async {
              val dataProvider: DataProvider =
                dataProviderCache.getValue(
                  ResourceNameApiAuthenticationKey(
                    name = dataProviderName,
                    apiAuthenticationKey = callCredentials.apiAuthenticationKey,
                  )
                )

              val certificate =
                certificateCache.getValue(
                  ResourceNameApiAuthenticationKey(
                    name = dataProvider.certificate,
                    apiAuthenticationKey = callCredentials.apiAuthenticationKey,
                  )
                )

              if (
                certificate.revocationState !=
                  Certificate.RevocationState.REVOCATION_STATE_UNSPECIFIED
              ) {
                throw Status.FAILED_PRECONDITION.withDescription(
                    "${certificate.name} revocation state is ${certificate.revocationState}"
                  )
                  .asRuntimeException()
              }

              val x509Certificate: X509Certificate = readCertificate(certificate.x509Der)
              val trustedIssuer: X509Certificate =
                trustedCertificates[checkNotNull(x509Certificate.authorityKeyIdentifier)]
                  ?: throw Status.FAILED_PRECONDITION.withDescription(
                      "${certificate.name} not issued by trusted CA"
                    )
                    .asRuntimeException()
              try {
                verifyEncryptionPublicKey(dataProvider.publicKey, x509Certificate, trustedIssuer)
              } catch (e: CertPathValidatorException) {
                throw Status.FAILED_PRECONDITION.withCause(e)
                  .withDescription("Certificate path for ${certificate.name} is invalid")
                  .asRuntimeException()
              } catch (e: SignatureException) {
                throw Status.FAILED_PRECONDITION.withCause(e)
                  .withDescription("DataProvider public key signature is invalid")
                  .asRuntimeException()
              }

              DataProviderInfo(dataProvider.name, dataProvider.publicKey, certificate.name)
            }
          )
        }

        for (deferredDataProviderInfo in deferredDataProviderInfoList.awaitAll()) {
          dataProviderInfoMap[deferredDataProviderInfo.dataProviderName] = deferredDataProviderInfo
        }
      }

      return dataProviderInfoMap
    }

    /** Build a [Measurement.DataProviderEntry] message for a Population DataProvider. */
    private suspend fun buildPopulationDataProviderEntry(
      packedMeasurementEncryptionPublicKey: ProtoAny,
      measurementConsumerSigningKey: SigningKeyHandle,
      measurement: InternalMeasurement,
      measurementConsumerCreds: MeasurementConsumerCredentials,
      metric: InternalMetric,
    ): Measurement.DataProviderEntry {
      val dataProviderInfo =
        buildDataProviderInfoMap(
            measurementConsumerCreds.callCredentials,
            listOf(populationDataProvider),
          )
          .values
          .first()

      val filtersList =
        measurement.primitiveReportingSetBasesList
          .map { primitiveReportingSetBasis ->
            val filtersList = primitiveReportingSetBasis.filtersList.filter { !it.isNullOrBlank() }
            if (filtersList.isEmpty()) {
              ""
            } else {
              buildConjunction(filtersList)
            }
          }
          .filter { it.isNotBlank() }

      val requisitionSpec = requisitionSpec {
        population =
          RequisitionSpecKt.population {
            filter =
              RequisitionSpecKt.eventFilter {
                if (filtersList.isNotEmpty()) {
                  expression = buildDisjunction(filtersList)
                }
              }
            interval = metric.timeInterval
          }
        measurementPublicKey = packedMeasurementEncryptionPublicKey
        nonce = secureRandom.nextLong()
      }
      val encryptRequisitionSpec =
        encryptRequisitionSpec(
          signRequisitionSpec(requisitionSpec, measurementConsumerSigningKey),
          dataProviderInfo.publicKey.unpack(),
        )

      return dataProviderEntry {
        key = populationDataProvider
        value =
          MeasurementKt.DataProviderEntryKt.value {
            dataProviderCertificate = dataProviderInfo.certificateName
            dataProviderPublicKey = dataProviderInfo.publicKey.message
            this.encryptedRequisitionSpec = encryptRequisitionSpec
            nonceHash = Hashing.hashSha256(requisitionSpec.nonce)
          }
      }
    }

    /**
     * Builds a [List] of [Measurement.DataProviderEntry] messages from
     * [eventGroupEntriesByDataProvider].
     */
    private fun buildDataProviderEntries(
      eventGroupEntriesByDataProvider: Map<DataProviderKey, List<EventGroupEntry>>,
      packedMeasurementEncryptionPublicKey: ProtoAny,
      measurementConsumerSigningKey: SigningKeyHandle,
      dataProviderInfoMap: Map<String, DataProviderInfo>,
    ): List<Measurement.DataProviderEntry> {
      return eventGroupEntriesByDataProvider.map { (dataProviderKey, eventGroupEntriesList) ->
        val dataProviderName: String = dataProviderKey.toName()
        val dataProviderInfo = dataProviderInfoMap.getValue(dataProviderName)

        val requisitionSpec = requisitionSpec {
          events = RequisitionSpecKt.events { eventGroups += eventGroupEntriesList }
          measurementPublicKey = packedMeasurementEncryptionPublicKey
          nonce = secureRandom.nextLong()
        }
        val encryptRequisitionSpec =
          encryptRequisitionSpec(
            signRequisitionSpec(requisitionSpec, measurementConsumerSigningKey),
            dataProviderInfo.publicKey.unpack(),
          )

        dataProviderEntry {
          key = dataProviderName
          value =
            MeasurementKt.DataProviderEntryKt.value {
              dataProviderCertificate = dataProviderInfo.certificateName
              dataProviderPublicKey = dataProviderInfo.publicKey.message
              this.encryptedRequisitionSpec = encryptRequisitionSpec
              nonceHash = Hashing.hashSha256(requisitionSpec.nonce)
            }
        }
      }
    }

    /**
     * Converts the event groups included in an [InternalMeasurement] to [EventGroupEntry]s,
     * grouping them by DataProvider.
     */
    private fun groupEventGroupEntriesByDataProvider(
      measurement: InternalMeasurement,
      internalPrimitiveReportingSetMap: Map<String, InternalReportingSet>,
    ): Map<DataProviderKey, List<EventGroupEntry>> {
      return measurement.primitiveReportingSetBasesList
        .flatMap { primitiveReportingSetBasis ->
          val internalPrimitiveReportingSet =
            internalPrimitiveReportingSetMap.getValue(
              primitiveReportingSetBasis.externalReportingSetId
            )

          val filters = primitiveReportingSetBasis.filtersList.filter { !it.isNullOrBlank() }
          val entryValue =
            RequisitionSpecKt.EventGroupEntryKt.value {
              collectionInterval = measurement.timeInterval
              if (filters.isNotEmpty()) {
                filter = RequisitionSpecKt.eventFilter { expression = buildConjunction(filters) }
              }
            }
          internalPrimitiveReportingSet.primitive.eventGroupKeysList.map { internalEventGroupKey ->
            val cmmsEventGroupKey =
              CmmsEventGroupKey(
                internalEventGroupKey.cmmsDataProviderId,
                internalEventGroupKey.cmmsEventGroupId,
              )
            cmmsEventGroupKey to
              RequisitionSpecKt.eventGroupEntry {
                key = cmmsEventGroupKey.toName()
                this.value = entryValue
              }
          }
        }
        .groupBy(
          { (cmmsEventGroupKey, _) -> DataProviderKey(cmmsEventGroupKey.dataProviderId) },
          { (_, eventGroupEntry) -> eventGroupEntry },
        )
    }

    /** Combines event group filters. */
    private fun buildConjunction(filters: Collection<String>): String {
      return filters.joinToString(separator = " && ") { filter -> "($filter)" }
    }

    /** Combines event group filters. */
    private fun buildDisjunction(filters: Collection<String>): String {
      return filters.joinToString(separator = " || ") { filter -> "($filter)" }
    }

    /** Gets a [MeasurementConsumer] based on a CMMS ID. */
    private suspend fun getMeasurementConsumer(
      measurementConsumerCreds: MeasurementConsumerCredentials
    ): MeasurementConsumer {
      val measurementConsumerName = measurementConsumerCreds.resourceKey.toName()
      return try {
        measurementConsumersStub
          .withCallCredentials(measurementConsumerCreds.callCredentials)
          .getMeasurementConsumer(getMeasurementConsumerRequest { name = measurementConsumerName })
      } catch (e: StatusException) {
        throw when (e.status.code) {
            Status.Code.NOT_FOUND ->
              Status.NOT_FOUND.withDescription("$measurementConsumerName not found.")
            else ->
              Status.UNKNOWN.withDescription(
                "Unable to retrieve the measurement consumer [$measurementConsumerName]."
              )
          }
          .withCause(e)
          .asRuntimeException()
      }
    }

    /** Gets a signing certificate x509Der in ByteString. */
    private suspend fun getSigningCertificateDer(
      measurementConsumerCreds: MeasurementConsumerCredentials
    ): ByteString {
      val certificate =
        certificateCache.getValue(
          ResourceNameApiAuthenticationKey(
            name = measurementConsumerCreds.signingCertificateKey.toName(),
            apiAuthenticationKey = measurementConsumerCreds.callCredentials.apiAuthenticationKey,
          )
        )

      return certificate.x509Der
    }

    /**
     * Syncs [InternalMeasurement]s with the CMMS [Measurement]s.
     *
     * @return a boolean to indicate whether any [InternalMeasurement] was updated.
     */
    suspend fun syncInternalMeasurements(
      internalMeasurements: List<InternalMeasurement>,
      measurementConsumerCreds: MeasurementConsumerCredentials,
    ): Boolean {
      return syncInternalMeasurementsInternal(internalMeasurements, measurementConsumerCreds)
    }

    private suspend fun syncInternalMeasurementsInternal(
      internalMeasurements: List<InternalMeasurement>,
      measurementConsumerCreds: MeasurementConsumerCredentials,
    ): Boolean {
      val failedMeasurements: MutableList<Measurement> = mutableListOf()
      val internalMeasurementsByName: Map<String, InternalMeasurement> =
        internalMeasurements
          .filter { it.cmmsMeasurementId.isNotEmpty() }
          .associateBy {
            MeasurementKey(
                measurementConsumerCreds.resourceKey.measurementConsumerId,
                it.cmmsMeasurementId,
              )
              .toName()
          }

      Span.current()
        .addEvent(
          "reporting.kingdom_measurements.fetch_started",
          Attributes.builder()
            .put(ReportTraceAttributes.LIFECYCLE_STAGE, "kingdom_measurement_sync")
            .put("xmm.measurement.count", internalMeasurements.size.toLong())
            .build(),
        )

      // Most Measurements are expected to be SUCCEEDED so SUCCEEDED Measurements will be collected
      // via a Flow.
      val succeededMeasurements: Flow<Measurement> =
        getCmmsMeasurements(
            internalMeasurements,
            internalMeasurementsByName,
            measurementConsumerCreds,
          )
          .transform { measurements ->
            for (measurement in measurements) {
              val outcome =
                when (measurement.state) {
                  Measurement.State.SUCCEEDED -> "succeeded"
                  Measurement.State.CANCELLED,
                  Measurement.State.FAILED -> "failed"
                  Measurement.State.COMPUTING,
                  Measurement.State.AWAITING_REQUISITION_FULFILLMENT -> "in_progress"
                  Measurement.State.STATE_UNSPECIFIED,
                  Measurement.State.UNRECOGNIZED -> "unknown"
                }
              val measurementSpec: MeasurementSpec = measurement.measurementSpec.unpack()
              val reportAttributes = ReportTraceAttributes.fromMeasurementSpec(measurementSpec)
              ReportTracing.traceSuspending(
                spanName = "reporting.kingdom_measurement.observed",
                attributes =
                  Attributes.builder()
                    .putAll(reportAttributes)
                    .put(ReportTraceAttributes.LIFECYCLE_STAGE, "kingdom_measurement_sync")
                    .put(ReportTraceAttributes.MEASUREMENT_NAME, measurement.name)
                    .put(ReportTraceAttributes.MEASUREMENT_STATE, measurement.state.name)
                    .put(ReportTraceAttributes.OUTCOME, outcome)
                    .build(),
              ) {}
              ReportTraceLogging.log(
                logger,
                "reporting.kingdom_measurement.observed",
                ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "kingdom_measurement_sync",
                ReportTraceAttributes.BASIC_REPORT_NAME_STRING to
                  reportAttributes.get(ReportTraceAttributes.BASIC_REPORT_NAME),
                ReportTraceAttributes.REPORT_NAME_STRING to
                  reportAttributes.get(ReportTraceAttributes.REPORT_NAME),
                ReportTraceAttributes.METRIC_NAME_STRING to
                  reportAttributes.get(ReportTraceAttributes.METRIC_NAME),
                ReportTraceAttributes.MEASUREMENT_NAME_STRING to measurement.name,
                ReportTraceAttributes.MEASUREMENT_STATE_STRING to measurement.state.name,
                ReportTraceAttributes.OUTCOME_STRING to outcome,
              )
              @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf enums cannot be null.
              when (measurement.state) {
                Measurement.State.SUCCEEDED -> emit(measurement)
                Measurement.State.CANCELLED,
                Measurement.State.FAILED -> failedMeasurements.add(measurement)
                Measurement.State.COMPUTING,
                Measurement.State.AWAITING_REQUISITION_FULFILLMENT -> {}
                Measurement.State.STATE_UNSPECIFIED ->
                  failGrpc(status = Status.FAILED_PRECONDITION, cause = IllegalStateException()) {
                    "The CMMS measurement state should've been set."
                  }
                Measurement.State.UNRECOGNIZED -> {
                  failGrpc(status = Status.FAILED_PRECONDITION, cause = IllegalStateException()) {
                    "Unrecognized CMMS measurement state."
                  }
                }
              }
            }
          }

      var anyUpdate = false

      val callBatchSetInternalMeasurementResultsRpc: suspend (List<Measurement>) -> Unit =
        { items ->
          traceMeasurementSyncBatch(items.map { it.name }, internalMeasurementsByName) {
            batchSetInternalMeasurementResults(items, measurementConsumerCreds)
          }
        }
      val count =
        submitBatchRequests(
            succeededMeasurements,
            BATCH_SET_MEASUREMENT_RESULTS_LIMIT,
            callBatchSetInternalMeasurementResultsRpc,
            // Writes to the internal Measurements table from the read/poll path, not Kingdom, so
            // it doesn't share the Kingdom-dispatch concurrency flag.
            concurrency = 3,
          ) { _: Unit ->
            emptyList<Unit>()
          }
          .count()

      if (count > 0) {
        anyUpdate = true
        Span.current()
          .addEvent(
            "reporting.measurement_results.persisted",
            Attributes.of(ReportTraceAttributes.OUTCOME, "succeeded"),
          )
      }

      if (failedMeasurements.isNotEmpty()) {
        val callBatchSetInternalMeasurementFailuresRpc: suspend (List<Measurement>) -> Unit =
          { items ->
            traceMeasurementSyncBatch(items.map { it.name }, internalMeasurementsByName) {
              batchSetInternalMeasurementFailures(
                items,
                measurementConsumerCreds.resourceKey.measurementConsumerId,
              )
            }
          }
        submitBatchRequests(
            failedMeasurements.asFlow(),
            BATCH_SET_MEASUREMENT_FAILURES_LIMIT,
            callBatchSetInternalMeasurementFailuresRpc,
            // Same reasoning as the adjacent BATCH_SET_MEASUREMENT_RESULTS_LIMIT call.
            concurrency = 3,
          ) { _: Unit ->
            emptyList<Unit>()
          }
          .collect {}

        anyUpdate = true
        Span.current()
          .addEvent(
            "reporting.measurement_failures.persisted",
            Attributes.of(ReportTraceAttributes.OUTCOME, "failed_measurement_recorded"),
          )
      }

      return anyUpdate
    }

    /**
     * Sets a batch of failed [InternalMeasurement]s and stores their failure states using the given
     * failed or canceled CMMS [Measurement]s.
     */
    private suspend fun batchSetInternalMeasurementFailures(
      failedMeasurementsList: List<Measurement>,
      cmmsMeasurementConsumerId: String,
    ) {
      val batchSetInternalMeasurementFailuresRequest = batchSetMeasurementFailuresRequest {
        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
        measurementFailures +=
          failedMeasurementsList.map { measurement ->
            measurementFailure {
              cmmsMeasurementId = MeasurementKey.fromName(measurement.name)!!.measurementId
              if (measurement.hasFailure()) {
                failure = measurement.failure.toInternal()
              }
            }
          }
      }

      try {
        internalMeasurementsStub.batchSetMeasurementFailures(
          batchSetInternalMeasurementFailuresRequest
        )
      } catch (e: StatusException) {
        throw Status.INTERNAL.withDescription("Unable to set measurement failures for Measurements")
          .withCause(e)
          .asRuntimeException()
      }
    }

    /**
     * Sets a batch of succeeded [InternalMeasurement]s and stores the measurement results of the
     * given succeeded CMMS [Measurement]s.
     */
    private suspend fun batchSetInternalMeasurementResults(
      succeededMeasurementsList: List<Measurement>,
      measurementConsumerCreds: MeasurementConsumerCredentials,
    ) {
      val batchSetMeasurementResultsRequest = batchSetMeasurementResultsRequest {
        cmmsMeasurementConsumerId = measurementConsumerCreds.resourceKey.measurementConsumerId
        measurementResults +=
          succeededMeasurementsList.map { measurement ->
            buildInternalMeasurementResult(measurement, measurementConsumerCreds)
          }
      }

      try {
        internalMeasurementsStub.batchSetMeasurementResults(batchSetMeasurementResultsRequest)
      } catch (e: StatusException) {
        throw Exception("Unable to set measurement results for Measurements.", e)
      }
    }

    /** Retrieves [Measurement]s from the CMMS. */
    private suspend fun getCmmsMeasurements(
      internalMeasurements: List<InternalMeasurement>,
      internalMeasurementsByName: Map<String, InternalMeasurement>,
      measurementConsumerCreds: MeasurementConsumerCredentials,
    ): Flow<List<Measurement>> {
      val measurementNames: Flow<String> = flow {
        buildSet {
          for (internalMeasurement in internalMeasurements) {
            val name =
              MeasurementKey(
                  measurementConsumerCreds.resourceKey.measurementConsumerId,
                  internalMeasurement.cmmsMeasurementId,
                )
                .toName()
            // Checks if the set already contains the name
            if (!contains(name)) {
              // If the set doesn't contain the name, emit it and add it to the set so it won't
              // get emitted again.
              emit(name)
              add(name)
            }
          }
        }
      }

      val batchSize = AtomicInteger(kingdomMeasurementGetBatchSize)
      val callBatchGetMeasurementsRpc: suspend (List<String>) -> BatchGetMeasurementsResponse =
        { items ->
          traceMeasurementSyncBatch(items, internalMeasurementsByName) {
            batchGetCmmsMeasurements(measurementConsumerCreds, items, batchSize)
          }
        }

      // Keep reads parallel as well as creates: smaller batches must not serialize report polling.
      return submitBatchRequests(
        measurementNames,
        kingdomMeasurementGetBatchSize,
        callBatchGetMeasurementsRpc,
        concurrency = kingdomMeasurementBatchConcurrency,
      ) { response: BatchGetMeasurementsResponse ->
        response.measurementsList
      }
    }

    private suspend fun <T> traceMeasurementSyncBatch(
      measurementNames: List<String>,
      internalMeasurementsByName: Map<String, InternalMeasurement>,
      block: suspend () -> T,
    ): T {
      return try {
        block()
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        for (measurementName in measurementNames) {
          val internalMeasurement = internalMeasurementsByName[measurementName]
          val attributes =
            Attributes.builder()
              .put(ReportTraceAttributes.LIFECYCLE_STAGE, "kingdom_measurement_sync")
              .put(ReportTraceAttributes.MEASUREMENT_NAME, measurementName)
              .also { builder ->
                internalMeasurement
                  ?.cmmsCreateMeasurementRequestId
                  ?.takeIf(String::isNotEmpty)
                  ?.let { builder.put(ReportTraceAttributes.MEASUREMENT_REQUEST_ID, it) }
              }
              .build()
          ReportTracing.recordFailure(
            spanName = "reporting.kingdom_measurement.sync_failed",
            attributes = attributes,
            error = e,
          )
          ReportTraceLogging.log(
            logger,
            "reporting.kingdom_measurement.sync_failed",
            ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "kingdom_measurement_sync",
            ReportTraceAttributes.MEASUREMENT_NAME_STRING to measurementName,
            ReportTraceAttributes.MEASUREMENT_REQUEST_ID_STRING to
              internalMeasurement?.cmmsCreateMeasurementRequestId,
            ReportTraceAttributes.OUTCOME_STRING to "failed",
            ReportTraceAttributes.ERROR_TYPE_STRING to ReportTraceAttributes.errorType(e),
            ReportTraceAttributes.ERROR_CODE_STRING to ReportTraceAttributes.errorCode(e),
          )
        }
        throw MeasurementSyncException(measurementNames.toSet(), e)
      }
    }

    /**
     * Reads CMMS measurements in adaptive public batches.
     *
     * Read-only requests are safe to replay after an ambiguous transport failure. Each successful
     * public batch get retains its consistent read; separate public batches may reflect different
     * moments, as with the existing outer batching.
     */
    private suspend fun batchGetCmmsMeasurements(
      measurementConsumerCreds: MeasurementConsumerCredentials,
      measurementNames: List<String>,
      batchSize: AtomicInteger,
    ): BatchGetMeasurementsResponse {
      try {
        val responses =
          measurementsStub
            .withCallCredentials(measurementConsumerCreds.callCredentials)
            .batchResourcesWithAdaptiveBatchSize(
              items = measurementNames,
              startingBatchSize = minOf(measurementNames.size, batchSize.get()),
              onBatchSizeReduced = { oldSize, newSize ->
                batchSize.updateAndGet { minOf(it, newSize) }
                logger.info(
                  "Reducing Kingdom BatchGetMeasurements from $oldSize to $newSize after a message-size error"
                )
              },
            ) { items ->
              kingdomRpcSemaphore.withPermit {
                batchGetMeasurements(
                    batchGetMeasurementsRequest {
                      parent = measurementConsumerCreds.resourceKey.toName()
                      names += items
                    }
                  )
                  .measurementsList
              }
            }
            .toList()
        return batchGetMeasurementsResponse { measurements += responses.flatten() }
      } catch (e: StatusException) {
        throw when (e.status.code) {
            Status.Code.NOT_FOUND -> Status.NOT_FOUND.withDescription("Measurements not found.")
            Status.Code.PERMISSION_DENIED ->
              Status.PERMISSION_DENIED.withDescription(
                "Doesn't have permission to get measurements."
              )
            else -> Status.INTERNAL.withDescription("Unable to retrieve Measurements.")
          }
          .withCause(e)
          .asRuntimeException()
      }
    }

    /** Builds an [InternalMeasurement.Result]. */
    private suspend fun buildInternalMeasurementResult(
      measurement: Measurement,
      measurementConsumerCreds: MeasurementConsumerCredentials,
    ): BatchSetMeasurementResultsRequest.MeasurementResult {
      val measurementSpec: MeasurementSpec = measurement.measurementSpec.unpack()
      val encryptionPrivateKeyHandle =
        encryptionKeyPairStore.getPrivateKeyHandle(
          measurementConsumerCreds.resourceKey.toName(),
          measurementSpec.measurementPublicKey.unpack<EncryptionPublicKey>().data,
        )
          ?: failGrpc(Status.FAILED_PRECONDITION) {
            "Encryption private key not found for the measurement ${measurement.name}."
          }

      val decryptedMeasurementResults: List<Measurement.Result> =
        measurement.resultsList.map {
          decryptMeasurementResultOutput(
            it,
            encryptionPrivateKeyHandle,
            measurementConsumerCreds.callCredentials,
          )
        }

      return measurementResult {
        cmmsMeasurementId = MeasurementKey.fromName(measurement.name)!!.measurementId
        results +=
          decryptedMeasurementResults.map {
            try {
              it.toInternal(measurement.protocolConfig)
            } catch (e: NoiseMechanismUnrecognizedException) {
              failGrpc(Status.UNKNOWN) {
                listOfNotNull("Unrecognized noise mechanism.", e.message, e.cause?.message)
                  .joinToString(separator = "\n")
              }
            } catch (e: Exception) {
              failGrpc(Status.UNKNOWN) {
                listOfNotNull("Unable to read measurement result.", e.message, e.cause?.message)
                  .joinToString(separator = "\n")
              }
            }
          }
      }
    }

    /** Decrypts a [Measurement.ResultOutput] to [Measurement.Result] */
    private suspend fun decryptMeasurementResultOutput(
      measurementResultOutput: Measurement.ResultOutput,
      encryptionPrivateKeyHandle: PrivateKeyHandle,
      callCredentials: ApiKeyCredentials,
    ): Measurement.Result {
      val certificate =
        certificateCache.getValue(
          ResourceNameApiAuthenticationKey(
            name = measurementResultOutput.certificate,
            apiAuthenticationKey = callCredentials.apiAuthenticationKey,
          )
        )

      val signedResult =
        decryptResult(measurementResultOutput.encryptedResult, encryptionPrivateKeyHandle)

      if (certificate.revocationState != Certificate.RevocationState.REVOCATION_STATE_UNSPECIFIED) {
        throw Status.FAILED_PRECONDITION.withDescription(
            "${certificate.name} revocation state is ${certificate.revocationState}"
          )
          .asRuntimeException()
      }

      val x509Certificate: X509Certificate = readCertificate(certificate.x509Der)
      val trustedIssuer: X509Certificate =
        checkNotNull(trustedCertificates[checkNotNull(x509Certificate.authorityKeyIdentifier)]) {
          "${certificate.name} not issued by trusted CA"
        }

      // TODO: Record verification failure in internal Measurement rather than having the RPC fail.
      try {
        verifyResult(signedResult, x509Certificate, trustedIssuer)
      } catch (e: CertPathValidatorException) {
        throw Exception("Certificate path for ${certificate.name} is invalid", e)
      } catch (e: SignatureException) {
        throw Exception("Measurement result signature is invalid", e)
      }
      return signedResult.unpack()
    }

    /**
     * Returns the [Certificate] from the CMMS system.
     *
     * @param[name] resource name of the [Certificate]
     * @param[apiAuthenticationKey] API key to act as the [MeasurementConsumer] client
     * @throws [StatusRuntimeException] with [Status.FAILED_PRECONDITION] when retrieving the
     *   [Certificate] fails.
     */
    private suspend fun getCertificate(name: String, apiAuthenticationKey: String): Certificate {
      return try {
        certificatesStub
          .withAuthenticationKey(apiAuthenticationKey)
          .getCertificate(getCertificateRequest { this.name = name })
      } catch (e: StatusException) {
        throw when (e.status.code) {
            Status.Code.NOT_FOUND ->
              Status.FAILED_PRECONDITION.withDescription("Certificate $name not found.")
            else -> Status.INTERNAL.withDescription("Unable to retrieve Certificate $name.")
          }
          .withCause(e)
          .asRuntimeException()
      }
    }

    /**
     * Returns the [DataProvider] from the CMMS system.
     *
     * @param[name] resource name of the [DataProvider]
     * @param[apiAuthenticationKey] API key to act as the [MeasurementConsumer] client
     * @throws [StatusRuntimeException] with [Status.FAILED_PRECONDITION] when retrieving the
     *   [DataProvider] fails.
     */
    private suspend fun getDataProvider(name: String, apiAuthenticationKey: String): DataProvider {
      return try {
        dataProvidersStub
          .withAuthenticationKey(apiAuthenticationKey)
          .getDataProvider(getDataProviderRequest { this.name = name })
      } catch (e: StatusException) {
        throw when (e.status.code) {
            Status.Code.NOT_FOUND -> Status.FAILED_PRECONDITION.withDescription("$name not found")
            else -> Status.UNKNOWN.withDescription("Unable to retrieve $name")
          }
          .withCause(e)
          .asRuntimeException()
      }
    }
  }

  override suspend fun getMetric(request: GetMetricRequest): Metric {
    val metricKey =
      grpcRequireNotNull(MetricKey.fromName(request.name)) {
        "Metric name is either unspecified or invalid."
      }

    val measurementConsumerName: String = metricKey.parentKey.toName()
    authorization.check(listOf(request.name, measurementConsumerName), Permission.GET)

    val measurementConsumerConfig =
      measurementConsumerConfigs.configsMap[measurementConsumerName]
        ?: throw Status.INTERNAL.withDescription("Config not found for $measurementConsumerName")
          .asRuntimeException()
    val measurementConsumerCredentials =
      MeasurementConsumerCredentials.fromConfig(metricKey.parentKey, measurementConsumerConfig)

    val internalMetric: InternalMetric =
      try {
          batchGetInternalMetrics(
            metricKey.parentKey.measurementConsumerId,
            listOf(metricKey.metricId),
          )
        } catch (e: StatusException) {
          throw when (e.status.code) {
              Status.Code.NOT_FOUND ->
                Status.NOT_FOUND.withDescription("Metric ${request.name} not found")
              else -> Status.INTERNAL
            }
            .withCause(e)
            .asRuntimeException()
        }
        .single()
    return syncAndConvertInternalMetricsToPublicMetrics(
        mapOf(internalMetric.state to listOf(internalMetric)),
        measurementConsumerCredentials,
      )
      .single()
  }

  override suspend fun batchGetMetrics(request: BatchGetMetricsRequest): BatchGetMetricsResponse {
    val parentKey =
      grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
        "Parent is either unspecified or invalid."
      }
    val measurementConsumerName: String = parentKey.toName()

    // TODO(@SanjayVas): Consider also allowing permission on each Metric.
    authorization.check(measurementConsumerName, Permission.GET)

    val measurementConsumerConfig =
      measurementConsumerConfigs.configsMap[measurementConsumerName]
        ?: throw Status.INTERNAL.withDescription("Config not found for $measurementConsumerName")
          .asRuntimeException()
    val measurementConsumerCreds =
      MeasurementConsumerCredentials.fromConfig(parentKey, measurementConsumerConfig)

    grpcRequire(request.namesList.isNotEmpty()) { "No metric name is provided." }
    grpcRequire(request.namesList.size <= MAX_BATCH_SIZE) {
      "At most $MAX_BATCH_SIZE metrics can be supported in a batch."
    }

    val metricIds: List<String> =
      request.namesList.map { metricName ->
        val metricKey =
          grpcRequireNotNull(MetricKey.fromName(metricName)) {
            "Metric name is either unspecified or invalid."
          }
        metricKey.metricId
      }

    val internalMetricsByState: Map<InternalMetric.State, List<InternalMetric>> =
      try {
          batchGetInternalMetrics(parentKey.measurementConsumerId, metricIds)
        } catch (e: StatusException) {
          throw when (e.status.code) {
              Status.Code.NOT_FOUND -> Status.NOT_FOUND.withDescription("Metric not found")
              else -> Status.INTERNAL
            }
            .withCause(e)
            .asRuntimeException()
        }
        .groupBy { it.state }

    return batchGetMetricsResponse {
      metrics +=
        syncAndConvertInternalMetricsToPublicMetrics(
          internalMetricsByState,
          measurementConsumerCreds,
        )
    }
  }

  override suspend fun listMetrics(request: ListMetricsRequest): ListMetricsResponse {
    val parentKey =
      grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
        "Parent is either unspecified or invalid."
      }

    val measurementConsumerName: String = parentKey.toName()
    authorization.check(measurementConsumerName, Permission.LIST)

    val measurementConsumerConfig =
      measurementConsumerConfigs.configsMap[measurementConsumerName]
        ?: throw Status.INTERNAL.withDescription("Config not found for $measurementConsumerName")
          .asRuntimeException()
    val measurementConsumerCreds =
      MeasurementConsumerCredentials.fromConfig(parentKey, measurementConsumerConfig)

    val listMetricsPageToken: ListMetricsPageToken = request.toListMetricsPageToken()
    val streamInternalMetricRequest: StreamMetricsRequest =
      listMetricsPageToken.toStreamMetricsRequest()

    val results: List<InternalMetric> =
      try {
        internalMetricsStub.streamMetrics(streamInternalMetricRequest).toList()
      } catch (e: StatusException) {
        throw Status.INTERNAL.withCause(e).asRuntimeException()
      }

    if (results.isEmpty()) {
      return ListMetricsResponse.getDefaultInstance()
    }

    val nextPageToken: ListMetricsPageToken? =
      if (results.size > listMetricsPageToken.pageSize) {
        listMetricsPageToken.copy {
          lastMetric = previousPageEnd {
            cmmsMeasurementConsumerId = results[results.lastIndex - 1].cmmsMeasurementConsumerId
            externalMetricId = results[results.lastIndex - 1].externalMetricId
          }
        }
      } else {
        null
      }

    val subResultsByState: Map<InternalMetric.State, List<InternalMetric>> =
      results.subList(0, min(results.size, listMetricsPageToken.pageSize)).groupBy { it.state }

    return listMetricsResponse {
      metrics +=
        syncAndConvertInternalMetricsToPublicMetrics(subResultsByState, measurementConsumerCreds)

      if (nextPageToken != null) {
        this.nextPageToken = nextPageToken.toByteString().base64UrlEncode()
      }
    }
  }

  override suspend fun invalidateMetric(request: InvalidateMetricRequest): Metric {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val metricKey =
      MetricKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val measurementConsumerName: String = metricKey.parentKey.toName()
    authorization.check(measurementConsumerName, Permission.INVALIDATE)

    try {
      return internalMetricsStub
        .invalidateMetric(
          invalidateMetricRequest {
            cmmsMeasurementConsumerId = metricKey.cmmsMeasurementConsumerId
            externalMetricId = metricKey.metricId
          }
        )
        .toMetric(variances)
    } catch (e: StatusException) {
      throw when (InternalErrors.getReason(e)) {
        InternalErrors.Reason.METRIC_NOT_FOUND ->
          MetricNotFoundException(request.name, e).asStatusRuntimeException(Status.Code.NOT_FOUND)
        InternalErrors.Reason.INVALID_METRIC_STATE_TRANSITION ->
          InvalidMetricStateTransitionException(
              request.name,
              Metric.State.FAILED,
              Metric.State.INVALID,
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        InternalErrors.Reason.MEASUREMENT_CONSUMER_NOT_FOUND,
        InternalErrors.Reason.BASIC_REPORT_ALREADY_EXISTS,
        InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
        InternalErrors.Reason.INVALID_FIELD_VALUE,
        InternalErrors.Reason.BASIC_REPORT_NOT_FOUND,
        InternalErrors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND,
        InternalErrors.Reason.REPORT_RESULT_NOT_FOUND,
        InternalErrors.Reason.REPORTING_SET_RESULT_NOT_FOUND,
        InternalErrors.Reason.REPORTING_WINDOW_RESULT_NOT_FOUND,
        InternalErrors.Reason.BASIC_REPORT_STATE_INVALID,
        InternalErrors.Reason.INVALID_BASIC_REPORT,
        InternalErrors.Reason.REPORT_COMPUTATION_NOT_FOUND,
        InternalErrors.Reason.REPORT_COMPUTATION_STATE_INVALID,
        null -> Status.INTERNAL.withCause(e).asRuntimeException()
      }
    }
  }

  /**
   * Gets a batch of [InternalMetric]s.
   *
   * @throws StatusException
   */
  private suspend fun batchGetInternalMetrics(
    cmmsMeasurementConsumerId: String,
    metricIds: List<String>,
  ): List<InternalMetric> {
    val batchGetMetricsRequest = batchGetMetricsRequest {
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      this.externalMetricIds += metricIds
    }

    return internalMetricsStub.batchGetMetrics(batchGetMetricsRequest).metricsList
  }

  override suspend fun createMetric(request: CreateMetricRequest): Metric {
    val parentKey =
      grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
        "Parent is either unspecified or invalid."
      }
    val result =
      ReportTracing.traceSuspending(
        spanName = "reporting.metric.create",
        attributes = metricCreationTraceAttributes(parentKey, request),
      ) {
        createMetricInternal(request, parentKey)
      }
    if (result.internalMetric.state == InternalMetric.State.RUNNING) {
      measurementSupplier.createCmmsMeasurements(
        listOf(
          MeasurementSupplier.RunningMetric(
            result.internalMetric,
            result.effectiveModelLineName,
            requestMetricFieldPath = "metric",
          )
        ),
        result.internalPrimitiveReportingSetMap,
        result.measurementConsumerCredentials,
      )
    }
    return result.metric
  }

  private suspend fun createMetricInternal(
    request: CreateMetricRequest,
    parentKey: MeasurementConsumerKey,
  ): CreatedMetric {
    grpcRequire(request.hasMetric()) { "Metric is not specified." }
    validateBasicReport(request.metric.basicReport, parentKey, "metric.basic_report")
    val measurementConsumerName: String = parentKey.toName()
    val reportingSetKey =
      ReportingSetKey.fromName(request.metric.reportingSet)
        ?: throw Status.INVALID_ARGUMENT.withDescription("metric.reporting_set is invalid")
          .asRuntimeException()
    if (reportingSetKey.parentKey != parentKey) {
      throw Status.INVALID_ARGUMENT.withDescription("metric.reporting_set has incorrect parent")
        .asRuntimeException()
    }

    val measurementConsumerConfig =
      measurementConsumerConfigs.configsMap[measurementConsumerName]
        ?: throw Status.INTERNAL.withDescription("Config not found for $measurementConsumerName")
          .asRuntimeException()
    val measurementConsumerCreds =
      MeasurementConsumerCredentials.fromConfig(parentKey, measurementConsumerConfig)
    val effectiveModelLineName =
      try {
        getEffectiveModelLine(
          request.metric.modelLine,
          "metric.model_line",
          measurementConsumerName,
        )
      } catch (e: InvalidFieldValueException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    val requiredPermissionIds = buildSet {
      add(Permission.CREATE)
      if (effectiveModelLineName.isNotEmpty()) {
        val modelLine =
          try {
            kingdomModelLinesStub
              .withAuthenticationKey(measurementConsumerCreds.callCredentials.apiAuthenticationKey)
              .getModelLine(getModelLineRequest { name = effectiveModelLineName })
          } catch (e: StatusException) {
            throw when (e.status.code) {
              Status.Code.NOT_FOUND ->
                ModelLineNotFoundException(effectiveModelLineName, e)
                  .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
              else -> Status.INTERNAL.withCause(e).asRuntimeException()
            }
          }
        if (modelLine.type == ModelLine.Type.DEV) {
          add(Permission.CREATE_WITH_DEV_MODEL_LINE)
        }
      }
    }
    authorization.check(measurementConsumerName, requiredPermissionIds)

    val batchGetReportingSetsResponse =
      batchGetInternalReportingSets(
        parentKey.measurementConsumerId,
        listOf(reportingSetKey.reportingSetId),
      )

    val internalPrimitiveReportingSetMap: Map<String, InternalReportingSet> =
      buildInternalPrimitiveReportingSetMap(
        parentKey.measurementConsumerId,
        batchGetReportingSetsResponse.reportingSetsList,
      )

    val internalCreateMetricRequest: InternalCreateMetricRequest =
      buildInternalCreateMetricRequest(
        parentKey.measurementConsumerId,
        request,
        batchGetReportingSetsResponse.reportingSetsList.single(),
        internalPrimitiveReportingSetMap,
      )

    val internalMetric =
      try {
        internalMetricsStub.createMetric(internalCreateMetricRequest)
      } catch (e: StatusException) {
        throw when (e.status.code) {
            Status.Code.ALREADY_EXISTS ->
              Status.ALREADY_EXISTS.withDescription(
                "Metric with ID ${request.metricId} already exists under ${request.parent}"
              )
            Status.Code.NOT_FOUND ->
              Status.NOT_FOUND.withDescription("Reporting set used in the metric not found.")
            Status.Code.FAILED_PRECONDITION ->
              Status.FAILED_PRECONDITION.withDescription(
                "Unable to create the metric. The measurement consumer not found."
              )
            else -> Status.UNKNOWN.withDescription("Unable to create Metric.")
          }
          .withCause(e)
          .asRuntimeException()
      }

    // Convert the internal metric to public and return it.
    val metric = internalMetric.toMetric(variances)
    Span.current()
      .setAttribute(ReportTraceAttributes.METRIC_STATE, metric.state.name)
      .setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
    return CreatedMetric(
      internalMetric,
      effectiveModelLineName,
      internalPrimitiveReportingSetMap,
      measurementConsumerCreds,
      metric,
    )
  }

  override suspend fun batchCreateMetrics(
    request: BatchCreateMetricsRequest
  ): BatchCreateMetricsResponse {
    val parentKey =
      grpcRequireNotNull(MeasurementConsumerKey.fromName(request.parent)) {
        "Parent is either unspecified or invalid."
      }
    grpcRequire(request.requestsList.isNotEmpty()) { "Requests is empty." }
    grpcRequire(request.requestsList.size <= MAX_BATCH_SIZE) {
      "At most $MAX_BATCH_SIZE requests can be supported in a batch."
    }
    val result =
      try {
        batchCreateMetricsInternal(request, parentKey)
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        for (createMetricRequest in request.requestsList) {
          ReportTracing.recordFailure(
            spanName = "reporting.metric.creation_failed",
            attributes = metricCreationTraceAttributes(parentKey, createMetricRequest),
            error = e,
          )
        }
        throw e
      }
    if (result.runningMetrics.isNotEmpty()) {
      measurementSupplier.createCmmsMeasurements(
        result.runningMetrics,
        result.internalPrimitiveReportingSetMap,
        result.measurementConsumerCredentials,
      )
    }
    return batchCreateMetricsResponse {
      metrics += result.internalMetrics.map { it.toMetric(variances) }
    }
  }

  private suspend fun batchCreateMetricsInternal(
    request: BatchCreateMetricsRequest,
    parentKey: MeasurementConsumerKey,
  ): CreatedMetrics {
    request.requestsList.forEachIndexed { index, createMetricRequest ->
      grpcRequire(createMetricRequest.hasMetric()) { "Metric is not specified." }
      validateBasicReport(
        createMetricRequest.metric.basicReport,
        parentKey,
        "requests[$index].metric.basic_report",
      )
    }

    request.requestsList
      .map { it.metric.basicReport }
      .filter(String::isNotBlank)
      .distinct()
      .singleOrNull()
      ?.let { Span.current().setAttribute(ReportTraceAttributes.BASIC_REPORT_NAME, it) }
    request.requestsList
      .map { it.metric.containingReport }
      .filter(String::isNotBlank)
      .distinct()
      .singleOrNull()
      ?.let { Span.current().setAttribute(ReportTraceAttributes.REPORT_NAME, it) }

    val measurementConsumerName: String = parentKey.toName()
    val measurementConsumerConfig =
      measurementConsumerConfigs.configsMap[measurementConsumerName]
        ?: throw Status.INTERNAL.withDescription("Config not found for $measurementConsumerName")
          .asRuntimeException()
    val measurementConsumerCreds =
      MeasurementConsumerCredentials.fromConfig(parentKey, measurementConsumerConfig)
    val effectiveModelLineNames =
      request.requestsList.mapIndexed { index, subRequest ->
        try {
          getEffectiveModelLine(
            subRequest.metric.modelLine,
            "requests[$index].metric.model_line",
            measurementConsumerName,
          )
        } catch (e: InvalidFieldValueException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }

    // Resolve each distinct model line once instead of once per request: a batch commonly has
    // many requests that share the same model line, and each resolution is a network call.
    val modelLinesStub =
      kingdomModelLinesStub.withAuthenticationKey(
        measurementConsumerCreds.callCredentials.apiAuthenticationKey
      )
    val hasDevModelLine: Boolean = coroutineScope {
      val results: List<Result<ModelLine>> =
        effectiveModelLineNames
          .filter { it.isNotEmpty() }
          .distinct()
          .map { effectiveModelLineName ->
            async {
              try {
                Result.success(
                  modelLinesStub.getModelLine(getModelLineRequest { name = effectiveModelLineName })
                )
              } catch (e: CancellationException) {
                throw e
              } catch (e: StatusException) {
                Result.failure(
                  when (e.status.code) {
                    Status.Code.NOT_FOUND ->
                      ModelLineNotFoundException(effectiveModelLineName, e)
                        .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
                    else ->
                      Status.INTERNAL.withCause(e)
                        .withDescription("Unable to retrieve ModelLine $effectiveModelLineName.")
                        .asRuntimeException()
                  }
                )
              }
            }
          }
          .map { it.await() }
      // Throw the first failure in request order (not completion order) so an identical batch
      // with multiple invalid model lines reports the same error on every attempt.
      results.forEach { result -> result.exceptionOrNull()?.let { throw it } }
      results.any { it.getOrThrow().type == ModelLine.Type.DEV }
    }

    val requiredPermissionIds = buildSet {
      add(Permission.CREATE)
      if (hasDevModelLine) {
        add(Permission.CREATE_WITH_DEV_MODEL_LINE)
      }
    }
    authorization.check(measurementConsumerName, requiredPermissionIds)

    val metricIds = request.requestsList.map { it.metricId }
    grpcRequire(metricIds.size == metricIds.distinct().size) {
      "Duplicate metric IDs in the request."
    }

    val reportingSetNames =
      request.requestsList
        .map {
          grpcRequire(it.hasMetric()) { "Metric is not specified." }

          it.metric.reportingSet
        }
        .distinct()

    val callRpc: suspend (List<String>) -> BatchGetReportingSetsResponse = { items ->
      val externalReportingSetIds: List<String> =
        items.map {
          val reportingSetKey =
            grpcRequireNotNull(ReportingSetKey.fromName(it)) { "Invalid reporting set name $it." }

          if (reportingSetKey.cmmsMeasurementConsumerId != parentKey.measurementConsumerId) {
            failGrpc(Status.PERMISSION_DENIED) { "No access to the reporting set [$it]." }
          }

          reportingSetKey.reportingSetId
        }
      batchGetInternalReportingSets(parentKey.measurementConsumerId, externalReportingSetIds)
    }

    val reportingSetNameToInternalReportingSetMap: Map<String, InternalReportingSet> = buildMap {
      // Bounded by how many distinct ReportingSets a report's Metrics reference, not by Metric
      // count, so it doesn't share the Kingdom-dispatch concurrency flag.
      submitBatchRequests(
          reportingSetNames.asFlow(),
          BATCH_GET_REPORTING_SETS_LIMIT,
          callRpc,
          concurrency = 3,
        ) { response ->
          response.reportingSetsList
        }
        .collect { reportingSetsList ->
          for (reportingSet in reportingSetsList) {
            putIfAbsent(
              ReportingSetKey(parentKey.measurementConsumerId, reportingSet.externalReportingSetId)
                .toName(),
              reportingSet,
            )
          }
        }
    }

    val internalPrimitiveReportingSetMap: Map<String, InternalReportingSet> =
      buildInternalPrimitiveReportingSetMap(
        parentKey.measurementConsumerId,
        reportingSetNameToInternalReportingSetMap.values,
      )

    val internalCreateMetricRequests: List<InternalCreateMetricRequest> =
      coroutineScope {
          request.requestsList.map { createMetricRequest ->
            async {
              buildInternalCreateMetricRequest(
                parentKey.measurementConsumerId,
                createMetricRequest,
                reportingSetNameToInternalReportingSetMap.getValue(
                  createMetricRequest.metric.reportingSet
                ),
                internalPrimitiveReportingSetMap,
              )
            }
          }
        }
        .awaitAll()

    val internalMetrics =
      try {
        internalMetricsStub
          .batchCreateMetrics(
            internalBatchCreateMetricsRequest {
              cmmsMeasurementConsumerId = parentKey.measurementConsumerId
              requests += internalCreateMetricRequests
            }
          )
          .metricsList
      } catch (e: StatusException) {
        throw when (e.status.code) {
            Status.Code.NOT_FOUND ->
              Status.NOT_FOUND.withDescription("Reporting set used in metrics not found.")
            Status.Code.FAILED_PRECONDITION ->
              Status.FAILED_PRECONDITION.withDescription(
                "Unable to create the metrics. The measurement consumer not found."
              )
            else -> Status.UNKNOWN.withDescription("Unable to create Metrics.")
          }
          .withCause(e)
          .asRuntimeException()
      }

    for (internalMetric in internalMetrics) {
      ReportTracing.traceSuspending(
        spanName = "reporting.metric.created",
        attributes =
          Attributes.builder()
            .put(
              ReportTraceAttributes.METRIC_NAME,
              MetricKey(internalMetric.cmmsMeasurementConsumerId, internalMetric.externalMetricId)
                .toName(),
            )
            .put(ReportTraceAttributes.METRIC_STATE, internalMetric.state.name)
            .put(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_creation")
            .put(ReportTraceAttributes.OUTCOME, "succeeded")
            .also { builder ->
              if (internalMetric.details.basicReport.isNotBlank()) {
                builder.put(
                  ReportTraceAttributes.BASIC_REPORT_NAME,
                  internalMetric.details.basicReport,
                )
              }
              if (internalMetric.details.containingReport.isNotBlank()) {
                builder.put(
                  ReportTraceAttributes.REPORT_NAME,
                  internalMetric.details.containingReport,
                )
              }
            }
            .build(),
      ) {}
    }

    val internalRunningMetrics: List<MeasurementSupplier.RunningMetric> =
      internalMetrics.zip(effectiveModelLineNames).mapIndexedNotNull {
        index,
        (internalMetric, effectiveModelLineName) ->
        if (internalMetric.state == InternalMetric.State.RUNNING) {
          MeasurementSupplier.RunningMetric(
            internalMetric,
            effectiveModelLineName,
            requestMetricFieldPath = "requests[$index].metric",
          )
        } else {
          null
        }
      }
    return CreatedMetrics(
      internalMetrics,
      internalRunningMetrics,
      internalPrimitiveReportingSetMap,
      measurementConsumerCreds,
    )
  }

  private data class CreatedMetric(
    val internalMetric: InternalMetric,
    val effectiveModelLineName: String,
    val internalPrimitiveReportingSetMap: Map<String, InternalReportingSet>,
    val measurementConsumerCredentials: MeasurementConsumerCredentials,
    val metric: Metric,
  )

  private data class CreatedMetrics(
    val internalMetrics: List<InternalMetric>,
    val runningMetrics: List<MeasurementSupplier.RunningMetric>,
    val internalPrimitiveReportingSetMap: Map<String, InternalReportingSet>,
    val measurementConsumerCredentials: MeasurementConsumerCredentials,
  )

  private fun metricCreationTraceAttributes(
    parentKey: MeasurementConsumerKey,
    request: CreateMetricRequest,
  ): Attributes {
    return Attributes.builder()
      .put(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_creation")
      .put(ReportTraceAttributes.OUTCOME, "started")
      .also { builder ->
        if (request.metricId.isNotEmpty()) {
          builder.put(
            ReportTraceAttributes.METRIC_NAME,
            MetricKey(parentKey.measurementConsumerId, request.metricId).toName(),
          )
        }
        if (request.requestId.isNotEmpty()) {
          builder.put(ReportTraceAttributes.METRIC_REQUEST_ID, request.requestId)
        }
        if (request.hasMetric()) {
          if (request.metric.containingReport.isNotEmpty()) {
            builder.put(ReportTraceAttributes.REPORT_NAME, request.metric.containingReport)
          }
          if (request.metric.basicReport.isNotEmpty()) {
            builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, request.metric.basicReport)
          }
        }
      }
      .build()
  }

  /**
   * Returns the resource name of the effective [ModelLine], or empty string if there is none.
   *
   * @param requestModelLine resource name of the [ModelLine] from a request, which may be empty
   * @param fieldPath field path of [requestModelLine] relative to the request
   * @param measurementConsumer resource name of the [MeasurementConsumer]
   * @throws InvalidFieldValueException if [requestModelLine] is specified and invalid
   */
  private fun getEffectiveModelLine(
    requestModelLine: String,
    fieldPath: String,
    measurementConsumer: String,
  ): String {
    val key: ModelLineKey? =
      if (requestModelLine.isEmpty()) {
        val effectiveModelLine =
          measurementConsumerModelLines[measurementConsumer] ?: defaultVidModelLine.ifEmpty { null }
        if (effectiveModelLine == null) {
          null
        } else {
          checkNotNull(ModelLineKey.fromName(effectiveModelLine)) {
            "Invalid ModelLine $effectiveModelLine for $measurementConsumer in config"
          }
        }
      } else {
        ModelLineKey.fromName(requestModelLine) ?: throw InvalidFieldValueException(fieldPath)
      }

    return key?.toName() ?: ""
  }

  /** Builds an [InternalCreateMetricRequest]. */
  private fun buildInternalCreateMetricRequest(
    cmmsMeasurementConsumerId: String,
    request: CreateMetricRequest,
    internalReportingSet: InternalReportingSet,
    internalPrimitiveReportingSetMap: Map<String, InternalReportingSet>,
  ): InternalCreateMetricRequest {
    grpcRequire(request.metricId.matches(RESOURCE_ID_REGEX)) { "Metric ID is invalid." }
    grpcRequire(request.metric.reportingSet.isNotEmpty()) {
      "Reporting set in metric is not specified."
    }
    grpcRequire(request.metric.hasTimeInterval()) { "Time interval in metric is not specified." }
    grpcRequire(
      request.metric.timeInterval.startTime.seconds > 0 ||
        request.metric.timeInterval.startTime.nanos > 0
    ) {
      "TimeInterval startTime is unspecified."
    }
    grpcRequire(
      request.metric.timeInterval.endTime.seconds > 0 ||
        request.metric.timeInterval.endTime.nanos > 0
    ) {
      "TimeInterval endTime is unspecified."
    }
    grpcRequire(
      request.metric.timeInterval.endTime.seconds > request.metric.timeInterval.startTime.seconds ||
        request.metric.timeInterval.endTime.nanos > request.metric.timeInterval.startTime.nanos
    ) {
      "TimeInterval endTime is not later than startTime."
    }
    grpcRequire(request.metric.hasMetricSpec()) { "Metric spec in metric is not specified." }
    if (request.metric.hasReportInterval()) {
      val reportInterval = request.metric.reportInterval
      grpcRequire(
        reportInterval.hasStartTime() &&
          reportInterval.hasEndTime() &&
          Timestamps.isValid(reportInterval.startTime) &&
          Timestamps.isValid(reportInterval.endTime) &&
          Timestamps.compare(reportInterval.startTime, reportInterval.endTime) < 0
      ) {
        "Report interval in metric is invalid."
      }
      grpcRequire(
        Timestamps.compare(request.metric.timeInterval.startTime, reportInterval.startTime) >= 0 &&
          Timestamps.compare(request.metric.timeInterval.endTime, reportInterval.endTime) <= 0
      ) {
        "Metric time interval must be within the Report interval."
      }
    }

    // Utilizes the property of the set expression compilation result -- If the set expression
    // contains only union operators, the compilation result has to be a single component.
    if (
      request.metric.metricSpec.hasReachAndFrequency() &&
        internalReportingSet.weightedSubsetUnionsList.size != 1
    ) {
      failGrpc(Status.INVALID_ARGUMENT) {
        "Reach-and-frequency metrics can only be computed on union-only set expressions."
      }
    }

    return internalCreateMetricRequest {
      requestId = request.requestId
      externalMetricId = request.metricId
      metric = internalMetric {
        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
        externalReportingSetId = internalReportingSet.externalReportingSetId
        timeInterval = request.metric.timeInterval
        cmmsModelLine = request.metric.modelLine
        metricSpec =
          try {
            request.metric.metricSpec.withDefaults(metricSpecConfig, secureRandom).toInternal()
          } catch (e: MetricSpecDefaultsException) {
            failGrpc(Status.INVALID_ARGUMENT, e) {
              listOfNotNull("Invalid metric spec.", e.message, e.cause?.message)
                .joinToString(separator = "\n")
            }
          } catch (e: Exception) {
            failGrpc(Status.INTERNAL, e) { "Failed to read the metric spec." }
          }
        weightedMeasurements +=
          buildInitialInternalMeasurements(
            cmmsMeasurementConsumerId,
            request.metric,
            internalReportingSet,
            internalPrimitiveReportingSetMap,
          )
        details =
          InternalMetricKt.details {
            containingReport = request.metric.containingReport
            basicReport = request.metric.basicReport
            if (request.metric.hasReportInterval()) {
              reportInterval = request.metric.reportInterval
            }
            filters += request.metric.filtersList
          }
      }
    }
  }

  /** Build a map of external ReportingSetId to Primitive [InternalReportingSet]. */
  private suspend fun buildInternalPrimitiveReportingSetMap(
    measurementConsumerId: String,
    internalReportingSetsList: Collection<InternalReportingSet>,
  ): Map<String, InternalReportingSet> {
    // Gets all external IDs of primitive reporting sets from the metric list.
    val externalPrimitiveReportingSetIds: Flow<String> = flow {
      buildSet {
        for (internalReportingSet in internalReportingSetsList) {
          for (weightedSubsetUnion in internalReportingSet.weightedSubsetUnionsList) {
            for (primitiveReportingSetBasis in weightedSubsetUnion.primitiveReportingSetBasesList) {
              // Checks if the set already contains the ID
              if (!contains(primitiveReportingSetBasis.externalReportingSetId)) {
                // If the set doesn't contain the ID, emit it and add it to the set so it won't
                // get emitted again.
                emit(primitiveReportingSetBasis.externalReportingSetId)
                add(primitiveReportingSetBasis.externalReportingSetId)
              }
            }
          }
        }
      }
    }

    val callBatchGetInternalReportingSetsRpc:
      suspend (List<String>) -> BatchGetReportingSetsResponse =
      { items ->
        batchGetInternalReportingSets(measurementConsumerId, items)
      }

    return buildMap {
      // externalPrimitiveReportingSetIds is deduplicated above and bounded by distinct primitive
      // (single-DataProvider) ReportingSet count, not Metric count, so this is small regardless
      // of report size for the same reason as the BATCH_GET_REPORTING_SETS_LIMIT call above.
      submitBatchRequests(
          externalPrimitiveReportingSetIds,
          BATCH_GET_REPORTING_SETS_LIMIT,
          callBatchGetInternalReportingSetsRpc,
          concurrency = 3,
        ) { response: BatchGetReportingSetsResponse ->
          response.reportingSetsList
        }
        .collect { reportingSets: List<InternalReportingSet> ->
          for (reportingSet in reportingSets) {
            computeIfAbsent(reportingSet.externalReportingSetId) { reportingSet }
          }
        }
    }
  }

  /** Builds [InternalMeasurement]s for a [Metric] over an [InternalReportingSet]. */
  private fun buildInitialInternalMeasurements(
    cmmsMeasurementConsumerId: String,
    metric: Metric,
    internalReportingSet: InternalReportingSet,
    internalPrimitiveReportingSetMap: Map<String, InternalReportingSet>,
  ): List<WeightedMeasurement> {
    return internalReportingSet.weightedSubsetUnionsList.map { weightedSubsetUnion ->
      weightedMeasurement {
        weight = weightedSubsetUnion.weight
        binaryRepresentation = weightedSubsetUnion.binaryRepresentation
        measurement = internalMeasurement {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          timeInterval = metric.timeInterval
          val dataProviderSet = mutableSetOf<String>()
          this.primitiveReportingSetBases +=
            weightedSubsetUnion.primitiveReportingSetBasesList.map { primitiveReportingSetBasis ->
              internalPrimitiveReportingSetMap
                .getValue(primitiveReportingSetBasis.externalReportingSetId)
                .primitive
                .eventGroupKeysList
                .forEach { dataProviderSet.add(it.cmmsDataProviderId) }
              primitiveReportingSetBasis.copy { filters += metric.filtersList }
            }
          details = InternalMeasurementKt.details { dataProviderCount = dataProviderSet.size }
        }
      }
    }
  }

  /** Batch get [InternalReportingSet]s based on external IDs. */
  private suspend fun batchGetInternalReportingSets(
    cmmsMeasurementConsumerId: String,
    externalReportingSetIds: List<String>,
  ): BatchGetReportingSetsResponse {
    return try {
      internalReportingSetsStub.batchGetReportingSets(
        batchGetReportingSetsRequest {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          this.externalReportingSetIds += externalReportingSetIds
        }
      )
    } catch (e: StatusException) {
      throw Exception("Unable to retrieve ReportingSets using the provided names.", e)
    }
  }

  private data class MetricSyncScope(
    val basicReport: String,
    val report: String,
    val state: Metric.State,
  )

  private fun Metric.State.toSyncOutcome(): String =
    when (this) {
      Metric.State.SUCCEEDED -> "succeeded"
      Metric.State.FAILED,
      Metric.State.INVALID -> "failed"
      Metric.State.RUNNING -> "in_progress"
      Metric.State.STATE_UNSPECIFIED,
      Metric.State.UNRECOGNIZED -> "unknown"
    }

  /** Converts [InternalMetric]s to public [Metric]s after syncing [Measurement]s. */
  private suspend fun syncAndConvertInternalMetricsToPublicMetrics(
    metricsByState: Map<InternalMetric.State, List<InternalMetric>>,
    measurementConsumerCreds: MeasurementConsumerCredentials,
  ): List<Metric> {
    val internalMetrics = metricsByState.values.flatten()
    val traceAttributes =
      Attributes.builder()
        .put(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_result_sync")
        .also { builder ->
          internalMetrics
            .map { it.details.basicReport }
            .filter(String::isNotBlank)
            .distinct()
            .singleOrNull()
            ?.let { builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, it) }
          internalMetrics
            .map { it.details.containingReport }
            .filter(String::isNotBlank)
            .distinct()
            .singleOrNull()
            ?.let { builder.put(ReportTraceAttributes.REPORT_NAME, it) }
          internalMetrics.singleOrNull()?.let {
            builder.put(
              ReportTraceAttributes.METRIC_NAME,
              MetricKey(it.cmmsMeasurementConsumerId, it.externalMetricId).toName(),
            )
          }
        }
        .build()

    return try {
      ReportTracing.traceSuspending(
        spanName = "reporting.metrics.sync_results",
        attributes = traceAttributes,
      ) {
        Span.current().setAttribute(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_result_sync")
        for (internalMetric in internalMetrics) {
          Span.current()
            .addEvent(
              "reporting.metric.observed",
              Attributes.builder()
                .put(
                  ReportTraceAttributes.METRIC_NAME,
                  MetricKey(
                      internalMetric.cmmsMeasurementConsumerId,
                      internalMetric.externalMetricId,
                    )
                    .toName(),
                )
                .put(ReportTraceAttributes.METRIC_STATE, internalMetric.state.name)
                .build(),
            )
        }

        // The only Measurements that could need syncing are associated with RUNNING Metrics.
        val runningInternalMetrics: List<InternalMetric> =
          metricsByState.getOrDefault(InternalMetric.State.RUNNING, emptyList())

        val toBeSyncedInternalMeasurements: List<InternalMeasurement> =
          runningInternalMetrics.flatMap { internalMetric ->
            val internalMeasurements: List<InternalMeasurement> =
              internalMetric.weightedMeasurementsList.map { it.measurement }
            if (internalMetric.expectedState == InternalMetric.State.RUNNING) {
              internalMeasurements.filter { it.state == InternalMeasurement.State.PENDING }
            } else {
              // Work around an issue where the Metric's current state may not match its expected
              // state by re-syncing all Measurements. See
              // world-federation-of-advertisers/cross-media-measurement#4296.
              internalMeasurements
            }
          }

        val anyMeasurementUpdated: Boolean =
          measurementSupplier.syncInternalMeasurements(
            toBeSyncedInternalMeasurements,
            measurementConsumerCreds,
          )

        val publicMetrics = buildList {
          for (state in metricsByState.keys) {
            when (state) {
              InternalMetric.State.SUCCEEDED,
              InternalMetric.State.FAILED,
              InternalMetric.State.INVALID ->
                addAll(metricsByState.getValue(state).map { it.toMetric(variances) })
              InternalMetric.State.RUNNING -> {
                if (anyMeasurementUpdated) {
                  val updatedInternalMetrics =
                    try {
                      batchGetInternalMetrics(
                        measurementConsumerCreds.resourceKey.measurementConsumerId,
                        metricsByState.getValue(InternalMetric.State.RUNNING).map {
                          it.externalMetricId
                        },
                      )
                    } catch (e: StatusException) {
                      throw Status.INTERNAL.withDescription("Unable to get internal Metrics")
                        .withCause(e)
                        .asRuntimeException()
                    }
                  addAll(updatedInternalMetrics.map { it.toMetric(variances) })
                } else {
                  addAll(metricsByState.getValue(state).map { it.toMetric(variances) })
                }
              }
              InternalMetric.State.STATE_UNSPECIFIED -> {
                // Metrics created before state was tracked in the database will have the state be
                // unspecified. This calculates the correct state for those metrics.
                addAll(
                  metricsByState.getValue(state).map { internalMetric ->
                    internalMetric
                      .copy { this.state = internalMetric.expectedState }
                      .toMetric(variances)
                  }
                )
              }
              InternalMetric.State.UNRECOGNIZED -> error("Invalid Metric State")
            }
          }
        }
        for (metric in publicMetrics) {
          val outcome = metric.state.toSyncOutcome()
          ReportTracing.traceSuspending(
            spanName = "reporting.metric.result_synchronized",
            attributes =
              Attributes.builder()
                .put(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_result_sync")
                .put(ReportTraceAttributes.METRIC_NAME, metric.name)
                .put(ReportTraceAttributes.METRIC_STATE, metric.state.name)
                .put(ReportTraceAttributes.OUTCOME, outcome)
                .also { builder ->
                  if (metric.basicReport.isNotBlank()) {
                    builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, metric.basicReport)
                  }
                  if (metric.containingReport.isNotBlank()) {
                    builder.put(ReportTraceAttributes.REPORT_NAME, metric.containingReport)
                  }
                }
                .build(),
          ) {}
          if (logger.isLoggable(Level.FINE)) {
            ReportTraceLogging.log(
              logger,
              Level.FINE,
              null,
              "reporting.metric.result_synchronized",
              ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "metric_result_sync",
              ReportTraceAttributes.BASIC_REPORT_NAME_STRING to metric.basicReport,
              ReportTraceAttributes.REPORT_NAME_STRING to metric.containingReport,
              ReportTraceAttributes.METRIC_NAME_STRING to metric.name,
              ReportTraceAttributes.METRIC_STATE_STRING to metric.state.name,
              ReportTraceAttributes.OUTCOME_STRING to outcome,
            )
          }
        }
        if (logger.isLoggable(Level.INFO)) {
          val metricsByScope =
            publicMetrics.groupBy { MetricSyncScope(it.basicReport, it.containingReport, it.state) }
          for ((scope, metrics) in metricsByScope) {
            // Retain exact identities for log-only traces while bounding each summary's size.
            for (batch in metrics.chunked(METRIC_SYNC_LOG_BATCH_SIZE)) {
              ReportTraceLogging.log(
                logger,
                "reporting.metrics.results_synchronized",
                ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "metric_result_sync",
                ReportTraceAttributes.BASIC_REPORT_NAME_STRING to scope.basicReport,
                ReportTraceAttributes.REPORT_NAME_STRING to scope.report,
                ReportTraceAttributes.METRIC_STATE_STRING to scope.state.name,
                ReportTraceAttributes.METRIC_COUNT_STRING to batch.size.toString(),
                ReportTraceAttributes.OUTCOME_STRING to scope.state.toSyncOutcome(),
                *batch.map { ReportTraceAttributes.METRIC_NAME_STRING to it.name }.toTypedArray(),
              )
            }
          }
        }
        Span.current()
          .setAttribute(
            ReportTraceAttributes.OUTCOME,
            when {
              publicMetrics.any {
                it.state == Metric.State.FAILED || it.state == Metric.State.INVALID
              } -> "failed"
              publicMetrics.all { it.state == Metric.State.SUCCEEDED } -> "succeeded"
              else -> "in_progress"
            },
          )
        publicMetrics
      }
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      val measurementSyncException = e as? MeasurementSyncException
      val error = measurementSyncException?.cause ?: e
      val affectedMeasurementIds: Set<String> =
        measurementSyncException
          ?.measurementNames
          .orEmpty()
          .mapNotNull { MeasurementKey.fromName(it)?.measurementId }
          .toSet()
      val affectedInternalMetrics: List<InternalMetric> =
        if (affectedMeasurementIds.isEmpty()) {
          internalMetrics
        } else {
          internalMetrics.filter { internalMetric ->
            internalMetric.weightedMeasurementsList.any {
              it.measurement.cmmsMeasurementId in affectedMeasurementIds
            }
          }
        }
      for (internalMetric in affectedInternalMetrics) {
        ReportTracing.recordFailure(
          spanName = "reporting.metric.result_sync_failed",
          attributes =
            Attributes.builder()
              .put(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_result_sync")
              .put(
                ReportTraceAttributes.METRIC_NAME,
                MetricKey(internalMetric.cmmsMeasurementConsumerId, internalMetric.externalMetricId)
                  .toName(),
              )
              .also { builder ->
                if (internalMetric.details.basicReport.isNotEmpty()) {
                  builder.put(
                    ReportTraceAttributes.BASIC_REPORT_NAME,
                    internalMetric.details.basicReport,
                  )
                }
                if (internalMetric.details.containingReport.isNotEmpty()) {
                  builder.put(
                    ReportTraceAttributes.REPORT_NAME,
                    internalMetric.details.containingReport,
                  )
                }
              }
              .build(),
          error = error,
        )
        ReportTraceLogging.log(
          logger,
          "reporting.metric.result_sync_failed",
          ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "metric_result_sync",
          ReportTraceAttributes.BASIC_REPORT_NAME_STRING to internalMetric.details.basicReport,
          ReportTraceAttributes.REPORT_NAME_STRING to internalMetric.details.containingReport,
          ReportTraceAttributes.METRIC_NAME_STRING to
            MetricKey(internalMetric.cmmsMeasurementConsumerId, internalMetric.externalMetricId)
              .toName(),
          ReportTraceAttributes.OUTCOME_STRING to "failed",
          ReportTraceAttributes.ERROR_TYPE_STRING to ReportTraceAttributes.errorType(error),
          ReportTraceAttributes.ERROR_CODE_STRING to ReportTraceAttributes.errorCode(error),
        )
      }
      if (affectedInternalMetrics.isEmpty()) {
        ReportTracing.recordFailure(
          spanName = "reporting.metric.result_sync_failed",
          attributes =
            Attributes.builder()
              .put(ReportTraceAttributes.LIFECYCLE_STAGE, "metric_result_sync")
              .also { builder ->
                internalMetrics
                  .map { it.details.basicReport }
                  .filter(String::isNotBlank)
                  .distinct()
                  .singleOrNull()
                  ?.let { builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, it) }
                internalMetrics
                  .map { it.details.containingReport }
                  .filter(String::isNotBlank)
                  .distinct()
                  .singleOrNull()
                  ?.let { builder.put(ReportTraceAttributes.REPORT_NAME, it) }
              }
              .build(),
          error = error,
        )
        ReportTraceLogging.log(
          logger,
          "reporting.metric.result_sync_failed",
          ReportTraceAttributes.LIFECYCLE_STAGE_STRING to "metric_result_sync",
          ReportTraceAttributes.BASIC_REPORT_NAME_STRING to
            internalMetrics
              .map { it.details.basicReport }
              .filter(String::isNotBlank)
              .distinct()
              .singleOrNull(),
          ReportTraceAttributes.REPORT_NAME_STRING to
            internalMetrics
              .map { it.details.containingReport }
              .filter(String::isNotBlank)
              .distinct()
              .singleOrNull(),
          ReportTraceAttributes.OUTCOME_STRING to "failed",
          ReportTraceAttributes.ERROR_TYPE_STRING to ReportTraceAttributes.errorType(error),
          ReportTraceAttributes.ERROR_CODE_STRING to ReportTraceAttributes.errorCode(error),
        )
      }
      throw error
    }
  }

  /** Converts an [InternalMetric] to a public [Metric]. */
  private fun InternalMetric.toMetric(variances: Variances): Metric {
    val source = this
    return metric {
      name =
        MetricKey(
            cmmsMeasurementConsumerId = source.cmmsMeasurementConsumerId,
            metricId = source.externalMetricId,
          )
          .toName()
      reportingSet =
        ReportingSetKey(source.cmmsMeasurementConsumerId, source.externalReportingSetId).toName()
      timeInterval = source.timeInterval
      metricSpec = source.metricSpec.toMetricSpec()
      modelLine = source.cmmsModelLine
      filters += source.details.filtersList
      state = source.state.toPublic()
      createTime = source.createTime
      containingReport = source.details.containingReport
      basicReport = source.details.basicReport
      if (source.details.hasReportInterval()) {
        reportInterval = source.details.reportInterval
      }
      // The calculations can throw an error, but we still want to return the metric.
      when (state) {
        Metric.State.SUCCEEDED -> {
          try {
            result = buildMetricResult(source, variances)
          } catch (e: Exception) {
            if (logMeasurementValues) {
              logger.log(Level.SEVERE, "buildMetricResult exception:", e)
            } else {
              logger.log(
                Level.SEVERE,
                "buildMetricResult failed for $name: ${e.javaClass.simpleName}",
              )
            }
            state = Metric.State.FAILED
            when (e) {
              is MeasurementVarianceNotComputableException -> {
                result = buildMetricResult(source)
                failure = failure {
                  reason = Metric.Failure.Reason.MEASUREMENT_RESULT_INVALID
                  message = "Problem with variance calculation"
                }
              }
              is NoiseMechanismUnrecognizedException -> {
                result = buildMetricResult(source)
                failure = failure {
                  reason = Metric.Failure.Reason.MEASUREMENT_RESULT_INVALID
                  message = "Problem with noise mechanism"
                }
              }

              is MetricResultNotComputableException -> {
                state = Metric.State.FAILED
                result = metricResult {
                  cmmsMeasurements +=
                    source.weightedMeasurementsList.map {
                      MeasurementKey(
                          source.cmmsMeasurementConsumerId,
                          it.measurement.cmmsMeasurementId,
                        )
                        .toName()
                    }
                }
                failure = failure {
                  reason = Metric.Failure.Reason.MEASUREMENT_RESULT_INVALID
                  message = "Problem with result"
                }
              }

              else -> {
                failure = failure { reason = Metric.Failure.Reason.MEASUREMENT_RESULT_INVALID }
              }
            }
          }
        }
        Metric.State.FAILED -> {
          result = metricResult {
            cmmsMeasurements +=
              source.weightedMeasurementsList.map {
                MeasurementKey(source.cmmsMeasurementConsumerId, it.measurement.cmmsMeasurementId)
                  .toName()
              }
          }
          failure = failure { reason = Metric.Failure.Reason.MEASUREMENT_STATE_INVALID }
        }
        Metric.State.INVALID -> {
          result = metricResult {
            cmmsMeasurements +=
              source.weightedMeasurementsList.map {
                MeasurementKey(source.cmmsMeasurementConsumerId, it.measurement.cmmsMeasurementId)
                  .toName()
              }
          }
        }
        Metric.State.STATE_UNSPECIFIED,
        Metric.State.RUNNING,
        Metric.State.UNRECOGNIZED -> {}
      }
    }
  }

  private fun validateBasicReport(
    basicReportName: String,
    parentKey: MeasurementConsumerKey,
    fieldName: String,
  ) {
    if (basicReportName.isBlank()) return
    val basicReportKey =
      grpcRequireNotNull(BasicReportKey.fromName(basicReportName)) { "$fieldName is invalid" }
    grpcRequire(basicReportKey.parentKey == parentKey) { "$fieldName has incorrect parent" }
  }

  object Permission {
    const val GET = "reporting.metrics.get"
    const val LIST = "reporting.metrics.list"
    const val CREATE = "reporting.metrics.create"
    const val CREATE_WITH_DEV_MODEL_LINE = "reporting.metrics.createWithDevModelLine"
    const val INVALIDATE = "reporting.metrics.invalidate"
  }

  companion object {
    private val RESOURCE_ID_REGEX = ResourceIds.AIP_122_REGEX
    private val logger: Logger = Logger.getLogger(MetricsService::class.java.name)
  }
}

/** Converts a public [ListMetricsRequest] to a [ListMetricsPageToken]. */
fun ListMetricsRequest.toListMetricsPageToken(): ListMetricsPageToken {
  val source = this

  grpcRequire(source.pageSize >= 0) { "Page size cannot be less than 0." }

  val parentKey: MeasurementConsumerKey =
    grpcRequireNotNull(MeasurementConsumerKey.fromName(source.parent)) {
      "Parent is either unspecified or invalid."
    }
  val cmmsMeasurementConsumerId = parentKey.measurementConsumerId

  return if (pageToken.isNotBlank()) {
    ListMetricsPageToken.parseFrom(source.pageToken.base64UrlDecode()).copy {
      grpcRequire(this.cmmsMeasurementConsumerId == cmmsMeasurementConsumerId) {
        "Arguments must be kept the same when using a page token."
      }

      if (source.pageSize in MIN_PAGE_SIZE..MAX_PAGE_SIZE) {
        pageSize = source.pageSize
      }
    }
  } else {
    listMetricsPageToken {
      pageSize =
        when {
          source.pageSize < MIN_PAGE_SIZE -> DEFAULT_PAGE_SIZE
          source.pageSize > MAX_PAGE_SIZE -> MAX_PAGE_SIZE
          else -> source.pageSize
        }
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
    }
  }
}

/** Builds a [MetricResult] from the given [InternalMetric]. */
private fun buildMetricResult(metric: InternalMetric): MetricResult {
  return metricResult {
    cmmsMeasurements +=
      metric.weightedMeasurementsList.map {
        MeasurementKey(metric.cmmsMeasurementConsumerId, it.measurement.cmmsMeasurementId).toName()
      }

    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
    when (metric.metricSpec.typeCase) {
      InternalMetricSpec.TypeCase.REACH -> {
        reach = calculateReachResult(metric.weightedMeasurementsList, metric.metricSpec.reach)
      }
      InternalMetricSpec.TypeCase.REACH_AND_FREQUENCY -> {
        reachAndFrequency = reachAndFrequencyResult {
          reach =
            calculateReachResult(
              metric.weightedMeasurementsList,
              metric.metricSpec.reachAndFrequency,
            )
          frequencyHistogram =
            calculateFrequencyHistogramResults(
              metric.weightedMeasurementsList,
              metric.metricSpec.reachAndFrequency,
            )
        }
      }
      InternalMetricSpec.TypeCase.IMPRESSION_COUNT -> {
        impressionCount =
          calculateImpressionResult(
            metric.weightedMeasurementsList,
            metric.metricSpec.impressionCount,
          )
      }
      InternalMetricSpec.TypeCase.WATCH_DURATION -> {
        watchDuration =
          calculateWatchDurationResult(
            metric.weightedMeasurementsList,
            metric.metricSpec.watchDuration,
          )
      }
      InternalMetricSpec.TypeCase.POPULATION_COUNT -> {
        populationCount = calculatePopulationResult(metric.weightedMeasurementsList)
      }
      InternalMetricSpec.TypeCase.TYPE_NOT_SET -> {
        failGrpc(status = Status.FAILED_PRECONDITION, cause = IllegalStateException()) {
          "Metric Type should've been set."
        }
      }
    }
  }
}

/** Builds a [MetricResult] from the given [InternalMetric]. */
private fun buildMetricResult(metric: InternalMetric, variances: Variances): MetricResult {
  return metricResult {
    cmmsMeasurements +=
      metric.weightedMeasurementsList.map {
        MeasurementKey(metric.cmmsMeasurementConsumerId, it.measurement.cmmsMeasurementId).toName()
      }

    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
    when (metric.metricSpec.typeCase) {
      InternalMetricSpec.TypeCase.REACH -> {
        reach =
          calculateReachResult(metric.weightedMeasurementsList, metric.metricSpec.reach, variances)
      }
      InternalMetricSpec.TypeCase.REACH_AND_FREQUENCY -> {
        reachAndFrequency = reachAndFrequencyResult {
          reach =
            calculateReachResult(
              metric.weightedMeasurementsList,
              metric.metricSpec.reachAndFrequency,
              variances,
            )
          frequencyHistogram =
            calculateFrequencyHistogramResults(
              metric.weightedMeasurementsList,
              metric.metricSpec.reachAndFrequency,
              variances,
            )
        }
      }
      InternalMetricSpec.TypeCase.IMPRESSION_COUNT -> {
        impressionCount =
          calculateImpressionResult(
            metric.weightedMeasurementsList,
            metric.metricSpec.impressionCount,
            variances,
          )
      }
      InternalMetricSpec.TypeCase.WATCH_DURATION -> {
        watchDuration =
          calculateWatchDurationResult(
            metric.weightedMeasurementsList,
            metric.metricSpec.watchDuration,
            variances,
          )
      }
      InternalMetricSpec.TypeCase.POPULATION_COUNT -> {
        populationCount = calculatePopulationResult(metric.weightedMeasurementsList)
      }
      InternalMetricSpec.TypeCase.TYPE_NOT_SET -> {
        failGrpc(status = Status.FAILED_PRECONDITION, cause = IllegalStateException()) {
          "Metric Type should've been set."
        }
      }
    }
  }
}

/**
 * Aggregates a list of [InternalMeasurement.Result]s to a [InternalMeasurement.Result]
 *
 * @throws MetricResultNotComputableException when no measurement result or reach-frequency
 *   measurement missing reach measurement result.
 */
private fun aggregateResults(
  internalMeasurementResults: List<InternalMeasurement.Result>
): InternalMeasurement.Result {
  if (internalMeasurementResults.isEmpty()) {
    throw MetricResultNotComputableException("No measurement result.")
  }
  var reachValue = 0L
  var impressionValue = 0L
  val frequencyDistribution = mutableMapOf<Long, Double>()
  var watchDurationValue = duration {
    seconds = 0
    nanos = 0
  }
  var populationValue = 0L

  // Aggregation
  for (result in internalMeasurementResults) {
    if (result.hasReach()) {
      reachValue += result.reach.value
    }
    if (result.hasFrequency()) {
      if (!result.hasReach()) {
        throw MetricResultNotComputableException(
          "Missing reach measurement in the Reach-Frequency measurement."
        )
      }
      for ((frequency, percentage) in result.frequency.relativeFrequencyDistributionMap) {
        val previousTotalReachCount =
          frequencyDistribution.getOrDefault(frequency, 0.0) * reachValue
        val currentReachCount = percentage * result.reach.value

        if (reachValue == 0L) {
          frequencyDistribution[frequency] = 0.0
        } else {
          frequencyDistribution[frequency] =
            (previousTotalReachCount + currentReachCount) / reachValue
        }
      }
    }
    if (result.hasImpression()) {
      impressionValue += result.impression.value
    }
    if (result.hasWatchDuration()) {
      watchDurationValue += result.watchDuration.value
    }
    if (result.hasPopulation()) {
      populationValue += result.population.value
    }
  }

  return InternalMeasurementKt.result {
    if (internalMeasurementResults.first().hasReach()) {
      this.reach = InternalMeasurementKt.ResultKt.reach { value = reachValue }
    }
    if (internalMeasurementResults.first().hasFrequency()) {
      this.frequency =
        InternalMeasurementKt.ResultKt.frequency {
          relativeFrequencyDistribution.putAll(frequencyDistribution)
        }
    }
    if (internalMeasurementResults.first().hasImpression()) {
      this.impression = InternalMeasurementKt.ResultKt.impression { value = impressionValue }
    }
    if (internalMeasurementResults.first().hasWatchDuration()) {
      this.watchDuration =
        InternalMeasurementKt.ResultKt.watchDuration { value = watchDurationValue }
    }
    if (internalMeasurementResults.first().hasPopulation()) {
      this.population = InternalMeasurementKt.ResultKt.population { value = populationValue }
    }
  }
}

/**
 * Calculates the watch duration result from [WeightedMeasurement]s.
 *
 * @throws MeasurementVarianceNotComputableException when metric variance computation fails.
 * @throws MetricResultNotComputableException when watch duration measurement result is missing.
 */
private fun calculateWatchDurationResult(
  weightedMeasurements: List<WeightedMeasurement>,
  watchDurationParams: InternalMetricSpec.WatchDurationParams,
  variances: Variances? = null,
): MetricResult.WatchDurationResult {
  for (weightedMeasurement in weightedMeasurements) {
    if (weightedMeasurement.measurement.details.resultsList.any { !it.hasWatchDuration() }) {
      throw MetricResultNotComputableException("Watch duration measurement result is missing.")
    }
  }
  return watchDurationResult {
    val watchDuration: ProtoDuration =
      weightedMeasurements
        .map { weightedMeasurement ->
          aggregateResults(weightedMeasurement.measurement.details.resultsList)
            .watchDuration
            .value * weightedMeasurement.weight
        }
        .reduce { sum, element -> sum + element }
    value = watchDuration.toDoubleSecond()

    // Only compute univariate statistics for union-only operations, i.e. single source measurement.
    if (weightedMeasurements.size == 1 && variances != null) {
      val weightedMeasurement = weightedMeasurements.single()
      val weightedMeasurementVarianceParamsList:
        List<WeightedWatchDurationMeasurementVarianceParams?> =
        buildWeightedWatchDurationMeasurementVarianceParamsPerResult(
          weightedMeasurement,
          watchDurationParams,
        )

      // If any measurement result contains insufficient data for variance calculation, univariate
      // statistics won't be computed.
      if (
        weightedMeasurementVarianceParamsList.all { it != null } &&
          weightedMeasurementVarianceParamsList.first()!!.measurementVarianceParams.duration >= 0.0
      ) {
        univariateStatistics = univariateStatistics {
          // Watch duration results in a measurement are independent to each other. The variance is
          // the sum of the variances of each result.
          standardDeviation =
            sqrt(
              weightedMeasurementVarianceParamsList.sumOf { weightedMeasurementVarianceParams ->
                try {
                  variances.computeMetricVariance(
                    WatchDurationMetricVarianceParams(
                      listOf(requireNotNull(weightedMeasurementVarianceParams))
                    )
                  )
                } catch (e: Exception) {
                  throw MeasurementVarianceNotComputableException(cause = e)
                }
              }
            )
        }
      }
    }
  }
}

/** Calculates the population result from [WeightedMeasurement]s. */
private fun calculatePopulationResult(
  weightedMeasurements: List<WeightedMeasurement>
): MetricResult.PopulationCountResult {
  val populationResult =
    weightedMeasurements.sumOf { weightedMeasurement ->
      aggregateResults(weightedMeasurement.measurement.details.resultsList).population.value *
        weightedMeasurement.weight
    }
  return populationCountResult { value = populationResult }
}

/** Converts [ProtoDuration] format to [Double] second. */
private fun ProtoDuration.toDoubleSecond(): Double {
  val source = this
  return source.seconds + (source.nanos.toDouble() / NANOS_PER_SECOND)
}

/**
 * Builds a list of nullable [WeightedWatchDurationMeasurementVarianceParams].
 *
 * @throws MetricResultNotComputableException when watch duration measurement has no results.
 * @throws MeasurementVarianceNotComputableException when methodology is incorrectly set.
 */
fun buildWeightedWatchDurationMeasurementVarianceParamsPerResult(
  weightedMeasurement: WeightedMeasurement,
  watchDurationParams: InternalMetricSpec.WatchDurationParams,
): List<WeightedWatchDurationMeasurementVarianceParams?> {
  val watchDurationResults: List<InternalMeasurement.Result.WatchDuration> =
    weightedMeasurement.measurement.details.resultsList.map { it.watchDuration }

  if (watchDurationResults.isEmpty()) {
    throw MetricResultNotComputableException("WatchDuration measurement should've had results.")
  }

  return watchDurationResults.map { watchDurationResult ->
    val statsNoiseMechanism: StatsNoiseMechanism =
      try {
        watchDurationResult.noiseMechanism.toStatsNoiseMechanism()
      } catch (_: NoiseMechanismUnspecifiedException) {
        return@map null
      }

    val methodology: WatchDurationMethodology =
      buildStatsMethodology(watchDurationResult) ?: return@map null

    WeightedWatchDurationMeasurementVarianceParams(
      binaryRepresentation = weightedMeasurement.binaryRepresentation,
      weight = weightedMeasurement.weight,
      measurementVarianceParams =
        WatchDurationMeasurementVarianceParams(
          duration = max(0.0, watchDurationResult.value.toDoubleSecond()),
          measurementParams =
            WatchDurationMeasurementParams(
              vidSamplingInterval =
                watchDurationParams.params.vidSamplingInterval.toStatsVidSamplingInterval(),
              dpParams = watchDurationParams.params.privacyParams.toNoiserDpParams(),
              maximumDurationPerUser =
                watchDurationParams.maximumWatchDurationPerUser.toDoubleSecond(),
              noiseMechanism = statsNoiseMechanism,
            ),
        ),
      methodology = methodology,
    )
  }
}

/**
 * Builds a [Methodology] from an [InternalMeasurement.Result.WatchDuration].
 *
 * @throws MeasurementVarianceNotComputableException when methodology is not supported for watch
 *   duration or methodology missing variance information.
 */
fun buildStatsMethodology(
  watchDurationResult: InternalMeasurement.Result.WatchDuration
): WatchDurationMethodology? {
  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
  return when (watchDurationResult.methodologyCase) {
    InternalMeasurement.Result.WatchDuration.MethodologyCase.CUSTOM_DIRECT_METHODOLOGY -> {
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
      when (watchDurationResult.customDirectMethodology.variance.typeCase) {
        CustomDirectMethodology.Variance.TypeCase.SCALAR -> {
          CustomDirectScalarMethodology(watchDurationResult.customDirectMethodology.variance.scalar)
        }
        CustomDirectMethodology.Variance.TypeCase.FREQUENCY -> {
          throw MeasurementVarianceNotComputableException(
            "Custom direct methodology for frequency is not supported for watch duration."
          )
        }
        // Custom methodology is allowed to explicitly state that the variance is unavailable.
        CustomDirectMethodology.Variance.TypeCase.UNAVAILABLE -> {
          return null
        }
        CustomDirectMethodology.Variance.TypeCase.TYPE_NOT_SET -> {
          throw MeasurementVarianceNotComputableException(
            "Variance in CustomDirectMethodology should've been set."
          )
        }
      }
    }
    InternalMeasurement.Result.WatchDuration.MethodologyCase.DETERMINISTIC_SUM -> {
      DeterministicMethodology
    }
    InternalMeasurement.Result.WatchDuration.MethodologyCase.METHODOLOGY_NOT_SET -> {
      throw MeasurementVarianceNotComputableException("Methodology not set.")
    }
  }
}

/**
 * Calculates the impression result from [WeightedMeasurement]s.
 *
 * @throws MeasurementVarianceNotComputableException when metric variance computation fails.
 * @throws MetricResultNotComputableException when impression measurement result is missing.
 */
private fun calculateImpressionResult(
  weightedMeasurements: List<WeightedMeasurement>,
  impressionParams: InternalMetricSpec.ImpressionCountParams,
  variances: Variances? = null,
): MetricResult.ImpressionCountResult {
  for (weightedMeasurement in weightedMeasurements) {
    if (weightedMeasurement.measurement.details.resultsList.any { !it.hasImpression() }) {
      throw MetricResultNotComputableException("Impression measurement result is missing.")
    }
  }

  return impressionCountResult {
    value =
      weightedMeasurements.sumOf { weightedMeasurement ->
        aggregateResults(weightedMeasurement.measurement.details.resultsList).impression.value *
          weightedMeasurement.weight
      }

    // Only compute univariate statistics for union-only operations, i.e. single source measurement.
    if (weightedMeasurements.size == 1 && variances != null) {
      val weightedMeasurement = weightedMeasurements.single()
      val weightedMeasurementVarianceParamsList:
        List<WeightedImpressionMeasurementVarianceParams?> =
        buildWeightedImpressionMeasurementVarianceParamsPerResult(
          weightedMeasurement,
          impressionParams,
        )

      // If any measurement result contains insufficient data for variance calculation, univariate
      // statistics won't be computed.
      if (
        weightedMeasurementVarianceParamsList.all { it != null } &&
          weightedMeasurementVarianceParamsList.first()!!.measurementVarianceParams.impression >=
            0.0
      ) {
        univariateStatistics = univariateStatistics {
          // Impression results in a measurement are independent to each other. The variance is the
          // sum of the variances of each result.
          standardDeviation =
            sqrt(
              weightedMeasurementVarianceParamsList.sumOf { weightedMeasurementVarianceParams ->
                try {
                  variances.computeMetricVariance(
                    ImpressionMetricVarianceParams(
                      listOf(requireNotNull(weightedMeasurementVarianceParams))
                    )
                  )
                } catch (e: Exception) {
                  throw MeasurementVarianceNotComputableException(cause = e)
                }
              }
            )
        }
      }
    }
  }
}

/**
 * Builds a list of nullable [WeightedImpressionMeasurementVarianceParams].
 *
 * @throws MetricResultNotComputableException when impression measurement has no results.
 * @throws MeasurementVarianceNotComputableException when methodology incorrectly set.
 */
fun buildWeightedImpressionMeasurementVarianceParamsPerResult(
  weightedMeasurement: WeightedMeasurement,
  impressionParams: InternalMetricSpec.ImpressionCountParams,
): List<WeightedImpressionMeasurementVarianceParams?> {
  val impressionResults: List<InternalMeasurement.Result.Impression> =
    weightedMeasurement.measurement.details.resultsList.map { it.impression }

  if (impressionResults.isEmpty()) {
    throw MetricResultNotComputableException("Impression measurement should've had results.")
  }

  return impressionResults.map { impressionResult ->
    val statsNoiseMechanism: StatsNoiseMechanism =
      try {
        impressionResult.noiseMechanism.toStatsNoiseMechanism()
      } catch (_: NoiseMechanismUnspecifiedException) {
        return@map null
      }

    val methodology: ImpressionMethodology =
      buildStatsMethodology(impressionResult) ?: return@map null

    val maxFrequencyPerUser =
      if (impressionResult.deterministicCount.customMaximumFrequencyPerUser != 0) {
        impressionResult.deterministicCount.customMaximumFrequencyPerUser
      } else {
        impressionParams.maximumFrequencyPerUser
      }

    WeightedImpressionMeasurementVarianceParams(
      binaryRepresentation = weightedMeasurement.binaryRepresentation,
      weight = weightedMeasurement.weight,
      measurementVarianceParams =
        ImpressionMeasurementVarianceParams(
          impression = max(0L, impressionResult.value),
          measurementParams =
            ImpressionMeasurementParams(
              vidSamplingInterval =
                impressionParams.params.vidSamplingInterval.toStatsVidSamplingInterval(),
              dpParams = impressionParams.params.privacyParams.toNoiserDpParams(),
              maximumFrequencyPerUser = maxFrequencyPerUser,
              noiseMechanism = statsNoiseMechanism,
            ),
        ),
      methodology = methodology,
    )
  }
}

/**
 * Builds a [Methodology] from an [InternalMeasurement.Result.Impression].
 *
 * @throws MeasurementVarianceNotComputableException when methodology is not supported for
 *   impression or methodology missing variance information.
 */
fun buildStatsMethodology(
  impressionResult: InternalMeasurement.Result.Impression
): ImpressionMethodology? {
  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
  return when (impressionResult.methodologyCase) {
    InternalMeasurement.Result.Impression.MethodologyCase.CUSTOM_DIRECT_METHODOLOGY -> {
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
      when (impressionResult.customDirectMethodology.variance.typeCase) {
        CustomDirectMethodology.Variance.TypeCase.SCALAR -> {
          CustomDirectScalarMethodology(impressionResult.customDirectMethodology.variance.scalar)
        }
        CustomDirectMethodology.Variance.TypeCase.FREQUENCY -> {
          throw MeasurementVarianceNotComputableException(
            "Custom direct methodology for frequency is not supported for impression."
          )
        }
        // Custom methodology is allowed to explicitly state that the variance is unavailable.
        CustomDirectMethodology.Variance.TypeCase.UNAVAILABLE -> {
          return null
        }
        CustomDirectMethodology.Variance.TypeCase.TYPE_NOT_SET -> {
          throw MeasurementVarianceNotComputableException(
            "Variance case in CustomDirectMethodology should've been set."
          )
        }
      }
    }
    InternalMeasurement.Result.Impression.MethodologyCase.DETERMINISTIC_COUNT -> {
      DeterministicMethodology
    }
    InternalMeasurement.Result.Impression.MethodologyCase.METHODOLOGY_NOT_SET -> {
      throw MeasurementVarianceNotComputableException("Methodology not set.")
    }
  }
}

/**
 * Calculates the frequency histogram result from [WeightedMeasurement]s.
 *
 * @throws MeasurementVarianceNotComputableException when metric variance computation fails.
 * @throws MetricResultNotComputableException when frequency measurement result is missing.
 */
private fun calculateFrequencyHistogramResults(
  weightedMeasurements: List<WeightedMeasurement>,
  reachAndFrequencyParams: InternalMetricSpec.ReachAndFrequencyParams,
  variances: Variances? = null,
): MetricResult.HistogramResult {
  val aggregatedFrequencyHistogramMap: MutableMap<Long, Double> =
    weightedMeasurements
      .map { weightedMeasurement ->
        if (
          weightedMeasurement.measurement.details.resultsList.any {
            !it.hasReach() || !it.hasFrequency()
          }
        ) {
          throw MetricResultNotComputableException("Reach-Frequency measurement is missing.")
        }
        val result = aggregateResults(weightedMeasurement.measurement.details.resultsList)
        val reach = result.reach.value
        result.frequency.relativeFrequencyDistributionMap.mapValues { (_, rate) ->
          rate * weightedMeasurement.weight * reach
        }
      }
      .fold(mutableMapOf<Long, Double>().withDefault { 0.0 }) {
        aggregatedFrequencyHistogramMap: MutableMap<Long, Double>,
        weightedFrequencyHistogramMap ->
        for ((frequency, count) in weightedFrequencyHistogramMap) {
          aggregatedFrequencyHistogramMap[frequency] =
            aggregatedFrequencyHistogramMap.getValue(frequency) + count
        }
        aggregatedFrequencyHistogramMap
      }

  // Fill the buckets that don't have any count with zeros.
  for (frequency in (1L..reachAndFrequencyParams.maximumFrequency)) {
    if (!aggregatedFrequencyHistogramMap.containsKey(frequency)) {
      aggregatedFrequencyHistogramMap[frequency] = 0.0
    }
  }

  val frequencyVariances: FrequencyVariances? =
    if (variances != null) {
      val weightedMeasurementVarianceParamsList: List<WeightedFrequencyMeasurementVarianceParams> =
        weightedMeasurements.mapNotNull { weightedMeasurement ->
          if (
            weightedMeasurement.measurement.details.dataProviderCount == 1 &&
              reachAndFrequencyParams.hasSingleDataProviderParams()
          ) {
            buildWeightedFrequencyMeasurementVarianceParams(
              weightedMeasurement = weightedMeasurement,
              vidSamplingInterval =
                reachAndFrequencyParams.singleDataProviderParams.vidSamplingInterval,
              reachPrivacyParams =
                reachAndFrequencyParams.singleDataProviderParams.reachPrivacyParams,
              frequencyPrivacyParams =
                reachAndFrequencyParams.singleDataProviderParams.frequencyPrivacyParams,
              maximumFrequency = reachAndFrequencyParams.maximumFrequency,
              variances = variances,
            )
          } else {
            buildWeightedFrequencyMeasurementVarianceParams(
              weightedMeasurement = weightedMeasurement,
              vidSamplingInterval =
                reachAndFrequencyParams.multipleDataProviderParams.vidSamplingInterval,
              reachPrivacyParams =
                reachAndFrequencyParams.multipleDataProviderParams.reachPrivacyParams,
              frequencyPrivacyParams =
                reachAndFrequencyParams.multipleDataProviderParams.frequencyPrivacyParams,
              maximumFrequency = reachAndFrequencyParams.maximumFrequency,
              variances = variances,
            )
          }
        }

      if (
        weightedMeasurementVarianceParamsList.size == weightedMeasurements.size &&
          weightedMeasurementVarianceParamsList.size == 1 &&
          weightedMeasurementVarianceParamsList
            .single()
            .measurementVarianceParams
            .reachMeasurementVariance >= 0.0
      ) {
        try {
          variances.computeMetricVariance(
            FrequencyMetricVarianceParams(weightedMeasurementVarianceParamsList)
          )
        } catch (e: Exception) {
          throw MeasurementVarianceNotComputableException(cause = e)
        }
      } else {
        null
      }
    } else {
      null
    }

  return histogramResult {
    bins +=
      aggregatedFrequencyHistogramMap.map { (frequency, count) ->
        bin {
          label = frequency.toString()
          binResult = binResult { value = count }
          if (frequencyVariances != null) {
            resultUnivariateStatistics = univariateStatistics {
              standardDeviation =
                sqrt(frequencyVariances.countVariances.getValue(frequency.toInt()))
            }
            relativeUnivariateStatistics = univariateStatistics {
              standardDeviation =
                sqrt(frequencyVariances.relativeVariances.getValue(frequency.toInt()))
            }
            kPlusUnivariateStatistics = univariateStatistics {
              standardDeviation =
                sqrt(frequencyVariances.kPlusCountVariances.getValue(frequency.toInt()))
            }
            relativeKPlusUnivariateStatistics = univariateStatistics {
              standardDeviation =
                sqrt(frequencyVariances.kPlusRelativeVariances.getValue(frequency.toInt()))
            }
          }
        }
      }
  }
}

/**
 * Builds a [WeightedFrequencyMeasurementVarianceParams].
 *
 * @return null when measurement noise mechanism is not specified or measurement methodology is not
 *   set.
 * @throws MeasurementVarianceNotComputableException when reach measurement variance computation
 *   fails or frequency methodology incorrectly set.
 * @throws MetricResultNotComputableException when measurement has no frequency result or has more
 *   than 1 frequency result.
 */
fun buildWeightedFrequencyMeasurementVarianceParams(
  weightedMeasurement: WeightedMeasurement,
  vidSamplingInterval: InternalMetricSpec.VidSamplingInterval,
  reachPrivacyParams: InternalMetricSpec.DifferentialPrivacyParams,
  frequencyPrivacyParams: InternalMetricSpec.DifferentialPrivacyParams,
  maximumFrequency: Int,
  variances: Variances,
): WeightedFrequencyMeasurementVarianceParams? {
  // Get reach measurement variance params
  val weightedReachMeasurementVarianceParams: WeightedReachMeasurementVarianceParams =
    buildWeightedReachMeasurementVarianceParams(
      weightedMeasurement,
      vidSamplingInterval,
      reachPrivacyParams,
    ) ?: return null

  val reachMeasurementVariance: Double =
    try {
      variances.computeMeasurementVariance(
        weightedReachMeasurementVarianceParams.methodology,
        ReachMeasurementVarianceParams(
          weightedReachMeasurementVarianceParams.measurementVarianceParams.reach,
          weightedReachMeasurementVarianceParams.measurementVarianceParams.measurementParams,
        ),
      )
    } catch (e: Exception) {
      throw MeasurementVarianceNotComputableException(cause = e)
    }

  val frequencyResult: InternalMeasurement.Result.Frequency =
    if (weightedMeasurement.measurement.details.resultsList.size == 1) {
      weightedMeasurement.measurement.details.resultsList.single().frequency
    } else if (weightedMeasurement.measurement.details.resultsList.size > 1) {
      throw MetricResultNotComputableException(
        "No supported methodology generates more than one frequency result."
      )
    } else {
      throw MetricResultNotComputableException(
        "Frequency measurement should've had frequency results."
      )
    }

  val frequencyStatsNoiseMechanism: StatsNoiseMechanism =
    try {
      frequencyResult.noiseMechanism.toStatsNoiseMechanism()
    } catch (_: NoiseMechanismUnspecifiedException) {
      return null
    }

  val frequencyMethodology: FrequencyMethodology =
    buildStatsMethodology(frequencyResult) ?: return null

  return WeightedFrequencyMeasurementVarianceParams(
    binaryRepresentation = weightedMeasurement.binaryRepresentation,
    weight = weightedMeasurement.weight,
    measurementVarianceParams =
      FrequencyMeasurementVarianceParams(
        totalReach = weightedReachMeasurementVarianceParams.measurementVarianceParams.reach,
        reachMeasurementVariance = reachMeasurementVariance,
        relativeFrequencyDistribution =
          frequencyResult.relativeFrequencyDistributionMap.mapKeys { it.key.toInt() },
        measurementParams =
          FrequencyMeasurementParams(
            vidSamplingInterval = vidSamplingInterval.toStatsVidSamplingInterval(),
            dpParams = frequencyPrivacyParams.toNoiserDpParams(),
            noiseMechanism = frequencyStatsNoiseMechanism,
            maximumFrequency = maximumFrequency,
          ),
      ),
    methodology = frequencyMethodology,
  )
}

/**
 * Builds a [Methodology] from an [InternalMeasurement.Result.Frequency].
 *
 * @throws MeasurementVarianceNotComputableException when methodology not supported for frequency or
 *   methodology missing variance information.
 */
fun buildStatsMethodology(
  frequencyResult: InternalMeasurement.Result.Frequency
): FrequencyMethodology? {
  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
  return when (frequencyResult.methodologyCase) {
    InternalMeasurement.Result.Frequency.MethodologyCase.CUSTOM_DIRECT_METHODOLOGY -> {
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
      when (frequencyResult.customDirectMethodology.variance.typeCase) {
        CustomDirectMethodology.Variance.TypeCase.SCALAR -> {
          throw MeasurementVarianceNotComputableException(
            "Custom direct methodology for scalar is not supported for frequency."
          )
        }
        CustomDirectMethodology.Variance.TypeCase.FREQUENCY -> {
          CustomDirectFrequencyMethodology(
            frequencyResult.customDirectMethodology.variance.frequency.variancesMap.mapKeys {
              it.key.toInt()
            },
            frequencyResult.customDirectMethodology.variance.frequency.kPlusVariancesMap.mapKeys {
              it.key.toInt()
            },
          )
        }
        // Custom methodology is allowed to explicitly state that the variance is unavailable.
        CustomDirectMethodology.Variance.TypeCase.UNAVAILABLE -> {
          return null
        }
        CustomDirectMethodology.Variance.TypeCase.TYPE_NOT_SET -> {
          throw MeasurementVarianceNotComputableException(
            "Variance case in CustomDirectMethodology should've been set."
          )
        }
      }
    }
    InternalMeasurement.Result.Frequency.MethodologyCase.DETERMINISTIC_DISTRIBUTION -> {
      DeterministicMethodology
    }
    InternalMeasurement.Result.Frequency.MethodologyCase.LIQUID_LEGIONS_DISTRIBUTION -> {
      LiquidLegionsSketchMethodology(
        decayRate = frequencyResult.liquidLegionsDistribution.decayRate,
        sketchSize = frequencyResult.liquidLegionsDistribution.maxSize,
      )
    }
    InternalMeasurement.Result.Frequency.MethodologyCase.LIQUID_LEGIONS_V2 -> {
      LiquidLegionsV2Methodology(
        decayRate = frequencyResult.liquidLegionsV2.sketchParams.decayRate,
        sketchSize = frequencyResult.liquidLegionsV2.sketchParams.maxSize,
        samplingIndicatorSize = frequencyResult.liquidLegionsV2.sketchParams.samplingIndicatorSize,
      )
    }
    InternalMeasurement.Result.Frequency.MethodologyCase.HONEST_MAJORITY_SHARE_SHUFFLE -> {
      HonestMajorityShareShuffleMethodology(
        frequencyVectorSize = frequencyResult.honestMajorityShareShuffle.frequencyVectorSize
      )
    }
    InternalMeasurement.Result.Frequency.MethodologyCase.TRUS_TEE -> {
      DeterministicMethodology
    }
    InternalMeasurement.Result.Frequency.MethodologyCase.METHODOLOGY_NOT_SET -> {
      throw MeasurementVarianceNotComputableException("Methodology not set.")
    }
  }
}

/**
 * Calculates the reach result from [WeightedMeasurement]s.
 *
 * @throws MeasurementVarianceNotComputableException when metric variance computation fails.
 * @throws MetricResultNotComputableException when reach measurement result is missing.
 */
private fun calculateReachResult(
  weightedMeasurements: List<WeightedMeasurement>,
  reachParams: InternalMetricSpec.ReachParams,
  variances: Variances? = null,
): MetricResult.ReachResult {
  for (weightedMeasurement in weightedMeasurements) {
    if (weightedMeasurement.measurement.details.resultsList.any { !it.hasReach() }) {
      throw MetricResultNotComputableException("Reach measurement result is missing.")
    }
  }

  return reachResult {
    value =
      weightedMeasurements.sumOf { weightedMeasurement ->
        aggregateResults(weightedMeasurement.measurement.details.resultsList).reach.value *
          weightedMeasurement.weight
      }

    if (variances != null) {
      val weightedMeasurementVarianceParamsList: List<WeightedReachMeasurementVarianceParams> =
        weightedMeasurements.mapNotNull { weightedMeasurement ->
          if (
            weightedMeasurement.measurement.details.dataProviderCount == 1 &&
              reachParams.hasSingleDataProviderParams()
          ) {
            buildWeightedReachMeasurementVarianceParams(
              weightedMeasurement,
              reachParams.singleDataProviderParams.vidSamplingInterval,
              reachParams.singleDataProviderParams.privacyParams,
            )
          } else {
            buildWeightedReachMeasurementVarianceParams(
              weightedMeasurement,
              reachParams.multipleDataProviderParams.vidSamplingInterval,
              reachParams.multipleDataProviderParams.privacyParams,
            )
          }
        }

      // If any measurement contains insufficient data for variance calculation, univariate
      // statistics
      // won't be computed.
      if (
        weightedMeasurementVarianceParamsList.size == weightedMeasurements.size &&
          weightedMeasurementVarianceParamsList.all { it.measurementVarianceParams.reach >= 0.0 }
      ) {
        univariateStatistics = univariateStatistics {
          standardDeviation =
            sqrt(
              try {
                variances.computeMetricVariance(
                  ReachMetricVarianceParams(weightedMeasurementVarianceParamsList)
                )
              } catch (e: Exception) {
                throw MeasurementVarianceNotComputableException(cause = e)
              }
            )
        }
      }
    }
  }
}

/**
 * Calculates the reach result from [WeightedMeasurement]s.
 *
 * @throws MeasurementVarianceNotComputableException when metric variance computation fails.
 * @throws MetricResultNotComputableException when reach measurement result is missing.
 */
private fun calculateReachResult(
  weightedMeasurements: List<WeightedMeasurement>,
  reachAndFrequencyParams: InternalMetricSpec.ReachAndFrequencyParams,
  variances: Variances? = null,
): MetricResult.ReachResult {
  for (weightedMeasurement in weightedMeasurements) {
    if (weightedMeasurement.measurement.details.resultsList.any { !it.hasReach() }) {
      throw MetricResultNotComputableException("Reach measurement result is missing.")
    }
  }

  return reachResult {
    value =
      weightedMeasurements.sumOf { weightedMeasurement ->
        aggregateResults(weightedMeasurement.measurement.details.resultsList).reach.value *
          weightedMeasurement.weight
      }

    if (variances != null) {
      val weightedMeasurementVarianceParamsList: List<WeightedReachMeasurementVarianceParams> =
        weightedMeasurements.mapNotNull { weightedMeasurement ->
          if (
            weightedMeasurement.measurement.details.dataProviderCount == 1 &&
              reachAndFrequencyParams.hasSingleDataProviderParams()
          ) {
            buildWeightedReachMeasurementVarianceParams(
              weightedMeasurement,
              reachAndFrequencyParams.singleDataProviderParams.vidSamplingInterval,
              reachAndFrequencyParams.singleDataProviderParams.reachPrivacyParams,
            )
          } else {
            buildWeightedReachMeasurementVarianceParams(
              weightedMeasurement,
              reachAndFrequencyParams.multipleDataProviderParams.vidSamplingInterval,
              reachAndFrequencyParams.multipleDataProviderParams.reachPrivacyParams,
            )
          }
        }

      // If any measurement contains insufficient data for variance calculation, univariate
      // statistics
      // won't be computed.
      if (
        weightedMeasurementVarianceParamsList.size == weightedMeasurements.size &&
          weightedMeasurementVarianceParamsList.all { it.measurementVarianceParams.reach >= 0.0 }
      ) {
        univariateStatistics = univariateStatistics {
          standardDeviation =
            sqrt(
              try {
                variances.computeMetricVariance(
                  ReachMetricVarianceParams(weightedMeasurementVarianceParamsList)
                )
              } catch (e: Exception) {
                throw MeasurementVarianceNotComputableException(cause = e)
              }
            )
        }
      }
    }
  }
}

/**
 * Builds a nullable [WeightedReachMeasurementVarianceParams].
 *
 * @return null when measurement noise mechanism is not specified.
 * @throws MetricResultNotComputableException when reach measurement result is missing or more than
 *   one reach result is found.
 * @throws MeasurementVarianceNotComputableException when methodology incorrectly set.
 */
private fun buildWeightedReachMeasurementVarianceParams(
  weightedMeasurement: WeightedMeasurement,
  vidSamplingInterval: InternalMetricSpec.VidSamplingInterval,
  privacyParams: InternalMetricSpec.DifferentialPrivacyParams,
): WeightedReachMeasurementVarianceParams? {
  val reachResult =
    if (weightedMeasurement.measurement.details.resultsList.size == 1) {
      weightedMeasurement.measurement.details.resultsList.first().reach
    } else if (weightedMeasurement.measurement.details.resultsList.size > 1) {
      throw MetricResultNotComputableException(
        "No supported methodology generates more than one reach result."
      )
    } else {
      throw MetricResultNotComputableException("Reach measurement should've had reach results.")
    }

  val statsNoiseMechanism: StatsNoiseMechanism =
    try {
      reachResult.noiseMechanism.toStatsNoiseMechanism()
    } catch (_: NoiseMechanismUnspecifiedException) {
      return null
    }

  val methodology: ReachMethodology = buildStatsMethodology(reachResult) ?: return null

  return WeightedReachMeasurementVarianceParams(
    binaryRepresentation = weightedMeasurement.binaryRepresentation,
    weight = weightedMeasurement.weight,
    measurementVarianceParams =
      ReachMeasurementVarianceParams(
        reach = max(0L, reachResult.value),
        measurementParams =
          ReachMeasurementParams(
            vidSamplingInterval = vidSamplingInterval.toStatsVidSamplingInterval(),
            dpParams = privacyParams.toNoiserDpParams(),
            noiseMechanism = statsNoiseMechanism,
          ),
      ),
    methodology = methodology,
  )
}

/**
 * Builds a [Methodology] from an [InternalMeasurement.Result.Reach].
 *
 * @throws MeasurementVarianceNotComputableException when methodology not supported for reach or
 *   methodology missing variance information
 */
fun buildStatsMethodology(reachResult: InternalMeasurement.Result.Reach): ReachMethodology? {
  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
  return when (reachResult.methodologyCase) {
    InternalMeasurement.Result.Reach.MethodologyCase.CUSTOM_DIRECT_METHODOLOGY -> {
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA")
      when (reachResult.customDirectMethodology.variance.typeCase) {
        CustomDirectMethodology.Variance.TypeCase.SCALAR -> {
          CustomDirectScalarMethodology(reachResult.customDirectMethodology.variance.scalar)
        }
        CustomDirectMethodology.Variance.TypeCase.FREQUENCY -> {
          throw MeasurementVarianceNotComputableException(
            "Custom direct methodology for frequency is not supported for reach."
          )
        }
        // Custom methodology is allowed to explicitly state that the variance is unavailable.
        CustomDirectMethodology.Variance.TypeCase.UNAVAILABLE -> {
          return null
        }
        CustomDirectMethodology.Variance.TypeCase.TYPE_NOT_SET -> {
          throw MeasurementVarianceNotComputableException(
            "Variance case in CustomDirectMethodology should've been set."
          )
        }
      }
    }
    InternalMeasurement.Result.Reach.MethodologyCase.DETERMINISTIC_COUNT_DISTINCT,
    InternalMeasurement.Result.Reach.MethodologyCase.TRUS_TEE -> DeterministicMethodology
    InternalMeasurement.Result.Reach.MethodologyCase.LIQUID_LEGIONS_COUNT_DISTINCT -> {
      LiquidLegionsSketchMethodology(
        decayRate = reachResult.liquidLegionsCountDistinct.decayRate,
        sketchSize = reachResult.liquidLegionsCountDistinct.maxSize,
      )
    }
    InternalMeasurement.Result.Reach.MethodologyCase.LIQUID_LEGIONS_V2 -> {
      LiquidLegionsV2Methodology(
        decayRate = reachResult.liquidLegionsV2.sketchParams.decayRate,
        sketchSize = reachResult.liquidLegionsV2.sketchParams.maxSize,
        samplingIndicatorSize = reachResult.liquidLegionsV2.sketchParams.samplingIndicatorSize,
      )
    }
    InternalMeasurement.Result.Reach.MethodologyCase.REACH_ONLY_LIQUID_LEGIONS_V2 -> {
      LiquidLegionsV2Methodology(
        decayRate = reachResult.reachOnlyLiquidLegionsV2.sketchParams.decayRate,
        sketchSize = reachResult.reachOnlyLiquidLegionsV2.sketchParams.maxSize,
        samplingIndicatorSize = 0L,
      )
    }
    InternalMeasurement.Result.Reach.MethodologyCase.HONEST_MAJORITY_SHARE_SHUFFLE -> {
      HonestMajorityShareShuffleMethodology(
        frequencyVectorSize = reachResult.honestMajorityShareShuffle.frequencyVectorSize
      )
    }
    InternalMeasurement.Result.Reach.MethodologyCase.METHODOLOGY_NOT_SET -> {
      throw MeasurementVarianceNotComputableException("Methodology not set.")
    }
  }
}

private operator fun ProtoDuration.times(weight: Int): ProtoDuration {
  val source = this
  return duration {
    val weightedTotalNanos: Long =
      (TimeUnit.SECONDS.toNanos(source.seconds) + source.nanos) * weight
    seconds = TimeUnit.NANOSECONDS.toSeconds(weightedTotalNanos)
    nanos = (weightedTotalNanos % NANOS_PER_SECOND).toInt()
  }
}

private operator fun ProtoDuration.plus(other: ProtoDuration): ProtoDuration {
  return Durations.add(this, other)
}

/** The [InternalMetric.State] indicated by the states of this [InternalMetric]'s Measurements. */
private val InternalMetric.expectedState: InternalMetric.State
  get() {
    val measurementStates = weightedMeasurementsList.map { it.measurement.state }
    return if (measurementStates.all { it == InternalMeasurement.State.SUCCEEDED }) {
      InternalMetric.State.SUCCEEDED
    } else if (measurementStates.any { it == InternalMeasurement.State.FAILED }) {
      InternalMetric.State.FAILED
    } else {
      InternalMetric.State.RUNNING
    }
  }
