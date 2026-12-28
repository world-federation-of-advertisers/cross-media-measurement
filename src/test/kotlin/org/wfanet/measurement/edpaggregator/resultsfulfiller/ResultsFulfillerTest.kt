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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.auth.oauth2.IdToken
import com.google.auth.oauth2.IdTokenProvider
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth
import com.google.crypto.tink.*
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.DescriptorProtos
import com.google.protobuf.Descriptors
import com.google.protobuf.Timestamp
import com.google.protobuf.kotlin.toByteString
import com.google.protobuf.timestamp
import com.google.type.interval
import com.sun.net.httpserver.HttpServer
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.export.MetricReader
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.SecureRandom
import java.time.*
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Handler
import java.util.logging.Level
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.math.ln
import kotlin.math.sqrt
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.spy
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryRequest
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponse
import org.wfanet.measurement.api.v2alpha.DuchyCertificateKey
import org.wfanet.measurement.api.v2alpha.DuchyKey
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.FulfillDirectRequisitionRequest
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequestKt
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionResponse
import org.wfanet.measurement.api.v2alpha.GetEventGroupRequest
import org.wfanet.measurement.api.v2alpha.GetModelLineRequest
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.impression
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.reachAndFrequency
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.vidSamplingInterval
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.ProtocolConfigKt
import org.wfanet.measurement.api.v2alpha.RefuseRequisitionRequest
import org.wfanet.measurement.api.v2alpha.Requisition
import org.wfanet.measurement.api.v2alpha.Requisition.DuchyEntry
import org.wfanet.measurement.api.v2alpha.RequisitionFulfillmentGrpcKt.RequisitionFulfillmentCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.RequisitionFulfillmentGrpcKt.RequisitionFulfillmentCoroutineStub
import org.wfanet.measurement.api.v2alpha.RequisitionKt.DuchyEntryKt.honestMajorityShareShuffle
import org.wfanet.measurement.api.v2alpha.RequisitionKt.DuchyEntryKt.value
import org.wfanet.measurement.api.v2alpha.RequisitionKt.duchyEntry
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt.eventFilter
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt.eventGroupEntry
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt.events
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.certificate
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.differentialPrivacyParams
import org.wfanet.measurement.api.v2alpha.eventGroup
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.testEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.versionedCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.versionedEvent
import org.wfanet.measurement.api.v2alpha.fulfillDirectRequisitionResponse
import org.wfanet.measurement.api.v2alpha.fulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.api.v2alpha.protocolConfig
import org.wfanet.measurement.api.v2alpha.requisition
import org.wfanet.measurement.api.v2alpha.requisitionSpec
import org.wfanet.measurement.api.v2alpha.testing.MeasurementResultSubject.Companion.assertThat
import org.wfanet.measurement.api.v2alpha.unpack
import org.wfanet.measurement.common.ExponentialBackoff
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.OpenEndTimeRange
import org.wfanet.measurement.common.crypto.Hashing
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.tink.TinkPrivateKeyHandle
import org.wfanet.measurement.common.crypto.tink.loadPrivateKey
import org.wfanet.measurement.common.crypto.tink.loadPublicKey
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.testing.verifyAndCapture
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.throttler.testing.FakeThrottler
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.computation.DifferentialPrivacyParams
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.consent.client.common.toEncryptionPublicKey
import org.wfanet.measurement.consent.client.measurementconsumer.*
import org.wfanet.measurement.consent.client.measurementconsumer.signEncryptionPublicKey
import org.wfanet.measurement.consent.client.measurementconsumer.signMeasurementSpec
import org.wfanet.measurement.dataprovider.MeasurementResults
import org.wfanet.measurement.dataprovider.RequisitionRefusalException
import org.wfanet.measurement.edpaggregator.EventGroupReferenceIdEntityKeyMapping
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionsValidator
import org.wfanet.measurement.edpaggregator.requisitionfetcher.SingleRequisitionGrouper
import org.wfanet.measurement.edpaggregator.requisitionfetcher.testing.TestRequisitionData
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.DirectMeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.HMShuffleMeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.MeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.TrusTeeMeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.testing.NoOpFulfillerSelector
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.FulfillRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitionsKt
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitionsKt.eventGroupDetails
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitionsKt.eventGroupMapEntry
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitionsKt.requisitionEntry
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RefuseRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionCapMode
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.TrusTeeV2Config.ImpressionCountMode
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt.ImpressionValidationParamsKt.toleranceBand
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt.impressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.StartProcessingRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.encryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.entityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.groupedRequisitions
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.requisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.resultsFulfillerParams
import org.wfanet.measurement.edpaggregator.validation.CloudFunctionException
import org.wfanet.measurement.edpaggregator.validation.EdpValidationMetrics
import org.wfanet.measurement.edpaggregator.validation.ValidationCloudFunctionClient
import org.wfanet.measurement.edpaggregator.validation.testing.FakeImpressionQueryFunction
import org.wfanet.measurement.edpcomponents.meta.testing.FakeMetaGraphApi
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.InMemoryVidIndexMap
import org.wfanet.measurement.gcloud.testing.FunctionsFrameworkInvokerProcess
import org.wfanet.measurement.integration.common.loadEncryptionPrivateKey
import org.wfanet.measurement.loadtest.config.VidSampling
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient

@RunWith(JUnit4::class)
class ResultsFulfillerTest {
  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var metricExporter: InMemoryMetricExporter
  private lateinit var metricReader: MetricReader
  private lateinit var spanExporter: InMemorySpanExporter
  private lateinit var metrics: ResultsFulfillerMetrics

  @Before
  fun initTelemetry() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    metricExporter = InMemoryMetricExporter.create()
    metricReader = PeriodicMetricReader.create(metricExporter)
    spanExporter = InMemorySpanExporter.create()
    // Ensure exporters are cleared for test isolation
    metricExporter.reset()
    spanExporter.reset()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    metrics = ResultsFulfillerMetrics(openTelemetry.getMeter("test"))
  }

  @After
  fun cleanupTelemetry() {
    if (this::openTelemetry.isInitialized) {
      openTelemetry.close()
    }
    if (this::metricExporter.isInitialized) {
      metricExporter.reset()
    }
    if (this::spanExporter.isInitialized) {
      spanExporter.reset()
    }
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
  }

  private fun collectMetrics(): List<MetricData> {
    // Force flush the meter provider to ensure all metrics are exported
    val flush = openTelemetry.sdkMeterProvider.forceFlush()
    flush.join(10, java.util.concurrent.TimeUnit.SECONDS)
    assertThat(flush.isSuccess).isTrue()
    return metricExporter.finishedMetricItems
  }

  private fun collectSpans(): List<SpanData> {
    return spanExporter.finishedSpanItems
  }

  private val requisitionsServiceMock: RequisitionsCoroutineImplBase = mockService {
    onBlocking { fulfillDirectRequisition(any()) }.thenReturn(fulfillDirectRequisitionResponse {})
    onBlocking { getRequisition(any()) }
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
  }

  private val requisitionMetadataServiceMock: RequisitionMetadataServiceCoroutineImplBase =
    mockService {
      onBlocking { startProcessingRequisitionMetadata(any()) }
        .thenReturn(requisitionMetadata { cmmsRequisition = REQUISITION_NAME })
      onBlocking { fulfillRequisitionMetadata(any()) }.thenReturn(requisitionMetadata {})
    }

  private class FakeRequisitionFulfillmentService : RequisitionFulfillmentCoroutineImplBase() {
    data class FulfillRequisitionInvocation(val requests: List<FulfillRequisitionRequest>)

    private val _fullfillRequisitionInvocations = mutableListOf<FulfillRequisitionInvocation>()
    val fullfillRequisitionInvocations: List<FulfillRequisitionInvocation>
      get() = _fullfillRequisitionInvocations

    override suspend fun fulfillRequisition(
      requests: Flow<FulfillRequisitionRequest>
    ): FulfillRequisitionResponse {
      // Consume flow before returning.
      _fullfillRequisitionInvocations.add(FulfillRequisitionInvocation(requests.toList()))
      return FulfillRequisitionResponse.getDefaultInstance()
    }
  }

  /** [Throttler] that is always ready but records how many times it was invoked. */
  private class RecordingThrottler : Throttler {
    var invocationCount = 0
      private set

    override suspend fun <T> onReady(block: suspend () -> T): T {
      invocationCount++
      return block()
    }
  }

  private val requisitionFulfillmentMock = FakeRequisitionFulfillmentService()

  private val eventGroupsServiceMock: EventGroupsCoroutineImplBase by lazy {
    mockService {
      onBlocking { getEventGroup(any()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<GetEventGroupRequest>(0)
          eventGroup {
            name = request.name
            eventGroupReferenceId = request.name
          }
        }
    }
  }

  private val impressionMetadataServiceMock =
    mockService<ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase>()

  private val modelLinesServiceMock: ModelLinesCoroutineImplBase = mockService {
    onBlocking { getModelLine(any()) }
      .thenAnswer { invocation ->
        modelLine { name = invocation.getArgument<GetModelLineRequest>(0).name }
      }
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(modelLinesServiceMock)
    addService(requisitionsServiceMock)
    addService(eventGroupsServiceMock)
    addService(requisitionFulfillmentMock)
    addService(requisitionMetadataServiceMock)
    addService(impressionMetadataServiceMock)
  }
  private val requisitionsStub: RequisitionsCoroutineStub by lazy {
    RequisitionsCoroutineStub(grpcTestServerRule.channel)
  }
  private val modelLinesStub: ModelLinesCoroutineStub by lazy {
    ModelLinesCoroutineStub(grpcTestServerRule.channel)
  }
  private val eventGroupsStub: EventGroupsCoroutineStub by lazy {
    EventGroupsCoroutineStub(grpcTestServerRule.channel)
  }

  private val requisitionFulfillmentStub: RequisitionFulfillmentCoroutineStub by lazy {
    RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
  }

  private val requisitionMetadataStub: RequisitionMetadataServiceCoroutineStub by lazy {
    RequisitionMetadataServiceCoroutineStub(grpcTestServerRule.channel)
  }

  private val impressionMetadataStub:
    ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub by lazy {
    ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }

  private val throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofSeconds(1L))

  private fun createImpressionMetadataList(
    dates: List<LocalDate>,
    eventGroupRef: String,
    modelLine: String = "some-model-line",
  ): List<ImpressionMetadata> {
    return dates.map { date ->
      impressionMetadata {
        state = ImpressionMetadata.State.ACTIVE
        blobUri =
          "file:///$IMPRESSIONS_METADATA_BUCKET/ds/$date/model-line/$modelLine/event-group-reference-id/$eventGroupRef/metadata"
      }
    }
  }

  @Test
  fun `listRequisitionMetadata retries a transient UNAVAILABLE from the metadata service`() =
    runBlocking {
      val attempts = AtomicInteger(0)
      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any())).thenAnswer {
        if (attempts.incrementAndGet() < 3) {
          throw StatusException(Status.UNAVAILABLE)
        }
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsRequisition = REQUISITION_NAME
          }
        }
      }

      // The group has no requisitions, so fulfillRequisitions returns right after the metadata
      // list succeeds; the point under test is that the two transient failures were absorbed.
      createRetryTestFulfiller().fulfillRequisitions()

      assertThat(attempts.get()).isEqualTo(3)
    }

  @Test
  fun `listRequisitionMetadata retries a transient DEADLINE_EXCEEDED from the metadata service`() =
    runBlocking {
      val attempts = AtomicInteger(0)
      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any())).thenAnswer {
        if (attempts.incrementAndGet() < 3) {
          throw StatusException(Status.DEADLINE_EXCEEDED)
        }
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsRequisition = REQUISITION_NAME
          }
        }
      }

      createRetryTestFulfiller().fulfillRequisitions()

      assertThat(attempts.get()).isEqualTo(3)
    }

  @Test
  fun `listRequisitionMetadata does not retry a non-retryable status`() = runBlocking {
    val attempts = AtomicInteger(0)
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any())).thenAnswer {
      attempts.incrementAndGet()
      throw StatusException(Status.INVALID_ARGUMENT)
    }

    val error = assertFailsWith<Exception> { createRetryTestFulfiller().fulfillRequisitions() }

    assertThat(error).hasMessageThat().contains("Error listing requisition metadata")
    assertThat(attempts.get()).isEqualTo(1)
  }

  @Test
  fun `listRequisitionMetadata fails after exhausting retries`() = runBlocking {
    val attempts = AtomicInteger(0)
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any())).thenAnswer {
      attempts.incrementAndGet()
      throw StatusException(Status.UNAVAILABLE)
    }

    val error =
      assertFailsWith<Exception> {
        createRetryTestFulfiller(listMaxAttempts = 3).fulfillRequisitions()
      }

    assertThat(error).hasMessageThat().contains("Error listing requisition metadata")
    assertThat(attempts.get()).isEqualTo(3)
  }

  @Test
  fun `GetRequisition preflight failure is attributed only to affected Requisition`(): Unit =
    runBlocking {
      val secondRequisition =
        DIRECT_RNF_REQUISITION.toBuilder()
          .setName("dataProviders/AAAAAAAAAHs/requisitions/second")
          .build()
      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            for (requisition in listOf(DIRECT_RNF_REQUISITION, secondRequisition)) {
              requisitionMetadata += requisitionMetadata {
                state = RequisitionMetadata.State.STORED
                cmmsCreateTime = timestamp { seconds = 12345 }
                cmmsRequisition = requisition.name
                blobUri = "some-prefix"
                blobTypeUrl = "some-blob-type-url"
                groupId = "preflight-group"
                report = "report-name"
              }
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any())).thenAnswer {
        val request = it.arguments[0] as org.wfanet.measurement.api.v2alpha.GetRequisitionRequest
        if (request.name == DIRECT_RNF_REQUISITION.name) {
          throw Status.UNAVAILABLE.withDescription("SYNTHETIC_PRIVATE_VALUE").asRuntimeException()
        }
        requisition { state = Requisition.State.UNFULFILLED }
      }
      val tmpDir = Files.createTempDirectory(null).toFile()
      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          groupedRequisitions =
            groupedRequisitions {
              groupId = "preflight-group"
              report = "report-name"
              requisitions +=
                listOf(DIRECT_RNF_REQUISITION, secondRequisition).map { requisition ->
                  requisitionEntry { this.requisition = Any.pack(requisition) }
                }
            },
          modelLineInfoMap = emptyMap(),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider =
            ImpressionDataSourceProvider(
              impressionMetadataStub = impressionMetadataStub,
              dataProvider = EDP_NAME,
              impressionsMetadataStorageConfig = StorageConfig(rootDirectory = tmpDir),
            ),
          kmsClient = null,
          impressionsStorageConfig = StorageConfig(rootDirectory = tmpDir),
          fulfillerSelector = NoOpFulfillerSelector(),
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      val logRecords = mutableListOf<LogRecord>()
      val logHandler =
        object : Handler() {
          override fun publish(record: LogRecord) {
            logRecords += record
          }

          override fun flush() {}

          override fun close() {}
        }
      val rootLogger = Logger.getLogger("")
      rootLogger.addHandler(logHandler)
      try {
        assertFailsWith<Exception> { resultsFulfiller.fulfillRequisitions() }
      } finally {
        rootLogger.removeHandler(logHandler)
      }
      val failureLog =
        logRecords.single {
          it.message.startsWith("event=edp_aggregator.results_fulfiller.group_failed")
        }
      assertThat(failureLog.level).isEqualTo(Level.SEVERE)
      assertThat(failureLog.thrown).isNotNull()
      assertThat(java.util.logging.SimpleFormatter().format(failureLog))
        .doesNotContain("SYNTHETIC_PRIVATE_VALUE")
      assertThat(failureLog.message).contains("xmm.report.name=report-name")
      assertThat(failureLog.message).contains("xmm.edpa.group_id=preflight-group")
      assertThat(failureLog.message).contains("xmm.lifecycle.stage=results_fulfillment")
      assertThat(failureLog.message).contains("xmm.outcome=failed")
      assertThat(failureLog.message).contains("xmm.error.code=grpc.UNAVAILABLE")

      val failedSpans =
        collectSpans().filter {
          it.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE) == "results_fulfillment" &&
            it.attributes.get(ReportTraceAttributes.OUTCOME) == "failed"
        }
      assertThat(failedSpans.map { it.attributes.get(ReportTraceAttributes.REQUISITION_NAME) })
        .containsExactly(DIRECT_RNF_REQUISITION.name)
      assertThat(collectMetrics().map { it.name }).containsNoneIn(FULFILMENT_OUTCOME_METRICS)
    }

  @Test
  fun `fulfillRequisitions records failure only for causative child when sibling is cancelled`():
    Unit = runBlocking {
    val otherProvider = "dataProviders/AAAAAAAAAHw"
    val secondRequisitionName = "$otherProvider/requisitions/second"
    val firstRequisition =
      DIRECT_RNF_REQUISITION.copy { name = "$otherProvider/requisitions/first" }
    val secondRequisition = firstRequisition.copy { name = secondRequisitionName }
    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse {})
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          for (requisition in listOf(firstRequisition, secondRequisition)) {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = requisition.name
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "concurrent-group"
              report = "report-name"
            }
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "cancellation"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      emptyList(),
      listOf(firstRequisition),
    )
    val groupedRequisitions =
      loadGroupedRequisitions(requisitionsTmpPath).copy {
        requisitions += requisitionEntry { requisition = Any.pack(secondRequisition) }
      }
    val siblingStarted = CompletableDeferred<Unit>()
    val fulfillerSelector =
      object : FulfillerSelector {
        override suspend fun selectFulfiller(
          requisition: Requisition,
          measurementSpec: MeasurementSpec,
          requisitionSpec: RequisitionSpec,
          frequencyVector: StripedByteFrequencyVector,
          populationSpec: org.wfanet.measurement.api.v2alpha.PopulationSpec,
          kekUri: String?,
        ): MeasurementFulfiller {
          return object : MeasurementFulfiller {
            override suspend fun fulfillRequisition() {
              if (requisition.name == firstRequisition.name) {
                siblingStarted.await()
                error("causative failure")
              }
              siblingStarted.complete(Unit)
              awaitCancellation()
            }
          }
        }
      }
    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = otherProvider,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider =
          ImpressionDataSourceProvider(
            impressionMetadataStub = impressionMetadataStub,
            dataProvider = otherProvider,
            impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
          ),
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    assertFailsWith<IllegalStateException> { resultsFulfiller.fulfillRequisitions(parallelism = 2) }

    val failedRequisitionNames =
      collectSpans()
        .filter {
          it.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE) == "results_fulfillment" &&
            it.attributes.get(ReportTraceAttributes.OUTCOME) == "failed"
        }
        .mapNotNull { it.attributes.get(ReportTraceAttributes.REQUISITION_NAME) }
        .toSet()
    assertThat(failedRequisitionNames).containsExactly(firstRequisition.name)
    assertThat(
        collectSpans()
          .filter {
            it.attributes.get(ReportTraceAttributes.REQUISITION_NAME) == secondRequisitionName
          }
          .map { it.attributes.get(ReportTraceAttributes.OUTCOME) }
      )
      .doesNotContain("failed")
    val metricsByName = collectMetrics().associateBy { it.name }
    val failurePoint =
      metricsByName
        .getValue("edpa.results_fulfiller.requisitions_processed")
        .longSumData
        .points
        .single()
    assertThat(failurePoint.value).isEqualTo(1)
    val statusKey = AttributeKey.stringKey("edpa.results_fulfiller.status")
    val providerKey = AttributeKey.stringKey("edpa.data_provider_name")
    assertThat(failurePoint.attributes).isEqualTo(Attributes.of(statusKey, "failure"))

    val providerFailurePoint =
      metricsByName
        .getValue("edpa.results_fulfiller.requisitions_processed_by_provider")
        .longSumData
        .points
        .single()
    assertThat(providerFailurePoint.value).isEqualTo(1)
    assertThat(providerFailurePoint.attributes)
      .isEqualTo(Attributes.of(statusKey, "failure", providerKey, otherProvider))
    assertThat(metricsByName.keys).containsNoneIn(FULFILMENT_LATENCY_METRICS)
  }

  /**
   * Builds a [ResultsFulfiller] whose requisition group is empty, so [fulfillRequisitions]
   * exercises only the `ListRequisitionMetadata` retry path and then returns (nothing to fulfill).
   * Uses a fast, deterministic backoff so the retry tests do not sleep.
   */
  private fun createRetryTestFulfiller(
    listMaxAttempts: Int = 4,
    listRetryBackoff: ExponentialBackoff =
      ExponentialBackoff(
        initialDelay = Duration.ofMillis(1),
        multiplier = 1.0,
        randomnessFactor = 0.0,
      ),
    groupedRequisitions: GroupedRequisitions = groupedRequisitions { groupId = "retry-group" },
    modelLineInfoMap: Map<String, ModelLineInfo> = emptyMap(),
  ): ResultsFulfiller {
    val tmpDir = Files.createTempDirectory(null).toFile()
    return ResultsFulfiller(
      dataProvider = EDP_NAME,
      requisitionMetadataStub = requisitionMetadataStub,
      requisitionsStub = requisitionsStub,
      requisitionsThrottler = FakeThrottler(),
      kingdomThrottler = FakeThrottler(),
      privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
      groupedRequisitions = groupedRequisitions,
      modelLineInfoMap = modelLineInfoMap,
      pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
      impressionDataSourceProvider =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = EDP_NAME,
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = tmpDir),
        ),
      kmsClient = null,
      impressionsStorageConfig = StorageConfig(rootDirectory = tmpDir),
      fulfillerSelector = NoOpFulfillerSelector(),
      wholeBlobEntityTypes = emptySet(),
      metrics = metrics,
      listMaxAttempts = listMaxAttempts,
      listRetryBackoff = listRetryBackoff,
      modelLineMap = emptyMap(),
    )
  }

  @Test
  fun `selected model line without configuration is rejected without finalization`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        createRetryTestFulfiller(
          groupedRequisitions =
            groupedRequisitions {
              groupId = "missing-selected-config"
              modelLine = "visible"
              selectedModelLine = "selected"
              requireModelLineFinalization = false
            },
          modelLineInfoMap = mapOf("visible" to MODEL_LINE_INFO),
        )
      }

    assertThat(exception)
      .hasMessageThat()
      .contains("Selected model line selected has no fulfillment configuration")
  }

  @Test
  fun `selected model line with matching processing artifacts is accepted`() {
    createRetryTestFulfiller(
      groupedRequisitions =
        groupedRequisitions {
          groupId = "compatible"
          modelLine = "visible"
          selectedModelLine = "selected"
          requireModelLineFinalization = true
        },
      modelLineInfoMap = mapOf("visible" to MODEL_LINE_INFO, "selected" to MODEL_LINE_INFO),
    )
  }

  @Test
  fun `selected model line with mismatched population spec is rejected`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        createRetryTestFulfiller(
          groupedRequisitions =
            groupedRequisitions {
              groupId = "incompatible"
              modelLine = "visible"
              selectedModelLine = "selected"
              requireModelLineFinalization = true
            },
          modelLineInfoMap =
            mapOf(
              "visible" to MODEL_LINE_INFO,
              "selected" to MODEL_LINE_INFO.copy(populationSpec = populationSpec {}),
            ),
        )
      }

    assertThat(exception).hasMessageThat().contains("incompatible PopulationSpec")
  }

  @Test
  fun `selected model line with mismatched event descriptor is rejected`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        createRetryTestFulfiller(
          groupedRequisitions =
            groupedRequisitions {
              groupId = "incompatible"
              modelLine = "visible"
              selectedModelLine = "selected"
              requireModelLineFinalization = true
            },
          modelLineInfoMap =
            mapOf(
              "visible" to MODEL_LINE_INFO,
              "selected" to
                MODEL_LINE_INFO.copy(eventDescriptor = LabeledImpression.getDescriptor()),
            ),
        )
      }

    assertThat(exception).hasMessageThat().contains("incompatible EventTemplate descriptor")
  }

  @Test
  fun `selected model line with same descriptor shape in another package is rejected`() {
    val messageDescriptor =
      DescriptorProtos.DescriptorProto.newBuilder()
        .setName("Event")
        .addField(
          DescriptorProtos.FieldDescriptorProto.newBuilder()
            .setName("value")
            .setNumber(1)
            .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
        )
        .build()
    fun descriptor(packageName: String): Descriptors.Descriptor =
      Descriptors.FileDescriptor.buildFrom(
          DescriptorProtos.FileDescriptorProto.newBuilder()
            .setName("$packageName.proto")
            .setPackage(packageName)
            .addMessageType(messageDescriptor)
            .build(),
          emptyArray(),
        )
        .findMessageTypeByName(messageDescriptor.name)

    val exception =
      assertFailsWith<IllegalArgumentException> {
        createRetryTestFulfiller(
          groupedRequisitions =
            groupedRequisitions {
              groupId = "incompatible-package"
              modelLine = "visible"
              selectedModelLine = "selected"
              requireModelLineFinalization = true
            },
          modelLineInfoMap =
            mapOf(
              "visible" to MODEL_LINE_INFO.copy(eventDescriptor = descriptor("visible")),
              "selected" to MODEL_LINE_INFO.copy(eventDescriptor = descriptor("selected")),
            ),
        )
      }

    assertThat(exception).hasMessageThat().contains("incompatible EventTemplate descriptor")
  }

  @Test
  fun `cutover event schema rejects a changed referenced message`() {
    assertReferencedEventSchemaRejected(
      referencedEventDescriptor(ageFieldNumber = 1),
      referencedEventDescriptor(ageFieldNumber = 2),
    )
  }

  @Test
  fun `cutover event schema rejects a changed referenced enum`() {
    assertReferencedEventSchemaRejected(
      referencedEventDescriptor(activeEnumNumber = 1),
      referencedEventDescriptor(activeEnumNumber = 2),
    )
  }

  @Test
  fun `cutover event schema rejects changed protobuf syntax`() {
    assertReferencedEventSchemaRejected(
      referencedEventDescriptor(syntax = "proto3"),
      referencedEventDescriptor(syntax = "proto2"),
    )
  }

  @Test
  fun `cutover event schema accepts equivalent reachable definitions with unused changes`() {
    createRetryTestFulfiller(
      groupedRequisitions =
        groupedRequisitions {
          groupId = "same-reachable-schema"
          modelLine = "visible"
          selectedModelLine = "selected"
          requireModelLineFinalization = true
        },
      modelLineInfoMap =
        mapOf(
          "visible" to
            MODEL_LINE_INFO.copy(
              eventDescriptor = referencedEventDescriptor(unusedFieldNumber = 1)
            ),
          "selected" to
            MODEL_LINE_INFO.copy(eventDescriptor = referencedEventDescriptor(unusedFieldNumber = 2)),
        ),
    )
  }

  private fun assertReferencedEventSchemaRejected(
    visible: Descriptors.Descriptor,
    selected: Descriptors.Descriptor,
  ) {
    assertThat(visible.fullName).isEqualTo(selected.fullName)
    assertThat(visible.toProto()).isEqualTo(selected.toProto())
    val error =
      assertFailsWith<IllegalArgumentException> {
        createRetryTestFulfiller(
          groupedRequisitions =
            groupedRequisitions {
              groupId = "incompatible-referenced-schema"
              modelLine = "visible"
              selectedModelLine = "selected"
              requireModelLineFinalization = true
            },
          modelLineInfoMap =
            mapOf(
              "visible" to MODEL_LINE_INFO.copy(eventDescriptor = visible),
              "selected" to MODEL_LINE_INFO.copy(eventDescriptor = selected),
            ),
        )
      }
    assertThat(error).hasMessageThat().contains("incompatible EventTemplate descriptor")
  }

  private fun referencedEventDescriptor(
    ageFieldNumber: Int = 1,
    activeEnumNumber: Int = 1,
    syntax: String = "proto3",
    unusedFieldNumber: Int = 1,
  ): Descriptors.Descriptor {
    fun field(
      name: String,
      number: Int,
      type: DescriptorProtos.FieldDescriptorProto.Type,
      typeName: String? = null,
    ) =
      DescriptorProtos.FieldDescriptorProto.newBuilder()
        .apply {
          setName(name)
          setNumber(number)
          setType(type)
          setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
          if (typeName != null) setTypeName(typeName)
        }
        .build()
    val descriptor =
      DescriptorProtos.FileDescriptorProto.newBuilder()
        .apply {
          setName("events.proto")
          setPackage("example")
          setSyntax(syntax)
          addEnumType(
            DescriptorProtos.EnumDescriptorProto.newBuilder().apply {
              setName("Status")
              addValue(
                DescriptorProtos.EnumValueDescriptorProto.newBuilder()
                  .setName("UNSPECIFIED")
                  .setNumber(0)
              )
              addValue(
                DescriptorProtos.EnumValueDescriptorProto.newBuilder()
                  .setName("ACTIVE")
                  .setNumber(activeEnumNumber)
              )
            }
          )
          addMessageType(
            DescriptorProtos.DescriptorProto.newBuilder().apply {
              setName("Attributes")
              addField(
                field("age", ageFieldNumber, DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64)
              )
              addField(
                field(
                  "status",
                  3,
                  DescriptorProtos.FieldDescriptorProto.Type.TYPE_ENUM,
                  ".example.Status",
                )
              )
            }
          )
          addMessageType(
            DescriptorProtos.DescriptorProto.newBuilder().apply {
              setName("Unused")
              addField(
                field(
                  "value",
                  unusedFieldNumber,
                  DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64,
                )
              )
            }
          )
          addMessageType(
            DescriptorProtos.DescriptorProto.newBuilder().apply {
              setName("Event")
              addField(
                field(
                  "attributes",
                  1,
                  DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE,
                  ".example.Attributes",
                )
              )
            }
          )
        }
        .build()
    return Descriptors.FileDescriptor.buildFrom(descriptor, emptyArray())
      .findMessageTypeByName("Event")
  }

  @Test
  fun `runWork processes direct R&F requisition successfully`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    // Shared across both constructions below, as production wiring does, so this test can assert
    // that GetRequisition traffic from both shouldBeProcessed's pre-check and the fulfiller's own
    // etag lookup is routed through the injected throttler -- not just that a Throttler compiles.
    val requisitionsThrottler = RecordingThrottler()

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = requisitionsThrottler,
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = requisitionsThrottler,
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    // One GetRequisition from shouldBeProcessed's pre-check, one from
    // DirectMeasurementFulfiller's own etag lookup -- both must go through the throttler.
    assertThat(requisitionsThrottler.invocationCount).isEqualTo(2)

    val request: FulfillDirectRequisitionRequest =
      verifyAndCapture(
        requisitionsServiceMock,
        RequisitionsCoroutineImplBase::fulfillDirectRequisition,
      )
    val result: Measurement.Result = decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()
    val expectedReach: Long = computeExpectedReach(impressions, RNF_MEASUREMENT_SPEC)
    val expectedFrequencyDistribution: Map<Long, Double> =
      computeExpectedFrequencyDistribution(impressions, RNF_MEASUREMENT_SPEC)

    assertThat(result.reach.noiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN)
    assertTrue(result.reach.hasDeterministicCountDistinct())
    assertThat(result.frequency.noiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN)
    assertTrue(result.frequency.hasDeterministicDistribution())

    val reachTolerance =
      getNoiseTolerance(
        dpParams =
          DifferentialPrivacyParams(
            delta = OUTPUT_DP_PARAMS.delta,
            epsilon = OUTPUT_DP_PARAMS.epsilon,
          ),
        l2Sensitivity = 1.0,
      )
    assertThat(result).reachValue().isWithin(reachTolerance.toDouble()).of(expectedReach)

    assertThat(result)
      .frequencyDistribution()
      .isWithin(FREQUENCY_DISTRIBUTION_TOLERANCE)
      .of(expectedFrequencyDistribution)

    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    val preflightSpan =
      collectSpans().single { it.name == "edp_aggregator.results_fulfiller.preflight_requisition" }
    assertThat(preflightSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(preflightSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("prepared")
  }

  @Test
  fun `runWork refuses a requisition using a retired population field`() = runBlocking {
    val failure =
      fulfillVersionedFilter(
        kingdomModelLine =
          modelLine {
            name = "some-model-line"
            eventTemplateVersion = 3
          },
        includeImpressionBlob = false,
      )

    assertThat(failure).isNull()
    verifyFilterRefusals(REQUISITION_NAME)
    verifyBlocking(modelLinesServiceMock) {
      getModelLine(getModelLineRequest { name = "some-model-line" })
    }
    verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork refuses a v2 field when Kingdom returns an unset event template version`() =
    runBlocking {
      val failure =
        fulfillVersionedFilter(
          kingdomModelLine = modelLine { name = "some-model-line" },
          filterExpression = "versioned_common.later == 2",
        )

      assertThat(failure).isNull()
      verifyFilterRefusals(REQUISITION_NAME)
      verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork fulfills a valid sibling and refuses both requisitions sharing an invalid filter`() =
    runBlocking {
      val otherInvalid = "$DATA_PROVIDER_NAME/requisitions/other-invalid"
      val valid = "$DATA_PROVIDER_NAME/requisitions/valid"
      val selector = spy(NoOpFulfillerSelector())
      val failure =
        fulfillVersionedFilter(
          kingdomModelLine =
            modelLine {
              name = "some-model-line"
              eventTemplateVersion = 3
            },
          additionalFilters =
            mapOf(
              otherInvalid to "versioned_common.retired == 2",
              valid to "versioned_common.later == 2",
            ),
          fulfillerSelector = selector,
        )

      assertThat(failure).isNull()
      verifyFilterRefusals(REQUISITION_NAME, otherInvalid)
      val requisition = argumentCaptor<Requisition>()
      val frequencyVector = argumentCaptor<StripedByteFrequencyVector>()
      verifyBlocking(selector) {
        selectFulfiller(
          requisition.capture(),
          any(),
          any(),
          frequencyVector.capture(),
          any(),
          anyOrNull(),
        )
      }
      assertThat(requisition.firstValue.name).isEqualTo(valid)
      assertThat(frequencyVector.firstValue.getTotalUncappedImpressions()).isEqualTo(1L)

      val fulfillment = argumentCaptor<FulfillRequisitionMetadataRequest>()
      verifyBlocking(requisitionMetadataServiceMock) {
        fulfillRequisitionMetadata(fulfillment.capture())
      }
      assertThat(fulfillment.firstValue.name).isEqualTo(filterTestMetadataName(valid))
    }

  @Test
  fun `runWork retries a filter refusal when Kingdom is unavailable`() = runBlocking {
    val failure =
      fulfillVersionedFilter(
        kingdomModelLine =
          modelLine {
            name = "some-model-line"
            eventTemplateVersion = 3
          },
        kingdomRefusalError = Status.UNAVAILABLE,
      )

    assertThat(failure).isInstanceOf(StatusException::class.java)
    assertThat((failure as StatusException).status.code).isEqualTo(Status.Code.UNAVAILABLE)
    val refusal = argumentCaptor<RefuseRequisitionRequest>()
    verifyBlocking(requisitionsServiceMock) { refuseRequisition(refusal.capture()) }
    assertThat(refusal.firstValue.name).isEqualTo(REQUISITION_NAME)
    assertThat(refusal.firstValue.refusal.justification)
      .isEqualTo(Requisition.Refusal.Justification.SPEC_INVALID)
    verifyBlocking(requisitionMetadataServiceMock, never()) { refuseRequisitionMetadata(any()) }
    verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork fails the group when the descriptor cannot support its model line version`() =
    runBlocking {
      val failure =
        fulfillVersionedFilter(
          kingdomModelLine =
            modelLine {
              name = "some-model-line"
              eventTemplateVersion = 4
            },
          filterExpression = "",
          additionalFilters =
            mapOf("$DATA_PROVIDER_NAME/requisitions/filtered" to "versioned_common.later == 2"),
        )

      assertThat(failure).isInstanceOf(IllegalArgumentException::class.java)
      assertThat(failure).hasMessageThat().contains("exceeds current version")
      verifyBlocking(requisitionMetadataServiceMock, never()) { refuseRequisitionMetadata(any()) }
      verifyBlocking(requisitionsServiceMock, never()) { refuseRequisition(any()) }
      verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork accepts a v2 population field with the stored Kingdom version`() = runBlocking {
    val failure =
      fulfillVersionedFilter(
        kingdomModelLine =
          modelLine {
            name = "some-model-line"
            eventTemplateVersion = 2
          },
        filterExpression = "versioned_common.later == 2",
      )

    assertThat(failure).isNull()
  }

  @Test
  fun `runWork fails when Kingdom does not have the ModelLine`() = runBlocking {
    val failure = fulfillVersionedFilter(kingdomModelLine = null)
    val status =
      generateSequence(failure) { it.cause }.filterIsInstance<StatusException>().firstOrNull()
    assertThat(status?.status?.code).isEqualTo(Status.Code.NOT_FOUND)
    verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork checks filters against the selected model line version`() = runBlocking {
    val failure =
      fulfillVersionedFilter(
        kingdomModelLine =
          modelLine {
            name = "selected-model-line"
            eventTemplateVersion = 3
          },
        selectedModelLine = "selected-model-line",
      )

    assertThat(failure).isNull()
    verifyFilterRefusals(REQUISITION_NAME)
    verifyBlocking(modelLinesServiceMock) {
      getModelLine(getModelLineRequest { name = "selected-model-line" })
    }
  }

  @Test
  fun `runWork fails when GetModelLine fails`() = runBlocking {
    val failure = fulfillVersionedFilter(kingdomModelLine = null, kingdomError = Status.UNAVAILABLE)
    val status =
      generateSequence(failure) { it.cause }.filterIsInstance<StatusException>().firstOrNull()
    assertThat(status?.status?.code).isEqualTo(Status.Code.UNAVAILABLE)
    verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork rejects a persisted replacement with a different event template version`() =
    runBlocking {
      val failure =
        fulfillVersionedFilter(
          kingdomModelLine =
            modelLine {
              name = "selected-model-line"
              eventTemplateVersion = 2
            },
          selectedModelLine = "selected-model-line",
          visibleVersion = 1,
          modelLineMap = mapOf("some-model-line" to "legacy-storage"),
        )

      assertThat(failure).isInstanceOf(IllegalArgumentException::class.java)
      assertThat(failure)
        .hasMessageThat()
        .contains("Selected model line selected-model-line resolves to event template version 2")
      verifyBlocking(modelLinesServiceMock) {
        getModelLine(getModelLineRequest { name = "selected-model-line" })
      }
      verifyBlocking(modelLinesServiceMock) {
        getModelLine(getModelLineRequest { name = "some-model-line" })
      }
      verifyBlocking(impressionMetadataServiceMock, never()) { listImpressionMetadata(any()) }
      verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork fails when the cutover replacement is missing from CMMS`() = runBlocking {
    val replacement = "modelProviders/provider/modelSuites/suite/modelLines/replacement"
    val failure =
      fulfillVersionedFilter(
        kingdomModelLine = null,
        selectedModelLine = replacement,
        visibleVersion = 1,
        modelLineMap = mapOf("some-model-line" to "legacy-storage"),
      )

    val status =
      generateSequence(failure) { it.cause }.filterIsInstance<StatusException>().firstOrNull()
    assertThat(status?.status?.code).isEqualTo(Status.Code.NOT_FOUND)
    verifyBlocking(modelLinesServiceMock) {
      getModelLine(getModelLineRequest { name = replacement })
    }
    verifyBlocking(modelLinesServiceMock, never()) {
      getModelLine(getModelLineRequest { name = "some-model-line" })
    }
    verifyBlocking(impressionMetadataServiceMock, never()) { listImpressionMetadata(any()) }
    verifyBlocking(requisitionsServiceMock, never()) { fulfillDirectRequisition(any()) }
    verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
  }

  private fun verifyFilterRefusals(vararg requisitionNames: String) {
    val metadataRefusals = argumentCaptor<RefuseRequisitionMetadataRequest>()
    verifyBlocking(requisitionMetadataServiceMock, times(requisitionNames.size)) {
      refuseRequisitionMetadata(metadataRefusals.capture())
    }
    assertThat(metadataRefusals.allValues.map { it.name })
      .containsExactlyElementsIn(requisitionNames.map(::filterTestMetadataName))

    val kingdomRefusals = argumentCaptor<RefuseRequisitionRequest>()
    verifyBlocking(requisitionsServiceMock, times(requisitionNames.size)) {
      refuseRequisition(kingdomRefusals.capture())
    }
    assertThat(kingdomRefusals.allValues.map { it.name })
      .containsExactlyElementsIn(requisitionNames)
    kingdomRefusals.allValues.forEach {
      assertThat(it.refusal.justification).isEqualTo(Requisition.Refusal.Justification.SPEC_INVALID)
    }
  }

  private fun filterTestMetadataName(requisitionName: String): String =
    "$EDP_NAME/requisitionMetadata/${requisitionName.substringAfterLast('/')}"

  /**
   * Runs a direct requisition against the descriptor from [VersionedEvent]. A null
   * [kingdomModelLine] represents NOT_FOUND unless [kingdomError] is supplied. [visibleVersion]
   * gives the external line a version for cutover fixtures, even if the selected line is missing.
   */
  private suspend fun fulfillVersionedFilter(
    kingdomModelLine: ModelLine?,
    selectedModelLine: String? = null,
    kingdomError: Status? = null,
    filterExpression: String = "versioned_common.retired == 2",
    visibleVersion: Int? = null,
    additionalFilters: Map<String, String> = emptyMap(),
    kingdomRefusalError: Status? = null,
    includeImpressionBlob: Boolean = true,
    fulfillerSelector: FulfillerSelector = NoOpFulfillerSelector(),
    modelLineMap: Map<String, String> = emptyMap(),
  ): Throwable? {
    whenever(modelLinesServiceMock.getModelLine(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetModelLineRequest>(0)
      when {
        kingdomError != null -> throw StatusException(kingdomError)
        visibleVersion != null && request.name == "some-model-line" ->
          modelLine {
            name = request.name
            eventTemplateVersion = visibleVersion
          }
        kingdomModelLine == null -> throw StatusException(Status.NOT_FOUND)
        request.name == kingdomModelLine.name -> kingdomModelLine
        else -> modelLine { name = request.name }
      }
    }
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()
    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(
        listImpressionMetadataResponse {
          impressionMetadata += createImpressionMetadataList(dates, EVENT_GROUP_NAME)
        }
      )
    val filtersByRequisitionName = mapOf(REQUISITION_NAME to filterExpression) + additionalFilters
    val metadataByName =
      filtersByRequisitionName.keys.associate { requisitionName ->
        val metadata = requisitionMetadata {
          name = filterTestMetadataName(requisitionName)
          state = RequisitionMetadata.State.STORED
          cmmsCreateTime = timestamp { seconds = 12345 }
          cmmsRequisition = requisitionName
          blobUri = "some-prefix"
          blobTypeUrl = "some-blob-type-url"
          groupId = "an-existing-group-id"
          report = "report-name"
        }
        metadata.name to metadata
      }
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(listRequisitionMetadataResponse { requisitionMetadata += metadataByName.values })
    whenever(requisitionMetadataServiceMock.startProcessingRequisitionMetadata(any())).thenAnswer {
      val request = it.getArgument<StartProcessingRequisitionMetadataRequest>(0)
      metadataByName.getValue(request.name)
    }
    whenever(requisitionMetadataServiceMock.refuseRequisitionMetadata(any()))
      .thenReturn(requisitionMetadata { state = RequisitionMetadata.State.REFUSED })
    whenever(requisitionsServiceMock.refuseRequisition(any())).thenAnswer {
      if (kingdomRefusalError != null) {
        throw StatusException(kingdomRefusalError)
      }
      requisition { state = Requisition.State.REFUSED }
    }
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    val fixtureRequisitions =
      filtersByRequisitionName.map { (requisitionName, expression) ->
        val requisitionSpec =
          REQUISITION_SPEC.toBuilder()
            .apply {
              eventsBuilder.getEventGroupsBuilder(0).valueBuilder.filterBuilder.expression =
                expression
            }
            .build()
        DIRECT_RNF_REQUISITION.copy {
          name = requisitionName
          encryptedRequisitionSpec =
            encryptRequisitionSpec(
              signRequisitionSpec(requisitionSpec, MC_SIGNING_KEY),
              DATA_PROVIDER_PUBLIC_KEY,
            )
        }
      }
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      if (includeImpressionBlob) {
        listOf(
          LABELED_IMPRESSION.copy {
            eventTime = TIME_RANGE.start.toProtoTime()
            event =
              versionedEvent {
                  versionedCommon = versionedCommon { later = VersionedCommon.Segment.SEGMENT_B }
                }
                .pack()
          }
        )
      } else {
        emptyList()
      },
      listOf(fixtureRequisitions.first()),
    )
    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions =
          loadGroupedRequisitions(requisitionsTmpPath).copy {
            requisitions +=
              fixtureRequisitions.drop(1).map { extra ->
                GroupedRequisitionsKt.requisitionEntry { requisition = Any.pack(extra) }
              }
            if (selectedModelLine != null) {
              this.selectedModelLine = selectedModelLine
            }
            if (visibleVersion != null) {
              requireModelLineFinalization = true
            }
          },
        modelLineInfoMap =
          listOfNotNull("some-model-line", selectedModelLine).associateWith {
            MODEL_LINE_INFO.copy(eventDescriptor = VersionedEvent.getDescriptor())
          },
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider =
          ImpressionDataSourceProvider(
            impressionMetadataStub = impressionMetadataStub,
            dataProvider = "dataProviders/123",
            impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
          ),
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        modelLinesStub = modelLinesStub,
        metrics = metrics,
        modelLineMap = modelLineMap,
      )

    return runCatching { resultsFulfiller.fulfillRequisitions() }.exceptionOrNull()
  }

  @Test
  fun `runWork uses a storage alias when no model line was selected`() = runBlocking {
    assertStorageRouteFulfillment(embeddedAlias = false)
  }

  @Test
  fun `runWork resolves a persisted configured storage alias through the visible Kingdom line`() =
    runBlocking {
      assertStorageRouteFulfillment(embeddedAlias = true)
    }

  @Test
  fun `runWork still uses the visible Kingdom line when the storage alias is separately configured`() =
    runBlocking {
      assertStorageRouteFulfillment(embeddedAlias = true, aliasConfigured = true)
    }

  @Test
  fun `runWork fulfills cutover work using the selected storage alias and visible CMMS line`() =
    runBlocking {
      assertStorageRouteFulfillment(embeddedAlias = true, cutover = true, useWorkItemAlias = true)
    }

  @Test
  fun `runWork fulfills cutover work from the replacement when versions match`() = runBlocking {
    val replacementId = "replacement"
    assertStorageRouteFulfillment(
      embeddedAlias = true,
      cutover = true,
      storageId = replacementId,
      useWorkItemAlias = true,
      cmmsModelLine = "modelProviders/provider/modelSuites/suite/modelLines/$replacementId",
    )
  }

  @Test
  fun `cutover storage alias without a mapping fails before impression reads`() = runBlocking {
    val failure =
      assertFailsWith<Exception> {
        assertStorageRouteFulfillment(
          embeddedAlias = true,
          cutover = true,
          useWorkItemAlias = false,
        )
      }

    assertThat(Status.fromThrowable(failure).code).isEqualTo(Status.Code.NOT_FOUND)
    verifyBlocking(modelLinesServiceMock) {
      getModelLine(
        getModelLineRequest {
          name = "modelProviders/provider/modelSuites/suite/modelLines/legacy-storage"
        }
      )
    }
    verifyBlocking(impressionMetadataServiceMock, never()) { listImpressionMetadata(any()) }
    verifyBlocking(requisitionsServiceMock, never()) { fulfillDirectRequisition(any()) }
  }

  private suspend fun assertStorageRouteFulfillment(
    embeddedAlias: Boolean,
    aliasConfigured: Boolean = false,
    cutover: Boolean = false,
    storageId: String = "legacy-storage",
    cmmsModelLine: String = "some-model-line",
    useWorkItemAlias: Boolean = false,
  ) {
    val mappedModelLine =
      if (cutover) "modelProviders/provider/modelSuites/suite/modelLines/$storageId"
      else "mapped-model-line"
    whenever(modelLinesServiceMock.getModelLine(any())).thenAnswer { invocation ->
      val requestedLine = invocation.getArgument<GetModelLineRequest>(0).name
      if (cutover && requestedLine != "some-model-line" && requestedLine != cmmsModelLine) {
        throw Status.NOT_FOUND.asRuntimeException()
      }
      modelLine {
        name = requestedLine
        eventTemplateVersion = if (!cutover && requestedLine == mappedModelLine) 2 else 1
      }
    }
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList =
      createImpressionMetadataList(dates, EVENT_GROUP_NAME, mappedModelLine)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
      modelLine = mappedModelLine,
    )
    val markerStorage = mock<SelectedStorageClient>()
    if (cutover) {
      for (date in dates) {
        val prefix = "history/model-line/$storageId/$date/"
        whenever(markerStorage.listBlobs(prefix))
          .thenReturn(
            flow {
              emit(
                mock {
                  on { blobKey }.thenReturn("${prefix}done")
                  on { metadata }.thenReturn(mapOf("synced-by" to "data-availability-sync"))
                }
              )
            }
          )
      }
    }
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        modelLineDataSources =
          if (cutover) {
            mapOf(mappedModelLine to ModelLineDataSource("file:///bucket/history", null, null))
          } else {
            emptyMap()
          },
        modelLineStorageClientFactory = { markerStorage },
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions =
      loadGroupedRequisitions(requisitionsTmpPath).copy {
        if (embeddedAlias) {
          selectedModelLine = mappedModelLine
        }
        if (cutover) {
          requireModelLineFinalization = true
          reportInterval = interval {
            startTime = TIME_RANGE.start.toProtoTime()
            endTime = TIME_RANGE.endExclusive.toProtoTime()
          }
        }
      }

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        modelLinesStub = modelLinesStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap =
          buildMap {
            put(
              "some-model-line",
              if (cutover) MODEL_LINE_INFO else MODEL_LINE_INFO.copy(localAlias = mappedModelLine),
            )
            if (aliasConfigured || cutover) {
              put(mappedModelLine, MODEL_LINE_INFO)
            }
          },
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap =
          if (useWorkItemAlias) {
            mapOf(
              "some-model-line" to
                "modelProviders/provider/modelSuites/suite/modelLines/legacy-storage"
            )
          } else {
            emptyMap()
          },
      )

    resultsFulfiller.fulfillRequisitions()
    verifyBlocking(modelLinesServiceMock) {
      getModelLine(getModelLineRequest { name = "some-model-line" })
    }
    val queriesToSelected = if (cutover && cmmsModelLine == mappedModelLine) 1 else 0
    verifyBlocking(modelLinesServiceMock, times(queriesToSelected)) {
      getModelLine(getModelLineRequest { name = mappedModelLine })
    }
    if (cutover) {
      verifyBlocking(modelLinesServiceMock, times(1 + queriesToSelected)) { getModelLine(any()) }
    }

    val request: ListImpressionMetadataRequest =
      verifyAndCapture(
        impressionMetadataServiceMock,
        ImpressionMetadataServiceCoroutineImplBase::listImpressionMetadata,
      )
    assertThat(request.filter.modelLine).isEqualTo(mappedModelLine)
    if (cutover) {
      verifyBlocking(requisitionsServiceMock) { fulfillDirectRequisition(any()) }
    }
  }

  @Test
  fun `runWork processes direct impression requisition successfully`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      } +
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        } +
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_IMPRESSION_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = NoNoiserSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    val request: FulfillDirectRequisitionRequest =
      verifyAndCapture(
        requisitionsServiceMock,
        RequisitionsCoroutineImplBase::fulfillDirectRequisition,
      )
    val result: Measurement.Result = decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()
    val expectedImpressions: Long =
      computeExpectedImpressions(impressions, IMPRESSION_MEASUREMENT_SPEC, 10)

    assertThat(result.impression.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
    assertTrue(result.impression.hasDeterministicCount())

    assertThat(result).impressionValue().isEqualTo(expectedImpressions)

    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork processes direct impression requisition successfully with overrideMaxFrequency`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        } +
          List(130) {
            LABELED_IMPRESSION.copy {
              vid = it.toLong() + 1
              eventTime = TIME_RANGE.start.toProtoTime()
            }
          } +
          List(130) {
            LABELED_IMPRESSION.copy {
              vid = it.toLong() + 1
              eventTime = TIME_RANGE.start.toProtoTime()
            }
          }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      // Set up KMS
      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(DIRECT_IMPRESSION_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = 2,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      // Load grouped requisitions from storage
      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val request: FulfillDirectRequisitionRequest =
        verifyAndCapture(
          requisitionsServiceMock,
          RequisitionsCoroutineImplBase::fulfillDirectRequisition,
        )
      val result: Measurement.Result =
        decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()
      val expectedImpressions: Long =
        computeExpectedImpressions(impressions, IMPRESSION_MEASUREMENT_SPEC, 10)
      val overrideExpectedImpressions: Long =
        computeExpectedImpressions(impressions, IMPRESSION_MEASUREMENT_SPEC, 2)

      assertThat(result.impression.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.impression.hasDeterministicCount())

      assertThat(result).impressionValue().isEqualTo(overrideExpectedImpressions)
      assertThat(overrideExpectedImpressions).isNotEqualTo(expectedImpressions)
      assertThat(result.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(2)

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork processes direct impression requisition successfully with higher overrideMaxFrequency`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        } +
          List(130) {
            LABELED_IMPRESSION.copy {
              vid = it.toLong() + 1
              eventTime = TIME_RANGE.start.toProtoTime()
            }
          } +
          List(130) {
            LABELED_IMPRESSION.copy {
              vid = it.toLong() + 1
              eventTime = TIME_RANGE.start.toProtoTime()
            }
          } +
          List(130) {
            LABELED_IMPRESSION.copy {
              vid = it.toLong() + 1
              eventTime = TIME_RANGE.start.toProtoTime()
            }
          }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      // Set up KMS
      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(CAPPED_DIRECT_IMPRESSION_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = 3,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      // Load grouped requisitions from storage
      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val request: FulfillDirectRequisitionRequest =
        verifyAndCapture(
          requisitionsServiceMock,
          RequisitionsCoroutineImplBase::fulfillDirectRequisition,
        )
      val result: Measurement.Result =
        decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()
      val expectedImpressions: Long =
        computeExpectedImpressions(impressions, CAPPED_IMPRESSION_MEASUREMENT_SPEC, 2)
      val overrideExpectedImpressions: Long =
        computeExpectedImpressions(impressions, CAPPED_IMPRESSION_MEASUREMENT_SPEC, 3)

      assertThat(result.impression.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.impression.hasDeterministicCount())

      assertThat(result).impressionValue().isEqualTo(overrideExpectedImpressions)
      assertThat(overrideExpectedImpressions).isNotEqualTo(expectedImpressions)
      assertThat(result.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(3)

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork processes direct impression requisition with uncapped frequency when overrideMaxFrequency is -1`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      // Create 130 VIDs, each appearing 150 times (19500 total impressions)
      // This tests with data larger than MAX_BYTE_SIZE
      // When uncapped (-1), we should get the raw total: 19500
      val impressions =
        List(150) {
            List(130) {
              LABELED_IMPRESSION.copy {
                vid = it.toLong() + 1
                eventTime = TIME_RANGE.start.toProtoTime()
              }
            }
          }
          .flatten()

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      // Set up KMS
      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(DIRECT_IMPRESSION_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = -1, // Uncapped
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      // Load grouped requisitions from storage
      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val request: FulfillDirectRequisitionRequest =
        verifyAndCapture(
          requisitionsServiceMock,
          RequisitionsCoroutineImplBase::fulfillDirectRequisition,
        )
      val result: Measurement.Result =
        decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()

      // With uncapped impressions (-1), we expect the total impression count (19500)
      // not the capped value (260 if max_freq=2, or 1300 if max_freq=10)
      val expectedUncappedImpressions = 19500L
      val cappedAtTwo = computeExpectedImpressions(impressions, IMPRESSION_MEASUREMENT_SPEC, 2)

      assertThat(result.impression.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.impression.hasDeterministicCount())

      // The uncapped value should be used
      assertThat(result).impressionValue().isEqualTo(expectedUncappedImpressions)
      // Verify it's different from what we'd get with capping
      assertThat(expectedUncappedImpressions).isNotEqualTo(cappedAtTwo)
      // The effective max frequency should be from the measurement spec
      assertThat(result.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(10)

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `dynamic capping searches the raw distribution, not the MeasurementSpec cap`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    // 130 VIDs at frequency 150 each, against a MeasurementSpec capping at 2. Capping the vector
    // before the clip search would leave every VID at 2, so no clip could return more than
    // 130 * 2 impressions however the search chose.
    val impressions =
      List(150) {
          List(130) {
            LABELED_IMPRESSION.copy {
              vid = it.toLong() + 1
              eventTime = TIME_RANGE.start.toProtoTime()
            }
          }
        }
        .flatten()

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(
        listImpressionMetadataResponse {
          impressionMetadata += createImpressionMetadataList(dates, EVENT_GROUP_NAME)
        }
      )
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DYNAMIC_DIRECT_IMPRESSION_REQUISITION),
    )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = DeterministicTruncatedLaplaceNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        impressionCapMode = ImpressionCapMode.DYNAMIC,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath),
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider =
          ImpressionDataSourceProvider(
            impressionMetadataStub = impressionMetadataStub,
            dataProvider = "dataProviders/123",
            impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
          ),
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    val request: FulfillDirectRequisitionRequest =
      verifyAndCapture(
        requisitionsServiceMock,
        RequisitionsCoroutineImplBase::fulfillDirectRequisition,
      )
    val result: Measurement.Result = decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()

    // A vector capped at the MeasurementSpec's 2 holds every VID at 2, so its cumulative histogram
    // has two bars and no clip the search picked could sum past 130 * 2, give or take the bar
    // noise. Uncapped, every VID saturates at Byte.MAX_VALUE and the sum is 130 * the chosen clip.
    assertThat(result).impressionValue().isGreaterThan(130L * 10)
    assertTrue(result.impression.hasCustomDirectMethodology())
  }

  @Test
  fun `runWork skips already fulfilled requisitions`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.FULFILLED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }

    verifyBlocking(requisitionMetadataServiceMock, times(0)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    val spans = collectSpans()
    val preflightSpan =
      spans.single { it.name == "edp_aggregator.results_fulfiller.preflight_requisition" }
    assertThat(preflightSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(preflightSpan.attributes.get(ReportTraceAttributes.REQUISITION_STATE))
      .isEqualTo(Requisition.State.FULFILLED.name)
    assertThat(preflightSpan.attributes.get(ReportTraceAttributes.OUTCOME))
      .isEqualTo("already_completed")
    assertThat(spans.map { it.name })
      .doesNotContain("edp_aggregator.results_fulfiller.requisition_no_op")
    val groupSpan = spans.single { it.name == "results_fulfiller.process_group" }
    assertThat(groupSpan.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE)).isNull()
    assertThat(collectMetrics().map { it.name }).containsNoneIn(FULFILMENT_OUTCOME_METRICS)
  }

  @Test
  fun `runWork nacks blob with no metadata for retry and counts it`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()
    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    // Orphan blob: the RequisitionFetcher wrote the grouped-requisitions blob but has not (yet)
    // created any RequisitionMetadata for it. ResultsFulfiller must throw to nack for retry.
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(listRequisitionMetadataResponse {})

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    // Empty metadata is treated as transient: throw so the work item nacks and retries once the
    // fetcher's metadata write commits, rather than acking and abandoning fulfillable requisitions.
    assertFailsWith<IllegalStateException> { resultsFulfiller.fulfillRequisitions() }

    // Nothing fulfilled or processed while metadata is absent.
    verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }
    verifyBlocking(requisitionMetadataServiceMock, times(0)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(0)) { fulfillRequisitionMetadata(any()) }

    // The retry is counted, tagged with the blob's group id.
    val metricsByName = collectMetrics().associateBy { it.name }
    val retryPoints =
      metricsByName.getValue("edpa.results_fulfiller.empty_metadata_retries").longSumData.points
    assertThat(retryPoints).hasSize(1)
    val retryPoint = retryPoints.single()
    assertThat(retryPoint.value).isEqualTo(1)
    val groupIdKey = AttributeKey.stringKey("edpa.results_fulfiller.group_id")
    assertThat(retryPoint.attributes.get(groupIdKey)).isEqualTo(groupedRequisitions.groupId)
    val failureSpan =
      collectSpans().single { it.name == "edp_aggregator.results_fulfiller.shared_failure" }
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.GROUP_ID))
      .isEqualTo(groupedRequisitions.groupId)
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("results_fulfillment")
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .isEqualTo("IllegalStateException")
  }

  @Test
  fun `runWork skips withdrawn requisitions`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.WITHDRAWN })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }

    verifyBlocking(requisitionMetadataServiceMock, times(0)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      markWithdrawnRequisitionMetadata(any())
    }
  }

  @Test
  fun `runWork refuses requisitions mark refused`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.REFUSED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }

    verifyBlocking(requisitionMetadataServiceMock, times(0)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { refuseRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork refuses requisitions in an invalid state`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.STATE_UNSPECIFIED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )
    assertFailsWith<IllegalStateException> { resultsFulfiller.fulfillRequisitions() }

    verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }

    verifyBlocking(requisitionMetadataServiceMock, times(0)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(0)) { refuseRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork refuses HMSS requisition and updates metadata store when multi-party noise validation fails`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
      whenever(requisitionsServiceMock.refuseRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.REFUSED })
      whenever(requisitionMetadataServiceMock.refuseRequisitionMetadata(any()))
        .thenReturn(requisitionMetadata {})

      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(HMSS_NO_NOISE_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap =
            mapOf(
              DUCHY_ONE_NAME to requisitionFulfillmentStub,
              DUCHY_TWO_NAME to requisitionFulfillmentStub,
            ),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms =
            setOf(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { refuseRequisitionMetadata(any()) }
      verifyBlocking(requisitionsServiceMock, times(1)) { refuseRequisition(any()) }

      val spans = collectSpans()
      val requisitionSpan = spans.first { it.name == "requisition_fulfillment" }
      assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("refused")
      assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.ERROR_TYPE))
        .isEqualTo("RequisitionRefusalException.Default")
      val processingSpan = spans.first { it.name == "requisition_processing" }
      assertThat(processingSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
        .isEqualTo(REQUISITION_NAME)
      assertThat(processingSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("refused")
      assertThat(processingSpan.attributes.get(ReportTraceAttributes.REFUSAL_ORIGIN))
        .isEqualTo(ReportTraceAttributes.RESULTS_FULFILLER_REFUSAL_ORIGIN)
      val refusalSpan =
        spans.first { it.name == "edp_aggregator.results_fulfiller.refuse_requisition" }
      assertThat(refusalSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
        .isEqualTo(REQUISITION_NAME)
      assertThat(refusalSpan.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
        .isEqualTo("requisition_refusal")
      assertThat(refusalSpan.attributes.get(ReportTraceAttributes.REFUSAL_ORIGIN))
        .isEqualTo(ReportTraceAttributes.RESULTS_FULFILLER_REFUSAL_ORIGIN)
      assertThat(refusalSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("refused")
    }

  @Test
  fun `runWork traces failed Kingdom refusal for TrusTee requisition`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
    whenever(requisitionsServiceMock.refuseRequisition(any()))
      .thenThrow(Status.UNAVAILABLE.withDescription("SYNTHETIC_PRIVATE_VALUE").asRuntimeException())
    whenever(requisitionMetadataServiceMock.refuseRequisitionMetadata(any()))
      .thenReturn(requisitionMetadata {})

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(TRUSTEE_NO_NOISE_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = NoNoiserSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms =
          setOf(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    verifyBlocking(requisitionsServiceMock, times(0)) { fulfillDirectRequisition(any()) }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { refuseRequisitionMetadata(any()) }
    verifyBlocking(requisitionsServiceMock, times(1)) { refuseRequisition(any()) }
    val refusalSpan =
      collectSpans().single { it.name == "edp_aggregator.results_fulfiller.refuse_requisition" }
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("requisition_refusal")
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.REFUSAL_ORIGIN))
      .isEqualTo(ReportTraceAttributes.RESULTS_FULFILLER_REFUSAL_ORIGIN)
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .isEqualTo("StatusException")
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.ERROR_CODE))
      .isEqualTo("grpc.UNAVAILABLE")
    assertThat(refusalSpan.toString()).doesNotContain("SYNTHETIC_PRIVATE_VALUE")
  }

  @Test
  fun `refusal boundaries stay safe with measurement value logging disabled`() = runBlocking {
    assertSafeRefusal(logMeasurementValues = false)
  }

  @Test
  fun `refusal boundaries stay safe with measurement value logging enabled`() = runBlocking {
    assertSafeRefusal(logMeasurementValues = true)
  }

  private suspend fun assertSafeRefusal(logMeasurementValues: Boolean) {
    val metadataName =
      REQUISITION_NAME.substringBefore("/requisitions/") + "/requisitionMetadata/refusal-test"
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            name = metadataName
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
    whenever(requisitionsServiceMock.refuseRequisition(any())).thenReturn(requisition {})
    whenever(requisitionMetadataServiceMock.refuseRequisitionMetadata(any()))
      .thenReturn(requisitionMetadata {})
    whenever(requisitionMetadataServiceMock.startProcessingRequisitionMetadata(any()))
      .thenReturn(
        requisitionMetadata {
          name = metadataName
          state = RequisitionMetadata.State.PROCESSING
          cmmsRequisition = REQUISITION_NAME
          cmmsCreateTime = timestamp { seconds = 12345 }
          groupId = "an-existing-group-id"
          report = "report-name"
          etag = "processing"
        }
      )

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )
    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val cause =
      IOException("SYNTHETIC_PRIVATE_CAUSE").apply {
        stackTrace =
          arrayOf(StackTraceElement("org.wfanet.fixture.Cause", "read", "CauseFixture.kt", 41))
      }
    val failure =
      RequisitionRefusalException.Default(
          Requisition.Refusal.Justification.UNFULFILLABLE,
          "SYNTHETIC_PRIVATE_VALUE",
          cause,
        )
        .apply {
          stackTrace =
            arrayOf(
              StackTraceElement("org.wfanet.fixture.Refusal", "refuse", "RefusalFixture.kt", 27)
            )
          addSuppressed(
            IllegalArgumentException("SYNTHETIC_PRIVATE_SUPPRESSED").apply {
              stackTrace =
                arrayOf(
                  StackTraceElement(
                    "org.wfanet.fixture.Suppressed",
                    "close",
                    "SuppressedFixture.kt",
                    63,
                  )
                )
            }
          )
        }
    val fulfillmentClient = mock<RequisitionsCoroutineStub>()
    whenever(fulfillmentClient.getRequisition(any(), any<io.grpc.Metadata>()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
    whenever(fulfillmentClient.fulfillDirectRequisition(any(), any<io.grpc.Metadata>()))
      .thenAnswer { throw failure }
    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = fulfillmentClient,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig = null,
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = logMeasurementValues,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    val output = java.util.concurrent.CopyOnWriteArrayList<String>()
    val handler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          output += java.util.logging.SimpleFormatter().format(record)
        }

        override fun flush() {}

        override fun close() {}
      }
    val logger = Logger.getLogger("")
    logger.addHandler(handler)
    try {
      resultsFulfiller.fulfillRequisitions()
    } finally {
      logger.removeHandler(handler)
    }
    val metadataRequest =
      argumentCaptor<
        org.wfanet.measurement.edpaggregator.v1alpha.RefuseRequisitionMetadataRequest
      >()
    verifyBlocking(requisitionMetadataServiceMock) {
      refuseRequisitionMetadata(metadataRequest.capture())
    }
    assertThat(metadataRequest.firstValue.name).isEqualTo(metadataName)
    val kingdomRequest =
      argumentCaptor<org.wfanet.measurement.api.v2alpha.RefuseRequisitionRequest>()
    verifyBlocking(requisitionsServiceMock) { refuseRequisition(kingdomRequest.capture()) }
    for (description in
      listOf(
        metadataRequest.firstValue.refusalMessage,
        kingdomRequest.firstValue.refusal.message,
      )) {
      assertThat(description).contains("justification=UNFULFILLABLE")
      assertThat(description).contains("category=REQUISITION_REFUSAL")
      assertThat(description).contains("code=FULFILLMENT_FAILED")
      for (privateText in
        listOf(
          "SYNTHETIC_PRIVATE_VALUE",
          "SYNTHETIC_PRIVATE_CAUSE",
          "SYNTHETIC_PRIVATE_SUPPRESSED",
          "RequisitionRefusalException",
          "IOException",
          "IllegalArgumentException",
          "RefusalFixture.kt",
          "CauseFixture.kt",
          "SuppressedFixture.kt",
          "; at ",
          "org.wfanet",
        )) assertThat(description).doesNotContain(privateText)
    }
    assertThat(metadataRequest.firstValue.refusalMessage)
      .isEqualTo(kingdomRequest.firstValue.refusal.message)
    assertThat(kingdomRequest.firstValue.refusal.justification).isEqualTo(failure.justification)
    val formattedLogs = output.joinToString("\n")
    assertThat(formattedLogs).contains(failure.javaClass.name)
    assertThat(formattedLogs).contains("java.io.IOException")
    assertThat(formattedLogs).contains("java.lang.IllegalArgumentException")
    assertThat(formattedLogs).contains("RefusalFixture.kt:27")
    assertThat(formattedLogs).contains("CauseFixture.kt:41")
    assertThat(formattedLogs).contains("SuppressedFixture.kt:63")
    assertThat(formattedLogs).contains(REQUISITION_NAME)
    assertThat(formattedLogs).contains("justification=UNFULFILLABLE")
    assertThat(formattedLogs).contains("category=REQUISITION_REFUSAL")
    assertThat(formattedLogs).contains("code=FULFILLMENT_FAILED")
    // The real direct fulfiller proves logMeasurementValues is wired, independent of refusal
    // sanitization.
    assertThat(formattedLogs.contains("Direct MeasurementResult:")).isEqualTo(logMeasurementValues)
    val spans = collectSpans()
    val refusalSpan = spans.single { it.name == "requisition_fulfillment" }
    assertThat(refusalSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(
        refusalSpan.attributes.get(
          io.opentelemetry.api.common.AttributeKey.stringKey("xmm.refusal.justification")
        )
      )
      .isEqualTo("UNFULFILLABLE")
    assertThat(
        refusalSpan.attributes.get(
          io.opentelemetry.api.common.AttributeKey.stringKey("xmm.refusal.category")
        )
      )
      .isEqualTo("REQUISITION_REFUSAL")
    assertThat(
        refusalSpan.attributes.get(
          io.opentelemetry.api.common.AttributeKey.stringKey("xmm.refusal.code")
        )
      )
      .isEqualTo("FULFILLMENT_FAILED")
    val exceptionEvent = refusalSpan.events.single { it.name == "exception" }
    val exceptionEvidence = exceptionEvent.attributes.asMap().toString()
    assertThat(exceptionEvidence).contains(failure.javaClass.name)
    assertThat(exceptionEvidence).contains("IOException")
    assertThat(exceptionEvidence).contains("CauseFixture.kt:41")
    assertThat(exceptionEvidence).contains("RefusalFixture.kt:27")
    assertThat(exceptionEvidence).contains("java.lang.IllegalArgumentException")
    assertThat(exceptionEvidence).contains("SuppressedFixture.kt:63")
    val internalSpans =
      spans.joinToString { span ->
        span.toString() + span.events.joinToString { it.attributes.asMap().toString() }
      }
    assertThat(internalSpans).contains("IOException")
    assertThat(internalSpans).contains("CauseFixture.kt")
    assertThat(internalSpans).contains(REQUISITION_NAME)
    assertThat(internalSpans).contains("FULFILLMENT_FAILED")
    for (privateText in
      listOf(
        "SYNTHETIC_PRIVATE_VALUE",
        "SYNTHETIC_PRIVATE_CAUSE",
        "SYNTHETIC_PRIVATE_SUPPRESSED",
      )) {
      assertThat(formattedLogs).doesNotContain(privateText)
      assertThat(internalSpans).doesNotContain(privateText)
    }
    verifyBlocking(fulfillmentClient) { fulfillDirectRequisition(any(), any<io.grpc.Metadata>()) }
    verifyBlocking(requisitionMetadataServiceMock) { startProcessingRequisitionMetadata(any()) }
    verifyBlocking(requisitionMetadataServiceMock, times(0)) { fulfillRequisitionMetadata(any()) }
    assertThat(failure.message).isEqualTo("SYNTHETIC_PRIVATE_VALUE")
  }

  @Test
  fun `runWork fulfills HMSS no-noise requisition when multi-party config is empty`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(HMSS_NO_NOISE_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap =
            mapOf(
              DUCHY_ONE_NAME to requisitionFulfillmentStub,
              DUCHY_TWO_NAME to requisitionFulfillmentStub,
            ),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
      verifyBlocking(requisitionMetadataServiceMock, times(0)) { refuseRequisitionMetadata(any()) }
      verifyBlocking(requisitionsServiceMock, times(0)) { refuseRequisition(any()) }
    }

  @Test
  fun `runWork fulfills TrusTee no-noise requisition when multi-party config is empty`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(TRUSTEE_NO_NOISE_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
      verifyBlocking(requisitionMetadataServiceMock, times(0)) { refuseRequisitionMetadata(any()) }
      verifyBlocking(requisitionsServiceMock, times(0)) { refuseRequisition(any()) }
    }

  fun `runWork processes direct requisition successfully with no noise and k-anonymity`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )

      // Set up KMS
      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(DIRECT_RNF_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = ResultMinimumThresholds(100, 100),
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      // Load grouped requisitions from storage
      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val request: FulfillDirectRequisitionRequest =
        verifyAndCapture(
          requisitionsServiceMock,
          RequisitionsCoroutineImplBase::fulfillDirectRequisition,
        )
      val result: Measurement.Result =
        decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()
      val expectedReach: Long = computeExpectedReach(impressions, RNF_MEASUREMENT_SPEC)
      val expectedFrequencyDistribution: Map<Long, Double> =
        computeExpectedFrequencyDistribution(impressions, RNF_MEASUREMENT_SPEC)

      assertThat(result.reach.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.reach.hasDeterministicCountDistinct())
      assertThat(result.frequency.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.frequency.hasDeterministicDistribution())

      assertThat(result).reachValue().isEqualTo(expectedReach)
      assertThat(expectedReach).isGreaterThan(0)

      assertThat(result).frequencyDistribution().isEqualTo(expectedFrequencyDistribution)

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork processes direct requisition with 0 result for insufficient k-anonymity`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
      val impressions =
        List(130) {
          LABELED_IMPRESSION.copy {
            vid = it.toLong() + 1
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }

      val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()

      val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )

      // Set up KMS
      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(DIRECT_RNF_REQUISITION),
      )
      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = ResultMinimumThresholds(100, 1000),
          // Multi-party suppression opt-out does not apply to Direct results.
          disableMultiPartyFrequencyVectorSuppression = true,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      // Load grouped requisitions from storage
      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val request: FulfillDirectRequisitionRequest =
        verifyAndCapture(
          requisitionsServiceMock,
          RequisitionsCoroutineImplBase::fulfillDirectRequisition,
        )
      val result: Measurement.Result =
        decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()

      assertThat(result.reach.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.reach.hasDeterministicCountDistinct())
      assertThat(result.frequency.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
      assertTrue(result.frequency.hasDeterministicDistribution())

      assertThat(result).reachValue().isEqualTo(0)

      result.frequency.relativeFrequencyDistribution.values.forEach {
        assertThat(it).isEqualTo(0.0)
      }

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `fulfillRequisitions emits telemetry`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      listOf(
        LABELED_IMPRESSION.copy {
          vid = 42
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      )

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()
    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "telemetry-prefix"
            blobTypeUrl = "telemetry-blob-type-url"
            groupId = "telemetry-group-id"
            report = "some-report"
          }
        }
      )

    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "telemetry"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))

    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(DIRECT_RNF_REQUISITION),
    )

    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = EDP_NAME,
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)

    val testMetrics = ResultsFulfillerMetrics(openTelemetry.getMeter("test"))

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = testMetrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }

    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      startProcessingRequisitionMetadata(any())
    }

    val metricsByName = collectMetrics().associateBy { it.name }

    val providerKey = AttributeKey.stringKey("edpa.data_provider_name")
    val processedPoint =
      metricsByName
        .getValue("edpa.results_fulfiller.requisitions_processed")
        .longSumData
        .points
        .single()
    assertThat(processedPoint.value).isEqualTo(1)
    val statusKey = AttributeKey.stringKey("edpa.results_fulfiller.status")
    assertThat(processedPoint.attributes).isEqualTo(Attributes.of(statusKey, "success"))

    val providerProcessedPoint =
      metricsByName
        .getValue("edpa.results_fulfiller.requisitions_processed_by_provider")
        .longSumData
        .points
        .single()
    assertThat(providerProcessedPoint.value).isEqualTo(processedPoint.value)
    assertThat(providerProcessedPoint.attributes)
      .isEqualTo(Attributes.of(statusKey, "success", providerKey, EDP_NAME))

    val legacyBounds =
      listOf(0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1_000, 2_500, 5_000, 7_500, 10_000)
        .map(Int::toDouble)
    for (metric in listOf("requisition_fulfillment_latency", "report_fulfillment_latency")) {
      val legacyPoint =
        metricsByName.getValue("edpa.results_fulfiller.$metric").histogramData.points.single()
      val providerPoint =
        metricsByName
          .getValue("edpa.results_fulfiller.${metric}_by_provider")
          .histogramData
          .points
          .single()

      assertThat(legacyPoint.count).isEqualTo(1)
      assertThat(legacyPoint.attributes).isEqualTo(Attributes.empty())
      assertThat(legacyPoint.boundaries).containsExactlyElementsIn(legacyBounds).inOrder()
      assertThat(providerPoint.count).isEqualTo(legacyPoint.count)
      assertThat(providerPoint.sum).isEqualTo(legacyPoint.sum)
      assertThat(providerPoint.attributes).isEqualTo(Attributes.of(providerKey, EDP_NAME))
      // The 3-hour threshold needs a finite bucket above it for histogram_quantile.
      assertThat(providerPoint.boundaries).contains(10_800.0)
      assertThat(providerPoint.boundaries.last()).isGreaterThan(10_800.0)
    }

    val frequencyVector =
      metricsByName
        .getValue("edpa.results_fulfiller.frequency_vector_duration")
        .histogramData
        .points
    assertThat(frequencyVector).isNotEmpty()
    assertThat(frequencyVector.single().sum).isGreaterThan(0.0)

    val sendDuration =
      metricsByName.getValue("edpa.results_fulfiller.send_duration").histogramData.points
    assertThat(sendDuration).isNotEmpty()
    assertThat(sendDuration.single().sum).isGreaterThan(0.0)

    val networkDurations =
      metricsByName.getValue("edpa.results_fulfiller.network_tasks_duration").histogramData.points
    assertThat(networkDurations).isNotEmpty()
    assertThat(networkDurations.sumOf { it.count }).isAtLeast(2)

    val spans = collectSpans()
    val reportSpan = spans.first { it.name == "report_fulfillment" }
    assertThat(reportSpan.attributes.get(ReportTraceAttributes.REPORT_NAME))
      .isEqualTo("some-report")
    assertThat(reportSpan.attributes.get(ReportTraceAttributes.GROUP_ID))
      .isEqualTo(groupedRequisitions.groupId)
    assertThat(reportSpan.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
      .isEqualTo("measurementConsumers/mc/basicReports/telemetry-basic-report")
    val completion = reportSpan.events.first { it.name == "requisitions_fulfillment_finished" }
    assertThat(
        completion.attributes.get(AttributeKey.stringKey("edpa.results_fulfiller.model_line"))
      )
      .isEqualTo("some-model-line")
    val reportFinishedEvent = reportSpan.events.first { it.name == "report_processing_finished" }
    val reportIdAttr = AttributeKey.stringKey("edpa.results_fulfiller.report_id")
    val groupIdAttr = AttributeKey.stringKey("edpa.results_fulfiller.group_id")
    val statusAttr = AttributeKey.stringKey("edpa.results_fulfiller.status")
    assertThat(reportFinishedEvent.attributes.get(reportIdAttr)).isEqualTo("some-report")
    val expectedGroupId = groupedRequisitions.groupId
    assertThat(reportFinishedEvent.attributes.get(groupIdAttr)).isEqualTo(expectedGroupId)
    assertThat(reportFinishedEvent.attributes.get(statusAttr)).isEqualTo("success")
    assertThat(reportSpan.status.statusCode).isEqualTo(StatusCode.UNSET)

    val requisitionSpan = spans.first { it.name == "requisition_fulfillment" }
    assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.REPORT_NAME))
      .isEqualTo("some-report")
    assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.GROUP_ID))
      .isEqualTo(groupedRequisitions.groupId)
    assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
      .isEqualTo("measurementConsumers/mc/basicReports/telemetry-basic-report")
    assertThat(requisitionSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("succeeded")
    val requisitionFinishedEvent =
      requisitionSpan.events.first { it.name == "requisition_processing_finished" }
    val requisitionAttr = AttributeKey.stringKey("edpa.results_fulfiller.cmms_requisition")
    assertThat(requisitionFinishedEvent.attributes.get(requisitionAttr)).isEqualTo(REQUISITION_NAME)
    assertThat(requisitionFinishedEvent.attributes.get(reportIdAttr)).isEqualTo("some-report")
    assertThat(requisitionFinishedEvent.attributes.get(statusAttr)).isEqualTo("success")
    assertThat(requisitionSpan.status.statusCode).isEqualTo(StatusCode.UNSET)

    val processingSpan = spans.first { it.name == "requisition_processing" }
    assertThat(processingSpan.attributes.get(ReportTraceAttributes.REQUISITION_NAME))
      .isEqualTo(REQUISITION_NAME)
    assertThat(processingSpan.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("succeeded")
  }

  @Test
  fun `runWork processes HM Shuffle requisitions successfully`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()
    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(MULTI_PARTY_REQUISITION),
    )

    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap =
          mapOf(
            DUCHY_ONE_NAME to requisitionFulfillmentStub,
            DUCHY_TWO_NAME to requisitionFulfillmentStub,
          ),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)
    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    val fulfilledRequisitions =
      requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
    assertThat(fulfilledRequisitions).hasSize(2)
    ProtoTruth.assertThat(fulfilledRequisitions[0])
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        fulfillRequisitionRequest {
          header =
            FulfillRequisitionRequestKt.header {
              name = MULTI_PARTY_REQUISITION.name
              nonce = REQUISITION_SPEC.nonce
            }
        }
      )
    assertThat(fulfilledRequisitions[0].header.honestMajorityShareShuffle.dataProviderCertificate)
      .isEqualTo(DATA_PROVIDER_CERTIFICATE_NAME)
    assertThat(fulfilledRequisitions[1].bodyChunk.data).isNotEmpty()
    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
  }

  @Test
  fun `runWork does not suppress TrusTee frequency vector when disabled`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      List(130) {
        LABELED_IMPRESSION.copy {
          vid = it.toLong() + 1
          eventTime = TIME_RANGE.start.toProtoTime()
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()
    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    // Set up KMS
    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(TRUSTEE_REQUISITION),
    )

    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        // These thresholds would suppress the contribution if multi-party suppression were
        // enabled, even though downstream noise is much greater than the configured thresholds.
        resultMinimumThresholds = ResultMinimumThresholds(minImpressions = 1000, minUsers = 1000),
        disableMultiPartyFrequencyVectorSuppression = true,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    // Load grouped requisitions from storage
    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)
    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    val fulfilledRequisitions =
      requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
    assertThat(fulfilledRequisitions).hasSize(2)
    ProtoTruth.assertThat(fulfilledRequisitions[0])
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        fulfillRequisitionRequest {
          header =
            FulfillRequisitionRequestKt.header {
              name = TRUSTEE_REQUISITION.name
              nonce = REQUISITION_SPEC.nonce
            }
        }
      )
    assertThat(fulfilledRequisitions[0].header.hasTrusTee()).isTrue()
    assertThat(fulfilledRequisitions[1].bodyChunk.data).isNotEmpty()
    val frequencies =
      decryptFrequencies(
        TrusTeeFulfillment(requests = fulfilledRequisitions, kmsClient = kmsClient, kekUri = kekUri)
      )
    assertThat(frequencies.count { it > 0 }).isEqualTo(impressions.size)
    verifyBlocking(requisitionMetadataServiceMock, times(1)) {
      startProcessingRequisitionMetadata(any())
    }
    verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
  }

  /** What a TrusTee fulfillment emitted, with the keys needed to read its payload. */
  private data class TrusTeeFulfillment(
    val requests: List<FulfillRequisitionRequest>,
    val kmsClient: FakeKmsClient,
    val kekUri: String,
  )

  /**
   * Runs a TrusTeeV2 requisition through the fulfiller over [vidCounts], which gives each VID the
   * number of impressions it contributes. Defaults to 130 VIDs reached once each.
   */
  private suspend fun fulfillTrusTeeV2Requisition(
    requisition: Requisition,
    resultMinimumThresholds: ResultMinimumThresholds?,
    vidCounts: Map<Long, Int> = (1L..130L).associateWith { 1 },
    trusTeeV2ImpressionCountMode: ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
    trusTeeV2MaxFrequencyPerUser: Int? = null,
    logMeasurementValues: Boolean = false,
    enableTrusTeeV2ClippingMetric: Boolean,
  ): TrusTeeFulfillment {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val requisitionsTmpPath = Files.createTempDirectory(null).toFile()
    val impressions =
      vidCounts.flatMap { (vidValue, count) ->
        List(count) {
          LABELED_IMPRESSION.copy {
            vid = vidValue
            eventTime = TIME_RANGE.start.toProtoTime()
          }
        }
      }

    val dates = FIRST_EVENT_DATE.datesUntil(LAST_EVENT_DATE.plusDays(1)).toList()
    val impressionMetadataList = createImpressionMetadataList(dates, EVENT_GROUP_NAME)

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    createData(
      kmsClient,
      kekUri,
      impressionsTmpPath,
      metadataTmpPath,
      requisitionsTmpPath,
      impressions,
      listOf(requisition),
    )

    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = resultMinimumThresholds,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = trusTeeV2ImpressionCountMode,
        trusTeeV2MaxFrequencyPerUser = trusTeeV2MaxFrequencyPerUser,
        logMeasurementValues = logMeasurementValues,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = enableTrusTeeV2ClippingMetric,
      )

    val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)
    ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )
      .fulfillRequisitions()

    return TrusTeeFulfillment(
      requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests,
      kmsClient,
      kekUri,
    )
  }

  // TODO(world-federation-of-advertisers/cross-media-measurement#4475): Cover TrusTeeV2 in
  //  `InProcessEdpAggregatorLifeOfAReportTest` once the Kingdom issues v2 requisitions and the
  //  duchy accepts them. These cases construct the requisition, so capability negotiation, v2
  //  issuance, fulfillment ingestion and result composition are untested together.
  @Test
  fun `runWork fulfills TrusTeeV2 with no impression count or clipping metric by default`() =
    runBlocking {
      val fulfillment =
        fulfillTrusTeeV2Requisition(
          TRUSTEE_V2_REQUISITION,
          resultMinimumThresholds = null,
          vidCounts = skewedVidCounts,
          logMeasurementValues = true,
          enableTrusTeeV2ClippingMetric = true,
        )
      assertThat(collectMetrics().map { it.name })
        .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")

      assertThat(fulfillment.requests).hasSize(2)
      ProtoTruth.assertThat(fulfillment.requests[0])
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          fulfillRequisitionRequest {
            header = FulfillRequisitionRequestKt.header { name = TRUSTEE_V2_REQUISITION.name }
          }
        )
      val header = fulfillment.requests[0].header
      // A multimeasurement RequisitionSpec carries no nonce.
      assertThat(header.nonce).isEqualTo(0L)
      assertThat(header.hasTrusTeeV2()).isTrue()
      assertThat(header.hasTrusTee()).isFalse()
      assertThat(header.trusTeeV2.trusTee.dataFormat)
        .isEqualTo(FulfillRequisitionRequest.Header.TrusTee.DataFormat.ENCRYPTED_FREQUENCY_VECTOR)
      assertThat(header.trusTeeV2.trusTee.envelopeEncryption.hasEncryptedDek()).isTrue()
      // No impression_counts_params is configured here, so the TEE derives the count itself.
      assertThat(header.trusTeeV2.hasFulfillmentDetails()).isFalse()
      assertThat(header.trusTeeV2.hasEncryptedFulfillmentDetails()).isFalse()
      assertThat(fulfillment.requests[1].bodyChunk.data).isNotEmpty()
      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  /** Unwraps the DEK from the header and decrypts the frequency vector the fulfillment carried. */
  private fun decryptFrequencies(fulfillment: TrusTeeFulfillment): ByteArray {
    val header = fulfillment.requests[0].header
    val trusTee = if (header.hasTrusTeeV2()) header.trusTeeV2.trusTee else header.trusTee
    val encryptedPayload =
      fulfillment.requests
        .filter { it.hasBodyChunk() }
        .map { it.bodyChunk.data }
        .reduce { a, b -> a.concat(b) }
    val dekKeysetHandle =
      KeysetHandle.read(
        BinaryKeysetReader.withInputStream(trusTee.envelopeEncryption.encryptedDek.data.newInput()),
        fulfillment.kmsClient.getAead(fulfillment.kekUri),
      )
    return dekKeysetHandle
      .getPrimitive(StreamingAead::class.java)
      .newDecryptingStream(encryptedPayload.newInput(), byteArrayOf())
      .use { it.readAllBytes() }
  }

  /** Unwraps the DEK from the header and decrypts the `FulfillmentDetails` it carried. */
  private fun decryptFulfillmentDetails(
    fulfillment: TrusTeeFulfillment
  ): FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails {
    val trusTeeV2 = fulfillment.requests[0].header.trusTeeV2
    val encryptedDetails = trusTeeV2.encryptedFulfillmentDetails
    val dekKeysetHandle =
      KeysetHandle.read(
        BinaryKeysetReader.withInputStream(
          trusTeeV2.trusTee.envelopeEncryption.encryptedDek.data.newInput()
        ),
        fulfillment.kmsClient.getAead(fulfillment.kekUri),
      )
    val plaintext =
      dekKeysetHandle
        .getPrimitive(StreamingAead::class.java)
        .newDecryptingStream(
          encryptedDetails.ciphertext.newInput(),
          encryptedDetails.typeUrl.toByteArray(),
        )
        .use { it.readAllBytes() }
    return FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails.parseFrom(plaintext)
  }

  /** VID 1 seen 5 times, VID 2 seen 200 times, VIDs 3 to 130 once each. Totals 333 impressions. */
  private val skewedVidCounts: Map<Long, Int> = buildMap {
    put(1L, 5)
    put(2L, 200)
    for (vid in 3L..130L) {
      put(vid, 1)
    }
  }

  // VIDs 2 and 3 contribute 73 and 1 clipped impressions respectively.
  private val twoClippedVidCounts = skewedVidCounts + (3L to 128)

  @Test
  fun `runWork records clipping at both EDP minimum thresholds for TrusTeeV2`() = runBlocking {
    val fulfillment =
      fulfillTrusTeeV2Requisition(
        TRUSTEE_V2_REQUISITION,
        resultMinimumThresholds = ResultMinimumThresholds(minUsers = 2, minImpressions = 74),
        vidCounts = twoClippedVidCounts,
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNNOISED,
        enableTrusTeeV2ClippingMetric = true,
      )

    val details = decryptFulfillmentDetails(fulfillment)
    assertThat(details.impression.value).isEqualTo(460L)
    assertThat(details.impression.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
    assertThat(details.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(0)
    val clippedImpressions =
      collectMetrics()
        .last { it.name == "edpa.results_fulfiller.frequency_vector_impressions_clipped" }
        .longSumData
        .points
        .single()
        .value
    assertThat(clippedImpressions).isEqualTo(74L)
  }

  @Test
  fun `runWork keeps clipping telemetry off in UNNOISED mode without opt-in`() = runBlocking {
    val fulfillment =
      fulfillTrusTeeV2Requisition(
        TRUSTEE_V2_REQUISITION,
        resultMinimumThresholds = ResultMinimumThresholds(minUsers = 2, minImpressions = 74),
        vidCounts = twoClippedVidCounts,
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNNOISED,
        enableTrusTeeV2ClippingMetric = false,
      )

    assertThat(decryptFulfillmentDetails(fulfillment).impression.value).isEqualTo(460L)
    assertThat(collectMetrics().map { it.name })
      .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")
  }

  @Test
  fun `runWork fulfills TrusTeeV2 without reporting raw clipping when minimum thresholds are absent`() =
    runBlocking {
      val fulfillment =
        fulfillTrusTeeV2Requisition(
          TRUSTEE_V2_REQUISITION,
          resultMinimumThresholds = null,
          vidCounts = twoClippedVidCounts,
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNNOISED,
          enableTrusTeeV2ClippingMetric = true,
        )

      assertThat(decryptFulfillmentDetails(fulfillment).impression.value).isEqualTo(460L)
      assertThat(collectMetrics().map { it.name })
        .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")
    }

  @Test
  fun `runWork omits raw clipping below the EDP minimum users threshold`() = runBlocking {
    fulfillTrusTeeV2Requisition(
      TRUSTEE_V2_REQUISITION,
      resultMinimumThresholds = ResultMinimumThresholds(minUsers = 3, minImpressions = 74),
      vidCounts = twoClippedVidCounts,
      trusTeeV2ImpressionCountMode = ImpressionCountMode.UNNOISED,
      enableTrusTeeV2ClippingMetric = true,
    )

    // The full vector has 130 VIDs, but only two contributed to the clipped value.
    assertThat(collectMetrics().map { it.name })
      .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")
  }

  @Test
  fun `runWork omits raw clipping below the EDP minimum impressions threshold`() = runBlocking {
    fulfillTrusTeeV2Requisition(
      TRUSTEE_V2_REQUISITION,
      resultMinimumThresholds = ResultMinimumThresholds(minUsers = 2, minImpressions = 75),
      vidCounts = twoClippedVidCounts,
      trusTeeV2ImpressionCountMode = ImpressionCountMode.UNNOISED,
      enableTrusTeeV2ClippingMetric = true,
    )

    assertThat(collectMetrics().map { it.name })
      .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")
  }

  @Test
  fun `runWork sends a clipped and noised TrusTeeV2 impression count`() = runBlocking {
    val fulfillment =
      fulfillTrusTeeV2Requisition(
        TRUSTEE_V2_REQUISITION,
        resultMinimumThresholds = ResultMinimumThresholds(minUsers = 1, minImpressions = 73),
        vidCounts = skewedVidCounts,
        trusTeeV2ImpressionCountMode = ImpressionCountMode.NOISED,
        enableTrusTeeV2ClippingMetric = true,
        trusTeeV2MaxFrequencyPerUser = 3,
        logMeasurementValues = true,
      )

    val details = decryptFulfillmentDetails(fulfillment)
    // Clipped to 3 + 3 + 128 before a seeded draw, so the clip travels rather than the value.
    assertThat(details.impression.noiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
    assertThat(details.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(3)
    assertThat(collectMetrics().map { it.name })
      .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")
  }

  @Test
  fun `runWork does not report raw clipping when the TrusTeeV2 cap is dynamic`() = runBlocking {
    fulfillTrusTeeV2Requisition(
      TRUSTEE_V2_REQUISITION,
      resultMinimumThresholds = ResultMinimumThresholds(minUsers = 1, minImpressions = 73),
      vidCounts = skewedVidCounts,
      trusTeeV2ImpressionCountMode = ImpressionCountMode.NOISED,
      enableTrusTeeV2ClippingMetric = true,
      logMeasurementValues = true,
    )

    assertThat(collectMetrics().map { it.name })
      .doesNotContain("edpa.results_fulfiller.frequency_vector_impressions_clipped")
  }

  @Test
  fun `runWork does not suppress a TrusTeeV2 vector below the minimum thresholds`() = runBlocking {
    // Far above the 130 impressions in the fixture. The TEE applies the thresholds to the noised
    // aggregate, so the EDPA must not zero its own contribution first.
    val fulfillment =
      fulfillTrusTeeV2Requisition(
        TRUSTEE_V2_REQUISITION,
        ResultMinimumThresholds(minUsers = 100_000, minImpressions = 100_000),
        enableTrusTeeV2ClippingMetric = false,
      )

    assertThat(fulfillment.requests[0].header.hasTrusTeeV2()).isTrue()
    val frequencies = decryptFrequencies(fulfillment)
    assertThat(frequencies.count { it > 0 }).isEqualTo(130)
  }

  @Test
  fun `runWork counts clipping across the base vector independent of VID sampling`() =
    runBlocking<Unit> {
      val sampleSize = POPULATION_SPEC_SIZE / 2
      val indexMap = MODEL_LINE_INFO.vidIndexMap
      val inSample = (1L..POPULATION_SPEC_SIZE.toLong()).first { indexMap[it] < sampleSize }
      val outsideSample = (1L..POPULATION_SPEC_SIZE.toLong()).first { indexMap[it] >= sampleSize }
      val requisition =
        TRUSTEE_V2_REQUISITION.copy {
          unsignedMeasurementSpec =
            MULTI_MEASUREMENT_SPEC.copy {
              vidSamplingInterval = vidSamplingInterval {
                start = 0f
                width = 0.5f
              }
            }
        }
      val fulfillment =
        fulfillTrusTeeV2Requisition(
          requisition,
          resultMinimumThresholds = ResultMinimumThresholds(minUsers = 2, minImpressions = 246),
          vidCounts = mapOf(inSample to 200, outsideSample to 300),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNNOISED,
          enableTrusTeeV2ClippingMetric = true,
          logMeasurementValues = false,
        )

      val frequencies = decryptFrequencies(fulfillment)
      assertThat(frequencies).hasLength(sampleSize)
      assertThat(frequencies.filter { it > 0 }).containsExactly(Byte.MAX_VALUE)
      val clippedImpressions =
        collectMetrics()
          .filter { it.name == "edpa.results_fulfiller.frequency_vector_impressions_clipped" }
          .last()
          .longSumData
          .points
          .single()
          .value
      assertThat(clippedImpressions).isEqualTo(246L)
    }

  @Test
  fun `runWork fulfills TrusTee requisition with unencrypted empty frequency vector when no impression data sources available`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()
      val requisitionsTmpPath = Files.createTempDirectory(null).toFile()

      // Empty impressions - no data sources available
      val impressions = emptyList<LabeledImpression>()

      // Return empty impression metadata list - no data sources
      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse {})
      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      // Set up KMS
      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
      createData(
        kmsClient,
        kekUri,
        impressionsTmpPath,
        metadataTmpPath,
        requisitionsTmpPath,
        impressions,
        listOf(TRUSTEE_REQUISITION),
      )

      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      // TrusTeeConfig is provided but kekUri will be null (no data sources from empty impression
      // metadata)
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = ContinuousGaussianNoiseSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      // Load grouped requisitions from storage
      val groupedRequisitions = loadGroupedRequisitions(requisitionsTmpPath)
      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedRequisitions,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val fulfilledRequisitions =
        requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
      assertThat(fulfilledRequisitions).hasSize(2)

      // Verify the header
      val header = fulfilledRequisitions[0].header
      assertThat(header.name).isEqualTo(TRUSTEE_REQUISITION.name)
      assertThat(header.nonce).isEqualTo(REQUISITION_SPEC.nonce)
      assertThat(header.hasTrusTee()).isTrue()

      // Verify unencrypted empty frequency vector
      val trusTeeHeader = header.trusTee
      assertThat(trusTeeHeader.dataFormat)
        .isEqualTo(FulfillRequisitionRequest.Header.TrusTee.DataFormat.FREQUENCY_VECTOR)
      assertThat(trusTeeHeader.hasEnvelopeEncryption()).isFalse()

      // Verify body contains empty frequency vector (all zeros) matching population size
      val body = fulfilledRequisitions[1].bodyChunk.data
      assertThat(body.size()).isEqualTo(1000) // POPULATION_SPEC VID range
      assertThat(body.toByteArray().all { it == 0.toByte() }).isTrue()

      verifyBlocking(requisitionMetadataServiceMock, times(1)) {
        startProcessingRequisitionMetadata(any())
      }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `runWork queries impression metadata by entity key when entity key is present`() =
    runBlocking {
      val impressionsTmpPath = Files.createTempDirectory(null).toFile()
      val metadataTmpPath = Files.createTempDirectory(null).toFile()

      whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
        .thenReturn(listImpressionMetadataResponse {})

      whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
        .thenReturn(
          listRequisitionMetadataResponse {
            requisitionMetadata += requisitionMetadata {
              state = RequisitionMetadata.State.STORED
              cmmsCreateTime = timestamp { seconds = 12345 }
              cmmsRequisition = REQUISITION_NAME
              blobUri = "some-prefix"
              blobTypeUrl = "some-blob-type-url"
              groupId = "an-existing-group-id"
              report = "report-name"
            }
          }
        )
      whenever(requisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

      val kmsClient = FakeKmsClient()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
      val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
      kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))

      val impressionsMetadataService =
        ImpressionDataSourceProvider(
          impressionMetadataStub = impressionMetadataStub,
          dataProvider = "dataProviders/123",
          impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
        )

      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = ContinuousGaussianNoiseSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeConfig =
            TrusTeeConfig(
              kmsClient = kmsClient,
              workloadIdentityProvider = "test-wip",
              impersonatedServiceAccount = "test-sa@example.com",
              awsKmsParams = null,
            ),
          kekUriToKeyNameMap = emptyMap(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val groupedReqs = groupedRequisitions {
        modelLine = "some-model-line"
        groupId = "entity-key-group"
        eventGroupMap += eventGroupMapEntry {
          eventGroup = EVENT_GROUP_NAME
          details = eventGroupDetails {
            eventGroupReferenceId = "creative-id/creative-a"
            collectionIntervals += interval {
              startTime = TIME_RANGE.start.toProtoTime()
              endTime = TIME_RANGE.endExclusive.toProtoTime()
            }
            entityKey =
              GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                entityType = "creative-id"
                entityId = "creative-a"
              }
          }
        }
        requisitions += requisitionEntry { requisition = Any.pack(DIRECT_RNF_REQUISITION) }
      }

      val resultsFulfiller =
        ResultsFulfiller(
          dataProvider = EDP_NAME,
          privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
          requisitionMetadataStub = requisitionMetadataStub,
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          groupedRequisitions = groupedReqs,
          modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
          pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
          impressionDataSourceProvider = impressionsMetadataService,
          impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
          kmsClient = kmsClient,
          fulfillerSelector = fulfillerSelector,
          wholeBlobEntityTypes = emptySet(),
          metrics = metrics,
          modelLineMap = emptyMap(),
        )

      resultsFulfiller.fulfillRequisitions()

      val captor = argumentCaptor<ListImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) { listImpressionMetadata(captor.capture()) }
      val request = captor.firstValue
      assertThat(request.filter.entityKeysList).hasSize(1)
      assertThat(request.filter.entityKeysList[0].entityType).isEqualTo("creative-id")
      assertThat(request.filter.entityKeysList[0].entityId).isEqualTo("creative-a")
      assertThat(request.filter.eventGroupReferenceIdsList).isEmpty()
    }

  @Test
  fun `runWork queries by entity key when eventGroupReferenceId is empty`() = runBlocking {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse {})

    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "an-existing-group-id"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))

    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = ContinuousGaussianNoiseSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val groupedReqs = groupedRequisitions {
      modelLine = "some-model-line"
      groupId = "entity-key-no-ref-id-group"
      eventGroupMap += eventGroupMapEntry {
        eventGroup = EVENT_GROUP_NAME
        details = eventGroupDetails {
          collectionIntervals += interval {
            startTime = TIME_RANGE.start.toProtoTime()
            endTime = TIME_RANGE.endExclusive.toProtoTime()
          }
          entityKey =
            GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
              entityType = "placement-id"
              entityId = "placement-99"
            }
        }
      }
      requisitions += requisitionEntry { requisition = Any.pack(DIRECT_RNF_REQUISITION) }
    }

    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedReqs,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = emptySet(),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    val captor = argumentCaptor<ListImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock) { listImpressionMetadata(captor.capture()) }
    val request = captor.firstValue
    assertThat(request.filter.entityKeysList).hasSize(1)
    assertThat(request.filter.entityKeysList[0].entityType).isEqualTo("placement-id")
    assertThat(request.filter.entityKeysList[0].entityId).isEqualTo("placement-99")
    assertThat(request.filter.eventGroupReferenceIdsList).isEmpty()
  }

  @Test
  fun `runWork mapping handles all blob representations without double counting`() = runBlocking {
    assertMappedBlobResults(
      selectors =
        listOf(
          eventGroupDetails {
            entityKey =
              GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                entityType = "campaign"
                entityId = "entity/123"
              }
          }
        ),
      expectedImpressions = 4L,
    )
  }

  @Test
  fun `runWork mapping includes each mixed selector and excludes unselected campaigns`() =
    runBlocking {
      assertMappedBlobResults(
        selectors =
          listOf(
            eventGroupDetails { eventGroupReferenceId = "ref/123" },
            eventGroupDetails {
              entityKey =
                GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                  entityType = "campaign"
                  entityId = "entity/456"
                }
            },
            eventGroupDetails {
              eventGroupReferenceId = "ref/789"
              entityKey =
                GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                  entityType = "campaign"
                  entityId = "entity/789"
                }
            },
          ),
        expectedImpressions = 6L,
      )
    }

  @Test
  fun `runWork mapping does not double count equivalent mixed selectors`() = runBlocking {
    assertMappedBlobResults(
      selectors =
        listOf(
          eventGroupDetails { eventGroupReferenceId = "ref/123" },
          eventGroupDetails {
            entityKey =
              GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                entityType = "campaign"
                entityId = "entity/123"
              }
          },
          eventGroupDetails {
            eventGroupReferenceId = "ref/123"
            entityKey =
              GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                entityType = "campaign"
                entityId = "entity/123"
              }
          },
        ),
      expectedImpressions = 4L,
    )
  }

  @Test
  fun `impression validation passes and sends the requisition's entity, interval, and filter`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              VALIDATION_IMPRESSION_COUNT.toString()
          )
        )

      assertThat(run.reportResult()).isEqualTo("PASSED")
      val sentRequest = checkNotNull(run.sentRequest)
      assertThat(sentRequest.dataProvider).isEqualTo(EDP_NAME)
      val sentEntity = sentRequest.query.entitiesList.single()
      assertThat(sentEntity.entityKey.entityType).isEqualTo(VALIDATION_ENTITY_TYPE)
      assertThat(sentEntity.entityKey.entityId).isEqualTo(VALIDATION_ENTITY_ID)
      assertThat(sentEntity.eventGroup).isEqualTo(EVENT_GROUP_NAME)
      val interval = REQUISITION_SPEC.events.eventGroupsList.single().value.collectionInterval
      assertThat(sentRequest.query.timeInterval.startTime.seconds)
        .isEqualTo(interval.startTime.seconds)
      assertThat(sentRequest.query.timeInterval.endTime.seconds).isEqualTo(interval.endTime.seconds)
      assertThat(sentRequest.query.filter.expression).isEqualTo("person.gender==1")
      assertThat(UUID.fromString(sentRequest.requestId).version()).isEqualTo(4)
      verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
    }

  @Test
  fun `impression validation refuses the requisition before fulfillment on a deviation`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              (VALIDATION_IMPRESSION_COUNT * 2).toString()
          )
        )

      assertThat(run.reportResult()).isEqualTo("FAILED")
      verifyBlocking(requisitionsServiceMock, never()) { fulfillDirectRequisition(any()) }
      verifyBlocking(requisitionMetadataServiceMock, never()) { fulfillRequisitionMetadata(any()) }
      val refusal =
        argumentCaptor<RefuseRequisitionRequest> {
            verifyBlocking(requisitionsServiceMock, times(1)) { refuseRequisition(capture()) }
          }
          .firstValue
      assertThat(refusal.refusal.justification)
        .isEqualTo(Requisition.Refusal.Justification.UNFULFILLABLE)
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { refuseRequisitionMetadata(any()) }
    }

  @Test
  fun `impression validation fulfills a requisition whose deviation is within the warning band`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              (VALIDATION_IMPRESSION_COUNT * 105 / 100).toString()
          )
        )

      assertThat(run.reportResult()).isEqualTo("PASSED")
      assertThat(
          run.counterAttributeValues("edp_validation.queries_total", "edp_validation.verdict")
        )
        .containsExactly("WARNING")
      verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
      verifyBlocking(requisitionsServiceMock, never()) { refuseRequisition(any()) }
    }

  @Test
  fun `impression validation records a publisher skip`() = runBlocking {
    val run =
      fulfillWithImpressionValidation(
        mapOf(FakeImpressionQueryFunction.SKIP_REASON_ENV to "ENTITY_NOT_FOUND")
      )

    assertThat(run.reportResult()).isEqualTo("SKIPPED")
    assertThat(run.skipReasons()).containsExactly("ENTITY_NOT_FOUND")
    verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
  }

  @Test
  fun `impression validation records a non-success HTTP response as a function error`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(mapOf(FakeImpressionQueryFunction.HTTP_STATUS_ENV to "500"))

      assertThat(run.reportResult()).isEqualTo("SKIPPED")
      assertThat(
          run.counterAttributeValues("edp_validation.cf_errors", "edp_validation.error_type")
        )
        .containsExactly("http_500")
      verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
      verifyBlocking(requisitionsServiceMock, never()) { refuseRequisition(any()) }
    }

  @Test
  fun `impression validation skips an EventGroup without an entity key`() = runBlocking {
    val run =
      fulfillWithImpressionValidation(
        functionEnv =
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              VALIDATION_IMPRESSION_COUNT.toString()
          ),
        selector = eventGroupDetails { eventGroupReferenceId = "reference-only" },
      )

    assertThat(run.sentRequest).isNull()
    assertThat(run.reportResult()).isEqualTo("SKIPPED")
    assertThat(run.skipReasons())
      .containsExactly(RequisitionImpressionValidator.SKIP_REASON_MISSING_ENTITY_KEY)
    verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
  }

  @Test
  fun `impression validation does not scale the uncapped count by the VID sampling width`() =
    runBlocking {
      val sampledRequisition =
        DIRECT_IMPRESSION_REQUISITION.copy {
          measurementSpec =
            signMeasurementSpec(
              IMPRESSION_MEASUREMENT_SPEC.copy {
                vidSamplingInterval = vidSamplingInterval {
                  start = 0.0f
                  width = 0.5f
                }
              },
              MC_SIGNING_KEY,
            )
        }

      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              VALIDATION_IMPRESSION_COUNT.toString()
          ),
          requisition = sampledRequisition,
        )

      assertThat(run.reportResult()).isEqualTo("PASSED")
    }

  @Test
  fun `impression validation omits the EventGroup for an entity key from a reference-ID mapping`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              VALIDATION_IMPRESSION_COUNT.toString()
          ),
          selector = eventGroupDetails { eventGroupReferenceId = VALIDATION_ENTITY_ID },
          entityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = VALIDATION_ENTITY_TYPE,
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "",
            ),
        )

      val sentEntity = checkNotNull(run.sentRequest).query.entitiesList.single()
      assertThat(sentEntity.entityKey.entityType).isEqualTo(VALIDATION_ENTITY_TYPE)
      assertThat(sentEntity.entityKey.entityId).isEqualTo(VALIDATION_ENTITY_ID)
      assertThat(sentEntity.eventGroup).isEmpty()
    }

  @Test
  fun `impression validation does not query for a non-impression requisition`() = runBlocking {
    val run =
      fulfillWithImpressionValidation(
        mapOf(
          FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to VALIDATION_IMPRESSION_COUNT.toString()
        ),
        requisition = DIRECT_RNF_REQUISITION,
      )

    assertThat(run.sentRequest).isNull()
    assertThat(run.reportResults()).isEmpty()
  }

  @Test
  fun `impression validation does not query for a DataProvider without a config`() = runBlocking {
    val run =
      fulfillWithImpressionValidation(
        mapOf(
          FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to VALIDATION_IMPRESSION_COUNT.toString()
        ),
        configuredDataProvider = "dataProviders/unconfigured",
      )

    assertThat(run.sentRequest).isNull()
    assertThat(run.reportResults()).isEmpty()
    verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
  }

  @Test
  fun `impression validation sends an unfiltered query for an all-media filter`() = runBlocking {
    val run =
      fulfillWithImpressionValidation(
        mapOf(
          FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to VALIDATION_IMPRESSION_COUNT.toString()
        ),
        selector =
          eventGroupDetails {
            entityKey =
              GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
                entityType = VALIDATION_ENTITY_TYPE
                entityId = VALIDATION_ENTITY_ID
              }
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.DISPLAY
          },
        requisition = ALL_MEDIA_DIRECT_IMPRESSION_REQUISITION,
      )

    val sentRequest = checkNotNull(run.sentRequest)
    assertThat(sentRequest.query.filter.expression).isEqualTo("true")
  }

  @Test
  fun `impression validation keeps an all-media filter for an EventGroup without media types`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              VALIDATION_IMPRESSION_COUNT.toString()
          ),
          requisition = ALL_MEDIA_DIRECT_IMPRESSION_REQUISITION,
        )

      val sentRequest = checkNotNull(run.sentRequest)
      assertThat(sentRequest.query.filter.expression).isEqualTo(ALL_MEDIA_FILTER)
    }

  @Test
  fun `impression validation counts an ID token failure as a request error and still fulfills`() =
    runBlocking {
      val run =
        fulfillWithImpressionValidation(
          mapOf(
            FakeImpressionQueryFunction.IMPRESSION_COUNT_ENV to
              VALIDATION_IMPRESSION_COUNT.toString()
          ),
          idTokenProvider = FailingIdTokenProvider(),
        )

      assertThat(run.sentRequest).isNull()
      assertThat(
          run.counterAttributeValues("edp_validation.cf_errors", "edp_validation.error_type")
        )
        .containsExactly(CloudFunctionException.ERROR_TYPE_ID_TOKEN)
      assertThat(
          run.counterAttributeValues("edp_validation.cf_errors", "edp_validation.data_provider")
        )
        .containsExactly(EDP_NAME)
      assertThat(run.skipReasons()).containsExactly("cf_error")
      assertThat(run.reportResult()).isEqualTo("SKIPPED")
      verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
      verifyBlocking(requisitionMetadataServiceMock, times(1)) { fulfillRequisitionMetadata(any()) }
    }

  @Test
  fun `impression validation with Meta's function passes and echoes the request ID`() =
    runBlocking {
      FakeMetaGraphApi.servingImpressions(VALIDATION_IMPRESSION_COUNT).use { graphApi ->
        val run = fulfillWithMetaImpressionQueryFunction(graphApi)

        assertThat(run.reportResult()).isEqualTo("PASSED")
        assertThat(
            run.counterAttributeValues("edp_validation.queries_total", "edp_validation.verdict")
          )
          .containsExactly("PASS")
        val sentRequest = checkNotNull(run.sentRequest)
        assertThat(sentRequest.dataProvider).isEqualTo(EDP_NAME)
        val sentEntity = sentRequest.query.entitiesList.single()
        assertThat(sentEntity.entityKey.entityType).isEqualTo(VALIDATION_ENTITY_TYPE)
        assertThat(sentEntity.entityKey.entityId).isEqualTo(VALIDATION_ENTITY_ID)
        assertThat(sentEntity.eventGroup).isEqualTo(EVENT_GROUP_NAME)
        assertThat(sentRequest.query.timeInterval.startTime)
          .isEqualTo(TIME_RANGE.start.toProtoTime())
        assertThat(sentRequest.query.timeInterval.endTime)
          .isEqualTo(TIME_RANGE.endExclusive.toProtoTime())
        assertThat(sentRequest.query.filter.expression).isEqualTo("true")
        assertThat(UUID.fromString(sentRequest.requestId).version()).isEqualTo(4)
        val response = checkNotNull(run.response)
        assertThat(response.requestId).isEqualTo(sentRequest.requestId)
        assertThat(response.result.value).isEqualTo(VALIDATION_IMPRESSION_COUNT)
        verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
      }
    }

  @Test
  fun `impression validation with Meta's function does not scale its count by the VID sampling width`() =
    runBlocking {
      val sampledRequisition =
        ALL_MEDIA_DIRECT_IMPRESSION_REQUISITION.copy {
          measurementSpec =
            signMeasurementSpec(
              IMPRESSION_MEASUREMENT_SPEC.copy {
                vidSamplingInterval = vidSamplingInterval {
                  start = 0.0f
                  width = 0.5f
                }
              },
              MC_SIGNING_KEY,
            )
        }

      FakeMetaGraphApi.servingImpressions(VALIDATION_IMPRESSION_COUNT).use { graphApi ->
        val run = fulfillWithMetaImpressionQueryFunction(graphApi, sampledRequisition)

        assertThat(run.reportResult()).isEqualTo("PASSED")
        // The query covers the whole population, and the function's count is compared unscaled.
        val sentRequest = checkNotNull(run.sentRequest)
        assertThat(sentRequest.query.entitiesList.single().entityKey.entityId)
          .isEqualTo(VALIDATION_ENTITY_ID)
        assertThat(sentRequest.query.timeInterval.startTime)
          .isEqualTo(TIME_RANGE.start.toProtoTime())
        assertThat(sentRequest.query.timeInterval.endTime)
          .isEqualTo(TIME_RANGE.endExclusive.toProtoTime())
        assertThat(checkNotNull(run.response).result.value).isEqualTo(VALIDATION_IMPRESSION_COUNT)
        verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
      }
    }

  @Test
  fun `impression validation with Meta's function refuses the requisition in the failure band`() =
    runBlocking {
      FakeMetaGraphApi.servingImpressions(VALIDATION_IMPRESSION_COUNT * 2).use { graphApi ->
        val run = fulfillWithMetaImpressionQueryFunction(graphApi)

        assertThat(run.reportResult()).isEqualTo("FAILED")
        assertThat(
            run.counterAttributeValues("edp_validation.queries_total", "edp_validation.verdict")
          )
          .containsExactly("FAIL")
        verifyBlocking(requisitionsServiceMock, never()) { fulfillDirectRequisition(any()) }
        verifyBlocking(requisitionsServiceMock, times(1)) { refuseRequisition(any()) }
      }
    }

  @Test
  fun `impression validation with Meta's function records a skip for an entity Meta hides`() =
    runBlocking {
      FakeMetaGraphApi.failingWith(FakeMetaGraphApi.Response.ENTITY_NOT_FOUND).use { graphApi ->
        val run = fulfillWithMetaImpressionQueryFunction(graphApi)

        assertThat(run.reportResult()).isEqualTo("SKIPPED")
        assertThat(run.skipReasons()).containsExactly("ENTITY_NOT_FOUND")
        assertThat(
            run.counterAttributeValues("edp_validation.cf_errors", "edp_validation.error_type")
          )
          .isEmpty()
        verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
        verifyBlocking(requisitionsServiceMock, never()) { refuseRequisition(any()) }
      }
    }

  @Test
  fun `impression validation with Meta's function records a rejected token as a function error`() =
    runBlocking {
      FakeMetaGraphApi.failingWith(FakeMetaGraphApi.Response.INVALID_ACCESS_TOKEN).use { graphApi ->
        val run = fulfillWithMetaImpressionQueryFunction(graphApi)

        assertThat(run.reportResult()).isEqualTo("SKIPPED")
        assertThat(
            run.counterAttributeValues("edp_validation.cf_errors", "edp_validation.error_type")
          )
          .containsExactly("http_502")
        assertThat(run.skipReasons()).containsExactly("cf_error")
        verifyBlocking(requisitionsServiceMock, times(1)) { fulfillDirectRequisition(any()) }
        verifyBlocking(requisitionsServiceMock, never()) { refuseRequisition(any()) }
      }
    }

  /**
   * Fulfills [requisition], whose filter accepts every media type of its EventGroup, validating its
   * count against Meta's impression-query function backed by [graphApi].
   */
  private suspend fun fulfillWithMetaImpressionQueryFunction(
    graphApi: FakeMetaGraphApi,
    requisition: Requisition = ALL_MEDIA_DIRECT_IMPRESSION_REQUISITION,
  ): ImpressionValidationRun =
    fulfillWithImpressionValidation(
      functionEnv =
        mapOf(
          "META_ACCESS_TOKEN" to "fake-access-token",
          "META_APP_SECRET" to "fake-app-secret",
          "META_GRAPH_API_BASE" to graphApi.baseUri,
          "DATA_PROVIDER_NAME" to EDP_NAME,
        ),
      selector =
        eventGroupDetails {
          entityKey =
            GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
              entityType = VALIDATION_ENTITY_TYPE
              entityId = VALIDATION_ENTITY_ID
            }
          mediaTypes += MediaType.VIDEO
          mediaTypes += MediaType.DISPLAY
        },
      requisition = requisition,
      function = META_IMPRESSION_QUERY_FUNCTION,
    )

  /** Outcome of fulfilling a direct impression requisition with impression validation enabled. */
  private class ImpressionValidationRun(
    val metricReader: InMemoryMetricReader,
    val sentRequest: DataProviderImpressionQueryRequest?,
    val response: DataProviderImpressionQueryResponse?,
  ) {
    private val metrics = metricReader.collectAllMetrics()

    fun counterAttributeValues(metricName: String, attributeKey: String): List<String> =
      metrics
        .filter { it.name == metricName }
        .flatMap { it.longSumData.points }
        .mapNotNull { it.attributes.get(AttributeKey.stringKey(attributeKey)) }

    fun reportResults(): List<String> =
      counterAttributeValues("edp_validation.report_results", "edp_validation.result")

    fun reportResult(): String = reportResults().single()

    fun skipReasons(): List<String> =
      counterAttributeValues("edp_validation.skipped_queries", "edp_validation.skip_reason")
  }

  /**
   * Fulfills [requisition] over [VALIDATION_IMPRESSION_COUNT] impressions of one campaign,
   * validating its count against a [function] process configured by [functionEnv].
   *
   * @param selector how the requisition's EventGroup selects impressions
   * @param entityKeyMapping reference-ID mapping for [selector], if any
   * @param configuredDataProvider the DataProvider the validation config is for
   * @param idTokenProvider ID tokens for calls to the function
   * @param function the impression-query function to call
   */
  private suspend fun fulfillWithImpressionValidation(
    functionEnv: Map<String, String>,
    selector: GroupedRequisitions.EventGroupDetails = eventGroupDetails {
      entityKey =
        GroupedRequisitionsKt.EventGroupDetailsKt.entityKey {
          entityType = VALIDATION_ENTITY_TYPE
          entityId = VALIDATION_ENTITY_ID
        }
    },
    requisition: Requisition = DIRECT_IMPRESSION_REQUISITION,
    entityKeyMapping: EventGroupReferenceIdEntityKeyMapping? = null,
    configuredDataProvider: String = EDP_NAME,
    idTokenProvider: IdTokenProvider = FakeIdTokenProvider(),
    function: ImpressionQueryFunctionBinary = FAKE_IMPRESSION_QUERY_FUNCTION,
  ): ImpressionValidationRun {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val sourceId = "validation-campaign"

    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(
        listImpressionMetadataResponse {
          impressionMetadata += impressionMetadata {
            state = ImpressionMetadata.State.ACTIVE
            blobUri =
              "file:///$IMPRESSIONS_METADATA_BUCKET/ds/$FIRST_EVENT_DATE/model-line/" +
                "some-model-line/event-group-reference-id/$sourceId/metadata"
          }
        }
      )
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "validation-group"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
    whenever(requisitionsServiceMock.refuseRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.REFUSED })
    whenever(requisitionMetadataServiceMock.refuseRequisitionMetadata(any()))
      .thenReturn(requisitionMetadata { state = RequisitionMetadata.State.REFUSED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "validation-kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    val campaign = labeledImpressionEntityKey(VALIDATION_ENTITY_TYPE, VALIDATION_ENTITY_ID)
    writeMappedImpressionBlob(
      kmsClient = kmsClient,
      kekUri = kekUri,
      impressionsTmpPath = impressionsTmpPath,
      metadataTmpPath = metadataTmpPath,
      sourceId = sourceId,
      impressions =
        List(VALIDATION_IMPRESSION_COUNT.toInt()) {
          labeledImpression(vid = it % 10 + 1L, entityKeys = listOf(campaign))
        },
      entityKeys =
        listOf(
          entityKeyGroup {
            entityType = VALIDATION_ENTITY_TYPE
            entityIds += VALIDATION_ENTITY_ID
          }
        ),
      eventGroupReferenceId = "",
    )

    val groupedReqs = groupedRequisitions {
      modelLine = "some-model-line"
      groupId = "validation-group"
      eventGroupMap += eventGroupMapEntry {
        eventGroup = EVENT_GROUP_NAME
        details =
          selector.copy {
            collectionIntervals += interval {
              startTime = TIME_RANGE.start.toProtoTime()
              endTime = TIME_RANGE.endExclusive.toProtoTime()
            }
          }
      }
      requisitions += requisitionEntry { this.requisition = Any.pack(requisition) }
    }

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = NoNoiserSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )

    val validationMetricReader = InMemoryMetricReader.create()
    val validationMetrics =
      EdpValidationMetrics(
        SdkMeterProvider.builder().registerMetricReader(validationMetricReader).build().get("test")
      )

    return RecordingHttpProxy().use { proxy ->
      FunctionsFrameworkInvokerProcess(
          javaBinaryPath = function.javaBinaryPath,
          classTarget = function.classTarget,
        )
        .use { functionProcess ->
          proxy.targetPort = functionProcess.start(functionEnv)
          val params = resultsFulfillerParams {
            dataProvider = configuredDataProvider
            impressionValidation = impressionValidationParams {
              endpointUri = proxy.uri
              warning = toleranceBand {
                thresholdFraction = 0.02
                minimumAbsoluteDeviation = 1
              }
              failure = toleranceBand {
                thresholdFraction = 0.10
                minimumAbsoluteDeviation = 1
              }
              minimumImpressionCount = 0
            }
          }
          val validator =
            RequisitionImpressionValidator.fromParams(
              dataProvider = params.dataProvider,
              impressionValidation =
                checkNotNull(
                  ResultsFulfillerParamsValidator.impressionValidationWithDefaults(params)
                ),
              client = ValidationCloudFunctionClient(idTokenProvider = idTokenProvider),
              metrics = validationMetrics,
              logMeasurementValues = false,
            )

          ResultsFulfiller(
              dataProvider = EDP_NAME,
              privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
              requisitionMetadataStub = requisitionMetadataStub,
              requisitionsStub = requisitionsStub,
              requisitionsThrottler = FakeThrottler(),
              kingdomThrottler = FakeThrottler(),
              groupedRequisitions = groupedReqs,
              modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
              pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
              impressionDataSourceProvider =
                ImpressionDataSourceProvider(
                  impressionMetadataStub = impressionMetadataStub,
                  dataProvider = "dataProviders/123",
                  impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
                ),
              impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
              kmsClient = kmsClient,
              fulfillerSelector = fulfillerSelector,
              wholeBlobEntityTypes = setOf(VALIDATION_ENTITY_TYPE),
              eventGroupReferenceIdEntityKeyMapping = entityKeyMapping,
              metrics = metrics,
              impressionValidator = validator,
              modelLineMap = emptyMap(),
            )
            .fulfillRequisitions()
        }
      proxy.failure?.let { throw it }
      check(proxy.requests.size <= 1) { "Expected at most one query, got ${proxy.requests.size}" }
      ImpressionValidationRun(
        validationMetricReader,
        proxy.requests.singleOrNull(),
        proxy.responses.singleOrNull(),
      )
    }
  }

  /** A Functions Framework impression-query function binary and its target class. */
  private data class ImpressionQueryFunctionBinary(
    val javaBinaryPath: Path,
    val classTarget: String,
  )

  /**
   * HTTP proxy in front of an impression-query function on [targetPort] that records each request
   * it forwards and each successful response.
   */
  private class RecordingHttpProxy : AutoCloseable {
    /** Port of the impression-query function to forward requests to. */
    @Volatile var targetPort: Int = 0

    // HttpClient.close needs Java 21, so the client's executor is shut down instead.
    private val clientExecutor: ExecutorService = Executors.newCachedThreadPool()
    private val client = HttpClient.newBuilder().executor(clientExecutor).build()
    private val server: HttpServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)

    /** Requests forwarded, in order. */
    val requests: MutableList<DataProviderImpressionQueryRequest> = CopyOnWriteArrayList()

    /** Successful responses, in order. */
    val responses: MutableList<DataProviderImpressionQueryResponse> = CopyOnWriteArrayList()

    /** The first exception thrown while proxying, which the test rethrows. */
    @Volatile
    var failure: Throwable? = null
      private set

    val uri: String
      get() = "http://127.0.0.1:${server.address.port}"

    init {
      server.createContext("/") { exchange ->
        try {
          val body = exchange.requestBody.readAllBytes()
          requests += DataProviderImpressionQueryRequest.parseFrom(body)
          val forwarded =
            HttpRequest.newBuilder(URI.create("http://localhost:$targetPort${exchange.requestURI}"))
              .apply {
                for (name in FORWARDED_HEADERS) {
                  exchange.requestHeaders[name]?.forEach { header(name, it) }
                }
              }
              .POST(HttpRequest.BodyPublishers.ofByteArray(body))
              .build()
          val reply = client.send(forwarded, HttpResponse.BodyHandlers.ofByteArray())
          val replyBody: ByteArray = reply.body()
          if (reply.statusCode() == 200) {
            responses += DataProviderImpressionQueryResponse.parseFrom(replyBody)
          }
          reply.headers().firstValue("Content-Type").ifPresent {
            exchange.responseHeaders.add("Content-Type", it)
          }
          exchange.sendResponseHeaders(
            reply.statusCode(),
            if (replyBody.isEmpty()) -1 else replyBody.size.toLong(),
          )
          exchange.responseBody.write(replyBody)
        } catch (e: Throwable) {
          if (failure == null) {
            failure = e
          }
          // The response may already have started.
          runCatching { exchange.sendResponseHeaders(500, -1) }
        } finally {
          exchange.close()
        }
      }
      server.start()
    }

    override fun close() {
      server.stop(0)
      clientExecutor.shutdownNow()
    }

    companion object {
      private val FORWARDED_HEADERS = listOf("Authorization", "Content-Type")
    }
  }

  /** [IdTokenProvider] that fails, standing in for an unavailable metadata server. */
  private class FailingIdTokenProvider : IdTokenProvider {
    override fun idTokenWithAudience(
      targetAudience: String,
      options: MutableList<IdTokenProvider.Option>?,
    ): IdToken = throw IOException("Metadata server unavailable")
  }

  /** [IdTokenProvider] that returns a fixed sample token without contacting Google. */
  private class FakeIdTokenProvider : IdTokenProvider {
    override fun idTokenWithAudience(
      targetAudience: String,
      options: MutableList<IdTokenProvider.Option>?,
    ): IdToken = IdToken.create(SAMPLE_JWT)

    companion object {
      // Sample expired JWT, used only to satisfy IdToken parsing.
      private const val SAMPLE_JWT =
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwi" +
          "YWRtaW4iOnRydWUsImlhdCI6MTUxNjIzOTAyMiwiZXhwIjoxNTE2MjQyNjIyfQ.KMUFsIDTnFmyG3nMiGM6H9FN" +
          "FUROf3wh7SmqJp-QV30"
    }
  }

  private suspend fun assertMappedBlobResults(
    selectors: List<GroupedRequisitions.EventGroupDetails>,
    expectedImpressions: Long,
  ) {
    val impressionsTmpPath = Files.createTempDirectory(null).toFile()
    val metadataTmpPath = Files.createTempDirectory(null).toFile()
    val sourceIds = listOf("reference-only", "entity-only", "reference-and-lower", "multi-parent")
    val impressionMetadataList =
      sourceIds.map { sourceId ->
        impressionMetadata {
          state = ImpressionMetadata.State.ACTIVE
          blobUri =
            "file:///$IMPRESSIONS_METADATA_BUCKET/ds/$FIRST_EVENT_DATE/model-line/" +
              "some-model-line/event-group-reference-id/$sourceId/metadata"
        }
      }
    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += impressionMetadataList })
    whenever(requisitionMetadataServiceMock.listRequisitionMetadata(any()))
      .thenReturn(
        listRequisitionMetadataResponse {
          requisitionMetadata += requisitionMetadata {
            state = RequisitionMetadata.State.STORED
            cmmsCreateTime = timestamp { seconds = 12345 }
            cmmsRequisition = REQUISITION_NAME
            blobUri = "some-prefix"
            blobTypeUrl = "some-blob-type-url"
            groupId = "mapping-group"
            report = "report-name"
          }
        }
      )
    whenever(requisitionsServiceMock.getRequisition(any()))
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })

    val kmsClient = FakeKmsClient()
    val kekUri = FakeKmsClient.KEY_URI_PREFIX + "mapping-kek"
    val kmsKeyHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
    kmsClient.setAead(kekUri, kmsKeyHandle.getPrimitive(Aead::class.java))
    val campaign123 = labeledImpressionEntityKey("campaign", "entity/123")
    val campaign456 = labeledImpressionEntityKey("campaign", "entity/456")
    val campaign789 = labeledImpressionEntityKey("campaign", "entity/789")
    val campaign999 = labeledImpressionEntityKey("campaign", "entity/999")
    writeMappedImpressionBlob(
      kmsClient = kmsClient,
      kekUri = kekUri,
      impressionsTmpPath = impressionsTmpPath,
      metadataTmpPath = metadataTmpPath,
      sourceId = sourceIds[0],
      impressions = listOf(labeledImpression(vid = 1L, entityKeys = emptyList())),
      entityKeys = emptyList(),
      eventGroupReferenceId = "ref/123",
    )
    writeMappedImpressionBlob(
      kmsClient = kmsClient,
      kekUri = kekUri,
      impressionsTmpPath = impressionsTmpPath,
      metadataTmpPath = metadataTmpPath,
      sourceId = sourceIds[1],
      impressions = listOf(labeledImpression(vid = 2L, entityKeys = emptyList())),
      entityKeys =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "entity/123"
          }
        ),
      eventGroupReferenceId = "",
    )
    writeMappedImpressionBlob(
      kmsClient = kmsClient,
      kekUri = kekUri,
      impressionsTmpPath = impressionsTmpPath,
      metadataTmpPath = metadataTmpPath,
      sourceId = sourceIds[2],
      impressions = listOf(labeledImpression(vid = 3L, entityKeys = emptyList())),
      entityKeys =
        listOf(
          entityKeyGroup {
            entityType = "ad"
            entityIds += listOf("ad-1", "ad-2")
          }
        ),
      eventGroupReferenceId = "ref/123",
    )
    writeMappedImpressionBlob(
      kmsClient = kmsClient,
      kekUri = kekUri,
      impressionsTmpPath = impressionsTmpPath,
      metadataTmpPath = metadataTmpPath,
      sourceId = sourceIds[3],
      impressions =
        listOf(
          labeledImpression(vid = 4L, entityKeys = listOf(campaign123)),
          labeledImpression(vid = 5L, entityKeys = listOf(campaign456)),
          labeledImpression(vid = 6L, entityKeys = listOf(campaign789)),
          labeledImpression(vid = 7L, entityKeys = listOf(campaign999)),
        ),
      entityKeys =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += listOf("entity/123", "entity/456", "entity/789", "entity/999")
          }
        ),
      eventGroupReferenceId = "ref/123",
    )

    val eventGroupNames = selectors.indices.map { "$EVENT_GROUP_NAME-$it" }
    val spec =
      REQUISITION_SPEC.copy {
        events =
          events.copy {
            eventGroups.clear()
            eventGroups +=
              eventGroupNames.map { name ->
                REQUISITION_SPEC.events.eventGroupsList.single().copy { key = name }
              }
          }
      }
    val mixedRequisition =
      DIRECT_IMPRESSION_REQUISITION.copy {
        encryptedRequisitionSpec =
          encryptRequisitionSpec(
            signRequisitionSpec(spec, MC_SIGNING_KEY),
            DATA_PROVIDER_PUBLIC_KEY,
          )
      }
    val groupedReqs = groupedRequisitions {
      modelLine = "some-model-line"
      groupId = "mapping-group"
      eventGroupMap +=
        selectors.mapIndexed { index, selector ->
          eventGroupMapEntry {
            eventGroup = eventGroupNames[index]
            details =
              selector.copy {
                collectionIntervals += interval {
                  startTime = TIME_RANGE.start.toProtoTime()
                  endTime = TIME_RANGE.endExclusive.toProtoTime()
                }
              }
          }
        }
      requisitions += requisitionEntry { requisition = Any.pack(mixedRequisition) }
    }

    val impressionsMetadataService =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = "dataProviders/123",
        impressionsMetadataStorageConfig = StorageConfig(rootDirectory = metadataTmpPath),
      )
    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap<String, RequisitionFulfillmentCoroutineStub>(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = NoNoiserSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        trusTeeConfig =
          TrusTeeConfig(
            kmsClient = kmsClient,
            workloadIdentityProvider = "test-wip",
            impersonatedServiceAccount = "test-sa@example.com",
            awsKmsParams = null,
          ),
        kekUriToKeyNameMap = emptyMap(),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )
    val resultsFulfiller =
      ResultsFulfiller(
        dataProvider = EDP_NAME,
        privateEncryptionKey = PRIVATE_ENCRYPTION_KEY,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        groupedRequisitions = groupedReqs,
        modelLineInfoMap = mapOf("some-model-line" to MODEL_LINE_INFO),
        pipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
        impressionDataSourceProvider = impressionsMetadataService,
        impressionsStorageConfig = StorageConfig(rootDirectory = impressionsTmpPath),
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        eventGroupReferenceIdEntityKeyMapping =
          EventGroupReferenceIdEntityKeyMapping(
            entityType = "campaign",
            eventGroupReferenceIdPrefix = "ref/",
            entityIdPrefix = "entity/",
          ),
        wholeBlobEntityTypes = setOf("campaign"),
        metrics = metrics,
        modelLineMap = emptyMap(),
      )

    resultsFulfiller.fulfillRequisitions()

    val request: FulfillDirectRequisitionRequest =
      verifyAndCapture(
        requisitionsServiceMock,
        RequisitionsCoroutineImplBase::fulfillDirectRequisition,
      )
    val result: Measurement.Result = decryptResult(request.encryptedResult, MC_PRIVATE_KEY).unpack()
    assertThat(result).impressionValue().isEqualTo(expectedImpressions)
  }

  private fun labeledImpression(
    vid: Long,
    entityKeys: List<LabeledImpression.EntityKey>,
  ): LabeledImpression {
    return LABELED_IMPRESSION.copy {
      this.vid = vid
      eventTime = TIME_RANGE.start.toProtoTime()
      this.entityKeys += entityKeys
    }
  }

  private fun labeledImpressionEntityKey(
    entityType: String,
    entityId: String,
  ): LabeledImpression.EntityKey {
    return LabeledImpressionKt.entityKey {
      this.entityType = entityType
      this.entityId = entityId
    }
  }

  private suspend fun writeMappedImpressionBlob(
    kmsClient: KmsClient,
    kekUri: String,
    impressionsTmpPath: File,
    metadataTmpPath: File,
    sourceId: String,
    impressions: List<LabeledImpression>,
    entityKeys: List<EntityKeyGroup>,
    eventGroupReferenceId: String,
  ) {
    Files.createDirectories(impressionsTmpPath.resolve(IMPRESSIONS_BUCKET).toPath())
    val impressionsFileUri = "file:///$IMPRESSIONS_BUCKET/$sourceId"
    val impressionsStorageClient = SelectedStorageClient(impressionsFileUri, impressionsTmpPath)
    val keyEncryptionHandle = KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM_HKDF_1MB"))
    val serializedEncryptionKey =
      ByteString.copyFrom(
        TinkProtoKeysetFormat.serializeEncryptedKeyset(
          keyEncryptionHandle,
          kmsClient.getAead(kekUri),
          byteArrayOf(),
        )
      )
    val encryptedStorageClient =
      impressionsStorageClient.withEnvelopeEncryption(kmsClient, kekUri, serializedEncryptionKey)
    MesosRecordIoStorageClient(encryptedStorageClient)
      .writeBlob(sourceId, impressions.map { it.toByteString() }.asFlow())

    Files.createDirectories(metadataTmpPath.resolve(IMPRESSIONS_METADATA_BUCKET).toPath())
    val metadataBlobKey =
      "ds/$FIRST_EVENT_DATE/model-line/some-model-line/event-group-reference-id/$sourceId/metadata"
    val metadataFileUri = "file:///$IMPRESSIONS_METADATA_BUCKET/$metadataBlobKey"
    val metadataStorageClient = SelectedStorageClient(metadataFileUri, metadataTmpPath)
    val blobDetails =
      BlobDetails.newBuilder()
        .setBlobUri(impressionsFileUri)
        .setEncryptedDek(
          encryptedDek {
            this.kekUri = kekUri
            typeUrl = "type.googleapis.com/google.crypto.tink.Keyset"
            protobufFormat = EncryptedDek.ProtobufFormat.BINARY
            ciphertext = serializedEncryptionKey
          }
        )
        .setEventGroupReferenceId(eventGroupReferenceId)
        .setModelLine("some-model-line")
        .setInterval(
          interval {
            startTime = TIME_RANGE.start.toProtoTime()
            endTime = TIME_RANGE.endExclusive.toProtoTime()
          }
        )
        .addAllEntityKeys(entityKeys)
        .build()
    metadataStorageClient.writeBlob(metadataBlobKey, blobDetails.toByteString())
  }

  private suspend fun createData(
    kmsClient: KmsClient,
    kekUri: String,
    impressionsTmpPath: File,
    metadataTmpPath: File,
    requisitionsTmpPath: File,
    allImpressions: List<LabeledImpression>,
    requisitions: List<Requisition>,
    modelLine: String = "some-model-line",
  ) {
    // Create requisitions storage client
    Files.createDirectories(requisitionsTmpPath.resolve(REQUISITIONS_BUCKET).toPath())
    val requisitionsStorageClient =
      SelectedStorageClient(REQUISITIONS_FILE_URI, requisitionsTmpPath)
    val requisitionValidator =
      RequisitionsValidator(
        privateEncryptionKey = TestRequisitionData.EDP_DATA.privateEncryptionKey,
        allowMixedEventGroupSelectors = false,
      )
    val groupedRequisitions =
      SingleRequisitionGrouper(
          requisitionsClient = requisitionsStub,
          eventGroupsClient = eventGroupsStub,
          requisitionValidator = requisitionValidator,
          throttler = throttler,
        )
        .groupRequisitions(requisitions)
    // Add requisitions to storage
    requisitionsStorageClient.writeBlob(
      REQUISITIONS_BLOB_KEY,
      Any.pack(groupedRequisitions.single()).toByteString(),
    )

    // Create impressions storage client
    Files.createDirectories(impressionsTmpPath.resolve(IMPRESSIONS_BUCKET).toPath())
    val impressionsStorageClient = SelectedStorageClient(IMPRESSIONS_FILE_URI, impressionsTmpPath)

    // Set up streaming encryption
    val tinkKeyTemplateType = "AES128_GCM_HKDF_1MB"
    val aeadKeyTemplate = KeyTemplates.get(tinkKeyTemplateType)
    val keyEncryptionHandle = KeysetHandle.generateNew(aeadKeyTemplate)
    val serializedEncryptionKey =
      ByteString.copyFrom(
        TinkProtoKeysetFormat.serializeEncryptedKeyset(
          keyEncryptionHandle,
          kmsClient.getAead(kekUri),
          byteArrayOf(),
        )
      )
    val aeadStorageClient =
      impressionsStorageClient.withEnvelopeEncryption(kmsClient, kekUri, serializedEncryptionKey)

    // Wrap aead client in mesos client
    val mesosRecordIoStorageClient = MesosRecordIoStorageClient(aeadStorageClient)

    // Only write impressions if we have them (not empty blobs for extra days)
    if (allImpressions.isNotEmpty()) {
      val impressionsFlow = flow {
        allImpressions.forEach { impression -> emit(impression.toByteString()) }
      }

      // Write impressions to storage
      mesosRecordIoStorageClient.writeBlob(IMPRESSIONS_BLOB_KEY, impressionsFlow)
    }

    // Create the impressions metadata store
    Files.createDirectories(metadataTmpPath.resolve(IMPRESSIONS_METADATA_BUCKET).toPath())
    val bucketWithDsPath =
      metadataTmpPath.resolve(IMPRESSIONS_METADATA_BUCKET).resolve("ds").toPath()
    Files.createDirectories(bucketWithDsPath.parent)

    // Create metadata only for the days in the actual time range
    val dates =
      generateSequence(FIRST_EVENT_DATE) { date ->
        if (date <= LAST_EVENT_DATE) date.plusDays(1) else null
      }

    for (date in dates) {
      val impressionMetadataBlobKey =
        "ds/$date/model-line/$modelLine/event-group-reference-id/$EVENT_GROUP_NAME/metadata"
      val impressionsMetadataFileUri =
        "file:///$IMPRESSIONS_METADATA_BUCKET/$impressionMetadataBlobKey"

      val impressionsMetadataStorageClient =
        SelectedStorageClient(impressionsMetadataFileUri, metadataTmpPath)

      val encryptedDek = encryptedDek {
        this.kekUri = kekUri
        typeUrl = "type.googleapis.com/google.crypto.tink.Keyset"
        protobufFormat = EncryptedDek.ProtobufFormat.BINARY
        ciphertext = serializedEncryptionKey
      }

      val blobDetails =
        BlobDetails.newBuilder()
          .setBlobUri(IMPRESSIONS_FILE_URI)
          .setEncryptedDek(encryptedDek)
          .setEventGroupReferenceId(EVENT_GROUP_NAME)
          .build()
      logger.info("Writing $impressionMetadataBlobKey")

      impressionsMetadataStorageClient.writeBlob(
        impressionMetadataBlobKey,
        blobDetails.toByteString(),
      )
    }
  }

  private fun computeExpectedImpressions(
    impressionsList: List<LabeledImpression>,
    measurementSpec: MeasurementSpec,
    maximumFrequency: Int,
  ): Long {
    val sampledVids = sampleVids(impressionsList.map { it.vid }, measurementSpec)
    return runBlocking {
      MeasurementResults.computeImpression(sampledVids.asFlow(), maximumFrequency)
    }
  }

  private fun computeExpectedReach(
    impressionsList: List<LabeledImpression>,
    measurementSpec: MeasurementSpec,
  ): Long {
    val sampledVids = sampleVids(impressionsList.map { it.vid }, measurementSpec)
    val sampledReach = runBlocking { MeasurementResults.computeReach(sampledVids.asFlow()) }
    return (sampledReach / measurementSpec.vidSamplingInterval.width).toLong()
  }

  private fun computeExpectedFrequencyDistribution(
    impressionsList: List<LabeledImpression>,
    measurementSpec: MeasurementSpec,
  ): Map<Long, Double> {
    val sampledVids = sampleVids(impressionsList.map { it.vid }, measurementSpec)
    val (_, frequencyMap) =
      runBlocking {
        MeasurementResults.computeReachAndFrequency(
          sampledVids.asFlow(),
          measurementSpec.reachAndFrequency.maximumFrequency,
        )
      }
    return frequencyMap.mapKeys { it.key.toLong() }
  }

  private fun sampleVids(
    impressionsList: List<Long>,
    measurementSpec: MeasurementSpec,
  ): Iterable<Long> {
    val vidSamplingIntervalStart = measurementSpec.vidSamplingInterval.start
    val vidSamplingIntervalWidth = measurementSpec.vidSamplingInterval.width

    require(
      vidSamplingIntervalStart < 1 &&
        vidSamplingIntervalStart >= 0 &&
        vidSamplingIntervalWidth > 0 &&
        vidSamplingIntervalStart + vidSamplingIntervalWidth <= 1
    ) {
      "Invalid vidSamplingInterval: start = $vidSamplingIntervalStart, width = " +
        "$vidSamplingIntervalWidth"
    }

    return impressionsList
      .filter { vid ->
        VidSampling.sampler.vidIsInSamplingBucket(
          vid,
          vidSamplingIntervalStart,
          vidSamplingIntervalWidth,
        )
      }
      .asIterable()
  }

  /**
   * Calculates a test tolerance for a noised value.
   *
   * The standard deviation of the Gaussian noise is `sqrt(2 * ln(1.25 / delta)) / epsilon`. We
   * return a tolerance of 6 standard deviations, which means a correct implementation should pass
   * this check with near-certainty.
   */
  private fun getNoiseTolerance(dpParams: DifferentialPrivacyParams, l2Sensitivity: Double): Long {
    val stddev = sqrt(2 * ln(1.25 / dpParams.delta)) * l2Sensitivity / dpParams.epsilon
    return (6 * stddev).toLong()
  }

  /** Loads grouped requisitions from the test storage. */
  private suspend fun loadGroupedRequisitions(
    requisitionsTmpPath: File
  ): org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions {
    val requisitionsStorageClient =
      SelectedStorageClient(REQUISITIONS_FILE_URI, requisitionsTmpPath)
    val requisitionBytes =
      requisitionsStorageClient.getBlob(REQUISITIONS_BLOB_KEY)?.read()?.flatten()
        ?: throw Exception("Requisitions blob not found")
    return Any.parseFrom(requisitionBytes)
      .unpack(org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions::class.java)
  }

  @Test
  fun `TrusTeeConfig buildEncryptionParams remaps KEK URI when found in map`() {
    val kmsClient = FakeKmsClient()
    val trusTeeConfig =
      TrusTeeConfig(
        kmsClient = kmsClient,
        workloadIdentityProvider = "test-wip",
        impersonatedServiceAccount = "test-sa@example.com",
        awsKmsParams = null,
      )

    val inputKekUri =
      "gcp-kms://projects/my-project/locations/us-east1/keyRings/my-ring/cryptoKeys/input-key"
    val kekUriToKeyNameMap = mapOf(inputKekUri to "output-key")

    val params = trusTeeConfig.buildEncryptionParams(inputKekUri, kekUriToKeyNameMap)

    assertThat(params.kmsKekUri)
      .isEqualTo(
        "gcp-kms://projects/my-project/locations/us-east1/keyRings/my-ring/cryptoKeys/output-key"
      )
  }

  @Test
  fun `TrusTeeConfig buildEncryptionParams uses original URI when not in map`() {
    val kmsClient = FakeKmsClient()
    val trusTeeConfig =
      TrusTeeConfig(
        kmsClient = kmsClient,
        workloadIdentityProvider = "test-wip",
        impersonatedServiceAccount = "test-sa@example.com",
        awsKmsParams = null,
      )

    val inputKekUri =
      "gcp-kms://projects/my-project/locations/us-east1/keyRings/my-ring/cryptoKeys/original-key"
    val kekUriToKeyNameMap = mapOf("other-uri" to "other-key")

    val params = trusTeeConfig.buildEncryptionParams(inputKekUri, kekUriToKeyNameMap)

    assertThat(params.kmsKekUri).isEqualTo(inputKekUri)
  }

  @Test
  fun `DefaultFulfillerSelector rejects invalid key name with special characters`() {
    assertFailsWith<IllegalArgumentException> {
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = NoNoiserSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        kekUriToKeyNameMap = mapOf("uri" to "invalid/key/name"),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )
    }
  }

  @Test
  fun `DefaultFulfillerSelector rejects key name exceeding 63 characters`() {
    // GCP Cloud KMS key names must be 1-63 characters: [a-zA-Z0-9_-]{1,63}
    val longKeyName = "a".repeat(64)

    assertFailsWith<IllegalArgumentException> {
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = FakeThrottler(),
        kingdomThrottler = FakeThrottler(),
        requisitionFulfillmentStubMap = emptyMap(),
        dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
        dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
        noiserSelector = NoNoiserSelector(),
        resultMinimumThresholds = null,
        disableMultiPartyFrequencyVectorSuppression = false,
        overrideImpressionMaxFrequencyPerUser = null,
        supportedMultiPartyNoiseMechanisms = emptySet(),
        kekUriToKeyNameMap = mapOf("uri" to longKeyName),
        trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
        trusTeeV2MaxFrequencyPerUser = null,
        logMeasurementValues = false,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric = false,
      )
    }
  }

  @Test
  fun `selectFulfiller refuses HMSS requisition when multi-party config requires Gaussian but protocol uses NONE`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap =
            mapOf(
              DUCHY_ONE_NAME to requisitionFulfillmentStub,
              DUCHY_TWO_NAME to requisitionFulfillmentStub,
            ),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms =
            setOf(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val exception =
        assertFailsWith<RequisitionRefusalException> {
          fulfillerSelector.selectFulfiller(
            HMSS_NO_NOISE_REQUISITION,
            RNF_MEASUREMENT_SPEC,
            REQUISITION_SPEC,
            frequencyVector,
            POPULATION_SPEC,
          )
        }
      assertThat(exception.justification).isEqualTo(Requisition.Refusal.Justification.SPEC_INVALID)
    }

  @Test
  fun `selectFulfiller refuses TrusTee requisition when multi-party config requires Gaussian but protocol uses NONE`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms =
            setOf(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val exception =
        assertFailsWith<RequisitionRefusalException> {
          fulfillerSelector.selectFulfiller(
            TRUSTEE_NO_NOISE_REQUISITION,
            RNF_MEASUREMENT_SPEC,
            REQUISITION_SPEC,
            frequencyVector,
            POPULATION_SPEC,
          )
        }
      assertThat(exception.justification).isEqualTo(Requisition.Refusal.Justification.SPEC_INVALID)
    }

  @Test
  fun `selectFulfiller accepts direct requisition with no noise when multi-party config requires Gaussian`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = emptyMap(),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms =
            setOf(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val fulfiller =
        fulfillerSelector.selectFulfiller(
          DIRECT_RNF_REQUISITION,
          RNF_MEASUREMENT_SPEC,
          REQUISITION_SPEC,
          frequencyVector,
          POPULATION_SPEC,
        )
      assertThat(fulfiller).isInstanceOf(DirectMeasurementFulfiller::class.java)
    }

  @Test
  fun `selectFulfiller accepts HMSS requisition when multi-party config includes NONE`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap =
            mapOf(
              DUCHY_ONE_NAME to requisitionFulfillmentStub,
              DUCHY_TWO_NAME to requisitionFulfillmentStub,
            ),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms =
            setOf(
              ProtocolConfig.NoiseMechanism.NONE,
              ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN,
            ),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val fulfiller =
        fulfillerSelector.selectFulfiller(
          HMSS_NO_NOISE_REQUISITION,
          RNF_MEASUREMENT_SPEC,
          REQUISITION_SPEC,
          frequencyVector,
          POPULATION_SPEC,
        )
      assertThat(fulfiller).isInstanceOf(HMShuffleMeasurementFulfiller::class.java)
    }

  @Test
  fun `selectFulfiller accepts HMSS requisition with Gaussian noise when multi-party config includes Gaussian`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap =
            mapOf(
              DUCHY_ONE_NAME to requisitionFulfillmentStub,
              DUCHY_TWO_NAME to requisitionFulfillmentStub,
            ),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = ContinuousGaussianNoiseSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms =
            setOf(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val fulfiller =
        fulfillerSelector.selectFulfiller(
          MULTI_PARTY_REQUISITION,
          RNF_MEASUREMENT_SPEC,
          REQUISITION_SPEC,
          frequencyVector,
          POPULATION_SPEC,
        )
      assertThat(fulfiller).isInstanceOf(HMShuffleMeasurementFulfiller::class.java)
    }

  @Test
  fun `selectFulfiller accepts HMSS without validation when multi-party config is empty`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap =
            mapOf(
              DUCHY_ONE_NAME to requisitionFulfillmentStub,
              DUCHY_TWO_NAME to requisitionFulfillmentStub,
            ),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val fulfiller =
        fulfillerSelector.selectFulfiller(
          HMSS_NO_NOISE_REQUISITION,
          RNF_MEASUREMENT_SPEC,
          REQUISITION_SPEC,
          frequencyVector,
          POPULATION_SPEC,
        )
      assertThat(fulfiller).isInstanceOf(HMShuffleMeasurementFulfiller::class.java)
    }

  @Test
  fun `selectFulfiller accepts TrusTee without validation when multi-party config is empty`() =
    runBlocking {
      val fulfillerSelector =
        DefaultFulfillerSelector(
          requisitionsStub = requisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          requisitionFulfillmentStubMap = mapOf(DUCHY_ONE_NAME to requisitionFulfillmentStub),
          dataProviderCertificateKey = DATA_PROVIDER_CERTIFICATE_KEY,
          dataProviderSigningKeyHandle = EDP_RESULT_SIGNING_KEY,
          noiserSelector = NoNoiserSelector(),
          resultMinimumThresholds = null,
          disableMultiPartyFrequencyVectorSuppression = false,
          overrideImpressionMaxFrequencyPerUser = null,
          supportedMultiPartyNoiseMechanisms = emptySet(),
          trusTeeV2ImpressionCountMode = ImpressionCountMode.UNSPECIFIED,
          trusTeeV2MaxFrequencyPerUser = null,
          logMeasurementValues = false,
          metrics = metrics,
          enableTrusTeeV2ClippingMetric = false,
        )

      val frequencyVector = StripedByteFrequencyVector(POPULATION_SPEC_SIZE)

      val fulfiller =
        fulfillerSelector.selectFulfiller(
          TRUSTEE_NO_NOISE_REQUISITION,
          RNF_MEASUREMENT_SPEC,
          REQUISITION_SPEC,
          frequencyVector,
          POPULATION_SPEC,
        )
      assertThat(fulfiller).isInstanceOf(TrusTeeMeasurementFulfiller::class.java)
    }

  init {
    AeadConfig.register()
    StreamingAeadConfig.register()
  }

  companion object {
    private val FULFILMENT_LATENCY_METRICS =
      listOf(
        "edpa.results_fulfiller.requisition_fulfillment_latency",
        "edpa.results_fulfiller.report_fulfillment_latency",
        "edpa.results_fulfiller.requisition_fulfillment_latency_by_provider",
        "edpa.results_fulfiller.report_fulfillment_latency_by_provider",
      )

    private val FULFILMENT_OUTCOME_METRICS =
      FULFILMENT_LATENCY_METRICS +
        listOf(
          "edpa.results_fulfiller.requisitions_processed",
          "edpa.results_fulfiller.requisitions_processed_by_provider",
        )

    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private val LAST_EVENT_DATE = LocalDate.now(ZoneId.of("America/New_York")).minusDays(1)
    private val FIRST_EVENT_DATE = LAST_EVENT_DATE.minusDays(1)
    private val TIME_RANGE = OpenEndTimeRange.fromClosedDateRange(FIRST_EVENT_DATE..LAST_EVENT_DATE)
    private const val FREQUENCY_DISTRIBUTION_TOLERANCE = 1.0

    // Common pipeline configuration for tests
    private const val DEFAULT_BATCH_SIZE = 256
    private val DEFAULT_PIPELINE_CONFIGURATION =
      PipelineConfiguration(
        batchSize = 1000,
        channelCapacity = 100,
        threadPoolSize = 4,
        workers = 2,
        readConcurrency = 16,
      )

    private val PERSON = person {
      ageGroup = Person.AgeGroup.YEARS_18_TO_34
      gender = Person.Gender.MALE
      socialGradeGroup = Person.SocialGradeGroup.A_B_C1
    }

    private val TEST_EVENT = testEvent { person = PERSON }

    private val LABELED_IMPRESSION =
      LabeledImpression.newBuilder()
        .setEventTime(Timestamp.getDefaultInstance())
        .setVid(10L)
        .setEvent(TEST_EVENT.pack())
        .build()

    private const val EDP_ID = "someDataProvider"
    private const val EDP_NAME = "dataProviders/$EDP_ID"
    private const val VALIDATION_ENTITY_TYPE = "campaign"
    private const val VALIDATION_ENTITY_ID = "campaign-validation"
    private const val VALIDATION_IMPRESSION_COUNT = 1200L
    private val FAKE_IMPRESSION_QUERY_FUNCTION_PATH =
      Paths.get(
        "wfa_measurement_system",
        "src",
        "main",
        "kotlin",
        "org",
        "wfanet",
        "measurement",
        "edpaggregator",
        "validation",
        "testing",
        "InvokeFakeImpressionQueryFunction",
      )
    private val FAKE_IMPRESSION_QUERY_FUNCTION =
      ImpressionQueryFunctionBinary(
        FAKE_IMPRESSION_QUERY_FUNCTION_PATH,
        FakeImpressionQueryFunction::class.java.name,
      )
    private val META_IMPRESSION_QUERY_FUNCTION =
      ImpressionQueryFunctionBinary(
        Paths.get(
          "wfa_measurement_system",
          "src",
          "test",
          "kotlin",
          "org",
          "wfanet",
          "measurement",
          "edpaggregator",
          "resultsfulfiller",
          "InvokeMetaImpressionQueryFunction",
        ),
        "org.wfanet.measurement.edpcomponents.meta.MetaImpressionQueryFunction",
      )
    private const val EVENT_GROUP_NAME = "$EDP_NAME/eventGroups/name"
    private const val EDP_DISPLAY_NAME = "edp1"
    private val PRIVATE_ENCRYPTION_KEY =
      loadEncryptionPrivateKey("${EDP_DISPLAY_NAME}_enc_private.tink")
    private val SECRET_FILES_PATH: Path =
      checkNotNull(
        getRuntimePath(
          Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
        )
      )
    private const val MEASUREMENT_CONSUMER_ID = "mc"
    private const val MEASUREMENT_CONSUMER_NAME = "measurementConsumers/AAAAAAAAAHs"
    private const val DATA_PROVIDER_NAME = "dataProviders/$EDP_ID"
    private const val REQUISITION_NAME = "$DATA_PROVIDER_NAME/requisitions/foo"
    private val MC_SIGNING_KEY =
      loadSigningKey(
        "${MEASUREMENT_CONSUMER_ID}_cs_cert.der",
        "${MEASUREMENT_CONSUMER_ID}_cs_private.der",
      )
    private val DATA_PROVIDER_PUBLIC_KEY: EncryptionPublicKey =
      loadPublicKey(SECRET_FILES_PATH.resolve("${EDP_DISPLAY_NAME}_enc_public.tink").toFile())
        .toEncryptionPublicKey()
    private val MC_PUBLIC_KEY: EncryptionPublicKey =
      loadPublicKey(SECRET_FILES_PATH.resolve("mc_enc_public.tink").toFile())
        .toEncryptionPublicKey()
    private val MC_PRIVATE_KEY: TinkPrivateKeyHandle =
      loadPrivateKey(SECRET_FILES_PATH.resolve("mc_enc_private.tink").toFile())
    private const val POPULATION_SPEC_SIZE = 1000
    private val POPULATION_SPEC = populationSpec {
      subpopulations +=
        PopulationSpecKt.subPopulation {
          vidRanges +=
            PopulationSpecKt.vidRange {
              startVid = 1
              endVidInclusive = POPULATION_SPEC_SIZE.toLong()
            }
        }
    }
    private val REQUISITION_SPEC = requisitionSpec {
      events = events {
        eventGroups += eventGroupEntry {
          key = EVENT_GROUP_NAME
          value =
            RequisitionSpecKt.EventGroupEntryKt.value {
              collectionInterval = interval {
                startTime = TIME_RANGE.start.toProtoTime()
                endTime = TIME_RANGE.endExclusive.toProtoTime()
              }
              filter = eventFilter { expression = "person.gender==1" }
            }
        }
      }
      measurementPublicKey = MC_PUBLIC_KEY.pack()
      nonce = SecureRandom.getInstance("SHA1PRNG").nextLong()
    }
    private val ENCRYPTED_REQUISITION_SPEC =
      encryptRequisitionSpec(
        signRequisitionSpec(REQUISITION_SPEC, MC_SIGNING_KEY),
        DATA_PROVIDER_PUBLIC_KEY,
      )
    private val OUTPUT_DP_PARAMS = differentialPrivacyParams {
      epsilon = 1.0
      delta = 1E-12
    }
    private val RNF_MEASUREMENT_SPEC = measurementSpec {
      reportingMetadata =
        MeasurementSpecKt.reportingMetadata {
          report = "some-report"
          basicReport = "measurementConsumers/mc/basicReports/telemetry-basic-report"
        }
      measurementPublicKey = MC_PUBLIC_KEY.pack()
      reachAndFrequency = reachAndFrequency {
        reachPrivacyParams = OUTPUT_DP_PARAMS
        frequencyPrivacyParams = OUTPUT_DP_PARAMS
        maximumFrequency = 10
      }
      vidSamplingInterval = vidSamplingInterval {
        start = 0.0f
        width = 1.0f
      }
      nonceHashes += Hashing.hashSha256(REQUISITION_SPEC.nonce)
      modelLine = "some-model-line"
    }
    private val IMPRESSION_MEASUREMENT_SPEC = measurementSpec {
      reportingMetadata = MeasurementSpecKt.reportingMetadata { report = "some-report" }
      measurementPublicKey = MC_PUBLIC_KEY.pack()
      impression = impression {
        privacyParams = OUTPUT_DP_PARAMS
        maximumFrequencyPerUser = 10
      }
      vidSamplingInterval = vidSamplingInterval {
        start = 0.0f
        width = 1.0f
      }
      nonceHashes += Hashing.hashSha256(REQUISITION_SPEC.nonce)
      modelLine = "some-model-line"
    }
    private val CAPPED_IMPRESSION_MEASUREMENT_SPEC = measurementSpec {
      reportingMetadata = MeasurementSpecKt.reportingMetadata { report = "some-report" }
      measurementPublicKey = MC_PUBLIC_KEY.pack()
      impression = impression {
        privacyParams = OUTPUT_DP_PARAMS
        maximumFrequencyPerUser = 2
      }
      vidSamplingInterval = vidSamplingInterval {
        start = 0.0f
        width = 1.0f
      }
      nonceHashes += Hashing.hashSha256(REQUISITION_SPEC.nonce)
      modelLine = "some-model-line"
    }
    private val DATA_PROVIDER_CERTIFICATE_NAME = "$DATA_PROVIDER_NAME/certificates/AAAAAAAAAAg"

    private val DIRECT_RNF_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(RNF_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            direct =
              ProtocolConfigKt.direct {
                noiseMechanisms +=
                  listOf(
                    ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN,
                    ProtocolConfig.NoiseMechanism.NONE,
                  )
                deterministicCountDistinct =
                  ProtocolConfig.Direct.DeterministicCountDistinct.getDefaultInstance()
                deterministicDistribution =
                  ProtocolConfig.Direct.DeterministicDistribution.getDefaultInstance()
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
    }
    private val DIRECT_IMPRESSION_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(IMPRESSION_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            direct =
              ProtocolConfigKt.direct {
                noiseMechanisms +=
                  listOf(
                    ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN,
                    ProtocolConfig.NoiseMechanism.NONE,
                  )
                deterministicCount = ProtocolConfig.Direct.DeterministicCount.getDefaultInstance()
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
    }

    private const val ALL_MEDIA_FILTER =
      "(banner_ad != null) || (testing_only != null) || (video_ad != null)"
    private val ALL_MEDIA_DIRECT_IMPRESSION_REQUISITION: Requisition =
      DIRECT_IMPRESSION_REQUISITION.copy {
        encryptedRequisitionSpec =
          encryptRequisitionSpec(
            signRequisitionSpec(
              REQUISITION_SPEC.copy {
                events = events {
                  eventGroups += eventGroupEntry {
                    key = EVENT_GROUP_NAME
                    value =
                      REQUISITION_SPEC.events.eventGroupsList.single().value.copy {
                        filter = eventFilter { expression = ALL_MEDIA_FILTER }
                      }
                  }
                }
              },
              MC_SIGNING_KEY,
            ),
            DATA_PROVIDER_PUBLIC_KEY,
          )
      }

    private val CAPPED_DIRECT_IMPRESSION_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(CAPPED_IMPRESSION_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            direct =
              ProtocolConfigKt.direct {
                noiseMechanisms +=
                  listOf(
                    ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN,
                    ProtocolConfig.NoiseMechanism.NONE,
                  )
                deterministicCount = ProtocolConfig.Direct.DeterministicCount.getDefaultInstance()
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
    }

    /**
     * A capped-spec impression Requisition that offers the deterministic mechanism, so dynamic
     * capping can run against it.
     */
    private val DYNAMIC_DIRECT_IMPRESSION_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(CAPPED_IMPRESSION_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            direct =
              ProtocolConfigKt.direct {
                noiseMechanisms +=
                  listOf(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
                customDirectMethodology =
                  ProtocolConfig.Direct.CustomDirectMethodology.getDefaultInstance()
                deterministicCount = ProtocolConfig.Direct.DeterministicCount.getDefaultInstance()
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
    }

    const val DUCHY_ONE_ID = "worker1"
    const val DUCHY_TWO_ID = "worker2"

    val DUCHY_ONE_NAME = DuchyKey(DUCHY_ONE_ID).toName()
    val DUCHY_TWO_NAME = DuchyKey(DUCHY_TWO_ID).toName()

    val DUCHY_ONE_SIGNING_KEY =
      loadSigningKey("${DUCHY_ONE_ID}_cs_cert.der", "${DUCHY_ONE_ID}_cs_private.der")
    val DUCHY_TWO_SIGNING_KEY =
      loadSigningKey("${DUCHY_TWO_ID}_cs_cert.der", "${DUCHY_TWO_ID}_cs_private.der")

    val DUCHY_ONE_CERTIFICATE = certificate {
      name = DuchyCertificateKey(DUCHY_ONE_ID, externalIdToApiId(6L)).toName()
      x509Der = DUCHY_ONE_SIGNING_KEY.certificate.encoded.toByteString()
    }
    val DUCHY_TWO_CERTIFICATE = certificate {
      name = DuchyCertificateKey(DUCHY_TWO_ID, externalIdToApiId(6L)).toName()
      x509Der = DUCHY_TWO_SIGNING_KEY.certificate.encoded.toByteString()
    }

    val DUCHY1_ENCRYPTION_PUBLIC_KEY =
      loadPublicKey(SECRET_FILES_PATH.resolve("mc_enc_public.tink").toFile())
        .toEncryptionPublicKey()

    val DUCHY_ENTRY_ONE = duchyEntry {
      key = DUCHY_ONE_NAME
      value = value {
        duchyCertificate = DUCHY_ONE_CERTIFICATE.name
        honestMajorityShareShuffle = honestMajorityShareShuffle {
          publicKey = signEncryptionPublicKey(DUCHY1_ENCRYPTION_PUBLIC_KEY, DUCHY_ONE_SIGNING_KEY)
        }
      }
    }

    val DUCHY_ENTRY_TWO = duchyEntry {
      key = DUCHY_TWO_NAME
      value = value { duchyCertificate = DUCHY_TWO_CERTIFICATE.name }
    }

    val TRUSTEE_DUCHY_ENTRY = duchyEntry {
      key = DUCHY_ONE_NAME
      value = value {
        duchyCertificate = DUCHY_ONE_CERTIFICATE.name
        trusTee = DuchyEntry.TrusTee.getDefaultInstance()
      }
    }

    private val MULTI_PARTY_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(RNF_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            honestMajorityShareShuffle =
              ProtocolConfigKt.honestMajorityShareShuffle {
                noiseMechanism = ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN
                ringModulus = 127
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
      duchies += DUCHY_ENTRY_ONE
      duchies += DUCHY_ENTRY_TWO
    }

    private val TRUSTEE_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(RNF_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            trusTee =
              ProtocolConfigKt.trusTee {
                noiseMechanism = ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
      duchies += TRUSTEE_DUCHY_ENTRY
    }

    private val MULTI_MEASUREMENT_SPEC = measurementSpec {
      reportingMetadata = MeasurementSpecKt.reportingMetadata { report = "some-report" }
      multi = MeasurementSpecKt.multiMeasurementSpec {}
      vidSamplingInterval = vidSamplingInterval {
        start = 0.0f
        width = 1.0f
      }
      modelLine = "some-model-line"
    }

    private val MULTI_REQUISITION_SPEC: RequisitionSpec =
      REQUISITION_SPEC.copy {
        clearMeasurementPublicKey()
        clearNonce()
      }

    val TRUSTEE_V2_DUCHY_ENTRY = duchyEntry {
      key = DUCHY_ONE_NAME
      value = value {
        duchyCertificate = DUCHY_ONE_CERTIFICATE.name
        trusTeeV2 = DuchyEntry.TrusTeeV2.getDefaultInstance()
      }
    }

    private val TRUSTEE_V2_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      unsignedMeasurementSpec = MULTI_MEASUREMENT_SPEC
      requisitionSpec = MULTI_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        measurementType = ProtocolConfig.MeasurementType.MULTI
        protocols += ProtocolConfigKt.protocol { trusTeeV2 = ProtocolConfigKt.trusTeeV2 {} }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
      duchies += TRUSTEE_V2_DUCHY_ENTRY
    }

    private val HMSS_NO_NOISE_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(RNF_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            honestMajorityShareShuffle =
              ProtocolConfigKt.honestMajorityShareShuffle {
                noiseMechanism = ProtocolConfig.NoiseMechanism.NONE
                ringModulus = 127
              }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
      duchies += DUCHY_ENTRY_ONE
      duchies += DUCHY_ENTRY_TWO
    }

    private val TRUSTEE_NO_NOISE_REQUISITION: Requisition = requisition {
      name = REQUISITION_NAME
      measurement = "$MEASUREMENT_CONSUMER_NAME/measurements/BBBBBBBBBHs"
      state = Requisition.State.UNFULFILLED
      measurementConsumerCertificate = "$MEASUREMENT_CONSUMER_NAME/certificates/AAAAAAAAAcg"
      measurementSpec = signMeasurementSpec(RNF_MEASUREMENT_SPEC, MC_SIGNING_KEY)
      encryptedRequisitionSpec = ENCRYPTED_REQUISITION_SPEC
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            trusTee =
              ProtocolConfigKt.trusTee { noiseMechanism = ProtocolConfig.NoiseMechanism.NONE }
          }
      }
      dataProviderCertificate = DATA_PROVIDER_CERTIFICATE_NAME
      dataProviderPublicKey = DATA_PROVIDER_PUBLIC_KEY.pack()
      duchies += TRUSTEE_DUCHY_ENTRY
    }

    private val EDP_RESULT_SIGNING_KEY =
      loadSigningKey(
        "${EDP_DISPLAY_NAME}_result_cs_cert.der",
        "${EDP_DISPLAY_NAME}_result_cs_private.der",
      )
    private val DATA_PROVIDER_CERTIFICATE_KEY =
      DataProviderCertificateKey(EDP_ID, externalIdToApiId(8L))

    private fun loadSigningKey(
      certDerFileName: String,
      privateKeyDerFileName: String,
    ): SigningKeyHandle {
      return org.wfanet.measurement.common.crypto.testing.loadSigningKey(
        SECRET_FILES_PATH.resolve(certDerFileName).toFile(),
        SECRET_FILES_PATH.resolve(privateKeyDerFileName).toFile(),
      )
    }

    private const val REQUISITIONS_BUCKET = "requisitions-bucket"
    private const val REQUISITIONS_BLOB_KEY = "requisitions"
    private const val REQUISITIONS_FILE_URI = "file:///$REQUISITIONS_BUCKET/$REQUISITIONS_BLOB_KEY"

    private const val IMPRESSIONS_BUCKET = "impression-bucket"
    private const val IMPRESSIONS_BLOB_KEY = "impressions"
    private const val IMPRESSIONS_FILE_URI = "file:///$IMPRESSIONS_BUCKET/$IMPRESSIONS_BLOB_KEY"

    private const val IMPRESSIONS_METADATA_BUCKET = "impression-metadata-bucket"

    private const val IMPRESSIONS_METADATA_FILE_URI_PREFIX = "file:///$IMPRESSIONS_METADATA_BUCKET"

    private val MODEL_LINE_INFO =
      ModelLineInfo(
        eventDescriptor = TestEvent.getDescriptor(),
        populationSpec = POPULATION_SPEC,
        vidIndexMap = InMemoryVidIndexMap.build(POPULATION_SPEC),
        localAlias = null,
      )
  }
}
