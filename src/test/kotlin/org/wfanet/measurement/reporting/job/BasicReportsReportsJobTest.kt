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

package org.wfanet.measurement.reporting.job

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.Empty
import com.google.protobuf.Struct
import com.google.protobuf.timestamp
import com.google.protobuf.util.JsonFormat
import com.google.type.DayOfWeek
import com.google.type.date
import com.google.type.dateTime
import com.google.type.interval
import com.google.type.timeZone
import io.grpc.Status
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.file.Paths
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.CopyOnWriteArrayList
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.io.path.readText
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.KArgumentCaptor
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.mockito.stubbing.Answer
import org.wfanet.measurement.api.v2alpha.EventMessageDescriptor
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.testing.verifyAndCapture
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.config.reporting.measurementConsumerConfig
import org.wfanet.measurement.config.reporting.measurementConsumerConfigs
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineImplBase
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.BatchCreateReportResultAssemblyRequest
import org.wfanet.measurement.internal.reporting.v2.BatchCreateReportingSetResultsResponse
import org.wfanet.measurement.internal.reporting.v2.BatchGetMetricCalculationSpecsRequest
import org.wfanet.measurement.internal.reporting.v2.BeginReportResultAssemblyRequest
import org.wfanet.measurement.internal.reporting.v2.CreateReportingSetResultRequest
import org.wfanet.measurement.internal.reporting.v2.DimensionSpec
import org.wfanet.measurement.internal.reporting.v2.DimensionSpecKt
import org.wfanet.measurement.internal.reporting.v2.DiscardReportResultRequest
import org.wfanet.measurement.internal.reporting.v2.EventTemplateFieldKt
import org.wfanet.measurement.internal.reporting.v2.ImpressionQualificationFilterSpec.MediaType
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageTokenKt
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequestKt
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsResponse
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpecKt
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpecsGrpcKt.MetricCalculationSpecsCoroutineImplBase
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpecsGrpcKt.MetricCalculationSpecsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.MetricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.ReportResultsGrpcKt.ReportResultsCoroutineImplBase
import org.wfanet.measurement.internal.reporting.v2.ReportResultsGrpcKt.ReportResultsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResult
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt
import org.wfanet.measurement.internal.reporting.v2.basicReport
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.batchCreateReportResultAssemblyRequest
import org.wfanet.measurement.internal.reporting.v2.batchGetMetricCalculationSpecsRequest
import org.wfanet.measurement.internal.reporting.v2.batchGetMetricCalculationSpecsResponse
import org.wfanet.measurement.internal.reporting.v2.beginReportResultAssemblyRequest
import org.wfanet.measurement.internal.reporting.v2.cleanupReportResultAssembliesRequest
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.createReportingSetResultRequest
import org.wfanet.measurement.internal.reporting.v2.dimensionSpec
import org.wfanet.measurement.internal.reporting.v2.discardReportResultRequest
import org.wfanet.measurement.internal.reporting.v2.eventFilter
import org.wfanet.measurement.internal.reporting.v2.eventTemplateField
import org.wfanet.measurement.internal.reporting.v2.failBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.impressionQualificationFilterSpec
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsResponse
import org.wfanet.measurement.internal.reporting.v2.metricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.metricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.reportResult
import org.wfanet.measurement.internal.reporting.v2.reportingImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.reportingInterval
import org.wfanet.measurement.internal.reporting.v2.reportingSet
import org.wfanet.measurement.internal.reporting.v2.reportingSetResult
import org.wfanet.measurement.internal.reporting.v2.resultGroupSpec
import org.wfanet.measurement.reporting.deploy.v2.common.job.main as basicReportsReportsJobMain
import org.wfanet.measurement.reporting.service.api.v2alpha.BasicReportKey
import org.wfanet.measurement.reporting.service.api.v2alpha.MetricCalculationSpecKey
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportKey
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportingSetKey
import org.wfanet.measurement.reporting.v2alpha.MetricResultKt
import org.wfanet.measurement.reporting.v2alpha.MetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.Report
import org.wfanet.measurement.reporting.v2alpha.ReportKt
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineImplBase
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.getReportRequest
import org.wfanet.measurement.reporting.v2alpha.metricResult
import org.wfanet.measurement.reporting.v2alpha.metricSpec
import org.wfanet.measurement.reporting.v2alpha.report
import org.wfanet.measurement.reporting.v2alpha.univariateStatistics

@RunWith(JUnit4::class)
class BasicReportsReportsJobTest {
  private val basicReportsMock: BasicReportsCoroutineImplBase = mockService {
    onBlocking { listBasicReports(any()) }
      .thenAnswer(
        listBasicReportsAnswer(listBasicReportsResponse { basicReports += INTERNAL_BASIC_REPORT })
      )
  }
  private val reportsMock: ReportsCoroutineImplBase = mockService {
    onBlocking { getReport(any()) }.thenReturn(REPORT)
  }

  private val metricCalculationSpecsMock: MetricCalculationSpecsCoroutineImplBase = mockService {
    onBlocking { batchGetMetricCalculationSpecs(any()) }
      .thenAnswer { invocation ->
        val request: BatchGetMetricCalculationSpecsRequest = invocation.getArgument(0)
        val requestedIds = request.externalMetricCalculationSpecIdsList.toSet()
        batchGetMetricCalculationSpecsResponse {
          metricCalculationSpecs +=
            listOf(
                NON_CUMULATIVE_METRIC_CALCULATION_SPEC,
                CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC,
                TOTAL_METRIC_CALCULATION_SPEC,
                POPULATION_METRIC_CALCULATION_SPEC,
              )
              .filter { it.externalMetricCalculationSpecId in requestedIds }
              .reversed()
        }
      }
  }

  private val reportResultsMock: ReportResultsCoroutineImplBase = mockService {
    onBlocking { cleanupReportResultAssemblies(any()) } doReturn Empty.getDefaultInstance()
    onBlocking { discardReportResult(any()) } doReturn Empty.getDefaultInstance()
    onBlocking { beginReportResultAssembly(any()) } doAnswer
      {
        val request = it.arguments.first() as BeginReportResultAssemblyRequest
        request.reportResult.copy {
          cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
        }
      }
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(basicReportsMock)
    addService(reportsMock)
    addService(metricCalculationSpecsMock)
    addService(reportResultsMock)
  }

  private lateinit var job: BasicReportsReportsJob
  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var spanExporter: InMemorySpanExporter
  private val traceLogRecords = CopyOnWriteArrayList<LogRecord>()
  private val traceLogHandler =
    object : Handler() {
      override fun publish(record: LogRecord) {
        if ("xmm.lifecycle.stage=" in record.message) {
          traceLogRecords += record
        }
      }

      override fun flush() {}

      override fun close() {}
    }

  @Before
  fun initJob() {
    traceLogRecords.clear()
    Logger.getLogger(BasicReportsReportsJob::class.java.name).addHandler(traceLogHandler)
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    job = newJob(MAX_CREATED_BASIC_REPORT_AGE)
  }

  private fun newJob(maxCreatedBasicReportAge: Duration) =
    BasicReportsReportsJob(
      MEASUREMENT_CONSUMER_CONFIGS,
      BasicReportsCoroutineStub(grpcTestServerRule.channel),
      ReportsCoroutineStub(grpcTestServerRule.channel),
      MetricCalculationSpecsCoroutineStub(grpcTestServerRule.channel),
      ReportResultsCoroutineStub(grpcTestServerRule.channel),
      TEST_EVENT_DESCRIPTOR,
      Clock.fixed(NOW, ZoneOffset.UTC),
      maxCreatedBasicReportAge,
    )

  @After
  fun cleanupTelemetry() {
    Logger.getLogger(BasicReportsReportsJob::class.java.name).removeHandler(traceLogHandler)
    openTelemetry.close()
  }

  private fun reportAssemblyLog(): String =
    traceLogRecords
      .single { it.message.contains("xmm.lifecycle.stage=report_result_assembly") }
      .message

  private fun failureWritebackLogs(): List<String> =
    traceLogRecords
      .filter { it.message.contains("xmm.lifecycle.stage=basic_report_failure_writeback") }
      .map { it.message }

  /** Stubs `listBasicReports` to return [response] for the REPORT_CREATED filter. */
  private suspend fun stubListBasicReports(response: ListBasicReportsResponse) {
    whenever(basicReportsMock.listBasicReports(any())).thenAnswer(listBasicReportsAnswer(response))
  }

  /** Stubs `listBasicReports` to return [basicReports] for the CREATED filter. */
  private suspend fun stubListCreatedBasicReports(basicReports: List<BasicReport>) {
    whenever(basicReportsMock.listBasicReports(any()))
      .thenAnswer(
        Answer { invocation ->
          val request: ListBasicReportsRequest = invocation.getArgument(0)
          if (request.filter.state == BasicReport.State.CREATED) {
            listBasicReportsResponse { this.basicReports += basicReports }
          } else {
            ListBasicReportsResponse.getDefaultInstance()
          }
        }
      )
  }

  private fun assertReportAssemblySpan(
    basicReport: BasicReport,
    expectedOutcome: String,
    expectedErrorType: String?,
    expectedErrorCode: String?,
  ) {
    val span =
      spanExporter.finishedSpanItems.single { it.name == "reporting.basic_report.assemble_results" }
    assertThat(span.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
      .isEqualTo(
        BasicReportKey(basicReport.cmmsMeasurementConsumerId, basicReport.externalBasicReportId)
          .toName()
      )
    assertThat(span.attributes.get(ReportTraceAttributes.REPORT_NAME))
      .isEqualTo(
        ReportKey(basicReport.cmmsMeasurementConsumerId, basicReport.externalReportId).toName()
      )
    assertThat(span.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("report_result_assembly")
    assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo(expectedOutcome)
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE)).isEqualTo(expectedErrorType)
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_CODE)).isEqualTo(expectedErrorCode)
  }

  /** Asserts that the first page of BasicReports in state REPORT_CREATED was requested. */
  private fun assertReportCreatedPageRequested() {
    val requests: List<ListBasicReportsRequest> =
      verifyAndCapture(basicReportsMock, BasicReportsCoroutineImplBase::listBasicReports, times(2))
    assertThat(requests.first())
      .isEqualTo(
        listBasicReportsRequest {
          filter =
            ListBasicReportsRequestKt.filter {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              state = BasicReport.State.REPORT_CREATED
            }
          pageSize = BATCH_SIZE
        }
      )
  }

  private suspend fun stubBasicReportForAssembly(): BasicReport {
    val basicReport = INTERNAL_BASIC_REPORT.copy { externalBasicReportId = "basic-report" }
    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
    return basicReport
  }

  private fun manyReportingSetResultsReport(
    windowCounts: List<Int>,
    histogramBinCounts: List<Int>,
  ): Report =
    REPORT.copy {
      metricCalculationResults.clear()
      for ((index, windowCount) in windowCounts.withIndex()) {
        val binCount = histogramBinCounts[index]
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()
            reportingSet = ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, "set$index").toName()
            for (windowIndex in 0 until windowCount) {
              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec {
                    if (binCount == 0) {
                      reach = MetricSpecKt.reachParams {}
                    } else {
                      reachAndFrequency =
                        MetricSpecKt.reachAndFrequencyParams { maximumFrequency = binCount }
                    }
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400L + 604800L * windowIndex }
                    endTime = timestamp { seconds = 1736755200L + 604800L * windowIndex }
                  }
                  metricResult = metricResult {
                    if (binCount == 0) {
                      reach = MetricResultKt.reachResult { value = 1L }
                    } else {
                      reachAndFrequency =
                        MetricResultKt.reachAndFrequencyResult {
                          reach = MetricResultKt.reachResult { value = 10_000_000L * binCount }
                          frequencyHistogram =
                            MetricResultKt.histogramResult {
                              for (frequency in 1..binCount) {
                                bins +=
                                  MetricResultKt.HistogramResultKt.bin {
                                    label = frequency.toString()
                                    binResult =
                                      MetricResultKt.HistogramResultKt.binResult {
                                        value = if (frequency % 2 == 0) 10_000_000.0 else -50_000.0
                                      }
                                    resultUnivariateStatistics = univariateStatistics {
                                      standardDeviation = 100_000.0
                                    }
                                  }
                              }
                            }
                        }
                    }
                  }
                }
            }
          }
      }
    }

  @Test
  fun `execute skips an attempt owned by another worker`(): Unit = runBlocking {
    stubBasicReportForAssembly()
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(List(101) { 1 }, List(101) { 0 }))
    whenever(reportResultsMock.beginReportResultAssembly(any())).thenAnswer {
      throw Status.ALREADY_EXISTS.asException()
    }
    job.execute()
    verify(reportResultsMock, times(0)).batchCreateReportResultAssembly(any())
    verify(reportResultsMock, times(0)).discardReportResult(any())
    verify(basicReportsMock, times(0)).failBasicReport(any())
    verify(reportResultsMock)
      .cleanupReportResultAssemblies(
        cleanupReportResultAssembliesRequest {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
        }
      )
  }

  @Test
  fun `execute bounds write batches by varying window counts`(): Unit = runBlocking {
    val basicReport = stubBasicReportForAssembly()
    val windowCounts = List(101) { if (it % 2 == 0) 1 else 99 }
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(windowCounts, List(windowCounts.size) { 0 }))

    job.execute()

    val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verify(reportResultsMock, times(4)).batchCreateReportResultAssembly(captor.capture())
    assertThat(captor.allValues.map { it.requestsCount }).containsExactly(49, 48, 3, 1).inOrder()
    val results = captor.allValues.flatMap { it.requestsList }.map { it.reportingSetResult }
    assertThat(results.map { it.dimension.externalReportingSetId })
      .containsExactlyElementsIn((0..100).map { "set$it" })
      .inOrder()
    assertThat(results.map { it.reportingWindowResultsCount })
      .containsExactlyElementsIn(windowCounts)
      .inOrder()
    assertThat(
        results
          .flatMap { it.reportingWindowResultsList }
          .map { it.value.unprocessedReportResultValues.nonCumulativeResults.reach.value }
      )
      .containsExactlyElementsIn(List(windowCounts.sum()) { 1L })
    assertThat(captor.allValues.map { it.finalBatch })
      .containsExactly(false, false, false, true)
      .inOrder()
    assertThat(captor.allValues.map { it.externalBasicReportId }.toSet())
      .containsExactly(basicReport.externalBasicReportId)
  }

  @Test
  fun `execute preserves original batch boundaries when mutation splitting large histograms`():
    Unit = runBlocking {
    val basicReport = stubBasicReportForAssembly()
    val windowCounts = List(200) { index -> if (index < 12 || index in 94..105) 160 else 1 }
    val histogramBinCounts = List(200) { index -> if (index in 94..105) 110 else 0 }
    whenever(reportsMock.getReport(any()))
      .thenReturn(
        manyReportingSetResultsReport(windowCounts, histogramBinCounts = histogramBinCounts)
      )

    job.execute()

    val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verify(reportResultsMock, times(3)).batchCreateReportResultAssembly(captor.capture())
    for (batch in captor.allValues) {
      assertThat(batch.serializedSize).isLessThan(3 * 1024 * 1024)
    }
    assertThat(captor.allValues.map { it.requestsCount }).containsExactly(96, 4, 100).inOrder()
    val results = captor.allValues.flatMap { it.requestsList }.map { it.reportingSetResult }
    assertThat(results.map { it.dimension.externalReportingSetId })
      .containsExactlyElementsIn((0..199).map { "set$it" })
      .inOrder()
    assertThat(results.map { it.reportingWindowResultsCount })
      .containsExactlyElementsIn(windowCounts)
      .inOrder()
    for ((index, result) in results.withIndex()) {
      for (window in result.reportingWindowResultsList) {
        val values = window.value.unprocessedReportResultValues.nonCumulativeResults
        val bins = histogramBinCounts[index]
        assertThat(values.reach.value).isEqualTo(if (bins == 0) 1L else 10_000_000L * bins)
        assertThat(values.frequencyHistogram.binResultsMap.keys).containsExactlyElementsIn(1..bins)
        assertThat(values.frequencyHistogram.binResultsMap.values.map { it.value })
          .containsExactlyElementsIn(List(bins) { if ((it + 1) % 2 == 0) 10_000_000 else -50_000 })
        assertThat(
            values.frequencyHistogram.binResultsMap.values.map {
              it.univariateStatistics.standardDeviation
            }
          )
          .containsExactlyElementsIn(List(bins) { 100_000.0 })
      }
    }
    assertThat(captor.allValues.map { it.externalBasicReportId }.toSet())
      .containsExactly(basicReport.externalBasicReportId)
    assertThat(captor.allValues.map { it.finalBatch }).containsExactly(false, false, true).inOrder()
  }

  @Test
  fun `execute preserves wide frequency histograms in estimated mutation batches`(): Unit =
    runBlocking {
      stubBasicReportForAssembly()
      val windowCounts = List(251) { 9 }
      whenever(reportsMock.getReport(any()))
        .thenReturn(manyReportingSetResultsReport(windowCounts, List(windowCounts.size) { 100 }))

      job.execute()

      val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verify(reportResultsMock, times(3)).batchCreateReportResultAssembly(captor.capture())
      assertThat(captor.allValues.map { it.requestsCount }).containsExactly(100, 100, 51).inOrder()
      // Large and negative noisy counts need more bytes than small positive counts. This
      // representative batch leaves at least 1 MiB below the default gRPC receive limit;
      // production batching uses result and estimated mutation counts.
      for (batch in captor.allValues) {
        assertThat(batch.serializedSize).isLessThan(3 * 1024 * 1024)
      }
      val results = captor.allValues.flatMap { it.requestsList }.map { it.reportingSetResult }
      assertThat(results.map { it.dimension.externalReportingSetId })
        .containsExactlyElementsIn((0..250).map { "set$it" })
        .inOrder()
      assertThat(results.map { it.reportingWindowResultsCount })
        .containsExactlyElementsIn(windowCounts)
        .inOrder()
      for (window in results.flatMap { it.reportingWindowResultsList }) {
        val histogram =
          window.value.unprocessedReportResultValues.nonCumulativeResults.frequencyHistogram
        assertThat(histogram.binResultsMap.keys).containsExactlyElementsIn(1..100)
        assertThat(histogram.binResultsMap.values.map { it.value })
          .containsExactlyElementsIn(List(100) { if ((it + 1) % 2 == 0) 10_000_000 else -50_000 })
        assertThat(histogram.binResultsMap.values.map { it.univariateStatistics.standardDeviation })
          .containsExactlyElementsIn(List(100) { 100_000.0 })
      }
      assertThat(captor.allValues.map { it.finalBatch })
        .containsExactly(false, false, true)
        .inOrder()
    }

  @Test
  fun `execute bounds requests with 255 bin frequency histograms`(): Unit = runBlocking {
    stubBasicReportForAssembly()
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(List(101) { 2 }, List(101) { 255 }))

    job.execute()

    val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verify(reportResultsMock, times(2)).batchCreateReportResultAssembly(captor.capture())
    assertThat(captor.allValues.map { it.requestsCount }).containsExactly(100, 1).inOrder()
    for (batch in captor.allValues) {
      assertThat(batch.serializedSize).isLessThan(3 * 1024 * 1024)
    }
    val results = captor.allValues.flatMap { it.requestsList }.map { it.reportingSetResult }
    assertThat(results.map { it.dimension.externalReportingSetId })
      .containsExactlyElementsIn((0..100).map { "set$it" })
      .inOrder()
    val windows = results.flatMap { it.reportingWindowResultsList }
    assertThat(windows).hasSize(202)
    for (window in windows) {
      val histogram =
        window.value.unprocessedReportResultValues.nonCumulativeResults.frequencyHistogram
      assertThat(histogram.binResultsMap.keys).containsExactlyElementsIn(1..255)
      assertThat(histogram.binResultsMap.values.map { it.value })
        .containsExactlyElementsIn(List(255) { if ((it + 1) % 2 == 0) 10_000_000 else -50_000 })
    }
    assertThat(captor.allValues.map { it.finalBatch }).containsExactly(false, true).inOrder()
  }

  @Test
  fun `execute permits one result above the target mutation budget within the hard limit`(): Unit =
    runBlocking {
      stubBasicReportForAssembly()
      whenever(reportsMock.getReport(any()))
        .thenReturn(manyReportingSetResultsReport(listOf(1, 3290, 1), List(3) { 0 }))

      job.execute()

      val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verify(reportResultsMock, times(3)).batchCreateReportResultAssembly(captor.capture())
      assertThat(captor.allValues.map { it.requestsCount }).containsExactly(1, 1, 1).inOrder()
      assertThat(
          captor.allValues.map {
            it.requestsList.single().reportingSetResult.reportingWindowResultsCount
          }
        )
        .containsExactly(1, 3290, 1)
        .inOrder()
      assertThat(captor.allValues.map { it.finalBatch })
        .containsExactly(false, false, true)
        .inOrder()
      verify(reportResultsMock, never()).discardReportResult(any())
    }

  @Test
  fun `execute rejects a result exceeding the transaction window budget before writing batches`():
    Unit = runBlocking {
    stubBasicReportForAssembly()
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(listOf(1, 3291), List(2) { 0 }))

    job.execute()

    verify(reportResultsMock, never()).batchCreateReportResultAssembly(any())
    verify(reportResultsMock).discardReportResult(any())
    assertThat(reportAssemblyLog()).contains("xmm.outcome=failed")
  }

  @Test
  fun `execute persists bounded batches and associates only the final batch`(): Unit = runBlocking {
    val basicReport = stubBasicReportForAssembly()
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(List(101) { 1 }, List(101) { 0 }))
    job.execute()
    val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verify(reportResultsMock, times(2)).batchCreateReportResultAssembly(captor.capture())
    assertThat(captor.allValues.map { it.requestsCount }).containsExactly(100, 1).inOrder()
    assertThat(captor.firstValue.finalBatch).isFalse()
    assertThat(captor.firstValue.externalBasicReportId).isEqualTo(basicReport.externalBasicReportId)
    assertThat(captor.secondValue.finalBatch).isTrue()
    assertThat(captor.secondValue.externalBasicReportId)
      .isEqualTo(basicReport.externalBasicReportId)
    val results = captor.allValues.flatMap { it.requestsList }.map { it.reportingSetResult }
    assertThat(results.map { it.dimension.externalReportingSetId }.toSet())
      .containsExactlyElementsIn((0..100).map { "set$it" })
    assertThat(results.map { it.reportingWindowResultsCount })
      .containsExactlyElementsIn(List(101) { 1 })
    assertThat(
        results.map {
          it.reportingWindowResultsList
            .single()
            .value
            .unprocessedReportResultValues
            .nonCumulativeResults
            .reach
            .value
        }
      )
      .containsExactlyElementsIn(List(101) { 1L })
  }

  @Test
  fun `execute stops on failed batch without sending report association`(): Unit = runBlocking {
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(List(101) { 1 }, List(101) { 0 }))
    whenever(reportResultsMock.batchCreateReportResultAssembly(any())).thenAnswer {
      throw Status.UNAVAILABLE.asException()
    }
    job.execute()
    val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verify(reportResultsMock).batchCreateReportResultAssembly(captor.capture())
    assertThat(captor.firstValue.finalBatch).isFalse()
    assertThat(reportAssemblyLog()).contains("xmm.outcome=failed")
  }

  @Test
  fun `execute discards committed prefix after later batch failure and retries without orphans`():
    Unit = runBlocking {
    stubBasicReportForAssembly()
    whenever(reportsMock.getReport(any()))
      .thenReturn(manyReportingSetResultsReport(List(101) { 1 }, List(101) { 0 }))
    val trees = mutableMapOf<Long, MutableList<CreateReportingSetResultRequest>>()
    var nextId = 1L
    var associatedId: Long? = null
    whenever(reportResultsMock.beginReportResultAssembly(any())).thenAnswer { invocation ->
      val request: BeginReportResultAssemblyRequest = invocation.getArgument(0)
      val id = nextId++
      trees[id] = mutableListOf()
      request.reportResult.copy {
        cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId
        externalReportResultId = id
      }
    }
    var failed = false
    whenever(reportResultsMock.batchCreateReportResultAssembly(any())).thenAnswer { invocation ->
      val request: BatchCreateReportResultAssemblyRequest = invocation.getArgument(0)
      if (request.finalBatch && !failed) {
        assertThat(trees.getValue(request.externalReportResultId)).hasSize(100)
        failed = true
        throw Status.UNAVAILABLE.asException()
      }
      trees.getValue(request.externalReportResultId) += request.requestsList
      if (request.finalBatch) associatedId = request.externalReportResultId
      BatchCreateReportingSetResultsResponse.getDefaultInstance()
    }
    whenever(reportResultsMock.discardReportResult(any())).thenAnswer { invocation ->
      val request: DiscardReportResultRequest = invocation.getArgument(0)
      if (request.externalReportResultId != associatedId)
        trees.remove(request.externalReportResultId)
      Empty.getDefaultInstance()
    }

    job.execute()
    assertThat(trees).isEmpty()
    assertThat(associatedId).isNull()
    job.execute()

    assertThat(trees.keys).containsExactly(2L)
    assertThat(associatedId).isEqualTo(2L)
    assertThat(trees.getValue(2L).map { it.reportingSetResult.dimension.externalReportingSetId })
      .containsExactlyElementsIn((0..100).map { "set$it" })
    verify(reportResultsMock)
      .discardReportResult(
        discardReportResultRequest {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = 1L
        }
      )
  }

  @Test
  fun `execute preserves associated results when final batch response is lost`(): Unit =
    runBlocking {
      stubBasicReportForAssembly()
      whenever(reportsMock.getReport(any()))
        .thenReturn(manyReportingSetResultsReport(List(101) { 1 }, List(101) { 0 }))
      val committed = mutableListOf<CreateReportingSetResultRequest>()
      var associated = false
      whenever(reportResultsMock.batchCreateReportResultAssembly(any())).thenAnswer { invocation ->
        val request: BatchCreateReportResultAssemblyRequest = invocation.getArgument(0)
        committed += request.requestsList
        if (request.finalBatch) {
          associated = true
          throw Status.UNAVAILABLE.asException()
        }
        BatchCreateReportingSetResultsResponse.getDefaultInstance()
      }
      whenever(reportResultsMock.discardReportResult(any())).thenAnswer {
        if (!associated) committed.clear()
        Empty.getDefaultInstance()
      }

      job.execute()

      verify(reportResultsMock).discardReportResult(any())
      assertThat(associated).isTrue()
      assertThat(committed.map { it.reportingSetResult.dimension.externalReportingSetId })
        .containsExactlyElementsIn((0..100).map { "set$it" })
      verify(basicReportsMock, times(0)).failBasicReport(any())
    }

  @Test
  fun `execute associates an empty successful result set`(): Unit = runBlocking {
    val basicReport = stubBasicReportForAssembly()
    whenever(reportsMock.getReport(any())).thenReturn(REPORT)
    job.execute()
    val captor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verify(reportResultsMock).batchCreateReportResultAssembly(captor.capture())
    assertThat(captor.firstValue.requestsCount).isEqualTo(0)
    assertThat(captor.firstValue.externalBasicReportId).isEqualTo(basicReport.externalBasicReportId)
  }

  @Test
  fun `execute transforms and persists results when report for basic report is SUCCEEDED`(): Unit =
    runBlocking {
      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          reportingInterval =
            ReportKt.reportingInterval {
              reportStart = dateTime {
                year = 2025
                month = 1
                day = 6
                timeZone = timeZone { id = "America/Los_Angeles" }
              }
              reportEnd = date {
                year = 2025
                month = 1
                day = 2
              }
            }

          val reportingSetResult1Attribute =
            ReportKt.MetricCalculationResultKt.resultAttribute {
              groupingPredicates += "person.gender == 1"
              groupingPredicates += "person.age_group == 1"
              filter =
                "((banner_ad != null && banner_ad.viewable == true) || (video_ad != null && video_ad.viewed_fraction == 1.0)) && (person.age_group == 1)"
            }

          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                reportingSetResult1Attribute.copy {
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }

              resultAttributes +=
                reportingSetResult1Attribute.copy {
                  metricSpec = metricSpec {
                    impressionCount = MetricSpecKt.impressionCountParams {}
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    impressionCount = MetricResultKt.impressionCountResult { value = 1L }
                  }
                }

              resultAttributes +=
                reportingSetResult1Attribute.copy {
                  metricSpec = metricSpec {
                    impressionCount = MetricSpecKt.impressionCountParams {}
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736755200 }
                    endTime = timestamp { seconds = 1737360000 }
                  }
                  metricResult = metricResult {
                    impressionCount = MetricResultKt.impressionCountResult { value = 1L }
                  }
                }

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  groupingPredicates += "person.gender == 1"
                  groupingPredicates += "person.age_group == 2"
                  filter =
                    "((banner_ad != null && banner_ad.viewable == true) || (video_ad != null && video_ad.viewed_fraction == 1.0)) && (person.age_group == 1)"
                  metricSpec = metricSpec {
                    impressionCount = MetricSpecKt.impressionCountParams {}
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    impressionCount = MetricResultKt.impressionCountResult { value = 1L }
                  }
                }
            }

          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    POPULATION_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  groupingPredicates += "person.gender == 1"
                  groupingPredicates += "person.age_group == 1"
                  metricSpec = metricSpec {
                    populationCount = MetricSpecKt.populationCountParams {}
                  }
                  filter = "person.age_group == 1"
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    populationCount = MetricResultKt.populationCountResult { value = 1000L }
                  }
                }

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  groupingPredicates += "person.gender == 1"
                  groupingPredicates += "person.age_group == 2"
                  metricSpec = metricSpec {
                    populationCount = MetricSpecKt.populationCountParams {}
                  }
                  filter = "person.age_group == 1"
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    populationCount = MetricResultKt.populationCountResult { value = 2000L }
                  }
                }
            }

          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                reportingSetResult1Attribute.copy {
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }

              resultAttributes +=
                reportingSetResult1Attribute.copy {
                  metricSpec = metricSpec {
                    impressionCount = MetricSpecKt.impressionCountParams {}
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    impressionCount = MetricResultKt.impressionCountResult { value = 1L }
                  }
                }

              resultAttributes +=
                reportingSetResult1Attribute.copy {
                  metricSpec = metricSpec {
                    populationCount = MetricSpecKt.populationCountParams {}
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    populationCount = MetricResultKt.populationCountResult { value = 1000L }
                  }
                }
            }

          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    TOTAL_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  groupingPredicates += "person.gender == 1"
                  groupingPredicates += "person.age_group == 1"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  filter =
                    "((banner_ad != null && banner_ad.viewable == true) || (video_ad != null && video_ad.viewed_fraction == 1.0)) && (person.age_group == 2)"
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }

          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  groupingPredicates += "person.gender == 1"
                  groupingPredicates += "person.age_group == 1"
                  metricSpec = metricSpec {
                    populationCount = MetricSpecKt.populationCountParams {}
                  }
                  filter = "person.age_group == 2"
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    populationCount = MetricResultKt.populationCountResult { value = 3000L }
                  }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      val basicReport = basicReport {
        cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
        externalReportId = "1234"
        externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
        details = basicReportDetails {
          effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
            externalImpressionQualificationFilterId = "IQF"
            filterSpecs += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
          effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
            filterSpecs += impressionQualificationFilterSpec {
              mediaType = MediaType.VIDEO
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "video_ad.viewed_fraction"
                  value = EventTemplateFieldKt.fieldValue { floatValue = 1.0f }
                }
              }
            }
            filterSpecs += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
          reportingInterval = reportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 1
              day = 6
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2025
              month = 1
              day = 2
            }
          }
          resultGroupSpecs += resultGroupSpec {
            dimensionSpec = dimensionSpec {
              grouping =
                DimensionSpecKt.grouping {
                  eventTemplateFields += "person.gender"
                  eventTemplateFields += "person.age_group"
                }
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "person.age_group"
                  value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
              }
            }
          }
          resultGroupSpecs += resultGroupSpec {
            dimensionSpec = dimensionSpec {
              grouping =
                DimensionSpecKt.grouping {
                  eventTemplateFields += "person.gender"
                  eventTemplateFields += "person.age_group"
                }
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "person.age_group"
                  value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
                }
              }
            }
          }
        }
      }

      stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

      job.execute()

      assertReportCreatedPageRequested()

      verifyProtoArgument(reportsMock, ReportsCoroutineImplBase::getReport)
        .isEqualTo(
          getReportRequest {
            name = ReportKey(CMMS_MEASUREMENT_CONSUMER_ID, basicReport.externalReportId).toName()
          }
        )

      verify(basicReportsMock, times(0)).failBasicReport(any())

      verifyProtoArgument(
          reportResultsMock,
          ReportResultsCoroutineImplBase::beginReportResultAssembly,
        )
        .ignoringFields(BeginReportResultAssemblyRequest.REQUEST_ID_FIELD_NUMBER)
        .isEqualTo(
          beginReportResultAssemblyRequest {
            externalBasicReportId = basicReport.externalBasicReportId
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            reportResult = reportResult { reportStart = report.reportingInterval.reportStart }
          }
        )
      verifyProtoArgument(
          reportResultsMock,
          ReportResultsCoroutineImplBase::batchCreateReportResultAssembly,
        )
        .ignoringRepeatedFieldOrderOfFieldDescriptors(REPORTING_SET_RESULT_UNORDERED_LISTS)
        .isEqualTo(
          batchCreateReportResultAssemblyRequest {
            finalBatch = true
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalReportResultId = EXTERNAL_REPORT_RESULT_ID
            externalBasicReportId = basicReport.externalBasicReportId
            requests += createReportingSetResultRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalReportResultId = EXTERNAL_REPORT_RESULT_ID
              reportingSetResult = reportingSetResult {
                dimension =
                  ReportingSetResultKt.dimension {
                    externalReportingSetId = PRIMITIVE_REPORTING_SET.externalReportingSetId
                    vennDiagramRegionType = ReportingSetResult.Dimension.VennDiagramRegionType.UNION
                    custom = true
                    metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                    grouping =
                      ReportingSetResultKt.DimensionKt.grouping {
                        valueByPath["person.age_group"] =
                          EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                        valueByPath["person.gender"] =
                          EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }
                    eventFilters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  }
                populationSize = 1000
                reportingWindowResults +=
                  ReportingSetResultKt.reportingWindowEntry {
                    key =
                      ReportingSetResultKt.reportingWindow {
                        nonCumulativeStart = date {
                          year = 2025
                          month = 1
                          day = 6
                        }
                        end = date {
                          year = 2025
                          month = 1
                          day = 13
                        }
                      }

                    value =
                      ReportingSetResultKt.reportingWindowResult {
                        unprocessedReportResultValues =
                          ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                            cumulativeResults =
                              ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                                .noisyMetricSet {
                                  reach =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .reachResult { value = 1 }
                                  impressionCount =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .impressionCountResult { value = 1 }
                                }
                            nonCumulativeResults =
                              ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                                .noisyMetricSet {
                                  reach =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .reachResult { value = 1 }
                                  impressionCount =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .impressionCountResult { value = 1 }
                                }
                          }
                      }
                  }
                reportingWindowResults +=
                  ReportingSetResultKt.reportingWindowEntry {
                    key =
                      ReportingSetResultKt.reportingWindow {
                        nonCumulativeStart = date {
                          year = 2025
                          month = 1
                          day = 13
                        }
                        end = date {
                          year = 2025
                          month = 1
                          day = 20
                        }
                      }
                    value =
                      ReportingSetResultKt.reportingWindowResult {
                        unprocessedReportResultValues =
                          ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                            nonCumulativeResults =
                              ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                                .noisyMetricSet {
                                  impressionCount =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .impressionCountResult { value = 1 }
                                }
                          }
                      }
                  }
              }
            }
            requests += createReportingSetResultRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalReportResultId = EXTERNAL_REPORT_RESULT_ID
              reportingSetResult = reportingSetResult {
                populationSize = 2000
                dimension =
                  ReportingSetResultKt.dimension {
                    externalReportingSetId = PRIMITIVE_REPORTING_SET.externalReportingSetId
                    vennDiagramRegionType = ReportingSetResult.Dimension.VennDiagramRegionType.UNION
                    custom = true
                    metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                    grouping =
                      ReportingSetResultKt.DimensionKt.grouping {
                        valueByPath["person.age_group"] =
                          EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
                        valueByPath["person.gender"] =
                          EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }
                    eventFilters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  }
                reportingWindowResults +=
                  ReportingSetResultKt.reportingWindowEntry {
                    key =
                      ReportingSetResultKt.reportingWindow {
                        nonCumulativeStart = date {
                          year = 2025
                          month = 1
                          day = 6
                        }
                        end = date {
                          year = 2025
                          month = 1
                          day = 13
                        }
                      }
                    value =
                      ReportingSetResultKt.reportingWindowResult {
                        unprocessedReportResultValues =
                          ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                            nonCumulativeResults =
                              ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                                .noisyMetricSet {
                                  impressionCount =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .impressionCountResult { value = 1 }
                                }
                          }
                      }
                  }
              }
            }
            requests += createReportingSetResultRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalReportResultId = EXTERNAL_REPORT_RESULT_ID
              reportingSetResult = reportingSetResult {
                populationSize = 3000
                dimension =
                  ReportingSetResultKt.dimension {
                    externalReportingSetId = COMPOSITE_REPORTING_SET.externalReportingSetId
                    vennDiagramRegionType = ReportingSetResult.Dimension.VennDiagramRegionType.UNION
                    custom = true
                    metricFrequencySpec = metricFrequencySpec { total = true }
                    grouping =
                      ReportingSetResultKt.DimensionKt.grouping {
                        valueByPath["person.age_group"] =
                          EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                        valueByPath["person.gender"] =
                          EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }
                    eventFilters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
                      }
                    }
                  }
                reportingWindowResults +=
                  ReportingSetResultKt.reportingWindowEntry {
                    key =
                      ReportingSetResultKt.reportingWindow {
                        end = date {
                          year = 2025
                          month = 1
                          day = 13
                        }
                      }
                    value =
                      ReportingSetResultKt.reportingWindowResult {
                        unprocessedReportResultValues =
                          ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                            cumulativeResults =
                              ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                                .noisyMetricSet {
                                  reach =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .reachResult { value = 1 }
                                }
                          }
                      }
                  }
              }
            }
          }
        )

      val traceLog = reportAssemblyLog()
      assertThat(traceLog).contains("event=reporting.basic_report.assemble_results")
      assertThat(traceLog).contains("xmm.report.state=SUCCEEDED")
      assertThat(traceLog).contains("xmm.outcome=succeeded")
    }

  @Test
  fun `execute assembles results from bounded calculation specification batches`(): Unit =
    runBlocking {
      val specIds = (0..1000).map { "referenced-spec-$it" }
      val report =
        REPORT.copy {
          metricCalculationResults +=
            specIds.map { specId ->
              ReportKt.metricCalculationResult {
                metricCalculationSpec =
                  MetricCalculationSpecKey(CMMS_MEASUREMENT_CONSUMER_ID, specId).toName()
                reportingSet = COMPOSITE_REPORTING_SET_NAME
                resultAttributes +=
                  ReportKt.MetricCalculationResultKt.resultAttribute {
                    filter = "banner_ad != null && banner_ad.viewable == true"
                    metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                    timeInterval = interval {
                      startTime = timestamp { seconds = 1736150400 }
                      endTime = timestamp { seconds = 1736755200 }
                    }
                    metricResult = metricResult {
                      reach = MetricResultKt.reachResult { value = 1L }
                    }
                  }
              }
            }
          metricCalculationResults += metricCalculationResults.first()
        }
      whenever(reportsMock.getReport(any())).thenReturn(report)
      whenever(metricCalculationSpecsMock.batchGetMetricCalculationSpecs(any())).thenAnswer {
        invocation ->
        val request: BatchGetMetricCalculationSpecsRequest = invocation.getArgument(0)
        batchGetMetricCalculationSpecsResponse {
          metricCalculationSpecs +=
            request.externalMetricCalculationSpecIdsList.reversed().map { specId ->
              CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.copy {
                externalMetricCalculationSpecId = specId
              }
            }
        }
      }

      job.execute()

      val specCaptor = argumentCaptor<BatchGetMetricCalculationSpecsRequest>()
      verifyBlocking(metricCalculationSpecsMock, times(2)) {
        batchGetMetricCalculationSpecs(specCaptor.capture())
      }
      assertThat(specCaptor.allValues.map { it.externalMetricCalculationSpecIdsCount })
        .containsExactly(1000, 1)
        .inOrder()
      assertThat(specCaptor.allValues.flatMap { it.externalMetricCalculationSpecIdsList })
        .containsExactlyElementsIn(specIds)
        .inOrder()
      assertThat(specCaptor.allValues.map { it.cmmsMeasurementConsumerId }.toSet())
        .containsExactly(CMMS_MEASUREMENT_CONSUMER_ID)
      verify(metricCalculationSpecsMock, times(0)).listMetricCalculationSpecs(any())
      verify(basicReportsMock, times(0)).failBasicReport(any())
      val resultCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(resultCaptor.capture())
      }
      assertThat(
          resultCaptor.firstValue.requestsList
            .single()
            .reportingSetResult
            .dimension
            .metricFrequencySpec
        )
        .isEqualTo(metricFrequencySpec { weekly = DayOfWeek.MONDAY })
    }

  @Test
  fun `execute skips calculation specification lookup when report has no results`(): Unit =
    runBlocking {
      val basicReport = INTERNAL_BASIC_REPORT.copy { externalBasicReportId = "empty-results" }
      stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

      job.execute()

      verify(metricCalculationSpecsMock, times(0)).batchGetMetricCalculationSpecs(any())
      verify(metricCalculationSpecsMock, times(0)).listMetricCalculationSpecs(any())
      verify(reportResultsMock, times(1)).beginReportResultAssembly(any())
      assertReportAssemblySpan(basicReport, "succeeded", null, null)
    }

  @Test
  fun `execute transforms and persists results when effective IQFs doesn't match original`(): Unit =
    runBlocking {
      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          reportingInterval =
            ReportKt.reportingInterval {
              reportStart = dateTime {
                year = 2025
                month = 1
                day = 6
                timeZone = timeZone { id = "America/Los_Angeles" }
              }
              reportEnd = date {
                year = 2025
                month = 1
                day = 2
              }
            }

          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    POPULATION_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  metricSpec = metricSpec {
                    populationCount = MetricSpecKt.populationCountParams {}
                  }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult {
                    populationCount = MetricResultKt.populationCountResult { value = 1000L }
                  }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      val basicReport = basicReport {
        cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
        externalReportId = "1234"
        externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
        details = basicReportDetails {
          effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
            externalImpressionQualificationFilterId = "IQF"
            filterSpecs += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
          reportingInterval = reportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 1
              day = 6
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2025
              month = 1
              day = 2
            }
          }
          resultGroupSpecs += resultGroupSpec { dimensionSpec = DimensionSpec.getDefaultInstance() }
        }
      }

      stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

      job.execute()

      assertReportCreatedPageRequested()

      verifyProtoArgument(reportsMock, ReportsCoroutineImplBase::getReport)
        .isEqualTo(
          getReportRequest {
            name = ReportKey(CMMS_MEASUREMENT_CONSUMER_ID, basicReport.externalReportId).toName()
          }
        )

      verify(basicReportsMock, times(0)).failBasicReport(any())

      verifyProtoArgument(
          reportResultsMock,
          ReportResultsCoroutineImplBase::beginReportResultAssembly,
        )
        .ignoringFields(BeginReportResultAssemblyRequest.REQUEST_ID_FIELD_NUMBER)
        .isEqualTo(
          beginReportResultAssemblyRequest {
            externalBasicReportId = basicReport.externalBasicReportId
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            reportResult = reportResult { reportStart = report.reportingInterval.reportStart }
          }
        )
      verifyProtoArgument(
          reportResultsMock,
          ReportResultsCoroutineImplBase::batchCreateReportResultAssembly,
        )
        .ignoringRepeatedFieldOrderOfFieldDescriptors(REPORTING_SET_RESULT_UNORDERED_LISTS)
        .isEqualTo(
          batchCreateReportResultAssemblyRequest {
            finalBatch = true
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalReportResultId = EXTERNAL_REPORT_RESULT_ID
            externalBasicReportId = basicReport.externalBasicReportId
            requests += createReportingSetResultRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalReportResultId = EXTERNAL_REPORT_RESULT_ID
              reportingSetResult = reportingSetResult {
                dimension =
                  ReportingSetResultKt.dimension {
                    grouping = ReportingSetResult.Dimension.Grouping.getDefaultInstance()
                    externalReportingSetId = PRIMITIVE_REPORTING_SET.externalReportingSetId
                    vennDiagramRegionType = ReportingSetResult.Dimension.VennDiagramRegionType.UNION
                    externalImpressionQualificationFilterId = "IQF"
                    metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  }
                populationSize = 1000
                reportingWindowResults +=
                  ReportingSetResultKt.reportingWindowEntry {
                    key =
                      ReportingSetResultKt.reportingWindow {
                        nonCumulativeStart = date {
                          year = 2025
                          month = 1
                          day = 6
                        }
                        end = date {
                          year = 2025
                          month = 1
                          day = 13
                        }
                      }

                    value =
                      ReportingSetResultKt.reportingWindowResult {
                        unprocessedReportResultValues =
                          ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                            nonCumulativeResults =
                              ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                                .noisyMetricSet {
                                  reach =
                                    ReportingSetResultKt.ReportingWindowResultKt
                                      .NoisyReportResultValuesKt
                                      .NoisyMetricSetKt
                                      .reachResult { value = 1 }
                                }
                          }
                      }
                  }
              }
            }
          }
        )
    }

  @Test
  fun `execute creates 2 reporting set results for 2 different reporting sets`(): Unit =
    runBlocking {
      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          metricCalculationResults.clear()
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    PRIMITIVE_REPORTING_SET_2.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      job.execute()

      val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(requestCaptor.capture())
      }
      assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(2)
    }

  @Test
  fun `execute sets custom when results for custom IQF`(): Unit = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        details =
          INTERNAL_BASIC_REPORT.details.copy {
            effectiveImpressionQualificationFilters.clear()
            effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
              filterSpecs += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
          }
      }

    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
    assertThat(requestCaptor.firstValue.requestsList.single().reportingSetResult.dimension.custom)
      .isTrue()
  }

  @Test
  fun `execute sets custom when results for non-custom IQF`(): Unit = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        details =
          INTERNAL_BASIC_REPORT.details.copy {
            effectiveImpressionQualificationFilters.clear()
            effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
              externalImpressionQualificationFilterId = "IQF"
              filterSpecs += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
          }
      }

    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
    assertThat(
        requestCaptor.firstValue.requestsList
          .single()
          .reportingSetResult
          .dimension
          .externalImpressionQualificationFilterId
      )
      .isEqualTo("IQF")
  }

  @Test
  fun `execute creates 2 reporting set results for 2 different IQFs`(): Unit = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        details =
          INTERNAL_BASIC_REPORT.details.copy {
            effectiveImpressionQualificationFilters.clear()
            effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
              externalImpressionQualificationFilterId = "IQF"
              filterSpecs += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
            effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
              filterSpecs += impressionQualificationFilterSpec {
                mediaType = MediaType.VIDEO
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "video_ad.viewed_fraction"
                    value = EventTemplateFieldKt.fieldValue { floatValue = 1.0f }
                  }
                }
              }
            }
          }
      }

    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "video_ad != null && video_ad.viewed_fraction == 1.0"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(2)
  }

  @Test
  fun `execute sets weekly metric frequency type when results for weekly spec`(): Unit =
    runBlocking {
      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          metricCalculationResults.clear()
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
          metricCalculationResults += metricCalculationResults.single()
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      job.execute()

      verifyProtoArgument(
          metricCalculationSpecsMock,
          MetricCalculationSpecsCoroutineImplBase::batchGetMetricCalculationSpecs,
        )
        .isEqualTo(
          batchGetMetricCalculationSpecsRequest {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalMetricCalculationSpecIds +=
              CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId
          }
        )
      verify(metricCalculationSpecsMock, times(0)).listMetricCalculationSpecs(any())

      val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(requestCaptor.capture())
      }
      assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
      assertThat(
          requestCaptor.firstValue.requestsList
            .single()
            .reportingSetResult
            .dimension
            .metricFrequencySpec
        )
        .isEqualTo(metricFrequencySpec { weekly = DayOfWeek.MONDAY })
    }

  @Test
  fun `execute sets total metric frequency type when results for total spec`(): Unit = runBlocking {
    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  TOTAL_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
    assertThat(
        requestCaptor.firstValue.requestsList
          .single()
          .reportingSetResult
          .dimension
          .metricFrequencySpec
      )
      .isEqualTo(metricFrequencySpec { total = true })
  }

  @Test
  fun `execute sets groupings when results has several groupings`(): Unit = runBlocking {
    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                groupingPredicates += "person.gender == 1"
                groupingPredicates += "person.age_group == 1"
                groupingPredicates += "person.social_grade_group == 1"
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
    assertThat(
        requestCaptor.firstValue.requestsList
          .single()
          .reportingSetResult
          .dimension
          .grouping
          .valueByPathMap
      )
      .containsExactly(
        "person.age_group",
        EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" },
        "person.gender",
        EventTemplateFieldKt.fieldValue { enumValue = "MALE" },
        "person.social_grade_group",
        EventTemplateFieldKt.fieldValue { enumValue = "A_B_C1" },
      )
  }

  @Test
  fun `execute doesn't set groupings when no groupings`(): Unit = runBlocking {
    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
    assertThat(
        requestCaptor.firstValue.requestsList
          .single()
          .reportingSetResult
          .dimension
          .grouping
          .valueByPathMap
      )
      .isEmpty()
  }

  @Test
  fun `execute sets event filters when results has filter with dimension spec component`(): Unit =
    runBlocking {
      val basicReport =
        INTERNAL_BASIC_REPORT.copy {
          details =
            INTERNAL_BASIC_REPORT.details.copy {
              effectiveImpressionQualificationFilters.clear()
              effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
                filterSpecs += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                  }
                }
              }
              resultGroupSpecs.clear()
              resultGroupSpecs += resultGroupSpec {
                dimensionSpec = dimensionSpec {
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "person.age_group"
                      value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                    }
                  }
                }
              }
            }
        }

      stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          metricCalculationResults.clear()
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter =
                    "(banner_ad != null && banner_ad.viewable == true) && (person.age_group == 1)"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      job.execute()

      val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(requestCaptor.capture())
      }
      assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
      assertThat(
          requestCaptor.firstValue.requestsList
            .single()
            .reportingSetResult
            .dimension
            .eventFiltersList
        )
        .ignoringRepeatedFieldOrderOfFieldDescriptors(REPORTING_SET_RESULT_UNORDERED_LISTS)
        .containsExactly(
          eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
        )
    }

  @Test
  fun `execute doesn't set event filters when results has no dimension spec component`(): Unit =
    runBlocking {
      val basicReport =
        INTERNAL_BASIC_REPORT.copy {
          details =
            INTERNAL_BASIC_REPORT.details.copy {
              effectiveImpressionQualificationFilters.clear()
              effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
                filterSpecs += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                  }
                }
              }
              resultGroupSpecs.clear()
              resultGroupSpecs += resultGroupSpec { dimensionSpec = dimensionSpec {} }
            }
        }

      stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })

      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          metricCalculationResults.clear()
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      job.execute()

      val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(requestCaptor.capture())
      }
      assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
      assertThat(
          requestCaptor.firstValue.requestsList
            .single()
            .reportingSetResult
            .dimension
            .eventFiltersList
        )
        .isEmpty()
    }

  @Test
  fun `execute processes all supported metric types correctly`(): Unit = runBlocking {
    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  TOTAL_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { impressionCount = MetricSpecKt.impressionCountParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult {
                  impressionCount =
                    MetricResultKt.impressionCountResult {
                      value = 5L
                      univariateStatistics = univariateStatistics { standardDeviation = 1.0 }
                    }
                }
              }
          }

        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult {
                  reach =
                    MetricResultKt.reachResult {
                      value = 1L
                      univariateStatistics = univariateStatistics { standardDeviation = 1.0 }
                    }
                }
              }
          }

        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { impressionCount = MetricSpecKt.impressionCountParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult {
                  impressionCount =
                    MetricResultKt.impressionCountResult {
                      value = 1L
                      univariateStatistics = univariateStatistics { standardDeviation = 1.0 }
                    }
                }
              }
            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec {
                  reachAndFrequency = MetricSpecKt.reachAndFrequencyParams {}
                }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult {
                  reachAndFrequency =
                    MetricResultKt.reachAndFrequencyResult {
                      reach =
                        MetricResultKt.reachResult {
                          value = 1L
                          univariateStatistics = univariateStatistics { standardDeviation = 1.0 }
                        }
                      frequencyHistogram =
                        MetricResultKt.histogramResult {
                          bins +=
                            MetricResultKt.HistogramResultKt.bin {
                              label = "1"
                              binResult = MetricResultKt.HistogramResultKt.binResult { value = 2.0 }
                              resultUnivariateStatistics = univariateStatistics {
                                standardDeviation = 1.0
                              }
                            }
                          bins +=
                            MetricResultKt.HistogramResultKt.bin {
                              label = "2"
                              binResult = MetricResultKt.HistogramResultKt.binResult { value = 4.0 }
                              resultUnivariateStatistics = univariateStatistics {
                                standardDeviation = 1.0
                              }
                            }
                          bins +=
                            MetricResultKt.HistogramResultKt.bin {
                              label = "3"
                              binResult = MetricResultKt.HistogramResultKt.binResult { value = 6.0 }
                              resultUnivariateStatistics = univariateStatistics {
                                standardDeviation = 1.0
                              }
                            }
                        }
                    }
                }
              }
          }

        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  POPULATION_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  PRIMITIVE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                metricSpec = metricSpec { populationCount = MetricSpecKt.populationCountParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult {
                  populationCount = MetricResultKt.populationCountResult { value = 1000L }
                }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(2)
    val totalReportingSetResult =
      requestCaptor.firstValue.requestsList
        .first {
          it.reportingSetResult.dimension.metricFrequencySpec.selectorCase ==
            MetricFrequencySpec.SelectorCase.TOTAL
        }
        .reportingSetResult

    assertThat(totalReportingSetResult.populationSize).isEqualTo(1000)
    assertThat(totalReportingSetResult.reportingWindowResultsList).hasSize(1)
    assertThat(totalReportingSetResult.reportingWindowResultsList[0])
      .isEqualTo(
        ReportingSetResultKt.reportingWindowEntry {
          key =
            ReportingSetResultKt.reportingWindow {
              end = date {
                year = 2025
                month = 1
                day = 13
              }
            }
          value =
            ReportingSetResultKt.reportingWindowResult {
              unprocessedReportResultValues =
                ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                  cumulativeResults =
                    ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                      .noisyMetricSet {
                        impressionCount =
                          ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                            .NoisyMetricSetKt
                            .impressionCountResult {
                              value = 5
                              univariateStatistics =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .univariateStatistics { standardDeviation = 1.0 }
                            }
                      }
                }
            }
        }
      )

    val weeklyReportingSetResult =
      requestCaptor.firstValue.requestsList
        .first {
          it.reportingSetResult.dimension.metricFrequencySpec.selectorCase ==
            MetricFrequencySpec.SelectorCase.WEEKLY
        }
        .reportingSetResult
    assertThat(weeklyReportingSetResult.populationSize).isEqualTo(1000)
    assertThat(weeklyReportingSetResult.reportingWindowResultsList).hasSize(1)
    assertThat(weeklyReportingSetResult.reportingWindowResultsList[0])
      .isEqualTo(
        ReportingSetResultKt.reportingWindowEntry {
          key =
            ReportingSetResultKt.reportingWindow {
              nonCumulativeStart = date {
                year = 2025
                month = 1
                day = 6
              }
              end = date {
                year = 2025
                month = 1
                day = 13
              }
            }
          value =
            ReportingSetResultKt.reportingWindowResult {
              unprocessedReportResultValues =
                ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                  cumulativeResults =
                    ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                      .noisyMetricSet {
                        reach =
                          ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                            .NoisyMetricSetKt
                            .reachResult {
                              value = 1
                              univariateStatistics =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .univariateStatistics { standardDeviation = 1.0 }
                            }
                      }
                  nonCumulativeResults =
                    ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                      .noisyMetricSet {
                        reach =
                          ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                            .NoisyMetricSetKt
                            .reachResult {
                              value = 1
                              univariateStatistics =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .univariateStatistics { standardDeviation = 1.0 }
                            }
                        frequencyHistogram =
                          ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                            .NoisyMetricSetKt
                            .histogramResult {
                              binResults[1] =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .HistogramResultKt
                                  .binResult {
                                    value = 2
                                    univariateStatistics =
                                      ReportingSetResultKt.ReportingWindowResultKt
                                        .NoisyReportResultValuesKt
                                        .NoisyMetricSetKt
                                        .univariateStatistics { standardDeviation = 1.0 }
                                  }
                              binResults[2] =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .HistogramResultKt
                                  .binResult {
                                    value = 4
                                    univariateStatistics =
                                      ReportingSetResultKt.ReportingWindowResultKt
                                        .NoisyReportResultValuesKt
                                        .NoisyMetricSetKt
                                        .univariateStatistics { standardDeviation = 1.0 }
                                  }
                              binResults[3] =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .HistogramResultKt
                                  .binResult {
                                    value = 6
                                    univariateStatistics =
                                      ReportingSetResultKt.ReportingWindowResultKt
                                        .NoisyReportResultValuesKt
                                        .NoisyMetricSetKt
                                        .univariateStatistics { standardDeviation = 1.0 }
                                  }
                            }
                        impressionCount =
                          ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                            .NoisyMetricSetKt
                            .impressionCountResult {
                              value = 1
                              univariateStatistics =
                                ReportingSetResultKt.ReportingWindowResultKt
                                  .NoisyReportResultValuesKt
                                  .NoisyMetricSetKt
                                  .univariateStatistics { standardDeviation = 1.0 }
                            }
                      }
                }
            }
        }
      )
  }

  @Test
  fun `execute sets both cumulative and noncumulative for report result value`(): Unit =
    runBlocking {
      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          metricCalculationResults.clear()
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      job.execute()

      val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(requestCaptor.capture())
      }
      assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
      val reportingSetResultEntry: ReportingSetResult =
        requestCaptor.firstValue.requestsList.single().reportingSetResult
      assertThat(reportingSetResultEntry.reportingWindowResultsList).hasSize(1)
      assertThat(reportingSetResultEntry.reportingWindowResultsList[0])
        .isEqualTo(
          ReportingSetResultKt.reportingWindowEntry {
            key =
              ReportingSetResultKt.reportingWindow {
                nonCumulativeStart = date {
                  year = 2025
                  month = 1
                  day = 6
                }
                end = date {
                  year = 2025
                  month = 1
                  day = 13
                }
              }
            value =
              ReportingSetResultKt.reportingWindowResult {
                unprocessedReportResultValues =
                  ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                    cumulativeResults =
                      ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                        .noisyMetricSet {
                          reach =
                            ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                              .NoisyMetricSetKt
                              .reachResult { value = 1 }
                        }
                    nonCumulativeResults =
                      ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                        .noisyMetricSet {
                          reach =
                            ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                              .NoisyMetricSetKt
                              .reachResult { value = 1 }
                        }
                  }
              }
          }
        )
    }

  @Test
  fun `execute sets only end date when cumulative only`(): Unit = runBlocking {
    val report =
      REPORT.copy {
        state = Report.State.SUCCEEDED
        metricCalculationResults.clear()
        metricCalculationResults +=
          ReportKt.metricCalculationResult {
            metricCalculationSpec =
              MetricCalculationSpecKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                )
                .toName()

            reportingSet =
              ReportingSetKey(
                  CMMS_MEASUREMENT_CONSUMER_ID,
                  COMPOSITE_REPORTING_SET.externalReportingSetId,
                )
                .toName()

            resultAttributes +=
              ReportKt.MetricCalculationResultKt.resultAttribute {
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                timeInterval = interval {
                  startTime = timestamp { seconds = 1736150400 }
                  endTime = timestamp { seconds = 1736755200 }
                }
                metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
              }
          }
      }

    whenever(reportsMock.getReport(any())).thenReturn(report)

    job.execute()

    val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
    verifyBlocking(reportResultsMock, times(1)) {
      batchCreateReportResultAssembly(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
    val reportingSetResultEntry = requestCaptor.firstValue.requestsList.single().reportingSetResult
    assertThat(reportingSetResultEntry.reportingWindowResultsList).hasSize(1)
    assertThat(reportingSetResultEntry.reportingWindowResultsList[0])
      .isEqualTo(
        ReportingSetResultKt.reportingWindowEntry {
          key =
            ReportingSetResultKt.reportingWindow {
              end = date {
                year = 2025
                month = 1
                day = 13
              }
            }
          value =
            ReportingSetResultKt.reportingWindowResult {
              unprocessedReportResultValues =
                ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                  cumulativeResults =
                    ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                      .noisyMetricSet {
                        reach =
                          ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                            .NoisyMetricSetKt
                            .reachResult { value = 1 }
                      }
                }
            }
        }
      )
  }

  @Test
  fun `execute creates diff reporting window results for diff time intervals`(): Unit =
    runBlocking {
      val report =
        REPORT.copy {
          state = Report.State.SUCCEEDED
          metricCalculationResults.clear()
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()

              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }

              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736755200 }
                    endTime = timestamp { seconds = 1737360000 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
        }

      whenever(reportsMock.getReport(any())).thenReturn(report)

      job.execute()

      val requestCaptor = argumentCaptor<BatchCreateReportResultAssemblyRequest>()
      verifyBlocking(reportResultsMock, times(1)) {
        batchCreateReportResultAssembly(requestCaptor.capture())
      }
      assertThat(requestCaptor.firstValue.requestsCount).isEqualTo(1)
      assertThat(
          requestCaptor.firstValue.requestsList
            .single()
            .reportingSetResult
            .reportingWindowResultsList
        )
        .containsExactly(
          ReportingSetResultKt.reportingWindowEntry {
            key =
              ReportingSetResultKt.reportingWindow {
                end = date {
                  year = 2025
                  month = 1
                  day = 13
                }
              }
            value =
              ReportingSetResultKt.reportingWindowResult {
                unprocessedReportResultValues =
                  ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                    cumulativeResults =
                      ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                        .noisyMetricSet {
                          reach =
                            ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                              .NoisyMetricSetKt
                              .reachResult { value = 1 }
                        }
                  }
              }
          },
          ReportingSetResultKt.reportingWindowEntry {
            key =
              ReportingSetResultKt.reportingWindow {
                end = date {
                  year = 2025
                  month = 1
                  day = 20
                }
              }
            value =
              ReportingSetResultKt.reportingWindowResult {
                unprocessedReportResultValues =
                  ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                    cumulativeResults =
                      ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                        .noisyMetricSet {
                          reach =
                            ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt
                              .NoisyMetricSetKt
                              .reachResult { value = 1 }
                        }
                  }
              }
          },
        )
    }

  @Test
  fun `execute only gets report when report for basic report is RUNNING`(): Unit = runBlocking {
    whenever(reportsMock.getReport(any())).thenReturn(REPORT.copy { state = Report.State.RUNNING })
    job.execute()

    assertReportCreatedPageRequested()

    verifyProtoArgument(reportsMock, ReportsCoroutineImplBase::getReport)
      .isEqualTo(
        getReportRequest {
          name =
            ReportKey(CMMS_MEASUREMENT_CONSUMER_ID, INTERNAL_BASIC_REPORT.externalReportId).toName()
        }
      )

    verify(basicReportsMock, times(0)).failBasicReport(any())
    val traceLog = reportAssemblyLog()
    assertThat(traceLog).contains("xmm.report.state=RUNNING")
    assertThat(traceLog).contains("xmm.outcome=in_progress")
  }

  @Test
  fun `execute sets basic report to FAILED when report for basic report is FAILED`(): Unit =
    runBlocking {
      val basicReport =
        INTERNAL_BASIC_REPORT.copy {
          externalBasicReportId = "report-failed-basic-report"
          state = BasicReport.State.REPORT_CREATED
        }
      stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
      whenever(reportsMock.getReport(any())).thenReturn(REPORT.copy { state = Report.State.FAILED })

      job.execute()

      assertReportCreatedPageRequested()

      verifyProtoArgument(reportsMock, ReportsCoroutineImplBase::getReport)
        .isEqualTo(
          getReportRequest {
            name =
              ReportKey(CMMS_MEASUREMENT_CONSUMER_ID, INTERNAL_BASIC_REPORT.externalReportId)
                .toName()
          }
        )

      verifyProtoArgument(basicReportsMock, BasicReportsCoroutineImplBase::failBasicReport)
        .isEqualTo(
          failBasicReportRequest {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalBasicReportId = basicReport.externalBasicReportId
          }
        )
      assertReportAssemblySpan(
        basicReport = basicReport,
        expectedOutcome = "report_failed",
        expectedErrorType = null,
        expectedErrorCode = null,
      )
      val traceLog = reportAssemblyLog()
      assertThat(traceLog).contains("xmm.report.state=FAILED")
      assertThat(traceLog).contains("xmm.outcome=report_failed")
      val failureWritebackLogs = failureWritebackLogs()
      assertThat(failureWritebackLogs).hasSize(2)
      assertThat(failureWritebackLogs[0]).contains("xmm.outcome=started")
      assertThat(failureWritebackLogs[1]).contains("xmm.outcome=succeeded")
      val basicReportName =
        BasicReportKey(basicReport.cmmsMeasurementConsumerId, basicReport.externalBasicReportId)
          .toName()
      for (log in failureWritebackLogs) {
        assertThat(log).contains(basicReportName)
      }
    }

  @Test
  fun `execute traces invalid BasicReport result transformation`() = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        externalBasicReportId = "invalid-result-transformation"
        state = BasicReport.State.REPORT_CREATED
        details =
          INTERNAL_BASIC_REPORT.details.copy { effectiveImpressionQualificationFilters.clear() }
      }
    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
    whenever(reportsMock.getReport(any()))
      .thenReturn(
        REPORT.copy {
          metricCalculationResults +=
            ReportKt.metricCalculationResult {
              metricCalculationSpec =
                MetricCalculationSpecKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    NON_CUMULATIVE_METRIC_CALCULATION_SPEC.externalMetricCalculationSpecId,
                  )
                  .toName()
              reportingSet =
                ReportingSetKey(
                    CMMS_MEASUREMENT_CONSUMER_ID,
                    COMPOSITE_REPORTING_SET.externalReportingSetId,
                  )
                  .toName()
              resultAttributes +=
                ReportKt.MetricCalculationResultKt.resultAttribute {
                  filter = "banner_ad != null && banner_ad.viewable == true"
                  metricSpec = metricSpec { reach = MetricSpecKt.reachParams {} }
                  timeInterval = interval {
                    startTime = timestamp { seconds = 1736150400 }
                    endTime = timestamp { seconds = 1736755200 }
                  }
                  metricResult = metricResult { reach = MetricResultKt.reachResult { value = 1L } }
                }
            }
        }
      )

    job.execute()

    verifyProtoArgument(basicReportsMock, BasicReportsCoroutineImplBase::failBasicReport)
      .isEqualTo(
        failBasicReportRequest {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalBasicReportId = basicReport.externalBasicReportId
        }
      )
    assertReportAssemblySpan(
      basicReport = basicReport,
      expectedOutcome = "failed",
      expectedErrorType = "InvalidBasicReportException",
      expectedErrorCode = null,
    )
  }

  @Test
  fun `execute traces GetReport failure`() = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        externalBasicReportId = "get-report-failure"
        state = BasicReport.State.REPORT_CREATED
      }
    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
    whenever(reportsMock.getReport(any())).thenThrow(Status.UNAVAILABLE.asRuntimeException())

    job.execute()

    assertReportAssemblySpan(
      basicReport = basicReport,
      expectedOutcome = "failed",
      expectedErrorType = "StatusException",
      expectedErrorCode = "grpc.UNAVAILABLE",
    )
    val traceLog = reportAssemblyLog()
    assertThat(traceLog).contains("xmm.outcome=failed")
    assertThat(traceLog).contains("xmm.error.type=StatusException")
    assertThat(traceLog).contains("xmm.error.code=grpc.UNAVAILABLE")
    assertThat(traceLog).doesNotContain("\n")
  }

  @Test
  fun `execute traces BeginReportResultAssembly failure`() = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        externalBasicReportId = "create-result-failure"
        state = BasicReport.State.REPORT_CREATED
      }
    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
    whenever(reportResultsMock.beginReportResultAssembly(any()))
      .thenThrow(Status.UNAVAILABLE.asRuntimeException())

    job.execute()

    assertReportAssemblySpan(
      basicReport = basicReport,
      expectedOutcome = "failed",
      expectedErrorType = "Exception",
      expectedErrorCode = "grpc.UNAVAILABLE",
    )
  }

  @Test
  fun `execute traces BatchCreateReportingSetResults failure`() = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        externalBasicReportId = "batch-create-results-failure"
        state = BasicReport.State.REPORT_CREATED
      }
    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
    whenever(reportResultsMock.batchCreateReportResultAssembly(any()))
      .thenThrow(Status.UNAVAILABLE.asRuntimeException())

    job.execute()

    assertReportAssemblySpan(
      basicReport = basicReport,
      expectedOutcome = "failed",
      expectedErrorType = "StatusException",
      expectedErrorCode = "grpc.UNAVAILABLE",
    )
  }

  @Test
  fun `execute traces failure writing report-failed BasicReport state`() = runBlocking {
    val basicReport =
      INTERNAL_BASIC_REPORT.copy {
        externalBasicReportId = "failure-writeback"
        state = BasicReport.State.REPORT_CREATED
      }
    stubListBasicReports(listBasicReportsResponse { basicReports += basicReport })
    whenever(reportsMock.getReport(any())).thenReturn(REPORT.copy { state = Report.State.FAILED })
    whenever(basicReportsMock.failBasicReport(any()))
      .thenThrow(Status.FAILED_PRECONDITION.asRuntimeException())

    job.execute()

    assertReportAssemblySpan(
      basicReport = basicReport,
      expectedOutcome = "failed",
      expectedErrorType = "StatusException",
      expectedErrorCode = "grpc.FAILED_PRECONDITION",
    )
    val failureWritebackLogs = failureWritebackLogs()
    assertThat(failureWritebackLogs).hasSize(2)
    assertThat(failureWritebackLogs[0]).contains("xmm.outcome=started")
    assertThat(failureWritebackLogs[1]).contains("xmm.outcome=failed")
    assertThat(failureWritebackLogs[1]).contains("xmm.error.code=grpc.FAILED_PRECONDITION")
  }

  @Test
  fun `execute gets report for basic report when attempt fails for a previous basic report`():
    Unit = runBlocking {
    stubListBasicReports(
      listBasicReportsResponse {
        basicReports += INTERNAL_BASIC_REPORT
        basicReports += INTERNAL_BASIC_REPORT
      }
    )
    whenever(reportsMock.getReport(any()))
      .thenThrow(Status.UNKNOWN.asRuntimeException())
      .thenReturn(REPORT)

    job.execute()

    verify(reportsMock, times(2)).getReport(any())
  }

  @Test
  fun `execute processes basic reports for 2 different MCs`(): Unit = runBlocking {
    val measurementConsumerConfigs = measurementConsumerConfigs {
      configs[MEASUREMENT_CONSUMER_NAME] = measurementConsumerConfig {
        apiKey = "123"
        offlinePrincipal = "principals/mc-user"
      }
      configs[MEASUREMENT_CONSUMER_NAME_2] = measurementConsumerConfig {
        apiKey = "123"
        offlinePrincipal = "principals/mc2-user"
      }
    }

    job =
      BasicReportsReportsJob(
        measurementConsumerConfigs,
        BasicReportsCoroutineStub(grpcTestServerRule.channel),
        ReportsCoroutineStub(grpcTestServerRule.channel),
        MetricCalculationSpecsCoroutineStub(grpcTestServerRule.channel),
        ReportResultsCoroutineStub(grpcTestServerRule.channel),
        TEST_EVENT_DESCRIPTOR,
        Clock.fixed(NOW, ZoneOffset.UTC),
        MAX_CREATED_BASIC_REPORT_AGE,
      )

    job.execute()

    val listBasicReportsCaptor: KArgumentCaptor<ListBasicReportsRequest> = argumentCaptor()
    verifyBlocking(basicReportsMock, times(4)) {
      listBasicReports(listBasicReportsCaptor.capture())
    }
    assertThat(listBasicReportsCaptor.allValues)
      .containsExactly(
        listBasicReportsRequest {
          filter =
            ListBasicReportsRequestKt.filter {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              state = BasicReport.State.REPORT_CREATED
            }
          pageSize = BATCH_SIZE
        },
        listBasicReportsRequest {
          filter =
            ListBasicReportsRequestKt.filter {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              state = BasicReport.State.CREATED
            }
          pageSize = BATCH_SIZE
        },
        listBasicReportsRequest {
          filter =
            ListBasicReportsRequestKt.filter {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID_2
              state = BasicReport.State.REPORT_CREATED
            }
          pageSize = BATCH_SIZE
        },
        listBasicReportsRequest {
          filter =
            ListBasicReportsRequestKt.filter {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID_2
              state = BasicReport.State.CREATED
            }
          pageSize = BATCH_SIZE
        },
      )
  }

  @Test
  fun `execute paginates through all REPORT_CREATED basic reports across multiple pages`(): Unit =
    runBlocking {
      // Simulate 11 BasicReports across 2 pages (BATCH_SIZE = 10 per page).
      // The cron must fetch both pages and process all 11, not stop after page 1.
      val page1Reports: List<BasicReport> =
        (1..BATCH_SIZE).map {
          INTERNAL_BASIC_REPORT.copy { externalBasicReportId = "br-page1-%02d".format(it) }
        }
      val page2Reports: List<BasicReport> =
        listOf(INTERNAL_BASIC_REPORT.copy { externalBasicReportId = "br-page2-01" })
      val pageToken = listBasicReportsPageToken {
        lastBasicReport =
          ListBasicReportsPageTokenKt.previousPageEnd {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalBasicReportId = page1Reports.last().externalBasicReportId
          }
      }

      whenever(basicReportsMock.listBasicReports(any()))
        .thenReturn(
          listBasicReportsResponse {
            basicReports += page1Reports
            nextPageToken = pageToken
          }
        )
        .thenReturn(listBasicReportsResponse { basicReports += page2Reports })
        .thenReturn(ListBasicReportsResponse.getDefaultInstance())

      job.execute()

      // listBasicReports must be called twice for the REPORT_CREATED pass: once for page 1, once
      // for page 2.
      val listCaptor: KArgumentCaptor<ListBasicReportsRequest> = argumentCaptor()
      verifyBlocking(basicReportsMock, times(3)) { listBasicReports(listCaptor.capture()) }
      val reportCreatedRequests =
        listCaptor.allValues.filter { it.filter.state == BasicReport.State.REPORT_CREATED }
      assertThat(reportCreatedRequests).hasSize(2)
      // Second call must carry the page token from the first response.
      assertThat(reportCreatedRequests[1].pageToken).isEqualTo(pageToken)

      // getReport must be called for ALL 11 BasicReports (10 on page 1 + 1 on page 2).
      verify(reportsMock, times(page1Reports.size + page2Reports.size)).getReport(any())
    }

  @Test
  fun `execute does not fetch second page when first response has no next page token`(): Unit =
    runBlocking {
      // Single page with fewer than BATCH_SIZE items and no next page token.
      // Must not issue a second list call.
      stubListBasicReports(listBasicReportsResponse { basicReports += INTERNAL_BASIC_REPORT })

      job.execute()

      val listCaptor: KArgumentCaptor<ListBasicReportsRequest> = argumentCaptor()
      verifyBlocking(basicReportsMock, times(2)) { listBasicReports(listCaptor.capture()) }
      assertThat(
          listCaptor.allValues.filter { it.filter.state == BasicReport.State.REPORT_CREATED }
        )
        .hasSize(1)
    }

  @Test
  fun `execute fails basic report stuck in CREATED`(): Unit = runBlocking {
    val stuckBasicReport =
      INTERNAL_BASIC_REPORT.copy {
        externalBasicReportId = "br-stuck-01"
        state = BasicReport.State.CREATED
        clearExternalReportId()
        createTime = STUCK_CREATE_TIME
      }
    stubListCreatedBasicReports(listOf(stuckBasicReport))

    job.execute()

    verifyProtoArgument(basicReportsMock, BasicReportsCoroutineImplBase::failBasicReport)
      .isEqualTo(
        failBasicReportRequest {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalBasicReportId = stuckBasicReport.externalBasicReportId
        }
      )
    val span =
      spanExporter.finishedSpanItems.single {
        it.name == "reporting.basic_reports.watchdog_timeout"
      }
    assertThat(span.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
      .isEqualTo(
        BasicReportKey(CMMS_MEASUREMENT_CONSUMER_ID, stuckBasicReport.externalBasicReportId)
          .toName()
      )
    assertThat(span.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("basic_report_creation")
    assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .contains("BasicReportCreationTimeout")
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_CODE))
      .isEqualTo("BasicReportCreationTimeout")
  }

  @Test
  fun `execute does not fail a 30 minute basic report within its creation window`(): Unit =
    runBlocking {
      val stdout = ByteArrayOutputStream()
      val originalOut = System.out
      try {
        PrintStream(stdout, true, Charsets.UTF_8).use { output ->
          System.setOut(output)
          basicReportsReportsJobMain(arrayOf("--help"))
        }
      } finally {
        System.setOut(originalOut)
      }
      val ageHelp =
        stdout
          .toString(Charsets.UTF_8)
          .lineSequence()
          .dropWhile { !it.trimStart().startsWith("--max-created-basic-report-age=") }
          .drop(1)
          .takeWhile { !it.trimStart().startsWith("--") }
          .toList()
      val cliDefault =
        ageHelp
          .single { it.trimStart().startsWith("Default:") }
          .substringAfter("Default:")
          .trim()
          .toDuration()
      assertThat(cliDefault).isEqualTo(Duration.ofHours(1))
      val manifestPath =
        checkNotNull(
          Runfiles.preload()
            .withSourceRepository("")
            .getRuntimePath(
              Paths.get("wfa_measurement_system/src/main/k8s/dev/reporting_v2_defaults_test.json")
            )
        )
      val manifest =
        Struct.newBuilder().also { JsonFormat.parser().merge(manifestPath.readText(), it) }.build()
      val cronJob =
        manifest.fieldsMap
          .getValue("items")
          .listValue
          .valuesList
          .map { it.structValue }
          .single {
            it.fieldsMap.getValue("kind").stringValue == "CronJob" &&
              it.fieldsMap
                .getValue("metadata")
                .structValue
                .fieldsMap
                .getValue("name")
                .stringValue == "report-result-post-processor-cronjob"
          }
      fun child(value: Struct, field: String) = value.fieldsMap.getValue(field).structValue
      val pod = child(child(child(child(cronJob, "spec"), "jobTemplate"), "spec"), "template")
      val containers = child(pod, "spec").fieldsMap.getValue("initContainers").listValue.valuesList
      val jobContainer =
        containers
          .map { it.structValue }
          .single { it.fieldsMap.getValue("name").stringValue == "basic-reports-reports" }
      val ageArg =
        jobContainer.fieldsMap
          .getValue("args")
          .listValue
          .valuesList
          .map { it.stringValue }
          .single { it.startsWith("--max-created-basic-report-age=") }
      assertThat(ageArg.substringAfter("=").toDuration()).isEqualTo(cliDefault)
      job = newJob(cliDefault)
      val recentBasicReport =
        INTERNAL_BASIC_REPORT.copy {
          state = BasicReport.State.CREATED
          clearExternalReportId()
          createTime = RECENT_CREATE_TIME
        }
      stubListCreatedBasicReports(listOf(recentBasicReport))

      job.execute()

      verify(basicReportsMock, times(0)).failBasicReport(any())
    }

  @Test
  fun `execute continues when failing a stuck basic report throws`(): Unit = runBlocking {
    val stuckBasicReports =
      (1..2).map {
        INTERNAL_BASIC_REPORT.copy {
          state = BasicReport.State.CREATED
          externalBasicReportId = "br-stuck-0$it"
          clearExternalReportId()
          createTime = STUCK_CREATE_TIME
        }
      }
    stubListCreatedBasicReports(stuckBasicReports)
    whenever(basicReportsMock.failBasicReport(any()))
      .thenThrow(Status.FAILED_PRECONDITION.asRuntimeException())
      .thenReturn(INTERNAL_BASIC_REPORT)

    job.execute()

    verify(basicReportsMock, times(2)).failBasicReport(any())
    val failureSpans =
      spanExporter.finishedSpanItems.filter {
        it.name == "reporting.basic_reports.watchdog_writeback"
      }
    assertThat(failureSpans).hasSize(1)
    assertThat(failureSpans.single().attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("basic_report_failure_writeback")
    assertThat(failureSpans.single().attributes.get(ReportTraceAttributes.ERROR_CODE))
      .isEqualTo("grpc.FAILED_PRECONDITION")
    assertThat(
        spanExporter.finishedSpanItems.count {
          it.name == "reporting.basic_reports.watchdog_timeout"
        }
      )
      .isEqualTo(1)
  }

  companion object {
    private val TEST_EVENT_DESCRIPTOR = EventMessageDescriptor(TestEvent.getDescriptor())

    private val NOW: Instant = Instant.ofEpochSecond(1735689600)
    private val MAX_CREATED_BASIC_REPORT_AGE: Duration = Duration.ofHours(1)

    /** `create_time` of a BasicReport old enough to be considered stuck. */
    private val STUCK_CREATE_TIME = timestamp {
      seconds = NOW.minus(MAX_CREATED_BASIC_REPORT_AGE).minusSeconds(1).epochSecond
    }

    /** Creation can exceed the former 15-minute default and still be within the one-hour window. */
    private val RECENT_CREATE_TIME = timestamp {
      seconds = NOW.minus(Duration.ofMinutes(30)).epochSecond
    }

    /**
     * Returns an [Answer] for `listBasicReports` that yields [response] for the REPORT_CREATED
     * filter and an empty response for any other filter.
     */
    private fun listBasicReportsAnswer(response: ListBasicReportsResponse) = Answer { invocation ->
      val request: ListBasicReportsRequest = invocation.getArgument(0)
      if (request.filter.state == BasicReport.State.REPORT_CREATED) {
        response
      } else {
        ListBasicReportsResponse.getDefaultInstance()
      }
    }

    /**
     * Descriptors of repeated fields in [ReportingSetResult] that are treated as unordered lists.
     */
    private val REPORTING_SET_RESULT_UNORDERED_LISTS = buildList {
      val reportingSetResultDescriptor = ReportingSetResult.getDescriptor()
      add(
        reportingSetResultDescriptor.findFieldByNumber(
          ReportingSetResult.REPORTING_WINDOW_RESULTS_FIELD_NUMBER
        )
      )
    }

    private const val BATCH_SIZE = 10

    private const val EXTERNAL_REPORT_RESULT_ID = 1234L
    private const val CMMS_MEASUREMENT_CONSUMER_ID = "A123"
    private const val MEASUREMENT_CONSUMER_NAME =
      "measurementConsumers/${CMMS_MEASUREMENT_CONSUMER_ID}"
    private const val CMMS_MEASUREMENT_CONSUMER_ID_2 = "A1234"
    private const val MEASUREMENT_CONSUMER_NAME_2 =
      "measurementConsumers/${CMMS_MEASUREMENT_CONSUMER_ID_2}"

    private const val COMPOSITE_REPORTING_SET_ID = "c124"
    private const val COMPOSITE_REPORTING_SET_NAME =
      "${MEASUREMENT_CONSUMER_NAME}/reportingSets/${COMPOSITE_REPORTING_SET_ID}"

    private const val METRIC_CALCULATION_SPEC_ID = "m123"
    private const val METRIC_CALCULATION_SPEC_NAME =
      "${MEASUREMENT_CONSUMER_NAME}/metricCalculationSpecs/${METRIC_CALCULATION_SPEC_ID}"

    private val MEASUREMENT_CONSUMER_CONFIGS = measurementConsumerConfigs {
      configs[MEASUREMENT_CONSUMER_NAME] = measurementConsumerConfig {
        apiKey = "123"
        offlinePrincipal = "principals/mc-user"
      }
    }

    private val CAMPAIGN_GROUP = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = "1234"
      externalCampaignGroupId = "1234"
      displayName = "displayName"

      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = "1234"
              cmmsEventGroupId = "1234"
            }

          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = "1234"
              cmmsEventGroupId = "1235"
            }
        }
    }

    private val INTERNAL_BASIC_REPORT = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportId = "1234"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
      details = basicReportDetails {
        effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
          filterSpecs += impressionQualificationFilterSpec {
            mediaType = MediaType.DISPLAY
            filters += eventFilter {
              terms += eventTemplateField {
                path = "banner_ad.viewable"
                value = EventTemplateFieldKt.fieldValue { boolValue = true }
              }
            }
          }
        }
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 1
            day = 6
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2025
            month = 1
            day = 2
          }
        }
        resultGroupSpecs += resultGroupSpec { dimensionSpec = dimensionSpec {} }
      }
    }

    private val REPORT = report {
      reportingMetricEntries +=
        ReportKt.reportingMetricEntry {
          key = COMPOSITE_REPORTING_SET_NAME
          value =
            ReportKt.reportingMetricCalculationSpec {
              metricCalculationSpecs += METRIC_CALCULATION_SPEC_NAME
            }
        }
      state = Report.State.SUCCEEDED
      reportingInterval =
        ReportKt.reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 1
            day = 6
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2025
            month = 1
            day = 2
          }
        }
      createTime = timestamp { seconds = 50 }
    }

    private val PRIMITIVE_REPORTING_SET = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = "p1234"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId

      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = "1234"
              cmmsEventGroupId = "1234"
            }
        }
    }

    private val PRIMITIVE_REPORTING_SET_2 = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = "p12342"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId

      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = "1234"
              cmmsEventGroupId = "1235"
            }
        }
    }

    private val COMPOSITE_REPORTING_SET = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = "c1234"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId

      composite =
        ReportingSetKt.setExpression {
          lhs =
            ReportingSetKt.SetExpressionKt.operand {
              externalReportingSetId = PRIMITIVE_REPORTING_SET.externalReportingSetId
            }
          rhs =
            ReportingSetKt.SetExpressionKt.operand {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2.externalReportingSetId
            }
        }
    }

    private val NON_CUMULATIVE_METRIC_CALCULATION_SPEC = metricCalculationSpec {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalMetricCalculationSpecId = "noncumulative"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
      details =
        MetricCalculationSpecKt.details {
          metricFrequencySpec =
            MetricCalculationSpecKt.metricFrequencySpec {
              weekly =
                MetricCalculationSpecKt.MetricFrequencySpecKt.weekly {
                  dayOfWeek = DayOfWeek.MONDAY
                }
            }
          trailingWindow =
            MetricCalculationSpecKt.trailingWindow {
              count = 1
              increment = MetricCalculationSpec.TrailingWindow.Increment.WEEK
            }
        }
    }

    private val CUMULATIVE_WEEKLY_METRIC_CALCULATION_SPEC = metricCalculationSpec {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalMetricCalculationSpecId = "cumulative-weekly"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
      details =
        MetricCalculationSpecKt.details {
          metricFrequencySpec =
            MetricCalculationSpecKt.metricFrequencySpec {
              weekly =
                MetricCalculationSpecKt.MetricFrequencySpecKt.weekly {
                  dayOfWeek = DayOfWeek.MONDAY
                }
            }
        }
    }

    private val TOTAL_METRIC_CALCULATION_SPEC = metricCalculationSpec {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalMetricCalculationSpecId = "total"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
    }

    private val POPULATION_METRIC_CALCULATION_SPEC = metricCalculationSpec {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalMetricCalculationSpecId = "population"
      externalCampaignGroupId = CAMPAIGN_GROUP.externalReportingSetId
    }
  }
}
