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

package org.wfanet.measurement.edpaggregator.vidlabeling

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.kotlin.unpack
import com.google.protobuf.util.Timestamps
import com.google.type.date
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.export.MetricReader
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId
import java.util.concurrent.TimeUnit
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.atLeastOnce
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelShardKt.modelBlob
import org.wfanet.measurement.api.v2alpha.ModelShardsGrpcKt
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.listModelRolloutsResponse
import org.wfanet.measurement.api.v2alpha.listModelShardsResponse
import org.wfanet.measurement.api.v2alpha.modelRollout
import org.wfanet.measurement.api.v2alpha.modelShard
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.telemetry.XmmTraceAttributes
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityPublicationStatus
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateVidLabelingJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.ListPoolAssignmentJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankerJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListVidLabelingJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkPoolAssignmentJobFailedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRankerJobFailedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRawImpressionUploadModelLineFailedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkVidLabelingJobFailedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJob
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ScalarColumn
import org.wfanet.measurement.edpaggregator.v1alpha.SubpoolAssignerParams
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJob
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateVidLabelingJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.listPoolAssignmentJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRankerJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadCorrectionCandidatesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listVidLabelingJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.poolAssignmentJob
import org.wfanet.measurement.edpaggregator.v1alpha.rankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.uploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelingJob
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.GetWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.copy
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

/**
 * Tests for [VidLabelingMonitor].
 *
 * The dispatch mechanics (oldest-upload selection, model-shard resolution, WorkItem creation, etag
 * CAS) are owned by [VidLabelingDispatchSequencer] and covered by
 * `VidLabelingDispatchSequencerTest`. These tests verify the monitor's own responsibilities:
 * delegating to the sequencer and surfacing its result, and the failure/staleness checks.
 */
@RunWith(JUnit4::class)
class VidLabelingMonitorTest {

  private val rawImpressionUploadService:
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase =
    mockService()
  private val rawImpressionUploadModelLineService:
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineImplBase =
    mockService()
  private val workItemsService: WorkItemsGrpcKt.WorkItemsCoroutineImplBase = mockService()
  private val poolAssignmentJobService:
    PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineImplBase =
    mockService()
  private val modelRolloutsService: ModelRolloutsGrpcKt.ModelRolloutsCoroutineImplBase =
    mockService()
  private val modelShardsService: ModelShardsGrpcKt.ModelShardsCoroutineImplBase = mockService()
  private val modelLinesService: ModelLinesGrpcKt.ModelLinesCoroutineImplBase = mockService()
  private val rawImpressionUploadFileService:
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase =
    mockService()
  private val correctionCandidateService:
    RawImpressionUploadCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineImplBase =
    mockService()
  private val vidLabelingJobService:
    VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineImplBase =
    mockService()
  private val rankerJobService: RankerJobServiceGrpcKt.RankerJobServiceCoroutineImplBase =
    mockService()
  private val rankIndexBlobService:
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase =
    mockService()
  private val uploadHealingOperationService:
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineImplBase =
    mockService()

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(rawImpressionUploadService)
    addService(rawImpressionUploadModelLineService)
    addService(workItemsService)
    addService(poolAssignmentJobService)
    addService(modelRolloutsService)
    addService(modelShardsService)
    addService(modelLinesService)
    addService(rawImpressionUploadFileService)
    addService(correctionCandidateService)
    addService(vidLabelingJobService)
    addService(rankerJobService)
    addService(rankIndexBlobService)
    addService(uploadHealingOperationService)
  }

  private val rawImpressionUploadStub by lazy {
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val rawImpressionUploadModelLineStub by lazy {
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val workItemsStub by lazy {
    WorkItemsGrpcKt.WorkItemsCoroutineStub(grpcTestServerRule.channel)
  }
  private val poolAssignmentJobStub by lazy {
    PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val modelRolloutsStub by lazy {
    ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub(grpcTestServerRule.channel)
  }
  private val modelShardsStub by lazy {
    ModelShardsGrpcKt.ModelShardsCoroutineStub(grpcTestServerRule.channel)
  }
  private val modelLinesStub by lazy {
    ModelLinesGrpcKt.ModelLinesCoroutineStub(grpcTestServerRule.channel)
  }
  private val rawImpressionUploadFileStub by lazy {
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val correctionCandidateStub by lazy {
    RawImpressionUploadCorrectionCandidateServiceGrpcKt
      .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val vidLabelingJobStub by lazy {
    VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val rankerJobStub by lazy {
    RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val rankIndexBlobStub by lazy {
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val uploadHealingOperationStub by lazy {
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val rawImpressionsStorageClient = InMemoryStorageClient()
  private val vidLabeledImpressionsStorageClient = InMemoryStorageClient()

  private val fixedClock: Clock = Clock.fixed(FIXED_NOW, ZoneId.of("UTC"))

  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var metricExporter: InMemoryMetricExporter
  private lateinit var metricReader: MetricReader
  private lateinit var spanExporter: InMemorySpanExporter
  private val logRecords = mutableListOf<LogRecord>()
  private val rootLogger = Logger.getLogger("")
  private val logHandler =
    object : Handler() {
      override fun publish(record: LogRecord) {
        logRecords += record
      }

      override fun flush() {}

      override fun close() {}
    }

  @Before
  fun initTelemetry() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    metricExporter = InMemoryMetricExporter.create()
    metricReader = PeriodicMetricReader.create(metricExporter)
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    logRecords.clear()
    rootLogger.addHandler(logHandler)
  }

  @After
  fun cleanupTelemetry() {
    rootLogger.removeHandler(logHandler)
    if (this::openTelemetry.isInitialized) {
      openTelemetry.close()
    }
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
  }

  private fun collectMetrics(): List<MetricData> {
    metricReader.forceFlush()
    return metricExporter.finishedMetricItems
  }

  /** Single long-gauge point value for [name], failing if the metric was never emitted. */
  private fun List<MetricData>.gaugeValue(name: String): Long =
    associateBy { it.name }.getValue(name).longGaugeData.points.single().value

  private fun assertUploadHygieneIssue(metrics: List<MetricData>, reason: String) {
    for (signal in
      listOf(
        "missing_done_blobs",
        "late_arriving_files",
        "unregistered_done_blobs",
        "ambiguous_done_marker_layouts",
        "zero_impression_dates",
      )) {
      assertThat(metrics.gaugeValue("edpa.vid_labeling_monitor.$signal"))
        .isEqualTo(if (signal == reason) 1L else 0L)
    }
    assertThat(metrics.gaugeValue("edpa.vid_labeling_monitor.upload_hygiene_issues")).isEqualTo(1L)
    assertUploadHygieneObservation(metrics, "findings")
  }

  private fun assertUploadHygieneObservation(metrics: List<MetricData>, result: String) {
    val observation =
      metrics
        .last { it.name == "edpa.vid_labeling_monitor.upload_hygiene_check_time" }
        .longGaugeData
        .points
        .single()
    assertThat(observation.value).isEqualTo(FIXED_NOW.toEpochMilli())
    assertThat(observation.attributes.get(AttributeKey.stringKey("check_result"))).isEqualTo(result)
    assertThat(observation.attributes.get(VidLabelingMonitorMetrics.DATA_PROVIDER_ATTR))
      .isEqualTo(DATA_PROVIDER)
  }

  /** Single long-counter point value for [name], failing if the metric was never emitted. */
  private fun List<MetricData>.counterValue(name: String): Long =
    associateBy { it.name }.getValue(name).longSumData.points.single().value

  @Test
  fun `dispatch cadence preserves original execution identity with immediate control plane replies`() =
    runBlocking<Unit> {
      val parent = upload("inline-replies", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      seedAvailabilityMarkers(parent.name, listOf(day))
      val items = linkedMapOf<String, WorkItem>()
      var retries = 0
      val service =
        object : WorkItemsGrpcKt.WorkItemsCoroutineImplBase(Dispatchers.Unconfined) {
          override suspend fun createWorkItem(request: CreateWorkItemRequest): WorkItem {
            val name = "workItems/" + request.workItemId
            if (name in items) throw Status.ALREADY_EXISTS.asException()
            return request.workItem
              .copy {
                this.name = name
                state = WorkItem.State.QUEUED
                generation = 1L
              }
              .also { items[name] = it }
          }

          override suspend fun getWorkItem(request: GetWorkItemRequest): WorkItem =
            items.getValue(request.name)

          override suspend fun retryWorkItem(
            request:
              org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
          ): WorkItem {
            val original = items.getValue(request.name)
            check(original.state == WorkItem.State.FAILED)
            check(original.generation == request.expectedWorkItemGeneration)
            retries++
            return original
              .copy {
                generation = original.generation + 1L
                state = WorkItem.State.QUEUED
              }
              .also { items[request.name] = it }
          }
        }
      val serverName = InProcessServerBuilder.generateName()
      val server =
        InProcessServerBuilder.forName(serverName)
          .directExecutor()
          .addService(service)
          .build()
          .start()
      val channel = InProcessChannelBuilder.forName(serverName).directExecutor().build()
      try {
        val monitor =
          createMonitor(availabilityWorkItemsStub = WorkItemsGrpcKt.WorkItemsCoroutineStub(channel))
        withContext(Dispatchers.Unconfined) {
          assertThat(monitor.runDispatch().dispatchError).isFalse()
          val original = items.values.single()
          items[original.name] = original.copy { state = WorkItem.State.FAILED }

          assertThat(monitor.runDispatch().dispatchError).isFalse()

          val retried = items.values.single()
          assertThat(retried.name).isEqualTo(original.name)
          assertThat(retried.workItemParams).isEqualTo(original.workItemParams)
          assertThat(retried.generation).isEqualTo(2L)
          assertThat(retried.state).isEqualTo(WorkItem.State.QUEUED)
          assertThat(retries).isEqualTo(1)
        }
      } finally {
        withContext(Dispatchers.IO) {
          channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
          server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
        }
      }
    }

  @Test
  fun `health cadence retains an all-state snapshot after an empty filtered dispatch scan`() =
    runBlocking<Unit> {
      stubUploads()
      stubFiles()
      val monitor = createMonitor()
      assertThat(monitor.runDispatch().dispatchError).isFalse()
      val beforeHealth = argumentCaptor<ListRawImpressionUploadsRequest>()
      verifyBlocking(rawImpressionUploadService, atLeastOnce()) {
        listRawImpressionUploads(beforeHealth.capture())
      }
      assertThat(beforeHealth.allValues.none { it.filter.stateInList.isEmpty() }).isTrue()

      assertThat(monitor.runHealth().dataQualityCheckFailed).isFalse()

      val all = argumentCaptor<ListRawImpressionUploadsRequest>()
      verifyBlocking(rawImpressionUploadService, atLeastOnce()) {
        listRawImpressionUploads(all.capture())
      }
      assertThat(
          all.allValues.drop(beforeHealth.allValues.size).any { it.filter.stateInList.isEmpty() }
        )
        .isTrue()
      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence recovers a valid date after rejecting an invalid pending calendar date`() =
    runBlocking<Unit> {
      val parent = upload("invalid-calendar-neighbor", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val valid = LocalDate.of(2026, 6, 2)
      val validRow = availabilityRow(parent.name, valid)
      val row =
        validRow.copy {
          pendingAvailabilityDates.clear()
          pendingAvailabilityDates += date {
            year = 2026
            month = 13
            day = 1
          }
          pendingAvailabilityDates += validRow.pendingAvailabilityDatesList
        }
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      seedAvailabilityMarkers(parent.name, listOf(valid))
      val tasks = installAvailabilityWorkItems(WorkItem.State.FAILED)

      assertThat(createMonitor().runDispatch().dispatchError).isFalse()

      assertThat(tasks).hasSize(1)
      assertThat(tasks.values.single().generation).isEqualTo(2L)
      assertThat(logRecords.any { it.message.contains("invalid pending date") }).isTrue()
    }

  @Test
  fun `dispatch cadence detects a legacy successful task with pending acknowledgment while recovering another date`() =
    runBlocking<Unit> {
      val parent = upload("legacy-unacknowledged", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val first = LocalDate.of(2026, 6, 1)
      val second = first.plusDays(1)
      val row = availabilityRow(parent.name, first, second)
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      seedAvailabilityMarkers(parent.name, listOf(first, second))
      val tasks = installAvailabilityWorkItems(WorkItem.State.FAILED)
      whenever(workItemsService.createWorkItem(any())).thenAnswer {
        val request = it.getArgument<CreateWorkItemRequest>(0)
        val name = "workItems/" + request.workItemId
        val day =
          request.workItem.workItemParams
            .unpack<WorkItem.WorkItemParams>()
            .appParams
            .unpack<DataAvailabilitySyncParams>()
            .eventDate
            .day
        if (name !in tasks)
          tasks[name] =
            request.workItem.copy {
              this.name = name
              state = if (day == 1) WorkItem.State.SUCCEEDED else WorkItem.State.FAILED
              generation = 1L
            }
        throw Status.ALREADY_EXISTS.asRuntimeException()
      }
      whenever(rawImpressionUploadModelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(row)

      val result = createMonitor().runDispatch()
      assertThat(result.availabilityCheckFailed).isTrue()
      assertThat(result.dispatchError).isFalse()

      assertThat(tasks.values.map { it.generation }).containsExactly(1L, 2L).inOrder()
      assertThat(tasks.values.map { it.state })
        .containsExactly(WorkItem.State.SUCCEEDED, WorkItem.State.QUEUED)
        .inOrder()
      verifyBlocking(workItemsService, times(1)) { retryWorkItem(any()) }
      assertThat(logRecords.any { it.message.contains("succeeded while its date remains pending") })
        .isTrue()
    }

  @Test
  fun `dispatch cadence cooperatively cancels while waiting at availability RPC boundaries`() =
    runBlocking<Unit> {
      for (phase in listOf("upload_scan", "model_rows", "task_creation", "date_ack")) {
        val parent = upload("waiting-$phase", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
        val day = LocalDate.of(2026, 6, 1)
        stubUploads(active = listOf(parent))
        stubModelLines(availabilityRow(parent.name, day))
        seedAvailabilityMarkers(parent.name, listOf(day))
        installAvailabilityWorkItems(WorkItem.State.SUCCEEDED)
        val waiting = CompletableDeferred<Unit>()
        var reads = 0
        val throttlers =
          VidLabelingRpcThrottlersTestHelper.alwaysReady()
            .copy(
              metadataRead =
                object : Throttler {
                  override suspend fun <T> onReady(block: suspend () -> T): T {
                    reads++
                    val boundary =
                      when (phase) {
                        "upload_scan" -> 1
                        "model_rows" -> 2
                        "date_ack" -> 3
                        else -> -1
                      }
                    if (reads == boundary) {
                      waiting.complete(Unit)
                      awaitCancellation()
                    }
                    return block()
                  }
                },
              controlPlane =
                object : Throttler {
                  override suspend fun <T> onReady(block: suspend () -> T): T {
                    if (phase == "task_creation") {
                      waiting.complete(Unit)
                      awaitCancellation()
                    }
                    return block()
                  }
                },
            )
        val attempt = async { createMonitor(throttlers).runDispatch() }
        waiting.await()
        attempt.cancel()

        assertFailsWith<CancellationException> { attempt.await() }
      }
      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence recovers another owner beside incomplete or missing healing provenance`() =
    runBlocking<Unit> {
      for (incompleteDates in listOf(true, false)) {
        val bad =
          upload("incomplete-$incompleteDates", RawImpressionUpload.State.ACTIVE, FIXED_NOW).copy {
            if (!incompleteDates)
              uploadHealingOperation = "$DATA_PROVIDER/uploadHealingOperations/missing"
          }
        val good = upload("ready-$incompleteDates", RawImpressionUpload.State.FAILED, FIXED_NOW)
        val day = LocalDate.of(2026, 6, 1)
        stubUploads(active = listOf(bad), failed = listOf(good))
        val badRow =
          if (incompleteDates) availabilityRow(bad.name) else availabilityRow(bad.name, day)
        stubModelLinesByParent(
          mapOf(bad.name to listOf(badRow), good.name to listOf(availabilityRow(good.name, day)))
        )
        whenever(uploadHealingOperationService.getUploadHealingOperation(any()))
          .thenThrow(Status.NOT_FOUND.asRuntimeException())
        seedAvailabilityMarkers(good.name, listOf(day))
        val tasks = installAvailabilityWorkItems(WorkItem.State.FAILED)

        assertThat(createMonitor().runDispatch().dispatchError).isFalse()

        assertThat(tasks).hasSize(1)
        assertThat(tasks.values.single().generation).isEqualTo(2L)
      }
      assertThat(logRecords.any { it.message.contains("no pending availability dates") }).isTrue()
      assertThat(logRecords.any { it.message.contains("Cannot recover availability for") }).isTrue()
    }

  @Test
  fun `dispatch cadence recovers another date beside missing invalid or unavailable source markers`() =
    runBlocking<Unit> {
      for (badSource in listOf("missing", "invalid", "unavailable")) {
        val parent = upload("source-$badSource", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
        val first = LocalDate.of(2026, 6, 1)
        val second = first.plusDays(1)
        stubUploads(active = listOf(parent))
        stubModelLines(availabilityRow(parent.name, first, second))
        seedAvailabilityMarkers(parent.name, listOf(second))
        val goodKey = availabilityDoneKey(parent.name, second)
        val goodBlob = checkNotNull(vidLabeledImpressionsStorageClient.getBlob(goodKey))
        val invalid = mock<ConditionalOperationStorageClient.Blob>()
        whenever(invalid.freshnessToken).thenReturn("invalid")
        val storage = mock<StorageClient>()
        whenever(storage.getBlob(any())).thenAnswer {
          if (it.getArgument<String>(0) == goodKey) goodBlob
          else
            when (badSource) {
              "missing" -> null
              "invalid" -> invalid
              else -> throw IllegalStateException("temporary source read failure")
            }
        }
        val tasks = installAvailabilityWorkItems(WorkItem.State.FAILED)

        assertThat(createMonitor(labeledStorageClient = storage).runDispatch().dispatchError)
          .isFalse()

        assertThat(tasks).hasSize(1)
        val only = tasks.values.single()
        assertThat(only.generation).isEqualTo(2L)
        assertThat(
            only.workItemParams
              .unpack<WorkItem.WorkItemParams>()
              .appParams
              .unpack<DataAvailabilitySyncParams>()
              .eventDate
              .day
          )
          .isEqualTo(2)
      }
    }

  @Test
  fun `dispatch cadence recovers a later date while a successful neighbor acknowledgment is unavailable`() =
    runBlocking<Unit> {
      val parent = upload("neighbor-ack-unavailable", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val first = LocalDate.of(2026, 6, 1)
      val second = first.plusDays(1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, first, second))
      seedAvailabilityMarkers(parent.name, listOf(first, second))
      val tasks = installAvailabilityWorkItems(WorkItem.State.FAILED)
      whenever(workItemsService.createWorkItem(any())).thenAnswer {
        val request = it.getArgument<CreateWorkItemRequest>(0)
        val name = "workItems/" + request.workItemId
        val day =
          request.workItem.workItemParams
            .unpack<WorkItem.WorkItemParams>()
            .appParams
            .unpack<DataAvailabilitySyncParams>()
            .eventDate
            .day
        if (name !in tasks)
          tasks[name] =
            request.workItem.copy {
              this.name = name
              state = if (day == 1) WorkItem.State.SUCCEEDED else WorkItem.State.FAILED
              generation = 1L
            }
        throw Status.ALREADY_EXISTS.asRuntimeException()
      }
      whenever(rawImpressionUploadModelLineService.getRawImpressionUploadModelLine(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())

      assertThat(createMonitor().runDispatch().dispatchError).isFalse()

      assertThat(tasks.values.map { it.generation }).containsExactly(1L, 2L).inOrder()
      assertThat(tasks.values.map { it.state })
        .containsExactly(WorkItem.State.SUCCEEDED, WorkItem.State.QUEUED)
        .inOrder()
      verifyBlocking(workItemsService, times(1)) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence keeps independent dates stable across immediate retry outcomes and lost responses`() =
    runBlocking<Unit> {
      val parent = upload("mixed-retry-outcomes", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val dates = (1..3).map { LocalDate.of(2026, 6, it) }
      val row = availabilityRow(parent.name, *dates.toTypedArray())
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      seedAvailabilityMarkers(parent.name, dates)
      val tasks = installAvailabilityWorkItems(WorkItem.State.FAILED)
      whenever(workItemsService.retryWorkItem(any())).thenAnswer {
        val request =
          it.getArgument<
            org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
          >(
            0
          )
        val original = tasks.getValue(request.name)
        val day =
          original.workItemParams
            .unpack<WorkItem.WorkItemParams>()
            .appParams
            .unpack<DataAvailabilitySyncParams>()
            .eventDate
            .day
        val updated =
          original.copy {
            generation = request.expectedWorkItemGeneration + 1L
            state =
              when (day) {
                1 -> WorkItem.State.SUCCEEDED
                2 -> WorkItem.State.FAILED
                else -> WorkItem.State.QUEUED
              }
          }
        tasks[request.name] = updated
        if (day == 2) throw Status.UNAVAILABLE.asRuntimeException()
        updated
      }
      whenever(rawImpressionUploadModelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          row.copy {
            pendingAvailabilityDates.clear()
            pendingAvailabilityDates += row.pendingAvailabilityDatesList.filter { it.day != 1 }
          }
        )
      val monitor = createMonitor()

      repeat(2) { assertThat(monitor.runDispatch().dispatchError).isFalse() }

      assertThat(tasks.values.map { it.generation }).containsExactly(2L, 3L, 2L).inOrder()
      assertThat(tasks.values.map { it.state })
        .containsExactly(WorkItem.State.SUCCEEDED, WorkItem.State.FAILED, WorkItem.State.QUEUED)
        .inOrder()
      verifyBlocking(workItemsService, times(4)) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence recovers a valid date beside unscheduled or unknown created task states`() =
    runBlocking<Unit> {
      for (unknownState in listOf(0, 999)) {
        val parent =
          upload("malformed-task-$unknownState", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
        val dates = (1..3).map { LocalDate.of(2026, 6, it) }
        stubUploads(active = listOf(parent))
        stubModelLines(availabilityRow(parent.name, *dates.toTypedArray()))
        seedAvailabilityMarkers(parent.name, dates)
        val replies = mutableListOf<WorkItem>()
        whenever(workItemsService.createWorkItem(any())).thenAnswer {
          val request = it.getArgument<CreateWorkItemRequest>(0)
          val day =
            request.workItem.workItemParams
              .unpack<WorkItem.WorkItemParams>()
              .appParams
              .unpack<DataAvailabilitySyncParams>()
              .eventDate
              .day
          request.workItem
            .copy {
              name = "workItems/" + request.workItemId
              stateValue =
                when (day) {
                  1 -> unknownState
                  2 -> WorkItem.State.SUCCEEDED.number
                  else -> WorkItem.State.QUEUED.number
                }
              generation = 1L
            }
            .also { replies += it }
        }

        assertThat(createMonitor().runDispatch().dispatchError).isFalse()

        assertThat(replies).hasSize(3)
        assertThat(replies.last().state).isEqualTo(WorkItem.State.QUEUED)
      }
      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence propagates cancellation across availability RPC boundaries`() =
    runBlocking<Unit> {
      for (phase in listOf("upload_scan", "model_rows", "task_creation", "date_ack")) {
        val parent = upload("cancel-$phase", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
        val day = LocalDate.of(2026, 6, 1)
        val row = availabilityRow(parent.name, day)
        stubUploads(active = listOf(parent))
        stubModelLines(row)
        seedAvailabilityMarkers(parent.name, listOf(day))
        installAvailabilityWorkItems(WorkItem.State.SUCCEEDED)
        var readCalls = 0
        val throttlers =
          VidLabelingRpcThrottlersTestHelper.alwaysReady()
            .copy(
              metadataRead =
                object : Throttler {
                  override suspend fun <T> onReady(block: suspend () -> T): T {
                    readCalls++
                    val stop =
                      when (phase) {
                        "upload_scan" -> 1
                        "model_rows" -> 2
                        "date_ack" -> 3
                        else -> -1
                      }
                    if (readCalls == stop) throw CancellationException(phase)
                    return block()
                  }
                },
              controlPlane =
                object : Throttler {
                  override suspend fun <T> onReady(block: suspend () -> T): T {
                    if (phase == "task_creation") throw CancellationException(phase)
                    return block()
                  }
                },
            )

        assertThat(
            assertFailsWith<CancellationException> { createMonitor(throttlers).runDispatch() }
          )
          .hasMessageThat()
          .contains(phase)
      }
    }

  @Test
  fun `dispatch cadence continues a healthy owner when another model lookup is unavailable`() =
    runBlocking<Unit> {
      val failed = upload("lookup-failed", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val healthy = upload("lookup-healthy", RawImpressionUpload.State.FAILED, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      val row = availabilityRow(healthy.name, day)
      stubUploads(active = listOf(failed), failed = listOf(healthy))
      whenever(rawImpressionUploadModelLineService.listRawImpressionUploadModelLines(any()))
        .thenAnswer {
          val request = it.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
          if (request.parent == failed.name) throw Status.UNAVAILABLE.asRuntimeException()
          listRawImpressionUploadModelLinesResponse {
            if (request.parent == healthy.name) rawImpressionUploadModelLines += row
          }
        }
      seedAvailabilityMarkers(healthy.name, listOf(day))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)

      assertThat(createMonitor().runDispatch().dispatchError).isTrue()

      verifyBlocking(vidLabelingJobService, never()) { batchCreateVidLabelingJobs(any()) }
      assertThat(items.values.single().generation).isEqualTo(2L)
      assertThat(logRecords.any { it.message.contains("Cannot inspect availability owners") })
        .isTrue()
    }

  @Test
  fun `dispatch cadence continues a healthy owner when another healing lookup is unavailable`() =
    runBlocking<Unit> {
      val failed =
        upload("healing-lookup-failed", RawImpressionUpload.State.ACTIVE, FIXED_NOW).copy {
          uploadHealingOperation = "$DATA_PROVIDER/uploadHealingOperations/unavailable"
        }
      val healthy = upload("healing-lookup-healthy", RawImpressionUpload.State.FAILED, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(failed), failed = listOf(healthy))
      stubModelLinesByParent(
        mapOf(
          failed.name to listOf(availabilityRow(failed.name, day)),
          healthy.name to listOf(availabilityRow(healthy.name, day)),
        )
      )
      whenever(uploadHealingOperationService.getUploadHealingOperation(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())
      seedAvailabilityMarkers(healthy.name, listOf(day))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)

      assertThat(createMonitor().runDispatch().dispatchError).isFalse()

      assertThat(items.values.single().generation).isEqualTo(2L)
      assertThat(logRecords.any { it.message.contains("Cannot recover availability for") }).isTrue()
    }

  @Test
  fun `dispatch cadence refuses an availability owner without pending dates`() =
    runBlocking<Unit> {
      val parent = upload("missing-dates", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name))

      assertThat(createMonitor().runDispatch().dispatchError).isFalse()

      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      assertThat(logRecords.any { it.message.contains("no pending availability dates") }).isTrue()
    }

  @Test
  fun `dispatch cadence rejects missing and invalid source generations before task publication`() =
    runBlocking<Unit> {
      val parent = upload("invalid-marker", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      val missing = mock<StorageClient>()
      whenever(missing.getBlob(any())).thenReturn(null)
      assertThat(createMonitor(labeledStorageClient = missing).runDispatch().dispatchError)
        .isFalse()

      val nonconditional = mock<StorageClient.Blob>()
      val storage = mock<StorageClient>()
      whenever(storage.getBlob(any())).thenReturn(nonconditional)
      assertThat(createMonitor(labeledStorageClient = storage).runDispatch().dispatchError)
        .isFalse()
      for (token in listOf("", "not-a-generation", "0", "-1")) {
        val blob = mock<ConditionalOperationStorageClient.Blob>()
        whenever(blob.freshnessToken).thenReturn(token)
        whenever(storage.getBlob(any())).thenReturn(blob)
        assertThat(createMonitor(labeledStorageClient = storage).runDispatch().dispatchError)
          .isFalse()
      }

      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      assertThat(
          logRecords.any { it.message.contains("done marker") && it.message.contains("missing") }
        )
        .isTrue()
      assertThat(logRecords.any { it.message.contains("no positive generation") }).isTrue()
    }

  @Test
  fun `dispatch cadence retains completed tasks when their date acknowledgment lookup fails`() =
    runBlocking<Unit> {
      val parent = upload("ack-lookup-failed", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      seedAvailabilityMarkers(parent.name, listOf(day))
      val items = installAvailabilityWorkItems(WorkItem.State.SUCCEEDED)
      whenever(rawImpressionUploadModelLineService.getRawImpressionUploadModelLine(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())

      val result = createMonitor().runDispatch()
      assertThat(result.availabilityCheckFailed).isTrue()
      assertThat(result.dispatchError).isFalse()

      assertThat(items.values.single().state).isEqualTo(WorkItem.State.SUCCEEDED)
      assertThat(items.values.single().generation).isEqualTo(1L)
      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
      assertThat(
          logRecords.any { it.message.contains("Cannot verify availability date acknowledgment") }
        )
        .isTrue()
    }

  @Test
  fun `dispatch cadence handles an original retry completing before its response`() =
    runBlocking<Unit> {
      val parent = upload("fast-retry-success", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      val row = availabilityRow(parent.name, day)
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      seedAvailabilityMarkers(parent.name, listOf(day))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)
      whenever(workItemsService.retryWorkItem(any())).thenAnswer {
        val request =
          it.getArgument<
            org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
          >(
            0
          )
        val original = items.getValue(request.name)
        original
          .copy {
            generation = request.expectedWorkItemGeneration + 1L
            state = WorkItem.State.SUCCEEDED
          }
          .also { updated -> items[request.name] = updated }
      }
      whenever(rawImpressionUploadModelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          row.copy {
            pendingAvailabilityDates.clear()
            state = RawImpressionUploadModelLine.State.COMPLETED
          }
        )

      assertThat(createMonitor().runDispatch().dispatchError).isFalse()

      assertThat(items.values.single().state).isEqualTo(WorkItem.State.SUCCEEDED)
      assertThat(items.values.single().generation).isEqualTo(2L)
      verifyBlocking(workItemsService, times(1)) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence retries an execution that fails before its retry response`() =
    runBlocking<Unit> {
      val parent = upload("fast-retry-failure", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      seedAvailabilityMarkers(parent.name, listOf(day))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)
      whenever(workItemsService.retryWorkItem(any())).thenAnswer {
        val request =
          it.getArgument<
            org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
          >(
            0
          )
        items
          .getValue(request.name)
          .copy {
            generation = request.expectedWorkItemGeneration + 1L
            state = WorkItem.State.FAILED
          }
          .also { updated -> items[request.name] = updated }
      }
      val monitor = createMonitor()
      repeat(2) { assertThat(monitor.runDispatch().dispatchError).isFalse() }

      assertThat(items.values.single().state).isEqualTo(WorkItem.State.FAILED)
      assertThat(items.values.single().generation).isEqualTo(3L)
      verifyBlocking(workItemsService, times(2)) { retryWorkItem(any()) }
    }

  @Test
  fun `dispatch cadence rejects unknown states in a newly created availability task`() =
    runBlocking<Unit> {
      val parent = upload("invalid-created-state", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      seedAvailabilityMarkers(parent.name, listOf(day))
      for (stateNumber in listOf(0, 999)) {
        whenever(workItemsService.createWorkItem(any())).thenAnswer {
          val request = it.getArgument<CreateWorkItemRequest>(0)
          request.workItem.copy {
            name = "workItems/" + request.workItemId
            stateValue = stateNumber
            generation = 1L
          }
        }
        assertThat(createMonitor().runDispatch().dispatchError).isFalse()
      }

      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
      assertThat(
          logRecords.count { it.message.contains("Availability WorkItem has invalid state") }
        )
        .isEqualTo(2)
    }

  @Test
  fun `dispatch cadence skips completed history while retaining failed-parent availability`() =
    runBlocking<Unit> {
      val parent = upload("failed-parent", RawImpressionUpload.State.FAILED, FIXED_NOW)
      val completed =
        (1..100).map { upload("completed-$it", RawImpressionUpload.State.COMPLETED, FIXED_NOW) }
      val day = LocalDate.of(2026, 6, 1)
      val row = availabilityRow(parent.name, day)
      stubUploads(failed = listOf(parent), completed = completed)
      stubModelLinesByParent(mapOf(parent.name to listOf(row)))
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(day))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)

      val result = createMonitor().runDispatch()

      assertThat(result.dispatchError).isFalse()
      assertThat(items.values.single().generation).isEqualTo(2L)
      val children = argumentCaptor<ListRawImpressionUploadModelLinesRequest>()
      verifyBlocking(rawImpressionUploadModelLineService, atLeastOnce()) {
        listRawImpressionUploadModelLines(children.capture())
      }
      assertThat(children.allValues.map { it.parent }).contains(parent.name)
      assertThat(children.allValues.map { it.parent }).containsNoneIn(completed.map { it.name })
      val uploads = argumentCaptor<ListRawImpressionUploadsRequest>()
      verifyBlocking(rawImpressionUploadService, atLeastOnce()) {
        listRawImpressionUploads(uploads.capture())
      }
      assertThat(uploads.firstValue.filter.stateInList)
        .containsExactly(RawImpressionUpload.State.ACTIVE, RawImpressionUpload.State.FAILED)
    }

  @Test
  fun `dispatch cadence retries fresh availability under a sibling failed parent`() =
    runBlocking<Unit> {
      val parent = upload("failed-parent", RawImpressionUpload.State.FAILED, FIXED_NOW)
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(failed = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(LocalDate.of(2026, 6, 1)))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)

      val result = createMonitor().runDispatch()

      assertThat(result.dispatchError).isFalse()
      assertThat(items.values.single().generation).isEqualTo(2L)
      verifyBlocking(workItemsService, times(1)) { retryWorkItem(any()) }
      verifyBlocking(vidLabelingJobService, never()) { listVidLabelingJobs(any()) }
    }

  @Test
  fun `dispatch cadence does not duplicate queued or running availability`() =
    runBlocking<Unit> {
      val parent = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(LocalDate.of(2026, 6, 1)))
      val items = installAvailabilityWorkItems(WorkItem.State.QUEUED)
      val monitor = createMonitor()
      monitor.runDispatch()
      val name = items.keys.single()
      items[name] = items.getValue(name).copy { state = WorkItem.State.RUNNING }
      monitor.runDispatch()

      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
      assertThat(items.values.single().generation).isEqualTo(1L)
    }

  @Test
  fun `dispatch cadence continues another date after one lookup fails`() =
    runBlocking<Unit> {
      val parent = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val dates = listOf(LocalDate.of(2026, 6, 1), LocalDate.of(2026, 6, 2))
      val row = availabilityRow(parent.name, *dates.toTypedArray())
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, dates)
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED, failedReadDay = 1)

      createMonitor().runDispatch()

      assertThat(items.values.map { it.generation }).containsExactly(1L, 2L)
      verifyBlocking(workItemsService, times(1)) { retryWorkItem(any()) }
    }

  @Test
  fun `availability age and failed execution history survive retry and clear when idle`() =
    runBlocking<Unit> {
      val parent = upload("availability-signals", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      val row = availabilityRow(parent.name, day)
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(day))
      val done =
        checkNotNull(
          vidLabeledImpressionsStorageClient.getBlob(availabilityDoneKey(parent.name, day))
        )
      val publishedAt = done.createTime.minus(Duration.ofHours(2))
      val outputKey = SelectedStorageClient.parseBlobUri(VID_LABELED_IMPRESSIONS_PREFIX).key
      DataAvailabilityPublicationStatus.record(
        vidLabeledImpressionsStorageClient,
        outputKey,
        DATA_PROVIDER,
        MODEL_LINE,
        publishedAt,
      )
      DataAvailabilityPublicationStatus.record(
        vidLabeledImpressionsStorageClient,
        outputKey,
        DATA_PROVIDER,
        MODEL_LINE + "-other",
        done.createTime,
      )
      DataAvailabilityPublicationStatus.record(
        vidLabeledImpressionsStorageClient,
        outputKey,
        "dataProviders/other",
        MODEL_LINE,
        done.createTime,
      )
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)
      repeat(3) { tick ->
        val now = done.createTime.plus(Duration.ofHours(tick + 1L))
        createMonitor(clock = Clock.fixed(now, ZoneId.of("UTC"))).runDispatch()
        assertThat(
            collectMetrics().gaugeValue("edpa.vid_labeling_monitor.pending_availability_age")
          )
          .isEqualTo((tick + 1L) * 3600L)
        assertThat(
            collectMetrics().gaugeValue("edpa.vid_labeling_monitor.failed_availability_executions")
          )
          .isEqualTo(tick + 1L)
        assertThat(
            collectMetrics().gaugeValue("edpa.vid_labeling_monitor.terminal_availability_failures")
          )
          .isEqualTo(1L)
        assertThat(
            collectMetrics().gaugeValue("edpa.vid_labeling_monitor.availability_publication_age")
          )
          .isEqualTo((tick + 3L) * 3600L)
        val name = items.keys.single()
        items[name] = items.getValue(name).copy { state = WorkItem.State.FAILED }
      }
      stubModelLines(
        row.copy {
          pendingAvailabilityDates.clear()
          state = RawImpressionUploadModelLine.State.COMPLETED
        }
      )
      createMonitor().runDispatch()
      for (signal in
        listOf(
          "pending_availability_age",
          "failed_availability_executions",
          "terminal_availability_failures",
          "availability_publication_age",
          "availability_monitoring_errors",
        )) {
        assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.$signal")).isEqualTo(0L)
      }
    }

  @Test
  fun `terminal availability failure remains visible when retry RPC fails`() =
    runBlocking<Unit> {
      val parent = upload("retry-unavailable", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(day))
      installAvailabilityWorkItems(WorkItem.State.FAILED)
      whenever(workItemsService.retryWorkItem(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())
      createMonitor().runDispatch()
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.failed_availability_executions")
        )
        .isEqualTo(1L)
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.terminal_availability_failures")
        )
        .isEqualTo(1L)
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.availability_monitoring_errors")
        )
        .isEqualTo(1L)
    }

  @Test
  fun `availability signals clear when all owners disappear from a later scan`() =
    runBlocking<Unit> {
      val parent = upload("removed-owner", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(day))
      installAvailabilityWorkItems(WorkItem.State.FAILED)
      createMonitor().runDispatch()
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.terminal_availability_failures")
        )
        .isEqualTo(1L)
      stubUploads()
      createMonitor().runDispatch()
      for (signal in
        listOf(
          "pending_availability_age",
          "failed_availability_executions",
          "terminal_availability_failures",
          "availability_publication_age",
          "availability_monitoring_errors",
        )) {
        assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.$signal")).isEqualTo(0L)
      }
    }

  @Test
  fun `publication silence without a stored timestamp starts at pending done creation`() =
    runBlocking<Unit> {
      val parent = upload("no-publication-yet", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val day = LocalDate.of(2026, 6, 1)
      stubUploads(active = listOf(parent))
      stubModelLines(availabilityRow(parent.name, day))
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(day))
      installAvailabilityWorkItems(WorkItem.State.QUEUED)
      val done =
        checkNotNull(
          vidLabeledImpressionsStorageClient.getBlob(availabilityDoneKey(parent.name, day))
        )
      createMonitor(clock = Clock.fixed(done.createTime.plusSeconds(7200), ZoneId.of("UTC")))
        .runDispatch()
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.availability_publication_age")
        )
        .isEqualTo(7200L)
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.terminal_availability_failures")
        )
        .isEqualTo(0L)
    }

  @Test
  fun `both cadences report initial owner scan failure and clear it after an empty scan`() =
    runBlocking<Unit> {
      for (healthCadence in listOf(false, true)) {
        whenever(rawImpressionUploadService.listRawImpressionUploads(any()))
          .thenThrow(Status.UNAVAILABLE.asRuntimeException())
        val monitor = createMonitor()
        if (healthCadence) {
          assertFailsWith<StatusException> { monitor.runHealth() }
        } else {
          assertThat(monitor.runDispatch().dispatchError).isTrue()
        }
        assertThat(
            collectMetrics().gaugeValue("edpa.vid_labeling_monitor.availability_monitoring_errors")
          )
          .isEqualTo(1L)
        stubUploads()
        if (healthCadence) monitor.runHealth() else monitor.runDispatch()
        assertThat(
            collectMetrics().gaugeValue("edpa.vid_labeling_monitor.availability_monitoring_errors")
          )
          .isEqualTo(0L)
      }
    }

  @Test
  fun `availability owner listing failure raises monitoring error signal`() =
    runBlocking<Unit> {
      val parent = upload("owners-unavailable", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      stubUploads(active = listOf(parent))
      whenever(rawImpressionUploadModelLineService.listRawImpressionUploadModelLines(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())
      createMonitor().runDispatch()
      assertThat(
          collectMetrics().gaugeValue("edpa.vid_labeling_monitor.availability_monitoring_errors")
        )
        .isEqualTo(1L)
    }

  @Test
  fun `dispatch cadence retries a later failure without exhausting a labeler budget`() =
    runBlocking<Unit> {
      val parent = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(LocalDate.of(2026, 6, 1)))
      val items = installAvailabilityWorkItems(WorkItem.State.FAILED)
      val monitor = createMonitor()
      repeat(5) {
        monitor.runDispatch()
        val name = items.keys.single()
        items[name] = items.getValue(name).copy { state = WorkItem.State.FAILED }
      }

      assertThat(items.values.single().generation).isEqualTo(6L)
      verifyBlocking(workItemsService, times(5)) { retryWorkItem(any()) }
      verifyBlocking(vidLabelingJobService, never()) { listVidLabelingJobs(any()) }
    }

  @Test
  fun `dispatch cadence recognizes a date completed before its snapshot is checked`() =
    runBlocking<Unit> {
      val parent = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(LocalDate.of(2026, 6, 1)))
      installAvailabilityWorkItems(WorkItem.State.SUCCEEDED)
      whenever(rawImpressionUploadModelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          row.copy {
            pendingAvailabilityDates.clear()
            state = RawImpressionUploadModelLine.State.COMPLETED
          }
        )

      val result = createMonitor().runDispatch()
      assertThat(result.availabilityCheckFailed).isFalse()

      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
      assertThat(
          logRecords.none { it.message.contains("succeeded while its date remains pending") }
        )
        .isTrue()
    }

  @Test
  fun `dispatch cadence leaves initial healing availability to its controller`() =
    runBlocking<Unit> {
      val operation = "$DATA_PROVIDER/uploadHealingOperations/healing-1"
      val parent =
        upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW).copy {
          uploadHealingOperation = operation
        }
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      whenever(uploadHealingOperationService.getUploadHealingOperation(any()))
        .thenReturn(
          uploadHealingOperation {
            name = operation
            state = UploadHealingOperation.State.AVAILABILITY_HANDOFF_PENDING
          }
        )

      createMonitor().runDispatch()

      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      verifyBlocking(workItemsService, never()) { retryWorkItem(any()) }
    }

  private fun availabilityRow(parent: String, vararg dates: LocalDate) =
    rawImpressionUploadModelLine {
      name = "$parent/rawImpressionUploadModelLines/ml1"
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      updateTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli())
      pendingAvailabilityDates +=
        dates.map {
          date {
            year = it.year
            month = it.monthValue
            day = it.dayOfMonth
          }
        }
    }

  private fun availabilityDoneKey(parent: String, day: LocalDate): String =
    SelectedStorageClient.parseBlobUri(
        LabeledImpressionsBlobKeys.forDoneUri(
          VID_LABELED_IMPRESSIONS_PREFIX,
          parent,
          MODEL_LINE,
          day,
        )
      )
      .key

  private suspend fun seedAvailabilityMarkers(parent: String, dates: List<LocalDate>) {
    for (date in dates) seedLabeled(
      "edp123/" + LabeledImpressionsBlobKeys.forDone(parent, MODEL_LINE, date)
    )
  }

  private suspend fun installAvailabilityWorkItems(
    state: WorkItem.State,
    failedReadDay: Int? = null,
  ): MutableMap<String, WorkItem> {
    val items = linkedMapOf<String, WorkItem>()
    whenever(workItemsService.createWorkItem(any())).thenAnswer {
      val request = it.getArgument<CreateWorkItemRequest>(0)
      val name = "workItems/${request.workItemId}"
      if (name !in items)
        items[name] =
          request.workItem.copy {
            this.name = name
            this.state = state
            generation = 1L
          }
      throw Status.ALREADY_EXISTS.asRuntimeException()
    }
    whenever(workItemsService.getWorkItem(any())).thenAnswer {
      val name = it.getArgument<GetWorkItemRequest>(0).name
      val item = items[name] ?: throw Status.NOT_FOUND.asRuntimeException()
      val params =
        item.workItemParams
          .unpack<WorkItem.WorkItemParams>()
          .appParams
          .unpack<DataAvailabilitySyncParams>()
      if (params.eventDate.day == failedReadDay) throw Status.UNAVAILABLE.asRuntimeException()
      item
    }
    whenever(workItemsService.retryWorkItem(any())).thenAnswer {
      val request =
        it.getArgument<
          org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
        >(
          0
        )
      val item = items.getValue(request.name)
      check(item.state == WorkItem.State.FAILED)
      check(request.expectedWorkItemGeneration == item.generation)
      item
        .copy {
          generation = item.generation + 1L
          this.state = WorkItem.State.QUEUED
        }
        .also { updated -> items[request.name] = updated }
    }
    return items
  }

  private fun createSequencer(
    rpcThrottlers: VidLabelingRpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady()
  ): VidLabelingDispatchSequencer =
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
      dataProviderName = DATA_PROVIDER,
      vidLabelerParamsTemplate = VID_LABELER_PARAMS_TEMPLATE,
      subpoolAssignerParamsTemplate = SubpoolAssignerParams.getDefaultInstance(),
      queueName = QUEUE_NAME,
      poolAssignerQueueName = POOL_ASSIGNER_QUEUE_NAME,
      numberOfShards = NUMBER_OF_SHARDS,
      modelLineConfigs = MODEL_LINE_CONFIGS,
      validateEventTemplateVersion = { _, version ->
        EventTemplates.getPopulationFields(TestEvent.getDescriptor(), version)
      },
      rawImpressionUploadFileStub = rawImpressionUploadFileStub,
      vidLabelingJobStub = vidLabelingJobStub,
      maxFileBatchSizeBytes = MAX_FILE_BATCH_SIZE_BYTES,
      rpcThrottlers = rpcThrottlers,
    )

  private fun createMonitor(
    rpcThrottlers: VidLabelingRpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
    labeledStorageClient: StorageClient = vidLabeledImpressionsStorageClient,
    availabilityWorkItemsStub: WorkItemsGrpcKt.WorkItemsCoroutineStub = workItemsStub,
    clock: Clock = fixedClock,
    rawStorageClient: StorageClient = rawImpressionsStorageClient,
  ): VidLabelingMonitor =
    VidLabelingMonitor(
      rawImpressionUploadStub = rawImpressionUploadStub,
      rawImpressionUploadModelLineStub = rawImpressionUploadModelLineStub,
      correctionCandidateStub = correctionCandidateStub,
      dispatchSequencer = createSequencer(rpcThrottlers),
      dataProviderName = DATA_PROVIDER,
      stalenessThreshold = STALENESS_THRESHOLD,
      rawImpressionsStorageRootUri = "gs://raw-bucket",
      rawImpressionsBlobPrefix = RAW_IMPRESSIONS_PREFIX,
      rawInputQuietPeriod = Duration.ZERO,
      rawImpressionUploadFileStub = rawImpressionUploadFileStub,
      rawImpressionsStorageClientProvider = { rawStorageClient },
      vidLabeledImpressionsStorageClientProvider = { labeledStorageClient },
      poolAssignmentJobStub = poolAssignmentJobStub,
      rankerJobStub = rankerJobStub,
      vidLabelingJobStub = vidLabelingJobStub,
      workItemsStub = availabilityWorkItemsStub,
      uploadHealingOperationStub = uploadHealingOperationStub,
      vidLabeledImpressionsBlobPrefix = VID_LABELED_IMPRESSIONS_PREFIX,
      rpcThrottlers = rpcThrottlers,
      clock = clock,
    )

  /**
   * Stubs `listRawImpressionUploads` to return [active] for the `ACTIVE` filter, [created] for the
   * `CREATED` filter, and [failed] for the `FAILED` filter.
   */
  private suspend fun stubUploads(
    active: List<RawImpressionUpload> = emptyList(),
    created: List<RawImpressionUpload> = emptyList(),
    failed: List<RawImpressionUpload> = emptyList(),
    completed: List<RawImpressionUpload> = emptyList(),
    correctionRequired: List<RawImpressionUpload> = emptyList(),
    removedWithoutReplacement: List<RawImpressionUpload> = emptyList(),
    noReplacementCandidates: List<RawImpressionUploadCorrectionCandidate> = emptyList(),
  ) {
    whenever(rawImpressionUploadService.listRawImpressionUploads(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadsRequest>(0)
      val states = request.filter.stateInList
      // An empty state_in matches all states (the monitor's single-snapshot list); a specific
      // state_in (the dispatcher's dispatch scan) returns just those states.
      val uploads =
        if (states.isEmpty()) {
          active + created + failed + completed + correctionRequired + removedWithoutReplacement
        } else {
          states.flatMap { state ->
            when (state) {
              RawImpressionUpload.State.ACTIVE -> active
              RawImpressionUpload.State.CREATED -> created
              RawImpressionUpload.State.FAILED -> failed
              RawImpressionUpload.State.COMPLETED -> completed
              RawImpressionUpload.State.CORRECTION_REQUIRED -> correctionRequired
              RawImpressionUpload.State.REMOVED_WITHOUT_REPLACEMENT -> removedWithoutReplacement
              else -> emptyList()
            }
          }
        }
      listRawImpressionUploadsResponse { rawImpressionUploads += uploads }
    }
    whenever(correctionCandidateService.listRawImpressionUploadCorrectionCandidates(any()))
      .thenReturn(
        listRawImpressionUploadCorrectionCandidatesResponse {
          rawImpressionUploadCorrectionCandidates += noReplacementCandidates
        }
      )
  }

  /** Stubs `listRawImpressionUploadModelLines` to return [modelLines] for any parent upload. */
  private suspend fun stubModelLines(vararg modelLines: RawImpressionUploadModelLine) {
    whenever(rawImpressionUploadModelLineService.listRawImpressionUploadModelLines(any()))
      .thenReturn(
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += modelLines.toList()
        }
      )
  }

  /** Stubs `listRawImpressionUploadModelLines` to return distinct model lines per parent upload. */
  private suspend fun stubModelLinesByParent(
    modelLinesByParent: Map<String, List<RawImpressionUploadModelLine>>
  ) {
    whenever(rawImpressionUploadModelLineService.listRawImpressionUploadModelLines(any()))
      .thenAnswer { invocation ->
        val parent = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0).parent
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += modelLinesByParent[parent].orEmpty()
        }
      }
  }

  private fun modelLine(
    parentUpload: String,
    cmmsLine: String,
    modelLineState: RawImpressionUploadModelLine.State,
  ) = rawImpressionUploadModelLine {
    name = "$parentUpload/modelLines/ml1"
    cmmsModelLine = cmmsLine
    state = modelLineState
  }

  /** Stubs the ModelRollout -> ModelShard resolution chain. */
  private suspend fun stubShardResolution(memoized: Boolean) {
    whenever(modelRolloutsService.listModelRollouts(any()))
      .thenReturn(
        listModelRolloutsResponse { modelRollouts += modelRollout { modelRelease = MODEL_RELEASE } }
      )
    whenever(modelShardsService.listModelShards(any()))
      .thenReturn(
        listModelShardsResponse {
          modelShards += modelShard {
            name = "$DATA_PROVIDER/modelShards/ms1"
            modelRelease = MODEL_RELEASE
            modelBlob = modelBlob { modelBlobPath = MODEL_BLOB_PATH }
            memoizedVidAssignmentEnabled = memoized
          }
        }
      )
  }

  private suspend fun stubMarkTransitions() {
    whenever(rawImpressionUploadModelLineService.markRawImpressionUploadModelLineLabeling(any()))
      .thenReturn(rawImpressionUploadModelLine {})
    whenever(
        rawImpressionUploadModelLineService.markRawImpressionUploadModelLinePoolAssigning(any())
      )
      .thenReturn(rawImpressionUploadModelLine {})
  }

  /**
   * Stubs the non-memoized fan-out RPCs: `listRawImpressionUploadFiles` returns [NUMBER_OF_SHARDS]
   * files each sized at the batch threshold (one batch per file), and `batchCreateVidLabelingJobs`
   * echoes one job per request named `${parent}/vidLabelingJobs/job-$i`.
   */
  private suspend fun stubNonMemoizedFilesAndJobs() {
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any())).thenAnswer {
      invocation ->
      val parent = invocation.getArgument<ListRawImpressionUploadFilesRequest>(0).parent
      listRawImpressionUploadFilesResponse {
        for (i in 0 until NUMBER_OF_SHARDS) {
          rawImpressionUploadFiles += rawImpressionUploadFile {
            name = "$parent/rawImpressionUploadFiles/file-$i"
            sizeBytes = MAX_FILE_BATCH_SIZE_BYTES
          }
        }
      }
    }
    whenever(vidLabelingJobService.batchCreateVidLabelingJobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<BatchCreateVidLabelingJobsRequest>(0)
      batchCreateVidLabelingJobsResponse {
        for ((i, createRequest) in request.requestsList.withIndex()) {
          vidLabelingJobs +=
            createRequest.vidLabelingJob.copy { name = "${request.parent}/vidLabelingJobs/job-$i" }
        }
      }
    }
  }

  private fun upload(
    id: String,
    state: RawImpressionUpload.State,
    createdAt: Instant,
    processingDeferred: Boolean = false,
    replacesRawImpressionUpload: String = "",
    doneBlobGeneration: Long = 0L,
    doneBlobCreateTime: Instant? = null,
    registrationComplete: Boolean = true,
    doneBlobUri: String = "gs://raw-bucket/edp7/2026-06-01/done",
  ) = rawImpressionUpload {
    name = "$DATA_PROVIDER/rawImpressionUploads/$id"
    this.state = state
    this.registrationComplete = registrationComplete
    createTime = Timestamps.fromMillis(createdAt.toEpochMilli())
    this.doneBlobUri = doneBlobUri
    this.doneBlobGeneration = doneBlobGeneration
    if (doneBlobCreateTime != null) {
      this.doneBlobCreateTime = Timestamps.fromMillis(doneBlobCreateTime.toEpochMilli())
    }
    this.processingDeferred = processingDeferred
    this.replacesRawImpressionUpload = replacesRawImpressionUpload
  }

  private fun createdModelLine(id: String = "ml1") = rawImpressionUploadModelLine {
    name = "$DATA_PROVIDER/rawImpressionUploads/upload-1/modelLines/$id"
    cmmsModelLine = MODEL_LINE
    state = RawImpressionUploadModelLine.State.CREATED
  }

  @Test
  fun `run delegates dispatch to the sequencer and surfaces the dispatched upload`() = runBlocking {
    stubUploads(created = listOf(upload("upload-1", RawImpressionUpload.State.CREATED, FIXED_NOW)))
    stubModelLines(createdModelLine())
    stubShardResolution(memoized = false)
    stubNonMemoizedFilesAndJobs()
    whenever(workItemsService.createWorkItem(any())).thenReturn(workItem {})
    stubMarkTransitions()

    val result = createMonitor().runDispatch()

    assertThat(result.dispatchedUpload).isEqualTo("$DATA_PROVIDER/rawImpressionUploads/upload-1")
    assertThat(result.dispatchError).isFalse()

    val metrics = collectMetrics()
    assertThat(metrics.counterValue(UPLOADS_DISPATCHED_METRIC)).isEqualTo(1)
    assertThat(metrics.gaugeValue(UPLOADS_QUEUED_METRIC)).isEqualTo(0)
  }

  @Test
  fun `run reports queued model lines and dispatches none when the line is already in progress`() =
    runBlocking {
      val active = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val queued = upload("upload-1", RawImpressionUpload.State.CREATED, FIXED_NOW)
      stubUploads(active = listOf(active), created = listOf(queued))
      // The active upload's model line is already running for MODEL_LINE, so the created upload's
      // model line for the same MODEL_LINE is held back rather than dispatched.
      stubModelLinesByParent(
        mapOf(
          active.name to
            listOf(modelLine(active.name, MODEL_LINE, RawImpressionUploadModelLine.State.LABELING)),
          queued.name to
            listOf(modelLine(queued.name, MODEL_LINE, RawImpressionUploadModelLine.State.CREATED)),
        )
      )

      val result = createMonitor().runDispatch()

      assertThat(result.dispatchedUpload).isNull()
      assertThat(result.queuedUploads).isEqualTo(1)
      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      assertThat(collectMetrics().gaugeValue(UPLOADS_QUEUED_METRIC)).isEqualTo(1)
    }

  @Test
  fun `run reports a dispatch error and sets the gauge when the sequencer throws`() = runBlocking {
    // The sequencer's first RPC (listUploads) fails, so dispatchNext() throws.
    whenever(rawImpressionUploadService.listRawImpressionUploads(any()))
      .thenThrow(StatusRuntimeException(Status.UNAVAILABLE))

    val result = createMonitor().runDispatch()

    assertThat(result.dispatchError).isTrue()
    assertThat(result.dispatchedUpload).isNull()

    val metricByName = collectMetrics().associateBy { it.name }
    assertThat(metricByName).containsKey(DISPATCH_ERRORS_METRIC)
    val point = metricByName.getValue(DISPATCH_ERRORS_METRIC).longGaugeData.points.single()
    assertThat(point.value).isEqualTo(1)
    assertThat(point.attributes.get(VidLabelingMonitorMetrics.DATA_PROVIDER_ATTR))
      .isEqualTo(DATA_PROVIDER)
  }

  @Test
  fun `run reports uploads stuck past the staleness SLA`() = runBlocking {
    val stuck =
      upload(
        "active-stuck",
        RawImpressionUpload.State.ACTIVE,
        FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(60),
      )
    stubUploads(active = listOf(stuck))
    stubModelLines() // No failed model lines on the stuck upload.

    val result = createMonitor().runHealth()

    assertThat(result.stuckUploads)
      .containsExactly("$DATA_PROVIDER/rawImpressionUploads/active-stuck")
    assertThat(result.hasIssues).isTrue()
    assertThat(collectMetrics().gaugeValue(UPLOADS_STUCK_METRIC)).isEqualTo(1)
  }

  @Test
  fun `health ignores quarantined and deferred uploads`() = runBlocking {
    whenever(rawImpressionUploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads +=
            upload(
              "correction",
              RawImpressionUpload.State.CORRECTION_REQUIRED,
              FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(60),
            )
          rawImpressionUploads +=
            upload(
              "deferred",
              RawImpressionUpload.State.CREATED,
              FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(60),
              processingDeferred = true,
            )
        }
      )

    val result = createMonitor().runHealth()

    assertThat(result.hasIssues).isFalse()
    verifyBlocking(rawImpressionUploadModelLineService, never()) {
      listRawImpressionUploadModelLines(any())
    }
  }

  @Test
  fun `run does not flag a recent ACTIVE upload as stuck`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines()

    val result = createMonitor().runHealth()

    assertThat(result.stuckUploads).isEmpty()
    assertThat(result.hasIssues).isFalse()
  }

  @Test
  fun `health diagnoses a missing availability checkpoint without replaying labeling`() =
    runBlocking<Unit> {
      val parent =
        upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
      val row = rawImpressionUploadModelLine {
        name = "${parent.name}/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        updateTime = Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(25)).toEpochMilli())
      }
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()

      val result = createMonitor().runHealth()

      assertThat(result.recoveredTransitions).isEqualTo(0)
      assertThat(result.unrecoverableRecoveries).isEqualTo(1)
      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      verifyBlocking(vidLabelingJobService, never()) { listVidLabelingJobs(any()) }
    }

  @Test
  fun `health recreates availability WorkItem when the labeler WorkItem is gone`() = runBlocking {
    val upload =
      upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
    val modelLine = rawImpressionUploadModelLine {
      name = "${upload.name}/modelLines/ml1"
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      pendingAvailabilityDates += date {
        year = 2026
        month = 6
        day = 1
      }
      updateTime = Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(25)).toEpochMilli())
      etag = "etag-1"
    }
    stubUploads(active = listOf(upload))
    stubModelLines(modelLine)
    stubFiles()
    val donePath =
      LabeledImpressionsBlobKeys.forDone(upload.name, MODEL_LINE, LocalDate.of(2026, 6, 1))
    seedLabeled("edp123/$donePath")
    whenever(vidLabelingJobService.listVidLabelingJobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListVidLabelingJobsRequest>(0)
      listVidLabelingJobsResponse {
        if (request.filter.state == VidLabelingJob.State.SUCCEEDED) {
          vidLabelingJobs += vidLabelingJob {
            name = "${upload.name}/vidLabelingJobs/vj1"
            cmmsModelLines += MODEL_LINE
            state = VidLabelingJob.State.SUCCEEDED
          }
        }
      }
    }
    whenever(workItemsService.getWorkItem(any())).thenAnswer {
      throw Status.NOT_FOUND.asRuntimeException()
    }
    whenever(workItemsService.createWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<CreateWorkItemRequest>(0)
      request.workItem.copy {
        name = "workItems/${request.workItemId}"
        state = WorkItem.State.QUEUED
        generation = 1L
      }
    }

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(1)
    assertThat(result.unrecoverableRecoveries).isEqualTo(0)
    val createCaptor = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService) { createWorkItem(createCaptor.capture()) }
    val request = createCaptor.firstValue
    val doneUri = "$VID_LABELED_IMPRESSIONS_PREFIX/$donePath"
    assertThat(request.workItemId)
      .isEqualTo(
        WorkItemIds.forDataAvailabilitySync(
          VidLabelingTraceAttributes.gcsObjectPathHash(doneUri),
          1L,
        )
      )
    assertThat(request.workItem.queue).isEqualTo(DataAvailabilitySyncWorkItems.QUEUE)
    val workItemParams = request.workItem.workItemParams.unpack<WorkItem.WorkItemParams>()
    assertThat(workItemParams.dataPathParams.dataPath).isEqualTo(doneUri)
    assertThat(workItemParams.dataPathParams.generation).isEqualTo(1L)
    val appParams = workItemParams.appParams.unpack<DataAvailabilitySyncParams>()
    assertThat(appParams.triggeringRawImpressionUpload).isEqualTo(upload.name)
    assertThat(appParams.rawImpressionUploadModelLine).isEqualTo(modelLine.name)
    assertThat(appParams.modelLine).isEqualTo(MODEL_LINE)
    assertThat(appParams.eventDate)
      .isEqualTo(
        date {
          year = 2026
          month = 6
          day = 1
        }
      )
  }

  @Test
  fun `health recreates availability directly without consuming labeler recovery attempts`() =
    runBlocking {
      val upload =
        upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
      val modelLine = rawImpressionUploadModelLine {
        name = "${upload.name}/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        pendingAvailabilityDates += date {
          year = 2026
          month = 6
          day = 1
        }
        updateTime = Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(25)).toEpochMilli())
      }
      stubUploads(active = listOf(upload))
      stubModelLines(modelLine)
      stubFiles()
      stubSucceededVidLabelingJob(upload.name)
      val donePath =
        LabeledImpressionsBlobKeys.forDone(upload.name, MODEL_LINE, LocalDate.of(2026, 6, 1))
      val doneKey = "edp123/$donePath"
      seedLabeled(doneKey)
      val doneCreateTime =
        checkNotNull(vidLabeledImpressionsStorageClient.getBlob(doneKey)).createTime
      whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
        val name = invocation.getArgument<GetWorkItemRequest>(0).name
        when {
          name == "workItems/$VID_LABELER_WORK_ITEM" -> workItem { queue = "queues/labeler" }
          name.startsWith("workItems/$VID_LABELER_WORK_ITEM-monitor-recovery-") ->
            workItem {
              createTime =
                Timestamps.fromMillis(
                  FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(1).toEpochMilli()
                )
            }
          else -> throw Status.NOT_FOUND.asRuntimeException()
        }
      }
      whenever(workItemsService.createWorkItem(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<CreateWorkItemRequest>(0)
        if (request.workItemId.startsWith("$VID_LABELER_WORK_ITEM-monitor-recovery-")) {
          throw Status.ALREADY_EXISTS.asRuntimeException()
        }
        request.workItem.copy {
          name = "workItems/${request.workItemId}"
          state = WorkItem.State.QUEUED
          generation = 1L
        }
      }

      val result = createMonitor().runHealth()

      assertThat(result.recoveredTransitions).isEqualTo(1)
      assertThat(result.recoveryExhausted).isEqualTo(0)
      val requests = argumentCaptor<CreateWorkItemRequest>()
      verifyBlocking(workItemsService, times(1)) { createWorkItem(requests.capture()) }
      val availabilityRequest =
        requests.allValues.single { it.workItem.queue == DataAvailabilitySyncWorkItems.QUEUE }
      val workItemParams =
        availabilityRequest.workItem.workItemParams.unpack<WorkItem.WorkItemParams>()
      assertThat(workItemParams.dataPathParams.generation).isEqualTo(1L)
      assertThat(workItemParams.dataPathParams.createTime.toInstant()).isEqualTo(doneCreateTime)
    }

  @Test
  fun `health retries the original availability execution without changing source identity`() =
    runBlocking<Unit> {
      val parent =
        upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(LocalDate.of(2026, 6, 1)))
      val originals = installAvailabilityWorkItems(WorkItem.State.FAILED)

      val result = createMonitor().runHealth()

      assertThat(result.recoveredTransitions).isEqualTo(1)
      assertThat(result.unrecoverableRecoveries).isEqualTo(0)
      val retries =
        argumentCaptor<
          org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
        >()
      verifyBlocking(workItemsService, times(1)) { retryWorkItem(retries.capture()) }
      val original = originals.getValue(retries.firstValue.name)
      assertThat(retries.firstValue.expectedWorkItemGeneration).isEqualTo(1L)
      assertThat(original.generation).isEqualTo(2L)
      assertThat(original.state).isEqualTo(WorkItem.State.QUEUED)
      assertThat(
          original.workItemParams.unpack<WorkItem.WorkItemParams>().dataPathParams.generation
        )
        .isEqualTo(1L)
      verifyBlocking(workItemsService, times(1)) { createWorkItem(any()) }
    }

  @Test
  fun `health redacts done key when availability marker read fails`() = runBlocking {
    val upload =
      upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
    val modelLine = rawImpressionUploadModelLine {
      name = "${upload.name}/modelLines/ml1"
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      pendingAvailabilityDates += date {
        year = 2026
        month = 6
        day = 1
      }
      updateTime = Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(25)).toEpochMilli())
    }
    stubUploads(active = listOf(upload))
    stubModelLines(modelLine)
    stubFiles()
    stubSucceededVidLabelingJob(upload.name)
    whenever(workItemsService.getWorkItem(any())).thenAnswer {
      throw Status.NOT_FOUND.asRuntimeException()
    }
    val donePath =
      LabeledImpressionsBlobKeys.forDone(upload.name, MODEL_LINE, LocalDate.of(2026, 6, 1))
    val sensitiveKey = "edp123/$donePath"
    val failingStorageClient = mock<StorageClient>()
    whenever(failingStorageClient.getBlob(any()))
      .thenThrow(IllegalStateException("Read failed for $sensitiveKey"))

    val result = createMonitor(labeledStorageClient = failingStorageClient).runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.unrecoverableRecoveries).isEqualTo(0)
    val doneUri = "$VID_LABELED_IMPRESSIONS_PREFIX/$donePath"
    val failureLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.monitor.done_read_failed ") }
    assertThat(failureLog.message).contains(VidLabelingTraceAttributes.gcsObjectPathHash(doneUri))
    assertThat(failureLog.thrown).isNull()
    assertThat(
        logRecords.any { sensitiveKey in it.message || sensitiveKey in (it.thrown?.message ?: "") }
      )
      .isFalse()
    val healthSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.monitor.health" }
    assertThat(healthSpan.status.statusCode).isEqualTo(StatusCode.ERROR)
  }

  @Test
  fun `health escalates availability recovery when its done marker is missing`() = runBlocking {
    val upload =
      upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
    stubUploads(active = listOf(upload))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "${upload.name}/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        pendingAvailabilityDates += date {
          year = 2026
          month = 6
          day = 1
        }
        updateTime = Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(25)).toEpochMilli())
      }
    )
    stubFiles()
    whenever(vidLabelingJobService.listVidLabelingJobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListVidLabelingJobsRequest>(0)
      listVidLabelingJobsResponse {
        if (request.filter.state == VidLabelingJob.State.SUCCEEDED) {
          vidLabelingJobs += vidLabelingJob {
            name = "${upload.name}/vidLabelingJobs/vj1"
            cmmsModelLines += MODEL_LINE
            state = VidLabelingJob.State.SUCCEEDED
          }
        }
      }
    }
    whenever(workItemsService.getWorkItem(any())).thenAnswer {
      throw Status.NOT_FOUND.asRuntimeException()
    }

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.unrecoverableRecoveries).isEqualTo(1)
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `health reconciles terminal WorkItem failures for all VID phases`() = runBlocking {
    val poolUpload = upload("pool-failed", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
    val rankUpload = upload("rank-failed", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
    val labelUpload = upload("label-failed", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
    val secondModelLine = "$MODEL_SUITE/modelLines/ml2"
    val poolModelLine =
      modelLine(poolUpload.name, MODEL_LINE, RawImpressionUploadModelLine.State.POOL_ASSIGNING)
    val rankModelLine =
      modelLine(rankUpload.name, MODEL_LINE, RawImpressionUploadModelLine.State.RANKING)
    val labelModelLine =
      modelLine(labelUpload.name, MODEL_LINE, RawImpressionUploadModelLine.State.LABELING)
    val secondLabelModelLine =
      modelLine(labelUpload.name, secondModelLine, RawImpressionUploadModelLine.State.LABELING)
    stubUploads(active = listOf(poolUpload, rankUpload, labelUpload))
    stubModelLinesByParent(
      mapOf(
        poolUpload.name to listOf(poolModelLine),
        rankUpload.name to listOf(rankModelLine),
        labelUpload.name to listOf(labelModelLine, secondLabelModelLine),
      )
    )
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})

    val poolJobName = "${poolUpload.name}/poolAssignmentJobs/pj1"
    whenever(poolAssignmentJobService.listPoolAssignmentJobs(any()))
      .thenReturn(
        listPoolAssignmentJobsResponse {
          poolAssignmentJobs += poolAssignmentJob {
            name = poolJobName
            cmmsModelLine = MODEL_LINE
            shardIndex = 0
            state = PoolAssignmentJob.State.CREATED
            etag = "pool-etag"
          }
        }
      )
    whenever(poolAssignmentJobService.markPoolAssignmentJobFailed(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<MarkPoolAssignmentJobFailedRequest>(0)
      poolAssignmentJob {
        name = request.name
        cmmsModelLine = MODEL_LINE
        state = PoolAssignmentJob.State.FAILED
      }
    }

    val rankJobName = "${rankUpload.name}/rankerJobs/rj1"
    whenever(rankerJobService.listRankerJobs(any()))
      .thenReturn(
        listRankerJobsResponse {
          rankerJobs += rankerJob {
            name = rankJobName
            cmmsModelLine = MODEL_LINE
            state = RankerJob.State.CREATED
            etag = "rank-etag"
          }
        }
      )
    whenever(rankerJobService.markRankerJobFailed(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<MarkRankerJobFailedRequest>(0)
      rankerJob {
        name = request.name
        cmmsModelLine = MODEL_LINE
        state = RankerJob.State.FAILED
      }
    }

    val labelJobName = "${labelUpload.name}/vidLabelingJobs/vj1"
    whenever(vidLabelingJobService.listVidLabelingJobs(any()))
      .thenReturn(
        listVidLabelingJobsResponse {
          vidLabelingJobs += vidLabelingJob {
            name = labelJobName
            cmmsModelLines += listOf(MODEL_LINE, secondModelLine)
            state = VidLabelingJob.State.CREATED
            etag = "label-etag"
          }
        }
      )
    whenever(vidLabelingJobService.markVidLabelingJobFailed(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<MarkVidLabelingJobFailedRequest>(0)
      vidLabelingJob {
        name = request.name
        cmmsModelLines += listOf(MODEL_LINE, secondModelLine)
        state = VidLabelingJob.State.FAILED
      }
    }

    val failedWorkItemNames =
      setOf(
        "workItems/${WorkItemIds.forSubpoolAssigner(poolUpload.name, MODEL_LINE, 0)}",
        "workItems/${WorkItemIds.forVidRankBuilder(rankJobName)}",
        "workItems/${WorkItemIds.forVidLabeler(labelJobName)}",
      )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      check(request.name in failedWorkItemNames)
      workItem {
        name = request.name
        state = WorkItem.State.FAILED
        generation = 1L
      }
    }
    whenever(rawImpressionUploadModelLineService.markRawImpressionUploadModelLineFailed(any()))
      .thenAnswer { invocation ->
        val request = invocation.getArgument<MarkRawImpressionUploadModelLineFailedRequest>(0)
        rawImpressionUploadModelLine {
          name = request.name
          state = RawImpressionUploadModelLine.State.FAILED
          failureReason = request.failureReason
        }
      }

    val result = createMonitor().runHealth()

    verifyBlocking(poolAssignmentJobService) { markPoolAssignmentJobFailed(any()) }
    verifyBlocking(rankerJobService) { markRankerJobFailed(any()) }
    verifyBlocking(vidLabelingJobService) { markVidLabelingJobFailed(any()) }
    val failedModelLines = argumentCaptor<MarkRawImpressionUploadModelLineFailedRequest>()
    verifyBlocking(rawImpressionUploadModelLineService, times(4)) {
      markRawImpressionUploadModelLineFailed(failedModelLines.capture())
    }
    assertThat(failedModelLines.allValues.map { it.name })
      .containsExactly(
        poolModelLine.name,
        rankModelLine.name,
        labelModelLine.name,
        secondLabelModelLine.name,
      )
    assertThat(failedModelLines.allValues.map { it.failureReason }.distinct())
      .containsExactly(RawImpressionUploadModelLine.FailureReason.PROCESSING_FAILURE)
    assertThat(result.failedModelLines)
      .containsAtLeast(
        poolModelLine.name,
        rankModelLine.name,
        labelModelLine.name,
        secondLabelModelLine.name,
      )
    Unit
  }

  @Test
  fun `health resumes Phase 2 failure reconciliation after a partial write`() = runBlocking {
    val uploadName = "$DATA_PROVIDER/rawImpressionUploads/label-partial"
    val secondModelLine = "$MODEL_SUITE/modelLines/ml2"
    val firstModelLineName = "$uploadName/modelLines/ml1"
    val secondModelLineName = "$uploadName/modelLines/ml2"
    var uploadState = RawImpressionUpload.State.ACTIVE
    val modelLineStates =
      mutableMapOf(
        MODEL_LINE to RawImpressionUploadModelLine.State.LABELING,
        secondModelLine to RawImpressionUploadModelLine.State.LABELING,
      )
    var jobState = VidLabelingJob.State.CREATED
    var failSecondModelLine = true
    var workItemReads = 0

    whenever(rawImpressionUploadService.listRawImpressionUploads(any())).thenAnswer {
      listRawImpressionUploadsResponse {
        rawImpressionUploads += rawImpressionUpload {
          name = uploadName
          state = uploadState
          createTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli())
        }
      }
    }
    whenever(rawImpressionUploadModelLineService.listRawImpressionUploadModelLines(any()))
      .thenAnswer {
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = firstModelLineName
            cmmsModelLine = MODEL_LINE
            state = modelLineStates.getValue(MODEL_LINE)
            etag = "line-1-etag"
          }
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = secondModelLineName
            cmmsModelLine = secondModelLine
            state = modelLineStates.getValue(secondModelLine)
            etag = "line-2-etag"
          }
        }
      }
    whenever(vidLabelingJobService.listVidLabelingJobs(any())).thenAnswer {
      listVidLabelingJobsResponse {
        vidLabelingJobs += vidLabelingJob {
          name = "$uploadName/vidLabelingJobs/vj1"
          cmmsModelLines += listOf(MODEL_LINE, secondModelLine)
          state = jobState
          etag = "job-etag"
          if (jobState == VidLabelingJob.State.FAILED) {
            errorMessage = "terminal WorkItem failure"
          }
        }
      }
    }
    whenever(vidLabelingJobService.markVidLabelingJobFailed(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<MarkVidLabelingJobFailedRequest>(0)
      jobState = VidLabelingJob.State.FAILED
      vidLabelingJob {
        name = request.name
        cmmsModelLines += listOf(MODEL_LINE, secondModelLine)
        state = jobState
        errorMessage = request.errorMessage
      }
    }
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      workItemReads++
      workItem {
        name = request.name
        state = WorkItem.State.FAILED
        generation = 1L
      }
    }
    whenever(rawImpressionUploadModelLineService.markRawImpressionUploadModelLineFailed(any()))
      .thenAnswer { invocation ->
        val request = invocation.getArgument<MarkRawImpressionUploadModelLineFailedRequest>(0)
        if (request.name == secondModelLineName && failSecondModelLine) {
          failSecondModelLine = false
          throw Status.UNAVAILABLE.asRuntimeException()
        }
        val cmmsModelLine = if (request.name == firstModelLineName) MODEL_LINE else secondModelLine
        modelLineStates[cmmsModelLine] = RawImpressionUploadModelLine.State.FAILED
        uploadState = RawImpressionUpload.State.FAILED
        rawImpressionUploadModelLine {
          name = request.name
          this.cmmsModelLine = cmmsModelLine
          state = RawImpressionUploadModelLine.State.FAILED
          failureReason = request.failureReason
        }
      }
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})

    assertFailsWith<IllegalStateException> { createMonitor().runHealth() }

    assertThat(jobState).isEqualTo(VidLabelingJob.State.FAILED)
    assertThat(modelLineStates.getValue(MODEL_LINE))
      .isEqualTo(RawImpressionUploadModelLine.State.FAILED)
    assertThat(modelLineStates.getValue(secondModelLine))
      .isEqualTo(RawImpressionUploadModelLine.State.LABELING)

    val result = createMonitor().runHealth()

    assertThat(modelLineStates.getValue(secondModelLine))
      .isEqualTo(RawImpressionUploadModelLine.State.FAILED)
    assertThat(result.failedModelLines).containsAtLeast(firstModelLineName, secondModelLineName)
    assertThat(workItemReads).isEqualTo(1)
    verifyBlocking(vidLabelingJobService, times(1)) { markVidLabelingJobFailed(any()) }
  }

  @Test
  fun `health preserves an active operator retry for a failed phase job`() = runBlocking {
    val uploadName = "$DATA_PROVIDER/rawImpressionUploads/rank-retry"
    val failureAttemptId = "work-item-attempt-1"
    val rankJobName = "$uploadName/rankerJobs/rj1"
    val originalWorkItemId = WorkItemIds.forVidRankBuilder(rankJobName)
    val retryWorkItemId = RequestIds.forRetriedWorkItem(originalWorkItemId, failureAttemptId)
    stubUploads(active = listOf(upload("rank-retry", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$uploadName/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
        this.failureAttemptId = failureAttemptId
        etag = "line-etag"
      }
    )
    whenever(rankerJobService.listRankerJobs(any()))
      .thenReturn(
        listRankerJobsResponse {
          rankerJobs += rankerJob {
            name = rankJobName
            cmmsModelLine = MODEL_LINE
            state = RankerJob.State.FAILED
            errorMessage = "original failure"
          }
          totalSize = 1
        }
      )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      check(request.name == "workItems/$retryWorkItemId")
      workItem {
        name = request.name
        state = WorkItem.State.QUEUED
        generation = 1L
      }
    }
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})

    val result = createMonitor().runHealth()

    verifyBlocking(rankerJobService, never()) { markRankerJobFailed(any()) }
    verifyBlocking(rawImpressionUploadModelLineService, never()) {
      markRawImpressionUploadModelLineFailed(any())
    }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
    assertThat(result.failedModelLines).isEmpty()
  }

  @Test
  fun `health does not apply an earlier phase retry id to a new terminal failure`() = runBlocking {
    val uploadName = "$DATA_PROVIDER/rawImpressionUploads/rank-new-failure"
    val rankJobName = "$uploadName/rankerJobs/rj1"
    val originalWorkItemId = WorkItemIds.forVidRankBuilder(rankJobName)
    val modelLineName = "$uploadName/modelLines/ml1"
    stubUploads(
      active = listOf(upload("rank-new-failure", RawImpressionUpload.State.ACTIVE, FIXED_NOW))
    )
    stubModelLines(
      rawImpressionUploadModelLine {
        name = modelLineName
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
        failureAttemptId = "earlier-phase-attempt"
        etag = "line-etag"
      }
    )
    whenever(rankerJobService.listRankerJobs(any()))
      .thenReturn(
        listRankerJobsResponse {
          rankerJobs += rankerJob {
            name = rankJobName
            cmmsModelLine = MODEL_LINE
            state = RankerJob.State.CREATED
            etag = "rank-etag"
          }
          totalSize = 1
        }
      )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      check(request.name == "workItems/$originalWorkItemId")
      workItem {
        name = request.name
        state = WorkItem.State.FAILED
        generation = 1L
      }
    }
    whenever(rankerJobService.markRankerJobFailed(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<MarkRankerJobFailedRequest>(0)
      rankerJob {
        name = request.name
        cmmsModelLine = MODEL_LINE
        state = RankerJob.State.FAILED
      }
    }
    whenever(rawImpressionUploadModelLineService.markRawImpressionUploadModelLineFailed(any()))
      .thenAnswer { invocation ->
        val request = invocation.getArgument<MarkRawImpressionUploadModelLineFailedRequest>(0)
        rawImpressionUploadModelLine {
          name = request.name
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.FAILED
          failureReason = request.failureReason
        }
      }
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})

    val result = createMonitor().runHealth()

    verifyBlocking(rankerJobService) { markRankerJobFailed(any()) }
    verifyBlocking(rawImpressionUploadModelLineService) {
      markRawImpressionUploadModelLineFailed(any())
    }
    assertThat(result.failedModelLines).contains(modelLineName)
  }

  @Test
  fun `health defers stale healing availability handoff while operation is active`() = runBlocking {
    val operationName = "$DATA_PROVIDER/uploadHealingOperations/healing-1"
    val upload =
      upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
        .copy { uploadHealingOperation = operationName }
    val modelLine = rawImpressionUploadModelLine {
      name = "${upload.name}/modelLines/ml1"
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      updateTime = Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(25)).toEpochMilli())
      etag = "etag-1"
    }
    stubUploads(active = listOf(upload))
    stubModelLines(modelLine)
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})
    whenever(uploadHealingOperationService.getUploadHealingOperation(any()))
      .thenReturn(
        uploadHealingOperation {
          name = operationName
          state = UploadHealingOperation.State.DRAINING
        }
      )

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.stuckUploads).isEmpty()
    assertThat(result.hasIssues).isFalse()
    assertThat(collectMetrics().gaugeValue(UPLOADS_STUCK_METRIC)).isEqualTo(0)
    verifyBlocking(vidLabelingJobService, never()) { listVidLabelingJobs(any()) }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `health schedules pending availability after healing operation completes`() =
    runBlocking<Unit> {
      val operationName = "$DATA_PROVIDER/uploadHealingOperations/healing-1"
      val parent =
        upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW.minus(Duration.ofHours(25)))
          .copy { uploadHealingOperation = operationName }
      val row = availabilityRow(parent.name, LocalDate.of(2026, 6, 1))
      stubUploads(active = listOf(parent))
      stubModelLines(row)
      stubFiles()
      seedAvailabilityMarkers(parent.name, listOf(LocalDate.of(2026, 6, 1)))
      whenever(uploadHealingOperationService.getUploadHealingOperation(any()))
        .thenReturn(
          uploadHealingOperation {
            name = operationName
            state = UploadHealingOperation.State.COMPLETE
          }
        )
      whenever(workItemsService.createWorkItem(any())).thenAnswer {
        val request = it.getArgument<CreateWorkItemRequest>(0)
        request.workItem.copy {
          name = "workItems/${request.workItemId}"
          state = WorkItem.State.QUEUED
          generation = 1L
        }
      }

      val result = createMonitor().runHealth()

      assertThat(result.recoveredTransitions).isEqualTo(1)
      val created = argumentCaptor<CreateWorkItemRequest>()
      verifyBlocking(workItemsService) { createWorkItem(created.capture()) }
      assertThat(created.firstValue.workItem.queue).isEqualTo(DataAvailabilitySyncWorkItems.QUEUE)
      verifyBlocking(vidLabelingJobService, never()) { listVidLabelingJobs(any()) }
    }

  @Test
  fun `health does not create work for missing availability checkpoints or failed models`() =
    runBlocking {
      val active = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
      val failed = upload("failed-1", RawImpressionUpload.State.FAILED, FIXED_NOW.minusSeconds(1))
      stubUploads(active = listOf(active), failed = listOf(failed))
      stubModelLinesByParent(
        mapOf(
          active.name to
            listOf(
              rawImpressionUploadModelLine {
                name = "${active.name}/modelLines/ml1"
                cmmsModelLine = MODEL_LINE
                state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
                updateTime =
                  Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofHours(11)).toEpochMilli())
              }
            ),
          failed.name to
            listOf(
              rawImpressionUploadModelLine {
                name = "${failed.name}/modelLines/ml1"
                cmmsModelLine = MODEL_LINE
                state = RawImpressionUploadModelLine.State.FAILED
                updateTime =
                  Timestamps.fromMillis(FIXED_NOW.minus(Duration.ofDays(1)).toEpochMilli())
              }
            ),
        )
      )
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenReturn(listRawImpressionUploadFilesResponse {})

      val result = createMonitor().runHealth()

      assertThat(result.recoveredTransitions).isEqualTo(0)
      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
    }

  @Test
  fun `run reports FAILED model lines on ACTIVE uploads`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    val failedModelLine = rawImpressionUploadModelLine {
      name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.FAILED
    }
    stubModelLines(failedModelLine)

    val result = createMonitor().runHealth()

    assertThat(result.failedModelLines)
      .containsExactly("$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1")
    assertThat(result.hasIssues).isTrue()
    assertThat(collectMetrics().gaugeValue(FAILED_UPLOADS_METRIC)).isEqualTo(1)
  }

  @Test
  fun `run counts one failed upload when a single upload has multiple FAILED model lines`() =
    runBlocking {
      stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
      stubModelLines(
        rawImpressionUploadModelLine {
          name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.FAILED
        },
        rawImpressionUploadModelLine {
          name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml2"
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.FAILED
        },
      )

      val result = createMonitor().runHealth()

      // Both FAILED lines surface, but failed_uploads counts the single upload, not 2.
      assertThat(result.failedModelLines).hasSize(2)
      assertThat(collectMetrics().gaugeValue(FAILED_UPLOADS_METRIC)).isEqualTo(1)
    }

  @Test
  fun `run reports a CREATED upload stuck past the staleness SLA`() = runBlocking {
    // An ACTIVE upload already holds MODEL_LINE, so the sequencer cannot activate the CREATED
    // upload; it then ages past the SLA and must be surfaced as stuck.
    val active = upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)
    val stuckCreated =
      upload(
        "created-stuck",
        RawImpressionUpload.State.CREATED,
        FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(60),
      )
    stubUploads(active = listOf(active), created = listOf(stuckCreated))
    stubModelLinesByParent(
      mapOf(
        active.name to
          listOf(modelLine(active.name, MODEL_LINE, RawImpressionUploadModelLine.State.LABELING)),
        stuckCreated.name to
          listOf(
            modelLine(stuckCreated.name, MODEL_LINE, RawImpressionUploadModelLine.State.CREATED)
          ),
      )
    )

    val result = createMonitor().runHealth()

    assertThat(result.stuckUploads)
      .containsExactly("$DATA_PROVIDER/rawImpressionUploads/created-stuck")
    assertThat(result.hasIssues).isTrue()
  }

  @Test
  fun `run reports FAILED model lines on a FAILED upload`() = runBlocking {
    // A FAILED upload (state rolled up after its model lines terminated) is terminal, so it is not
    // flagged as stuck, but its FAILED model lines must still surface.
    stubUploads(failed = listOf(upload("failed-1", RawImpressionUpload.State.FAILED, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/failed-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.FAILED
      }
    )

    val result = createMonitor().runHealth()

    assertThat(result.stuckUploads).isEmpty()
    assertThat(result.failedModelLines)
      .containsExactly("$DATA_PROVIDER/rawImpressionUploads/failed-1/modelLines/ml1")
    assertThat(result.hasIssues).isTrue()
  }

  private suspend fun seedRaw(vararg keys: String) {
    for (key in keys) {
      rawImpressionsStorageClient.writeBlob(key, flowOf(ByteString.copyFromUtf8("x")))
    }
  }

  private suspend fun seedRawVersion(key: String): Long =
    (rawImpressionsStorageClient.writeBlob(key, flowOf(ByteString.copyFromUtf8("x")))
        as ConditionalOperationStorageClient.Blob)
      .freshnessToken
      .toLong()

  private suspend fun seedLabeled(vararg keys: String) {
    for (key in keys) {
      vidLabeledImpressionsStorageClient.writeBlob(key, flowOf(ByteString.copyFromUtf8("x")))
    }
  }

  private fun labeledDoneKey(rawImpressionUpload: String, eventDate: LocalDate): String =
    SelectedStorageClient.parseBlobUri(
        LabeledImpressionsBlobKeys.forDoneUri(
          VID_LABELED_IMPRESSIONS_PREFIX,
          rawImpressionUpload,
          MODEL_LINE,
          eventDate,
        )
      )
      .key

  private suspend fun stubFiles(vararg files: RawImpressionUploadFile) {
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(
        listRawImpressionUploadFilesResponse { rawImpressionUploadFiles += files.toList() }
      )
  }

  private suspend fun stubSucceededVidLabelingJob(uploadName: String) {
    whenever(vidLabelingJobService.listVidLabelingJobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListVidLabelingJobsRequest>(0)
      listVidLabelingJobsResponse {
        if (request.filter.state == VidLabelingJob.State.SUCCEEDED) {
          vidLabelingJobs += vidLabelingJob {
            name = "$uploadName/vidLabelingJobs/vj1"
            cmmsModelLines += MODEL_LINE
            state = VidLabelingJob.State.SUCCEEDED
          }
        }
      }
    }
  }

  /**
   * Stubs `listRankerJobs` for a `(upload, model line)`: the unfiltered count returns [total], the
   * CREATED/FAILED count returns [nonSucceeded], and the SUCCEEDED page returns one job named
   * [succeededJobName].
   */
  private suspend fun stubRankerJobs(total: Int, nonSucceeded: Int, succeededJobName: String) {
    whenever(rankerJobService.listRankerJobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRankerJobsRequest>(0)
      val states = request.filter.stateInList
      listRankerJobsResponse {
        when {
          states.isEmpty() -> totalSize = total
          states.contains(RankerJob.State.SUCCEEDED) -> rankerJobs += rankerJob {
              name = succeededJobName
            }
          else -> totalSize = nonSucceeded
        }
      }
    }
  }

  @Test
  fun `reports wholly unregistered raw directory without a done blob`() = runBlocking {
    stubUploads()
    stubModelLines()
    stubFiles()
    seedRaw("edp7/2026-06-02/data-1")

    createMonitor().runHealth()

    val metrics = collectMetrics()
    assertUploadHygieneIssue(metrics, "missing_done_blobs")
    val hygiene =
      metrics
        .single { it.name == "edpa.vid_labeling_monitor.upload_hygiene_issues" }
        .longGaugeData
        .points
        .single()
    assertThat(hygiene.value).isEqualTo(1)
    assertThat(
        hygiene.attributes.get(AttributeKey.stringKey("edpa.vid_labeling_monitor.data_provider"))
      )
      .isEqualTo(DATA_PROVIDER)
  }

  @Test
  fun `health streams registered files across uploads at maximum page size`() = runBlocking {
    stubUploads()
    stubModelLines()
    stubFiles()

    createMonitor().runHealth()

    val requests = argumentCaptor<ListRawImpressionUploadFilesRequest>()
    verifyBlocking(rawImpressionUploadFileService, times(1)) {
      listRawImpressionUploadFiles(requests.capture())
    }
    assertThat(requests.firstValue.parent).isEqualTo("$DATA_PROVIDER/rawImpressionUploads/-")
    assertThat(requests.firstValue.pageSize).isEqualTo(1000)
  }

  @Test
  fun `reports unregistered done-only directory`() = runBlocking {
    stubUploads()
    stubModelLines()
    stubFiles()
    seedRaw("edp7/2026-06-01/done")

    createMonitor().runHealth()

    val metrics = collectMetrics()
    assertThat(metrics.gaugeValue("edpa.vid_labeling_monitor.zero_impression_dates")).isEqualTo(1)
    assertThat(metrics.gaugeValue("edpa.vid_labeling_monitor.missing_done_blobs")).isEqualTo(0)
    assertUploadHygieneIssue(collectMetrics(), "zero_impression_dates")
  }

  @Test
  fun `does not report no-op done rewrite as unregistered`() = runBlocking {
    val dataGeneration = seedRawVersion("edp7/2026-06-01/data-1")
    val registeredDoneGeneration = seedRawVersion("edp7/2026-06-01/done")
    val registeredUpload =
      upload(
        "completed-1",
        RawImpressionUpload.State.COMPLETED,
        FIXED_NOW,
        doneBlobGeneration = registeredDoneGeneration,
        doneBlobCreateTime = Instant.EPOCH,
      )
    stubUploads(completed = listOf(registeredUpload))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "${registeredUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        blobGeneration = dataGeneration
      }
    )
    seedRawVersion("edp7/2026-06-01/done")

    val result = createMonitor().runHealth()

    assertThat(result.unregisteredDoneBlobs).isEqualTo(0)
  }

  @Test
  fun `reports unchanged manifest after failed upload as unregistered`() = runBlocking {
    val dataGeneration = seedRawVersion("edp7/2026-06-01/data-1")
    val failedDoneGeneration = seedRawVersion("edp7/2026-06-01/done")
    val failedUpload =
      upload(
        "failed-1",
        RawImpressionUpload.State.FAILED,
        FIXED_NOW,
        doneBlobGeneration = failedDoneGeneration,
        doneBlobCreateTime = Instant.EPOCH,
      )
    stubUploads(failed = listOf(failedUpload))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "${failedUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        blobGeneration = dataGeneration
      }
    )
    seedRawVersion("edp7/2026-06-01/done")

    val result = createMonitor().runHealth()

    assertThat(result.unregisteredDoneBlobs).isEqualTo(1)
  }

  @Test
  fun `reports changed manifest after done rewrite as unregistered`() = runBlocking {
    val registeredDataGeneration = seedRawVersion("edp7/2026-06-01/data-1")
    val registeredDoneGeneration = seedRawVersion("edp7/2026-06-01/done")
    val registeredUpload =
      upload(
        "completed-1",
        RawImpressionUpload.State.COMPLETED,
        FIXED_NOW,
        doneBlobGeneration = registeredDoneGeneration,
        doneBlobCreateTime = Instant.EPOCH,
      )
    stubUploads(completed = listOf(registeredUpload))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "${registeredUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        blobGeneration = registeredDataGeneration
      }
    )
    seedRawVersion("edp7/2026-06-01/data-1")
    seedRawVersion("edp7/2026-06-01/done")

    val result = createMonitor().runHealth()

    assertThat(result.unregisteredDoneBlobs).isEqualTo(1)
  }

  @Test
  fun `reports incompletely registered done generation as unregistered`() = runBlocking {
    val dataGeneration = seedRawVersion("edp7/2026-06-01/data-1")
    val doneGeneration = seedRawVersion("edp7/2026-06-01/done")
    val incompleteUpload =
      upload(
        "created-1",
        RawImpressionUpload.State.CREATED,
        FIXED_NOW,
        doneBlobGeneration = doneGeneration,
        doneBlobCreateTime = Instant.EPOCH,
        registrationComplete = false,
      )
    stubUploads(created = listOf(incompleteUpload))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "${incompleteUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        blobGeneration = dataGeneration
      }
    )

    val result = createMonitor().runHealth()

    assertThat(result.unregisteredDoneBlobs).isEqualTo(1)
  }

  @Test
  fun `reports marker older than latest registered revision as unregistered`() = runBlocking {
    val dataGeneration = seedRawVersion("edp7/2026-06-01/data-1")
    val registeredDoneGeneration = seedRawVersion("edp7/2026-06-01/done")
    val registeredUpload =
      upload(
        "completed-1",
        RawImpressionUpload.State.COMPLETED,
        FIXED_NOW,
        doneBlobGeneration = registeredDoneGeneration,
        doneBlobCreateTime = Instant.parse("2030-01-01T00:00:00Z"),
      )
    stubUploads(completed = listOf(registeredUpload))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "${registeredUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        blobGeneration = dataGeneration
      }
    )
    seedRawVersion("edp7/2026-06-01/done")

    val result = createMonitor().runHealth()

    assertThat(result.unregisteredDoneBlobs).isEqualTo(1)
  }

  @Test
  fun `does not match registered done identity from another bucket`() = runBlocking {
    val dataGeneration = seedRawVersion("edp7/2026-06-01/data-1")
    val doneGeneration = seedRawVersion("edp7/2026-06-01/done")
    val oldBucketUpload =
      upload(
        "completed-1",
        RawImpressionUpload.State.COMPLETED,
        FIXED_NOW,
        doneBlobGeneration = doneGeneration,
        doneBlobCreateTime = Instant.EPOCH,
        doneBlobUri = "gs://old-raw-bucket/edp7/2026-06-01/done",
      )
    stubUploads(completed = listOf(oldBucketUpload))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "${oldBucketUpload.name}/files/file-1"
        blobUri = "gs://old-raw-bucket/edp7/2026-06-01/data-1"
        blobGeneration = dataGeneration
      }
    )

    val result = createMonitor().runHealth()

    assertThat(result.unregisteredDoneBlobs).isEqualTo(1)
    assertUploadHygieneIssue(collectMetrics(), "unregistered_done_blobs")
  }

  @Test
  fun `reports late-arriving files uploaded after the done blob`() = runBlocking {
    seedRaw("edp7/2026-06-01/data-on-time")
    val doneGeneration = seedRawVersion("edp7/2026-06-01/done")
    stubUploads(
      completed =
        listOf(
          upload(
            "complete",
            RawImpressionUpload.State.COMPLETED,
            FIXED_NOW,
            doneBlobGeneration = doneGeneration,
          )
        )
    )
    stubModelLines()
    stubFiles()
    seedRaw("edp7/2026-06-01/data-late")

    val createTimes =
      mapOf(
        "data-on-time" to FIXED_NOW.minusSeconds(120),
        "done" to FIXED_NOW.minusSeconds(60),
        "data-late" to FIXED_NOW.minusSeconds(30),
      )
    val storage =
      object : StorageClient by rawImpressionsStorageClient {
        override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> =
          rawImpressionsStorageClient.listBlobs(prefix).map { blob ->
            object :
              ConditionalOperationStorageClient.Blob by (blob
                as ConditionalOperationStorageClient.Blob) {
              override val createTime = createTimes.getValue(blob.blobKey.substringAfterLast('/'))
            }
          }
      }
    createMonitor(rawStorageClient = storage).runHealth()

    assertUploadHygieneIssue(collectMetrics(), "late_arriving_files")
  }

  @Test
  fun `reports overlapping parent and child done markers`() = runBlocking {
    seedRaw("edp7/2026-06-01/backfill/data")
    val child = seedRawVersion("edp7/2026-06-01/backfill/done")
    val parent = seedRawVersion("edp7/2026-06-01/done")
    stubUploads(
      completed =
        listOf(
          upload(
            "parent",
            RawImpressionUpload.State.COMPLETED,
            FIXED_NOW,
            doneBlobGeneration = parent,
          ),
          upload(
            "child",
            RawImpressionUpload.State.COMPLETED,
            FIXED_NOW,
            doneBlobGeneration = child,
            doneBlobUri = "gs://raw-bucket/edp7/2026-06-01/backfill/done",
          ),
        )
    )
    stubModelLines()
    stubFiles()

    val result = createMonitor().runHealth()

    assertThat(result.ambiguousDoneMarkerLayouts).isEqualTo(1)
    assertThat(
        collectMetrics().gaugeValue("edpa.vid_labeling_monitor.ambiguous_done_marker_layouts")
      )
      .isEqualTo(1)
    assertUploadHygieneIssue(collectMetrics(), "ambiguous_done_marker_layouts")
  }

  @Test
  fun `data-quality check failed gauge is 0 on a healthy run`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines()
    stubFiles()

    val result = createMonitor().runHealth()

    assertThat(result.dataQualityCheckFailed).isFalse()
    val metrics = collectMetrics()
    assertThat(metrics.gaugeValue("edpa.vid_labeling_monitor.data_quality_check_failed"))
      .isEqualTo(0)
    assertThat(metrics.gaugeValue("edpa.vid_labeling_monitor.upload_hygiene_issues")).isEqualTo(0)
    assertUploadHygieneObservation(metrics, "clean")
  }

  @Test
  fun `flags data-quality check failure and stays non-blocking when the crawl throws`() =
    runBlocking {
      stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
      stubModelLines()
      stubFiles()
      seedRaw("edp7/2026-06-02/data-1")
      val monitor = createMonitor()
      monitor.runHealth()
      val precedingRun = collectMetrics()
      assertThat(precedingRun.gaugeValue("edpa.vid_labeling_monitor.upload_hygiene_issues"))
        .isEqualTo(1)
      assertThat(precedingRun.gaugeValue("edpa.vid_labeling_monitor.upload_hygiene_check_time"))
        .isEqualTo(FIXED_NOW.toEpochMilli())
      metricExporter.reset()
      spanExporter.reset()
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenThrow(StatusRuntimeException(Status.INTERNAL))

      // Non-blocking: the health run completes despite the crawl failure.
      val later = FIXED_NOW.plusSeconds(60)
      val result = createMonitor(clock = Clock.fixed(later, fixedClock.zone)).runHealth()
      val failedRun = collectMetrics()
      assertThat(failedRun.gaugeValue("edpa.vid_labeling_monitor.upload_hygiene_issues"))
        .isEqualTo(0)
      val checkRuns =
        failedRun
          .single { it.name == "edpa.vid_labeling_monitor.upload_hygiene_check_time" }
          .longGaugeData
          .points
          .associate { it.attributes.get(AttributeKey.stringKey("check_result")) to it.value }
      assertThat(checkRuns).containsEntry("failed", later.toEpochMilli())

      assertThat(result.dataQualityCheckFailed).isTrue()
      assertThat(result.hasIssues).isTrue()
      assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.data_quality_check_failed"))
        .isEqualTo(1)
      val healthSpan =
        spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.monitor.health" }
      assertThat(healthSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("failed")
      val failureLog =
        logRecords.single {
          it.message.contains("event=edpa.vid_labeling.monitor.data_quality_failed ")
        }
      assertThat(failureLog.message).contains("xmm.lifecycle.stage=monitor_health")
      assertThat(failureLog.message).contains("xmm.outcome=failed")
      assertThat(failureLog.message).contains("xmm.error.type=")
      assertThat(failureLog.message).contains("xmm.error.code=grpc.INTERNAL")
    }

  @Test
  fun `reports missing raw files for a registered file absent from storage`() = runBlocking {
    // Directional metadata -> storage signal: the file is registered (with an event_date) but its
    // blob is gone from storage (data loss).
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      }
    )

    createMonitor().runHealth()

    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_raw_files"))
      .isEqualTo(1)
  }

  @Test
  fun `reports missing files from a nonempty correction upload`() = runBlocking {
    stubUploads(
      correctionRequired =
        listOf(upload("correction-1", RawImpressionUpload.State.CORRECTION_REQUIRED, FIXED_NOW))
    )
    stubModelLines()
    stubFiles(
      rawImpressionUploadFile {
        name = "$DATA_PROVIDER/rawImpressionUploads/correction-1/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      }
    )

    createMonitor().runHealth()

    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_raw_files"))
      .isEqualTo(1)
  }

  @Test
  fun `does not report deleted files after no-replacement candidate is purged`() = runBlocking {
    val predecessor = upload("original-1", RawImpressionUpload.State.FAILED, FIXED_NOW)
    val correctionUpload =
      upload(
        "correction-1",
        RawImpressionUpload.State.REMOVED_WITHOUT_REPLACEMENT,
        FIXED_NOW,
        replacesRawImpressionUpload = predecessor.name,
      )
    stubUploads(failed = listOf(predecessor), removedWithoutReplacement = listOf(correctionUpload))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "${predecessor.name}/modelLines/ml1"
        state = RawImpressionUploadModelLine.State.FAILED
        recoveryAction = RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_NO_REPLACEMENT
      }
    )
    stubFiles(
      rawImpressionUploadFile {
        name = "${correctionUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/deleted-data"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      }
    )

    createMonitor().runHealth()

    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_raw_files"))
      .isEqualTo(0)
  }

  @Test
  fun `reports missing labeled outputs for a completed model line and date with no done blob`() =
    runBlocking {
      stubUploads(
        completed = listOf(upload("done-1", RawImpressionUpload.State.COMPLETED, FIXED_NOW))
      )
      stubModelLines(
        modelLine(
          "$DATA_PROVIDER/rawImpressionUploads/done-1",
          MODEL_LINE,
          RawImpressionUploadModelLine.State.COMPLETED,
        )
      )
      // One registered file dated 2026-06-01; no labeled done blob for (ml1, 2026-06-01).
      stubFiles(
        rawImpressionUploadFile {
          name = "$DATA_PROVIDER/rawImpressionUploads/done-1/files/file-1"
          blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
          eventDate = date {
            year = 2026
            month = 6
            day = 1
          }
        }
      )

      createMonitor().runHealth()

      assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_labeled_outputs"))
        .isEqualTo(1)
    }

  @Test
  fun `does not report missing labeled outputs when the labeled done blob exists`() = runBlocking {
    val completedUpload = upload("done-1", RawImpressionUpload.State.COMPLETED, FIXED_NOW)
    // The labeler writes an upload-specific marker for the input event date whether or not any
    // impression survived filtering, so a fully-dropped date is finalized and not a false positive.
    stubUploads(completed = listOf(completedUpload))
    stubModelLines(
      modelLine(
        "$DATA_PROVIDER/rawImpressionUploads/done-1",
        MODEL_LINE,
        RawImpressionUploadModelLine.State.COMPLETED,
      )
    )
    stubFiles(
      rawImpressionUploadFile {
        name = "$DATA_PROVIDER/rawImpressionUploads/done-1/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      }
    )
    seedLabeled(labeledDoneKey(completedUpload.name, LocalDate.of(2026, 6, 1)))

    createMonitor().runHealth()

    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_labeled_outputs"))
      .isEqualTo(0)
  }

  @Test
  fun `reports missing labeled output when done blob exists only at bucket root`() = runBlocking {
    val completedUpload = upload("done-1", RawImpressionUpload.State.COMPLETED, FIXED_NOW)
    stubUploads(completed = listOf(completedUpload))
    stubModelLines(
      modelLine(completedUpload.name, MODEL_LINE, RawImpressionUploadModelLine.State.COMPLETED)
    )
    stubFiles(
      rawImpressionUploadFile {
        name = "${completedUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/data-1"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      }
    )
    seedLabeled(
      LabeledImpressionsBlobKeys.forDone(completedUpload.name, MODEL_LINE, LocalDate.of(2026, 6, 1))
    )

    createMonitor().runHealth()

    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_labeled_outputs"))
      .isEqualTo(1)
  }

  @Test
  fun `same-date uploads require their own labeled done markers`() = runBlocking {
    val mainUpload = upload("main", RawImpressionUpload.State.COMPLETED, FIXED_NOW)
    val advertiserUpload =
      upload("advertiser", RawImpressionUpload.State.COMPLETED, FIXED_NOW.plusSeconds(1))
    stubUploads(completed = listOf(mainUpload, advertiserUpload))
    stubModelLinesByParent(
      mapOf(
        mainUpload.name to
          listOf(
            modelLine(mainUpload.name, MODEL_LINE, RawImpressionUploadModelLine.State.COMPLETED)
          ),
        advertiserUpload.name to
          listOf(
            modelLine(
              advertiserUpload.name,
              MODEL_LINE,
              RawImpressionUploadModelLine.State.COMPLETED,
            )
          ),
      )
    )
    stubFiles(
      rawImpressionUploadFile {
        name = "${mainUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/main"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      },
      rawImpressionUploadFile {
        name = "${advertiserUpload.name}/files/file-1"
        blobUri = "gs://raw-bucket/edp7/2026-06-01/advertiser"
        eventDate = date {
          year = 2026
          month = 6
          day = 1
        }
      },
    )
    seedLabeled(labeledDoneKey(mainUpload.name, LocalDate.of(2026, 6, 1)))

    createMonitor().runHealth()

    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.missing_labeled_outputs"))
      .isEqualTo(1)
  }

  @Test
  fun `recovers a stuck POOL_ASSIGNING model line by re-publishing a shard WorkItem`() =
    runBlocking {
      val uploadName = "$DATA_PROVIDER/rawImpressionUploads/active-1"
      stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
      stubModelLines(
        rawImpressionUploadModelLine {
          name = "$uploadName/modelLines/ml1"
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.POOL_ASSIGNING
        }
      )
      whenever(poolAssignmentJobService.listPoolAssignmentJobs(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<ListPoolAssignmentJobsRequest>(0)
        listPoolAssignmentJobsResponse {
          if (request.pageToken.isEmpty()) {
            poolAssignmentJobs += poolAssignmentJob {
              name = "$uploadName/poolAssignmentJobs/pa1"
              cmmsModelLine = MODEL_LINE
              shardIndex = 1
              state = PoolAssignmentJob.State.SUCCEEDED
            }
            nextPageToken = "next"
          } else {
            poolAssignmentJobs += poolAssignmentJob {
              name = "$uploadName/poolAssignmentJobs/pa0"
              cmmsModelLine = MODEL_LINE
              shardIndex = 0
              state = PoolAssignmentJob.State.SUCCEEDED
            }
          }
        }
      }
      val originalWorkItem = WorkItemIds.forSubpoolAssigner(uploadName, MODEL_LINE, 0)
      whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<GetWorkItemRequest>(0)
        if (request.name == "workItems/$originalWorkItem") {
          workItem {
            queue = "queues/pool-assigner"
            workItemParams = workItemParams { traceContext.putAll(TRACE_CONTEXT) }.pack()
          }
        } else {
          throw Status.NOT_FOUND.asRuntimeException()
        }
      }
      whenever(workItemsService.createWorkItem(any())).thenReturn(workItem {})
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenReturn(listRawImpressionUploadFilesResponse {})

      val result = createMonitor().runHealth()

      assertThat(result.recoveredTransitions).isEqualTo(1)
      val createCaptor = argumentCaptor<CreateWorkItemRequest>()
      verifyBlocking(workItemsService) { createWorkItem(createCaptor.capture()) }
      assertThat(createCaptor.firstValue.workItemId)
        .isEqualTo("$originalWorkItem-monitor-recovery-1")
      assertThat(createCaptor.firstValue.workItem.queue).isEqualTo("queues/pool-assigner")
      assertThat(
          createCaptor.firstValue.workItem.workItemParams
            .unpack<WorkItem.WorkItemParams>()
            .traceContextMap
        )
        .containsExactlyEntriesIn(TRACE_CONTEXT)
      val recoverySpan =
        spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.monitor.recover" }
      assertThat(recoverySpan.attributes.get(XmmTraceAttributes.WORK_ITEM_NAME))
        .isEqualTo("workItems/$originalWorkItem")
      assertThat(recoverySpan.attributes.get(VidLabelingTraceAttributes.RECOVERY_WORK_ITEM_NAME))
        .isEqualTo("workItems/$originalWorkItem-monitor-recovery-1")
      assertThat(recoverySpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("recovered")
      verifyBlocking(poolAssignmentJobService, times(4)) { listPoolAssignmentJobs(any()) }
    }

  @Test
  fun `does not recover POOL_ASSIGNING while a shard job is unfinished`() = runBlocking {
    val uploadName = "$DATA_PROVIDER/rawImpressionUploads/active-1"
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$uploadName/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.POOL_ASSIGNING
      }
    )
    whenever(poolAssignmentJobService.listPoolAssignmentJobs(any()))
      .thenReturn(
        listPoolAssignmentJobsResponse {
          poolAssignmentJobs += poolAssignmentJob {
            name = "$uploadName/poolAssignmentJobs/pa0"
            cmmsModelLine = MODEL_LINE
            shardIndex = 0
            state = PoolAssignmentJob.State.SUCCEEDED
          }
          poolAssignmentJobs += poolAssignmentJob {
            name = "$uploadName/poolAssignmentJobs/pa1"
            cmmsModelLine = MODEL_LINE
            shardIndex = 1
            state = PoolAssignmentJob.State.CREATED
          }
        }
      )
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    verifyBlocking(workItemsService) { getWorkItem(any()) }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `recovers a stuck RANKING model line by re-publishing a WorkItem`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    // The monitor must re-derive the EXACT WorkItem id the SubpoolAssigner published for the ranker
    // job (WorkItemIds.forVidRankBuilder); only that name resolves, any other one 404s.
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$RANKER_WORK_ITEM") {
        workItem { queue = "queues/ranker" }
      } else {
        throw Status.NOT_FOUND.asRuntimeException()
      }
    }
    whenever(workItemsService.createWorkItem(any())).thenReturn(workItem {})
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})
    val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()

    val result = createMonitor(recordingThrottlers.throttlers).runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(1)
    assertThat(
        collectMetrics().counterValue("edpa.vid_labeling_monitor.phase_transitions_recovered")
      )
      .isEqualTo(1)
    val createCaptor = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService) { createWorkItem(createCaptor.capture()) }
    assertThat(createCaptor.firstValue.workItemId).isEqualTo("$RANKER_WORK_ITEM-monitor-recovery-1")
    assertThat(createCaptor.firstValue.workItem.queue).isEqualTo("queues/ranker")
    // C3: a successful recovery is not an issue; only exhausted recovery is.
    assertThat(result.hasIssues).isFalse()
    assertThat(recordingThrottlers.kingdom.invocationCount).isEqualTo(0)
    assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(8)
    assertThat(recordingThrottlers.metadataWrite.invocationCount).isEqualTo(0)
    assertThat(recordingThrottlers.controlPlane.invocationCount).isEqualTo(2)
  }

  @Test
  fun `escalates as unrecoverable when the original WorkItem is gone`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    // The original ranker WorkItem is gone (retention-deleted): every getWorkItem 404s.
    whenever(workItemsService.getWorkItem(any())).thenAnswer {
      throw Status.NOT_FOUND.asRuntimeException()
    }

    val result = createMonitor().runHealth()

    assertThat(result.phaseRecoveryCheckFailed).isFalse()
    assertThat(result.unrecoverableRecoveries).isEqualTo(1)
    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.hasIssues).isTrue()
    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.recovery_unrecoverable"))
      .isEqualTo(1)
  }

  @Test
  fun `does not escalate a transient recovery-fetch failure as unrecoverable`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    // A transient fetch failure (service briefly unavailable): retried next tick, not escalated.
    whenever(workItemsService.getWorkItem(any())).thenAnswer {
      throw Status.UNAVAILABLE.asRuntimeException()
    }

    val result = createMonitor().runHealth()

    assertThat(result.phaseRecoveryCheckFailed).isTrue()
    assertThat(result.unrecoverableRecoveries).isEqualTo(0)
    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.recovery_unrecoverable"))
      .isEqualTo(0)
  }

  @Test
  fun `recovers a stuck LABELING model line by re-publishing a WorkItem`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.LABELING
      }
    )
    whenever(vidLabelingJobService.listVidLabelingJobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListVidLabelingJobsRequest>(0)
      listVidLabelingJobsResponse {
        if (request.filter.state == VidLabelingJob.State.SUCCEEDED) {
          vidLabelingJobs += vidLabelingJob {
            name = "$DATA_PROVIDER/rawImpressionUploads/active-1/vidLabelingJobs/vj1"
          }
        }
      }
    }
    // A memoized model line reaches LABELING via the ranker fan-out, whose Phase-2 WorkItem the
    // ranker names via WorkItemIds.forVidLabeler (a bounded "vl-" + hash). The monitor MUST
    // re-derive that same id through WorkItemIds; any other form 404s and recovery silently no-ops.
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$VID_LABELER_WORK_ITEM") {
        workItem { queue = "queues/labeler" }
      } else {
        throw Status.NOT_FOUND.asRuntimeException()
      }
    }
    whenever(workItemsService.createWorkItem(any())).thenReturn(workItem {})

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(1)
    val createCaptor = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService) { createWorkItem(createCaptor.capture()) }
    assertThat(createCaptor.firstValue.workItemId)
      .isEqualTo("$VID_LABELER_WORK_ITEM-monitor-recovery-1")
    assertThat(createCaptor.firstValue.workItem.queue).isEqualTo("queues/labeler")
  }

  @Test
  fun `does not recover a model line that is not yet stuck`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
        updateTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli())
      }
    )

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(
        collectMetrics().none { it.name == "edpa.vid_labeling_monitor.phase_transitions_recovered" }
      )
      .isTrue()
  }

  private suspend fun stubStuckRankingRecovery(recoveries: MutableMap<String, WorkItem>) {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$RANKER_WORK_ITEM") workItem { queue = "queues/ranker" }
      else recoveries[request.name] ?: throw Status.NOT_FOUND.asRuntimeException()
    }
    whenever(workItemsService.createWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<CreateWorkItemRequest>(0)
      val name = "workItems/${request.workItemId}"
      if (name in recoveries) throw Status.ALREADY_EXISTS.asRuntimeException()
      workItem {
          this.name = name
          queue = request.workItem.queue
          workItemParams = request.workItem.workItemParams
          createTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli())
        }
        .also { recoveries[name] = it }
    }
  }

  @Test
  fun `runHealth repeats do not publish another recent recovery`() =
    runBlocking<Unit> {
      val recoveries = mutableMapOf<String, WorkItem>()
      stubStuckRankingRecovery(recoveries)
      val monitor = createMonitor()

      assertThat(monitor.runHealth().recoveredTransitions).isEqualTo(1)
      repeat(3) {
        val result = monitor.runHealth()
        assertThat(result.recoveredTransitions).isEqualTo(0)
        assertThat(result.recoveryExhausted).isEqualTo(0)
      }

      assertThat(recoveries.keys).containsExactly("workItems/$RANKER_WORK_ITEM-monitor-recovery-1")
    }

  @Test
  fun `runHealth retries reuse a recovery whose publish response was lost`() =
    runBlocking<Unit> {
      val recoveries = mutableMapOf<String, WorkItem>()
      stubStuckRankingRecovery(recoveries)
      whenever(workItemsService.createWorkItem(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<CreateWorkItemRequest>(0)
        val name = "workItems/${request.workItemId}"
        if (name in recoveries) throw Status.ALREADY_EXISTS.asRuntimeException()
        recoveries[name] = workItem {
          this.name = name
          createTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli())
        }
        throw Status.UNAVAILABLE.asRuntimeException()
      }
      val monitor = createMonitor()

      repeat(4) {
        val result = monitor.runHealth()
        assertThat(result.recoveredTransitions).isEqualTo(0)
        assertThat(result.recoveryExhausted).isEqualTo(0)
      }

      assertThat(recoveries.keys).containsExactly("workItems/$RANKER_WORK_ITEM-monitor-recovery-1")
    }

  @Test
  fun `runHealth defers recovery when creation time is missing`() = runBlocking {
    val recoveries = mutableMapOf("workItems/$RANKER_WORK_ITEM-monitor-recovery-1" to workItem {})
    stubStuckRankingRecovery(recoveries)

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    assertThat(recoveries).hasSize(1)
  }

  @Test
  fun `runHealth defers recovery through the staleness threshold`() = runBlocking {
    val recoveries =
      mutableMapOf(
        "workItems/$RANKER_WORK_ITEM-monitor-recovery-1" to
          workItem {
            createTime = Timestamps.fromMillis(FIXED_NOW.minus(STALENESS_THRESHOLD).toEpochMilli())
          }
      )
    stubStuckRankingRecovery(recoveries)

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    assertThat(recoveries).hasSize(1)
  }

  @Test
  fun `runHealth defers recovery with a future creation time`() = runBlocking {
    val recoveries =
      mutableMapOf(
        "workItems/$RANKER_WORK_ITEM-monitor-recovery-1" to
          workItem { createTime = Timestamps.fromMillis(FIXED_NOW.plusSeconds(60).toEpochMilli()) }
      )
    stubStuckRankingRecovery(recoveries)

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    assertThat(recoveries).hasSize(1)
  }

  @Test
  fun `runHealth stops at a recent recovery after an older attempt`() = runBlocking {
    val recoveries =
      mutableMapOf(
        "workItems/$RANKER_WORK_ITEM-monitor-recovery-1" to
          workItem {
            createTime =
              Timestamps.fromMillis(
                FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(1).toEpochMilli()
              )
          },
        "workItems/$RANKER_WORK_ITEM-monitor-recovery-2" to
          workItem { createTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli()) },
      )
    stubStuckRankingRecovery(recoveries)

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    assertThat(recoveries).hasSize(2)
  }

  @Test
  fun `runHealth defers recovery when the previous attempt cannot be read`() = runBlocking {
    val recoveries = mutableMapOf("workItems/$RANKER_WORK_ITEM-monitor-recovery-1" to workItem {})
    stubStuckRankingRecovery(recoveries)
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$RANKER_WORK_ITEM") workItem { queue = "queues/ranker" }
      else throw Status.UNAVAILABLE.asRuntimeException()
    }

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    verifyBlocking(workItemsService, times(1)) { createWorkItem(any()) }
    assertThat(collectMetrics().counterValue("edpa.vid_labeling_monitor.recovery_step_failures"))
      .isEqualTo(1)
  }

  @Test
  fun `recovery publishes the next suffix when an earlier attempt already exists`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$RANKER_WORK_ITEM") workItem { queue = "queues/ranker" }
      else
        workItem {
          createTime =
            Timestamps.fromMillis(
              FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(1).toEpochMilli()
            )
        }
    }
    // Attempt 1 was published on a prior tick and persists in the queue; attempt 2 is free.
    whenever(workItemsService.createWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<CreateWorkItemRequest>(0)
      if (request.workItemId == "$RANKER_WORK_ITEM-monitor-recovery-1")
        throw Status.ALREADY_EXISTS.asRuntimeException()
      else workItem {}
    }

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(1)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    val createCaptor = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService, times(2)) { createWorkItem(createCaptor.capture()) }
    assertThat(createCaptor.allValues.map { it.workItemId })
      .containsExactly(
        "$RANKER_WORK_ITEM-monitor-recovery-1",
        "$RANKER_WORK_ITEM-monitor-recovery-2",
      )
      .inOrder()
  }

  @Test
  fun `recovery escalates when all attempts are exhausted`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$RANKER_WORK_ITEM") workItem { queue = "queues/ranker" }
      else
        workItem {
          createTime =
            Timestamps.fromMillis(
              FIXED_NOW.minus(STALENESS_THRESHOLD).minusSeconds(1).toEpochMilli()
            )
        }
    }
    // All MAX_RECOVERY_ATTEMPTS recovery WorkItems were published on prior ticks and remain queued.
    whenever(workItemsService.createWorkItem(any()))
      .thenThrow(Status.ALREADY_EXISTS.asRuntimeException())

    val result = createMonitor().runHealth()

    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(1)
    assertThat(result.hasIssues).isTrue()
    assertThat(collectMetrics().gaugeValue("edpa.vid_labeling_monitor.recovery_exhausted"))
      .isEqualTo(1)
    verifyBlocking(workItemsService, times(3)) { createWorkItem(any()) }
  }

  @Test
  fun `recovery does not burn an attempt on a transient publish error`() = runBlocking {
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
      }
    )
    stubRankerJobs(
      total = 2,
      nonSucceeded = 0,
      succeededJobName = "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1",
    )
    whenever(workItemsService.getWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<GetWorkItemRequest>(0)
      if (request.name == "workItems/$RANKER_WORK_ITEM") workItem { queue = "queues/ranker" }
      else throw Status.NOT_FOUND.asRuntimeException()
    }
    whenever(workItemsService.createWorkItem(any()))
      .thenThrow(Status.UNAVAILABLE.asRuntimeException())

    val result = createMonitor().runHealth()

    assertThat(result.phaseRecoveryCheckFailed).isTrue()
    assertThat(result.recoveredTransitions).isEqualTo(0)
    assertThat(result.recoveryExhausted).isEqualTo(0)
    assertThat(collectMetrics().counterValue("edpa.vid_labeling_monitor.recovery_step_failures"))
      .isEqualTo(1)
    // Stops at the first attempt's transient error; the suffix is retried next tick.
    verifyBlocking(workItemsService, times(1)) { createWorkItem(any()) }
  }

  @Test
  fun `run reads uploads and model lines as one snapshot shared across checks`() = runBlocking {
    // An ACTIVE upload is read by both checkFailuresAndStaleness and recoverStuckPhases. The
    // snapshot must list uploads once (a single unfiltered request) and each upload's model lines
    // once (memoized), not once per check.
    stubUploads(active = listOf(upload("active-1", RawImpressionUpload.State.ACTIVE, FIXED_NOW)))
    stubModelLines(
      rawImpressionUploadModelLine {
        name = "$DATA_PROVIDER/rawImpressionUploads/active-1/modelLines/ml1"
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.LABELING
        updateTime = Timestamps.fromMillis(FIXED_NOW.toEpochMilli())
      }
    )

    createMonitor().runHealth()

    // Exactly one unfiltered ListRawImpressionUploads: the monitor snapshot. runHealth does not
    // dispatch, so there is no separate state-filtered dispatch scan this tick.
    val uploadRequests = argumentCaptor<ListRawImpressionUploadsRequest>()
    verifyBlocking(rawImpressionUploadService, atLeastOnce()) {
      listRawImpressionUploads(uploadRequests.capture())
    }
    assertThat(uploadRequests.allValues.count { it.filter.stateInList.isEmpty() }).isEqualTo(1)
    // active-1's model lines are listed exactly once this tick: the monitor snapshot, reused by
    // both
    // checkFailuresAndStaleness and recoverStuckPhases. Before the snapshot the monitor listed them
    // once per check, so this was 2. (runHealth does not dispatch, so there is no dispatcher scan.)
    verifyBlocking(rawImpressionUploadModelLineService, times(1)) {
      listRawImpressionUploadModelLines(any())
    }
  }

  companion object {
    private const val DATA_PROVIDER = "dataProviders/edp123"
    private const val RANKER_JOB_NAME =
      "$DATA_PROVIDER/rawImpressionUploads/active-1/rankerJobs/rj1"
    private const val VID_LABELING_JOB_NAME =
      "$DATA_PROVIDER/rawImpressionUploads/active-1/vidLabelingJobs/vj1"
    private val RANKER_WORK_ITEM = WorkItemIds.forVidRankBuilder(RANKER_JOB_NAME)
    private val VID_LABELER_WORK_ITEM = WorkItemIds.forVidLabeler(VID_LABELING_JOB_NAME)
    private const val DISPATCH_ERRORS_METRIC = "edpa.vid_labeling_monitor.dispatch_errors"
    private const val UPLOADS_QUEUED_METRIC = "edpa.vid_labeling_monitor.uploads_queued"
    private const val UPLOADS_STUCK_METRIC = "edpa.vid_labeling_monitor.uploads_stuck"
    private const val FAILED_UPLOADS_METRIC = "edpa.vid_labeling_monitor.failed_uploads"
    private const val UPLOADS_DISPATCHED_METRIC = "edpa.vid_labeling_monitor.uploads_dispatched"
    private const val MODEL_SUITE = "modelProviders/mp1/modelSuites/ms1"
    private const val MODEL_LINE = "$MODEL_SUITE/modelLines/ml1"
    private const val MODEL_RELEASE = "$MODEL_SUITE/modelReleases/mr1"
    private const val MODEL_BLOB_PATH = "gs://models/vid-model-v1.pb"
    private const val VID_LABELED_IMPRESSIONS_PREFIX = "gs://vid-labeled-bucket/edp123"
    private const val RAW_IMPRESSIONS_PREFIX = "edp7"
    private const val QUEUE_NAME = "queues/vid-labeler-queue"
    private const val POOL_ASSIGNER_QUEUE_NAME = "queues/pool-assigner-queue"
    private const val NUMBER_OF_SHARDS = 2
    private const val MAX_FILE_BATCH_SIZE_BYTES = 1000L
    private val TRACE_CONTEXT =
      mapOf("traceparent" to "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")

    private val FIXED_NOW: Instant = Instant.parse("2026-06-03T12:00:00Z")
    private val STALENESS_THRESHOLD: Duration = Duration.ofHours(24)

    private val VID_LABELER_PARAMS_TEMPLATE: VidLabelerParams = vidLabelerParams {
      dataProvider = DATA_PROVIDER
      rawImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "gs://raw-impressions-bucket"
        }
      vidLabeledImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "gs://vid-labeled-bucket"
        }
    }

    private val MODEL_LINE_CONFIGS: Map<String, VidLabelerParams.ModelLineConfig> =
      mapOf(
        MODEL_LINE to
          VidLabelerParamsKt.modelLineConfig {
            eventTemplateVersion = 1
            labelerInputFieldMapping +=
              LabelerInputFieldMapping.newBuilder()
                .setFieldPath("event_id.id")
                .setScalar(ScalarColumn.newBuilder().setColumn("event_id"))
                .build()
            labelerInputFieldMapping +=
              LabelerInputFieldMapping.newBuilder()
                .setFieldPath("profile_info.phone_user_info.user_id")
                .setScalar(ScalarColumn.newBuilder().setColumn("phone_id"))
                .build()
            labelerInputFieldMapping +=
              LabelerInputFieldMapping.newBuilder()
                .setFieldPath("timestamp_usec")
                .setScalar(ScalarColumn.newBuilder().setColumn("event_timestamp"))
                .build()
            labelerInputFieldMapping +=
              LabelerInputFieldMapping.newBuilder()
                .setFieldPath("device_type")
                .setScalar(ScalarColumn.newBuilder().setColumn("device_type"))
                .build()
          }
      )
  }
}
