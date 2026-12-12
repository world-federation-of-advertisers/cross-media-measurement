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

package org.wfanet.measurement.edpaggregator.vidrankbuilder

import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.time.LocalDate
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.doReturnConsecutively
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.stub
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.telemetry.XmmTraceAttributes
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateVidLabelingJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankerJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJob
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateVidLabelingJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRankerJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listVidLabelingJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.markRankerJobSucceededResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelingJob
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem.WorkItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.storage.BlobChangedException

private const val UPLOAD = "dataProviders/dp/rawImpressionUploads/up1"
private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml1"
private const val RANKER_JOB = "dataProviders/dp/rawImpressionUploads/up1/rankerJobs/rj7"
private const val PARENT_NAME =
  "dataProviders/dp/rawImpressionUploads/up1/rawImpressionUploadModelLines/rl1"
private const val PRIOR_SNAPSHOT = "$UPLOAD/rankIndexBlobs/prior"
private const val SNAPSHOT = "$UPLOAD/rankIndexBlobs/snapshot"
private const val DAY_ONLY = "$UPLOAD/rankIndexBlobs/day-only"
private const val QUEUE = "queues/vid-labeler"
private val TRACE_CONTEXT =
  mapOf("traceparent" to "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")

private val VID_LABELER_TEMPLATE = vidLabelerParams {
  dataProvider = "dataProviders/dp"
  modelLines += MODEL_LINE
  modelBlobPaths.put(MODEL_LINE, "model/blob")
  memoizedParams = VidLabelerParamsKt.memoizedParams {}
}

@RunWith(JUnit4::class)
class VidRankBuilderTest {
  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var spanExporter: InMemorySpanExporter
  private val logRecords = mutableListOf<LogRecord>()
  private val traceLogger = Logger.getLogger(VidRankBuilder::class.java.name)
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
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    logRecords.clear()
    traceLogger.addHandler(logHandler)
  }

  @After
  fun cleanupTelemetry() {
    traceLogger.removeHandler(logHandler)
    openTelemetry.close()
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
  }

  private val subpoolMapBlobUris = mapOf(7L to "merged/subpool-7")
  private val subpoolRankedSizes = mapOf(7L to 100)

  private fun rankerMock(): SubpoolRanker = mock {
    onBlocking { rank(any(), any(), any()) } doReturn
      SubpoolRanker.Result(
        poolOffset = 7L,
        allocated = 1,
        renewed = 0,
        overflow = 0,
        freed = 0,
        cumulativeSize = 1,
        priorSnapshotName = PRIOR_SNAPSHOT,
        snapshotRankIndexBlobName = SNAPSHOT,
        dayOnlyRankIndexBlobName = DAY_ONLY,
      )
  }

  private fun rankerJobsMock(
    state: RankerJob.State = RankerJob.State.CREATED,
    isLastJob: Boolean = false,
  ): RankerJobServiceCoroutineStub = mock {
    onBlocking { getRankerJob(any(), any()) } doReturn
      rankerJob {
        name = RANKER_JOB
        this.state = state
        etag = "etag-1"
      }
    onBlocking { markRankerJobSucceeded(any(), any()) } doReturn
      markRankerJobSucceededResponse {
        rankerJob = rankerJob { name = RANKER_JOB }
        this.isLastJob = isLastJob
      }
    onBlocking { listRankerJobs(any(), any()) } doAnswer
      { invocation ->
        // total_size respects the request's state_in filter; this (upload, model line) has one
        // SUCCEEDED job.
        val request = invocation.getArgument<ListRankerJobsRequest>(0)
        val states = listOf(RankerJob.State.SUCCEEDED)
        val filter = request.filter.stateInList
        listRankerJobsResponse {
          totalSize = (if (filter.isEmpty()) states else states.filter { it in filter }).size
        }
      }
  }

  private fun modelLinesMock(
    state: RawImpressionUploadModelLine.State = RawImpressionUploadModelLine.State.RANKING
  ): RawImpressionUploadModelLineServiceCoroutineStub = mock {
    onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
      listRawImpressionUploadModelLinesResponse {
        rawImpressionUploadModelLines += rawImpressionUploadModelLine {
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          this.state = state
        }
      }
    onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doReturn
      rawImpressionUploadModelLine { name = PARENT_NAME }
    onBlocking { markRawImpressionUploadModelLineCompleted(any(), any()) } doReturn
      rawImpressionUploadModelLine { name = PARENT_NAME }
  }

  /** Echoes each created `VidLabelingJob` back with a deterministic name (mirrors the service). */
  private fun vidLabelingJobsMock(): VidLabelingJobServiceCoroutineStub = mock {
    onBlocking { batchCreateVidLabelingJobs(any(), any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<BatchCreateVidLabelingJobsRequest>(0)
        batchCreateVidLabelingJobsResponse {
          request.requestsList.forEachIndexed { i, createRequest ->
            vidLabelingJobs +=
              createRequest.vidLabelingJob.copy { name = "${request.parent}/vidLabelingJobs/job$i" }
          }
        }
      }
  }

  private fun filesMock(): RawImpressionUploadFileServiceCoroutineStub = mock {
    onBlocking { listRawImpressionUploadFiles(any(), any()) } doReturn
      listRawImpressionUploadFilesResponse {
        rawImpressionUploadFiles += rawImpressionUploadFile {
          name = "$UPLOAD/files/0"
          sizeBytes = 100
        }
        rawImpressionUploadFiles += rawImpressionUploadFile {
          name = "$UPLOAD/files/1"
          sizeBytes = 100
        }
        rawImpressionUploadFiles += rawImpressionUploadFile {
          name = "$UPLOAD/files/2"
          sizeBytes = 100
        }
      }
  }

  /** A `WorkItems` stub that records every `CreateWorkItem` request into [into]. */
  private fun recordingWorkItems(into: MutableList<CreateWorkItemRequest>): WorkItemsCoroutineStub =
    mock {
      onBlocking { createWorkItem(any(), any()) } doAnswer
        {
          into.add(it.getArgument(0))
          workItem {}
        }
    }

  /** Unpacks the memoized [VidLabelerParams] carried by a published WorkItem. */
  private fun publishedParams(request: CreateWorkItemRequest): VidLabelerParams =
    request.workItem.workItemParams
      .unpack(WorkItemParams::class.java)
      .appParams
      .unpack(VidLabelerParams::class.java)

  /**
   * A `VidLabelingJobService` stub that records every `BatchCreateVidLabelingJobs` request into
   * [into], otherwise behaving like [vidLabelingJobsMock].
   */
  private fun recordingVidLabelingJobs(
    into: MutableList<BatchCreateVidLabelingJobsRequest>,
    existing: List<VidLabelingJob> = emptyList(),
  ): VidLabelingJobServiceCoroutineStub = mock {
    onBlocking { batchCreateVidLabelingJobs(any(), any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<BatchCreateVidLabelingJobsRequest>(0)
        into.add(request)
        batchCreateVidLabelingJobsResponse {
          request.requestsList.forEachIndexed { i, createRequest ->
            vidLabelingJobs +=
              createRequest.vidLabelingJob.copy { name = "${request.parent}/vidLabelingJobs/job$i" }
          }
        }
      }
    onBlocking { listVidLabelingJobs(any(), any()) } doReturn
      listVidLabelingJobsResponse { vidLabelingJobs += existing }
  }

  /** The `raw_impression_upload_files` of every `VidLabelingJob` created across [requests]. */
  private fun createdFileBatches(
    requests: List<BatchCreateVidLabelingJobsRequest>
  ): List<List<String>> =
    requests.flatMap { request ->
      request.requestsList.map { it.vidLabelingJob.rawImpressionUploadFilesList }
    }

  private fun builder(
    subpoolRanker: SubpoolRanker,
    rankerJobsStub: RankerJobServiceCoroutineStub,
    modelLinesStub: RawImpressionUploadModelLineServiceCoroutineStub = modelLinesMock(),
    vidLabelingJobsStub: VidLabelingJobServiceCoroutineStub = vidLabelingJobsMock(),
    filesStub: RawImpressionUploadFileServiceCoroutineStub = filesMock(),
    workItemsStub: WorkItemsCoroutineStub = mock(),
    maxFileBatchSizeBytes: Long = 1_000_000_000,
    vidLabelerQueue: String = QUEUE,
    rankedSizes: Map<Long, Int> = subpoolRankedSizes,
    rpcThrottlers: VidLabelingRpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
    traceContextProvider: () -> Map<String, String> = { emptyMap() },
    retention: SubpoolRetention = mock(),
    rankerJobName: String = RANKER_JOB,
    jobSubpoolMapBlobUris: Map<Long, String> = subpoolMapBlobUris,
  ) =
    VidRankBuilder(
      subpoolRanker = subpoolRanker,
      deleteAgedDailyRanks = retention::deleteAgedBlobs,
      rankerJobsStub = rankerJobsStub,
      rawImpressionUploadModelLinesStub = modelLinesStub,
      vidLabelingJobsStub = vidLabelingJobsStub,
      rawImpressionUploadsStub =
        mock<RawImpressionUploadServiceCoroutineStub> {
          onBlocking { getRawImpressionUpload(any(), any()) } doReturn
            rawImpressionUpload { registrationComplete = true }
        },
      rawImpressionUploadFilesStub = filesStub,
      workItemsStub = workItemsStub,
      rawImpressionUpload = UPLOAD,
      modelLine = MODEL_LINE,
      rankerJob = rankerJobName,
      subpoolMapBlobUris = jobSubpoolMapBlobUris,
      subpoolRankedSizes = rankedSizes,
      vidLabelerParamsTemplate = VID_LABELER_TEMPLATE,
      vidLabelerQueue = vidLabelerQueue,
      maxFileBatchSizeBytes = maxFileBatchSizeBytes,
      rpcThrottlers = rpcThrottlers,
      traceContextProvider = traceContextProvider,
    )

  @Test
  fun `rank storage conflict exits cleanly after the winning job completed`() =
    runBlocking<Unit> {
      val failure = BlobChangedException("another rank writer")
      val ranker =
        mock<SubpoolRanker> { onBlocking { rank(any(), any(), any()) } doAnswer { throw failure } }
      var reads = 0
      val jobs =
        mock<RankerJobServiceCoroutineStub> {
          onBlocking { getRankerJob(any(), any()) } doAnswer
            {
              rankerJob {
                name = RANKER_JOB
                etag = "etag"
                state = if (reads++ == 0) RankerJob.State.CREATED else RankerJob.State.SUCCEEDED
              }
            }
        }
      var parentReads = 0
      val lines =
        mock<RawImpressionUploadModelLineServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
            {
              listRawImpressionUploadModelLinesResponse {
                rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                  name = PARENT_NAME
                  cmmsModelLine = MODEL_LINE
                  state =
                    if (parentReads++ == 0) RawImpressionUploadModelLine.State.RANKING
                    else RawImpressionUploadModelLine.State.LABELING
                }
              }
            }
          onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
            {
              throw Status.FAILED_PRECONDITION.asException()
            }
        }
      val result = builder(ranker, jobs, lines).run()
      assertThat(result.outcome).isEqualTo("already_completed")
      verifyBlocking(jobs, never()) { markRankerJobSucceeded(any(), any()) }
      verifyBlocking(lines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
    }

  @Test
  fun `rank storage conflict remains retryable when the job is unfinished`() =
    runBlocking<Unit> {
      val failure = BlobChangedException("unfinished rank output")
      val ranker =
        mock<SubpoolRanker> { onBlocking { rank(any(), any(), any()) } doAnswer { throw failure } }
      val jobs = rankerJobsMock()
      assertThat(assertFailsWith<BlobChangedException> { builder(ranker, jobs).run() })
        .hasMessageThat()
        .contains("unfinished")
      verifyBlocking(jobs, never()) { markRankerJobSucceeded(any(), any()) }
    }

  @Test
  fun `separate subpool workers sweep paginated aged owners only at the labeling handoff`() =
    runBlocking {
      for ((subpoolCount, backlog) in listOf(1 to 2, 8 to 25)) {
        val uploads = (0 until backlog).map { "dataProviders/dp/rawImpressionUploads/old-$it" }
        // Interleave uploads across ranker jobs and page boundaries, as independent rankers
        // publish files at different times.
        val candidates =
          (0 until subpoolCount).flatMap { offset ->
            uploads.map { upload ->
              rankIndexBlob {
                name = "$upload/rankIndexBlobs/blob-$offset"
                cmmsModelLine = MODEL_LINE
                blobType = RankIndexBlob.BlobType.DAY_ONLY
                poolOffset = offset.toLong()
                blobUri = "$upload/day-$offset"
              }
            }
          }
        val pages = candidates.chunked(7)
        val rankIndexBlobs =
          mock<RankIndexBlobServiceCoroutineStub> {
            onBlocking { listRankIndexBlobs(any(), any()) } doAnswer
              { invocation ->
                val request = invocation.getArgument<ListRankIndexBlobsRequest>(0)
                assertThat(request.filter.hasPoolOffset()).isFalse()
                assertThat(request.filter.hasMaxEventDateOnOrBefore()).isTrue()
                val index = request.pageToken.toIntOrNull() ?: 0
                listRankIndexBlobsResponse {
                  rankIndexBlobs += pages[index]
                  if (index + 1 < pages.size) nextPageToken = (index + 1).toString()
                }
              }
          }
        val ownerPages = (uploads + "dataProviders/dp/rawImpressionUploads/unrelated").chunked(10)
        val ownerPageTokens = mutableListOf<String>()
        val boundaryChecks = mutableListOf<String>()
        val owners =
          mock<RawImpressionUploadModelLineServiceCoroutineStub> {
            onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
              { invocation ->
                val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
                assertThat(request.filter.cmmsModelLine).isEqualTo(MODEL_LINE)
                val pageUploads =
                  if (request.parent == "dataProviders/dp/rawImpressionUploads/-") {
                    ownerPageTokens += request.pageToken
                    val index = request.pageToken.toIntOrNull() ?: 0
                    ownerPages[index]
                  } else {
                    assertThat(request.pageSize).isEqualTo(2)
                    assertThat(request.pageToken).isEmpty()
                    boundaryChecks += request.parent
                    listOf(uploads.single { it == request.parent })
                  }
                listRawImpressionUploadModelLinesResponse {
                  for (upload in pageUploads) {
                    rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                      name = "$upload/rawImpressionUploadModelLines/owner"
                      cmmsModelLine = MODEL_LINE
                      state = RawImpressionUploadModelLine.State.COMPLETED
                    }
                  }
                  if (request.parent == "dataProviders/dp/rawImpressionUploads/-") {
                    val nextIndex = (request.pageToken.toIntOrNull() ?: 0) + 1
                    if (nextIndex < ownerPages.size) nextPageToken = nextIndex.toString()
                  }
                }
              }
          }
        val store = mock<RankIndexStore>()
        for (offset in 0 until subpoolCount) {
          val last = offset == subpoolCount - 1
          val result =
            builder(
                rankerMock(),
                rankerJobsMock(isLastJob = last),
                workItemsStub = recordingWorkItems(mutableListOf()),
                rankedSizes = mapOf(offset.toLong() to 100),
                rankerJobName = "$UPLOAD/rankerJobs/job-$offset",
                jobSubpoolMapBlobUris = mapOf(offset.toLong() to "merged/subpool-$offset"),
                retention =
                  SubpoolRetention(
                    rankIndexBlobs,
                    store,
                    "dataProviders/dp",
                    MODEL_LINE,
                    retentionDays = 30,
                    today = LocalDate.of(2026, 9, 1),
                    rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
                    rawImpressionUploadModelLinesStub = owners,
                  ),
              )
              .run()
          assertThat(result.lastJobOut).isEqualTo(last)
          if (!last) {
            assertThat(ownerPageTokens).isEmpty()
            assertThat(boundaryChecks).isEmpty()
          }
        }
        val expectedOwnerPageTokens = ownerPages.indices.map { if (it == 0) "" else it.toString() }
        assertThat(ownerPageTokens).containsExactlyElementsIn(expectedOwnerPageTokens).inOrder()
        assertThat(boundaryChecks)
          .containsExactlyElementsIn(ownerPages.dropLast(1).map { it.last() })
        verifyBlocking(rankIndexBlobs, times(2 * pages.size)) { listRankIndexBlobs(any(), any()) }
        verifyBlocking(rankIndexBlobs, times(candidates.size)) { deleteRankIndexBlob(any(), any()) }
      }
    }

  @Test
  fun `non-last job ranks its subpools and marks succeeded without fan-out`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(isLastJob = false)
    val vidLabelingJobs = vidLabelingJobsMock()
    val modelLines = modelLinesMock()
    val published = mutableListOf<CreateWorkItemRequest>()

    val result =
      builder(
          ranker,
          rankerJobs,
          modelLines,
          vidLabelingJobs,
          workItemsStub = recordingWorkItems(published),
        )
        .run()

    assertThat(result.lastJobOut).isFalse()
    assertThat(result.subpoolsRanked).isEqualTo(1)
    verifyBlocking(ranker) { rank(7L, "merged/subpool-7", 100) }
    verifyBlocking(rankerJobs) { markRankerJobSucceeded(any(), any()) }
    verifyBlocking(vidLabelingJobs, never()) { batchCreateVidLabelingJobs(any(), any()) }
    assertThat(published).isEmpty()
    verifyBlocking(modelLines, never()) { markRawImpressionUploadModelLineLabeling(any(), any()) }
    val subpoolLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.rank.subpool ") }
    assertThat(subpoolLog.message).contains("xmm.edpa.pool_offset=7")
    assertThat(subpoolLog.message).contains("xmm.lifecycle.stage=rank")
    assertThat(subpoolLog.message).contains("xmm.outcome=written")
    val blobLogs =
      logRecords.filter { it.message.contains("event=edpa.vid_labeling.rank.rank_index_blob ") }
    val priorLog =
      blobLogs.single { it.message.contains("xmm.edpa.rank_index_blob.type=prior_snapshot") }
    assertThat(priorLog.message).contains("xmm.edpa.rank_index_blob.name=$PRIOR_SNAPSHOT")
    val snapshotLog =
      blobLogs.single { it.message.contains("xmm.edpa.rank_index_blob.type=snapshot") }
    assertThat(snapshotLog.message).contains("xmm.edpa.rank_index_blob.name=$SNAPSHOT")
    val dayOnlyLog =
      blobLogs.single { it.message.contains("xmm.edpa.rank_index_blob.type=day_only") }
    assertThat(dayOnlyLog.message).contains("xmm.edpa.rank_index_blob.name=$DAY_ONLY")
    val completionLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.rank_completed ") }
    assertThat(completionLog.message).contains("xmm.lifecycle.stage=rank")
  }

  @Test
  fun `last job out creates VidLabelingJobs, publishes WorkItems, and flips parent to LABELING`() =
    runBlocking<Unit> {
      val ranker = rankerMock()
      val rankerJobs = rankerJobsMock(isLastJob = true)
      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()
      val vidLabelingJobs = recordingVidLabelingJobs(jobRequests)
      val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.RANKING)
      val published = mutableListOf<CreateWorkItemRequest>()
      val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()

      val result =
        builder(
            ranker,
            rankerJobs,
            modelLines,
            vidLabelingJobs,
            workItemsStub = recordingWorkItems(published),
            rpcThrottlers = recordingThrottlers.throttlers,
            traceContextProvider = { TRACE_CONTEXT },
          )
          .run()

      assertThat(result.lastJobOut).isTrue()
      // 3 files, default bin-packing -> one VidLabelingJob covering all three.
      verifyBlocking(vidLabelingJobs) { batchCreateVidLabelingJobs(any(), any()) }
      assertThat(published).hasSize(1)
      val params = publishedParams(published.single())
      assertThat(params.rawImpressionUpload).isEqualTo(UPLOAD)
      assertThat(params.vidLabelingJob.substringBeforeLast("/vidLabelingJobs/"))
        .isEqualTo(params.rawImpressionUpload)
      assertThat(params.vidLabelingJob).isNotEmpty()
      assertThat(
          published
            .single()
            .workItem
            .workItemParams
            .unpack(WorkItemParams::class.java)
            .traceContextMap
        )
        .containsExactlyEntriesIn(TRACE_CONTEXT)
      assertThat(createdFileBatches(jobRequests).single())
        .containsExactly("$UPLOAD/files/0", "$UPLOAD/files/1", "$UPLOAD/files/2")
      // Template fields carry through.
      assertThat(params.modelBlobPathsMap.getValue(MODEL_LINE)).isEqualTo("model/blob")
      verifyBlocking(modelLines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
      assertThat(recordingThrottlers.kingdom.invocationCount).isEqualTo(0)
      // Registration is checked before listing the sealed upload's files.
      assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(5)
      assertThat(recordingThrottlers.metadataWrite.invocationCount).isEqualTo(3)
      assertThat(recordingThrottlers.controlPlane.invocationCount).isEqualTo(1)
      val rankSpan = spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.rank" }
      assertThat(rankSpan.attributes.get(VidLabelingTraceAttributes.PIPELINE_PHASE))
        .isEqualTo("phase1")
      assertThat(rankSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("succeeded")
      assertThat(
          rankSpan.attributes.get(
            io.opentelemetry.api.common.AttributeKey.longKey("xmm.edpa.rank.subpools_ranked")
          )
        )
        .isEqualTo(1L)
      val finalizeSpan =
        spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.rank.finalize" }
      assertThat(finalizeSpan.events.map { it.name })
        .containsAtLeast(
          "edpa.vid_labeling.rank.vid_labeling_job",
          "edpa.vid_labeling.rank.work_item",
          "edpa.vid_labeling.rank.parent_transition",
        )
      val jobEvent =
        finalizeSpan.events.single { it.name == "edpa.vid_labeling.rank.vid_labeling_job" }
      assertThat(jobEvent.attributes.get(VidLabelingTraceAttributes.VID_LABELING_JOB_NAME))
        .isNotEmpty()
      assertThat(jobEvent.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("resolved")
      val workItemEvent =
        finalizeSpan.events.single { it.name == "edpa.vid_labeling.rank.work_item" }
      assertThat(workItemEvent.attributes.get(XmmTraceAttributes.WORK_ITEM_NAME)).isNotEmpty()
      assertThat(workItemEvent.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("created")
      val transition =
        finalizeSpan.events.single { it.name == "edpa.vid_labeling.rank.parent_transition" }
      assertThat(transition.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("labeling")
      assertThat(
          logRecords
            .single { it.message.contains("event=edpa.vid_labeling.rank.vid_labeling_job ") }
            .message
        )
        .contains("xmm.lifecycle.stage=rank_finalize")
      assertThat(
          logRecords
            .single { it.message.contains("event=edpa.vid_labeling.rank.work_item ") }
            .message
        )
        .contains("xmm.outcome=created")
      assertThat(
          logRecords
            .single { it.message.contains("event=edpa.vid_labeling.rank.parent_transition ") }
            .message
        )
        .contains("xmm.outcome=labeling")
    }

  @Test
  fun `failed parent prevents rank mutation`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock()

    val result =
      builder(ranker, rankerJobs, modelLinesMock(RawImpressionUploadModelLine.State.FAILED)).run()

    assertThat(result.subpoolsRanked).isEqualTo(0)
    assertThat(result.lastJobOut).isFalse()
    assertThat(result.outcome).isEqualTo("stale_parent")
    verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
    verifyBlocking(rankerJobs, never()) { markRankerJobSucceeded(any(), any()) }
  }

  @Test
  fun `succeeded ranker redelivery reports a failed parent as stale`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)

    val result =
      builder(ranker, rankerJobs, modelLinesMock(RawImpressionUploadModelLine.State.FAILED)).run()

    assertThat(result.subpoolsRanked).isEqualTo(0)
    assertThat(result.lastJobOut).isFalse()
    assertThat(result.outcome).isEqualTo("stale_parent")
    verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
    verifyBlocking(rankerJobs, never()) { markRankerJobSucceeded(any(), any()) }
    val completionLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.rank_completed ") }
    assertThat(completionLog.message).contains("xmm.outcome=stale_parent")
    assertThat(completionLog.message).doesNotContain("xmm.outcome=already_completed")
  }

  @Test
  fun `last job out bin-packs files by size across multiple VidLabelingJobs`() =
    runBlocking<Unit> {
      val published = mutableListOf<CreateWorkItemRequest>()
      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()

      // Each file is 100 bytes; a 250-byte limit packs files 0+1 together, then file 2.
      builder(
          rankerMock(),
          rankerJobsMock(isLastJob = true),
          vidLabelingJobsStub = recordingVidLabelingJobs(jobRequests),
          workItemsStub = recordingWorkItems(published),
          maxFileBatchSizeBytes = 250,
        )
        .run()

      assertThat(published).hasSize(2)
      val fileSets = createdFileBatches(jobRequests).map { it.toSet() }
      assertThat(fileSets)
        .containsExactly(setOf("$UPLOAD/files/0", "$UPLOAD/files/1"), setOf("$UPLOAD/files/2"))
    }

  @Test
  fun `a file larger than the batch limit gets its own VidLabelingJob`() =
    runBlocking<Unit> {
      val published = mutableListOf<CreateWorkItemRequest>()
      // file 1 (500 bytes) exceeds the 250-byte cap, so FFD isolates it; the two 100-byte files
      // pack together into the remaining batch.
      val files =
        mock<RawImpressionUploadFileServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadFiles(any(), any()) } doReturn
            listRawImpressionUploadFilesResponse {
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/0"
                sizeBytes = 100
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/1"
                sizeBytes = 500
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/2"
                sizeBytes = 100
              }
            }
        }

      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()
      builder(
          rankerMock(),
          rankerJobsMock(isLastJob = true),
          filesStub = files,
          vidLabelingJobsStub = recordingVidLabelingJobs(jobRequests),
          workItemsStub = recordingWorkItems(published),
          maxFileBatchSizeBytes = 250,
        )
        .run()

      val fileSets = createdFileBatches(jobRequests).map { it.toSet() }
      assertThat(fileSets)
        .containsExactly(setOf("$UPLOAD/files/1"), setOf("$UPLOAD/files/0", "$UPLOAD/files/2"))
    }

  @Test
  fun `bin-packs First-Fit-Decreasing to minimize the number of batches`() =
    runBlocking<Unit> {
      val published = mutableListOf<CreateWorkItemRequest>()
      // Sizes 4,5,5,6 with a cap of 10: a name-order next-fit needs three batches
      // ({4,5},{5},{6}), but FFD (6,5,5,4) fills exactly two: {6,4} and {5,5}.
      val files =
        mock<RawImpressionUploadFileServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadFiles(any(), any()) } doReturn
            listRawImpressionUploadFilesResponse {
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/0"
                sizeBytes = 4
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/1"
                sizeBytes = 5
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/2"
                sizeBytes = 5
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/3"
                sizeBytes = 6
              }
            }
        }

      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()
      builder(
          rankerMock(),
          rankerJobsMock(isLastJob = true),
          filesStub = files,
          vidLabelingJobsStub = recordingVidLabelingJobs(jobRequests),
          workItemsStub = recordingWorkItems(published),
          maxFileBatchSizeBytes = 10,
        )
        .run()

      assertThat(published).hasSize(2)
      val fileSets = createdFileBatches(jobRequests).map { it.toSet() }
      assertThat(fileSets)
        .containsExactly(
          setOf("$UPLOAD/files/3", "$UPLOAD/files/0"),
          setOf("$UPLOAD/files/1", "$UPLOAD/files/2"),
        )
    }

  @Test
  fun `last job out with no files completes the parent directly`() = runBlocking {
    val vidLabelingJobs = vidLabelingJobsMock()
    val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.RANKING)
    val published = mutableListOf<CreateWorkItemRequest>()
    val emptyFiles =
      mock<RawImpressionUploadFileServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadFiles(any(), any()) } doReturn
          listRawImpressionUploadFilesResponse {}
      }

    builder(
        rankerMock(),
        rankerJobsMock(isLastJob = true),
        modelLines,
        vidLabelingJobs,
        emptyFiles,
        recordingWorkItems(published),
      )
      .run()

    verifyBlocking(vidLabelingJobs, never()) { batchCreateVidLabelingJobs(any(), any()) }
    assertThat(published).isEmpty()
    // No VidLabelingJob exists, so no Phase-2 last-job-out would ever complete the model line: the
    // ranker completes it directly (LABELING -> COMPLETED) instead of stranding it in LABELING.
    verifyBlocking(modelLines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
    verifyBlocking(modelLines) { markRawImpressionUploadModelLineCompleted(any(), any()) }
  }

  @Test
  fun `publish tolerates an already-existing WorkItem`() = runBlocking {
    val workItems =
      mock<WorkItemsCoroutineStub> {
        onBlocking { createWorkItem(any(), any()) } doAnswer
          {
            throw StatusException(Status.ALREADY_EXISTS)
          }
      }

    val result =
      builder(rankerMock(), rankerJobsMock(isLastJob = true), workItemsStub = workItems).run()

    assertThat(result.lastJobOut).isTrue()
  }

  @Test
  fun `fan out fails when the vid labeler queue is unconfigured`() = runBlocking {
    assertFailsWith<IllegalArgumentException> {
      builder(rankerMock(), rankerJobsMock(isLastJob = true), vidLabelerQueue = "").run()
    }
    Unit
  }

  @Test
  fun `early successful ranker retries until the parent reaches RANKING`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)
    val parentState = AtomicReference(RawImpressionUploadModelLine.State.POOL_ASSIGNING)
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
          {
            listRawImpressionUploadModelLinesResponse {
              rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                name = PARENT_NAME
                cmmsModelLine = MODEL_LINE
                state = parentState.get()
              }
            }
          }
        onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doReturn
          rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.LABELING
          }
      }
    val jobs = mutableListOf<BatchCreateVidLabelingJobsRequest>()
    val published = mutableListOf<CreateWorkItemRequest>()
    val subject =
      builder(
        ranker,
        rankerJobs,
        modelLines,
        recordingVidLabelingJobs(jobs),
        workItemsStub = recordingWorkItems(published),
      )

    val exception = assertFailsWith<IllegalStateException> { subject.run() }

    assertThat(exception).hasMessageThat().contains("has not reached RANKING")
    assertThat(jobs).isEmpty()
    assertThat(published).isEmpty()

    parentState.set(RawImpressionUploadModelLine.State.RANKING)
    val result = subject.run()

    assertThat(result.lastJobOut).isTrue()
    assertThat(jobs).hasSize(1)
    assertThat(published).hasSize(1)
    verifyBlocking(modelLines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
  }

  @Test
  fun `redelivery of an already-succeeded last job re-runs the idempotent fan-out without re-ranking`() =
    runBlocking {
      val ranker = rankerMock()
      // Job already SUCCEEDED; all jobs succeeded; parent still RANKING -> recover last-job-out.
      val rankerJobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)
      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()
      val vidLabelingJobs = recordingVidLabelingJobs(jobRequests)
      val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.RANKING)
      val files = filesMock()
      val published = mutableListOf<CreateWorkItemRequest>()

      val result =
        builder(
            ranker,
            rankerJobs,
            modelLines,
            vidLabelingJobs,
            files,
            recordingWorkItems(published),
          )
          .run()

      assertThat(result.lastJobOut).isTrue()
      // Recovery must neither re-rank nor re-mark the RankerJob succeeded.
      verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
      verifyBlocking(rankerJobs, never()) { markRankerJobSucceeded(any(), any()) }
      // Recovery re-runs the same idempotent fan-out as first delivery: re-list files, re-create,
      // publish. The batch-index request_id makes BatchCreateVidLabelingJobs an AIP-155 replay for
      // rows a crashed prior attempt already created while still creating any it missed (a prior
      // republish-existing recovery silently lost the missing batches).
      verifyBlocking(files) { listRawImpressionUploadFiles(any(), any()) }
      verifyBlocking(vidLabelingJobs) { batchCreateVidLabelingJobs(any(), any()) }
      assertThat(published).hasSize(1)
      assertThat(createdFileBatches(jobRequests).single())
        .containsExactly("$UPLOAD/files/0", "$UPLOAD/files/1", "$UPLOAD/files/2")
      verifyBlocking(modelLines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
    }

  @Test
  fun `duplicate parent rows for the model line fail loud`() = runBlocking {
    val rankerJobs = rankerJobsMock(isLastJob = true)
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
          listRawImpressionUploadModelLinesResponse {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = PARENT_NAME
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.RANKING
            }
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = "$UPLOAD/rawImpressionUploadModelLines/rl2"
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.RANKING
            }
          }
      }

    assertFailsWith<IllegalStateException> { builder(rankerMock(), rankerJobs, modelLines).run() }
    Unit
  }

  @Test
  fun `a short BatchCreateVidLabelingJobs response fails loud`() = runBlocking {
    val rankerJobs = rankerJobsMock(isLastJob = true)
    // 3 files -> one batch / one create request, but the service returns zero jobs.
    val vidLabelingJobs =
      mock<VidLabelingJobServiceCoroutineStub> {
        onBlocking { batchCreateVidLabelingJobs(any(), any()) } doReturn
          batchCreateVidLabelingJobsResponse {}
      }

    assertFailsWith<IllegalStateException> {
      builder(rankerMock(), rankerJobs, vidLabelingJobsStub = vidLabelingJobs).run()
    }
    Unit
  }

  @Test
  fun `redelivery recovery with a missing parent fails`() = runBlocking {
    val ranker = rankerMock()
    // Job already SUCCEEDED -> recovery path, but the parent row is absent (impossible state):
    // it must crash loud rather than be swallowed as a benign "parent advanced" no-op.
    val rankerJobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
          listRawImpressionUploadModelLinesResponse {}
      }

    assertFailsWith<IllegalArgumentException> { builder(ranker, rankerJobs, modelLines).run() }
    Unit
  }

  @Test
  fun `a failing subpool propagates without marking the ranker job FAILED`() = runBlocking {
    val ranker =
      mock<SubpoolRanker> {
        onBlocking { rank(any(), any(), any()) } doAnswer { throw IllegalStateException("boom") }
      }
    val rankerJobs = rankerJobsMock(state = RankerJob.State.CREATED)

    assertFailsWith<IllegalStateException> { builder(ranker, rankerJobs).run() }

    // The DLQ listener owns the terminal FAILED transition on retry exhaustion; this worker never
    // marks the job FAILED itself.
    verifyBlocking(rankerJobs, never()) { markRankerJobFailed(any(), any()) }
    val failureLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.rank.subpool_failed ") }
    assertThat(failureLog.message).contains("xmm.edpa.pool_offset=7")
    assertThat(failureLog.message).contains("xmm.lifecycle.stage=rank")
    assertThat(failureLog.message).contains("xmm.outcome=failed")
    assertThat(failureLog.message).contains("xmm.error.type=IllegalStateException")
  }

  @Test
  fun `missing ranked size records the affected pool offset`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(state = RankerJob.State.CREATED)

    assertFailsWith<IllegalArgumentException> {
      builder(ranker, rankerJobs, rankedSizes = emptyMap()).run()
    }

    verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
    val failureLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.rank.subpool_failed ") }
    assertThat(failureLog.message).contains("xmm.edpa.pool_offset=7")
    assertThat(failureLog.message).contains("xmm.outcome=failed")
    assertThat(failureLog.message).contains("xmm.error.type=IllegalArgumentException")
  }

  @Test
  fun `concurrent failed parent is reported as stale rather than already completed`() =
    runBlocking<Unit> {
      fun parentResponse(state: RawImpressionUploadModelLine.State) =
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            this.state = state
            etag = "etag-parent"
          }
        }

      val modelLines =
        mock<RawImpressionUploadModelLineServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturnConsecutively
            listOf(
              parentResponse(RawImpressionUploadModelLine.State.RANKING),
              parentResponse(RawImpressionUploadModelLine.State.RANKING),
              parentResponse(RawImpressionUploadModelLine.State.FAILED),
            )
          onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
            {
              throw StatusException(Status.ABORTED)
            }
        }

      val result =
        builder(
            rankerMock(),
            rankerJobsMock(isLastJob = true),
            modelLinesStub = modelLines,
            workItemsStub = recordingWorkItems(mutableListOf()),
          )
          .run()

      assertThat(result.outcome).isEqualTo("stale_parent")
      verifyBlocking(modelLines, never()) {
        markRawImpressionUploadModelLineCompleted(any(), any())
      }
      val transitionLog =
        logRecords.single { it.message.contains("event=edpa.vid_labeling.rank.parent_transition ") }
      assertThat(transitionLog.message).contains("xmm.outcome=stale_parent")
      assertThat(transitionLog.message).doesNotContain("xmm.outcome=already_completed")
    }

  @Test
  fun `lost etag race on mark succeeded acks when the job is already succeeded`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs =
      mock<RankerJobServiceCoroutineStub> {
        onBlocking { getRankerJob(any(), any()) } doReturnConsecutively
          listOf(
            rankerJob {
              name = RANKER_JOB
              state = RankerJob.State.CREATED
              etag = "etag-1"
            },
            rankerJob {
              name = RANKER_JOB
              state = RankerJob.State.SUCCEEDED
            },
          )
        onBlocking { markRankerJobSucceeded(any(), any()) } doAnswer
          {
            throw StatusException(Status.ABORTED)
          }
      }

    val result = builder(ranker, rankerJobs).run()

    assertThat(result.lastJobOut).isFalse()
    assertThat(result.subpoolsRanked).isEqualTo(1)
    verifyBlocking(rankerJobs, never()) { markRankerJobFailed(any(), any()) }
  }

  @Test
  fun `a real conflict on mark succeeded fails the job`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs =
      mock<RankerJobServiceCoroutineStub> {
        onBlocking { getRankerJob(any(), any()) } doReturn
          rankerJob {
            name = RANKER_JOB
            state = RankerJob.State.CREATED
            etag = "etag-1"
          }
        onBlocking { markRankerJobSucceeded(any(), any()) } doAnswer
          {
            throw StatusException(Status.ABORTED)
          }
      }

    assertFailsWith<StatusException> { builder(ranker, rankerJobs).run() }
    Unit
  }

  @Test
  fun `missing subpool ranked size fails the job`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(state = RankerJob.State.CREATED)
    val subject =
      VidRankBuilder(
        subpoolRanker = ranker,
        deleteAgedDailyRanks = {},
        rankerJobsStub = rankerJobs,
        rawImpressionUploadModelLinesStub = modelLinesMock(),
        vidLabelingJobsStub = vidLabelingJobsMock(),
        rawImpressionUploadsStub =
          mock<RawImpressionUploadServiceCoroutineStub> {
            onBlocking { getRawImpressionUpload(any(), any()) } doReturn
              rawImpressionUpload { registrationComplete = true }
          },
        rawImpressionUploadFilesStub = filesMock(),
        workItemsStub = mock(),
        rawImpressionUpload = UPLOAD,
        modelLine = MODEL_LINE,
        rankerJob = RANKER_JOB,
        subpoolMapBlobUris = mapOf(7L to "merged/subpool-7"),
        subpoolRankedSizes = emptyMap(),
        vidLabelerParamsTemplate = VID_LABELER_TEMPLATE,
        vidLabelerQueue = QUEUE,
        maxFileBatchSizeBytes = 1_000_000_000,
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )

    assertFailsWith<IllegalArgumentException> { subject.run() }
    Unit
  }

  @Test
  fun `last job out with a missing parent fails`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(isLastJob = true)
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
          listRawImpressionUploadModelLinesResponse {}
      }

    assertFailsWith<IllegalArgumentException> { builder(ranker, rankerJobs, modelLines).run() }
    Unit
  }

  @Test
  fun `empty (zero-byte) files all pack into a single VidLabelingJob`() =
    runBlocking<Unit> {
      val published = mutableListOf<CreateWorkItemRequest>()
      // size_bytes = 0 means a genuinely empty file (not "unknown"); it contributes nothing to the
      // running total, so no batch ever overflows.
      val files =
        mock<RawImpressionUploadFileServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadFiles(any(), any()) } doReturn
            listRawImpressionUploadFilesResponse {
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/0"
                sizeBytes = 0
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/1"
                sizeBytes = 0
              }
              rawImpressionUploadFiles += rawImpressionUploadFile {
                name = "$UPLOAD/files/2"
                sizeBytes = 0
              }
            }
        }

      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()
      builder(
          rankerMock(),
          rankerJobsMock(isLastJob = true),
          filesStub = files,
          vidLabelingJobsStub = recordingVidLabelingJobs(jobRequests),
          workItemsStub = recordingWorkItems(published),
          maxFileBatchSizeBytes = 250,
        )
        .run()

      assertThat(published).hasSize(1)
      assertThat(createdFileBatches(jobRequests).single())
        .containsExactly("$UPLOAD/files/0", "$UPLOAD/files/1", "$UPLOAD/files/2")
    }

  @Test
  fun `cleanup failure after the labeling handoff does not fail the rank job`() = runBlocking {
    val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.RANKING)
    val published = mutableListOf<CreateWorkItemRequest>()
    val retention =
      mock<SubpoolRetention> {
        onBlocking { deleteAgedBlobs() } doAnswer
          {
            verifyBlocking(modelLines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
            assertThat(published).hasSize(1)
            throw IllegalStateException("simulated failure deleting an expired object")
          }
      }

    val result =
      builder(
          rankerMock(),
          rankerJobsMock(isLastJob = true),
          modelLines,
          workItemsStub = recordingWorkItems(published),
          retention = retention,
        )
        .run()

    assertThat(result.lastJobOut).isTrue()
    verifyBlocking(retention) { deleteAgedBlobs() }
  }

  @Test
  fun `competing final rankers use separate handoff IDs and only the winner sweeps`() =
    runBlocking {
      val bothAttempts = CountDownLatch(2)
      val winner = AtomicReference<String>()
      val ranking = rawImpressionUploadModelLine {
        name = PARENT_NAME
        cmmsModelLine = MODEL_LINE
        state = RawImpressionUploadModelLine.State.RANKING
        etag = "ranking"
      }
      val labeling =
        ranking.copy {
          state = RawImpressionUploadModelLine.State.LABELING
          etag = "labeling"
        }
      val modelLines =
        mock<RawImpressionUploadModelLineServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
            {
              listRawImpressionUploadModelLinesResponse {
                rawImpressionUploadModelLines += if (winner.get() == null) ranking else labeling
              }
            }
          onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
            { call ->
              val request = call.getArgument<MarkRawImpressionUploadModelLineLabelingRequest>(0)
              bothAttempts.countDown()
              check(bothAttempts.await(10, TimeUnit.SECONDS))
              // Spanner returns the stored result for a duplicate ID before checking the etag.
              if (
                (request.etag == ranking.etag && winner.compareAndSet(null, request.requestId)) ||
                  winner.get() == request.requestId
              )
                labeling
              else throw StatusException(Status.ABORTED)
            }
        }
      val retention = mock<SubpoolRetention>()
      val jobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)
      val a =
        async(Dispatchers.Default) {
          builder(rankerMock(), jobs, modelLines, retention = retention, rankerJobName = RANKER_JOB)
            .run()
        }
      val b =
        async(Dispatchers.Default) {
          builder(
              rankerMock(),
              jobs,
              modelLines,
              retention = retention,
              rankerJobName = "$UPLOAD/rankerJobs/rj8",
            )
            .run()
        }
      assertThat(listOf(a.await().outcome, b.await().outcome))
        .containsExactly("recovered", "already_completed")
      verifyBlocking(retention, times(1)) { deleteAgedBlobs() }
    }

  @Test
  fun `an explicit restart of a failed parent can hand off the same ranker again`() = runBlocking {
    val requests = mutableListOf<MarkRawImpressionUploadModelLineLabelingRequest>()
    val ranking = rawImpressionUploadModelLine {
      name = PARENT_NAME
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.RANKING
      etag = "original-ranking"
    }
    var parent = ranking
    var lastHandoffId: String? = null
    val reopened =
      ranking.copy {
        etag = "reopened-ranking"
        failureAttemptId = "explicit-retry"
      }
    var reopenBeforeMark = false
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
          {
            listRawImpressionUploadModelLinesResponse { rawImpressionUploadModelLines += parent }
          }
        onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
          { call ->
            val request = call.getArgument<MarkRawImpressionUploadModelLineLabelingRequest>(0)
            requests += request
            if (reopenBeforeMark) parent = reopened
            // A replay returns the current row, even after an explicit restart reopens it.
            if (lastHandoffId != request.requestId) {
              check(parent.state == RawImpressionUploadModelLine.State.RANKING)
              check(parent.etag == request.etag)
              lastHandoffId = request.requestId
              parent =
                parent.copy {
                  state = RawImpressionUploadModelLine.State.LABELING
                  etag = "labeling"
                }
            }
            parent
          }
      }
    val jobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)
    val ranker = rankerMock()
    val labelingJobs =
      recordingVidLabelingJobs(
        mutableListOf(),
        listOf(vidLabelingJob { name = "$UPLOAD/vidLabelingJobs/job0" }),
      )
    val published = mutableListOf<CreateWorkItemRequest>()
    val retention = mock<SubpoolRetention>()
    val worker =
      builder(
        ranker,
        jobs,
        modelLines,
        labelingJobs,
        workItemsStub = recordingWorkItems(published),
        retention = retention,
      )

    worker.run()
    assertThat(parent.state).isEqualTo(RawImpressionUploadModelLine.State.LABELING)

    // The retry tool can reopen a FAILED parent using the existing RankerJob and a new failure ID.
    parent = ranking
    reopenBeforeMark = true
    assertThat(worker.run().outcome).isEqualTo("stale_parent")
    assertThat(parent).isEqualTo(reopened)
    reopenBeforeMark = false
    verifyBlocking(retention, times(1)) { deleteAgedBlobs() }

    worker.run()
    assertThat(parent.state).isEqualTo(RawImpressionUploadModelLine.State.LABELING)
    worker.run()
    assertThat(requests).hasSize(4)
    assertThat(requests[1].requestId).isEqualTo(requests[0].requestId)
    assertThat(requests[2].requestId).isNotEqualTo(requests[0].requestId)
    assertThat(requests[3].requestId).isEqualTo(requests[2].requestId)
    verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
  }

  @Test
  fun `redelivery completes a replayed handoff with no labeling jobs`() = runBlocking {
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        val labeling = rawImpressionUploadModelLine {
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.LABELING
          etag = "labeling"
        }
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
          listRawImpressionUploadModelLinesResponse { rawImpressionUploadModelLines += labeling }
        onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doReturn labeling
        onBlocking { markRawImpressionUploadModelLineCompleted(any(), any()) } doReturn
          labeling.copy { state = RawImpressionUploadModelLine.State.COMPLETED }
      }
    val labelingJobs = recordingVidLabelingJobs(mutableListOf())
    val ranker = rankerMock()
    val retention = mock<SubpoolRetention>()
    val published = mutableListOf<CreateWorkItemRequest>()

    val result =
      builder(
          ranker,
          rankerJobsMock(state = RankerJob.State.SUCCEEDED),
          modelLines,
          labelingJobs,
          workItemsStub = recordingWorkItems(published),
          retention = retention,
        )
        .run()

    assertThat(result.outcome).isEqualTo("no_work")
    verifyBlocking(modelLines) { markRawImpressionUploadModelLineCompleted(any(), any()) }
    verifyBlocking(retention) { deleteAgedBlobs() }
    verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
    verifyBlocking(labelingJobs, never()) { batchCreateVidLabelingJobs(any(), any()) }
    assertThat(published).isEmpty()
  }

  @Test
  fun `last job out tolerates a benign race flipping the parent to LABELING`() = runBlocking {
    // Another runner (or the Monitor) already advanced the parent: the flip comes back ABORTED.
    // The last-job-out must treat it as done, not fail.
    val parentState = AtomicReference(RawImpressionUploadModelLine.State.RANKING)
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
          {
            listRawImpressionUploadModelLinesResponse {
              rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                name = PARENT_NAME
                cmmsModelLine = MODEL_LINE
                state = parentState.get()
              }
            }
          }
        onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
          {
            parentState.set(RawImpressionUploadModelLine.State.LABELING)
            throw StatusException(Status.ABORTED)
          }
      }

    val retention = mock<SubpoolRetention>()
    val result =
      builder(rankerMock(), rankerJobsMock(isLastJob = true), modelLines, retention = retention)
        .run()

    assertThat(result.lastJobOut).isTrue()
    verifyBlocking(retention, never()) { deleteAgedBlobs() }
  }

  @Test
  fun `last job out propagates a transition conflict while the parent remains RANKING`() =
    runBlocking {
      val modelLines =
        mock<RawImpressionUploadModelLineServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
            listRawImpressionUploadModelLinesResponse {
              rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                name = PARENT_NAME
                cmmsModelLine = MODEL_LINE
                state = RawImpressionUploadModelLine.State.RANKING
              }
            }
          onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
            {
              throw StatusException(Status.ABORTED)
            }
        }

      assertFailsWith<StatusException> {
        builder(rankerMock(), rankerJobsMock(isLastJob = true), modelLines).run()
      }
      Unit
    }

  @Test
  fun `last job out leaves a parent that became FAILED terminal`() = runBlocking {
    val parentState = AtomicReference(RawImpressionUploadModelLine.State.RANKING)
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
          {
            listRawImpressionUploadModelLinesResponse {
              rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                name = PARENT_NAME
                cmmsModelLine = MODEL_LINE
                state = parentState.get()
              }
            }
          }
        onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
          {
            parentState.set(RawImpressionUploadModelLine.State.FAILED)
            throw StatusException(Status.FAILED_PRECONDITION)
          }
      }

    val result = builder(rankerMock(), rankerJobsMock(isLastJob = true), modelLines).run()

    assertThat(result.lastJobOut).isTrue()
  }

  @Test
  fun `BatchCreateVidLabelingJobs is chunked to the per-batch limit`() = runBlocking {
    val rankerJobs = rankerJobsMock(isLastJob = true)
    val vidLabelingJobs = vidLabelingJobsMock()
    // Three 100-byte files with a 100-byte cap -> three single-file batches; a per-call limit of 1
    // forces one BatchCreateVidLabelingJobs request per batch.
    val subject =
      VidRankBuilder(
        subpoolRanker = rankerMock(),
        deleteAgedDailyRanks = {},
        rankerJobsStub = rankerJobs,
        rawImpressionUploadModelLinesStub = modelLinesMock(),
        vidLabelingJobsStub = vidLabelingJobs,
        rawImpressionUploadsStub =
          mock<RawImpressionUploadServiceCoroutineStub> {
            onBlocking { getRawImpressionUpload(any(), any()) } doReturn
              rawImpressionUpload { registrationComplete = true }
          },
        rawImpressionUploadFilesStub = filesMock(),
        workItemsStub = mock(),
        rawImpressionUpload = UPLOAD,
        modelLine = MODEL_LINE,
        rankerJob = RANKER_JOB,
        subpoolMapBlobUris = subpoolMapBlobUris,
        subpoolRankedSizes = subpoolRankedSizes,
        vidLabelerParamsTemplate = VID_LABELER_TEMPLATE,
        vidLabelerQueue = QUEUE,
        maxFileBatchSizeBytes = 100,
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
        maxJobsPerBatchCreate = 1,
      )

    val result = subject.run()

    assertThat(result.lastJobOut).isTrue()
    verifyBlocking(vidLabelingJobs, times(3)) { batchCreateVidLabelingJobs(any(), any()) }
  }

  @Test
  fun `redelivery of a nonowner does not recover an advanced handoff`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs = rankerJobsMock(state = RankerJob.State.SUCCEEDED)
    // Parent already LABELING: the original last-job-out completed; nothing left to recover.
    val vidLabelingJobs = vidLabelingJobsMock()
    val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.LABELING)
    modelLines.stub {
      onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
        {
          throw StatusException(Status.FAILED_PRECONDITION)
        }
    }
    val published = mutableListOf<CreateWorkItemRequest>()

    val result =
      builder(
          ranker,
          rankerJobs,
          modelLines,
          vidLabelingJobs,
          workItemsStub = recordingWorkItems(published),
        )
        .run()

    assertThat(result.lastJobOut).isFalse()
    verifyBlocking(ranker, never()) { rank(any(), any(), any()) }
    verifyBlocking(vidLabelingJobs, never()) { listVidLabelingJobs(any(), any()) }
    assertThat(published).isEmpty()
    verifyBlocking(modelLines) { markRawImpressionUploadModelLineLabeling(any(), any()) }
  }

  @Test
  fun `redelivery with other jobs still pending does not fan out`() = runBlocking {
    val ranker = rankerMock()
    val rankerJobs =
      mock<RankerJobServiceCoroutineStub> {
        onBlocking { getRankerJob(any(), any()) } doReturn
          rankerJob {
            name = RANKER_JOB
            state = RankerJob.State.SUCCEEDED
          }
        onBlocking { listRankerJobs(any(), any()) } doAnswer
          { invocation ->
            // One SUCCEEDED + one still-CREATED job; total_size respects the state_in filter.
            val request = invocation.getArgument<ListRankerJobsRequest>(0)
            val states = listOf(RankerJob.State.SUCCEEDED, RankerJob.State.CREATED)
            val filter = request.filter.stateInList
            listRankerJobsResponse {
              totalSize = (if (filter.isEmpty()) states else states.filter { it in filter }).size
            }
          }
      }
    val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.RANKING)

    val result = builder(ranker, rankerJobs, modelLines).run()

    assertThat(result.lastJobOut).isFalse()
    verifyBlocking(modelLines, never()) { markRawImpressionUploadModelLineLabeling(any(), any()) }
  }

  @Test
  fun `a non-ALREADY_EXISTS publish failure is rethrown`() = runBlocking {
    val workItems =
      mock<WorkItemsCoroutineStub> {
        onBlocking { createWorkItem(any(), any()) } doAnswer
          {
            throw StatusException(Status.INTERNAL)
          }
      }

    assertFailsWith<StatusException> {
      builder(rankerMock(), rankerJobsMock(isLastJob = true), workItemsStub = workItems).run()
    }
    Unit
  }

  @Test
  fun `a non-benign failure marking succeeded is rethrown`() = runBlocking {
    val rankerJobs =
      mock<RankerJobServiceCoroutineStub> {
        onBlocking { getRankerJob(any(), any()) } doReturn
          rankerJob {
            name = RANKER_JOB
            state = RankerJob.State.CREATED
            etag = "etag-1"
          }
        onBlocking { markRankerJobSucceeded(any(), any()) } doAnswer
          {
            throw StatusException(Status.INTERNAL)
          }
      }

    assertFailsWith<StatusException> { builder(rankerMock(), rankerJobs).run() }
    Unit
  }

  @Test
  fun `a non-benign failure flipping the parent is rethrown`() = runBlocking {
    val modelLines =
      mock<RawImpressionUploadModelLineServiceCoroutineStub> {
        onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
          listRawImpressionUploadModelLinesResponse {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = PARENT_NAME
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.RANKING
            }
          }
        onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doAnswer
          {
            throw StatusException(Status.INTERNAL)
          }
      }

    assertFailsWith<StatusException> {
      builder(rankerMock(), rankerJobsMock(isLastJob = true), modelLines).run()
    }
    Unit
  }

  @Test
  fun `redelivery recovery is a no-op when no RankerJobs are listed`() = runBlocking {
    val ranker = rankerMock()
    // Already SUCCEEDED and parent still RANKING, but listing returns nothing (sawAny = false): the
    // last-job-out condition is not satisfied, so recovery must not fan out.
    val rankerJobs =
      mock<RankerJobServiceCoroutineStub> {
        onBlocking { getRankerJob(any(), any()) } doReturn
          rankerJob {
            name = RANKER_JOB
            state = RankerJob.State.SUCCEEDED
          }
        onBlocking { listRankerJobs(any(), any()) } doReturn listRankerJobsResponse {}
      }
    val modelLines = modelLinesMock(RawImpressionUploadModelLine.State.RANKING)

    val result = builder(ranker, rankerJobs, modelLines).run()

    assertThat(result.lastJobOut).isFalse()
    verifyBlocking(modelLines, never()) { markRawImpressionUploadModelLineLabeling(any(), any()) }
  }
}
