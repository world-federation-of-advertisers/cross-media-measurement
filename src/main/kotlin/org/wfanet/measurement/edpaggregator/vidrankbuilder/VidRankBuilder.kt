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

import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.collect
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.telemetry.W3CTraceContext
import org.wfanet.measurement.common.telemetry.XmmTraceAttributes
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.telemetry.Tracing
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceLogging
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankerJobsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListVidLabelingJobsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJob
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getRankerJobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankerJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listVidLabelingJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRankerJobSucceededRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineCompletedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.edpaggregator.vidlabeling.MemoizedVidLabelingJobDispatcher
import org.wfanet.measurement.edpaggregator.vidlabeling.RequestIds
import org.wfanet.measurement.edpaggregator.vidlabeling.WorkItemIds
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.storage.BlobChangedException

/**
 * Phase-1 per-WorkItem logic for the memoized VID assignment pipeline (analog of
 * `SubpoolAssigner`).
 *
 * For one `RankerJob` WorkItem (covering one or more bin-packed subpools) it:
 * 1. gates on `RankerJob` state (an already-`SUCCEEDED` job on Pub/Sub redelivery skips re-ranking
 *    and only recovers the last-job-out),
 * 2. ranks each of its subpools via [SubpoolRanker] (load prior snapshot -> retention -> allocate
 *    -> write new day-only + cumulative blobs + rows),
 * 3. marks its `RankerJob` `SUCCEEDED`; the service atomically reports whether this was the last
 *    job out for the (upload, model line),
 * 4. last-job-out only: fans out Phase 2 — bin-packs the upload's `RawImpressionUploadFile`s into
 *    `VidLabelingJob`s, publishes one memoized-`VidLabelerParams` WorkItem per job, then flips the
 *    parent `RawImpressionUploadModelLine` `RANKING` -> `LABELING` (see [fanOutLabeling]).
 *
 * ## Phase-2 fan-out (last-job-out)
 *
 * Phase 2 batches by the uploaded **file**, not by an integer shard: an output blob's `entity_keys`
 * must land in the same file groupings the EDP uploaded them in. So the job unit is a bin-packed
 * group of [RawImpressionUploadFile]s — packed First-Fit-Decreasing by `size_bytes` up to
 * [maxFileBatchSizeBytes] (a single file larger than the limit gets its own job). For each group it
 * creates a `VidLabelingJob` row (carrying the model line + that group's files) and publishes one
 * WorkItem to [vidLabelerQueue] whose memoized [VidLabelerParams] points the Phase-2 TEE at the
 * `VidLabelingJob`; the TEE resolves the rank-index blobs from the `RankIndexBlobService` (gRPC)
 * rather than receiving their URIs in the params. The parent flip is last so `LABELING` is the
 * durable completion marker.
 *
 * Idempotent on redelivery: a `SUCCEEDED` job short-circuits ranking; `VidLabelingJob` creation is
 * keyed by a deterministic `request_id` and WorkItem creation by a deterministic `work_item_id`
 * (`ALREADY_EXISTS` tolerated); the parent flip is a no-op once advanced. On failure the exception
 * propagates so the framework nacks and Pub/Sub retries; this worker never marks the job `FAILED`
 * itself. The workload-agnostic DLQ listener fails only the WorkItem on retry exhaustion; the
 * `RankerJob` remains available for explicit workload recovery.
 *
 * Concurrent-ranker protection: `MarkRankerJobSucceeded` carries the read `etag`; a stale write
 * (another VM won the race after Pub/Sub redelivery) surfaces as `ABORTED`/`FAILED_PRECONDITION`
 * and is treated as a benign already-done.
 *
 * @param vidLabelerParamsTemplate the memoized [VidLabelerParams] for this (upload, model line),
 *   built by [VidRankBuilderApp] from the pass-through fields on `VidRankBuilderParams`. The
 *   last-job-out copies it per `VidLabelingJob`, filling the job's name + its files.
 * @param maxFileBatchSizeBytes the bin-packing threshold: the maximum total
 *   `RawImpressionUploadFile` `size_bytes` packed into one `VidLabelingJob` (best-effort; a file
 *   larger than this gets its own job). Sourced from
 *   `VidRankBuilderParams.max_file_batch_size_bytes` (REQUIRED); must be `> 0`.
 * @param maxJobsPerBatchCreate the maximum `CreateVidLabelingJobRequest`s per
 *   `BatchCreateVidLabelingJobs` call (the service's per-batch limit).
 * @param vidLabelerQueue the Secure Computation queue the Phase-2 WorkItems are published to.
 * @param rpcThrottlers process-scoped rate limiters shared by Phase-1 metadata and control-plane
 *   calls.
 */
class VidRankBuilder(
  private val subpoolRanker: SubpoolRanker,
  private val deleteAgedDailyRanks: suspend () -> Unit,
  private val rankerJobsStub: RankerJobServiceCoroutineStub,
  private val rawImpressionUploadModelLinesStub: RawImpressionUploadModelLineServiceCoroutineStub,
  private val vidLabelingJobsStub: VidLabelingJobServiceCoroutineStub,
  private val rawImpressionUploadsStub: RawImpressionUploadServiceCoroutineStub,
  private val rawImpressionUploadFilesStub: RawImpressionUploadFileServiceCoroutineStub,
  private val workItemsStub: WorkItemsCoroutineStub,
  private val rawImpressionUpload: String,
  private val modelLine: String,
  private val rankerJob: String,
  private val subpoolMapBlobUris: Map<Long, String>,
  private val subpoolRankedSizes: Map<Long, Int>,
  private val vidLabelerParamsTemplate: VidLabelerParams,
  private val vidLabelerQueue: String,
  private val maxFileBatchSizeBytes: Long,
  private val rpcThrottlers: VidLabelingRpcThrottlers,
  private val maxJobsPerBatchCreate: Int = DEFAULT_MAX_JOBS_PER_BATCH_CREATE,
  private val traceContextProvider: () -> Map<String, String> = W3CTraceContext::inject,
) {
  init {
    require(maxFileBatchSizeBytes > 0) { "maxFileBatchSizeBytes must be > 0" }
    require(maxJobsPerBatchCreate > 0) { "maxJobsPerBatchCreate must be > 0" }
    // Fail fast at construction rather than on the eventual last-job-out (possibly days later), so
    // a
    // deployment missing the queue is caught before any RankerJob is processed.
    require(vidLabelerQueue.isNotEmpty()) { "vidLabelerQueue must be configured" }
  }

  /**
   * @property subpoolsRanked subpools this job ranked (0 on a redelivery short-circuit).
   * @property lastJobOut whether this job was the last out (and ran the Phase-2 fan-out).
   */
  data class Result(
    val subpoolsRanked: Int,
    val lastJobOut: Boolean,
    val outcome: String = "succeeded",
  )

  /**
   * Runs the full Phase-1 work for one `RankerJob`.
   *
   * Any exception propagates so the framework nacks and Pub/Sub retries; this worker never marks
   * the job `FAILED` itself. The workload-agnostic DLQ listener fails only the WorkItem on retry
   * exhaustion.
   */
  suspend fun run(): Result =
    Tracing.traceSuspending(
      spanName = "edpa.vid_labeling.rank",
      attributes =
        Attributes.builder()
          .put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME, rawImpressionUpload)
          .put(VidLabelingTraceAttributes.MODEL_LINE_NAME, modelLine)
          .put(VidLabelingTraceAttributes.RANKER_JOB_NAME, rankerJob)
          .put(VidLabelingTraceAttributes.PIPELINE_PHASE, "phase1")
          .put(XmmTraceAttributes.LIFECYCLE_STAGE, "rank")
          .put(XmmTraceAttributes.OUTCOME, "started")
          .build(),
    ) {
      runRankerJob().also { result ->
        Span.current()
          .setAttribute(SUBPOOLS_RANKED, result.subpoolsRanked.toLong())
          .setAttribute(LAST_JOB_OUT, result.lastJobOut)
          .setAttribute(XmmTraceAttributes.OUTCOME, result.outcome)
        VidLabelingTraceLogging.log(
          logger,
          "edpa.vid_labeling.rank_completed",
          VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME_STRING to rawImpressionUpload,
          VidLabelingTraceAttributes.MODEL_LINE_NAME_STRING to modelLine,
          VidLabelingTraceAttributes.RANKER_JOB_NAME_STRING to rankerJob,
          XmmTraceAttributes.LIFECYCLE_STAGE_STRING to "rank",
          XmmTraceAttributes.OUTCOME_STRING to result.outcome,
        )
      }
    }

  private suspend fun runRankerJob(): Result {
    // Gate on job state: an already-SUCCEEDED job on redelivery skips the expensive re-rank and
    // only
    // recovers the last-job-out (SUCCEEDED is set only after every subpool's blobs are durable).
    val job =
      rpcThrottlers.metadataRead.onReady {
        rankerJobsStub.getRankerJob(getRankerJobRequest { name = rankerJob })
      }
    if (job.state == RankerJob.State.SUCCEEDED) {
      return recoverIfLastJobOut()
    }

    val parent =
      requireNotNull(getParent()) {
        "RawImpressionUploadModelLine not found for $modelLine under $rawImpressionUpload"
      }
    if (parent.state == RawImpressionUploadModelLine.State.FAILED) {
      logger.info("Parent ${parent.name} is FAILED; skipping stale Phase-1 work")
      return Result(0, lastJobOut = false, outcome = "stale_parent")
    }
    check(parent.state == RawImpressionUploadModelLine.State.RANKING) {
      "Parent ${parent.name} has not reached RANKING"
    }

    // Rank this job's subpools sequentially; each subpool's own rank build is already parallelized
    // across cores by [SubpoolRanker]. A failure propagates so the framework nacks and Pub/Sub
    // retries.
    for ((poolOffset, blobUri) in subpoolMapBlobUris) {
      val result =
        try {
          val rankedSize =
            requireNotNull(subpoolRankedSizes[poolOffset]) {
              "subpool_ranked_sizes missing offset $poolOffset for $rankerJob"
            }
          subpoolRanker.rank(poolOffset, blobUri, rankedSize)
        } catch (e: CancellationException) {
          throw e
        } catch (e: BlobChangedException) {
          val current =
            rpcThrottlers.metadataRead.onReady {
              rankerJobsStub.getRankerJob(getRankerJobRequest { name = rankerJob })
            }
          if (current.state != RankerJob.State.SUCCEEDED) throw e
          return recoverIfLastJobOut()
        } catch (e: Exception) {
          logRankLifecycle(
            Level.WARNING,
            "edpa.vid_labeling.rank.subpool_failed",
            "rank",
            "failed",
            VidLabelingTraceAttributes.POOL_OFFSET_STRING to poolOffset.toString(),
            XmmTraceAttributes.ERROR_TYPE_STRING to XmmTraceAttributes.errorType(e),
            XmmTraceAttributes.ERROR_CODE_STRING to XmmTraceAttributes.errorCode(e),
          )
          throw e
        }
      Span.current()
        .addEvent(
          "edpa.vid_labeling.rank.subpool",
          Attributes.builder()
            .put(POOL_OFFSET, poolOffset)
            .put(XmmTraceAttributes.OUTCOME, if (result.skipped) "already_completed" else "written")
            .put(ALLOCATED, result.allocated)
            .put(RENEWED, result.renewed)
            .put(OVERFLOW, result.overflow)
            .put(FREED, result.freed)
            .put(BACKFILL_REUSED, result.backfillReusedOldRank)
            .put(BACKFILL_COLLISIONS, result.backfillRankCollisions)
            .build(),
        )
      logRankLifecycle(
        Level.INFO,
        "edpa.vid_labeling.rank.subpool",
        "rank",
        if (result.skipped) "already_completed" else "written",
        VidLabelingTraceAttributes.POOL_OFFSET_STRING to poolOffset.toString(),
        VidLabelingTraceAttributes.RANK_ALLOCATED_STRING to result.allocated.toString(),
        VidLabelingTraceAttributes.RANK_RENEWED_STRING to result.renewed.toString(),
        VidLabelingTraceAttributes.RANK_OVERFLOW_STRING to result.overflow.toString(),
        VidLabelingTraceAttributes.RANK_FREED_STRING to result.freed.toString(),
        VidLabelingTraceAttributes.RANK_BACKFILL_REUSED_STRING to
          result.backfillReusedOldRank.toString(),
        VidLabelingTraceAttributes.RANK_BACKFILL_COLLISIONS_STRING to
          result.backfillRankCollisions.toString(),
      )
      logRankIndexBlob(poolOffset, "prior_snapshot", result.priorSnapshotName)
      result.backfillSnapshotName?.let { logRankIndexBlob(poolOffset, "backfill_snapshot", it) }
      logRankIndexBlob(poolOffset, "snapshot", result.snapshotRankIndexBlobName)
      logRankIndexBlob(poolOffset, "day_only", result.dayOnlyRankIndexBlobName)
    }

    val markResponse =
      try {
        rpcThrottlers.metadataWrite.onReady {
          rankerJobsStub.markRankerJobSucceeded(
            markRankerJobSucceededRequest {
              name = rankerJob
              etag = job.etag
              requestId = markSucceededRequestId()
            }
          )
        }
      } catch (e: StatusException) {
        // Lost the etag race to a concurrent/re-delivered ranker (Concurrent Ranker Protection). If
        // the job is already SUCCEEDED, discard this attempt's work and ack (idempotent no-op);
        // otherwise the conflict is real, so rethrow to nack and retry.
        if (
          e.status.code != Status.Code.ABORTED && e.status.code != Status.Code.FAILED_PRECONDITION
        ) {
          throw e
        }
        val current =
          rpcThrottlers.metadataRead.onReady {
            rankerJobsStub.getRankerJob(getRankerJobRequest { name = rankerJob })
          }
        if (current.state != RankerJob.State.SUCCEEDED) throw e
        logger.info(
          "RankerJob $rankerJob already SUCCEEDED by another ranker (${e.status.code}); acking"
        )
        return Result(subpoolMapBlobUris.size, lastJobOut = false, outcome = "already_completed")
      }

    if (markResponse.isLastJob) {
      val parent =
        requireNotNull(getParent()) {
          "RawImpressionUploadModelLine not found for $modelLine under $rawImpressionUpload"
        }
      val outcome = runLastJobOut(parent)
      return Result(subpoolMapBlobUris.size, lastJobOut = true, outcome = outcome)
    }
    return Result(subpoolMapBlobUris.size, lastJobOut = false)
  }

  /**
   * Recovers the last-job-out on redelivery of an already-`SUCCEEDED` job. With no per-job
   * persisted "last out" marker, this re-derives the condition the way the Monitor does: every
   * `RankerJob` for the (upload, model line) is `SUCCEEDED` and the parent is still `RANKING`. The
   * fan-out is idempotent, so re-running is safe. If the parent has already advanced, only the
   * worker that owns the committed handoff can recover the remaining cleanup.
   */
  private suspend fun recoverIfLastJobOut(): Result {
    val parent =
      requireNotNull(getParent()) {
        "RawImpressionUploadModelLine not found for $modelLine under $rawImpressionUpload"
      }
    check(
      parent.state != RawImpressionUploadModelLine.State.CREATED &&
        parent.state != RawImpressionUploadModelLine.State.POOL_ASSIGNING
    ) {
      "Parent ${parent.name} has not reached RANKING; retry this WorkItem after Phase 0 commits " +
        "the transition"
    }
    if (parent.state == RawImpressionUploadModelLine.State.FAILED) {
      logger.info("RankerJob $rankerJob already SUCCEEDED; parent is FAILED, treating as stale")
      return Result(0, lastJobOut = false, outcome = "stale_parent")
    }
    if (parent.state != RawImpressionUploadModelLine.State.RANKING) {
      return recoverLabelingHandoff(parent)
    }
    if (!allRankerJobsSucceeded()) {
      logger.info("RankerJob $rankerJob already SUCCEEDED; other jobs still pending")
      return Result(0, lastJobOut = false, outcome = "already_completed")
    }
    logger.info("RankerJob $rankerJob already SUCCEEDED; recovering last-job-out")
    val outcome = runLastJobOut(parent)
    return Result(
      0,
      lastJobOut = true,
      outcome = if (outcome == "succeeded") "recovered" else outcome,
    )
  }

  private suspend fun recoverLabelingHandoff(parent: RawImpressionUploadModelLine): Result {
    val alreadyCompleted = Result(0, lastJobOut = false, outcome = "already_completed")
    if (!parent.state.isLabelingOrLater()) return alreadyCompleted

    // An advanced parent cannot make a fresh transition with its observed etag. The RPC can
    // succeed only by replaying this job's stored request ID, even if the parent advanced again.
    val replay =
      try {
        sendParentLabelingRequest(parent)
      } catch (e: StatusException) {
        if (
          e.status.code == Status.Code.ABORTED || e.status.code == Status.Code.FAILED_PRECONDITION
        ) {
          return alreadyCompleted
        }
        throw e
      }
    if (
      replay.failureAttemptId != parent.failureAttemptId ||
        replay.state == RawImpressionUploadModelLine.State.FAILED
    ) {
      return Result(0, lastJobOut = false, outcome = "stale_parent")
    }
    if (!replay.state.isLabelingOrLater()) return alreadyCompleted

    // The original attempt published before the transition, so recovery does not fan out again.
    sweepAgedDailyRanks()
    val outcome =
      if (replay.state == RawImpressionUploadModelLine.State.LABELING && !hasLabelingJobs()) {
        completeEmptyHandoff(parent.failureAttemptId)
      } else {
        "recovered"
      }
    return Result(0, lastJobOut = true, outcome = outcome)
  }

  private fun RawImpressionUploadModelLine.State.isLabelingOrLater(): Boolean =
    this == RawImpressionUploadModelLine.State.LABELING ||
      this == RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING ||
      this == RawImpressionUploadModelLine.State.COMPLETED

  private suspend fun hasLabelingJobs(): Boolean =
    rpcThrottlers.metadataRead.onReady {
      vidLabelingJobsStub
        .listVidLabelingJobs(
          listVidLabelingJobsRequest {
            parent = rawImpressionUpload
            filter = ListVidLabelingJobsRequestKt.filter { cmmsModelLine = modelLine }
            pageSize = 1
          }
        )
        .vidLabelingJobsCount > 0
    }

  /**
   * Fans out Phase 2 for the (upload, model line) then flips the parent
   * `RawImpressionUploadModelLine` `RANKING` -> `LABELING`. The flip is last so `LABELING` is the
   * durable completion marker (a redelivery before the flip re-runs the idempotent fan-out).
   *
   * Runs [fanOutLabeling] on BOTH first delivery and recovery (a redelivered already-`SUCCEEDED`
   * job whose parent is still `RANKING`). Re-running is safe — and, crucially, re-CREATES any
   * `VidLabelingJob` batches a crashed prior last-job-out never got to — because of the
   * registration-complete immutable-manifest invariant: the shared dispatcher checks the upload
   * before listing files, and metadata services prohibit later manifest mutation. Identical files
   * and packing limits yield identical batch slots; create replay validates file/model-line
   * membership and rejects a changed slot rather than adopting its old job.
   */
  private suspend fun runLastJobOut(parent: RawImpressionUploadModelLine): String =
    Tracing.traceSuspending(
      spanName = "edpa.vid_labeling.rank.finalize",
      attributes =
        Attributes.builder()
          .put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME, rawImpressionUpload)
          .put(VidLabelingTraceAttributes.MODEL_LINE_NAME, modelLine)
          .put(VidLabelingTraceAttributes.RANKER_JOB_NAME, rankerJob)
          .put(XmmTraceAttributes.LIFECYCLE_STAGE, "rank_finalize")
          .put(XmmTraceAttributes.OUTCOME, "started")
          .build(),
    ) {
      val outcome = runLastJobOutInternal(parent)
      Span.current().setAttribute(XmmTraceAttributes.OUTCOME, outcome)
      outcome
    }

  private suspend fun runLastJobOutInternal(parent: RawImpressionUploadModelLine): String {
    check(
      parent.state != RawImpressionUploadModelLine.State.CREATED &&
        parent.state != RawImpressionUploadModelLine.State.POOL_ASSIGNING
    ) {
      "Parent ${parent.name} has not reached RANKING; retry this WorkItem after Phase 0 commits " +
        "the transition"
    }
    if (parent.state != RawImpressionUploadModelLine.State.RANKING) {
      logger.info("Parent ${parent.name} already past RANKING; last-job-out already complete")
      return "already_completed"
    }
    val published = fanOutLabeling()
    val transitionOutcome = markParentLabeling(parent)
    Span.current()
      .addEvent(
        "edpa.vid_labeling.rank.parent_transition",
        Attributes.builder()
          .put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME, parent.name)
          .put(XmmTraceAttributes.OUTCOME, transitionOutcome.telemetryValue)
          .build(),
      )
    logRankLifecycle(
      Level.INFO,
      "edpa.vid_labeling.rank.parent_transition",
      "rank_finalize",
      transitionOutcome.telemetryValue,
      VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME_STRING to parent.name,
    )
    if (transitionOutcome == ParentTransitionOutcome.STALE_PARENT) return "stale_parent"
    if (transitionOutcome == ParentTransitionOutcome.LABELING) sweepAgedDailyRanks()
    if (published == 0) return completeEmptyHandoff(parent.failureAttemptId)
    logger.info(
      when (transitionOutcome) {
        ParentTransitionOutcome.LABELING ->
          "Last-job-out for $modelLine: published $published VidLabelingJob WorkItem(s); parent -> " +
            "LABELING"
        ParentTransitionOutcome.ALREADY_COMPLETED ->
          "Last-job-out for $modelLine: published $published VidLabelingJob WorkItem(s); parent " +
            "already advanced"
        ParentTransitionOutcome.STALE_PARENT ->
          "Last-job-out for $modelLine: published $published VidLabelingJob WorkItem(s); parent " +
            "no longer belongs to this attempt"
        ParentTransitionOutcome.COMPLETED -> error("Unexpected COMPLETED labeling outcome")
      }
    )
    return when (transitionOutcome) {
      ParentTransitionOutcome.LABELING -> "succeeded"
      ParentTransitionOutcome.ALREADY_COMPLETED -> "already_completed"
      ParentTransitionOutcome.STALE_PARENT -> "stale_parent"
      ParentTransitionOutcome.COMPLETED -> error("Unexpected COMPLETED labeling outcome")
    }
  }

  private suspend fun completeEmptyHandoff(failureAttemptId: String): String {
    // No `VidLabelingJob` exists for this (upload, model line) — an empty upload with no
    // `RawImpressionUploadFile`s to bin-pack — so no Phase-2 last-job-out will ever mark the
    // parent `COMPLETED`. Complete it here (there is nothing to label) instead of stranding it in
    // `LABELING`. Re-read for the post-`LABELING` etag; `markParentCompleted` swallows the benign
    // already-advanced races, so a redelivery is a no-op.
    val labeled =
      requireNotNull(getParent()) {
        "RawImpressionUploadModelLine not found for $modelLine under $rawImpressionUpload"
      }
    val completionOutcome =
      when {
        labeled.failureAttemptId != failureAttemptId ||
          labeled.state == RawImpressionUploadModelLine.State.FAILED ->
          ParentTransitionOutcome.STALE_PARENT
        labeled.state == RawImpressionUploadModelLine.State.COMPLETED ->
          ParentTransitionOutcome.ALREADY_COMPLETED
        else -> markParentCompleted(labeled)
      }
    Span.current()
      .addEvent(
        "edpa.vid_labeling.rank.parent_transition",
        Attributes.builder()
          .put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME, labeled.name)
          .put(XmmTraceAttributes.OUTCOME, completionOutcome.telemetryValue)
          .build(),
      )
    logRankLifecycle(
      Level.INFO,
      "edpa.vid_labeling.rank.parent_transition",
      "rank_finalize",
      completionOutcome.telemetryValue,
      VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME_STRING to labeled.name,
    )
    logger.info(
      when (completionOutcome) {
        ParentTransitionOutcome.COMPLETED ->
          "Last-job-out for $modelLine: no files to label; parent -> COMPLETED"
        ParentTransitionOutcome.ALREADY_COMPLETED ->
          "Last-job-out for $modelLine: no files to label; parent already COMPLETED"
        ParentTransitionOutcome.STALE_PARENT ->
          "Last-job-out for $modelLine: no files to label; parent no longer belongs to this attempt"
        ParentTransitionOutcome.LABELING -> error("Unexpected LABELING completion outcome")
      }
    )
    return when (completionOutcome) {
      ParentTransitionOutcome.COMPLETED -> "no_work"
      ParentTransitionOutcome.STALE_PARENT -> "stale_parent"
      ParentTransitionOutcome.ALREADY_COMPLETED -> "already_completed"
      ParentTransitionOutcome.LABELING -> error("Unexpected LABELING completion outcome")
    }
  }

  private suspend fun sweepAgedDailyRanks() {
    try {
      deleteAgedDailyRanks()
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      // The handoff is already durable. Leave failed deletions discoverable for the next sweep.
      logRankLifecycle(
        Level.WARNING,
        "edpa.vid_labeling.rank.retention_failed",
        "rank_finalize",
        "failed",
        XmmTraceAttributes.ERROR_TYPE_STRING to XmmTraceAttributes.errorType(e),
        XmmTraceAttributes.ERROR_CODE_STRING to XmmTraceAttributes.errorCode(e),
      )
    }
  }

  /** Creates and publishes the complete registered file batches for Phase 2. */
  private suspend fun fanOutLabeling(): Int {
    val published =
      MemoizedVidLabelingJobDispatcher(
          rawImpressionUploadsStub = rawImpressionUploadsStub,
          rawImpressionUploadFilesStub = rawImpressionUploadFilesStub,
          vidLabelingJobsStub = vidLabelingJobsStub,
          workItemsStub = workItemsStub,
          rawImpressionUpload = rawImpressionUpload,
          modelLine = modelLine,
          vidLabelerParamsTemplate = vidLabelerParamsTemplate,
          vidLabelerQueue = vidLabelerQueue,
          maxFileBatchSizeBytes = maxFileBatchSizeBytes,
          rpcThrottlers = rpcThrottlers,
          traceContextProvider = traceContextProvider,
          maxJobsPerBatchCreate = maxJobsPerBatchCreate,
          onJobResolved = ::recordLabelingJob,
          onWorkItemPublished = ::recordLabelingWorkItem,
        )
        .dispatch()
    if (published == 0) {
      logger.warning(
        "Last-job-out for $modelLine: no RawImpressionUploadFiles under $rawImpressionUpload; " +
          "nothing to label"
      )
    }
    return published
  }

  private fun recordLabelingJob(job: VidLabelingJob) {
    Span.current()
      .addEvent(
        "edpa.vid_labeling.rank.vid_labeling_job",
        Attributes.builder()
          .put(VidLabelingTraceAttributes.VID_LABELING_JOB_NAME, job.name)
          .put(XmmTraceAttributes.OUTCOME, "resolved")
          .build(),
      )
    logRankLifecycle(
      Level.INFO,
      "edpa.vid_labeling.rank.vid_labeling_job",
      "rank_finalize",
      "resolved",
      VidLabelingTraceAttributes.VID_LABELING_JOB_NAME_STRING to job.name,
    )
  }

  private fun recordLabelingWorkItem(job: VidLabelingJob, outcome: String) {
    val workItemId = WorkItemIds.forVidLabeler(job.name)
    if (outcome == "already_exists") {
      logger.warning(
        "WorkItem " +
          workItemId +
          " already exists (ALREADY_EXISTS); skipping as idempotent " +
          "re-run; verify this request_id is upload-scoped, else a cross-run collision would be " +
          "silently skipped here (same shape as the dispatcher ALREADY_EXISTS/BlobUri bug)"
      )
    }
    Span.current()
      .addEvent(
        "edpa.vid_labeling.rank.work_item",
        Attributes.builder()
          .put(XmmTraceAttributes.WORK_ITEM_NAME, "workItems/$workItemId")
          .put(VidLabelingTraceAttributes.VID_LABELING_JOB_NAME, job.name)
          .put(XmmTraceAttributes.OUTCOME, outcome)
          .build(),
      )
    logRankLifecycle(
      Level.INFO,
      "edpa.vid_labeling.rank.work_item",
      "rank_finalize",
      outcome,
      XmmTraceAttributes.WORK_ITEM_NAME_STRING to "workItems/$workItemId",
      VidLabelingTraceAttributes.VID_LABELING_JOB_NAME_STRING to job.name,
    )
  }

  private suspend fun sendParentLabelingRequest(
    parent: RawImpressionUploadModelLine
  ): RawImpressionUploadModelLine =
    rpcThrottlers.metadataWrite.onReady {
      rawImpressionUploadModelLinesStub.markRawImpressionUploadModelLineLabeling(
        markRawImpressionUploadModelLineLabelingRequest {
          name = parent.name
          etag = parent.etag
          requestId =
            RequestIds.forRankerJobLabelingHandoff(parent.name, rankerJob, parent.failureAttemptId)
        }
      )
    }

  /** Flips the parent `RANKING` -> `LABELING`, swallowing the benign "already advanced" races. */
  private suspend fun markParentLabeling(
    parent: RawImpressionUploadModelLine
  ): ParentTransitionOutcome {
    try {
      val result = sendParentLabelingRequest(parent)
      if (
        result.failureAttemptId != parent.failureAttemptId ||
          result.state == RawImpressionUploadModelLine.State.FAILED
      ) {
        return ParentTransitionOutcome.STALE_PARENT
      }
      return ParentTransitionOutcome.LABELING
    } catch (e: StatusException) {
      if (
        e.status.code != Status.Code.FAILED_PRECONDITION && e.status.code != Status.Code.ABORTED
      ) {
        throw e
      }
      val current = getParent()
      if (current != null) {
        return when (current.state) {
          RawImpressionUploadModelLine.State.FAILED -> {
            logger.info(
              "markRawImpressionUploadModelLineLabeling(${parent.name}) conflicted because the " +
                "parent is now FAILED; treating this delivery as stale"
            )
            ParentTransitionOutcome.STALE_PARENT
          }
          RawImpressionUploadModelLine.State.LABELING,
          RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING,
          RawImpressionUploadModelLine.State.COMPLETED -> {
            logger.info(
              "markRawImpressionUploadModelLineLabeling(${parent.name}) conflicted because the " +
                "parent is now ${current.state}; treating as already completed"
            )
            ParentTransitionOutcome.ALREADY_COMPLETED
          }
          else -> throw e
        }
      }
      throw e
    }
  }

  /**
   * Flips the parent `LABELING` -> `COMPLETED`, swallowing the benign "already advanced" races.
   * Used only for an empty upload (no files to label), where no Phase-2 `VidLabelingJob` exists to
   * drive the completion; the normal (non-empty) path leaves `COMPLETED` to the Phase-2
   * last-job-out.
   */
  private suspend fun markParentCompleted(
    parent: RawImpressionUploadModelLine
  ): ParentTransitionOutcome {
    try {
      rpcThrottlers.metadataWrite.onReady {
        rawImpressionUploadModelLinesStub.markRawImpressionUploadModelLineCompleted(
          markRawImpressionUploadModelLineCompletedRequest {
            name = parent.name
            etag = parent.etag
            requestId = RequestIds.forMarkRawImpressionUploadModelLineCompleted(parent.name)
          }
        )
      }
      return ParentTransitionOutcome.COMPLETED
    } catch (e: StatusException) {
      if (
        e.status.code != Status.Code.FAILED_PRECONDITION && e.status.code != Status.Code.ABORTED
      ) {
        throw e
      }
      val current = getParent()
      if (current != null) {
        return when (current.state) {
          RawImpressionUploadModelLine.State.FAILED -> ParentTransitionOutcome.STALE_PARENT
          RawImpressionUploadModelLine.State.COMPLETED -> ParentTransitionOutcome.ALREADY_COMPLETED
          else -> throw e
        }
      }
      throw e
    }
  }

  /**
   * Whether every `RankerJob` for this (upload, model line) has reached `SUCCEEDED`.
   *
   * Used on the recovery path. Computed with two O(1) COUNTs (`ListRankerJobsResponse.total_size`,
   * `page_size = 0`) rather than listing every row: the total, then the non-SUCCEEDED
   * (`CREATED`/`FAILED`) jobs. An empty set is not "all succeeded" (so a degenerate listing never
   * triggers a fan-out), and a `FAILED` job counts as not-yet-succeeded, so the fan-out waits until
   * the Monitor/DLQ re-drives it.
   */
  private suspend fun allRankerJobsSucceeded(): Boolean {
    val totalCount =
      rpcThrottlers.metadataRead
        .onReady {
          rankerJobsStub.listRankerJobs(
            listRankerJobsRequest {
              parent = rawImpressionUpload
              filter = ListRankerJobsRequestKt.filter { cmmsModelLine = modelLine }
              pageSize = 0
            }
          )
        }
        .totalSize
    if (totalCount == 0) return false
    val nonSucceededCount =
      rpcThrottlers.metadataRead
        .onReady {
          rankerJobsStub.listRankerJobs(
            listRankerJobsRequest {
              parent = rawImpressionUpload
              filter =
                ListRankerJobsRequestKt.filter {
                  cmmsModelLine = modelLine
                  stateIn += listOf(RankerJob.State.CREATED, RankerJob.State.FAILED)
                }
              pageSize = 0
            }
          )
        }
        .totalSize
    return nonSucceededCount == 0
  }

  /** The parent `RawImpressionUploadModelLine` for this (upload, model line), or `null`. */
  private suspend fun getParent(): RawImpressionUploadModelLine? {
    var parentRow: RawImpressionUploadModelLine? = null
    rawImpressionUploadModelLinesStub
      .listResources { pageToken: String ->
        val response =
          rpcThrottlers.metadataRead.onReady {
            rawImpressionUploadModelLinesStub.listRawImpressionUploadModelLines(
              listRawImpressionUploadModelLinesRequest {
                parent = rawImpressionUpload
                filter =
                  ListRawImpressionUploadModelLinesRequestKt.filter { cmmsModelLine = modelLine }
                this.pageToken = pageToken
              }
            )
          }
        ResourceList(response.rawImpressionUploadModelLinesList, response.nextPageToken)
      }
      .collect { page ->
        page.forEach { line ->
          if (line.cmmsModelLine == modelLine) {
            check(parentRow == null) {
              "Duplicate RawImpressionUploadModelLine for $modelLine under $rawImpressionUpload"
            }
            parentRow = line
          }
        }
      }
    return parentRow
  }

  private fun markSucceededRequestId(): String = deterministicUuid("$rankerJob|succeeded")

  private fun logRankIndexBlob(poolOffset: Long, type: String, name: String?) {
    logRankLifecycle(
      Level.INFO,
      "edpa.vid_labeling.rank.rank_index_blob",
      "rank",
      if (name == null) "not_found" else "resolved",
      VidLabelingTraceAttributes.POOL_OFFSET_STRING to poolOffset.toString(),
      VidLabelingTraceAttributes.RANK_INDEX_BLOB_TYPE_STRING to type,
      VidLabelingTraceAttributes.RANK_INDEX_BLOB_NAME_STRING to name,
    )
  }

  private fun logRankLifecycle(
    level: Level,
    event: String,
    lifecycleStage: String,
    outcome: String,
    vararg fields: Pair<String, String?>,
  ) {
    VidLabelingTraceLogging.log(
      logger,
      level,
      event,
      VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME_STRING to rawImpressionUpload,
      VidLabelingTraceAttributes.MODEL_LINE_NAME_STRING to modelLine,
      VidLabelingTraceAttributes.RANKER_JOB_NAME_STRING to rankerJob,
      XmmTraceAttributes.LIFECYCLE_STAGE_STRING to lifecycleStage,
      XmmTraceAttributes.OUTCOME_STRING to outcome,
      *fields,
    )
  }

  /**
   * Deterministic UUID4 from [seed], stable across redeliveries so the server reuses an existing
   * row/transition rather than duplicating. MD5 digest with RFC-4122 version (4) + variant bits
   * set.
   */
  private fun deterministicUuid(seed: String): String {
    val bytes = MessageDigest.getInstance("MD5").digest(seed.toByteArray(Charsets.UTF_8))
    bytes[6] = ((bytes[6].toInt() and 0x0f) or 0x40).toByte() // version 4
    bytes[8] = ((bytes[8].toInt() and 0x3f) or 0x80).toByte() // variant 10xx
    val buffer = ByteBuffer.wrap(bytes)
    return UUID(buffer.long, buffer.long).toString()
  }

  companion object {
    private enum class ParentTransitionOutcome(val telemetryValue: String) {
      LABELING("labeling"),
      COMPLETED("completed"),
      ALREADY_COMPLETED("already_completed"),
      STALE_PARENT("stale_parent"),
    }

    private val SUBPOOLS_RANKED = AttributeKey.longKey("xmm.edpa.rank.subpools_ranked")
    private val LAST_JOB_OUT = AttributeKey.booleanKey("xmm.edpa.rank.last_job_out")
    private val POOL_OFFSET = AttributeKey.longKey("xmm.edpa.pool_offset")
    private val ALLOCATED = AttributeKey.longKey("xmm.edpa.rank.allocated")
    private val RENEWED = AttributeKey.longKey("xmm.edpa.rank.renewed")
    private val OVERFLOW = AttributeKey.longKey("xmm.edpa.rank.overflow")
    private val FREED = AttributeKey.longKey("xmm.edpa.rank.freed")
    private val BACKFILL_REUSED = AttributeKey.longKey("xmm.edpa.rank.backfill_reused")
    private val BACKFILL_COLLISIONS = AttributeKey.longKey("xmm.edpa.rank.backfill_collisions")
    /**
     * Default max `CreateVidLabelingJobRequest`s per `BatchCreateVidLabelingJobs` call (the
     * service's per-batch limit).
     */
    private const val DEFAULT_MAX_JOBS_PER_BATCH_CREATE = 50

    private val logger = Logger.getLogger(VidRankBuilder::class.java.name)
  }
}
