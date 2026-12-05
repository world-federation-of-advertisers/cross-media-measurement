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

import com.google.protobuf.util.Timestamps
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import java.time.LocalDate
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineEventTemplateVersions
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelShardsGrpcKt
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.v2alpha.listModelRolloutsRequest
import org.wfanet.measurement.api.v2alpha.listModelShardsRequest
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.telemetry.W3CTraceContext
import org.wfanet.measurement.common.telemetry.XmmTraceAttributes
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.rawimpressions.LabelerInputMapper
import org.wfanet.measurement.edpaggregator.rawimpressions.RankUserIdColumn
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileBinPacker
import org.wfanet.measurement.edpaggregator.telemetry.Tracing
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceLogging
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingOperationsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.SubpoolAssignerParams
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingStep
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJob
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreatePoolAssignmentJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateVidLabelingJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.createPoolAssignmentJobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createVidLabelingJobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLinePoolAssigningRequest
import org.wfanet.measurement.edpaggregator.v1alpha.poolAssignmentJob
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelingJob
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.createWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem

internal fun availabilitySyncingBlocksDispatch(
  blockingRawImpressionUpload: String,
  allowedPredecessorRawImpressionUploads: Set<String>,
): Boolean = blockingRawImpressionUpload !in allowedPredecessorRawImpressionUploads

private data class AvailabilityHandoff(val rawImpressionUpload: String)

private data class HealingDispatchDependencies(
  val allowedAvailabilityHandoffs: Set<String>,
  val allowedPriorSnapshotUploads: List<String>,
) {
  companion object {
    val NONE = HealingDispatchDependencies(emptySet(), emptyList())
  }
}

/**
 * Sequences VID labeling dispatch for one `DataProvider`.
 *
 * This is the single shared component that both [VidLabelingDispatcher] (the upload-triggered "fast
 * path") and `VidLabelingMonitor` (the periodic backstop) call to start pipeline work. Keeping the
 * logic in one place means the per-`(DataProvider, ModelLine)` sequencing rule, the model-shard
 * resolution, and the work-creation steps are defined exactly once.
 *
 * [dispatchNext] enforces the core invariant: **at most one upload per `(DataProvider, ModelLine)`
 * runs in Phase 0-2 at a time.** Availability handoff normally remains ordered behind that work;
 * only a dependent upload in the same healing operation may start after its predecessor has durable
 * output but is waiting for availability. Different model lines proceed in parallel.
 *
 * Both paths are handled: a **memoized** model line dispatches Phase-0 (pre-creating a
 * `PoolAssignmentJob` per shard, publishing one SubpoolAssigner `WorkItem` per shard on the
 * [poolAssignerQueueName] queue, then transitioning to `POOL_ASSIGNING`); the **non-memoized**
 * model lines of an upload are **bundled together** and dispatched to Phase-2 directly — the
 * upload's `RawImpressionUploadFile`s are bin-packed by size into one `VidLabelingJob` per batch
 * (each job covering every bundled model line), one VidLabeler `WorkItem` is published per job on
 * [queueName], then each bundled model line transitions to `LABELING`.
 *
 * Because the fast path and the monitor can run concurrently, two callers can momentarily both pick
 * the same model line. Each transition is therefore guarded by an etag compare-and-swap: the first
 * caller to call `Mark*` with the model line's etag wins, and the loser observes `ABORTED` (or
 * `FAILED_PRECONDITION` if the line already advanced) and no-ops. Every create is idempotent
 * (deterministic `WorkItem` IDs; deterministic `PoolAssignmentJob` `request_id`s), so the loser's
 * redundant create calls are harmless.
 *
 * @param rawImpressionUploadStub stub for `RawImpressionUploadService`.
 * @param rawImpressionUploadModelLineStub stub for `RawImpressionUploadModelLineService`.
 * @param workItemsStub stub for creating WorkItems via the Secure Computation API.
 * @param poolAssignmentJobStub stub for `PoolAssignmentJobService` (memoized Phase-0).
 * @param modelRolloutsStub VID Repository ModelRollouts API.
 * @param modelShardsStub VID Repository ModelShards API.
 * @param modelLinesStub VID Repository ModelLines API; used to resolve the memoized active window.
 * @param dataProviderName resource name of the `DataProvider` this sequencer dispatches for.
 * @param vidLabelerParamsTemplate template [VidLabelerParams] carrying storage + connection fields.
 * @param subpoolAssignerParamsTemplate template [SubpoolAssignerParams] carrying the storage +
 *   connection fields shared by every memoized Phase-0 WorkItem.
 * @param queueName resource name of the Secure Computation queue for Phase-2 VidLabeler WorkItems.
 * @param poolAssignerQueueName resource name of the queue for Phase-0 SubpoolAssigner WorkItems.
 * @param numberOfShards static number of shards per memoized model line (Phase-0 fan-out).
 * @param modelLineConfigs field-mapping configuration keyed by model line resource name.
 * @param validateEventTemplateVersion validates the resolved version against the configured
 *   descriptor before claiming work.
 * @param rawImpressionUploadFileStub stub for listing an upload's files to bin-pack (non-memoized).
 * @param vidLabelingJobStub stub for creating Phase-2 `VidLabelingJob`s (non-memoized).
 * @param maxFileBatchSizeBytes bin-packing threshold for non-memoized `VidLabelingJob`s.
 * @param rpcThrottlers process-scoped rate limiters shared with the caller.
 * @param maxJobsPerBatchCreate chunk size for `BatchCreateVidLabelingJobs`.
 */
class VidLabelingDispatchSequencer(
  private val rawImpressionUploadStub:
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub,
  private val rawImpressionUploadModelLineStub:
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub,
  private val rankIndexBlobStub: RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub,
  private val uploadHealingOperationStub:
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub,
  private val workItemsStub: WorkItemsGrpcKt.WorkItemsCoroutineStub,
  private val poolAssignmentJobStub:
    PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub,
  private val modelRolloutsStub: ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub,
  private val modelShardsStub: ModelShardsGrpcKt.ModelShardsCoroutineStub,
  private val modelLinesStub: ModelLinesGrpcKt.ModelLinesCoroutineStub,
  private val dataProviderName: String,
  private val vidLabelerParamsTemplate: VidLabelerParams,
  private val subpoolAssignerParamsTemplate: SubpoolAssignerParams,
  private val queueName: String,
  private val poolAssignerQueueName: String,
  private val numberOfShards: Int,
  private val modelLineConfigs: Map<String, VidLabelerParams.ModelLineConfig>,
  private val validateEventTemplateVersion: suspend (VidLabelerParams.ModelLineConfig, Int) -> Unit,
  private val rawImpressionUploadFileStub:
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub,
  private val vidLabelingJobStub: VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub,
  private val maxFileBatchSizeBytes: Long,
  private val rpcThrottlers: VidLabelingRpcThrottlers,
  private val maxJobsPerBatchCreate: Int = DEFAULT_MAX_JOBS_PER_BATCH_CREATE,
  private val traceContextProvider: () -> Map<String, String> = W3CTraceContext::inject,
) {

  /** Outcome of one [dispatchNext] call. */
  data class DispatchResult(
    /** Resource name of the upload dispatched this call, or null if none was dispatched. */
    val dispatchedUpload: String?,
    /** Number of `CREATED` uploads held behind an in-progress upload. */
    val queuedUploads: Int,
  )

  /** Resolved model shard info for a model line. */
  data class ResolvedShardInfo(val modelBlobPath: String, val memoizationEnabled: Boolean)

  /** A non-memoized model line bundled into an upload's shared Phase-2 dispatch. */
  private data class BundledModelLine(
    val modelLine: RawImpressionUploadModelLine,
    val shardInfo: ResolvedShardInfo,
  )

  /** One consistent, RPC-cached view of healing dependencies for a [dispatchNext] scan. */
  private inner class DispatchScan(
    uploads: List<RawImpressionUpload>,
    modelLinesByUpload: Map<String, List<RawImpressionUploadModelLine>>,
  ) {
    private val uploadsByName = uploads.associateByTo(mutableMapOf()) { it.name }
    private val modelLinesByUpload = modelLinesByUpload.toMutableMap()
    private val operationsByName = mutableMapOf<String, UploadHealingOperation>()
    private val liveSnapshots = mutableMapOf<Pair<String, String>, Boolean>()
    private val snapshotLists = mutableMapOf<Triple<String, String, Boolean>, List<RankIndexBlob>>()

    suspend fun resolve(
      upload: RawImpressionUpload,
      modelLine: RawImpressionUploadModelLine,
    ): HealingDispatchDependencies {
      if (upload.uploadHealingOperation.isEmpty()) return HealingDispatchDependencies.NONE

      val operation = getOperation(upload.uploadHealingOperation)
      val scopedSteps = operation.stepsList.filter { it.cmmsModelLine == modelLine.cmmsModelLine }
      val lineage = getRevisionLineage(upload)
      val currentSteps =
        scopedSteps.filter { it.recoveryTarget && it.sourceRawImpressionUpload in lineage }
      check(currentSteps.size == 1) {
        "Expected one recovery target for ${upload.name} and ${modelLine.cmmsModelLine} in " +
          "${operation.name}, found ${currentSteps.size}"
      }
      val currentStep = currentSteps.single()

      val allowedAvailabilityHandoffs = mutableSetOf<String>()
      for (step in
        scopedSteps.filter {
          it.recoveryTarget &&
            it.sequenceNumber < currentStep.sequenceNumber &&
            it.recoveryAction !=
              RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_NO_REPLACEMENT
        }) {
        allowedAvailabilityHandoffs +=
          requireReadyReplacement(operation, step, requireSnapshot = false)
      }

      if (!currentStep.memoized) {
        return HealingDispatchDependencies(allowedAvailabilityHandoffs, emptyList())
      }

      val historicalOwners =
        if (upload.replacesRawImpressionUpload == currentStep.sourceRawImpressionUpload) {
          historicalAvailabilityOwners(
            upload.replacesRawImpressionUpload,
            modelLine.cmmsModelLine,
            scopedSteps,
          )
        } else emptyList()
      val predecessorReplacements = mutableListOf<String>()
      val stepsBySource = scopedSteps.groupBy { it.sourceRawImpressionUpload }
      val visited = mutableSetOf<String>()
      var cursor = currentStep
      var predecessor = currentStep.recoveryPredecessorRawImpressionUpload
      while (predecessor.isNotEmpty()) {
        check(visited.add(predecessor)) {
          "Recovery predecessor cycle for ${upload.name} and ${modelLine.cmmsModelLine}"
        }
        val matchingSteps = stepsBySource[predecessor].orEmpty()
        if (matchingSteps.isEmpty()) {
          if (predecessor !in historicalOwners) {
            requireExternalPredecessorReady(predecessor, modelLine.cmmsModelLine)
          }
          break
        }
        check(matchingSteps.size == 1) {
          "Expected one healing step for predecessor $predecessor and " +
            "${modelLine.cmmsModelLine}, found ${matchingSteps.size}"
        }
        val predecessorStep = matchingSteps.single()
        check(predecessorStep.sequenceNumber < cursor.sequenceNumber) {
          "Recovery predecessor $predecessor is not earlier than ${cursor.sourceRawImpressionUpload}"
        }
        check(predecessorStep.state == UploadHealingStep.State.COMPLETE) {
          "Recovery predecessor step ${predecessorStep.name} is not COMPLETE"
        }
        if (
          predecessorStep.recoveryAction ==
            RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_NO_REPLACEMENT
        ) {
          check(predecessorStep.replacementRawImpressionUpload.isEmpty()) {
            "NO_REPLACEMENT step ${predecessorStep.name} has a replacement"
          }
        } else {
          predecessorReplacements +=
            requireReadyReplacement(operation, predecessorStep, requireSnapshot = true)
        }
        cursor = predecessorStep
        predecessor = predecessorStep.recoveryPredecessorRawImpressionUpload
      }

      return HealingDispatchDependencies(
        predecessorReplacements.toSet() + historicalOwners,
        (historicalOwners + predecessorReplacements.asReversed()).distinct(),
      )
    }

    private suspend fun historicalAvailabilityOwners(
      sourceName: String,
      cmmsModelLine: String,
      scopedSteps: List<UploadHealingStep>,
    ): List<String> {
      val owners =
        uploadsByName.values.toList().filter { owner ->
          owner.registrationComplete &&
            scopedSteps.none { it.sourceRawImpressionUpload == owner.name } &&
            modelLinesByUpload[owner.name].orEmpty().any {
              it.cmmsModelLine == cmmsModelLine &&
                it.state == RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
            } &&
            isHistoricalAvailabilityOwner(owner)
        }
      if (owners.isEmpty()) return emptyList()
      val source = getUpload(sourceName)
      if (!source.registrationComplete || !source.hasCreateTime()) return emptyList()
      val sourceSnapshots = snapshots(sourceName, cmmsModelLine, showDeleted = true)
      val result = mutableListOf<String>()
      for (owner in owners) {
        if (
          !owner.registrationComplete ||
            scopedSteps.any { it.sourceRawImpressionUpload == owner.name }
        )
          continue
        val row =
          modelLinesByUpload[owner.name].orEmpty().singleOrNull {
            it.cmmsModelLine == cmmsModelLine
          } ?: continue
        if (row.state != RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING) continue
        val checkpoints = snapshots(owner.name, cmmsModelLine, showDeleted = false)
        if (
          HistoricalAvailabilitySnapshots.hasHistoricalBasis(source, sourceSnapshots, checkpoints)
        )
          result += owner.name
      }
      return result.sorted()
    }

    private suspend fun isHistoricalAvailabilityOwner(owner: RawImpressionUpload): Boolean =
      owner.uploadHealingOperation.isEmpty() ||
        getOperation(owner.uploadHealingOperation).state == UploadHealingOperation.State.COMPLETE

    private suspend fun snapshots(
      uploadName: String,
      cmmsModelLine: String,
      showDeleted: Boolean,
    ): List<RankIndexBlob> {
      val key = Triple(uploadName, cmmsModelLine, showDeleted)
      snapshotLists[key]?.let {
        return it
      }
      val result = mutableListOf<RankIndexBlob>()
      var page = ""
      do {
        val response =
          rpcThrottlers.metadataRead.onReady {
            rankIndexBlobStub.listRankIndexBlobs(
              listRankIndexBlobsRequest {
                parent = uploadName
                this.showDeleted = showDeleted
                filter =
                  ListRankIndexBlobsRequestKt.filter {
                    blobType = RankIndexBlob.BlobType.SNAPSHOT
                    this.cmmsModelLine = cmmsModelLine
                  }
                pageToken = page
              }
            )
          }
        result += response.rankIndexBlobsList
        page = response.nextPageToken
      } while (page.isNotEmpty())
      snapshotLists[key] = result
      return result
    }

    private suspend fun getOperation(name: String): UploadHealingOperation {
      operationsByName[name]?.let {
        return it
      }
      val operation =
        rpcThrottlers.metadataRead.onReady {
          uploadHealingOperationStub.getUploadHealingOperation(
            getUploadHealingOperationRequest { this.name = name }
          )
        }
      check(operation.name == name) {
        "UploadHealingOperation lookup for $name returned ${operation.name}"
      }
      operationsByName[name] = operation
      return operation
    }

    private suspend fun getRevisionLineage(upload: RawImpressionUpload): Set<String> {
      val lineage = linkedSetOf<String>()
      var current = upload
      while (true) {
        check(lineage.add(current.name)) { "RawImpressionUpload revision cycle at ${current.name}" }
        val predecessor = current.replacesRawImpressionUpload
        if (predecessor.isEmpty()) return lineage
        current = getUpload(predecessor)
      }
    }

    private suspend fun getUpload(name: String): RawImpressionUpload {
      uploadsByName[name]?.let {
        return it
      }
      val upload =
        rpcThrottlers.metadataRead.onReady {
          rawImpressionUploadStub.getRawImpressionUpload(
            getRawImpressionUploadRequest { this.name = name }
          )
        }
      check(upload.name == name) { "RawImpressionUpload lookup for $name returned ${upload.name}" }
      uploadsByName[name] = upload
      return upload
    }

    private suspend fun getModelLine(
      uploadName: String,
      cmmsModelLine: String,
    ): RawImpressionUploadModelLine {
      val rows =
        modelLinesByUpload[uploadName]
          ?: listUploadModelLines(uploadName).also { modelLinesByUpload[uploadName] = it }
      val matches = rows.filter { it.cmmsModelLine == cmmsModelLine }
      check(matches.size == 1) {
        "Expected one model-line row for $cmmsModelLine under $uploadName, found ${matches.size}"
      }
      return matches.single()
    }

    private suspend fun requireReadyReplacement(
      operation: UploadHealingOperation,
      step: UploadHealingStep,
      requireSnapshot: Boolean,
    ): String {
      check(step.state == UploadHealingStep.State.COMPLETE) {
        "Healing step ${step.name} is not COMPLETE"
      }
      val replacementName = step.replacementRawImpressionUpload
      check(replacementName.isNotEmpty()) { "Healing step ${step.name} has no replacement" }
      val replacement = getUpload(replacementName)
      check(replacement.uploadHealingOperation == operation.name) {
        "Replacement $replacementName does not belong to ${operation.name}"
      }
      val replacementModelLine = getModelLine(replacementName, step.cmmsModelLine)
      check(
        replacementModelLine.state in
          setOf(
            RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING,
            RawImpressionUploadModelLine.State.COMPLETED,
          )
      ) {
        "Replacement $replacementName has no durable output for ${step.cmmsModelLine}"
      }
      if (requireSnapshot) {
        check(hasLiveSnapshot(replacementName, step.cmmsModelLine)) {
          "Replacement $replacementName has no live snapshot for ${step.cmmsModelLine}"
        }
      }
      return replacementName
    }

    private suspend fun requireExternalPredecessorReady(uploadName: String, cmmsModelLine: String) {
      val predecessorModelLine = getModelLine(uploadName, cmmsModelLine)
      check(predecessorModelLine.state == RawImpressionUploadModelLine.State.COMPLETED) {
        "External recovery predecessor $uploadName is not COMPLETED for $cmmsModelLine"
      }
      check(hasLiveSnapshot(uploadName, cmmsModelLine)) {
        "External recovery predecessor $uploadName has no live snapshot for $cmmsModelLine"
      }
    }

    suspend fun hasLiveSnapshot(uploadName: String, cmmsModelLine: String): Boolean {
      val key = uploadName to cmmsModelLine
      liveSnapshots[key]?.let {
        return it
      }
      val found =
        rpcThrottlers.metadataRead
          .onReady {
            rankIndexBlobStub.listRankIndexBlobs(
              listRankIndexBlobsRequest {
                parent = uploadName
                pageSize = 1
                filter =
                  ListRankIndexBlobsRequestKt.filter {
                    blobType = RankIndexBlob.BlobType.SNAPSHOT
                    this.cmmsModelLine = cmmsModelLine
                  }
              }
            )
          }
          .rankIndexBlobsCount > 0
      liveSnapshots[key] = found
      return found
    }
  }

  /**
   * Dispatches each `CREATED` model line whose `(DataProvider, ModelLine)` is not already running.
   *
   * Serialization is per `(DataProvider, ModelLine)`, not per `DataProvider`: a model line is
   * dispatched only if no upload currently computes that same `cmmsModelLine`. Durable availability
   * predecessors permit ordinary input with nonoverlapping output keys, while a failed processing
   * checkpoint blocks later computation. Healing retains its approved predecessor restrictions.
   * Different model lines run in parallel. Within a single model line, uploads are dispatched
   * oldest-first (FIFO).
   *
   * Safe to call concurrently with another invocation (e.g. the fast path racing the monitor): the
   * server checks computation conflicts in the same transaction as the model-line etag CAS.
   */
  suspend fun dispatchNext(): DispatchResult =
    Tracing.traceSuspending(
      spanName = "edpa.vid_labeling.dispatch.scan",
      attributes =
        Attributes.builder()
          .put(VidLabelingTraceAttributes.DATA_PROVIDER_NAME, dataProviderName)
          .put(XmmTraceAttributes.LIFECYCLE_STAGE, "dispatch")
          .put(XmmTraceAttributes.OUTCOME, "started")
          .build(),
    ) {
      dispatchNextInternal().also {
        Span.current().setAttribute(XmmTraceAttributes.OUTCOME, "succeeded")
      }
    }

  private suspend fun dispatchNextInternal(): DispatchResult {
    val ownerUploads: List<RawImpressionUpload> =
      (listUploads(RawImpressionUpload.State.CREATED) +
          listUploads(RawImpressionUpload.State.ACTIVE) +
          listUploads(RawImpressionUpload.State.FAILED))
        .distinctBy { it.name }
    val postFenceHandoff =
      ownerUploads.any {
        it.registrationComplete && it.processingDeferred && it.uploadHealingOperation.isEmpty()
      } && hasPostFenceAvailabilityHandoff()
    val uploads: List<RawImpressionUpload> =
      ownerUploads
        .filter {
          it.state == RawImpressionUpload.State.CREATED ||
            it.state == RawImpressionUpload.State.ACTIVE
        }
        .filter { it.registrationComplete }
        .filter {
          it.state == RawImpressionUpload.State.ACTIVE || !it.heldForImpressionDeletion
        }
        .filter {
          it.state == RawImpressionUpload.State.ACTIVE ||
            !it.processingDeferred ||
            (it.uploadHealingOperation.isEmpty() && postFenceHandoff)
        }
        .sortedBy { Timestamps.toNanos(it.createTime) }
    val modelLinesByUpload: Map<String, List<RawImpressionUploadModelLine>> =
      ownerUploads
        .filter {
          it.state != RawImpressionUpload.State.CREATED ||
            it.name in uploads.map { candidate -> candidate.name }
        }
        .associate { it.name to listUploadModelLines(it.name) }
    val ownersByName = ownerUploads.associateBy { it.name }
    val filesByUpload = mutableMapOf<String, List<RawImpressionUploadFile>>()
    suspend fun inputKeys(uploadName: String): Set<OutputKey>? {
      val files =
        filesByUpload[uploadName]
          ?: listUploadFiles(uploadName).also { filesByUpload[uploadName] = it }
      return outputKeys(files)
    }
    val visibleOwners = ownerUploads.filter { it.name in modelLinesByUpload }
    val dispatchScan = DispatchScan(visibleOwners, modelLinesByUpload)

    // Phase 0-2 work serializes per model line. Durable availability output permits ordinary
    // input with distinct output keys; healing keeps its approved predecessor restrictions.
    val busyModelLines: MutableSet<String> =
      modelLinesByUpload.values
        .flatten()
        .filter { it.state in PROCESSING_STATES }
        .map { it.cmmsModelLine }
        .toMutableSet()
    val availabilityHandoffsByModelLine = mutableMapOf<String, MutableList<AvailabilityHandoff>>()
    for (upload in visibleOwners) {
      for (modelLine in
        modelLinesByUpload.getValue(upload.name).filter {
          it.state == RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        }) {
        availabilityHandoffsByModelLine
          .getOrPut(modelLine.cmmsModelLine) { mutableListOf() }
          .add(AvailabilityHandoff(upload.name))
      }
    }

    var dispatchedUpload: String? = null
    var queuedModelLines = 0
    for (upload in uploads) {
      // Memoized model lines are dispatched individually (Phase-0 fan-out); non-memoized
      // lines of
      // this upload are collected and dispatched together as one bundled Phase-2 fan-out.
      val nonMemoized = mutableListOf<BundledModelLine>()
      val resumedNonMemoized = mutableListOf<BundledModelLine>()
      for (modelLine in modelLinesByUpload.getValue(upload.name)) {
        if (
          modelLine.state !in
            setOf(
              RawImpressionUploadModelLine.State.CREATED,
              RawImpressionUploadModelLine.State.POOL_ASSIGNING,
              RawImpressionUploadModelLine.State.LABELING,
            )
        ) {
          continue
        }
        if (
          upload.heldForImpressionDeletion &&
            modelLine.state == RawImpressionUploadModelLine.State.CREATED
        ) {
          continue
        }
        val availabilityHandoffs =
          availabilityHandoffsByModelLine[modelLine.cmmsModelLine].orEmpty()
        val healingDependencies = dispatchScan.resolve(upload, modelLine)
        val ordinary = upload.uploadHealingOperation.isEmpty()
        val ordinaryDependencies =
          if (ordinary) {
            HealingDispatchDependencies(
              availabilityHandoffs.map { it.rawImpressionUpload }.toSet(),
              availabilityHandoffs.map { it.rawImpressionUpload },
            )
          } else healingDependencies
        if (
          modelLine.state == RawImpressionUploadModelLine.State.POOL_ASSIGNING ||
            modelLine.state == RawImpressionUploadModelLine.State.LABELING
        ) {
          val shardInfo = resolveShardInfo(modelLine.cmmsModelLine) ?: continue
          if (
            modelLine.state == RawImpressionUploadModelLine.State.POOL_ASSIGNING &&
              shardInfo.memoizationEnabled
          ) {
            dispatchMemoized(
              upload.name,
              modelLine,
              shardInfo,
              ordinaryDependencies.allowedPriorSnapshotUploads,
              alreadyClaimed = true,
              ordinary = ordinary,
            )
          } else if (
            modelLine.state == RawImpressionUploadModelLine.State.LABELING &&
              !shardInfo.memoizationEnabled
          ) {
            resumedNonMemoized += BundledModelLine(modelLine, shardInfo)
          }
          continue
        }
        if (modelLine.state != RawImpressionUploadModelLine.State.CREATED) continue
        if (upload.processingDeferred && !(ordinary && postFenceHandoff)) continue
        val healingShardInfo =
          if (!ordinary && availabilityHandoffs.isNotEmpty())
            resolveShardInfo(modelLine.cmmsModelLine)
          else null
        val directHealing = healingShardInfo?.memoizationEnabled == false
        val historicalHealingHandoffs =
          healingDependencies.allowedAvailabilityHandoffs.filterTo(mutableSetOf()) {
            it in healingDependencies.allowedPriorSnapshotUploads &&
              ownersByName[it]?.let { owner ->
                owner.uploadHealingOperation != upload.uploadHealingOperation
              } == true
          }
        val candidateKeys =
          if (
            (ordinary || directHealing || historicalHealingHandoffs.isNotEmpty()) &&
              availabilityHandoffs.isNotEmpty()
          )
            inputKeys(upload.name)
          else null
        val blockedByAvailability =
          availabilityHandoffs.any { handoff ->
            if (
              !ordinary &&
                !directHealing &&
                handoff.rawImpressionUpload !in historicalHealingHandoffs
            ) {
              availabilitySyncingBlocksDispatch(
                handoff.rawImpressionUpload,
                healingDependencies.allowedAvailabilityHandoffs,
              )
            } else {
              val prior = ownersByName.getValue(handoff.rawImpressionUpload)
              val priorKeys = if (prior.registrationComplete) inputKeys(prior.name) else null
              candidateKeys == null || priorKeys == null || candidateKeys.any { it in priorKeys }
            }
          }
        val failedCheckpointBlocks =
          ordinary &&
            visibleOwners.any { owner ->
              owner.name != upload.name &&
                modelLinesByUpload.getValue(owner.name).any { failed ->
                  failed.cmmsModelLine == modelLine.cmmsModelLine &&
                    failed.state == RawImpressionUploadModelLine.State.FAILED &&
                    failed.failureReason !=
                      RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT &&
                    dispatchScan.hasLiveSnapshot(owner.name, modelLine.cmmsModelLine)
                }
            }
        if (
          modelLine.cmmsModelLine in busyModelLines ||
            blockedByAvailability ||
            failedCheckpointBlocks
        ) {
          queuedModelLines++
          continue
        }
        val shardInfo: ResolvedShardInfo? =
          healingShardInfo ?: resolveShardInfo(modelLine.cmmsModelLine)
        if (shardInfo == null) {
          logger.warning(
            "Could not resolve model shard for ${modelLine.cmmsModelLine}; skipping dispatch"
          )
          continue
        }
        if (shardInfo.memoizationEnabled) {
          if (
            dispatchMemoized(
              upload.name,
              modelLine,
              shardInfo,
              ordinaryDependencies.allowedPriorSnapshotUploads,
              ordinary = ordinary,
            )
          ) {
            busyModelLines += modelLine.cmmsModelLine
            if (dispatchedUpload == null) dispatchedUpload = upload.name
          }
        } else {
          nonMemoized += BundledModelLine(modelLine, shardInfo)
        }
      }
      if (nonMemoized.isNotEmpty()) {
        if (dispatchNonMemoizedBundle(upload.name, nonMemoized)) {
          for (bundled in nonMemoized) busyModelLines += bundled.modelLine.cmmsModelLine
          if (dispatchedUpload == null) dispatchedUpload = upload.name
        }
      }
      if (resumedNonMemoized.isNotEmpty()) {
        dispatchNonMemoizedBundle(upload.name, resumedNonMemoized, alreadyClaimed = true)
      }
    }

    if (dispatchedUpload != null) {
      logger.info("Dispatched model line(s) for $dataProviderName starting with $dispatchedUpload")
    }
    return DispatchResult(dispatchedUpload = dispatchedUpload, queuedUploads = queuedModelLines)
  }

  /**
   * Resolves model shard info for a model line via the ModelRollout -> ModelShard chain.
   *
   * Exposed so the upload-triggered dispatcher can reuse the exact resolution logic to decide which
   * model lines to register, rather than maintaining its own copy.
   *
   * @return resolved shard info, or null if no active rollout or shard is found.
   */
  suspend fun resolveShardInfo(modelLineName: String): ResolvedShardInfo? {
    val modelReleaseName: String = resolveActiveModelRelease(modelLineName) ?: return null
    return resolveShardInfoFromShards(modelReleaseName)
  }

  /**
   * Non-memoized (Phase-2) dispatch for all bundled non-memoized model lines of [uploadName]: claim
   * every bundled model line as `LABELING`, bin-pack its files, create one `VidLabelingJob` per
   * batch, and publish one VidLabeler `WorkItem` per job on [queueName].
   *
   * Mirrors the Phase-1 `VidRankBuilder` fan-out (shared [RawImpressionFileBinPacker]). The
   * last-out `MarkVidLabelingJobSucceeded` flips each covered model line to `COMPLETED`. The claim
   * occurs before external publication so a correction fence cannot race a WorkItem; every later
   * create is deterministic and resumable.
   *
   * Bundle-set stability under partial failure: the job `request_id` is keyed by the *sorted bundle
   * set* ([RequestIds.forVidLabelingJob]), so if [markLabeling] succeeds for some lines but throws
   * for others mid-tick, the next tick re-bundles only the still-`CREATED` lines and creates a
   * *second* set of jobs over the same files — those lines get labeled twice. This is **not** a
   * double-count: the labeled output blob key is deterministic per (input file, model line)
   * ([VidLabelingSink] writes `model-line/<id>/<date>/<sha(inputBlobUri|modelLine)>`), so the
   * second pass overwrites the same blob + `.metadata` sidecar — `DataAvailabilitySync` sees one
   * metadata blob per (file, model line), so `ImpressionMetadata` (and Halo counts) are not
   * duplicated. The only cost is redundant labeling work + extra `VidLabelingJob` rows; acceptable
   * at the current scale (few model lines, low churn). If that cost matters, re-fetch each line's
   * state and abort the whole bundle when any is no longer `CREATED` before creating jobs.
   */
  private suspend fun dispatchNonMemoizedBundle(
    uploadName: String,
    bundle: List<BundledModelLine>,
    alreadyClaimed: Boolean = false,
  ): Boolean =
    Tracing.traceSuspending(
      spanName = "edpa.vid_labeling.dispatch",
      attributes = dispatchAttributes(uploadName, "phase2"),
    ) {
      val dispatched = dispatchNonMemoizedBundleInternal(uploadName, bundle, alreadyClaimed)
      if (dispatched) {
        recordDispatched(uploadName, "phase2")
      } else {
        Span.current().setAttribute(XmmTraceAttributes.OUTCOME, "no_work")
      }
      dispatched
    }

  private suspend fun dispatchNonMemoizedBundleInternal(
    uploadName: String,
    bundle: List<BundledModelLine>,
    alreadyClaimed: Boolean = false,
  ): Boolean {
    require(maxFileBatchSizeBytes > 0) {
      "max_file_batch_size_bytes missing for non-memoized model lines under $uploadName; " +
        "set it on VidLabelingConfig for this DataProvider"
    }
    val files: List<RawImpressionUploadFile> = listUploadFiles(uploadName)
    if (files.isEmpty()) {
      // Unclaimed lines remain CREATED; claimed lines resume when files are available.
      logger.warning("No registered raw impression files under $uploadName; delaying dispatch")
      return false
    }
    val batches: List<List<String>> = RawImpressionFileBinPacker.pack(files, maxFileBatchSizeBytes)

    // The active window is read per ModelLine so the TEE can drop out-of-window impressions;
    // the
    // model blob path comes from each line's resolved ModelShard.
    val resolvedModelLines: Map<String, ModelLine> =
      bundle
        .map { it.modelLine.cmmsModelLine }
        .distinct()
        .associateWith { modelLineName ->
          val resolved = getModelLine(modelLineName)
          val config =
            requireNotNull(modelLineConfigs[modelLineName]) {
              "No ModelLineConfig found for model line: $modelLineName"
            }
          val version =
            ModelLineEventTemplateVersions.resolve(
              resolved,
              config.eventTemplateVersion.takeUnless { it == 0 },
            )
          validateEventTemplateVersion(config, version)
          resolved
        }

    val claimedBundle =
      if (alreadyClaimed) {
        bundle
      } else {
        buildList {
          for (bundled in bundle) {
            if (markLabeling(bundled.modelLine.name, bundled.modelLine.etag)) add(bundled)
          }
        }
      }
    if (claimedBundle.isEmpty()) return false
    val modelLineNames: List<String> = claimedBundle.map { it.modelLine.cmmsModelLine }
    val modelBlobPathByLine: Map<String, String> =
      claimedBundle.associate { it.modelLine.cmmsModelLine to it.shardInfo.modelBlobPath }

    val labelingJobs: List<VidLabelingJob> =
      createVidLabelingJobs(uploadName, modelLineNames, batches)
    for (job in labelingJobs) {
      createWorkItem(uploadName, modelLineNames, modelBlobPathByLine, resolvedModelLines, job.name)
    }
    return true
  }

  /** Lists the `RawImpressionUploadFile` children of [uploadName]. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun listUploadFiles(uploadName: String): List<RawImpressionUploadFile> =
    rawImpressionUploadFileStub
      .listResources { pageToken: String ->
        val response =
          rpcThrottlers.metadataRead.onReady {
            rawImpressionUploadFileStub.listRawImpressionUploadFiles(
              listRawImpressionUploadFilesRequest {
                parent = uploadName
                if (pageToken.isNotEmpty()) {
                  this.pageToken = pageToken
                }
              }
            )
          }
        ResourceList(response.rawImpressionUploadFilesList, response.nextPageToken)
      }
      .flattenConcat()
      .toList()

  /**
   * Creates one `VidLabelingJob` per [batches] entry via `BatchCreateVidLabelingJobs` (chunked to
   * [maxJobsPerBatchCreate]). Each job covers every [modelLineNames] (the bundled non-memoized
   * lines) and carries that batch's `RawImpressionUploadFile`s. The `request_id` is keyed by the
   * sorted model-line set + batch index so a redelivered bundle reuses the rows while a different
   * bundle set creates its own. Each chunk is checked to return exactly as many jobs as requested
   * so a partial response can't silently drop a batch. Returns each created job.
   */
  private suspend fun createVidLabelingJobs(
    uploadName: String,
    modelLineNames: List<String>,
    batches: List<List<String>>,
  ): List<VidLabelingJob> {
    val created = mutableListOf<VidLabelingJob>()
    for (group in batches.withIndex().chunked(maxJobsPerBatchCreate)) {
      val response =
        try {
          rpcThrottlers.metadataWrite
            .onReady {
              vidLabelingJobStub.batchCreateVidLabelingJobs(
                batchCreateVidLabelingJobsRequest {
                  parent = uploadName
                  for ((batchIndex, batch) in group) {
                    requests += createVidLabelingJobRequest {
                      parent = uploadName
                      vidLabelingJob = vidLabelingJob {
                        cmmsModelLines += modelLineNames
                        rawImpressionUploadFiles += batch
                      }
                      requestId =
                        RequestIds.forVidLabelingJob(uploadName, modelLineNames, batchIndex)
                    }
                  }
                }
              )
            }
            .also {
              check(it.vidLabelingJobsList.size == group.size) {
                "BatchCreateVidLabelingJobs returned ${it.vidLabelingJobsList.size} jobs for " +
                  "${group.size} requests"
              }
            }
        } catch (e: CancellationException) {
          throw e
        } catch (e: Exception) {
          for (modelLineName in modelLineNames) {
            recordDispatchFailure(
              "job",
              e,
              VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME to uploadName,
              VidLabelingTraceAttributes.MODEL_LINE_NAME to modelLineName,
            )
          }
          throw e
        }
      created.addAll(response.vidLabelingJobsList)
      for (job in response.vidLabelingJobsList) {
        recordDispatchEvent(
          "job",
          VidLabelingTraceAttributes.VID_LABELING_JOB_NAME to job.name,
          XmmTraceAttributes.OUTCOME to "resolved",
        )
      }
    }
    return created
  }

  /**
   * Memoized (Phase-0) dispatch: claim `POOL_ASSIGNING`, create one `PoolAssignmentJob` per shard,
   * and publish one SubpoolAssigner `WorkItem` per shard on [poolAssignerQueueName].
   *
   * Every create is idempotent, so a claimed phase resumes safely after interruption.
   */
  private suspend fun dispatchMemoized(
    uploadName: String,
    modelLine: RawImpressionUploadModelLine,
    shardInfo: ResolvedShardInfo,
    allowedPriorSnapshotUploads: List<String>,
    alreadyClaimed: Boolean = false,
    ordinary: Boolean = false,
  ): Boolean =
    Tracing.traceSuspending(
      spanName = "edpa.vid_labeling.dispatch",
      attributes =
        dispatchAttributes(uploadName, "phase0")
          .toBuilder()
          .put(VidLabelingTraceAttributes.MODEL_LINE_NAME, modelLine.cmmsModelLine)
          .put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME, modelLine.name)
          .build(),
    ) {
      val dispatched =
        dispatchMemoizedInternal(
          uploadName,
          modelLine,
          shardInfo,
          allowedPriorSnapshotUploads,
          alreadyClaimed,
          ordinary,
        )
      if (dispatched) {
        recordDispatched(uploadName, "phase0", modelLine.cmmsModelLine)
      } else {
        Span.current().setAttribute(XmmTraceAttributes.OUTCOME, "no_work")
      }
      dispatched
    }

  private suspend fun dispatchMemoizedInternal(
    uploadName: String,
    modelLine: RawImpressionUploadModelLine,
    shardInfo: ResolvedShardInfo,
    allowedPriorSnapshotUploads: List<String>,
    alreadyClaimed: Boolean = false,
    ordinary: Boolean = false,
  ): Boolean {
    // `vid_rank_map_storage_params`, `subpool_map_storage_params`, and `model_storage_params`
    // are
    // REQUIRED on `SubpoolAssignerParams` but OPTIONAL on `VidLabelingConfig` (only required
    // for
    // EDPs with at least one memoized model line). Enforce that intent here: fail fast at the
    // first
    // memoized dispatch rather than publishing a WorkItem with REQUIRED fields missing.
    require(subpoolAssignerParamsTemplate.hasVidRankMapStorageParams()) {
      "vid_rank_map_storage_params missing for memoized model line ${modelLine.cmmsModelLine}; " +
        "set it on VidLabelingConfig for this DataProvider"
    }
    require(subpoolAssignerParamsTemplate.hasSubpoolMapStorageParams()) {
      "subpool_map_storage_params missing for memoized model line ${modelLine.cmmsModelLine}; " +
        "set it on VidLabelingConfig for this DataProvider"
    }
    require(subpoolAssignerParamsTemplate.hasModelStorageParams()) {
      "model_storage_params missing for memoized model line ${modelLine.cmmsModelLine}; " +
        "set it on VidLabelingConfig for this DataProvider"
    }
    // The bin-packing cap is REQUIRED on `SubpoolAssignerParams`, so an unset one fails here
    // rather than inside the TEE at the Phase-0 last-shard-out.
    require(subpoolAssignerParamsTemplate.maxFileBatchSizeBytes > 0) {
      "max_file_batch_size_bytes missing for memoized model line ${modelLine.cmmsModelLine}; " +
        "set it on VidLabelingConfig for this DataProvider"
    }
    val modelLineConfig =
      requireNotNull(modelLineConfigs[modelLine.cmmsModelLine]) {
        "No ModelLineConfig found for model line: ${modelLine.cmmsModelLine}"
      }
    // The active window is read from the ModelLine so the TEE can drop out-of-window
    // impressions.
    val resolvedModelLine: ModelLine = getModelLine(modelLine.cmmsModelLine)
    val version =
      ModelLineEventTemplateVersions.resolve(
        resolvedModelLine,
        modelLineConfig.eventTemplateVersion.takeUnless { it == 0 },
      )
    validateEventTemplateVersion(modelLineConfig, version)

    val mappings = modelLineConfig.labelerInputFieldMappingList
    try {
      val rankUserIdColumn = RankUserIdColumn.require(mappings)
      val mapper = LabelerInputMapper(mappings)
      require(mapper.referencedColumnKinds().getValue(rankUserIdColumn).isNotEmpty()) {
        "The memoized rank key column has incompatible types in labeler_input_field_mapping."
      }
    } catch (e: IllegalArgumentException) {
      logger.warning("Skipping memoized dispatch for ${modelLine.name}: ${e.message}")
      return false
    }

    if (!alreadyClaimed && !markPoolAssigning(modelLine.name, modelLine.etag)) return false

    val currentAllowedSnapshots =
      if (ordinary) {
        currentAvailabilitySnapshotOwners(modelLine.cmmsModelLine, uploadName)
      } else allowedPriorSnapshotUploads

    // Pre-create the shard rows first; the server assigns each a name we thread into its
    // WorkItem.
    val poolAssignmentJobsByShard: Map<Int, String> =
      createPoolAssignmentJobs(uploadName, modelLine.cmmsModelLine)

    for (shardIndex in 0 until numberOfShards) {
      val poolAssignmentJob: String =
        requireNotNull(poolAssignmentJobsByShard[shardIndex]) {
          "BatchCreatePoolAssignmentJobs returned no job for shard $shardIndex of " +
            modelLine.cmmsModelLine
        }
      createSubpoolAssignerWorkItem(
        uploadName = uploadName,
        modelLineName = modelLine.cmmsModelLine,
        modelBlobPath = shardInfo.modelBlobPath,
        resolvedModelLine = resolvedModelLine,
        modelLineConfig = modelLineConfig,
        poolAssignmentJob = poolAssignmentJob,
        shardIndex = shardIndex,
        allowedPriorSnapshotUploads = currentAllowedSnapshots,
      )
    }
    return true
  }

  private suspend fun hasPostFenceAvailabilityHandoff(): Boolean {
    var page = ""
    do {
      val response =
        rpcThrottlers.metadataRead.onReady {
          uploadHealingOperationStub.listUploadHealingOperations(
            listUploadHealingOperationsRequest {
              parent = dataProviderName
              filter =
                ListUploadHealingOperationsRequestKt.filter {
                  stateIn += UploadHealingOperation.State.AVAILABILITY_HANDOFF_PENDING
                  stateIn += UploadHealingOperation.State.NEEDS_ATTENTION
                }
              pageToken = page
            }
          )
        }
      if (
        response.uploadHealingOperationsList.any {
          it.state == UploadHealingOperation.State.AVAILABILITY_HANDOFF_PENDING ||
            (it.state == UploadHealingOperation.State.NEEDS_ATTENTION &&
              it.resumeState == UploadHealingOperation.State.AVAILABILITY_HANDOFF_PENDING)
        }
      )
        return true
      page = response.nextPageToken
    } while (page.isNotEmpty())
    return false
  }

  private data class OutputKey(val uri: String, val date: LocalDate)

  private fun outputKeys(files: List<RawImpressionUploadFile>): Set<OutputKey>? {
    if (files.isEmpty()) return null
    val keys = mutableSetOf<OutputKey>()
    for (file in files) {
      if (file.blobUri.isEmpty() || !file.hasEventDate()) return null
      val date =
        try {
          LocalDate.of(file.eventDate.year, file.eventDate.month, file.eventDate.day)
        } catch (e: java.time.DateTimeException) {
          return null
        }
      keys += OutputKey(file.blobUri, date)
    }
    return keys
  }

  private suspend fun currentAvailabilitySnapshotOwners(
    cmmsModelLine: String,
    currentUpload: String,
  ): List<String> {
    val owners =
      listUploads(RawImpressionUpload.State.ACTIVE) + listUploads(RawImpressionUpload.State.FAILED)
    val result = mutableListOf<String>()
    for (owner in owners.distinctBy { it.name }) {
      if (owner.name == currentUpload || !owner.registrationComplete) continue
      if (
        listUploadModelLines(owner.name).any {
          it.cmmsModelLine == cmmsModelLine &&
            it.state == RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        }
      ) {
        result += owner.name
      }
    }
    return result
  }

  /** Lists this DataProvider's uploads in [state]. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun listUploads(state: RawImpressionUpload.State): List<RawImpressionUpload> =
    rawImpressionUploadStub
      .listResources { pageToken: String ->
        val response =
          rpcThrottlers.metadataRead.onReady {
            rawImpressionUploadStub.listRawImpressionUploads(
              listRawImpressionUploadsRequest {
                parent = dataProviderName
                filter = ListRawImpressionUploadsRequestKt.filter { stateIn += state }
                if (pageToken.isNotEmpty()) {
                  this.pageToken = pageToken
                }
              }
            )
          }
        ResourceList(response.rawImpressionUploadsList, response.nextPageToken)
      }
      .flattenConcat()
      .toList()

  /** Lists the `RawImpressionUploadModelLine` children of [uploadName]. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun listUploadModelLines(uploadName: String): List<RawImpressionUploadModelLine> =
    rawImpressionUploadModelLineStub
      .listResources { pageToken: String ->
        val response =
          rpcThrottlers.metadataRead.onReady {
            rawImpressionUploadModelLineStub.listRawImpressionUploadModelLines(
              listRawImpressionUploadModelLinesRequest {
                parent = uploadName
                if (pageToken.isNotEmpty()) {
                  this.pageToken = pageToken
                }
              }
            )
          }
        ResourceList(response.rawImpressionUploadModelLinesList, response.nextPageToken)
      }
      .flattenConcat()
      .toList()

  /** Finds the active `ModelRelease` for a model line via ListModelRollouts. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun resolveActiveModelRelease(modelLineName: String): String? {
    val modelRelease: String? =
      modelRolloutsStub
        .listResources { pageToken: String ->
          val response =
            rpcThrottlers.kingdom.onReady {
              modelRolloutsStub.listModelRollouts(
                listModelRolloutsRequest {
                  parent = modelLineName
                  if (pageToken.isNotEmpty()) {
                    this.pageToken = pageToken
                  }
                }
              )
            }
          ResourceList(response.modelRolloutsList, response.nextPageToken)
        }
        .flattenConcat()
        .firstOrNull { it.modelRelease.isNotEmpty() }
        ?.modelRelease

    if (modelRelease == null) {
      logger.warning("No model rollout found for model line $modelLineName")
    }
    return modelRelease
  }

  /** Resolves model shard info from `ModelShard` resources for this DataProvider + ModelRelease. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun resolveShardInfoFromShards(modelReleaseName: String): ResolvedShardInfo? {
    val shard =
      modelShardsStub
        .listResources { pageToken: String ->
          val response =
            rpcThrottlers.kingdom.onReady {
              modelShardsStub.listModelShards(
                listModelShardsRequest {
                  parent = dataProviderName
                  if (pageToken.isNotEmpty()) {
                    this.pageToken = pageToken
                  }
                }
              )
            }
          ResourceList(response.modelShardsList, response.nextPageToken)
        }
        .flattenConcat()
        .firstOrNull { it.modelRelease == modelReleaseName && it.hasModelBlob() }

    if (shard == null) {
      logger.warning("No model shard found for release $modelReleaseName on $dataProviderName")
      return null
    }

    return ResolvedShardInfo(
      modelBlobPath = shard.modelBlob.modelBlobPath,
      memoizationEnabled = shard.memoizedVidAssignmentEnabled,
    )
  }

  /**
   * Creates one Phase-2 VidLabeler WorkItem for [vidLabelingJobName], covering all bundled
   * [modelLineNames]. The TEE resolves the job's `RawImpressionUploadFile`s (the bin-packed batch)
   * from the metadata API, so they are not duplicated onto the params.
   *
   * Idempotency uses resource-name uniqueness (a deterministic [workItemId] derived from the job
   * name), not an AIP-155 `request_id` — `CreateWorkItemRequest` has no `request_id` field. A retry
   * therefore returns `ALREADY_EXISTS` (handled below) rather than the cached response.
   */
  private suspend fun createWorkItem(
    uploadName: String,
    modelLineNames: List<String>,
    modelBlobPathByLine: Map<String, String>,
    resolvedModelLines: Map<String, ModelLine>,
    vidLabelingJobName: String,
  ) {
    // Resolve per-line config OUTSIDE the proto builder: inside `vidLabelerParams { }` the
    // receiver
    // shadows `modelLineConfigs` / `modelBlobPaths` with its own (empty) builder maps.
    val lineConfigs: Map<String, VidLabelerParams.ModelLineConfig> =
      modelLineNames.associateWith { modelLineName ->
        val modelLineConfig =
          requireNotNull(modelLineConfigs[modelLineName]) {
            "No ModelLineConfig found for model line: $modelLineName"
          }
        val resolvedModelLine =
          requireNotNull(resolvedModelLines[modelLineName]) {
            "No resolved ModelLine for model line: $modelLineName"
          }
        VidLabelerParamsKt.modelLineConfig {
          labelerInputFieldMapping.addAll(modelLineConfig.labelerInputFieldMappingList)
          eventTemplateFieldMapping.putAll(modelLineConfig.eventTemplateFieldMappingMap)
          // Per-impression entity-key columns (Phase-2 reads them per row). Not copied by
          // convertModelLineConfigs' output alone — this rebuild would drop them
          // otherwise.
          requiredEntityKeyFieldMapping.putAll(modelLineConfig.requiredEntityKeyFieldMappingMap)
          optionalEntityKeyFieldMapping.putAll(
            modelLineConfig.optionalEntityKeyFieldMappingMap,
          )
          // Phase-2 requires the event-template descriptor to build the labeled output;
          // carry it
          // (and its type) from the config onto every non-memoized WorkItem's
          // ModelLineConfig.
          eventTemplateDescriptorBlobUri = modelLineConfig.eventTemplateDescriptorBlobUri
          eventTemplateType = modelLineConfig.eventTemplateType
          // Phase-2 resolves each assigned VID's population attributes from this spec,
          // and rejects
          // a WorkItem without it. Like the fields above, it is dropped unless copied
          // explicitly.
          populationSpecBlobUri = modelLineConfig.populationSpecBlobUri
          eventTemplateVersion =
            ModelLineEventTemplateVersions.resolve(
              resolvedModelLine,
              modelLineConfig.eventTemplateVersion.takeUnless { it == 0 },
            )
          // The active window lets the TEE drop out-of-window impressions before
          // labeling.
          activeStartTime = resolvedModelLine.activeStartTime
          if (resolvedModelLine.hasActiveEndTime()) {
            activeEndTime = resolvedModelLine.activeEndTime
          }
        }
      }

    // Start from the shared template (data provider, storage params, vid-repo connection, and
    // the
    // model-storage project) via `copy { }` so any field later added to the template
    // automatically
    // flows onto non-memoized WorkItems too; only the per-WorkItem fields are set below.
    val params =
      vidLabelerParamsTemplate.copy {
        modelLineConfigs.putAll(lineConfigs)
        for (modelLineName in modelLineNames) {
          modelBlobPaths[modelLineName] =
            requireNotNull(modelBlobPathByLine[modelLineName]) {
              "No model blob path for model line: $modelLineName"
            }
      }
      // The bundled model lines this WorkItem labels. `override_model_lines` is reserved for
      // the
        // operator-header override and is left unset here.
        modelLines += modelLineNames
        rawImpressionUpload = uploadName
        vidLabelingJob = vidLabelingJobName
      }

    val workItemId = WorkItemIds.forVidLabeler(vidLabelingJobName)
    val request = createWorkItemRequest {
      this.workItemId = workItemId
      workItem = workItem {
        queue = queueName
        workItemParams =
          workItemParams {
              appParams = params.pack()
              traceContext.putAll(traceContextProvider())
            }
            .pack()
      }
    }
    try {
      rpcThrottlers.controlPlane.onReady { workItemsStub.createWorkItem(request) }
    } catch (e: StatusException) {
      if (e.status.code == Status.Code.ALREADY_EXISTS) {
        // A concurrent dispatch already created this WorkItem; the deterministic ID makes
        // this a
        // no-op. Safe to ignore.
        logger.info("WorkItem $workItemId already exists; skipping (concurrent dispatch)")
        recordDispatchEvent(
          "work_item",
          XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
          VidLabelingTraceAttributes.VID_LABELING_JOB_NAME to vidLabelingJobName,
          XmmTraceAttributes.OUTCOME to "already_exists",
        )
        return
      }
      recordDispatchFailure(
        "work_item",
        e,
        XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
        VidLabelingTraceAttributes.VID_LABELING_JOB_NAME to vidLabelingJobName,
      )
      throw e
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      recordDispatchFailure(
        "work_item",
        e,
        XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
        VidLabelingTraceAttributes.VID_LABELING_JOB_NAME to vidLabelingJobName,
      )
      throw e
    }
    logger.info("Created WorkItem $workItemId for job $vidLabelingJobName")
    recordDispatchEvent(
      "work_item",
      XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
      VidLabelingTraceAttributes.VID_LABELING_JOB_NAME to vidLabelingJobName,
      XmmTraceAttributes.OUTCOME to "created",
    )
  }

  private suspend fun markLabeling(modelLineName: String, etag: String): Boolean {
    try {
      rpcThrottlers.metadataWrite.onReady {
        rawImpressionUploadModelLineStub.markRawImpressionUploadModelLineLabeling(
          markRawImpressionUploadModelLineLabelingRequest {
            name = modelLineName
            this.etag = etag
            requestId = RequestIds.forMarkRawImpressionUploadModelLineLabeling(modelLineName)
          }
        )
      }
      recordDispatchEvent(
        "transition",
        VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
        XmmTraceAttributes.OUTCOME to "labeling",
      )
    } catch (e: StatusException) {
      if (isConcurrentClaimLoss(e)) {
        logger.info(
          "Skipping LABELING for $modelLineName: ${e.status.code} (claimed by a concurrent " +
            "dispatch)"
        )
        recordDispatchEvent(
          "transition",
          VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
          XmmTraceAttributes.OUTCOME to "superseded",
        )
        return false
      }
      recordDispatchFailure(
        "transition",
        e,
        VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
      )
      throw e
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      recordDispatchFailure(
        "transition",
        e,
        VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
      )
      throw e
    }
    return true
  }

  /** Retries the phase claim when child completion changed only the parent etag. */
  private suspend fun markPoolAssigning(modelLineName: String, initialEtag: String): Boolean {
    var etag = initialEtag
    while (true) {
      try {
        rpcThrottlers.metadataWrite.onReady {
          rawImpressionUploadModelLineStub.markRawImpressionUploadModelLinePoolAssigning(
            markRawImpressionUploadModelLinePoolAssigningRequest {
              name = modelLineName
              this.etag = etag
              requestId = RequestIds.forMarkRawImpressionUploadModelLinePoolAssigning(modelLineName)
            }
          )
        }
        recordDispatchEvent(
          "transition",
          VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
          XmmTraceAttributes.OUTCOME to "pool_assigning",
        )
        return true
      } catch (e: StatusException) {
        if (e.status.code == Status.Code.FAILED_PRECONDITION) {
          logger.info(
            "Skipping POOL_ASSIGNING for $modelLineName: another upload owns the model line"
          )
          recordDispatchEvent(
            "transition",
            VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
            XmmTraceAttributes.OUTCOME to "superseded",
          )
          return false
        }
        if (e.status.code != Status.Code.ABORTED) {
          recordDispatchFailure(
            "transition",
            e,
            VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
          )
          throw e
        }

        val current =
          try {
            rpcThrottlers.metadataRead.onReady {
              rawImpressionUploadModelLineStub.getRawImpressionUploadModelLine(
                getRawImpressionUploadModelLineRequest { name = modelLineName }
              )
            }
          } catch (readError: CancellationException) {
            throw readError
          } catch (readError: Exception) {
            recordDispatchFailure(
              "transition",
              readError,
              VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
            )
            throw readError
          }
        if (current.state != RawImpressionUploadModelLine.State.CREATED) {
          logger.info(
            "Skipping POOL_ASSIGNING for $modelLineName: a concurrent update changed its state to " +
              current.state
          )
          recordDispatchEvent(
            "transition",
            VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NAME to modelLineName,
            XmmTraceAttributes.OUTCOME to "superseded",
          )
          return false
        }
        etag = current.etag
      }
    }
  }

  /** Fetches the `ModelLine` to read its active window and event-template version. */
  private suspend fun getModelLine(modelLineName: String): ModelLine =
    rpcThrottlers.kingdom.onReady {
      modelLinesStub.getModelLine(getModelLineRequest { name = modelLineName })
    }

  /**
   * Pre-creates one `PoolAssignmentJob` per shard for ([uploadName], [modelLineName]) via
   * `BatchCreatePoolAssignmentJobs`, chunked to [POOL_ASSIGNMENT_JOB_BATCH_SIZE] (the server's
   * batch limit).
   *
   * Idempotency is by AIP-155 `request_id` (deterministic per shard), so a redelivered batch
   * returns the existing rows for shards already created and creates the rest — no `ALREADY_EXISTS`
   * to ack.
   *
   * @return a map from shard index to the server-assigned `PoolAssignmentJob` resource name, used
   *   to stamp `SubpoolAssignerParams.pool_assignment_job` on each shard's WorkItem.
   */
  private suspend fun createPoolAssignmentJobs(
    uploadName: String,
    modelLineName: String,
  ): Map<Int, String> {
    val jobsByShard = mutableMapOf<Int, String>()
    for (shardChunk in (0 until numberOfShards).chunked(POOL_ASSIGNMENT_JOB_BATCH_SIZE)) {
      val request = batchCreatePoolAssignmentJobsRequest {
        parent = uploadName
        for (shardIndex in shardChunk) {
          requests += createPoolAssignmentJobRequest {
            parent = uploadName
            poolAssignmentJob = poolAssignmentJob {
              cmmsModelLine = modelLineName
              this.shardIndex = shardIndex
            }
            requestId = RequestIds.forPoolAssignmentJob(uploadName, modelLineName, shardIndex)
          }
        }
      }
      val response =
        try {
          rpcThrottlers.metadataWrite.onReady {
            poolAssignmentJobStub.batchCreatePoolAssignmentJobs(request)
          }
        } catch (e: CancellationException) {
          throw e
        } catch (e: Exception) {
          for (shardIndex in shardChunk) {
            recordDispatchFailure(
              "job",
              e,
              shardIndex,
              VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME to uploadName,
              VidLabelingTraceAttributes.MODEL_LINE_NAME to modelLineName,
            )
          }
          throw e
        }
      for (job in response.poolAssignmentJobsList) {
        jobsByShard[job.shardIndex] = job.name
        recordDispatchEvent(
          "job",
          VidLabelingTraceAttributes.POOL_ASSIGNMENT_JOB_NAME to job.name,
          XmmTraceAttributes.OUTCOME to "resolved",
        )
      }
    }
    return jobsByShard
  }

  /**
   * Creates one Phase-0 SubpoolAssigner `WorkItem` on the [poolAssignerQueueName] queue for a
   * single shard, packing a [SubpoolAssignerParams] that references the shard's pre-created
   * [poolAssignmentJob].
   *
   * Idempotent on a deterministic [workItemId]: a retry returns `ALREADY_EXISTS` (handled below)
   * rather than publishing a duplicate, exactly like [createWorkItem].
   */
  private suspend fun createSubpoolAssignerWorkItem(
    uploadName: String,
    modelLineName: String,
    modelBlobPath: String,
    resolvedModelLine: ModelLine,
    modelLineConfig: VidLabelerParams.ModelLineConfig,
    poolAssignmentJob: String,
    shardIndex: Int,
    allowedPriorSnapshotUploads: List<String>,
  ) {
    // Start from the shared template (data provider, storage params, TLS connection) and fill
    // in
    // the per-shard fields. `copy` carries every template field, so a field added to the
    // template
    // later is propagated automatically.
    val params =
      subpoolAssignerParamsTemplate.copy {
        rawImpressionUpload = uploadName
        modelLine = modelLineName
        this.modelBlobPath = modelBlobPath
        activeStartTime = resolvedModelLine.activeStartTime
        if (resolvedModelLine.hasActiveEndTime()) {
          activeEndTime = resolvedModelLine.activeEndTime
        }
        this.shardIndex = shardIndex
        totalShards = numberOfShards
        labelerInputFieldMapping.addAll(modelLineConfig.labelerInputFieldMappingList)
        eventTemplateFieldMapping.putAll(modelLineConfig.eventTemplateFieldMappingMap)
        // Pass-through so the Phase-1 last-out can stamp the event-template descriptor (which
        // Phase-2 requires) onto the memoized VidLabeler ModelLineConfig.
        eventTemplateDescriptorBlobUri = modelLineConfig.eventTemplateDescriptorBlobUri
        eventTemplateType = modelLineConfig.eventTemplateType
        // Pass-through for the same reason: Phase-2 resolves each assigned VID's population
        // attributes from this spec and rejects a WorkItem without it.
        populationSpecBlobUri = modelLineConfig.populationSpecBlobUri
        eventTemplateVersion =
          ModelLineEventTemplateVersions.resolve(
            resolvedModelLine,
            modelLineConfig.eventTemplateVersion.takeUnless { it == 0 },
        )
      // Pass-through so the Phase-1 last-out can stamp the per-impression entity-key columns
      // on
        // the memoized VidLabeler ModelLineConfig.
        requiredEntityKeyFieldMapping.putAll(modelLineConfig.requiredEntityKeyFieldMappingMap)
        optionalEntityKeyFieldMapping.putAll(modelLineConfig.optionalEntityKeyFieldMappingMap)
        this.poolAssignmentJob = poolAssignmentJob
        allowedPriorSnapshotRawImpressionUploads.addAll(allowedPriorSnapshotUploads)
      }

    val workItemId = WorkItemIds.forSubpoolAssigner(uploadName, modelLineName, shardIndex)
    val request = createWorkItemRequest {
      this.workItemId = workItemId
      workItem = workItem {
        queue = poolAssignerQueueName
        workItemParams =
          workItemParams {
              appParams = params.pack()
              traceContext.putAll(traceContextProvider())
            }
            .pack()
      }
    }
    try {
      rpcThrottlers.controlPlane.onReady { workItemsStub.createWorkItem(request) }
    } catch (e: StatusException) {
      if (e.status.code == Status.Code.ALREADY_EXISTS) {
        // A concurrent dispatch already created this WorkItem; the deterministic ID makes
        // this a
        // no-op. Safe to ignore.
        logger.info("WorkItem $workItemId already exists; skipping (concurrent dispatch)")
        recordDispatchEvent(
          "work_item",
          XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
          VidLabelingTraceAttributes.POOL_ASSIGNMENT_JOB_NAME to poolAssignmentJob,
          XmmTraceAttributes.OUTCOME to "already_exists",
        )
        return
      }
      recordDispatchFailure(
        "work_item",
        e,
        XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
        VidLabelingTraceAttributes.POOL_ASSIGNMENT_JOB_NAME to poolAssignmentJob,
      )
      throw e
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      recordDispatchFailure(
        "work_item",
        e,
        XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
        VidLabelingTraceAttributes.POOL_ASSIGNMENT_JOB_NAME to poolAssignmentJob,
      )
      throw e
    }
    logger.info(
      "Created SubpoolAssigner WorkItem $workItemId for model line $modelLineName shard $shardIndex"
    )
    recordDispatchEvent(
      "work_item",
      XmmTraceAttributes.WORK_ITEM_NAME to "workItems/$workItemId",
      VidLabelingTraceAttributes.POOL_ASSIGNMENT_JOB_NAME to poolAssignmentJob,
      XmmTraceAttributes.OUTCOME to "created",
    )
  }

  private fun dispatchAttributes(uploadName: String, phase: String): Attributes =
    Attributes.builder()
      .put(VidLabelingTraceAttributes.DATA_PROVIDER_NAME, dataProviderName)
      .put(VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME, uploadName)
      .put(VidLabelingTraceAttributes.PIPELINE_PHASE, phase)
      .put(XmmTraceAttributes.LIFECYCLE_STAGE, "dispatch")
      .put(XmmTraceAttributes.OUTCOME, "started")
      .build()

  private fun recordDispatched(uploadName: String, phase: String, modelLineName: String? = null) {
    Span.current().setAttribute(XmmTraceAttributes.OUTCOME, "succeeded")
    VidLabelingTraceLogging.log(
      logger,
      "edpa.vid_labeling.dispatched",
      VidLabelingTraceAttributes.DATA_PROVIDER_NAME_STRING to dataProviderName,
      VidLabelingTraceAttributes.RAW_IMPRESSION_UPLOAD_NAME_STRING to uploadName,
      VidLabelingTraceAttributes.MODEL_LINE_NAME_STRING to modelLineName,
      VidLabelingTraceAttributes.PIPELINE_PHASE_STRING to phase,
      XmmTraceAttributes.LIFECYCLE_STAGE_STRING to "dispatch",
      XmmTraceAttributes.OUTCOME_STRING to "succeeded",
    )
  }

  private fun recordDispatchEvent(
    event: String,
    vararg attributes: Pair<io.opentelemetry.api.common.AttributeKey<String>, String>,
  ) {
    val builder = Attributes.builder()
    for ((key, value) in attributes) {
      builder.put(key, value)
    }
    Span.current().addEvent("edpa.vid_labeling.dispatch.$event", builder.build())
    VidLabelingTraceLogging.log(
      logger,
      "edpa.vid_labeling.dispatch.$event",
      VidLabelingTraceAttributes.DATA_PROVIDER_NAME_STRING to dataProviderName,
      XmmTraceAttributes.LIFECYCLE_STAGE_STRING to "dispatch",
      *attributes.map { (key, value) -> key.key to value }.toTypedArray(),
    )
  }

  private fun recordDispatchFailure(
    event: String,
    error: Throwable,
    vararg attributes: Pair<io.opentelemetry.api.common.AttributeKey<String>, String>,
  ) {
    recordDispatchFailure(event, error, null, *attributes)
  }

  private fun recordDispatchFailure(
    event: String,
    error: Throwable,
    shardIndex: Int?,
    vararg attributes: Pair<io.opentelemetry.api.common.AttributeKey<String>, String>,
  ) {
    val failureAttributes = attributes.toMutableList()
    failureAttributes += XmmTraceAttributes.OUTCOME to "failed"
    failureAttributes += XmmTraceAttributes.ERROR_TYPE to XmmTraceAttributes.errorType(error)
    XmmTraceAttributes.errorCode(error)?.let {
      failureAttributes += XmmTraceAttributes.ERROR_CODE to it
    }
    val builder = Attributes.builder()
    for ((key, value) in failureAttributes) {
      builder.put(key, value)
    }
    shardIndex?.let { builder.put(VidLabelingTraceAttributes.SHARD_INDEX, it.toLong()) }
    Span.current().addEvent("edpa.vid_labeling.dispatch.$event", builder.build())
    VidLabelingTraceLogging.log(
      logger,
      Level.WARNING,
      "edpa.vid_labeling.dispatch.$event",
      VidLabelingTraceAttributes.DATA_PROVIDER_NAME_STRING to dataProviderName,
      VidLabelingTraceAttributes.SHARD_INDEX_STRING to shardIndex?.toString(),
      XmmTraceAttributes.LIFECYCLE_STAGE_STRING to "dispatch",
      *failureAttributes.map { (key, value) -> key.key to value }.toTypedArray(),
    )
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)

    /** Maximum `CreatePoolAssignmentJobRequest`s per `BatchCreatePoolAssignmentJobs` call. */
    private const val POOL_ASSIGNMENT_JOB_BATCH_SIZE = 50

    /** Maximum `CreateVidLabelingJobRequest`s per `BatchCreateVidLabelingJobs` call. */
    private const val DEFAULT_MAX_JOBS_PER_BATCH_CREATE = 50

    /** Phase 0-2 states that always block a second upload for the same model line. */
    private val PROCESSING_STATES: Set<RawImpressionUploadModelLine.State> =
      setOf(
        RawImpressionUploadModelLine.State.POOL_ASSIGNING,
        RawImpressionUploadModelLine.State.RANKING,
        RawImpressionUploadModelLine.State.LABELING,
      )

    /**
     * Whether [e] indicates this caller lost a concurrent dispatch race for a model line.
     *
     * `ABORTED` is the etag CAS failure (another caller claimed the line first);
     * `FAILED_PRECONDITION` means the line already advanced out of the expected state. Both mean
     * "someone else already did this transition," so the caller should skip rather than fail.
     *
     * TODO(world-federation-of-advertisers/cross-media-measurement#4018): Once #4018 adds
     *   `MarkRequestId` to `RawImpressionUploadModelLine`, switch these transitions to AIP-155
     *   request-id idempotency so a redelivered `Mark*` returns the prior response instead of
     *   relying on this etag-CAS swallow.
     */
    private fun isConcurrentClaimLoss(e: StatusException): Boolean {
      val code: Status.Code = e.status.code
      return code == Status.Code.ABORTED || code == Status.Code.FAILED_PRECONDITION
    }
  }
}
