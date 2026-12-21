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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.cloud.spanner.Options
import com.google.protobuf.ByteString
import com.google.protobuf.kotlin.toByteString
import com.google.protobuf.util.Timestamps
import io.grpc.Status
import java.security.MessageDigest
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.UploadHealingOperationResult
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.approveRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.assignRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.completeRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.completeUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.deleteVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.finalizeUploadHealingOperationManifests
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findLatestUploadByDoneBlobUri
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findUploadHealingOperationByMutationRequestId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findUploadHealingStep
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getActiveImpressionDeletionId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadModelLineByResourceIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.markRawImpressionUploadCorrectionCandidateManualInterventionRequired
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readDispatchableRawImpressionUploadIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readProcessingDeferredRawImpressionUploadIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRankIndexBlobs
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRawImpressionUploadCorrectionCandidates
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRawImpressionUploadModelLines
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRawImpressionUploads
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readUploadHealingOperations
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readUploadHealingSteps
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.recordUploadHealingOperationMutation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.reopenRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.replaceUploadHealingOperationPlan
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.touchUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.transferVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.unassignRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadModelLineState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadProcessingDeferred
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateUploadHealingOperationState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateUploadHealingStep
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateVidLabelingEvictionFenceState
import org.wfanet.measurement.edpaggregator.service.internal.Errors
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.edpaggregator.AdvanceUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.AdvanceUploadHealingStepRequest
import org.wfanet.measurement.internal.edpaggregator.ApproveUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.FinalizeUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.GetUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.GetUploadHealingStepRequest
import org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadCorrectionCandidatesRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsPageTokenKt
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequest
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsResponse
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingStepsRequest
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingStepsResponse
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineFailureReason
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineRecoveryAction
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.ReconcileUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.RetryUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperation
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.UploadHealingStep
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingOperationsPageToken
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingOperationsResponse
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingStepsPageToken
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingStepsResponse

/** Spanner-backed persistence for resumable VID-labeling upload healing. */
class SpannerUploadHealingOperationService(
  private val databaseClient: AsyncDatabaseClient,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : UploadHealingOperationServiceCoroutineImplBase(coroutineContext) {

  override suspend fun reconcileUploadHealingOperation(
    request: ReconcileUploadHealingOperationRequest
  ): UploadHealingOperation {
    val operation = normalizeOperation(request)
    validatePlan(operation)
    require(
      operation.state ==
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED ||
        operation.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
    ) {
      "a reconciled plan must require approval or attention"
    }
    val requestFingerprint = request.fingerprint()
    databaseClient
      .readWriteTransaction(Options.tag("action=reconcileUploadHealingOperation"))
      .run { txn ->
        val existing =
          txn.findUploadHealingOperation(
            request.dataProviderResourceId,
            request.uploadHealingOperationId,
          )
        if (existing == null) {
          txn.requireHealingPlanningAllowed(request.dataProviderResourceId)
          require(request.etag.isEmpty()) { "etag must be empty when creating a plan" }
          validatePlanPayload(operation)
          syncCandidateAssignments(txn, null, operation)
          txn.insertUploadHealingOperation(operation, request.requestId)
          return@run
        }
        if (existing.reconcileRequestId == request.requestId) {
          if (hasSamePlan(existing.uploadHealingOperation, operation)) return@run
          throw requestIdAlreadyUsed()
        }
        val mutationIndex = existing.mutationRequestIds.indexOf(request.requestId)
        if (mutationIndex >= 0) {
          if (
            existing.mutationRequestFingerprints.getOrNull(mutationIndex) == requestFingerprint &&
              hasSamePlan(existing.uploadHealingOperation, operation)
          ) {
            return@run
          }
          throw requestIdAlreadyUsed()
        }
        txn.requireHealingPlanningAllowed(request.dataProviderResourceId)
        precondition(
          existing.uploadHealingOperation.state ==
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED ||
            existing.uploadHealingOperation.state ==
              UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION &&
              existing.uploadHealingOperation.resumeState ==
                UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
        ) {
          "only a pre-approval plan can be reconciled"
        }
        requireNotBlank(request.etag, "etag")
        if (existing.uploadHealingOperation.etag != request.etag) {
          throw Status.ABORTED.withDescription("upload_healing_operation etag mismatch")
            .asRuntimeException()
        }
        validatePlanPayload(operation)
        if (hasSamePlan(existing.uploadHealingOperation, operation)) {
          txn.recordUploadHealingOperationMutation(
            existing.uploadHealingOperation,
            existing.mutationRequestIds + request.requestId,
            existing.mutationRequestFingerprints + listOf(requestFingerprint),
          )
          return@run
        }
        syncCandidateAssignments(txn, existing.uploadHealingOperation, operation)
        txn.replaceUploadHealingOperationPlan(
          operation,
          existing.mutationRequestIds + request.requestId,
          existing.mutationRequestFingerprints + listOf(requestFingerprint),
        )
      }
    return getOperation(request.dataProviderResourceId, request.uploadHealingOperationId)
  }

  override suspend fun getUploadHealingOperation(
    request: GetUploadHealingOperationRequest
  ): UploadHealingOperation {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireNotBlank(request.uploadHealingOperationId, "upload_healing_operation_id")
    return getOperation(
      request.dataProviderResourceId,
      request.uploadHealingOperationId,
      excludeSteps = true,
    )
  }

  override suspend fun listUploadHealingOperations(
    request: ListUploadHealingOperationsRequest
  ): ListUploadHealingOperationsResponse {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    require(request.pageSize >= 0) { "page_size must be non-negative" }
    request.filter.stateInList.forEach { state ->
      require(
        state != UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED &&
          state != UploadHealingOperation.State.UNRECOGNIZED
      ) {
        "filter.state_in contains an unspecified state"
      }
    }
    val normalizedFilter =
      ListUploadHealingOperationsRequestKt.filter {
        stateIn += request.filter.stateInList.distinct()
      }
    val pageSize = request.pageSize.pageSize(MAX_OPERATION_PAGE_SIZE)
    val after =
      if (request.hasPageToken()) {
        require(request.pageToken.dataProviderResourceId == request.dataProviderResourceId) {
          "page_token does not belong to data_provider_resource_id"
        }
        require(request.pageToken.filter == normalizedFilter) { "page_token does not match filter" }
        request.pageToken.after
      } else {
        null
      }
    databaseClient.readOnlyTransaction().use { txn ->
      val operations =
        txn
          .readUploadHealingOperations(
            request.dataProviderResourceId,
            normalizedFilter,
            pageSize + 1,
            after,
          )
          .map { it.uploadHealingOperation }
          .toList()
      return listUploadHealingOperationsResponse {
        uploadHealingOperations += operations.take(pageSize)
        if (operations.size > pageSize) {
          val last = operations[pageSize - 1]
          nextPageToken = listUploadHealingOperationsPageToken {
            dataProviderResourceId = request.dataProviderResourceId
            filter = normalizedFilter
            this.after =
              ListUploadHealingOperationsPageTokenKt.after {
                createTime = last.createTime
                uploadHealingOperationId = last.uploadHealingOperationId
              }
          }
        }
      }
    }
  }

  override suspend fun advanceUploadHealingOperation(
    request: AdvanceUploadHealingOperationRequest
  ): UploadHealingOperation {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireUuid(request.uploadHealingOperationId, "upload_healing_operation_id")
    requireNotBlank(request.etag, "etag")
    requireUuid(request.requestId, "request_id")
    require(
      request.state != UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED &&
        request.state != UploadHealingOperation.State.UNRECOGNIZED
    ) {
      "state is required"
    }
    val requestFingerprint = request.fingerprint()
    databaseClient.readWriteTransaction(Options.tag("action=advanceUploadHealingOperation")).run {
      txn ->
      val existingByRequestId =
        txn.findUploadHealingOperationByMutationRequestId(
          request.dataProviderResourceId,
          request.requestId,
        )
      if (existingByRequestId != null) {
        if (
          isIdempotentMutation(
            existingByRequestId,
            request.uploadHealingOperationId,
            request.requestId,
            requestFingerprint,
          )
        ) {
          return@run
        }
        throw requestIdAlreadyUsed()
      }
      val result =
        txn.findUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
        ) ?: throw notFound(request.uploadHealingOperationId)
      val operation = result.uploadHealingOperation
      if (operation.etag != request.etag) {
        throw Status.ABORTED.withDescription("upload_healing_operation etag mismatch")
          .asRuntimeException()
      }
      if (operation.state == request.state) {
        txn.recordUploadHealingOperationMutation(
          operation,
          result.mutationRequestIds + request.requestId,
          result.mutationRequestFingerprints + listOf(requestFingerprint),
        )
        return@run
      }
      if (
        request.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
      ) {
        reopenSupersededPlan(txn, operation)
        txn.updateUploadHealingOperationState(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
          request.state,
          mutationRequestIds = result.mutationRequestIds + request.requestId,
          mutationRequestFingerprints =
            result.mutationRequestFingerprints + listOf(requestFingerprint),
        )
        return@run
      }
      requireNoSupersededPlanCandidates(txn, operation)
      precondition(request.state in allowedOperationStates(operation)) {
        "cannot advance upload-healing operation from ${operation.state} to ${request.state}"
      }
      if (
        operation.state == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED &&
          request.state == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
      ) {
        if (txn.getActiveImpressionDeletionId(request.dataProviderResourceId) != null) {
          // The controller retries ABORTED without moving the plan to NEEDS_ATTENTION.
          throw Errors.impressionDeletionInProgress(Status.ABORTED)
        }
        val fence = txn.getVidLabelingEvictionFence(request.dataProviderResourceId)
        precondition(
          fence?.state ==
            VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING &&
            (fence.evictionOperationId == operation.uploadHealingOperationId ||
              fence.evictionOperationId in operation.rawImpressionUploadCorrectionCandidateIdsList)
        ) {
          "the approval-pending fence is not owned by this legacy correction plan"
        }
        txn.readDispatchableRawImpressionUploadIds(request.dataProviderResourceId).collect {
          rawImpressionUploadId ->
          txn.updateRawImpressionUploadProcessingDeferred(
            request.dataProviderResourceId,
            rawImpressionUploadId,
            true,
          )
        }
        txn.transferVidLabelingEvictionFence(
          request.dataProviderResourceId,
          operation.uploadHealingOperationId,
          VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING,
        )
      }
      if (
        operation.state ==
          UploadHealingOperation.State
            .UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING &&
          request.state == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE
      ) {
        val fence = txn.getVidLabelingEvictionFence(request.dataProviderResourceId)
        precondition(
          fence == null ||
            (fence.state ==
              VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING &&
              fence.evictionOperationId != operation.uploadHealingOperationId &&
              fence.evictionOperationId !in operation.rawImpressionUploadCorrectionCandidateIdsList)
        ) {
          "availability handoff cannot complete while the DataProvider is fenced"
        }
        txn.completeUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
          result.mutationRequestIds + request.requestId,
          result.mutationRequestFingerprints + listOf(requestFingerprint),
        )
        completePlanCandidates(txn, operation)
        val hasPendingCandidate =
          txn
            .readRawImpressionUploadCorrectionCandidates(
              operation.dataProviderResourceId,
              ListRawImpressionUploadCorrectionCandidatesRequestKt.filter {
                stateIn += RawImpressionUploadCorrectionCandidate.State.STATE_PENDING
              },
              limit = 1,
            )
            .firstOrNull() != null
        val otherOperationFilter =
          ListUploadHealingOperationsRequest.Filter.newBuilder()
            .addAllStateIn(HEALING_DISPATCH_GATE_STATES)
            .build()
        val hasOtherOperation =
          txn
            .readUploadHealingOperations(
              operation.dataProviderResourceId,
              otherOperationFilter,
              limit = 2,
            )
            .firstOrNull {
              it.uploadHealingOperation.uploadHealingOperationId !=
                operation.uploadHealingOperationId
            } != null
        if (fence == null && !hasPendingCandidate && !hasOtherOperation) {
          clearProcessingDeferrals(txn, operation.dataProviderResourceId)
        }
        return@run
      }
      val resumeState =
        if (
          request.state ==
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
        ) {
          markPlanCandidatesNeedAttention(txn, operation)
          operation.state
        } else {
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
        }
      txn.updateUploadHealingOperationState(
        request.dataProviderResourceId,
        request.uploadHealingOperationId,
        request.state,
        resumeState,
        result.mutationRequestIds + request.requestId,
        result.mutationRequestFingerprints + listOf(requestFingerprint),
      )
    }
    return getOperation(request.dataProviderResourceId, request.uploadHealingOperationId)
  }

  override suspend fun getUploadHealingStep(
    request: GetUploadHealingStepRequest
  ): UploadHealingStep {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireNotBlank(request.uploadHealingOperationId, "upload_healing_operation_id")
    require(request.uploadHealingStepId > 0) { "upload_healing_step_id must be positive" }
    return databaseClient.readOnlyTransaction().use { txn ->
      txn.findUploadHealingStep(
        request.dataProviderResourceId,
        request.uploadHealingOperationId,
        request.uploadHealingStepId,
      )
        ?: throw Status.NOT_FOUND.withDescription("Upload healing step not found")
          .asRuntimeException()
    }
  }

  override suspend fun listUploadHealingSteps(
    request: ListUploadHealingStepsRequest
  ): ListUploadHealingStepsResponse {
    val provider = request.dataProviderResourceId
    val operationId = request.uploadHealingOperationId
    requireNotBlank(provider, "data_provider_resource_id")
    requireNotBlank(operationId, "upload_healing_operation_id")
    require(request.pageSize >= 0) { "page_size must be non-negative" }
    val pageSize = request.pageSize.pageSize(MAX_STEP_PAGE_SIZE)
    val after = if (request.hasPageToken()) request.pageToken else null
    if (after != null) {
      require(
        after.dataProviderResourceId == provider &&
          after.uploadHealingOperationId == operationId &&
          after.operationEtag.isNotEmpty() &&
          after.uploadHealingStepId > 0 &&
          after.sequenceNumber >= 0
      ) {
        "invalid page_token for this operation"
      }
    }
    return databaseClient.readOnlyTransaction().use { txn ->
      val operation =
        txn
          .findUploadHealingOperation(provider, operationId, excludeSteps = true)
          ?.uploadHealingOperation ?: throw notFound(operationId)
      if (after != null && after.operationEtag != operation.etag) {
        throw Status.ABORTED.withDescription(
            "upload_healing_operation changed; restart the listing"
          )
          .asRuntimeException()
      }
      val steps = txn.readUploadHealingSteps(provider, operationId, pageSize + 1, after).toList()
      listUploadHealingStepsResponse {
        uploadHealingSteps += steps.take(pageSize)
        if (steps.size > pageSize) {
          val last = steps[pageSize - 1]
          nextPageToken = listUploadHealingStepsPageToken {
            dataProviderResourceId = provider
            uploadHealingOperationId = operationId
            operationEtag = operation.etag
            sequenceNumber = last.sequenceNumber
            uploadHealingStepId = last.uploadHealingStepId
          }
        }
      }
    }
  }

  override suspend fun approveUploadHealingOperation(
    request: ApproveUploadHealingOperationRequest
  ): UploadHealingOperation {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireUuid(request.uploadHealingOperationId, "upload_healing_operation_id")
    requireNotBlank(request.etag, "etag")
    requireUuid(request.requestId, "request_id")
    require(request.candidateDecisionsCount > 0) { "candidate_decisions is required" }
    val decisions =
      request.candidateDecisionsList.associate { candidateDecision ->
        requireNotBlank(
          candidateDecision.rawImpressionUploadCorrectionCandidateId,
          "candidate_decisions.raw_impression_upload_correction_candidate_id",
        )
        require(
          candidateDecision.decision ==
            RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE ||
            candidateDecision.decision ==
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
        ) {
          "candidate_decisions.decision is required"
        }
        candidateDecision.rawImpressionUploadCorrectionCandidateId to candidateDecision.decision
      }
    require(decisions.size == request.candidateDecisionsCount) {
      "candidate_decisions must identify unique candidates"
    }
    val requestFingerprint = request.fingerprint()
    databaseClient.readWriteTransaction(Options.tag("action=approveUploadHealingOperation")).run {
      txn ->
      val existingByRequestId =
        txn.findUploadHealingOperationByMutationRequestId(
          request.dataProviderResourceId,
          request.requestId,
        )
      if (existingByRequestId != null) {
        if (
          isIdempotentMutation(
            existingByRequestId,
            request.uploadHealingOperationId,
            request.requestId,
            requestFingerprint,
          )
        ) {
          return@run
        }
        throw requestIdAlreadyUsed()
      }
      val result =
        txn.findUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
        ) ?: throw notFound(request.uploadHealingOperationId)
      val operation = result.uploadHealingOperation
      precondition(
        operation.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
      ) {
        "only a plan awaiting approval can be approved"
      }
      if (operation.etag != request.etag) {
        throw Status.ABORTED.withDescription("upload_healing_operation etag mismatch")
          .asRuntimeException()
      }
      if (txn.getActiveImpressionDeletionId(request.dataProviderResourceId) != null) {
        throw Errors.impressionDeletionInProgress(Status.FAILED_PRECONDITION)
      }
      val unassignedCandidate =
        txn
          .readRawImpressionUploadCorrectionCandidates(
            request.dataProviderResourceId,
            ListRawImpressionUploadCorrectionCandidatesRequestKt.filter {
              stateIn += RawImpressionUploadCorrectionCandidate.State.STATE_PENDING
            },
            limit = 1,
          )
          .firstOrNull()
      precondition(unassignedCandidate == null) {
        "pending correction candidates must be added to the plan before approval"
      }
      precondition(
        decisions.keys == operation.rawImpressionUploadCorrectionCandidateIdsList.toSet()
      ) {
        "candidate_decisions must contain every plan candidate exactly once"
      }
      val approvedPlan = finalizeDecisionPlan(operation, decisions)
      validateDecisionPlan(approvedPlan, decisions)
      val candidates = readPlanCandidates(txn, operation)
      precondition(
        candidates.all {
          it.uploadHealingOperationId == operation.uploadHealingOperationId &&
            it.state == RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED &&
            it.decision == RawImpressionUploadCorrectionCandidate.Decision.DECISION_UNSPECIFIED
        }
      ) {
        "every correction candidate must still belong to the draft plan"
      }
      for (candidate in candidates) {
        txn.approveRawImpressionUploadCorrectionCandidate(
          candidate,
          decisions.getValue(candidate.rawImpressionUploadCorrectionCandidateId),
        )
      }
      assignPlanModelLinesToOperation(txn, approvedPlan)
      val dispatchableUploadIds =
        txn.readDispatchableRawImpressionUploadIds(request.dataProviderResourceId).toList()
      for (rawImpressionUploadId in dispatchableUploadIds) {
        txn.updateRawImpressionUploadProcessingDeferred(
          request.dataProviderResourceId,
          rawImpressionUploadId,
          true,
        )
      }
      val fence = txn.getVidLabelingEvictionFence(request.dataProviderResourceId)
      if (fence == null) {
        // Corrections detected during deletion are queued without a fence. The transaction above
        // defers dispatchable work before claiming the draining fence for that plan.
        txn.insertVidLabelingEvictionFence(
          request.dataProviderResourceId,
          operation.uploadHealingOperationId,
          UUID.randomUUID().toString(),
          VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING,
        )
      } else {
        precondition(
          fence.state ==
            VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING &&
            (fence.evictionOperationId == operation.uploadHealingOperationId ||
              fence.evictionOperationId in operation.rawImpressionUploadCorrectionCandidateIdsList)
        ) {
          "the approval-pending fence is not owned by this correction plan"
        }
        txn.transferVidLabelingEvictionFence(
          request.dataProviderResourceId,
          operation.uploadHealingOperationId,
          VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING,
        )
      }
      txn.replaceUploadHealingOperationPlan(
        approvedPlan,
        result.mutationRequestIds + request.requestId,
        result.mutationRequestFingerprints + listOf(requestFingerprint),
      )
    }
    return getOperation(request.dataProviderResourceId, request.uploadHealingOperationId)
  }

  /** Atomically makes every planned source row aware of the fence installed by approval. */
  private suspend fun assignPlanModelLinesToOperation(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ) {
    val sourceRows =
      operation.stepsList
        .map { it.sourceRawImpressionUploadResourceId to it.rawImpressionUploadModelLineResourceId }
        .distinct()
    for ((uploadId, modelLineId) in sourceRows) {
      val result =
        txn.getRawImpressionUploadModelLineByResourceIds(
          operation.dataProviderResourceId,
          uploadId,
          modelLineId,
        ) ?: continue
      txn.updateRawImpressionUploadModelLineState(
        operation.dataProviderResourceId,
        result.rawImpressionUploadId,
        result.rawImpressionUploadModelLineId,
        result.rawImpressionUploadModelLine.state,
      ) {
        set("EvictionOperationId").to(operation.uploadHealingOperationId)
      }
    }
  }

  override suspend fun finalizeUploadHealingOperation(
    request: FinalizeUploadHealingOperationRequest
  ): UploadHealingOperation {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireUuid(request.uploadHealingOperationId, "upload_healing_operation_id")
    requireNotBlank(request.etag, "etag")
    requireUuid(request.requestId, "request_id")
    require(request.stepManifestsCount > 0) { "step_manifests is required" }
    val manifestsByStepId =
      request.stepManifestsList.associate { stepManifest ->
        require(stepManifest.uploadHealingStepId > 0L) {
          "step_manifests.upload_healing_step_id must be positive"
        }
        require(stepManifest.hasLabeledOutputManifest()) {
          "step_manifests.labeled_output_manifest is required"
        }
        stepManifest.uploadHealingStepId to stepManifest.labeledOutputManifest
      }
    require(manifestsByStepId.size == request.stepManifestsCount) {
      "step_manifests must identify unique steps"
    }
    val requestFingerprint = request.fingerprint()
    databaseClient.readWriteTransaction(Options.tag("action=finalizeUploadHealingOperation")).run {
      txn ->
      val existingByRequestId =
        txn.findUploadHealingOperationByMutationRequestId(
          request.dataProviderResourceId,
          request.requestId,
        )
      if (existingByRequestId != null) {
        if (
          isIdempotentMutation(
            existingByRequestId,
            request.uploadHealingOperationId,
            request.requestId,
            requestFingerprint,
          )
        ) {
          return@run
        }
        throw requestIdAlreadyUsed()
      }
      manifestsByStepId.values.forEach(::validateManifestSize)
      val result =
        txn.findUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
        ) ?: throw notFound(request.uploadHealingOperationId)
      val operation = result.uploadHealingOperation
      precondition(
        operation.state == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
      ) {
        "only a draining operation can finalize output manifests"
      }
      if (operation.etag != request.etag) {
        throw Status.ABORTED.withDescription("upload_healing_operation etag mismatch")
          .asRuntimeException()
      }
      requireNoSupersededPlanCandidates(txn, operation)
      val fence = txn.getVidLabelingEvictionFence(request.dataProviderResourceId)
      precondition(
        fence?.evictionOperationId == request.uploadHealingOperationId &&
          fence.state == VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
      ) {
        "the operation does not own an EVICTING fence"
      }
      validateFinalizedManifests(operation, manifestsByStepId)
      txn.finalizeUploadHealingOperationManifests(
        operation.copy { planFormatVersion = CURRENT_PLAN_FORMAT_VERSION },
        manifestsByStepId,
        result.mutationRequestIds + request.requestId,
        result.mutationRequestFingerprints + listOf(requestFingerprint),
      )
    }
    return getOperation(request.dataProviderResourceId, request.uploadHealingOperationId)
  }

  override suspend fun retryUploadHealingOperation(
    request: RetryUploadHealingOperationRequest
  ): UploadHealingOperation {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireUuid(request.uploadHealingOperationId, "upload_healing_operation_id")
    requireNotBlank(request.etag, "etag")
    requireUuid(request.requestId, "request_id")
    val requestFingerprint = request.fingerprint()
    databaseClient.readWriteTransaction(Options.tag("action=retryUploadHealingOperation")).run { txn
      ->
      val existingByRequestId =
        txn.findUploadHealingOperationByMutationRequestId(
          request.dataProviderResourceId,
          request.requestId,
        )
      if (existingByRequestId != null) {
        if (
          isIdempotentMutation(
            existingByRequestId,
            request.uploadHealingOperationId,
            request.requestId,
            requestFingerprint,
          )
        ) {
          return@run
        }
        throw requestIdAlreadyUsed()
      }
      val result =
        txn.findUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
        ) ?: throw notFound(request.uploadHealingOperationId)
      val operation = result.uploadHealingOperation
      precondition(
        operation.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
      ) {
        "only an operation needing attention can be retried"
      }
      precondition(
        operation.resumeState !=
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
      ) {
        "the operation requires replanning instead of retry"
      }
      if (operation.etag != request.etag) {
        throw Status.ABORTED.withDescription("upload_healing_operation etag mismatch")
          .asRuntimeException()
      }
      restorePlanCandidateState(txn, operation, operation.resumeState)
      txn.updateUploadHealingOperationState(
        request.dataProviderResourceId,
        request.uploadHealingOperationId,
        operation.resumeState,
        mutationRequestIds = result.mutationRequestIds + request.requestId,
        mutationRequestFingerprints =
          result.mutationRequestFingerprints + listOf(requestFingerprint),
      )
    }
    return getOperation(request.dataProviderResourceId, request.uploadHealingOperationId)
  }

  override suspend fun advanceUploadHealingStep(
    request: AdvanceUploadHealingStepRequest
  ): UploadHealingStep {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireNotBlank(request.uploadHealingOperationId, "upload_healing_operation_id")
    require(request.uploadHealingStepId > 0L) { "upload_healing_step_id must be positive" }
    requireNotBlank(request.etag, "etag")
    requireUuid(request.requestId, "request_id")
    require(
      request.action != AdvanceUploadHealingStepRequest.Action.ACTION_UNSPECIFIED &&
        request.action != AdvanceUploadHealingStepRequest.Action.UNRECOGNIZED
    ) {
      "action is required"
    }
    when (request.action) {
      AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION -> {
        require(request.replacementRawImpressionUploadResourceId.isEmpty()) {
          "replacement_raw_impression_upload_resource_id must be empty for CONFIRM_EVICTION"
        }
        require(request.recoveryDoneBlobGeneration == 0L) {
          "recovery_done_blob_generation must be zero for CONFIRM_EVICTION"
        }
      }
      AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY -> {
        require(request.replacementRawImpressionUploadResourceId.isEmpty()) {
          "replacement_raw_impression_upload_resource_id must be empty for RECORD_RECOVERY"
        }
        require(request.recoveryDoneBlobGeneration > 0L) {
          "recovery_done_blob_generation must be positive for RECORD_RECOVERY"
        }
      }
      AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT -> {
        require(request.replacementRawImpressionUploadResourceId.isNotEmpty()) {
          "replacement_raw_impression_upload_resource_id is required for CONFIRM_REPLACEMENT"
        }
        require(request.recoveryDoneBlobGeneration == 0L) {
          "recovery_done_blob_generation must be zero for CONFIRM_REPLACEMENT"
        }
      }
      AdvanceUploadHealingStepRequest.Action.ACTION_UNSPECIFIED,
      AdvanceUploadHealingStepRequest.Action.UNRECOGNIZED -> error("action was validated")
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=advanceUploadHealingStep"))
    transactionRunner.run { txn ->
      val result =
        txn.findUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
        ) ?: throw notFound(request.uploadHealingOperationId)
      val operation = result.uploadHealingOperation
      requireNoSupersededPlanCandidates(txn, operation)
      val current =
        operation.stepsList.firstOrNull { it.uploadHealingStepId == request.uploadHealingStepId }
          ?: throw Status.NOT_FOUND.withDescription(
              "UploadHealingStep ${request.uploadHealingStepId} not found"
            )
            .asRuntimeException()
      if (isIdempotentReplay(current, request)) {
        return@run
      }
      precondition(
        operation.state in
          setOf(
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
          )
      ) {
        "upload-healing steps cannot advance while the operation is ${operation.state}"
      }
      precondition(
        operation.outputManifestState ==
          UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
      ) {
        "upload-healing steps cannot advance with provisional output manifests"
      }
      if (current.etag != request.etag) {
        throw Status.ABORTED.withDescription("upload_healing_step etag mismatch")
          .asRuntimeException()
      }
      val nextState =
        when (request.action) {
          AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION -> {
            precondition(
              current.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION
            ) {
              "eviction can only be confirmed from PENDING_EVICTION"
            }
            validateEviction(txn, request, current)
            if (current.recoveryTarget) {
              UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT
            } else {
              UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE
            }
          }
          AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY -> {
            precondition(
              current.state ==
                UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT
            ) {
              "recovery can only start from WAITING_FOR_REPLACEMENT"
            }
            validateRecoveryStart(operation, current, request)
            UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_RECOVERY_STARTED
          }
          AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT -> {
            precondition(
              current.state ==
                UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT ||
                current.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_RECOVERY_STARTED
            ) {
              "replacement can only be confirmed while waiting for recovery"
            }
            validateReplacement(txn, operation, current, request)
            UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE
          }
          AdvanceUploadHealingStepRequest.Action.ACTION_UNSPECIFIED,
          AdvanceUploadHealingStepRequest.Action.UNRECOGNIZED -> error("action was validated")
        }
      txn.updateUploadHealingStep(
        request.dataProviderResourceId,
        request.uploadHealingOperationId,
        request.uploadHealingStepId,
        current.state,
        nextState,
        request.replacementRawImpressionUploadResourceId,
        request.recoveryDoneBlobGeneration,
        request.requestId,
      )
      if (
        nextState == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE &&
          operation.stepsList.all {
            it.uploadHealingStepId == request.uploadHealingStepId ||
              it.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE
          }
      ) {
        txn.updateUploadHealingOperationState(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING,
        )
        releasePlanFenceForAvailabilityHandoff(txn, operation)
      } else {
        txn.touchUploadHealingOperation(
          request.dataProviderResourceId,
          request.uploadHealingOperationId,
        )
      }
    }
    return getOperation(request.dataProviderResourceId, request.uploadHealingOperationId)
      .stepsList
      .single { it.uploadHealingStepId == request.uploadHealingStepId }
  }

  private suspend fun getOperation(
    dataProviderResourceId: String,
    operationId: String,
    excludeSteps: Boolean = false,
  ): UploadHealingOperation =
    databaseClient.readOnlyTransaction().use { readContext ->
      readContext
        .findUploadHealingOperation(dataProviderResourceId, operationId, excludeSteps)
        ?.uploadHealingOperation ?: throw notFound(operationId)
    }

  private fun normalizeOperation(
    request: ReconcileUploadHealingOperationRequest
  ): UploadHealingOperation {
    requireNotBlank(request.dataProviderResourceId, "data_provider_resource_id")
    requireUuid(request.uploadHealingOperationId, "upload_healing_operation_id")
    requireUuid(request.requestId, "request_id")
    require(request.hasUploadHealingOperation()) { "upload_healing_operation is required" }
    return request.uploadHealingOperation.copy {
      dataProviderResourceId = request.dataProviderResourceId
      uploadHealingOperationId = request.uploadHealingOperationId
      if (planFormatVersion == 0) {
        planFormatVersion = LEGACY_PLAN_FORMAT_VERSION
        outputManifestState =
          UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
      }
    }
  }

  private fun validatePlan(operation: UploadHealingOperation) {
    val allowedStates =
      setOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
      )
    require(operation.state in allowedStates) {
      "upload_healing_operation.state is not valid for a new plan"
    }
    require(operation.reason.isNotBlank()) { "upload_healing_operation.reason is required" }
    require(operation.planFormatVersion in SUPPORTED_PLAN_FORMAT_VERSIONS) {
      "upload_healing_operation.plan_format_version is unsupported"
    }
    if (operation.planFormatVersion == CURRENT_PLAN_FORMAT_VERSION) {
      require(
        operation.outputManifestState ==
          UploadHealingOperation.OutputManifestState
            .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_PROVISIONAL
      ) {
        "a new correction plan must have provisional output manifests"
      }
    } else {
      require(
        operation.outputManifestState ==
          UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
      ) {
        "a legacy plan must have finalized output manifests"
      }
    }
    require(operation.labeledImpressionsBlobPrefix.isNotBlank()) {
      "upload_healing_operation.labeled_impressions_blob_prefix is required"
    }
    require(
      operation.resumeState ==
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
    ) {
      "upload_healing_operation.resume_state is output-only"
    }
    require(
      operation.stepsList.isNotEmpty() ||
        operation.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
    ) {
      "upload_healing_operation.steps is required"
    }
    require(
      operation.rawImpressionUploadCorrectionCandidateIdsList.distinct().size ==
        operation.rawImpressionUploadCorrectionCandidateIdsCount
    ) {
      "upload_healing_operation.raw_impression_upload_correction_candidate_ids must be unique"
    }
    if (
      operation.state ==
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED ||
        operation.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
    ) {
      require(operation.rawImpressionUploadCorrectionCandidateIdsCount > 0) {
        "upload_healing_operation.raw_impression_upload_correction_candidate_ids is required"
      }
    }
    if (
      operation.state ==
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
    ) {
      val candidateIdsOwnedBySteps =
        operation.stepsList
          .map { it.rawImpressionUploadCorrectionCandidateId }
          .filterTo(mutableSetOf()) { it.isNotEmpty() }
      require(
        candidateIdsOwnedBySteps == operation.rawImpressionUploadCorrectionCandidateIdsList.toSet()
      ) {
        "every correction candidate must own at least one healing step"
      }
    }
    require(
      operation.stepsList.map { it.uploadHealingStepId }.distinct().size == operation.stepsCount
    ) {
      "upload_healing_operation.steps must have unique IDs"
    }
    require(operation.stepsList.map { it.sequenceNumber }.distinct().size == operation.stepsCount) {
      "upload_healing_operation.steps must have unique sequence numbers"
    }
    for (step in operation.stepsList) {
      require(step.uploadHealingStepId > 0L) { "upload healing step IDs must be positive" }
      require(step.sequenceNumber >= 0L) { "step sequence numbers must be non-negative" }
      require(step.sourceRawImpressionUploadResourceId.isNotBlank()) {
        "step source_raw_impression_upload_resource_id is required"
      }
      require(step.rawImpressionUploadModelLineResourceId.isNotBlank()) {
        "step raw_impression_upload_model_line_resource_id is required"
      }
      require(step.cmmsModelLine.isNotBlank()) { "step cmms_model_line is required" }
      require(
        step.recoveryAction !=
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_UNSPECIFIED
      ) {
        "step recovery_action is required"
      }
      require(
        step.rawImpressionUploadCorrectionCandidateId.isEmpty() ||
          step.rawImpressionUploadCorrectionCandidateId in
            operation.rawImpressionUploadCorrectionCandidateIdsList
      ) {
        "step correction candidate must belong to the operation"
      }
      require(step.hasLabeledOutputManifest()) { "step labeled_output_manifest is required" }
      require(step.labeledOutputManifest.blobsCount > 0) {
        "step labeled_output_manifest.blobs is required"
      }
      require(
        step.labeledOutputManifest.blobsList.map { it.blobUri }.distinct().size ==
          step.labeledOutputManifest.blobsCount
      ) {
        "step labeled_output_manifest.blobs must have unique blob URIs"
      }
      for (blob in step.labeledOutputManifest.blobsList) {
        require(blob.blobUri.isNotBlank()) {
          "step labeled_output_manifest.blobs.blob_uri is required"
        }
        require(!blob.hasGeneration() || blob.generation > 0L) {
          "step labeled_output_manifest.blobs.generation must be positive"
        }
        if (operation.planFormatVersion == CURRENT_PLAN_FORMAT_VERSION) {
          require(!blob.hasGeneration()) {
            "a provisional manifest cannot contain output generations"
          }
        }
      }
    }
    validateSharedOutputVersions(
      operation.stepsList.associate { it.uploadHealingStepId to it.labeledOutputManifest }
    )
  }

  private fun validateFinalizedManifests(
    operation: UploadHealingOperation,
    manifestsByStepId:
      Map<Long, org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifest>,
  ) {
    precondition(
      manifestsByStepId.keys == operation.stepsList.map { it.uploadHealingStepId }.toSet()
    ) {
      "step_manifests must contain every approved step exactly once"
    }
    if (operation.planFormatVersion == CURRENT_PLAN_FORMAT_VERSION) {
      precondition(
        operation.outputManifestState ==
          UploadHealingOperation.OutputManifestState
            .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_PROVISIONAL
      ) {
        "the operation does not have provisional output manifests"
      }
    }
    val selectionsByApprovedUri = mutableMapOf<String, Triple<String, Boolean, Long>>()
    for (step in operation.stepsList) {
      val finalized = manifestsByStepId.getValue(step.uploadHealingStepId)
      val approvedUris = step.labeledOutputManifest.blobsList.map { it.blobUri }
      val finalizedUris = finalized.blobsList.map { it.blobUri }
      precondition(
        finalizedUris.isNotEmpty() &&
          finalizedUris.size == approvedUris.size &&
          finalizedUris.zip(approvedUris).all { (selected, approved) ->
            if (approved.endsWith(".metadata.binpb")) {
              selected == approved
            } else {
              LabeledImpressionsBlobKeys.matchesInputUri(selected, approved)
            }
          }
      ) {
        "finalized output URIs do not match the approved scope for step ${step.uploadHealingStepId}"
      }
      precondition(finalizedUris.distinct().size == finalizedUris.size) {
        "finalized output URIs must be unique within each step"
      }
      for ((blob, approvedUri) in finalized.blobsList.zip(approvedUris)) {
        val selection = Triple(blob.blobUri, blob.hasGeneration(), blob.generation)
        val previous = selectionsByApprovedUri.putIfAbsent(approvedUri, selection)
        precondition(previous == null || previous == selection) {
          "shared labeled output $approvedUri has mixed selections or versions"
        }
        precondition(blob.blobUri.isNotBlank() && (!blob.hasGeneration() || blob.generation > 0L)) {
          "finalized output versions must have valid URIs and generations"
        }
      }
    }
    try {
      validateSharedOutputVersions(manifestsByStepId)
    } catch (e: IllegalArgumentException) {
      throw Status.FAILED_PRECONDITION.withDescription(e.message).withCause(e).asRuntimeException()
    }
  }

  private fun validateSharedOutputVersions(
    manifestsByStepId:
      Map<Long, org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifest>
  ) {
    val versionsByUri = mutableMapOf<String, Pair<Boolean, Long>>()
    for (manifest in manifestsByStepId.values) {
      for (blob in manifest.blobsList) {
        val version = blob.hasGeneration() to blob.generation
        val previous = versionsByUri.putIfAbsent(blob.blobUri, version)
        require(previous == null || previous == version) {
          "shared labeled output ${blob.blobUri} has mixed versions"
        }
      }
    }
  }

  private fun hasSamePlan(
    existing: UploadHealingOperation,
    requested: UploadHealingOperation,
  ): Boolean {
    if (
      existing.reason != requested.reason ||
        existing.planFormatVersion != requested.planFormatVersion ||
        existing.outputManifestState != requested.outputManifestState ||
        existing.labeledImpressionsBlobPrefix != requested.labeledImpressionsBlobPrefix ||
        existing.state != requested.state ||
        existing.resumeState != requested.resumeState ||
        existing.rawImpressionUploadCorrectionCandidateIdsList !=
          requested.rawImpressionUploadCorrectionCandidateIdsList ||
        existing.stepsCount != requested.stepsCount
    ) {
      return false
    }
    return existing.stepsList.zip(requested.stepsList).all { (left, right) ->
      left.uploadHealingStepId == right.uploadHealingStepId &&
        left.sequenceNumber == right.sequenceNumber &&
        left.sourceRawImpressionUploadResourceId == right.sourceRawImpressionUploadResourceId &&
        left.rawImpressionUploadModelLineResourceId ==
          right.rawImpressionUploadModelLineResourceId &&
        left.cmmsModelLine == right.cmmsModelLine &&
        left.memoized == right.memoized &&
        left.recoveryAction == right.recoveryAction &&
        left.recoveryPredecessorRawImpressionUploadResourceId ==
          right.recoveryPredecessorRawImpressionUploadResourceId &&
        left.recoveryTarget == right.recoveryTarget &&
        left.rawImpressionUploadCorrectionCandidateId ==
          right.rawImpressionUploadCorrectionCandidateId &&
        left.labeledOutputManifest == right.labeledOutputManifest
    }
  }

  private suspend fun syncCandidateAssignments(
    txn: AsyncDatabaseClient.TransactionContext,
    previousOperation: UploadHealingOperation?,
    operation: UploadHealingOperation,
  ) {
    val previousCandidateIds =
      previousOperation?.rawImpressionUploadCorrectionCandidateIdsList.orEmpty()
    val previousCandidateState = previousOperation?.let { candidateState(it.state) }
    val nextCandidateIds = operation.rawImpressionUploadCorrectionCandidateIdsList.toSet()
    for (candidateId in previousCandidateIds.filter { it !in nextCandidateIds }) {
      val candidate =
        txn
          .findRawImpressionUploadCorrectionCandidate(operation.dataProviderResourceId, candidateId)
          ?.rawImpressionUploadCorrectionCandidate ?: throw candidateNotFound(candidateId)
      if (
        candidate.uploadHealingOperationId == operation.uploadHealingOperationId &&
          candidate.state == RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED
      ) {
        continue
      }
      precondition(
        candidate.uploadHealingOperationId == operation.uploadHealingOperationId &&
          candidate.state == previousCandidateState
      ) {
        "correction candidate $candidateId is not assigned to this mutable plan"
      }
      txn.unassignRawImpressionUploadCorrectionCandidate(candidate)
    }
    val candidateState = candidateState(operation.state)
    for (candidateId in nextCandidateIds) {
      val candidate =
        txn
          .findRawImpressionUploadCorrectionCandidate(operation.dataProviderResourceId, candidateId)
          ?.rawImpressionUploadCorrectionCandidate ?: throw candidateNotFound(candidateId)
      precondition(
        candidate.state == RawImpressionUploadCorrectionCandidate.State.STATE_PENDING ||
          (candidate.uploadHealingOperationId == operation.uploadHealingOperationId &&
            (candidate.state == candidateState || candidate.state == previousCandidateState))
      ) {
        "correction candidate $candidateId is already assigned or no longer pending"
      }
      if (
        candidate.state != candidateState ||
          candidate.uploadHealingOperationId != operation.uploadHealingOperationId
      ) {
        if (
          candidateState ==
            RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED
        ) {
          txn.markRawImpressionUploadCorrectionCandidateManualInterventionRequired(
            candidate,
            operation.uploadHealingOperationId,
          )
        } else {
          txn.assignRawImpressionUploadCorrectionCandidate(
            candidate,
            operation.uploadHealingOperationId,
          )
        }
      }
    }
  }

  private fun candidateState(
    operationState: UploadHealingOperation.State
  ): RawImpressionUploadCorrectionCandidate.State =
    if (
      operationState == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
    ) {
      RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED
    } else {
      RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED
    }

  private suspend fun readPlanCandidates(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ): List<RawImpressionUploadCorrectionCandidate> {
    precondition(operation.rawImpressionUploadCorrectionCandidateIdsCount > 0) {
      "an approval requires correction candidates"
    }
    return operation.rawImpressionUploadCorrectionCandidateIdsList.map { candidateId ->
      txn
        .findRawImpressionUploadCorrectionCandidate(operation.dataProviderResourceId, candidateId)
        ?.rawImpressionUploadCorrectionCandidate ?: throw candidateNotFound(candidateId)
    }
  }

  private suspend fun requireNoSupersededPlanCandidates(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ) {
    if (operation.rawImpressionUploadCorrectionCandidateIdsCount == 0) return
    if (operation.state in POST_FINALIZATION_STATES) return
    precondition(
      readPlanCandidates(txn, operation).none {
        it.state == RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED
      }
    ) {
      "the healing plan contains a superseded correction candidate"
    }
  }

  private suspend fun markPlanCandidatesNeedAttention(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ) {
    for (candidateId in operation.rawImpressionUploadCorrectionCandidateIdsList) {
      val candidate =
        txn
          .findRawImpressionUploadCorrectionCandidate(operation.dataProviderResourceId, candidateId)
          ?.rawImpressionUploadCorrectionCandidate ?: throw candidateNotFound(candidateId)
      precondition(candidate.uploadHealingOperationId == operation.uploadHealingOperationId) {
        "correction candidate $candidateId no longer belongs to this plan"
      }
      if (candidate.state == RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED) {
        continue
      }
      txn.markRawImpressionUploadCorrectionCandidateManualInterventionRequired(
        candidate,
        operation.uploadHealingOperationId,
      )
    }
  }

  private suspend fun completePlanCandidates(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ) {
    for (candidateId in operation.rawImpressionUploadCorrectionCandidateIdsList) {
      val candidate =
        txn
          .findRawImpressionUploadCorrectionCandidate(operation.dataProviderResourceId, candidateId)
          ?.rawImpressionUploadCorrectionCandidate ?: throw candidateNotFound(candidateId)
      if (candidate.state == RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED) {
        continue
      }
      check(
        candidate.decision ==
          RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE ||
          candidate.decision ==
            RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
      ) {
        "completed plan candidate has no decision"
      }
      if (
        candidate.decision ==
          RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
      ) {
        val upload =
          txn.getRawImpressionUploadByResourceId(
            operation.dataProviderResourceId,
            candidate.rawImpressionUploadResourceId,
          )
        check(
          upload.rawImpressionUpload.state ==
            RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED ||
            upload.rawImpressionUpload.state ==
              RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_REMOVED_WITHOUT_REPLACEMENT
        ) {
          "no-replacement candidate upload is not quarantined"
        }
        if (
          upload.rawImpressionUpload.state ==
            RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED
        ) {
          txn.updateRawImpressionUploadState(
            operation.dataProviderResourceId,
            upload.rawImpressionUploadId,
            RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_REMOVED_WITHOUT_REPLACEMENT,
          )
        }
      }
      txn.completeRawImpressionUploadCorrectionCandidate(candidate)
    }
  }

  private suspend fun releasePlanFenceForAvailabilityHandoff(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ) {
    val fence = txn.getVidLabelingEvictionFence(operation.dataProviderResourceId) ?: return
    precondition(fence.evictionOperationId == operation.uploadHealingOperationId) {
      "another healing operation owns the DataProvider fence"
    }
    txn.deleteVidLabelingEvictionFence(operation.dataProviderResourceId)
  }

  private suspend fun clearProcessingDeferrals(
    txn: AsyncDatabaseClient.TransactionContext,
    dataProviderResourceId: String,
  ) {
    txn.readProcessingDeferredRawImpressionUploadIds(dataProviderResourceId).collect {
      rawImpressionUploadId ->
      txn.updateRawImpressionUploadProcessingDeferred(
        dataProviderResourceId,
        rawImpressionUploadId,
        false,
      )
    }
  }

  private suspend fun restorePlanCandidateState(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
    state: UploadHealingOperation.State,
  ) {
    when (state) {
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING -> {}
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE,
      UploadHealingOperation.State.UNRECOGNIZED -> error("invalid resume state")
    }
    for (candidateId in operation.rawImpressionUploadCorrectionCandidateIdsList) {
      val candidate =
        txn
          .findRawImpressionUploadCorrectionCandidate(operation.dataProviderResourceId, candidateId)
          ?.rawImpressionUploadCorrectionCandidate ?: throw candidateNotFound(candidateId)
      if (candidate.state == RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED) {
        continue
      }
      precondition(
        candidate.uploadHealingOperationId == operation.uploadHealingOperationId &&
          candidate.state ==
            RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED
      ) {
        "correction candidate $candidateId cannot resume with this plan"
      }
      txn.assignRawImpressionUploadCorrectionCandidate(
        candidate,
        operation.uploadHealingOperationId,
      )
    }
  }

  private suspend fun reopenSupersededPlan(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
  ) {
    precondition(
      operation.state in SUPERSEDED_PLAN_REOPEN_STATES ||
        (operation.state ==
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION &&
          operation.resumeState in SUPERSEDED_PLAN_REOPEN_STATES)
    ) {
      "only an approved or active plan can be reopened"
    }
    val candidates = readPlanCandidates(txn, operation)
    precondition(
      candidates.any { it.state == RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED }
    ) {
      "the plan has no superseded correction candidate"
    }
    for (candidate in candidates) {
      if (candidate.state != RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED) {
        txn.reopenRawImpressionUploadCorrectionCandidate(candidate)
      }
    }
    val fence = txn.getVidLabelingEvictionFence(operation.dataProviderResourceId)
    if (fence != null) {
      precondition(fence.evictionOperationId == operation.uploadHealingOperationId) {
        "another healing operation owns the DataProvider fence"
      }
      txn.updateVidLabelingEvictionFenceState(
        operation.dataProviderResourceId,
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING,
        UUID.randomUUID().toString(),
      )
    }
  }

  private fun finalizeDecisionPlan(
    operation: UploadHealingOperation,
    decisions: Map<String, RawImpressionUploadCorrectionCandidate.Decision>,
  ): UploadHealingOperation {
    val noReplacementCandidateIds =
      decisions
        .filterValues {
          it == RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
        }
        .keys
    if (noReplacementCandidateIds.isEmpty()) {
      return operation.copy {
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
      }
    }
    val rewiredSteps = mutableMapOf<Long, UploadHealingStep>()
    for (modelLineSteps in
      operation.stepsList.filter { it.memoized }.groupBy { it.cmmsModelLine }.values) {
      val orderedSteps = modelLineSteps.sortedBy { it.sequenceNumber }
      var predecessor = orderedSteps.first().recoveryPredecessorRawImpressionUploadResourceId
      for (step in orderedSteps) {
        val removed = step.rawImpressionUploadCorrectionCandidateId in noReplacementCandidateIds
        rewiredSteps[step.uploadHealingStepId] =
          step.copy {
            recoveryPredecessorRawImpressionUploadResourceId = predecessor
            if (removed) {
              recoveryAction =
                RawImpressionUploadModelLineRecoveryAction
                  .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT
              recoveryTarget = false
            }
          }
        if (!removed && step.recoveryTarget) {
          predecessor = step.sourceRawImpressionUploadResourceId
        }
      }
    }
    return operation.copy {
      state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
      steps.clear()
      steps +=
        operation.stepsList.map { step ->
          rewiredSteps[step.uploadHealingStepId]
            ?: if (step.rawImpressionUploadCorrectionCandidateId in noReplacementCandidateIds) {
              step.copy {
                recoveryAction =
                  RawImpressionUploadModelLineRecoveryAction
                    .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT
                recoveryPredecessorRawImpressionUploadResourceId = ""
                recoveryTarget = false
              }
            } else {
              step
            }
        }
    }
  }

  private fun validateDecisionPlan(
    operation: UploadHealingOperation,
    decisions: Map<String, RawImpressionUploadCorrectionCandidate.Decision>,
  ) {
    for ((candidateId, decision) in decisions) {
      val noReplacement =
        decision ==
          RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
      val expectedAction =
        if (noReplacement) {
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT
        } else {
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_EDP_CORRECTION
        }
      val ownerSteps =
        operation.stepsList.filter { it.rawImpressionUploadCorrectionCandidateId == candidateId }
      precondition(
        ownerSteps.isNotEmpty() &&
          ownerSteps.all { step ->
            step.recoveryAction == expectedAction && (!noReplacement || !step.recoveryTarget)
          } &&
          (noReplacement || ownerSteps.any { it.recoveryTarget })
      ) {
        "the healing plan does not match the decision for candidate $candidateId"
      }
    }
  }

  private fun allowedOperationStates(
    operation: UploadHealingOperation
  ): Set<UploadHealingOperation.State> =
    when (operation.state) {
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED ->
        setOf(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION)
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED ->
        setOf(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
        )
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING ->
        buildSet {
          add(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION)
          if (
            operation.planFormatVersion == LEGACY_PLAN_FORMAT_VERSION &&
              operation.outputManifestState ==
                UploadHealingOperation.OutputManifestState
                  .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
          ) {
            add(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING)
          }
        }
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING ->
        setOf(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
        )
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING ->
        setOf(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
        )
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING ->
        setOf(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
        )
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING ->
        setOf(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE,
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
        )
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION -> emptySet()
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE -> emptySet()
      UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED,
      UploadHealingOperation.State.UNRECOGNIZED -> error("invalid upload-healing operation state")
    }

  private fun isIdempotentReplay(
    current: UploadHealingStep,
    request: AdvanceUploadHealingStepRequest,
  ): Boolean =
    when (request.action) {
      AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION ->
        current.state != UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION
      AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY ->
        (current.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_RECOVERY_STARTED ||
          current.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE) &&
          current.recoveryDoneBlobGeneration == request.recoveryDoneBlobGeneration
      AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT ->
        current.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE &&
          current.replacementRawImpressionUploadResourceId ==
            request.replacementRawImpressionUploadResourceId
      AdvanceUploadHealingStepRequest.Action.ACTION_UNSPECIFIED,
      AdvanceUploadHealingStepRequest.Action.UNRECOGNIZED -> false
    }

  private suspend fun validateEviction(
    txn: AsyncDatabaseClient.TransactionContext,
    request: AdvanceUploadHealingStepRequest,
    current: UploadHealingStep,
  ) {
    val modelLine =
      txn
        .getRawImpressionUploadModelLineByResourceIds(
          request.dataProviderResourceId,
          current.sourceRawImpressionUploadResourceId,
          current.rawImpressionUploadModelLineResourceId,
        )
        ?.rawImpressionUploadModelLine
        ?: throw Status.FAILED_PRECONDITION.withDescription("evicted model-line row was not found")
          .asRuntimeException()
    precondition(
      modelLine.state ==
        RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED &&
        modelLine.failureReason ==
          RawImpressionUploadModelLineFailureReason
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_EVICTED_OUTPUT &&
        modelLine.evictionOperationId == request.uploadHealingOperationId
    ) {
      "source model line has not been evicted by this healing operation"
    }
    // The eviction fence has already drained synchronization leases and blocks new ones. Any stale
    // WorkItem delivered after the fence is released fails its exact-generation check because the
    // evicted GCS generation no longer exists.
  }

  private fun validateRecoveryStart(
    operation: UploadHealingOperation,
    current: UploadHealingStep,
    request: AdvanceUploadHealingStepRequest,
  ) {
    precondition(
      current.recoveryAction in
        setOf(
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_EDP_CORRECTION,
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY,
        )
    ) {
      "only replacement steps can record a replay"
    }
    precondition(request.recoveryDoneBlobGeneration > 0L) {
      "recovery_done_blob_generation must be positive"
    }
    validatePredecessor(operation, current)
  }

  private suspend fun validateReplacement(
    txn: AsyncDatabaseClient.TransactionContext,
    operation: UploadHealingOperation,
    current: UploadHealingStep,
    request: AdvanceUploadHealingStepRequest,
  ) {
    precondition(request.replacementRawImpressionUploadResourceId.isNotBlank()) {
      "replacement_raw_impression_upload_resource_id is required"
    }
    validatePredecessor(operation, current)

    val source =
      txn
        .getRawImpressionUploadByResourceId(
          request.dataProviderResourceId,
          current.sourceRawImpressionUploadResourceId,
        )
        .rawImpressionUpload
    val replacementResult =
      txn.getRawImpressionUploadByResourceId(
        request.dataProviderResourceId,
        request.replacementRawImpressionUploadResourceId,
      )
    val replacement = replacementResult.rawImpressionUpload
    precondition(replacement.doneBlobUri == source.doneBlobUri) {
      "replacement does not use the source done-object path"
    }
    val latest =
      txn
        .findLatestUploadByDoneBlobUri(request.dataProviderResourceId, source.doneBlobUri)
        ?.rawImpressionUpload
    val exactOperationRecovery =
      replacement.evictionOperationId == operation.uploadHealingOperationId &&
        current.recoveryDoneBlobGeneration > 0L &&
        replacement.doneBlobGeneration == current.recoveryDoneBlobGeneration &&
        operation.state in
          setOf(
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
          )
    val onlyDeferredLaterRevisions =
      if (
        exactOperationRecovery &&
          latest?.rawImpressionUploadResourceId != request.replacementRawImpressionUploadResourceId
      ) {
        txn
          .readRawImpressionUploads(
            request.dataProviderResourceId,
            org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsRequestKt.filter {
              doneBlobUri = source.doneBlobUri
            },
            Int.MAX_VALUE,
          )
          .toList()
          .map { it.rawImpressionUpload }
          .filter {
            it.rawImpressionUploadResourceId != replacement.rawImpressionUploadResourceId &&
              it.doneBlobGeneration != replacement.doneBlobGeneration &&
              Timestamps.compare(
                if (it.hasDoneBlobCreateTime()) it.doneBlobCreateTime else it.createTime,
                if (replacement.hasDoneBlobCreateTime()) replacement.doneBlobCreateTime
                else replacement.createTime,
              ) >= 0
          }
          .all {
            it.processingDeferred &&
              (it.state in
                setOf(
                  RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED,
                  RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED,
                ) ||
                it.state == RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED &&
                  !it.registrationComplete)
          }
      } else {
        false
      }
    precondition(
      latest?.rawImpressionUploadResourceId == request.replacementRawImpressionUploadResourceId ||
        onlyDeferredLaterRevisions
    ) {
      "replacement is not the latest upload revision"
    }
    val inPlaceRecovery =
      replacement.rawImpressionUploadResourceId == current.sourceRawImpressionUploadResourceId &&
        current.recoveryAction ==
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY &&
        current.recoveryDoneBlobGeneration == source.doneBlobGeneration
    precondition(
      inPlaceRecovery ||
        replacesUpload(
          txn,
          request.dataProviderResourceId,
          replacement,
          current.sourceRawImpressionUploadResourceId,
        )
    ) {
      "replacement does not descend from the source upload"
    }
    // Completing the operation releases the fence transactionally. AVAILABILITY_SYNCING is the
    // last safe pre-fence-release state; its WorkItem cannot acquire a lease until this succeeds.
    precondition(
      replacement.registrationComplete &&
        replacement.state in
          setOf(
            RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE,
            RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED,
          )
    ) {
      "replacement upload is not ready for availability synchronization"
    }
    if (
      current.recoveryAction !=
        RawImpressionUploadModelLineRecoveryAction
          .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT
    ) {
      precondition(
        current.recoveryDoneBlobGeneration > 0L &&
          replacement.doneBlobGeneration == current.recoveryDoneBlobGeneration
      ) {
        "replacement does not match the recorded recovery generation"
      }
    }

    val replacementModelLine =
      txn
        .readRawImpressionUploadModelLines(
          request.dataProviderResourceId,
          replacement.rawImpressionUploadResourceId,
          ListRawImpressionUploadModelLinesRequest.Filter.newBuilder()
            .setCmmsModelLine(current.cmmsModelLine)
            .build(),
          limit = 1,
        )
        .firstOrNull()
        ?.rawImpressionUploadModelLine
        ?: throw Status.FAILED_PRECONDITION.withDescription("replacement model line was not found")
          .asRuntimeException()
    precondition(
      replacementModelLine.cmmsModelLine == current.cmmsModelLine &&
        replacementModelLine.state in
          setOf(
            RawImpressionUploadModelLineState
              .RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
            RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED,
          )
    ) {
      "replacement model line is not ready for availability synchronization"
    }
    if (current.memoized) {
      val snapshot =
        txn
          .readRankIndexBlobs(
            request.dataProviderResourceId,
            replacement.rawImpressionUploadResourceId,
            ListRankIndexBlobsRequest.Filter.newBuilder()
              .setBlobType(BlobType.BLOB_TYPE_SNAPSHOT)
              .setCmmsModelLine(current.cmmsModelLine)
              .build(),
            showDeleted = false,
            limit = 1,
          )
          .firstOrNull()
      precondition(snapshot != null) { "replacement has no active memoized snapshot" }
    }
  }

  private fun validatePredecessor(operation: UploadHealingOperation, current: UploadHealingStep) {
    val predecessorId = current.recoveryPredecessorRawImpressionUploadResourceId
    if (predecessorId.isEmpty()) return
    val predecessorSteps =
      operation.stepsList.filter {
        it.sourceRawImpressionUploadResourceId == predecessorId && it.recoveryTarget
      }
    precondition(
      predecessorSteps.isEmpty() ||
        predecessorSteps.all {
          it.state == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE
        }
    ) {
      "the predecessor upload has not completed recovery"
    }
  }

  private suspend fun replacesUpload(
    txn: AsyncDatabaseClient.TransactionContext,
    dataProviderResourceId: String,
    candidate: org.wfanet.measurement.internal.edpaggregator.RawImpressionUpload,
    sourceResourceId: String,
  ): Boolean {
    val visited = mutableSetOf<String>()
    var predecessorId = candidate.replacesRawImpressionUploadResourceId
    while (predecessorId.isNotEmpty() && visited.add(predecessorId)) {
      if (predecessorId == sourceResourceId) return true
      predecessorId =
        txn
          .getRawImpressionUploadByResourceId(dataProviderResourceId, predecessorId)
          .rawImpressionUpload
          .replacesRawImpressionUploadResourceId
    }
    return false
  }

  private suspend fun AsyncDatabaseClient.ReadContext.requireHealingPlanningAllowed(
    provider: String
  ) {
    if (getActiveImpressionDeletionId(provider) != null) {
      throw Errors.impressionDeletionInProgress(Status.ABORTED)
    }
  }

  private fun precondition(condition: Boolean, message: () -> String) {
    if (!condition) {
      throw Status.FAILED_PRECONDITION.withDescription(message()).asRuntimeException()
    }
  }

  private fun requireNotBlank(value: String, field: String) {
    require(value.isNotBlank()) { "$field is required" }
  }

  private fun requireUuid(value: String, field: String) {
    requireNotBlank(value, field)
    try {
      val uuid = UUID.fromString(value)
      require(
        uuid.version() == 4 &&
          uuid.variant() == 2 &&
          uuid.toString().equals(value, ignoreCase = true)
      ) {
        "$field must be a UUID4"
      }
    } catch (e: IllegalArgumentException) {
      throw IllegalArgumentException("$field must be a UUID4", e)
    }
  }

  private fun ApproveUploadHealingOperationRequest.fingerprint(): ByteString =
    MessageDigest.getInstance("SHA-256").digest(toByteArray()).toByteString()

  private fun RetryUploadHealingOperationRequest.fingerprint(): ByteString =
    MessageDigest.getInstance("SHA-256").digest(toByteArray()).toByteString()

  private fun AdvanceUploadHealingOperationRequest.fingerprint(): ByteString =
    MessageDigest.getInstance("SHA-256").digest(toByteArray()).toByteString()

  private fun ReconcileUploadHealingOperationRequest.fingerprint(): ByteString =
    MessageDigest.getInstance("SHA-256")
      .digest(toBuilder().clearEtag().build().toByteArray())
      .toByteString()

  private fun FinalizeUploadHealingOperationRequest.fingerprint(): ByteString =
    MessageDigest.getInstance("SHA-256").digest(toByteArray()).toByteString()

  private fun isIdempotentMutation(
    result: UploadHealingOperationResult,
    uploadHealingOperationId: String,
    requestId: String,
    requestFingerprint: ByteString,
  ): Boolean {
    if (result.uploadHealingOperation.uploadHealingOperationId != uploadHealingOperationId) {
      return false
    }
    val requestIndex = result.mutationRequestIds.indexOf(requestId)
    return requestIndex >= 0 &&
      result.mutationRequestFingerprints.getOrNull(requestIndex) == requestFingerprint
  }

  private fun requestIdAlreadyUsed() =
    Status.ALREADY_EXISTS.withDescription("request_id was already used for another mutation")
      .asRuntimeException()

  private fun Int.pageSize(maximum: Int): Int = if (this == 0) maximum else coerceAtMost(maximum)

  /** Size limits apply to new writes after exact request replays have been handled. */
  private fun validatePlanPayload(operation: UploadHealingOperation) {
    requirePayload(operation.reason.utf8Size() <= MAX_REASON_BYTES) {
      "upload_healing_operation.reason can contain at most $MAX_REASON_BYTES UTF-8 bytes"
    }
    requirePayload(operation.labeledImpressionsBlobPrefix.utf8Size() <= MAX_PREFIX_BYTES) {
      "upload_healing_operation.labeled_impressions_blob_prefix can contain at most $MAX_PREFIX_BYTES UTF-8 bytes"
    }
    requirePayload(
      operation.rawImpressionUploadCorrectionCandidateIdsCount <= MAX_CANDIDATES_PER_OPERATION
    ) {
      "an upload healing operation can contain at most $MAX_CANDIDATES_PER_OPERATION candidates"
    }
    for (step in operation.stepsList) {
      requirePayload(step.cmmsModelLine.utf8Size() <= MAX_CMMS_MODEL_LINE_BYTES) {
        "step cmms_model_line can contain at most $MAX_CMMS_MODEL_LINE_BYTES UTF-8 bytes"
      }
      validateManifestSize(step.labeledOutputManifest)
    }
  }

  private fun validateManifestSize(manifest: LabeledOutputManifest) {
    requirePayload(manifest.blobsCount <= MAX_BLOBS_PER_STEP) {
      "a healing step can contain at most $MAX_BLOBS_PER_STEP manifest entries"
    }
    requirePayload(manifest.blobsList.all { it.blobUri.utf8Size() <= MAX_BLOB_URI_BYTES }) {
      "a healing step manifest URI can contain at most $MAX_BLOB_URI_BYTES UTF-8 bytes"
    }
    // Allow the generation field and growth of the nested message length at finalization.
    val finalSize = manifest.serializedSize + manifest.blobsList.count { !it.hasGeneration() } * 13
    requirePayload(finalSize <= MAX_MANIFEST_BYTES) {
      "a finalized healing step manifest can contain at most $MAX_MANIFEST_BYTES bytes"
    }
  }

  private inline fun requirePayload(condition: Boolean, description: () -> String) {
    if (!condition)
      throw Status.INVALID_ARGUMENT.withDescription(description()).asRuntimeException()
  }

  private fun String.utf8Size(): Int = toByteArray(Charsets.UTF_8).size

  private fun notFound(operationId: String) =
    Status.NOT_FOUND.withDescription("UploadHealingOperation $operationId not found")
      .asRuntimeException()

  private fun candidateNotFound(candidateId: String) =
    Status.NOT_FOUND.withDescription(
        "RawImpressionUploadCorrectionCandidate $candidateId not found"
      )
      .asRuntimeException()

  companion object {
    private const val LEGACY_PLAN_FORMAT_VERSION = 1
    private const val CURRENT_PLAN_FORMAT_VERSION = 2
    private val SUPPORTED_PLAN_FORMAT_VERSIONS =
      setOf(LEGACY_PLAN_FORMAT_VERSION, CURRENT_PLAN_FORMAT_VERSION)
    // Keep in sync with the Spanner constraints in bound-upload-healing-read-payloads.sql.
    private const val MAX_MANIFEST_BYTES = 1024 * 1024
    private const val MAX_CMMS_MODEL_LINE_BYTES = 1024
    private const val MAX_REASON_BYTES = 8192
    private const val MAX_PREFIX_BYTES = 2048
    private const val MAX_CANDIDATES_PER_OPERATION = 512
    private const val MAX_BLOBS_PER_STEP = 4096
    private const val MAX_BLOB_URI_BYTES = 2048

    // Three 1 MiB manifests leave over 900 KiB for resource names, fields and the token.
    // Ten operations with 512 names each (under 460 bytes each) fit under 2.5 MiB.
    private const val MAX_STEP_PAGE_SIZE = 3
    private const val MAX_OPERATION_PAGE_SIZE = 10
    private val HEALING_DISPATCH_GATE_STATES =
      listOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING,
      )
    private val SUPERSEDED_PLAN_REOPEN_STATES =
      setOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
      )
    private val POST_FINALIZATION_STATES =
      setOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING,
      )
  }
}
