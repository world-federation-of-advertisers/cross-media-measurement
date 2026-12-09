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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db

import com.google.cloud.spanner.Key
import com.google.cloud.spanner.KeySet
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import com.google.protobuf.ByteString
import com.google.protobuf.kotlin.toByteString
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.api.ETags
import org.wfanet.measurement.common.singleOrNullIfEmpty
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.gcloud.common.toGcloudByteArray
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifest
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsPageToken
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequest
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingStepsPageToken
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineRecoveryAction
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperation
import org.wfanet.measurement.internal.edpaggregator.UploadHealingStep
import org.wfanet.measurement.internal.edpaggregator.uploadHealingOperation
import org.wfanet.measurement.internal.edpaggregator.uploadHealingStep

data class UploadHealingOperationResult(
  val uploadHealingOperation: UploadHealingOperation,
  val reconcileRequestId: String,
  val mutationRequestIds: List<String>,
  val mutationRequestFingerprints: List<ByteString>,
)

/** Returns whether healing still gates ordinary computation before its unfenced handoff. */
suspend fun AsyncDatabaseClient.ReadContext.hasVidLabelingHealingDispatchGate(
  dataProviderResourceId: String
): Boolean {
  val gateStates =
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
      .map { it.number.toLong() }
  val fenced = getVidLabelingEvictionFence(dataProviderResourceId) != null
  val query =
    statement(
      """
      SELECT UploadHealingOperationId
      FROM UploadHealingOperation
      WHERE DataProviderResourceId = @dataProviderResourceId
        AND State IN UNNEST(@gateStates)
        AND (
          @fenced OR NOT (
            State = @handoffState
            OR (State = @attentionState AND COALESCE(ResumeState, 0) = @handoffState)
          )
        )
      LIMIT 1
      """
        .trimIndent()
    ) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("gateStates").toInt64Array(gateStates)
      bind("fenced").to(fenced)
      bind("handoffState")
        .to(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
            .number
            .toLong()
        )
      bind("attentionState")
        .to(
          UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION.number
            .toLong()
        )
    }
  return executeQuery(query, Options.tag("action=hasVidLabelingHealingDispatchGate"))
    .firstOrNull() != null
}

/** Returns whether a healing plan has started, even if it has since released its fence. */
suspend fun AsyncDatabaseClient.ReadContext.hasExecutingUploadHealingOperation(
  provider: String
): Boolean {
  val states =
    listOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING,
      )
      .map { it.number.toLong() }
  return executeQuery(
      statement(
        """
        SELECT UploadHealingOperationId
        FROM UploadHealingOperation
        WHERE DataProviderResourceId = @provider
          AND (State IN UNNEST(@states) OR (State = @attention AND ResumeState IN UNNEST(@states)))
        LIMIT 1
        """
          .trimIndent()
      ) {
        bind("provider").to(provider)
        bind("states").toInt64Array(states)
        bind("attention")
          .to(
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION.number
              .toLong()
          )
      },
      Options.tag("action=hasExecutingUploadHealingOperation"),
    )
    .firstOrNull() != null
}

/** Returns whether an unplanned correction still gates ordinary input. */
suspend fun AsyncDatabaseClient.ReadContext.hasPendingVidLabelingCorrection(
  dataProviderResourceId: String
): Boolean =
  executeQuery(
      statement(
        "SELECT RawImpressionUploadCorrectionCandidateId FROM RawImpressionUploadCorrectionCandidate WHERE DataProviderResourceId = @provider AND State = @pending LIMIT 1"
      ) {
        bind("provider").to(dataProviderResourceId)
        bind("pending")
          .to(RawImpressionUploadCorrectionCandidate.State.STATE_PENDING.number.toLong())
      }
    )
    .firstOrNull() != null

/** Reads an upload-healing operation, optionally with its ordered steps. */
suspend fun AsyncDatabaseClient.ReadContext.findUploadHealingOperation(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  excludeSteps: Boolean = false,
): UploadHealingOperationResult? {
  val operationSql =
    """
    SELECT
      DataProviderResourceId,
      UploadHealingOperationId,
      ReconcileRequestId,
      State,
      ResumeState,
      PlanFormatVersion,
      OutputManifestState,
      Reason,
      LabeledImpressionsBlobPrefix,
      RawImpressionUploadCorrectionCandidateIds,
      MutationRequestIds,
      MutationRequestFingerprints,
      CompleteTime,
      CreateTime,
      UpdateTime,
    FROM UploadHealingOperation
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND UploadHealingOperationId = @uploadHealingOperationId
    """
      .trimIndent()
  val operationRow =
    executeQuery(
        statement(operationSql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("uploadHealingOperationId").to(uploadHealingOperationId)
        }
      )
      .singleOrNullIfEmpty() ?: return null

  val stepRows =
    if (excludeSteps) emptyList()
    else readUploadHealingStepRows(dataProviderResourceId, uploadHealingOperationId).toList()
  return buildUploadHealingOperationResult(operationRow, stepRows)
}

/** Finds an upload-healing operation by lifecycle request ID. */
suspend fun AsyncDatabaseClient.ReadContext.findUploadHealingOperationByMutationRequestId(
  dataProviderResourceId: String,
  requestId: String,
): UploadHealingOperationResult? {
  val sql =
    """
    SELECT
      DataProviderResourceId,
      UploadHealingOperationId,
      ReconcileRequestId,
      State,
      ResumeState,
      PlanFormatVersion,
      OutputManifestState,
      Reason,
      LabeledImpressionsBlobPrefix,
      RawImpressionUploadCorrectionCandidateIds,
      MutationRequestIds,
      MutationRequestFingerprints,
      CompleteTime,
      CreateTime,
      UpdateTime,
    FROM UploadHealingOperation
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND @requestId IN UNNEST(MutationRequestIds)
    LIMIT 1
    """
      .trimIndent()
  val operationRow =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("requestId").to(requestId)
        },
        Options.tag("action=findUploadHealingOperationByMutationRequestId"),
      )
      .singleOrNullIfEmpty() ?: return null
  return buildUploadHealingOperationResult(
    operationRow,
    readUploadHealingStepRows(
        dataProviderResourceId,
        operationRow.getString("UploadHealingOperationId"),
      )
      .toList(),
  )
}

/** Reads upload-healing operations in creation order. */
fun AsyncDatabaseClient.ReadContext.readUploadHealingOperations(
  dataProviderResourceId: String,
  filter: ListUploadHealingOperationsRequest.Filter,
  limit: Int,
  after: ListUploadHealingOperationsPageToken.After? = null,
  excludeSteps: Boolean = false,
): Flow<UploadHealingOperationResult> {
  val sql = buildString {
    appendLine(
      """
      SELECT
        DataProviderResourceId,
        UploadHealingOperationId,
        ReconcileRequestId,
        State,
        ResumeState,
        PlanFormatVersion,
        OutputManifestState,
        Reason,
        LabeledImpressionsBlobPrefix,
        RawImpressionUploadCorrectionCandidateIds,
        MutationRequestIds,
        MutationRequestFingerprints,
        CompleteTime,
        CreateTime,
        UpdateTime,
      FROM UploadHealingOperation
      """
        .trimIndent()
    )
    val conjuncts = mutableListOf("DataProviderResourceId = @dataProviderResourceId")
    if (filter.stateInList.isNotEmpty()) {
      conjuncts += "State IN UNNEST(@stateIn)"
    }
    if (after != null) {
      conjuncts +=
        "((CreateTime > @afterCreateTime) OR " +
          "(CreateTime = @afterCreateTime AND UploadHealingOperationId > @afterOperationId))"
    }
    appendLine("WHERE " + conjuncts.joinToString(" AND "))
    appendLine("ORDER BY CreateTime, UploadHealingOperationId")
    appendLine("LIMIT @limit")
  }
  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("limit").to(limit.toLong())
      if (filter.stateInList.isNotEmpty()) {
        bind("stateIn").toInt64Array(filter.stateInList.map { it.number.toLong() })
      }
      if (after != null) {
        bind("afterCreateTime").to(after.createTime.toGcloudTimestamp())
        bind("afterOperationId").to(after.uploadHealingOperationId)
      }
    }
  return executeQuery(query, Options.tag("action=readUploadHealingOperations")).map { row ->
    buildUploadHealingOperationResult(
      row,
      if (excludeSteps) emptyList()
      else
        readUploadHealingStepRows(dataProviderResourceId, row.getString("UploadHealingOperationId"))
          .toList(),
    )
  }
}

suspend fun AsyncDatabaseClient.ReadContext.findUploadHealingStep(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  stepId: Long,
): UploadHealingStep? =
  readUploadHealingStepRows(dataProviderResourceId, uploadHealingOperationId, stepId = stepId)
    .singleOrNullIfEmpty()
    ?.let(::buildUploadHealingStep)

/** Reads a bounded page of steps in the same order as the legacy operation response. */
fun AsyncDatabaseClient.ReadContext.readUploadHealingSteps(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  limit: Int,
  after: ListUploadHealingStepsPageToken?,
): Flow<UploadHealingStep> =
  readUploadHealingStepRows(dataProviderResourceId, uploadHealingOperationId, limit, after)
    .map(::buildUploadHealingStep)

private fun AsyncDatabaseClient.ReadContext.readUploadHealingStepRows(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  limit: Int? = null,
  after: ListUploadHealingStepsPageToken? = null,
  stepId: Long? = null,
): Flow<Struct> {
  val sql = buildString {
    appendLine(
      """
    SELECT
      UploadHealingStepId,
      SequenceNumber,
      SourceRawImpressionUploadResourceId,
      RawImpressionUploadModelLineResourceId,
      CmmsModelLine,
      Memoized,
      RecoveryAction,
      RecoveryPredecessorRawImpressionUploadResourceId,
      RecoveryTarget,
      RawImpressionUploadCorrectionCandidateId,
      LabeledOutputManifest,
      EvictionCompleteTime,
      RecoveryStartTime,
      RecoveryDoneBlobGeneration,
      ReplacementRawImpressionUploadResourceId,
      CompleteTime,
      UpdateTime,
    FROM UploadHealingStep
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND UploadHealingOperationId = @uploadHealingOperationId
    """
        .trimIndent()
    )
    if (after != null) {
      appendLine(
        "AND (SequenceNumber > @sequence OR " +
          "(SequenceNumber = @sequence AND UploadHealingStepId > @stepId))"
      )
    }
    if (stepId != null) appendLine("AND UploadHealingStepId = @stepId")
    appendLine("ORDER BY SequenceNumber, UploadHealingStepId")
    if (limit != null) appendLine("LIMIT @limit")
  }
  return executeQuery(
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("uploadHealingOperationId").to(uploadHealingOperationId)
      if (after != null) {
        bind("sequence").to(after.sequenceNumber)
        bind("stepId").to(after.uploadHealingStepId)
      }
      if (limit != null) bind("limit").to(limit.toLong())
      if (stepId != null) bind("stepId").to(stepId)
    }
  )
}

/** Buffers one operation and all of its steps in the caller's transaction. */
fun AsyncDatabaseClient.TransactionContext.insertUploadHealingOperation(
  operation: UploadHealingOperation,
  reconcileRequestId: String,
) {
  bufferInsertMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(operation.dataProviderResourceId)
    set("UploadHealingOperationId").to(operation.uploadHealingOperationId)
    set("ReconcileRequestId").to(reconcileRequestId)
    set("State")
      .to(
        if (
            operation.state ==
              UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
          ) {
            UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
          } else {
            operation.state
          }
          .number
          .toLong()
      )
    if (
      operation.resumeState !=
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
    ) {
      set("ResumeState").to(operation.resumeState.number.toLong())
    }
    if (operation.planFormatVersion > 0) {
      set("PlanFormatVersion").to(operation.planFormatVersion.toLong())
    }
    if (
      operation.outputManifestState !=
        UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_UNSPECIFIED
    ) {
      set("OutputManifestState").to(operation.outputManifestState.number.toLong())
    }
    set("Reason").to(operation.reason)
    set("LabeledImpressionsBlobPrefix").to(operation.labeledImpressionsBlobPrefix)
    set("RawImpressionUploadCorrectionCandidateIds")
      .toStringArray(operation.rawImpressionUploadCorrectionCandidateIdsList)
    set("MutationRequestIds").toStringArray(emptyList())
    set("MutationRequestFingerprints").toBytesArray(emptyList())
    set("CreateTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
  insertUploadHealingSteps(operation)
}

/** Replaces the mutable fields and steps of a draft upload-healing operation. */
fun AsyncDatabaseClient.TransactionContext.replaceUploadHealingOperationPlan(
  operation: UploadHealingOperation,
  mutationRequestIds: List<String>,
  mutationRequestFingerprints: List<ByteString>,
) {
  bufferUpdateMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(operation.dataProviderResourceId)
    set("UploadHealingOperationId").to(operation.uploadHealingOperationId)
    set("Reason").to(operation.reason)
    set("LabeledImpressionsBlobPrefix").to(operation.labeledImpressionsBlobPrefix)
    set("RawImpressionUploadCorrectionCandidateIds")
      .toStringArray(operation.rawImpressionUploadCorrectionCandidateIdsList)
    set("State").to(operation.state.number.toLong())
    if (
      operation.resumeState ==
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
    ) {
      set("ResumeState").to(null as Long?)
    } else {
      set("ResumeState").to(operation.resumeState.number.toLong())
    }
    if (operation.planFormatVersion > 0) {
      set("PlanFormatVersion").to(operation.planFormatVersion.toLong())
    } else {
      set("PlanFormatVersion").to(null as Long?)
    }
    if (
      operation.outputManifestState ==
        UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_UNSPECIFIED
    ) {
      set("OutputManifestState").to(null as Long?)
    } else {
      set("OutputManifestState").to(operation.outputManifestState.number.toLong())
    }
    set("MutationRequestIds").toStringArray(mutationRequestIds)
    set("MutationRequestFingerprints")
      .toBytesArray(mutationRequestFingerprints.map { it.toGcloudByteArray() })
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
  buffer(
    Mutation.delete(
      "UploadHealingStep",
      KeySet.prefixRange(
        Key.of(operation.dataProviderResourceId, operation.uploadHealingOperationId)
      ),
    )
  )
  insertUploadHealingSteps(operation)
}

/** Finalizes exact output manifests without replacing the approved step graph. */
fun AsyncDatabaseClient.TransactionContext.finalizeUploadHealingOperationManifests(
  operation: UploadHealingOperation,
  manifestsByStepId: Map<Long, LabeledOutputManifest>,
  mutationRequestIds: List<String>,
  mutationRequestFingerprints: List<ByteString>,
) {
  bufferUpdateMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(operation.dataProviderResourceId)
    set("UploadHealingOperationId").to(operation.uploadHealingOperationId)
    set("State")
      .to(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING.number.toLong())
    set("PlanFormatVersion").to(operation.planFormatVersion.toLong())
    set("OutputManifestState")
      .to(
        UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
          .number
          .toLong()
      )
    set("MutationRequestIds").toStringArray(mutationRequestIds)
    set("MutationRequestFingerprints")
      .toBytesArray(mutationRequestFingerprints.map { it.toGcloudByteArray() })
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
  for ((stepId, manifest) in manifestsByStepId) {
    bufferUpdateMutation("UploadHealingStep") {
      set("DataProviderResourceId").to(operation.dataProviderResourceId)
      set("UploadHealingOperationId").to(operation.uploadHealingOperationId)
      set("UploadHealingStepId").to(stepId)
      set("LabeledOutputManifest").to(manifest.toByteArray().toGcloudByteArray())
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }
  }
}

/** Records an idempotency key without changing the persisted plan. */
fun AsyncDatabaseClient.TransactionContext.recordUploadHealingOperationMutation(
  operation: UploadHealingOperation,
  mutationRequestIds: List<String>,
  mutationRequestFingerprints: List<ByteString>,
) {
  bufferUpdateMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(operation.dataProviderResourceId)
    set("UploadHealingOperationId").to(operation.uploadHealingOperationId)
    set("MutationRequestIds").toStringArray(mutationRequestIds)
    set("MutationRequestFingerprints")
      .toBytesArray(mutationRequestFingerprints.map { it.toGcloudByteArray() })
  }
}

private fun AsyncDatabaseClient.TransactionContext.insertUploadHealingSteps(
  operation: UploadHealingOperation
) {
  for (step in operation.stepsList) {
    bufferInsertMutation("UploadHealingStep") {
      set("DataProviderResourceId").to(operation.dataProviderResourceId)
      set("UploadHealingOperationId").to(operation.uploadHealingOperationId)
      set("UploadHealingStepId").to(step.uploadHealingStepId)
      set("SequenceNumber").to(step.sequenceNumber)
      set("SourceRawImpressionUploadResourceId").to(step.sourceRawImpressionUploadResourceId)
      set("RawImpressionUploadModelLineResourceId").to(step.rawImpressionUploadModelLineResourceId)
      set("CmmsModelLine").to(step.cmmsModelLine)
      set("Memoized").to(step.memoized)
      set("RecoveryAction").to(step.recoveryAction)
      if (step.recoveryPredecessorRawImpressionUploadResourceId.isNotEmpty()) {
        set("RecoveryPredecessorRawImpressionUploadResourceId")
          .to(step.recoveryPredecessorRawImpressionUploadResourceId)
      }
      set("RecoveryTarget").to(step.recoveryTarget)
      if (step.rawImpressionUploadCorrectionCandidateId.isNotEmpty()) {
        set("RawImpressionUploadCorrectionCandidateId")
          .to(step.rawImpressionUploadCorrectionCandidateId)
      }
      set("LabeledOutputManifest").to(step.labeledOutputManifest.toByteArray().toGcloudByteArray())
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }
  }
}

/** Buffers an idempotent checkpoint update for one step. */
fun AsyncDatabaseClient.TransactionContext.updateUploadHealingStep(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  uploadHealingStepId: Long,
  previousState: UploadHealingStep.State,
  state: UploadHealingStep.State,
  replacementRawImpressionUploadResourceId: String,
  recoveryDoneBlobGeneration: Long,
  requestId: String,
) {
  bufferUpdateMutation("UploadHealingStep") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("UploadHealingOperationId").to(uploadHealingOperationId)
    set("UploadHealingStepId").to(uploadHealingStepId)
    when (state) {
      UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT -> {
        set("EvictionCompleteTime").to(Value.COMMIT_TIMESTAMP)
      }
      UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_RECOVERY_STARTED -> {
        set("RecoveryStartTime").to(Value.COMMIT_TIMESTAMP)
        set("RecoveryDoneBlobGeneration").to(recoveryDoneBlobGeneration)
      }
      UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE -> {
        if (previousState == UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION) {
          set("EvictionCompleteTime").to(Value.COMMIT_TIMESTAMP)
        }
        set("CompleteTime").to(Value.COMMIT_TIMESTAMP)
      }
      UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION,
      UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_UNSPECIFIED,
      UploadHealingStep.State.UNRECOGNIZED -> error("Unsupported healing-step state: $state")
    }
    if (replacementRawImpressionUploadResourceId.isNotEmpty()) {
      set("ReplacementRawImpressionUploadResourceId").to(replacementRawImpressionUploadResourceId)
    }
    if (requestId.isNotEmpty()) {
      set("UpdateRequestId").to(requestId)
    }
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Marks the operation complete in the same transaction as its final step. */
fun AsyncDatabaseClient.TransactionContext.completeUploadHealingOperation(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  mutationRequestIds: List<String>? = null,
  mutationRequestFingerprints: List<ByteString>? = null,
) {
  bufferUpdateMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("UploadHealingOperationId").to(uploadHealingOperationId)
    set("State")
      .to(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE.number.toLong())
    set("ResumeState").to(null as Long?)
    set("CompleteTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    if (mutationRequestIds != null) {
      set("MutationRequestIds").toStringArray(mutationRequestIds)
    }
    if (mutationRequestFingerprints != null) {
      set("MutationRequestFingerprints")
        .toBytesArray(mutationRequestFingerprints.map { it.toGcloudByteArray() })
    }
  }
}

/** Updates the parent operation timestamp when a child checkpoint advances. */
fun AsyncDatabaseClient.TransactionContext.touchUploadHealingOperation(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
) {
  bufferUpdateMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("UploadHealingOperationId").to(uploadHealingOperationId)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Updates the lifecycle state of an upload-healing operation. */
fun AsyncDatabaseClient.TransactionContext.updateUploadHealingOperationState(
  dataProviderResourceId: String,
  uploadHealingOperationId: String,
  state: UploadHealingOperation.State,
  resumeState: UploadHealingOperation.State =
    UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED,
  mutationRequestIds: List<String>? = null,
  mutationRequestFingerprints: List<ByteString>? = null,
) {
  bufferUpdateMutation("UploadHealingOperation") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("UploadHealingOperationId").to(uploadHealingOperationId)
    set("State").to(state.number.toLong())
    if (resumeState == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED) {
      set("ResumeState").to(null as Long?)
    } else {
      set("ResumeState").to(resumeState.number.toLong())
    }
    if (state == UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE) {
      set("CompleteTime").to(Value.COMMIT_TIMESTAMP)
    }
    if (mutationRequestIds != null) {
      set("MutationRequestIds").toStringArray(mutationRequestIds)
    }
    if (mutationRequestFingerprints != null) {
      set("MutationRequestFingerprints")
        .toBytesArray(mutationRequestFingerprints.map { it.toGcloudByteArray() })
    }
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

private fun buildUploadHealingOperationResult(
  operationRow: Struct,
  stepRows: List<Struct>,
): UploadHealingOperationResult {
  val dataProviderResourceId = operationRow.getString("DataProviderResourceId")
  val operationId = operationRow.getString("UploadHealingOperationId")
  val operationUpdateTime = operationRow.getTimestamp("UpdateTime").toProto()
  return UploadHealingOperationResult(
    uploadHealingOperation {
      this.dataProviderResourceId = dataProviderResourceId
      uploadHealingOperationId = operationId
      state = UploadHealingOperation.State.forNumber(operationRow.getLong("State").toInt())
      if (!operationRow.isNull("ResumeState")) {
        resumeState =
          UploadHealingOperation.State.forNumber(operationRow.getLong("ResumeState").toInt())
      }
      if (operationRow.isNull("PlanFormatVersion")) {
        planFormatVersion = LEGACY_PLAN_FORMAT_VERSION
        outputManifestState =
          UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
      } else {
        planFormatVersion = operationRow.getLong("PlanFormatVersion").toInt()
        outputManifestState =
          if (operationRow.isNull("OutputManifestState")) {
            UploadHealingOperation.OutputManifestState
              .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_UNSPECIFIED
          } else {
            UploadHealingOperation.OutputManifestState.forNumber(
              operationRow.getLong("OutputManifestState").toInt()
            )
          }
      }
      reason = operationRow.getString("Reason")
      labeledImpressionsBlobPrefix = operationRow.getString("LabeledImpressionsBlobPrefix")
      rawImpressionUploadCorrectionCandidateIds +=
        operationRow.getStringList("RawImpressionUploadCorrectionCandidateIds")
      createTime = operationRow.getTimestamp("CreateTime").toProto()
      updateTime = operationUpdateTime
      etag = ETags.computeETag(operationUpdateTime.toInstant())
      steps += stepRows.map { buildUploadHealingStep(it) }
    },
    reconcileRequestId = operationRow.getString("ReconcileRequestId"),
    mutationRequestIds = operationRow.getStringList("MutationRequestIds"),
    mutationRequestFingerprints =
      operationRow.getBytesList("MutationRequestFingerprints").map {
        it.toByteArray().toByteString()
      },
  )
}

private const val LEGACY_PLAN_FORMAT_VERSION = 1

private fun buildUploadHealingStep(row: Struct): UploadHealingStep {
  val updateTime = row.getTimestamp("UpdateTime").toProto()
  return uploadHealingStep {
    uploadHealingStepId = row.getLong("UploadHealingStepId")
    sequenceNumber = row.getLong("SequenceNumber")
    sourceRawImpressionUploadResourceId = row.getString("SourceRawImpressionUploadResourceId")
    rawImpressionUploadModelLineResourceId = row.getString("RawImpressionUploadModelLineResourceId")
    cmmsModelLine = row.getString("CmmsModelLine")
    memoized = row.getBoolean("Memoized")
    recoveryAction =
      row.getProtoEnum("RecoveryAction", RawImpressionUploadModelLineRecoveryAction::forNumber)
    if (!row.isNull("RecoveryPredecessorRawImpressionUploadResourceId")) {
      recoveryPredecessorRawImpressionUploadResourceId =
        row.getString("RecoveryPredecessorRawImpressionUploadResourceId")
    }
    recoveryTarget = row.getBoolean("RecoveryTarget")
    if (!row.isNull("RawImpressionUploadCorrectionCandidateId")) {
      rawImpressionUploadCorrectionCandidateId =
        row.getString("RawImpressionUploadCorrectionCandidateId")
    }
    labeledOutputManifest =
      LabeledOutputManifest.parseFrom(row.getBytes("LabeledOutputManifest").toByteArray())
    if (!row.isNull("EvictionCompleteTime")) {
      evictionCompleteTime = row.getTimestamp("EvictionCompleteTime").toProto()
    }
    if (!row.isNull("RecoveryStartTime")) {
      recoveryStartTime = row.getTimestamp("RecoveryStartTime").toProto()
    }
    if (!row.isNull("RecoveryDoneBlobGeneration")) {
      recoveryDoneBlobGeneration = row.getLong("RecoveryDoneBlobGeneration")
    }
    if (!row.isNull("ReplacementRawImpressionUploadResourceId")) {
      replacementRawImpressionUploadResourceId =
        row.getString("ReplacementRawImpressionUploadResourceId")
    }
    if (!row.isNull("CompleteTime")) {
      completeTime = row.getTimestamp("CompleteTime").toProto()
    }
    this.updateTime = updateTime
    etag = ETags.computeETag(updateTime.toInstant())
    state =
      when {
        hasCompleteTime() -> UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE
        hasRecoveryStartTime() -> UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_RECOVERY_STARTED
        hasEvictionCompleteTime() ->
          UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT
        else -> UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION
      }
  }
}
