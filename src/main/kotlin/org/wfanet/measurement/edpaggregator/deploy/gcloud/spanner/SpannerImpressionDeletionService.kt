// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.cloud.ByteArray
import com.google.cloud.Timestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import io.grpc.Status
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.common.api.ETags
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionPublicationOperationId
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionRankCleanupOperationId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getActiveImpressionDeletionId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getImpressionScrubFenceAttempt
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.hasExecutingUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.hasPendingImpressionScrubPublication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.hasPendingVidLabelingCorrection
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.hasVidLabelingHealingDispatchGate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.releaseVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.service.internal.Errors
import org.wfanet.measurement.edpaggregator.service.internal.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.internal.RequiredFieldNotSetException
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.internal.edpaggregator.AdvanceImpressionDeletionRequest
import org.wfanet.measurement.internal.edpaggregator.CreateImpressionDeletionRequest
import org.wfanet.measurement.internal.edpaggregator.GetImpressionDeletionRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletion
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletion.State
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionDetails
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionKey
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING

/**
 * Persists one complete deletion and its exclusive provider reservation in a single transaction.
 */
class SpannerImpressionDeletionService(
  private val databaseClient: AsyncDatabaseClient,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : ImpressionDeletionServiceCoroutineImplBase(coroutineContext) {
  override suspend fun createImpressionDeletion(
    request: CreateImpressionDeletionRequest
  ): ImpressionDeletion {
    val key = validatedKey(request.key)
    validateDetails(request.details)
    val runner = databaseClient.readWriteTransaction(Options.tag("action=createImpressionDeletion"))
    val result =
      runner.run { txn ->
        txn.find(key)?.let { row ->
          val existing = row.toDeletion(key)
          if (existing.details != request.details) {
            throw Status.ALREADY_EXISTS.withDescription("Deletion ID is already in use")
              .asRuntimeException()
          }
          return@run CreateResult(existing)
        }

        if (txn.getActiveImpressionDeletionId(key.dataProviderResourceId) != null) {
          throw Status.FAILED_PRECONDITION.withDescription(
              "The DataProvider has an unfinished deletion"
            )
            .asRuntimeException()
        }
        if (
          txn.getVidLabelingEvictionFence(key.dataProviderResourceId) != null ||
            txn.hasExecutingUploadHealingOperation(key.dataProviderResourceId) ||
            txn.hasPendingVidLabelingCorrection(key.dataProviderResourceId) ||
            txn.hasVidLabelingHealingDispatchGate(key.dataProviderResourceId)
        ) {
          throw Errors.uploadHealingInProgress()
        }
        txn.bufferInsertMutation(DELETIONS_TABLE) {
          set("DataProviderResourceId").to(key.dataProviderResourceId)
          set("ImpressionDeletionResourceId").to(key.impressionDeletionResourceId)
          set("Details").to(ByteArray.copyFrom(request.details.toByteArray()))
          set("State").to(State.PREPARING.number.toLong())
          set("CreateTime").to(Value.COMMIT_TIMESTAMP)
          set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
        }
        txn.bufferInsertMutation(ACTIVE_TABLE) {
          set("DataProviderResourceId").to(key.dataProviderResourceId)
          set("ImpressionDeletionResourceId").to(key.impressionDeletionResourceId)
        }
        CreateResult(replay = null)
      }
    result.replay?.let {
      return it
    }
    val commitTime = runner.getCommitTimestamp()
    return deletion(key, request.details, State.PREPARING, commitTime, commitTime)
  }

  override suspend fun getImpressionDeletion(
    request: GetImpressionDeletionRequest
  ): ImpressionDeletion {
    val key = validatedKey(request.key)
    return databaseClient.singleUse().use { txn ->
      txn.find(key)?.toDeletion(key) ?: throw notFound()
    }
  }

  override suspend fun advanceImpressionDeletion(
    request: AdvanceImpressionDeletionRequest
  ): ImpressionDeletion {
    val key = validatedKey(request.key)
    if (
      request.targetState !in TRANSITION_TARGETS ||
        request.etag.isBlank() ||
        request.etag.length > 128
    ) {
      throw Status.INVALID_ARGUMENT.withDescription("A valid deletion state and etag are required")
        .asRuntimeException()
    }
    val attemptField = "work_item_attempt_number"
    if (request.targetState == State.REJECTED) {
      if (request.hasWorkItemAttemptNumber()) {
        throw InvalidFieldValueException(attemptField)
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    } else {
      if (!request.hasWorkItemAttemptNumber()) {
        throw RequiredFieldNotSetException(attemptField)
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (request.workItemAttemptNumber <= 0) {
        throw InvalidFieldValueException(attemptField)
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }
    val runner =
      databaseClient.readWriteTransaction(Options.tag("action=advanceImpressionDeletion"))
    val result =
      runner.run { txn ->
        val row = txn.find(key) ?: throw notFound()
        val current = row.toDeletion(key)
        val replay =
          current.state == request.targetState &&
            !row.isNull("PreviousEtag") &&
            row.getString("PreviousEtag") == request.etag
        if (!replay && current.etag != request.etag) {
          throw Status.ABORTED.withDescription("Deletion etag no longer matches")
            .asRuntimeException()
        }
        val finalizerOperation =
          when {
            request.targetState == State.REJECTED -> null
            current.details.purgeRankMaps && request.targetState != State.SUCCEEDED ->
              deletionRankCleanupOperationId(
                key.dataProviderResourceId,
                key.impressionDeletionResourceId,
              )
            else ->
              deletionPublicationOperationId(
                key.dataProviderResourceId,
                key.impressionDeletionResourceId,
              )
          }
        val fence =
          finalizerOperation?.let { txn.getVidLabelingEvictionFence(key.dataProviderResourceId) }
        if (finalizerOperation != null) {
          // Even a replay must come from the attempt that has not been superseded.
          val latest =
            txn.getImpressionScrubFenceAttempt(key.dataProviderResourceId, finalizerOperation)
              ?: throw Status.FAILED_PRECONDITION.withDescription(
                  "No finalizer acquired the deletion fence"
                )
                .asRuntimeException()
          if (latest != request.workItemAttemptNumber.toLong()) {
            throw Errors.impressionDeletionAttemptSuperseded()
          }
        }
        if (
          request.targetState in FENCED_TRANSITIONS &&
            !(replay && request.targetState == State.RANKS_CLEANED) &&
            (fence == null ||
              fence.evictionOperationId != finalizerOperation ||
              fence.state != VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
        ) {
          throw Status.FAILED_PRECONDITION.withDescription(
              "The finalizer must hold the drained deletion fence"
            )
            .asRuntimeException()
        }
        if (replay) return@run AdvanceResult(current, false)
        val allowed =
          when (current.state) {
            State.PREPARING ->
              request.targetState == State.APPLYING || request.targetState == State.REJECTED
            State.APPLYING ->
              request.targetState ==
                if (current.details.purgeRankMaps) State.RANKS_CLEANED else State.SUCCEEDED
            State.RANKS_CLEANED -> request.targetState == State.SUCCEEDED
            else -> false
          }
        if (
          !allowed ||
            txn.getActiveImpressionDeletionId(key.dataProviderResourceId) !=
              key.impressionDeletionResourceId
        ) {
          throw Status.FAILED_PRECONDITION.withDescription("This deletion cannot enter that state")
            .asRuntimeException()
        }
        if (
          request.targetState == State.RANKS_CLEANED &&
            txn.hasPendingImpressionScrubPublication(
              key.dataProviderResourceId,
              checkNotNull(finalizerOperation),
            )
        ) {
          throw Status.FAILED_PRECONDITION.withDescription("A rank publication is still pending")
            .asRuntimeException()
        }
        if (
          request.targetState in RELEASED_FENCE_TRANSITIONS &&
            fence?.evictionOperationId == finalizerOperation
        ) {
          throw Status.FAILED_PRECONDITION.withDescription(
              "The finalizer has not released the deletion fence"
            )
            .asRuntimeException()
        }
        if (request.targetState == State.RANKS_CLEANED) {
          txn.releaseVidLabelingEvictionFence(key.dataProviderResourceId)
        }
        txn.bufferUpdateMutation(DELETIONS_TABLE) {
          set("DataProviderResourceId").to(key.dataProviderResourceId)
          set("ImpressionDeletionResourceId").to(key.impressionDeletionResourceId)
          set("State").to(request.targetState.number.toLong())
          set("PreviousEtag").to(request.etag)
          set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
        }
        if (request.targetState == State.REJECTED || request.targetState == State.SUCCEEDED) {
          txn.buffer(Mutation.delete(ACTIVE_TABLE, Key.of(key.dataProviderResourceId)))
        }
        AdvanceResult(current, true)
      }
    if (!result.changed) return result.previous
    val updateTime = runner.getCommitTimestamp().toProto().toInstant()
    return result.previous
      .toBuilder()
      .setState(request.targetState)
      .setUpdateTime(updateTime.toProtoTime())
      .setEtag(ETags.computeETag(updateTime))
      .build()
  }

  private suspend fun AsyncDatabaseClient.ReadContext.find(key: ImpressionDeletionKey): Struct? =
    readRow(
      DELETIONS_TABLE,
      Key.of(key.dataProviderResourceId, key.impressionDeletionResourceId),
      COLUMNS,
    )

  private fun Struct.toDeletion(key: ImpressionDeletionKey): ImpressionDeletion =
    deletion(
      key,
      ImpressionDeletionDetails.parseFrom(getBytes("Details").toByteArray()),
      checkNotNull(State.forNumber(getLong("State").toInt())),
      getTimestamp("CreateTime"),
      getTimestamp("UpdateTime"),
    )

  private fun deletion(
    key: ImpressionDeletionKey,
    details: ImpressionDeletionDetails,
    state: State,
    createTime: Timestamp,
    updateTime: Timestamp,
  ): ImpressionDeletion =
    ImpressionDeletion.newBuilder()
      .setKey(key)
      .setDetails(details)
      .setState(state)
      .setCreateTime(createTime.toProto())
      .setUpdateTime(updateTime.toProto())
      .setEtag(ETags.computeETag(updateTime.toProto().toInstant()))
      .build()

  private fun validatedKey(key: ImpressionDeletionKey): ImpressionDeletionKey {
    if (
      !PROVIDER_ID.matches(key.dataProviderResourceId) ||
        !DELETION_ID.matches(key.impressionDeletionResourceId)
    ) {
      throw Status.INVALID_ARGUMENT.withDescription("Invalid impression deletion resource name")
        .asRuntimeException()
    }
    return key
  }

  private fun validateDetails(details: ImpressionDeletionDetails) {
    if (
      details.referenceBucketColumn.isBlank() ||
        details.referenceBucketColumn.length > 1024 ||
        !GCS_OBJECT.matches(details.requestFileUri) ||
        details.requestFileUri.length > 2048 ||
        details.requestFileGeneration <= 0L ||
        details.inputFormat !in INPUT_FORMATS ||
        details.archivedFilesAction !in ARCHIVE_ACTIONS
    ) {
      throw Status.INVALID_ARGUMENT.withDescription("Invalid impression deletion options")
        .asRuntimeException()
    }
  }

  private data class CreateResult(val replay: ImpressionDeletion?)

  private data class AdvanceResult(val previous: ImpressionDeletion, val changed: Boolean)

  private companion object {
    const val DELETIONS_TABLE = "ImpressionDeletions"
    const val ACTIVE_TABLE = "ActiveImpressionDeletions"

    val PROVIDER_ID = Regex("[A-Za-z0-9_-]{1,63}")
    val DELETION_ID = Regex("[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?")
    val GCS_OBJECT = Regex("gs://[^/]+/.+")
    val COLUMNS = listOf("Details", "State", "CreateTime", "UpdateTime", "PreviousEtag")
    val FENCED_TRANSITIONS = setOf(State.APPLYING, State.RANKS_CLEANED)
    val RELEASED_FENCE_TRANSITIONS = setOf(State.SUCCEEDED)
    val TRANSITION_TARGETS = FENCED_TRANSITIONS + RELEASED_FENCE_TRANSITIONS + State.REJECTED
    val INPUT_FORMATS =
      setOf(
        ImpressionDeletionDetails.InputFormat.PLAINTEXT,
        ImpressionDeletionDetails.InputFormat.EDP_KMS,
      )
    val ARCHIVE_ACTIONS =
      setOf(
        ImpressionDeletionDetails.ArchivedFilesAction.PURGE_ARCHIVED_FILES,
        ImpressionDeletionDetails.ArchivedFilesAction.DELETE_ARCHIVED_FILES,
      )

    fun notFound() =
      Status.NOT_FOUND.withDescription("Impression deletion was not found").asRuntimeException()
  }
}
