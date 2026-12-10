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

import com.google.cloud.spanner.ErrorCode
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.SpannerException
import com.google.protobuf.Timestamp
import io.grpc.Status
import java.time.LocalDate
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectIndexed
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.map
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.api.ETags
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.RawImpressionUploadModelLineResult
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.countNonCompletedRawImpressionUploadModelLines
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.countNonSucceededPoolAssignmentJobs
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findHistoricalAvailabilityUploads
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findInProgressModelLinesForModelLine
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findNewerSnapshotBasis
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRawImpressionUploadModelLineByRequestId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRawImpressionUploadModelLinesByRequestIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getApplyingImpressionDeletionFencePolicy
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getImpressionDeletionCutoff
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getImpressionDeletionFencePolicy
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadModelLineByResourceIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionOperationId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.hasPendingVidLabelingCorrection
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.hasVidLabelingHealingDispatchGate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertRawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.materializeLegacyPoolAssignmentCompletion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.rawImpressionUploadModelLineExists
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readPoolAssignmentJobs
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRawImpressionUploadModelLines
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadModelLineState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadProcessingDeferred
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadState
import org.wfanet.measurement.edpaggregator.service.internal.EtagMismatchException
import org.wfanet.measurement.edpaggregator.service.internal.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.internal.PoolAssignmentNotReadyException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadModelLineConcurrentException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadModelLineNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadModelLineStateInvalidException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadStateInvalidException
import org.wfanet.measurement.edpaggregator.service.internal.RequiredFieldNotSetException
import org.wfanet.measurement.gcloud.common.toCloudDate
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.internal.edpaggregator.CreateRawImpressionUploadModelLineRequest
import org.wfanet.measurement.internal.edpaggregator.GetRawImpressionUploadModelLineRequest
import org.wfanet.measurement.internal.edpaggregator.ListPoolAssignmentJobsRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadModelLinesPageTokenKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLineAvailabilitySyncingRequest
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLineCompletedRequest
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLineFailedRequest
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLinePoolAssigningRequest
import org.wfanet.measurement.internal.edpaggregator.MarkRawImpressionUploadModelLineRankingRequest
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLine
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineFailureReason as FailureReason
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineRecoveryAction as RecoveryAction
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState as State
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.batchCreateRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadModelLinesPageToken
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadModelLinesResponse

class SpannerRawImpressionUploadModelLineService(
  private val databaseClient: AsyncDatabaseClient,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  private val idGenerator: IdGenerator = IdGenerator.Default,
) : RawImpressionUploadModelLineServiceCoroutineImplBase(coroutineContext) {

  override suspend fun createRawImpressionUploadModelLine(
    request: CreateRawImpressionUploadModelLineRequest
  ): RawImpressionUploadModelLine {
    try {
      validateCreateRequest(request)
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=createRawImpressionUploadModelLine"))
    val modelLine: RawImpressionUploadModelLine =
      try {
        transactionRunner.run { txn ->
          val existing =
            txn.findRawImpressionUploadModelLineByRequestId(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.requestId,
            )
          if (existing != null) {
            if (
              existing.rawImpressionUploadModelLine.cmmsModelLine !=
                request.rawImpressionUploadModelLine.cmmsModelLine
            ) {
              throw Status.ALREADY_EXISTS.withDescription(
                  "RawImpressionUploadModelLine already exists for request_id " +
                    "${request.requestId} with a different cmms_model_line"
                )
                .asRuntimeException()
            }
            return@run materializeLegacyCompletion(txn, existing).rawImpressionUploadModelLine
          }

          val rawImpressionUploadId =
            txn.getRawImpressionUploadId(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
            )
          txn.requireRegistrationAllowedDuringEviction(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
          )

          val rawImpressionUploadModelLineId =
            idGenerator.generateNewId { id ->
              txn.rawImpressionUploadModelLineExists(
                request.dataProviderResourceId,
                rawImpressionUploadId,
                id,
              )
            }

          val resourceId =
            "$RAW_IMPRESSION_UPLOAD_MODEL_LINE_RESOURCE_ID_PREFIX-${UUID.randomUUID()}"

          txn.insertRawImpressionUploadModelLine(
            rawImpressionUploadId = rawImpressionUploadId,
            rawImpressionUploadModelLineId = rawImpressionUploadModelLineId,
            rawImpressionUploadModelLineResourceId = resourceId,
            dataProviderResourceId = request.dataProviderResourceId,
            cmmsModelLine = request.rawImpressionUploadModelLine.cmmsModelLine,
            createRequestId = request.requestId,
          )

          reactivateParentForBackfill(
            txn,
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            rawImpressionUploadId,
          )

          request.rawImpressionUploadModelLine.copy {
            dataProviderResourceId = request.dataProviderResourceId
            rawImpressionUploadResourceId = request.rawImpressionUploadResourceId
            rawImpressionUploadModelLineResourceId = resourceId
            state = State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED
            clearCreateTime()
            clearUpdateTime()
          }
        }
      } catch (e: RawImpressionUploadNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw Status.ALREADY_EXISTS.withDescription("RawImpressionUploadModelLine already exists")
            .withCause(e)
            .asRuntimeException()
        }
        throw e
      }

    return if (modelLine.hasCreateTime()) {
      modelLine
    } else {
      val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
      modelLine.copy {
        createTime = commitTimestamp
        updateTime = commitTimestamp
        etag = ETags.computeETag(commitTimestamp.toInstant())
      }
    }
  }

  override suspend fun batchCreateRawImpressionUploadModelLines(
    request: BatchCreateRawImpressionUploadModelLinesRequest
  ): BatchCreateRawImpressionUploadModelLinesResponse {
    if (request.requestsList.size > MAX_BATCH_SIZE) {
      throw InvalidFieldValueException("requests") {
          "$it must contain at most $MAX_BATCH_SIZE elements"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.requestsList.isEmpty()) {
      return BatchCreateRawImpressionUploadModelLinesResponse.getDefaultInstance()
    }

    val dataProviderResourceId = request.dataProviderResourceId
    val rawImpressionUploadResourceId = request.rawImpressionUploadResourceId

    if (dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val requestIdSet = mutableSetOf<String>()
    val cmmsModelLineSet = mutableSetOf<String>()

    request.requestsList.forEachIndexed { index, subRequest ->
      if (subRequest.rawImpressionUploadModelLine.cmmsModelLine.isEmpty()) {
        throw RequiredFieldNotSetException(
            "requests.$index.raw_impression_upload_model_line.cmms_model_line"
          )
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      if (!cmmsModelLineSet.add(subRequest.rawImpressionUploadModelLine.cmmsModelLine)) {
        throw InvalidFieldValueException(
            "requests.$index.raw_impression_upload_model_line.cmms_model_line"
          ) {
            "cmms_model_line is duplicate in the batch of requests"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      val requestId = subRequest.requestId
      if (requestId.isEmpty()) {
        throw RequiredFieldNotSetException("requests.$index.request_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      try {
        UUID.fromString(requestId)
      } catch (e: IllegalArgumentException) {
        throw InvalidFieldValueException("requests.$index.request_id", e)
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!requestIdSet.add(requestId)) {
        throw InvalidFieldValueException("requests.$index.request_id") {
            "request id $requestId is duplicate in the batch of requests"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(
        Options.tag("action=batchCreateRawImpressionUploadModelLines")
      )

    val results: List<RawImpressionUploadModelLine> =
      try {
        transactionRunner.run { txn ->
          val rawImpressionUploadId =
            txn.getRawImpressionUploadId(dataProviderResourceId, rawImpressionUploadResourceId)

          val existingByRequestId: Map<String, RawImpressionUploadModelLineResult> =
            txn.findRawImpressionUploadModelLinesByRequestIds(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              request.requestsList.map { it.requestId },
            )

          if (request.requestsList.any { it.requestId !in existingByRequestId }) {
            txn.requireRegistrationAllowedDuringEviction(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
            )
          }

          var anyInserted = false
          val created =
            request.requestsList.map { subRequest ->
              val existing = existingByRequestId[subRequest.requestId]
              if (existing != null) {
                if (
                  existing.rawImpressionUploadModelLine.cmmsModelLine !=
                    subRequest.rawImpressionUploadModelLine.cmmsModelLine
                ) {
                  throw Status.ALREADY_EXISTS.withDescription(
                      "RawImpressionUploadModelLine already exists for request_id " +
                        "${subRequest.requestId} with a different cmms_model_line"
                    )
                    .asRuntimeException()
                }
                materializeLegacyCompletion(txn, existing).rawImpressionUploadModelLine
              } else {
                anyInserted = true
                val rawImpressionUploadModelLineId =
                  idGenerator.generateNewId { id ->
                    txn.rawImpressionUploadModelLineExists(
                      dataProviderResourceId,
                      rawImpressionUploadId,
                      id,
                    )
                  }

                val resourceId =
                  "$RAW_IMPRESSION_UPLOAD_MODEL_LINE_RESOURCE_ID_PREFIX-${UUID.randomUUID()}"

                txn.insertRawImpressionUploadModelLine(
                  rawImpressionUploadId = rawImpressionUploadId,
                  rawImpressionUploadModelLineId = rawImpressionUploadModelLineId,
                  rawImpressionUploadModelLineResourceId = resourceId,
                  dataProviderResourceId = dataProviderResourceId,
                  cmmsModelLine = subRequest.rawImpressionUploadModelLine.cmmsModelLine,
                  createRequestId = subRequest.requestId,
                )

                subRequest.rawImpressionUploadModelLine.copy {
                  this.dataProviderResourceId = dataProviderResourceId
                  this.rawImpressionUploadResourceId = rawImpressionUploadResourceId
                  rawImpressionUploadModelLineResourceId = resourceId
                  state = State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED
                  clearCreateTime()
                  clearUpdateTime()
                }
              }
            }

          // Reactivate the parent only when this batch actually added a model line
          // (backfill),
          // not on a pure idempotent replay where every requested line already existed.
          if (anyInserted) {
            reactivateParentForBackfill(
              txn,
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              rawImpressionUploadId,
            )
          }

          created
        }
      } catch (e: RawImpressionUploadNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw Status.ALREADY_EXISTS.withDescription("RawImpressionUploadModelLine already exists")
            .withCause(e)
            .asRuntimeException()
        }
        throw e
      }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return batchCreateRawImpressionUploadModelLinesResponse {
      rawImpressionUploadModelLines +=
        results.map { result ->
          if (result.hasCreateTime()) {
            result
          } else {
            result.copy {
              createTime = commitTimestamp
              updateTime = commitTimestamp
              etag = ETags.computeETag(commitTimestamp.toInstant())
            }
          }
        }
    }
  }

  /**
   * Reactivates the parent [RawImpressionUpload] when a model line is added to it via backfill.
   *
   * Adding a model line to a COMPLETED upload (operator backfill) flips the denormalized parent
   * state back to ACTIVE in the same transaction so the dispatcher re-processes it. Adding a model
   * line to a FAILED or CORRECTION_REQUIRED upload is rejected: reviving it would strand the new
   * child and make the parent lifecycle inconsistent. CREATED and ACTIVE parents need no change —
   * the normal state cascade in [transitionState] handles them.
   */
  private suspend fun reactivateParentForBackfill(
    txn: AsyncDatabaseClient.TransactionContext,
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    rawImpressionUploadId: Long,
  ) {
    val parentState =
      txn.getRawImpressionUploadState(dataProviderResourceId, rawImpressionUploadId)
        ?: error("RawImpressionUpload not found for backfill parent $rawImpressionUploadResourceId")
    when (parentState) {
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED ->
        txn.updateRawImpressionUploadState(
          dataProviderResourceId,
          rawImpressionUploadId,
          RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE,
        )
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED,
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED,
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_REMOVED_WITHOUT_REPLACEMENT ->
        throw RawImpressionUploadStateInvalidException(
            dataProviderResourceId,
            rawImpressionUploadResourceId,
            parentState,
          )
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      // CREATED/ACTIVE need no reactivation — the normal child-Mark cascade handles them.
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED,
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE -> {}
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_UNSPECIFIED,
      RawImpressionUploadState.UNRECOGNIZED ->
        error(
          "Unrecognized RawImpressionUpload state for backfill parent $rawImpressionUploadResourceId"
        )
    }
  }

  override suspend fun getRawImpressionUploadModelLine(
    request: GetRawImpressionUploadModelLineRequest
  ): RawImpressionUploadModelLine {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadModelLineResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_model_line_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val result =
      databaseClient.singleUse().use { txn ->
        txn.getRawImpressionUploadModelLineByResourceIds(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.rawImpressionUploadModelLineResourceId,
        )
          ?: throw RawImpressionUploadModelLineNotFoundException(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.rawImpressionUploadModelLineResourceId,
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND)
      }
    return materializeLegacyCompletion(result)
  }

  private suspend fun materializeLegacyCompletion(
    result: RawImpressionUploadModelLineResult
  ): RawImpressionUploadModelLine {
    val modelLine = result.rawImpressionUploadModelLine
    if (modelLine.poolAssignmentComplete || !modelLine.hasEncryptedMergedDek()) return modelLine
    return databaseClient.readWriteTransaction().run { txn ->
      val current =
        txn.getRawImpressionUploadModelLineByResourceIds(
          modelLine.dataProviderResourceId,
          modelLine.rawImpressionUploadResourceId,
          modelLine.rawImpressionUploadModelLineResourceId,
        ) ?: return@run modelLine
      materializeLegacyCompletion(txn, current).rawImpressionUploadModelLine
    }
  }

  private suspend fun materializeLegacyCompletion(
    txn: AsyncDatabaseClient.TransactionContext,
    result: RawImpressionUploadModelLineResult,
  ): RawImpressionUploadModelLineResult {
    val modelLine = result.rawImpressionUploadModelLine
    if (modelLine.poolAssignmentComplete || !modelLine.hasEncryptedMergedDek()) return result
    val completion =
      txn.materializeLegacyPoolAssignmentCompletion(
        modelLine.dataProviderResourceId,
        result.rawImpressionUploadId,
        modelLine.cmmsModelLine,
      ) ?: return result
    val mergedDek = completion.encryptedMergedDek
    return result.copy(
      rawImpressionUploadModelLine =
        modelLine.copy {
          poolAssignmentComplete = completion.poolAssignmentComplete
          clearEncryptedMergedDek()
          if (mergedDek != null) encryptedMergedDek = mergedDek
        }
    )
  }

  override suspend fun listRawImpressionUploadModelLines(
    request: ListRawImpressionUploadModelLinesRequest
  ): ListRawImpressionUploadModelLinesResponse {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.pageSize < 0) {
      throw InvalidFieldValueException("page_size") { fieldName ->
          "$fieldName must be non-negative"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val pageSize =
      if (request.pageSize == 0) DEFAULT_PAGE_SIZE else request.pageSize.coerceAtMost(MAX_PAGE_SIZE)

    val after = if (request.hasPageToken()) request.pageToken.after else null

    databaseClient.singleUse().use { txn ->
      val rows: Flow<RawImpressionUploadModelLineResult> =
        txn.readRawImpressionUploadModelLines(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId.ifEmpty { null },
          filter = if (request.hasFilter()) request.filter else null,
          limit = pageSize + 1,
          after = after,
        )

      return listRawImpressionUploadModelLinesResponse {
        rows.collectIndexed { index, result ->
          if (index == pageSize) {
            val lastIncluded = this.rawImpressionUploadModelLines.last()
            nextPageToken = listRawImpressionUploadModelLinesPageToken {
              this.after =
                ListRawImpressionUploadModelLinesPageTokenKt.after {
                  createTime = lastIncluded.createTime
                  rawImpressionUploadResourceId = lastIncluded.rawImpressionUploadResourceId
                  cmmsModelLine = lastIncluded.cmmsModelLine
                }
            }
          } else {
            this.rawImpressionUploadModelLines += materializeLegacyCompletion(result)
          }
        }
      }
    }
  }

  override suspend fun markRawImpressionUploadModelLinePoolAssigning(
    request: MarkRawImpressionUploadModelLinePoolAssigningRequest
  ): RawImpressionUploadModelLine {
    return transitionState(
        request.dataProviderResourceId,
        request.rawImpressionUploadResourceId,
        request.rawImpressionUploadModelLineResourceId,
        request.etag,
        request.requestId,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
        validPreviousStates =
          setOf(
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
          ),
        markRequestIdColumn = "MarkPoolAssigningRequestId",
        currentMarkRequestId = { it.markPoolAssigningRequestId },
      )
      .modelLine
  }

  override suspend fun markRawImpressionUploadModelLineRanking(
    request: MarkRawImpressionUploadModelLineRankingRequest
  ): RawImpressionUploadModelLine {
    return transitionState(
        request.dataProviderResourceId,
        request.rawImpressionUploadResourceId,
        request.rawImpressionUploadModelLineResourceId,
        request.etag,
        request.requestId,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING,
        validPreviousStates =
          setOf(
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
          ),
        markRequestIdColumn = "MarkRankingRequestId",
        currentMarkRequestId = { it.markRankingRequestId },
      )
      .modelLine
  }

  override suspend fun markRawImpressionUploadModelLineLabeling(
    request: MarkRawImpressionUploadModelLineLabelingRequest
  ): RawImpressionUploadModelLine {
    return transitionState(
        request.dataProviderResourceId,
        request.rawImpressionUploadResourceId,
        request.rawImpressionUploadModelLineResourceId,
        request.etag,
        request.requestId,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING,
        validPreviousStates =
          setOf(
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
            // Non-memoized uploads skip Phase 0/1 and go straight CREATED -> LABELING.
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
          ),
        markRequestIdColumn = "MarkLabelingRequestId",
        currentMarkRequestId = { it.markLabelingRequestId },
      )
      .modelLine
  }

  override suspend fun markRawImpressionUploadModelLineCompleted(
    request: MarkRawImpressionUploadModelLineCompletedRequest
  ): RawImpressionUploadModelLine {
    return transitionState(
        request.dataProviderResourceId,
        request.rawImpressionUploadResourceId,
        request.rawImpressionUploadModelLineResourceId,
        request.etag,
        request.requestId,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED,
        validPreviousStates = setOf(State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING),
        markRequestIdColumn = "MarkCompletedRequestId",
        currentMarkRequestId = { it.markCompletedRequestId },
      )
      .modelLine
  }

  override suspend fun markRawImpressionUploadModelLineAvailabilitySyncing(
    request: MarkRawImpressionUploadModelLineAvailabilitySyncingRequest
  ): RawImpressionUploadModelLine {
    if (request.pendingAvailabilityDatesList.isEmpty()) {
      throw RequiredFieldNotSetException("pending_availability_dates")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    request.pendingAvailabilityDatesList.forEachIndexed { index, date ->
      validateDate(date.year, date.month, date.day, "pending_availability_dates.$index")
    }
    val pendingDates =
      request.pendingAvailabilityDatesList
        .distinct()
        .sortedWith(compareBy({ it.year }, { it.month }, { it.day }))
    val result =
      transitionState(
        request.dataProviderResourceId,
        request.rawImpressionUploadResourceId,
        request.rawImpressionUploadModelLineResourceId,
        request.etag,
        request.requestId,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
        validPreviousStates = setOf(State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING),
        markRequestIdColumn = "MarkAvailabilitySyncingRequestId",
        currentMarkRequestId = { it.markAvailabilitySyncingRequestId },
      ) {
        set("PendingAvailabilityDates").toDateArray(pendingDates.map { it.toCloudDate() })
        set("SynchronizedAvailabilityDates").toDateArray(emptyList<com.google.cloud.Date>())
      }
    return if (result.isReplay) {
      result.modelLine
    } else {
      result.modelLine.copy {
        pendingAvailabilityDates.clear()
        pendingAvailabilityDates += pendingDates
        synchronizedAvailabilityDates.clear()
      }
    }
  }

  override suspend fun markRawImpressionUploadModelLineAvailabilitySynchronized(
    request: MarkRawImpressionUploadModelLineAvailabilitySynchronizedRequest
  ): RawImpressionUploadModelLine {
    validateResourceIdsAndRequestId(
      request.dataProviderResourceId,
      request.rawImpressionUploadResourceId,
      request.rawImpressionUploadModelLineResourceId,
      request.requestId,
    )
    if (!request.hasEventDate()) {
      throw RequiredFieldNotSetException("event_date")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    validateDate(
      request.eventDate.year,
      request.eventDate.month,
      request.eventDate.day,
      "event_date",
    )

    val transactionRunner =
      databaseClient.readWriteTransaction(
        Options.tag("action=markRawImpressionUploadModelLineAvailabilitySynchronized")
      )
    val txnResult =
      transactionRunner.run { txn ->
        val result =
          txn.getRawImpressionUploadModelLineByResourceIds(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            request.rawImpressionUploadModelLineResourceId,
          )
            ?: throw RawImpressionUploadModelLineNotFoundException(
                request.dataProviderResourceId,
                request.rawImpressionUploadResourceId,
                request.rawImpressionUploadModelLineResourceId,
              )
              .asStatusRuntimeException(Status.Code.NOT_FOUND)

        val modelLine = result.rawImpressionUploadModelLine
        val synchronizedDates = modelLine.synchronizedAvailabilityDatesList
        if (modelLine.state == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED) {
          if (request.eventDate in synchronizedDates) {
            return@run TransactionResult(modelLine, isReplay = true)
          }
          throw Status.FAILED_PRECONDITION.withDescription(
              "event_date was not synchronized for this RawImpressionUploadModelLine"
            )
            .asRuntimeException()
        }
        if (modelLine.state != State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING) {
          throw RawImpressionUploadModelLineStateInvalidException(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.rawImpressionUploadModelLineResourceId,
              modelLine.state,
              setOf(State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING),
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }

        if (request.eventDate in synchronizedDates) {
          return@run TransactionResult(modelLine, isReplay = true)
        }
        if (request.eventDate !in modelLine.pendingAvailabilityDatesList) {
          throw Status.FAILED_PRECONDITION.withDescription(
              "event_date was not pending for this RawImpressionUploadModelLine"
            )
            .asRuntimeException()
        }
        val remainingDates = modelLine.pendingAvailabilityDatesList - request.eventDate
        val nextSynchronizedDates =
          (synchronizedDates + request.eventDate).sortedWith(
            compareBy({ it.year }, { it.month }, { it.day })
          )
        val nextState =
          if (remainingDates.isEmpty()) {
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED
          } else {
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING
          }
        txn.updateRawImpressionUploadModelLineState(
          request.dataProviderResourceId,
          result.rawImpressionUploadId,
          result.rawImpressionUploadModelLineId,
          nextState,
        ) {
          set("PendingAvailabilityDates").toDateArray(remainingDates.map { it.toCloudDate() })
          set("SynchronizedAvailabilityDates")
            .toDateArray(nextSynchronizedDates.map { it.toCloudDate() })
        }
        if (
          nextState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED &&
            txn.countNonCompletedRawImpressionUploadModelLines(
              request.dataProviderResourceId,
              result.rawImpressionUploadId,
              result.rawImpressionUploadModelLineId,
            ) == 0L
        ) {
          txn.updateRawImpressionUploadState(
            request.dataProviderResourceId,
            result.rawImpressionUploadId,
            RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED,
          )
        }
        TransactionResult(
          modelLine.copy {
            state = nextState
            pendingAvailabilityDates.clear()
            pendingAvailabilityDates += remainingDates
            synchronizedAvailabilityDates.clear()
            synchronizedAvailabilityDates += nextSynchronizedDates
          }
        )
      }
    if (txnResult.isReplay) {
      return txnResult.modelLine
    }
    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return txnResult.modelLine.copy {
      updateTime = commitTimestamp
      etag = ETags.computeETag(commitTimestamp.toInstant())
    }
  }

  override suspend fun markRawImpressionUploadModelLineFailed(
    request: MarkRawImpressionUploadModelLineFailedRequest
  ): RawImpressionUploadModelLine {
    if (request.failureReason == FailureReason.UNRECOGNIZED) {
      throw InvalidFieldValueException("failure_reason")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val failureReason =
      if (
        request.failureReason ==
          FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_UNSPECIFIED
      ) {
        FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_PROCESSING_FAILURE
      } else {
        request.failureReason
      }
    validateRecoveryFields(request, failureReason)

    val validPreviousStates =
      when (failureReason) {
        FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_PROCESSING_FAILURE ->
          setOf(
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
          )
        FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_EVICTED_OUTPUT ->
          setOf(
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED,
            State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
          )
        FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_UNSPECIFIED,
        FailureReason.UNRECOGNIZED -> error("failure_reason was normalized")
      }

    val transitionResult =
      transitionState(
        request.dataProviderResourceId,
        request.rawImpressionUploadResourceId,
        request.rawImpressionUploadModelLineResourceId,
        request.etag,
        request.requestId,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
        validPreviousStates = validPreviousStates,
        markRequestIdColumn = "MarkFailedRequestId",
        currentMarkRequestId = { it.markFailedRequestId },
        rejectSnapshotConsumer =
          failureReason ==
            FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_PROCESSING_FAILURE,
      ) {
        set("ErrorMessage").to(request.errorMessage)
        set("FailureReason").to(failureReason)
        set("EvictionOperationId").to(request.evictionOperationId.ifEmpty { null })
        set("RecoveryAction").to(request.recoveryAction)
        set("RecoveryPredecessorRawImpressionUploadResourceId")
          .to(request.recoveryPredecessorRawImpressionUploadResourceId.ifEmpty { null })
      }
    // On an AIP-155 replay the stored (first) error_message is authoritative and returned
    // as-is;
    // only a fresh transition adopts this request's error_message (the row read before the
    // write
    // does not yet reflect it).
    return if (transitionResult.isReplay) {
      transitionResult.modelLine
    } else {
      transitionResult.modelLine.copy {
        errorMessage = request.errorMessage
        failureAttemptId = request.requestId
        this.failureReason = failureReason
        evictionOperationId = request.evictionOperationId
        recoveryAction = request.recoveryAction
        recoveryPredecessorRawImpressionUploadResourceId =
          request.recoveryPredecessorRawImpressionUploadResourceId
      }
    }
  }

  private fun validateRecoveryFields(
    request: MarkRawImpressionUploadModelLineFailedRequest,
    failureReason: FailureReason,
  ) {
    if (request.recoveryAction == RecoveryAction.UNRECOGNIZED) {
      throw InvalidFieldValueException("recovery_action")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (
      failureReason == FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_EVICTED_OUTPUT
    ) {
      if (request.evictionOperationId.isEmpty()) {
        throw RequiredFieldNotSetException("eviction_operation_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      try {
        UUID.fromString(request.evictionOperationId)
      } catch (e: IllegalArgumentException) {
        throw InvalidFieldValueException("eviction_operation_id", e)
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (
        request.recoveryAction ==
          RecoveryAction.RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_UNSPECIFIED
      ) {
        throw RequiredFieldNotSetException("recovery_action")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    } else if (
      request.evictionOperationId.isNotEmpty() ||
        request.recoveryAction !=
          RecoveryAction.RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_UNSPECIFIED ||
        request.recoveryPredecessorRawImpressionUploadResourceId.isNotEmpty()
    ) {
      throw InvalidFieldValueException("recovery_action")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  /**
   * The outcome of a [transitionState] call.
   *
   * @property modelLine the resulting row
   * @property isReplay true if this was an AIP-155 idempotent replay (this mark's request_id was
   *   already stamped on the row), so [modelLine] is the current committed row, not a re-transition
   */
  private data class TransactionResult(
    val modelLine: RawImpressionUploadModelLine,
    val isReplay: Boolean = false,
  )

  /**
   * Transitions the state of a [RawImpressionUploadModelLine].
   *
   * @throws io.grpc.StatusRuntimeException with INVALID_ARGUMENT if required fields are missing
   * @throws io.grpc.StatusRuntimeException with NOT_FOUND if the resource does not exist
   * @throws io.grpc.StatusRuntimeException with FAILED_PRECONDITION if the current state is invalid
   */
  private suspend fun transitionState(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    rawImpressionUploadModelLineResourceId: String,
    expectedEtag: String,
    requestId: String,
    nextState: State,
    validPreviousStates: Set<State>,
    markRequestIdColumn: String,
    currentMarkRequestId: (RawImpressionUploadModelLineResult) -> String,
    rejectSnapshotConsumer: Boolean = false,
    block: (com.google.cloud.spanner.Mutation.WriteBuilder.() -> Unit)? = null,
  ): TransactionResult {
    if (dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadModelLineResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_model_line_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    try {
      UUID.fromString(requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("request_id", e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=transitionState"))
    val txnResult =
      transactionRunner.run { txn ->
        val current =
          txn.getRawImpressionUploadModelLineByResourceIds(
            dataProviderResourceId,
            rawImpressionUploadResourceId,
            rawImpressionUploadModelLineResourceId,
          )
            ?: throw RawImpressionUploadModelLineNotFoundException(
                dataProviderResourceId,
                rawImpressionUploadResourceId,
                rawImpressionUploadModelLineResourceId,
              )
              .asStatusRuntimeException(Status.Code.NOT_FOUND)

        val result = materializeLegacyCompletion(txn, current)

        // AIP-155 idempotent replay: if this exact mark already ran (this mark's request_id is
        // already stamped on the row), return the resource as-is instead of re-transitioning or
        // throwing FAILED_PRECONDITION on a Pub/Sub redelivery. Matching the request_id is
        // sufficient per AIP-155, even if the resource has since advanced to a later state.
        if (currentMarkRequestId(result) == requestId) {
          return@run TransactionResult(result.rawImpressionUploadModelLine, isReplay = true)
        }

        if (expectedEtag.isEmpty()) {
          throw RequiredFieldNotSetException("etag")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        if (expectedEtag != result.rawImpressionUploadModelLine.etag) {
          throw EtagMismatchException(expectedEtag, result.rawImpressionUploadModelLine.etag)
            .asStatusRuntimeException(Status.Code.ABORTED)
        }

        val currentState = result.rawImpressionUploadModelLine.state
        if (currentState !in validPreviousStates) {
          throw RawImpressionUploadModelLineStateInvalidException(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              rawImpressionUploadModelLineResourceId,
              result.rawImpressionUploadModelLine.state,
              validPreviousStates,
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }

        if (
          currentState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING &&
            nextState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING
        ) {
          val modelLine = result.rawImpressionUploadModelLine
          if (
            !modelLine.poolAssignmentComplete ||
              modelLine.poolOffsetsList.isNotEmpty() ||
              modelLine.hasMaxEventDate() ||
              txn
                .readPoolAssignmentJobs(
                  dataProviderResourceId,
                  rawImpressionUploadResourceId,
                  ListPoolAssignmentJobsRequestKt.filter {
                    cmmsModelLine = modelLine.cmmsModelLine
                  },
                  limit = 1,
                )
                .firstOrNull() == null ||
              txn.countNonSucceededPoolAssignmentJobs(
                dataProviderResourceId,
                result.rawImpressionUploadId,
                modelLine.cmmsModelLine,
              ) != 0L
          ) {
            throw PoolAssignmentNotReadyException(
                dataProviderResourceId,
                rawImpressionUploadResourceId,
                modelLine.cmmsModelLine,
              )
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          }
        }

        if (
          rejectSnapshotConsumer &&
            currentState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING
        ) {
          val consumers =
            txn.findInProgressModelLinesForModelLine(
              dataProviderResourceId,
              result.rawImpressionUploadModelLine.cmmsModelLine,
              excludeRawImpressionUploadId = result.rawImpressionUploadId,
              onlyComputation = true,
            )
          if (consumers.isNotEmpty()) {
            throw RawImpressionUploadModelLineConcurrentException(
                dataProviderResourceId,
                rawImpressionUploadModelLineResourceId,
                result.rawImpressionUploadModelLine.cmmsModelLine,
                nextState,
                consumers.map { it.rawImpressionUploadResourceId to it.state },
              )
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          }
        }

        // FAILED is retryable only when it represents processing failure. This check is in the
        // same transaction as the state change so eviction and retry cannot both win.
        if (
          currentState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED &&
            nextState in PROCESSING_STATES &&
            result.rawImpressionUploadModelLine.failureReason !in RETRYABLE_FAILURE_REASONS
        ) {
          throw RawImpressionUploadModelLineStateInvalidException(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              rawImpressionUploadModelLineResourceId,
              currentState,
              validPreviousStates - State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }

        val permittedEvictionOperationId =
          if (nextState in PROCESSING_STATES) {
            txn.requireProcessingAllowedDuringEviction(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              currentState,
              nextState,
              hasRanked = result.markRankingRequestId.isNotEmpty(),
            )
          } else {
            ""
          }

        if (
          currentState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED &&
            nextState in PROCESSING_STATES &&
            txn
              .getRawImpressionUploadByResourceId(
                dataProviderResourceId,
                rawImpressionUploadResourceId,
              )
              .rawImpressionUpload
              .evictionOperationId
              .isEmpty()
        ) {
          val newerBasis =
            txn.findNewerSnapshotBasis(
              dataProviderResourceId,
              result.rawImpressionUploadModelLine.cmmsModelLine,
              result.rawImpressionUploadId,
            )
          if (newerBasis != null) {
            throw Status.FAILED_PRECONDITION.withDescription(
                "RawImpressionUpload $rawImpressionUploadResourceId retains a rank checkpoint whose " +
                  "cumulative basis was advanced by ${newerBasis.rawImpressionUploadResourceId}; " +
                  "use approved healing to reconcile the checkpoint before retrying"
              )
              .asRuntimeException()
          }
        }

        // Serialize computation per (DataProvider, cmms_model_line): concurrent Phase-1 rankers
        // would corrupt the shared cumulative rank index.
        if (nextState in PROCESSING_STATES) {
          val conflicts =
            txn.findInProgressModelLinesForModelLine(
              dataProviderResourceId,
              result.rawImpressionUploadModelLine.cmmsModelLine,
              excludeRawImpressionUploadId = result.rawImpressionUploadId,
              permittedEvictionOperationId = permittedEvictionOperationId,
              historicalAvailabilityUploads =
                txn.findHistoricalAvailabilityUploads(
                  dataProviderResourceId,
                  result.rawImpressionUploadModelLine.cmmsModelLine,
                  result.rawImpressionUploadId,
                ),
              directLabeling =
                (currentState in
                  setOf(
                    State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED,
                    State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED,
                  ) && nextState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING) ||
                  (currentState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING &&
                    nextState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING),
            )
          if (conflicts.isNotEmpty()) {
            throw RawImpressionUploadModelLineConcurrentException(
                dataProviderResourceId,
                rawImpressionUploadModelLineResourceId,
                result.rawImpressionUploadModelLine.cmmsModelLine,
                nextState,
                conflicts.map { it.rawImpressionUploadResourceId to it.state },
              )
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          }
        }

        val clearError = nextState != State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED

        txn.updateRawImpressionUploadModelLineState(
          dataProviderResourceId,
          result.rawImpressionUploadId,
          result.rawImpressionUploadModelLineId,
          nextState,
        ) {
          if (clearError) set("ErrorMessage").to(null as String?)
          set(markRequestIdColumn).to(requestId)
          block?.invoke(this)
        }

        // Cascade the child transition up to the parent RawImpressionUpload in this same
        // (interleaved) transaction — no separate parent Mark RPC. First child to (re)start
        // processing flips CREATED -> ACTIVE; any child failure flips -> FAILED (non-terminal);
        // -> COMPLETED only once every child is COMPLETED.
        when (nextState) {
          State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED ->
            txn.updateRawImpressionUploadState(
              dataProviderResourceId,
              result.rawImpressionUploadId,
              RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED,
            )
          State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED -> {
            // This line's COMPLETED write is buffered (not visible to the read), so exclude
            // it.
            if (
              txn.countNonCompletedRawImpressionUploadModelLines(
                dataProviderResourceId,
                result.rawImpressionUploadId,
                result.rawImpressionUploadModelLineId,
              ) == 0L
            ) {
              txn.updateRawImpressionUploadState(
                dataProviderResourceId,
                result.rawImpressionUploadId,
                RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED,
              )
            }
          }
          State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
          State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING,
          State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING,
          State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING -> {
            // Guard on CREATED|FAILED so a retry re-activates a FAILED upload, but a
            // processing
            // transition never resurrects a just-set COMPLETED.
            val parentState =
              txn.getRawImpressionUploadState(dataProviderResourceId, result.rawImpressionUploadId)
            if (
              parentState == RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED ||
                parentState == RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED
            ) {
              txn.updateRawImpressionUploadState(
                dataProviderResourceId,
                result.rawImpressionUploadId,
                RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE,
              )
            }
          }
          else -> {}
        }
        TransactionResult(
          result.rawImpressionUploadModelLine.copy { if (clearError) clearErrorMessage() }
        )
      }

    // Carry the replay flag in the transaction's return value (not a var mutated inside the
    // lambda)
    // so it stays correct across Spanner ABORTED retries, matching SpannerRankerJobService /
    // SpannerVidLabelingJobService. isReplay=true returns the row as already committed
    // (possibly in
    // a later state); otherwise stamp the commit timestamp and etag onto the just-transitioned
    // row.
    if (txnResult.isReplay) {
      return txnResult
    }
    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return TransactionResult(
      txnResult.modelLine.copy {
        state = nextState
        updateTime = commitTimestamp
        etag = ETags.computeETag(commitTimestamp.toInstant())
      }
    )
  }

  private suspend fun AsyncDatabaseClient.ReadContext.requireRegistrationAllowedDuringEviction(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
  ) {
    val operationId = getVidLabelingEvictionOperationId(dataProviderResourceId) ?: return
    val upload =
      getRawImpressionUploadByResourceId(dataProviderResourceId, rawImpressionUploadResourceId)
        .rawImpressionUpload
    if (
      upload.processingDeferred ||
        upload.evictionOperationId == operationId ||
        getImpressionDeletionFencePolicy(dataProviderResourceId, operationId) != null
    )
      return
    throw Status.FAILED_PRECONDITION.withDescription(
        "VID-labeling eviction $operationId is in progress for DataProvider " +
          dataProviderResourceId
      )
      .asRuntimeException()
  }

  private suspend fun AsyncDatabaseClient.TransactionContext.requireProcessingAllowedDuringEviction(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    currentState: State,
    nextState: State,
    hasRanked: Boolean,
  ): String {
    val fence = getVidLabelingEvictionFence(dataProviderResourceId)
    val result =
      getRawImpressionUploadByResourceId(dataProviderResourceId, rawImpressionUploadResourceId)
    val upload = result.rawImpressionUpload
    val deletionCutoff = getImpressionDeletionCutoff(dataProviderResourceId)
    if (currentState !in PROCESSING_STATES && result.isHeldForImpressionDeletion(deletionCutoff)) {
      throw Status.FAILED_PRECONDITION.withDescription(
          "RawImpressionUpload $rawImpressionUploadResourceId is held for impression deletion"
        )
        .asRuntimeException()
    }
    val policy =
      fence?.let {
        getImpressionDeletionFencePolicy(dataProviderResourceId, it.evictionOperationId)
      }
    val startsRankWork =
      currentState !in RANK_WRITING_STATES &&
        (nextState in RANK_WRITING_STATES ||
          (nextState == State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING && hasRanked))
    if (
      startsRankWork &&
        (policy ?: getApplyingImpressionDeletionFencePolicy(dataProviderResourceId))
          ?.holdsRankWork == true
    ) {
      throw Status.FAILED_PRECONDITION.withDescription(
          "Wait for impression deletion to finish rank cleanup before starting memoized labeling"
        )
        .asRuntimeException()
    }
    if (fence == null) {
      if (upload.processingDeferred) {
        if (
          upload.evictionOperationId.isNotEmpty() ||
            upload.correctionCandidateId.isNotEmpty() ||
            (deletionCutoff == null &&
              (hasVidLabelingHealingDispatchGate(dataProviderResourceId) ||
                hasPendingVidLabelingCorrection(dataProviderResourceId)))
        ) {
          throw Status.FAILED_PRECONDITION.withDescription(
              "RawImpressionUpload $rawImpressionUploadResourceId remains deferred for correction healing"
            )
            .asRuntimeException()
        }
        updateRawImpressionUploadProcessingDeferred(
          dataProviderResourceId,
          result.rawImpressionUploadId,
          false,
        )
      }
      return ""
    }
    if (
      policy != null &&
        upload.registrationComplete &&
        !result.isHeldForImpressionDeletion(policy.cutoff)
    ) {
      return ""
    }
    if (upload.evictionOperationId == fence.evictionOperationId) {
      return fence.evictionOperationId
    }
    if (
      fence.state != VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING &&
        currentState in PROCESSING_STATES
    ) {
      return ""
    }
    throw Status.FAILED_PRECONDITION.withDescription(
        "RawImpressionUpload $rawImpressionUploadResourceId is waiting for VID-labeling " +
          "eviction ${fence.evictionOperationId} to complete"
      )
      .asRuntimeException()
  }

  /**
   * Validates a [CreateRawImpressionUploadModelLineRequest].
   *
   * @throws RequiredFieldNotSetException if required fields are missing
   * @throws InvalidFieldValueException if field values are invalid
   */
  private fun validateCreateRequest(request: CreateRawImpressionUploadModelLineRequest) {
    if (request.requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
    }
    try {
      UUID.fromString(request.requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("request_id", e)
    }

    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
    }
    if (!request.hasRawImpressionUploadModelLine()) {
      throw RequiredFieldNotSetException("raw_impression_upload_model_line")
    }
    if (request.rawImpressionUploadModelLine.cmmsModelLine.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_model_line.cmms_model_line")
    }
  }

  private fun validateResourceIdsAndRequestId(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    rawImpressionUploadModelLineResourceId: String,
    requestId: String,
  ) {
    if (dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadModelLineResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_model_line_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    try {
      UUID.fromString(requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("request_id", e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  private fun validateDate(year: Int, month: Int, day: Int, fieldName: String) {
    try {
      LocalDate.of(year, month, day)
    } catch (e: RuntimeException) {
      throw InvalidFieldValueException(fieldName, e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  companion object {
    private const val RAW_IMPRESSION_UPLOAD_MODEL_LINE_RESOURCE_ID_PREFIX = "riuml"
    private const val MAX_PAGE_SIZE = 100
    private const val MAX_BATCH_SIZE = 50
    private const val DEFAULT_PAGE_SIZE = 50

    private val RANK_WRITING_STATES =
      setOf(
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING,
      )

    private val PROCESSING_STATES =
      setOf(
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING,
        State.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
      )

    private val RETRYABLE_FAILURE_REASONS =
      setOf(
        FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_UNSPECIFIED,
        FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_PROCESSING_FAILURE,
      )
  }
}
