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
import com.google.type.Date
import io.grpc.Status
import java.security.MessageDigest
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectIndexed
import kotlinx.coroutines.flow.map
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.api.ETags
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.PoolAssignmentJobResult
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.countNonSucceededPoolAssignmentJobs
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.countPoolAssignmentJobSiblingsSucceededAfter
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findPoolAssignmentJobByRequestId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findPoolAssignmentJobsByRequestIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getPoolAssignmentJobByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadIdForPoolAssignment
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadModelLineMergeState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getSucceededPoolAssignmentJobDek
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertPoolAssignmentJob
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.materializeLegacyPoolAssignmentCompletion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.persistPoolAssignmentJobCompletion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.poolAssignmentJobExists
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readPoolAssignmentJobs
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updatePoolAssignmentJobState
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadModelLineMergedOutputs
import org.wfanet.measurement.edpaggregator.service.internal.EtagMismatchException
import org.wfanet.measurement.edpaggregator.service.internal.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.internal.PoolAssignmentJobAlreadyExistsException
import org.wfanet.measurement.edpaggregator.service.internal.PoolAssignmentJobNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.PoolAssignmentJobStateInvalidException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RequiredFieldNotSetException
import org.wfanet.measurement.gcloud.common.toCloudDate
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.toProtoBytes
import org.wfanet.measurement.internal.edpaggregator.BatchCreatePoolAssignmentJobsRequest
import org.wfanet.measurement.internal.edpaggregator.BatchCreatePoolAssignmentJobsResponse
import org.wfanet.measurement.internal.edpaggregator.CreatePoolAssignmentJobRequest
import org.wfanet.measurement.internal.edpaggregator.GetPoolAssignmentJobRequest
import org.wfanet.measurement.internal.edpaggregator.ListPoolAssignmentJobsPageTokenKt
import org.wfanet.measurement.internal.edpaggregator.ListPoolAssignmentJobsRequest
import org.wfanet.measurement.internal.edpaggregator.ListPoolAssignmentJobsResponse
import org.wfanet.measurement.internal.edpaggregator.MarkPoolAssignmentJobFailedRequest
import org.wfanet.measurement.internal.edpaggregator.MarkPoolAssignmentJobSucceededRequest
import org.wfanet.measurement.internal.edpaggregator.MarkPoolAssignmentJobSucceededResponse
import org.wfanet.measurement.internal.edpaggregator.MarkPoolAssignmentJobSucceededResponseKt
import org.wfanet.measurement.internal.edpaggregator.PoolAssignmentJob
import org.wfanet.measurement.internal.edpaggregator.PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.PoolAssignmentState as State
import org.wfanet.measurement.internal.edpaggregator.batchCreatePoolAssignmentJobsResponse
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.listPoolAssignmentJobsPageToken
import org.wfanet.measurement.internal.edpaggregator.listPoolAssignmentJobsResponse
import org.wfanet.measurement.internal.edpaggregator.markPoolAssignmentJobSucceededRequest
import org.wfanet.measurement.internal.edpaggregator.markPoolAssignmentJobSucceededResponse

class SpannerPoolAssignmentJobService(
  private val databaseClient: AsyncDatabaseClient,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  private val idGenerator: IdGenerator = IdGenerator.Default,
) : PoolAssignmentJobServiceCoroutineImplBase(coroutineContext) {

  override suspend fun createPoolAssignmentJob(
    request: CreatePoolAssignmentJobRequest
  ): PoolAssignmentJob {
    try {
      validateCreateRequest(request)
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val job = request.poolAssignmentJob

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=createPoolAssignmentJob"))
    val createdJob: PoolAssignmentJob =
      try {
        transactionRunner.run { txn ->
          // request_id is REQUIRED (validated above), so always attempt the idempotent replay.
          val existing =
            txn.findPoolAssignmentJobByRequestId(
              job.dataProviderResourceId,
              job.rawImpressionUploadResourceId,
              request.requestId,
            )
          if (existing != null) {
            if (
              existing.poolAssignmentJob.cmmsModelLine != job.cmmsModelLine ||
                existing.poolAssignmentJob.shardIndex != job.shardIndex
            ) {
              throw PoolAssignmentJobAlreadyExistsException()
                .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
            }
            return@run existing.poolAssignmentJob
          }

          val rawImpressionUploadId =
            txn.getRawImpressionUploadIdForPoolAssignment(
              job.dataProviderResourceId,
              job.rawImpressionUploadResourceId,
            )
              ?: throw RawImpressionUploadNotFoundException(
                  job.dataProviderResourceId,
                  job.rawImpressionUploadResourceId,
                )
                .asStatusRuntimeException(Status.Code.NOT_FOUND)

          txn.materializeLegacyPoolAssignmentCompletion(
            job.dataProviderResourceId,
            rawImpressionUploadId,
            job.cmmsModelLine,
          )
          val poolAssignmentJobId =
            idGenerator.generateNewId { id ->
              txn.poolAssignmentJobExists(job.dataProviderResourceId, rawImpressionUploadId, id)
            }

          val resourceId = "$POOL_ASSIGNMENT_JOB_RESOURCE_ID_PREFIX-${UUID.randomUUID()}"

          txn.insertPoolAssignmentJob(
            rawImpressionUploadId = rawImpressionUploadId,
            poolAssignmentJobId = poolAssignmentJobId,
            poolAssignmentJobResourceId = resourceId,
            dataProviderResourceId = job.dataProviderResourceId,
            cmmsModelLine = job.cmmsModelLine,
            shardIndex = job.shardIndex.toLong(),
            createRequestId = request.requestId,
          )

          job.copy {
            poolAssignmentJobResourceId = resourceId
            state = State.POOL_ASSIGNMENT_STATE_CREATED
            clearCreateTime()
            clearUpdateTime()
          }
        }
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw PoolAssignmentJobAlreadyExistsException(e)
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        }
        throw e
      }

    return if (createdJob.hasCreateTime()) {
      createdJob
    } else {
      val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
      createdJob.copy {
        createTime = commitTimestamp
        updateTime = commitTimestamp
        etag = ETags.computeETag(commitTimestamp.toInstant())
      }
    }
  }

  override suspend fun batchCreatePoolAssignmentJobs(
    request: BatchCreatePoolAssignmentJobsRequest
  ): BatchCreatePoolAssignmentJobsResponse {
    if (request.requestsList.size > MAX_BATCH_SIZE) {
      throw InvalidFieldValueException("requests") {
          "$it must contain at most $MAX_BATCH_SIZE elements"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.requestsList.isEmpty()) {
      return BatchCreatePoolAssignmentJobsResponse.getDefaultInstance()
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
    val seenModelLineShards = mutableSetOf<Pair<String, Int>>()

    request.requestsList.forEachIndexed { index, subRequest ->
      if (!subRequest.hasPoolAssignmentJob()) {
        throw RequiredFieldNotSetException("requests[$index].pool_assignment_job")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (subRequest.poolAssignmentJob.cmmsModelLine.isEmpty()) {
        throw RequiredFieldNotSetException("requests[$index].pool_assignment_job.cmms_model_line")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      if (
        !seenModelLineShards.add(
          subRequest.poolAssignmentJob.cmmsModelLine to subRequest.poolAssignmentJob.shardIndex
        )
      ) {
        throw InvalidFieldValueException("requests[$index].pool_assignment_job.shard_index") {
            "Duplicate (cmms_model_line, shard_index) in batch"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      val requestId = subRequest.requestId
      if (requestId.isEmpty()) {
        throw RequiredFieldNotSetException("requests[$index].request_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      try {
        UUID.fromString(requestId)
      } catch (e: IllegalArgumentException) {
        throw InvalidFieldValueException("requests[$index].request_id", e)
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!requestIdSet.add(requestId)) {
        throw InvalidFieldValueException("requests[$index].request_id") {
            "Duplicate request_id $requestId in batch"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=batchCreatePoolAssignmentJobs"))

    val results: List<PoolAssignmentJob> =
      try {
        transactionRunner.run { txn ->
          val rawImpressionUploadId =
            txn.getRawImpressionUploadIdForPoolAssignment(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
            )
              ?: throw RawImpressionUploadNotFoundException(
                  dataProviderResourceId,
                  rawImpressionUploadResourceId,
                )
                .asStatusRuntimeException(Status.Code.NOT_FOUND)

          val existingByRequestId: Map<String, PoolAssignmentJobResult> =
            txn.findPoolAssignmentJobsByRequestIds(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              // request_id is REQUIRED per element (validated above).
              request.requestsList.map { it.requestId },
            )

          val newModelLines =
            request.requestsList
              .filter { it.requestId !in existingByRequestId }
              .map { it.poolAssignmentJob.cmmsModelLine }
              .distinct()
          for (modelLine in newModelLines) {
            txn.materializeLegacyPoolAssignmentCompletion(
              dataProviderResourceId,
              rawImpressionUploadId,
              modelLine,
            )
          }
          request.requestsList.map { subRequest ->
            val existing = existingByRequestId[subRequest.requestId]
            if (existing != null) {
              if (
                existing.poolAssignmentJob.cmmsModelLine !=
                  subRequest.poolAssignmentJob.cmmsModelLine ||
                  existing.poolAssignmentJob.shardIndex != subRequest.poolAssignmentJob.shardIndex
              ) {
                throw PoolAssignmentJobAlreadyExistsException()
                  .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
              }
              existing.poolAssignmentJob
            } else {
              val poolAssignmentJobId =
                idGenerator.generateNewId { id ->
                  txn.poolAssignmentJobExists(dataProviderResourceId, rawImpressionUploadId, id)
                }

              val resourceId = "$POOL_ASSIGNMENT_JOB_RESOURCE_ID_PREFIX-${UUID.randomUUID()}"

              txn.insertPoolAssignmentJob(
                rawImpressionUploadId = rawImpressionUploadId,
                poolAssignmentJobId = poolAssignmentJobId,
                poolAssignmentJobResourceId = resourceId,
                dataProviderResourceId = dataProviderResourceId,
                cmmsModelLine = subRequest.poolAssignmentJob.cmmsModelLine,
                shardIndex = subRequest.poolAssignmentJob.shardIndex.toLong(),
                createRequestId = subRequest.requestId,
              )

              subRequest.poolAssignmentJob.copy {
                this.dataProviderResourceId = dataProviderResourceId
                this.rawImpressionUploadResourceId = rawImpressionUploadResourceId
                poolAssignmentJobResourceId = resourceId
                state = State.POOL_ASSIGNMENT_STATE_CREATED
                clearCreateTime()
                clearUpdateTime()
              }
            }
          }
        }
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw PoolAssignmentJobAlreadyExistsException(e)
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        }
        throw e
      }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return batchCreatePoolAssignmentJobsResponse {
      poolAssignmentJobs +=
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

  override suspend fun getPoolAssignmentJob(
    request: GetPoolAssignmentJobRequest
  ): PoolAssignmentJob {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.poolAssignmentJobResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("pool_assignment_job_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    return databaseClient.singleUse().use { txn ->
      txn
        .getPoolAssignmentJobByResourceId(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.poolAssignmentJobResourceId,
        )
        ?.poolAssignmentJob
        ?: throw PoolAssignmentJobNotFoundException(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            request.poolAssignmentJobResourceId,
          )
          .asStatusRuntimeException(Status.Code.NOT_FOUND)
    }
  }

  override suspend fun listPoolAssignmentJobs(
    request: ListPoolAssignmentJobsRequest
  ): ListPoolAssignmentJobsResponse {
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
      val rows: Flow<PoolAssignmentJobResult> =
        txn.readPoolAssignmentJobs(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId.ifEmpty { null },
          filter = if (request.hasFilter()) request.filter else null,
          limit = pageSize + 1,
          after = after,
        )

      return listPoolAssignmentJobsResponse {
        rows
          .map { it.poolAssignmentJob }
          .collectIndexed { index, item ->
            if (index == pageSize) {
              val lastIncluded = poolAssignmentJobs.last()
              nextPageToken = listPoolAssignmentJobsPageToken {
                this.after =
                  ListPoolAssignmentJobsPageTokenKt.after {
                    createTime = lastIncluded.createTime
                    poolAssignmentJobResourceId = lastIncluded.poolAssignmentJobResourceId
                  }
              }
            } else {
              poolAssignmentJobs += item
            }
          }
      }
    }
  }

  /**
   * Marks a [PoolAssignmentJob] SUCCEEDED.
   *
   * `request_id` is REQUIRED: a retry with the same `request_id` replays the original response
   * without re-transitioning the resource (AIP-155), so a Pub/Sub redelivery of the mark stays
   * idempotent instead of surfacing `FAILED_PRECONDITION` against the already-SUCCEEDED row.
   */
  override suspend fun markPoolAssignmentJobSucceeded(
    request: MarkPoolAssignmentJobSucceededRequest
  ): MarkPoolAssignmentJobSucceededResponse {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.poolAssignmentJobResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("pool_assignment_job_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.etag.isEmpty()) {
      throw RequiredFieldNotSetException("etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    try {
      UUID.fromString(request.requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("request_id", e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.poolOffsetsCount > 0 && !request.hasEncryptedDek()) {
      throw RequiredFieldNotSetException("encrypted_dek")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val inputFingerprint = request.inputFingerprint()

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=markPoolAssignmentJobSucceeded"))

    data class TransactionResult(
      val updatedJob: PoolAssignmentJob,
      val isLastShard: Boolean,
      val poolOffsets: List<Long>,
      val maxEventDate: Date? = null,
      val isReplay: Boolean = false,
    )

    val txnResult: TransactionResult =
      transactionRunner.run { txn ->
        val result =
          txn.getPoolAssignmentJobByResourceId(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            request.poolAssignmentJobResourceId,
          )
            ?: throw PoolAssignmentJobNotFoundException(
                request.dataProviderResourceId,
                request.rawImpressionUploadResourceId,
                request.poolAssignmentJobResourceId,
              )
              .asStatusRuntimeException(Status.Code.NOT_FOUND)

        val currentJob = result.poolAssignmentJob

        if (
          currentJob.state == State.POOL_ASSIGNMENT_STATE_SUCCEEDED &&
            result.markSucceededRequestId == request.requestId
        ) {
          if (result.markSucceededInputFingerprint != inputFingerprint) {
            throw PoolAssignmentJobAlreadyExistsException()
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          }
          val storedLastShard = result.lastShard
          if (storedLastShard != null) {
            return@run TransactionResult(
              currentJob,
              isLastShard = storedLastShard,
              poolOffsets = result.lastShardPoolOffsets,
              maxEventDate = result.lastShardMaxEventDate,
              isReplay = true,
            )
          }
          txn.materializeLegacyPoolAssignmentCompletion(
            request.dataProviderResourceId,
            result.rawImpressionUploadId,
            currentJob.cmmsModelLine,
          )
          // Legacy writers did not retain replay data. Materialize it once using their
          // ordered completion history; later replays only read the stored outcome.
          val wasLastShard =
            txn.countNonSucceededPoolAssignmentJobs(
              request.dataProviderResourceId,
              result.rawImpressionUploadId,
              currentJob.cmmsModelLine,
            ) == 0L &&
              txn.countPoolAssignmentJobSiblingsSucceededAfter(
                request.dataProviderResourceId,
                result.rawImpressionUploadId,
                currentJob.cmmsModelLine,
                result.poolAssignmentJobId,
                currentJob.updateTime,
              ) == 0L
          // On replay the merged outputs are already persisted (committed by the original
          // mark), so re-read them from the parent model line.
          val mergeState =
            if (wasLastShard) {
              txn.getRawImpressionUploadModelLineMergeState(
                request.dataProviderResourceId,
                result.rawImpressionUploadId,
                currentJob.cmmsModelLine,
              )
            } else {
              null
            }
          txn.persistPoolAssignmentJobCompletion(
            request.dataProviderResourceId,
            result.rawImpressionUploadId,
            result.poolAssignmentJobId,
            wasLastShard,
            mergeState?.poolOffsets ?: emptyList(),
            mergeState?.maxEventDate,
          )
          return@run TransactionResult(
            currentJob,
            isLastShard = wasLastShard,
            poolOffsets = mergeState?.poolOffsets ?: emptyList(),
            maxEventDate = mergeState?.maxEventDate,
            isReplay = true,
          )
        }

        if ((request.poolOffsetsCount > 0) != request.hasMaxEventDate()) {
          throw InvalidFieldValueException("max_event_date") { field ->
              "$field must be present exactly when pool_offsets is nonempty"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

        val validPreviousStates =
          setOf(State.POOL_ASSIGNMENT_STATE_CREATED, State.POOL_ASSIGNMENT_STATE_FAILED)
        if (currentJob.state !in validPreviousStates) {
          throw PoolAssignmentJobStateInvalidException(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.poolAssignmentJobResourceId,
              currentJob.state,
              validPreviousStates,
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }

        try {
          EtagMismatchException.check(request.etag, currentJob.etag)
        } catch (e: EtagMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.ABORTED)
        }

        // Merge this shard's pool offsets + max event date into the parent model line's
        // accumulated outputs: read current values, merge in memory (the buffered write below
        // is not visible to reads in this txn), then persist the union/max.
        val mergeState =
          txn.getRawImpressionUploadModelLineMergeState(
            request.dataProviderResourceId,
            result.rawImpressionUploadId,
            currentJob.cmmsModelLine,
          )
            ?: throw IllegalStateException(
              "RawImpressionUploadModelLine not found for upload " +
                "${result.rawImpressionUploadId} model line ${currentJob.cmmsModelLine}"
            )
        val mergedOffsets = (mergeState.poolOffsets + request.poolOffsetsList).distinct().sorted()
        val mergedMaxEventDate =
          maxProtoDate(
            mergeState.maxEventDate,
            if (request.hasMaxEventDate()) request.maxEventDate else null,
          )
        check(mergedOffsets.isNotEmpty() == (mergedMaxEventDate != null)) {
          "Merged pool offsets and ranked event date must be present together"
        }
        // This job is still non-succeeded; it is the final shard iff it is the only
        // remaining non-succeeded row for the (upload, model line).
        val isLastShard =
          txn.countNonSucceededPoolAssignmentJobs(
            request.dataProviderResourceId,
            result.rawImpressionUploadId,
            currentJob.cmmsModelLine,
          ) == 1L

        val jobDek =
          if (request.hasEncryptedDek()) request.encryptedDek
          else if (isLastShard && mergedOffsets.isNotEmpty()) {
            txn.getSucceededPoolAssignmentJobDek(
              request.dataProviderResourceId,
              result.rawImpressionUploadId,
              currentJob.cmmsModelLine,
            ) ?: throw IllegalStateException("Ranked output has no persisted shard DEK")
          } else null
        txn.updatePoolAssignmentJobState(
          dataProviderResourceId = request.dataProviderResourceId,
          rawImpressionUploadId = result.rawImpressionUploadId,
          poolAssignmentJobId = result.poolAssignmentJobId,
          state = State.POOL_ASSIGNMENT_STATE_SUCCEEDED,
        ) {
          set("MarkSucceededRequestId").to(request.requestId)
          set("MarkSucceededInputFingerprint").to(inputFingerprint)
          if (jobDek != null) set("EncryptedDek").toProtoBytes(jobDek)
          set("LastShard").to(isLastShard)
          set("LastShardPoolOffsets").toInt64Array(if (isLastShard) mergedOffsets else emptyList())
          set("LastShardMaxEventDate")
            .to(if (isLastShard) mergedMaxEventDate?.toCloudDate() else null)
          set("ErrorMessage").to(null as String?)
        }

        txn.updateRawImpressionUploadModelLineMergedOutputs(
          request.dataProviderResourceId,
          result.rawImpressionUploadId,
          mergeState.rawImpressionUploadModelLineId,
          mergedOffsets,
          mergedMaxEventDate,
          poolAssignmentComplete = isLastShard,
          mergedDek = if (isLastShard && mergedOffsets.isNotEmpty()) jobDek else null,
        )

        TransactionResult(
          updatedJob =
            currentJob.copy {
              state = State.POOL_ASSIGNMENT_STATE_SUCCEEDED
              clearEncryptedDek()
              if (jobDek != null) encryptedDek = jobDek
              clearErrorMessage()
              clearUpdateTime()
            },
          isLastShard = isLastShard,
          poolOffsets = if (isLastShard) mergedOffsets else emptyList(),
          maxEventDate = if (isLastShard) mergedMaxEventDate else null,
        )
      }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()

    return markPoolAssignmentJobSucceededResponse {
      lastShard = txnResult.isLastShard
      poolAssignmentJob =
        if (txnResult.isReplay) {
          txnResult.updatedJob
        } else {
          txnResult.updatedJob.copy {
            updateTime = commitTimestamp
            etag = ETags.computeETag(commitTimestamp.toInstant())
          }
        }

      if (txnResult.isLastShard) {
        val hasOffsets = txnResult.poolOffsets.isNotEmpty()
        val hasMaxEventDate = txnResult.maxEventDate != null
        check(hasOffsets == hasMaxEventDate) {
          "LastShardResult invariant violated: pool_offsets present=$hasOffsets but " +
            "max_event_date present=$hasMaxEventDate"
        }
        lastShardResult =
          MarkPoolAssignmentJobSucceededResponseKt.lastShardResult {
            poolOffsets += txnResult.poolOffsets
            txnResult.maxEventDate?.let { maxEventDate = it }
          }
      }
    }
  }

  /**
   * Marks a [PoolAssignmentJob] FAILED.
   *
   * `request_id` is REQUIRED: a retry with the same `request_id` replays the original response
   * without re-transitioning the resource (AIP-155). Because `FAILED` is a valid previous state
   * (the CREATED|FAILED self-loop), a Pub/Sub redelivery would otherwise re-stamp a fresh commit
   * timestamp and rotate the etag, breaking a later CAS; the replay short-circuit prevents that.
   */
  override suspend fun markPoolAssignmentJobFailed(
    request: MarkPoolAssignmentJobFailedRequest
  ): PoolAssignmentJob {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.poolAssignmentJobResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("pool_assignment_job_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.etag.isEmpty()) {
      throw RequiredFieldNotSetException("etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    try {
      UUID.fromString(request.requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("request_id", e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=markPoolAssignmentJobFailed"))

    // TODO(world-federation-of-advertisers/cross-media-measurement#4250): Consolidate the
    // inline AIP-155 replay logic in the Mark* RPCs onto a shared request-id helper, as in
    // SpannerRawImpressionUploadModelLineService.transitionState.
    data class TransactionResult(val job: PoolAssignmentJob, val isReplay: Boolean = false)

    val txnResult: TransactionResult =
      transactionRunner.run { txn ->
        val result =
          txn.getPoolAssignmentJobByResourceId(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            request.poolAssignmentJobResourceId,
          )
            ?: throw PoolAssignmentJobNotFoundException(
                request.dataProviderResourceId,
                request.rawImpressionUploadResourceId,
                request.poolAssignmentJobResourceId,
              )
              .asStatusRuntimeException(Status.Code.NOT_FOUND)

        val currentJob = result.poolAssignmentJob

        // AIP-155 idempotent replay: if this exact mark already ran (this MarkFailed's request_id
        // is already stamped on the row), return the resource as-is instead of re-transitioning or
        // throwing FAILED_PRECONDITION on a Pub/Sub redelivery. Matching the request_id alone is
        // sufficient per AIP-155, even if the resource has since advanced to a later state; it also
        // preserves the original error_message, since the update below is skipped.
        if (result.markFailedRequestId == request.requestId) {
          return@run TransactionResult(currentJob, isReplay = true)
        }

        val validPreviousStates =
          setOf(State.POOL_ASSIGNMENT_STATE_CREATED, State.POOL_ASSIGNMENT_STATE_FAILED)
        if (currentJob.state !in validPreviousStates) {
          throw PoolAssignmentJobStateInvalidException(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.poolAssignmentJobResourceId,
              currentJob.state,
              validPreviousStates,
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }

        try {
          EtagMismatchException.check(request.etag, currentJob.etag)
        } catch (e: EtagMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.ABORTED)
        }

        txn.updatePoolAssignmentJobState(
          dataProviderResourceId = request.dataProviderResourceId,
          rawImpressionUploadId = result.rawImpressionUploadId,
          poolAssignmentJobId = result.poolAssignmentJobId,
          state = State.POOL_ASSIGNMENT_STATE_FAILED,
        ) {
          set("MarkFailedRequestId").to(request.requestId)
          set("ErrorMessage").to(request.errorMessage)
        }

        TransactionResult(
          currentJob.copy {
            state = State.POOL_ASSIGNMENT_STATE_FAILED
            errorMessage = request.errorMessage
            clearUpdateTime()
          }
        )
      }

    // isReplay=true returns the row as already committed (possibly in a later state); otherwise
    // stamp the commit timestamp and etag onto the just-transitioned row.
    if (txnResult.isReplay) {
      return txnResult.job
    }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()

    return txnResult.job.copy {
      updateTime = commitTimestamp
      etag = ETags.computeETag(commitTimestamp.toInstant())
    }
  }

  /**
   * Validates a [CreatePoolAssignmentJobRequest].
   *
   * @throws RequiredFieldNotSetException if required fields are missing
   * @throws InvalidFieldValueException if field values are invalid
   */
  private fun validateCreateRequest(request: CreatePoolAssignmentJobRequest) {
    if (!request.hasPoolAssignmentJob()) {
      throw RequiredFieldNotSetException("pool_assignment_job")
    }
    if (request.poolAssignmentJob.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("pool_assignment_job.data_provider_resource_id")
    }
    if (request.poolAssignmentJob.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("pool_assignment_job.raw_impression_upload_resource_id")
    }
    if (request.poolAssignmentJob.cmmsModelLine.isEmpty()) {
      throw RequiredFieldNotSetException("pool_assignment_job.cmms_model_line")
    }
    if (request.requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
    }
    try {
      UUID.fromString(request.requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("request_id", e)
    }
  }

  companion object {
    private const val POOL_ASSIGNMENT_JOB_RESOURCE_ID_PREFIX = "paj"
    private const val MAX_PAGE_SIZE = 100
    private const val MAX_BATCH_SIZE = 50
    private const val DEFAULT_PAGE_SIZE = 50
  }
}

/** Returns the later of two [Date]s by (year, month, day); treats null as "no date". */
private fun maxProtoDate(a: Date?, b: Date?): Date? =
  when {
    a == null -> b
    b == null -> a
    else -> if (a >= b) a else b
  }

/** Compares [Date]s by (year, month, day). */
private operator fun Date.compareTo(other: Date): Int {
  if (year != other.year) return year - other.year
  if (month != other.month) return month - other.month
  return day - other.day
}

/** Fingerprint of the original immutable mark input, independent of etag and offset ordering. */
private fun MarkPoolAssignmentJobSucceededRequest.inputFingerprint(): String {
  val source = this
  val normalizedInput = markPoolAssignmentJobSucceededRequest {
    if (source.hasEncryptedDek()) encryptedDek = source.encryptedDek
    poolOffsets += source.poolOffsetsList.distinct().sorted()
    if (source.hasMaxEventDate()) maxEventDate = source.maxEventDate
  }
  return MessageDigest.getInstance("SHA-256").digest(normalizedInput.toByteArray()).joinToString(
    ""
  ) { byte ->
    "%02x".format(byte.toInt() and 0xff)
  }
}
