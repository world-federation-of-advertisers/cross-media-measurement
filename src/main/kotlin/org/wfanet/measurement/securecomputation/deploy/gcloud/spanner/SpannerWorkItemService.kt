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

package org.wfanet.measurement.securecomputation.deploy.gcloud.spanner

import com.google.cloud.spanner.ErrorCode
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.SpannerException
import io.grpc.Status
import java.time.Clock
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectIndexed
import kotlinx.coroutines.flow.map
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.securecomputation.controlplane.CreateWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.EnsureWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.FailWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.GetWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsPageTokenKt
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsRequestKt
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsResponse
import org.wfanet.measurement.internal.securecomputation.controlplane.ProcessWorkItemDeadLetterRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.RetryWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.internal.securecomputation.controlplane.copy
import org.wfanet.measurement.internal.securecomputation.controlplane.listWorkItemsPageToken
import org.wfanet.measurement.internal.securecomputation.controlplane.listWorkItemsResponse
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem as PublicWorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.WorkItemPublicationResetResult
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.WorkItemResult
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.WorkItemSourceObject
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.activeWorkItemAttemptExists
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.failActiveWorkItemAttempts
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.failWorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.failWorkItemAttempt
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.getActiveWorkItemAttempt
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.getWorkItemByResourceId
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.insertWorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.insertWorkItemPublication
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.prepareSourceObjectWorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.readWorkItems
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.resetWorkItemPublication
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.retryWorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.scheduleWorkItemPublicationIfNeeded
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.workItemIdExists
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.workItemPublicationExists
import org.wfanet.measurement.securecomputation.service.internal.InvalidFieldValueException
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping
import org.wfanet.measurement.securecomputation.service.internal.QueueNotFoundException
import org.wfanet.measurement.securecomputation.service.internal.QueueNotFoundForWorkItem
import org.wfanet.measurement.securecomputation.service.internal.RequiredFieldNotSetException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemAlreadyExistsException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemGenerationMismatchException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemInvalidStateException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemNotFoundException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemPublicationPendingException

class SpannerWorkItemsService(
  private val databaseClient: AsyncDatabaseClient,
  private val queueMapping: QueueMapping,
  private val idGenerator: IdGenerator,
  private val workItemPublicationRunner: WorkItemPublicationRunner,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  private val clock: Clock = Clock.systemUTC(),
) : WorkItemsCoroutineImplBase(coroutineContext) {

  override suspend fun createWorkItem(request: CreateWorkItemRequest): WorkItem {
    if (request.workItem.queueResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("queue_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    if (request.workItem.workItemResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    if (!request.workItem.hasWorkItemParams()) {
      throw RequiredFieldNotSetException("work_item_params")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val queue =
      try {
        getQueueByResourceId(request.workItem.queueResourceId)
      } catch (e: QueueNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      }
    val sourceObject = request.workItem.sourceObject()

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=createWorkItem"))

    val (workItemId, workItem) =
      try {
        transactionRunner.run { txn ->
          val workItemId: Long = idGenerator.generateNewId { id -> txn.workItemIdExists(id) }

          val shouldPublish =
            sourceObject == null || txn.prepareSourceObjectWorkItem(queue.queueId, sourceObject)
          val state: WorkItem.State =
            txn.insertWorkItem(
              workItemId,
              request.workItem.workItemResourceId,
              queue.queueId,
              request.workItem.workItemParams,
              request.workItem.serializationKey,
              sourceObject,
              if (shouldPublish) WorkItem.State.QUEUED else WorkItem.State.SUCCEEDED,
            )
          if (shouldPublish) {
            txn.insertWorkItemPublication(workItemId)
          }

          Pair(
            workItemId,
            request.workItem.copy {
              this.state = state
              generation = INITIAL_GENERATION
            },
          )
        }
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw WorkItemAlreadyExistsException(e)
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        } else {
          throw e
        }
      }

    val commitTimestamp = transactionRunner.getCommitTimestamp().toProto()
    val result =
      workItem.copy {
        createTime = commitTimestamp
        updateTime = commitTimestamp
      }

    if (result.state == WorkItem.State.QUEUED) {
      workItemPublicationRunner.publishWorkItem(workItemId)
    }

    return result
  }

  override suspend fun ensureWorkItem(request: EnsureWorkItemRequest): WorkItem {
    validateWorkItem(request.workItem)
    val queue =
      try {
        getQueueByResourceId(request.workItem.queueResourceId)
      } catch (e: QueueNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      }
    val sourceObject = request.workItem.sourceObject()

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=ensureWorkItem"))
    val ensured =
      try {
        transactionRunner.run { txn ->
          try {
            val existing =
              txn.getWorkItemByResourceId(queueMapping, request.workItem.workItemResourceId)
            if (
              existing.workItem.queueResourceId != request.workItem.queueResourceId ||
                existing.workItem.workItemParams != request.workItem.workItemParams ||
                existing.workItem.serializationKey != request.workItem.serializationKey
            ) {
              throw WorkItemAlreadyExistsException()
            }
            when (existing.workItem.state) {
              WorkItem.State.QUEUED ->
                txn.scheduleWorkItemPublicationIfNeeded(
                  existing.workItemId,
                  existing.workItem.generation,
                  existing.publicationScheduledGeneration,
                )
              WorkItem.State.RUNNING -> Unit
              WorkItem.State.FAILED,
              WorkItem.State.SUCCEEDED,
              WorkItem.State.STATE_UNSPECIFIED,
              WorkItem.State.UNRECOGNIZED ->
                throw WorkItemInvalidStateException(
                  existing.workItem.workItemResourceId,
                  existing.workItem.state,
                )
            }
            EnsuredWorkItem(existing.workItemId, existing.workItem, created = false)
          } catch (e: WorkItemNotFoundException) {
            val workItemId = idGenerator.generateNewId { id -> txn.workItemIdExists(id) }
            val shouldPublish =
              sourceObject == null || txn.prepareSourceObjectWorkItem(queue.queueId, sourceObject)
            val state =
              txn.insertWorkItem(
                workItemId,
                request.workItem.workItemResourceId,
                queue.queueId,
                request.workItem.workItemParams,
                request.workItem.serializationKey,
                sourceObject,
                if (shouldPublish) WorkItem.State.QUEUED else WorkItem.State.SUCCEEDED,
              )
            if (shouldPublish) {
              txn.insertWorkItemPublication(workItemId)
            }
            EnsuredWorkItem(
              workItemId,
              request.workItem.copy {
                this.state = state
                generation = INITIAL_GENERATION
              },
              created = true,
            )
          } catch (e: QueueNotFoundForWorkItem) {
            throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
          } catch (e: WorkItemAlreadyExistsException) {
            throw e.asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          } catch (e: WorkItemInvalidStateException) {
            throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          }
        }
      } catch (e: SpannerException) {
        if (e.errorCode != ErrorCode.ALREADY_EXISTS) {
          throw e
        }
        // Another idempotent producer may have committed the same deterministic resource
        // ID.
        readConcurrentEnsureWinner(request)
      }

    val result =
      if (ensured.created) {
        val commitTimestamp = transactionRunner.getCommitTimestamp().toProto()
        ensured.workItem.copy {
          createTime = commitTimestamp
          updateTime = commitTimestamp
        }
      } else {
        ensured.workItem
      }
    if (result.state == WorkItem.State.QUEUED) {
      workItemPublicationRunner.publishWorkItem(ensured.workItemId)
    }
    return result
  }

  override suspend fun getWorkItem(request: GetWorkItemRequest): WorkItem {

    if (request.workItemResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val workItemResult: WorkItemResult =
      try {
        databaseClient.singleUse().use { txn ->
          txn.getWorkItemByResourceId(queueMapping, request.workItemResourceId)
        }
      } catch (e: WorkItemNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: QueueNotFoundForWorkItem) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      }

    return workItemResult.workItem
  }

  override suspend fun listWorkItems(request: ListWorkItemsRequest): ListWorkItemsResponse {

    if (request.pageSize < 0) {
      throw InvalidFieldValueException("max_page_size") { fieldName ->
        "$fieldName must be non-negative"
      }
    }
    val pageSize =
      if (request.pageSize == 0) {
        DEFAULT_PAGE_SIZE
      } else {
        request.pageSize.coerceAtMost(MAX_PAGE_SIZE)
      }
    if (
      request.filter.statesList.any {
        it == WorkItem.State.STATE_UNSPECIFIED || it == WorkItem.State.UNRECOGNIZED
      }
    ) {
      throw InvalidFieldValueException("filter.states")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val filter =
      ListWorkItemsRequestKt.filter {
        queueResourceIds += request.filter.queueResourceIdsList.distinct().sorted()
        states += request.filter.statesList.distinct().sortedBy { it.number }
        excludeTerminal = request.filter.excludeTerminal
      }
    // A page token continues only the listing that issued it.
    if (request.hasPageToken() && request.pageToken.filter != filter) {
      throw InvalidFieldValueException("page_token") { fieldName ->
          "$fieldName does not match filter"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val after = if (request.hasPageToken()) request.pageToken.after else null
    val queueIds: List<Long> =
      try {
        filter.queueResourceIdsList.map { getQueueByResourceId(it).queueId }
      } catch (e: QueueNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      }
    return databaseClient.singleUse().use { txn ->
      val workItems: Flow<WorkItem> =
        txn
          .readWorkItems(
            queueMapping,
            pageSize + 1,
            after,
            queueIds,
            filter.statesList,
            filter.excludeTerminal,
          )
          .map { it.workItem }
      listWorkItemsResponse {
        workItems.collectIndexed { index, workItem ->
          if (index == pageSize) {
            nextPageToken = listWorkItemsPageToken {
              this.after =
                ListWorkItemsPageTokenKt.after {
                  workItemResourceId =
                    this@listWorkItemsResponse.workItems.last().workItemResourceId
                  createdAfter = this@listWorkItemsResponse.workItems.last().createTime
                }
              if (filter != ListWorkItemsRequest.Filter.getDefaultInstance()) {
                this.filter = filter
              }
            }
          } else {
            this.workItems += workItem
          }
        }
      }
    }
  }

  override suspend fun failWorkItem(request: FailWorkItemRequest): WorkItem {

    if (request.workItemResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.hasExpectedWorkItemGeneration() && request.expectedWorkItemGeneration < 1L) {
      throw InvalidFieldValueException("expected_work_item_generation") { fieldName ->
          "$fieldName must be at least 1"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val expectedGeneration =
      if (request.hasExpectedWorkItemGeneration()) {
        request.expectedWorkItemGeneration
      } else {
        INITIAL_GENERATION
      }

    val transactionRunner: AsyncDatabaseClient.TransactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=failWorkItem"))

    val workItem =
      transactionRunner.run { txn ->
        try {
          val workItemResult = txn.getWorkItemByResourceId(queueMapping, request.workItemResourceId)
          if (workItemResult.workItem.generation != expectedGeneration) {
            throw WorkItemGenerationMismatchException(
              workItemResult.workItem.workItemResourceId,
              expectedGeneration,
              workItemResult.workItem.generation,
            )
          }
          when (workItemResult.workItem.state) {
            WorkItem.State.QUEUED,
            WorkItem.State.RUNNING,
            WorkItem.State.FAILED -> Unit
            WorkItem.State.SUCCEEDED,
            WorkItem.State.STATE_UNSPECIFIED,
            WorkItem.State.UNRECOGNIZED ->
              throw WorkItemInvalidStateException(
                workItemResult.workItem.workItemResourceId,
                workItemResult.workItem.state,
              )
          }
          txn.failActiveWorkItemAttempts(workItemResult.workItemId)
          val state = txn.failWorkItem(workItemResult.workItemId)
          workItemResult.workItem.copy { this.state = state }
        } catch (e: WorkItemNotFoundException) {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        } catch (e: QueueNotFoundForWorkItem) {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        } catch (e: WorkItemGenerationMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        } catch (e: WorkItemInvalidStateException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }
      }
    val result = workItem.copy { updateTime = transactionRunner.getCommitTimestamp().toProto() }
    return result
  }

  override suspend fun retryWorkItem(request: RetryWorkItemRequest): WorkItem {
    if (request.workItemResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.hasExpectedWorkItemGeneration() && request.expectedWorkItemGeneration < 1L) {
      throw InvalidFieldValueException("expected_work_item_generation") { fieldName ->
          "$fieldName must be at least 1"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val expectedGeneration =
      if (request.hasExpectedWorkItemGeneration()) {
        request.expectedWorkItemGeneration
      } else {
        INITIAL_GENERATION
      }

    val transactionRunner = databaseClient.readWriteTransaction(Options.tag("action=retryWorkItem"))
    val (workItemId, workItem) =
      transactionRunner.run { txn ->
        try {
          val result = txn.getWorkItemByResourceId(queueMapping, request.workItemResourceId)
          if (result.workItem.generation != expectedGeneration) {
            throw WorkItemGenerationMismatchException(
              result.workItem.workItemResourceId,
              expectedGeneration,
              result.workItem.generation,
            )
          }
          var resultGeneration = result.workItem.generation
          val state =
            when (result.workItem.state) {
              WorkItem.State.FAILED,
              WorkItem.State.RUNNING -> {
                if (txn.activeWorkItemAttemptExists(result.workItemId)) {
                  throw WorkItemInvalidStateException(
                    result.workItem.workItemResourceId,
                    result.workItem.state,
                  )
                }
                if (txn.workItemPublicationExists(result.workItemId)) {
                  throw WorkItemPublicationPendingException(result.workItem.workItemResourceId)
                }
                resultGeneration++
                txn.retryWorkItem(result.workItemId, result.workItem.generation)
              }
              WorkItem.State.QUEUED -> {
                when (txn.resetWorkItemPublication(result.workItemId, clock.instant())) {
                  WorkItemPublicationResetResult.RESET -> Unit
                  WorkItemPublicationResetResult.LEASED ->
                    throw WorkItemPublicationPendingException(result.workItem.workItemResourceId)
                  WorkItemPublicationResetResult.MISSING -> {
                    val scheduled =
                      txn.scheduleWorkItemPublicationIfNeeded(
                        result.workItemId,
                        result.workItem.generation,
                        result.publicationScheduledGeneration,
                      )
                    if (!scheduled) {
                      resultGeneration++
                      txn.retryWorkItem(result.workItemId, result.workItem.generation)
                    }
                  }
                }
                WorkItem.State.QUEUED
              }
              WorkItem.State.SUCCEEDED,
              WorkItem.State.STATE_UNSPECIFIED,
              WorkItem.State.UNRECOGNIZED ->
                throw WorkItemInvalidStateException(
                  result.workItem.workItemResourceId,
                  result.workItem.state,
                )
            }
          result.workItemId to
            result.workItem.copy {
              this.state = state
              generation = resultGeneration
            }
        } catch (e: WorkItemNotFoundException) {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        } catch (e: QueueNotFoundForWorkItem) {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        } catch (e: WorkItemGenerationMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        } catch (e: WorkItemInvalidStateException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        } catch (e: WorkItemPublicationPendingException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }
      }
    val result = workItem.copy { updateTime = transactionRunner.getCommitTimestamp().toProto() }
    workItemPublicationRunner.publishWorkItem(workItemId)
    return result
  }

  override suspend fun processWorkItemDeadLetter(
    request: ProcessWorkItemDeadLetterRequest
  ): WorkItem {
    if (request.workItemResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.hasExpectedWorkItemGeneration() && request.expectedWorkItemGeneration < 1L) {
      throw InvalidFieldValueException("expected_work_item_generation") { fieldName ->
          "$fieldName must be at least 1"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val expectedGeneration =
      if (request.hasExpectedWorkItemGeneration()) {
        request.expectedWorkItemGeneration
      } else {
        INITIAL_GENERATION
      }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=processWorkItemDeadLetter"))
    val workItem =
      transactionRunner.run { txn ->
        try {
          val result = txn.getWorkItemByResourceId(queueMapping, request.workItemResourceId)
          if (result.workItem.generation != expectedGeneration) {
            throw WorkItemGenerationMismatchException(
              result.workItem.workItemResourceId,
              expectedGeneration,
              result.workItem.generation,
            )
          }

          val activeAttempt = txn.getActiveWorkItemAttempt(result.workItemId)
          val state =
            when (val currentState = result.workItem.state) {
              WorkItem.State.QUEUED,
              WorkItem.State.FAILED -> txn.failWorkItem(result.workItemId)
              WorkItem.State.RUNNING -> {
                if (
                  activeAttempt?.workItemAttempt?.hasLeaseExpirationTime() == true &&
                    activeAttempt.workItemAttempt.leaseExpirationTime
                      .toInstant()
                      .isAfter(clock.instant())
                ) {
                  throw WorkItemInvalidStateException(
                    result.workItem.workItemResourceId,
                    currentState,
                  )
                }
                if (activeAttempt != null) {
                  txn.failWorkItemAttempt(
                    result.workItemId,
                    activeAttempt.workItemAttemptId,
                    "Pub/Sub delivery attempts exhausted",
                  )
                }
                txn.failWorkItem(result.workItemId)
              }
              WorkItem.State.SUCCEEDED,
              WorkItem.State.STATE_UNSPECIFIED,
              WorkItem.State.UNRECOGNIZED ->
                throw WorkItemInvalidStateException(
                  result.workItem.workItemResourceId,
                  currentState,
                )
            }
          result.workItem.copy { this.state = state }
        } catch (e: WorkItemNotFoundException) {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        } catch (e: QueueNotFoundForWorkItem) {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        } catch (e: WorkItemGenerationMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        } catch (e: WorkItemInvalidStateException) {
          throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        }
      }

    return workItem.copy { updateTime = transactionRunner.getCommitTimestamp().toProto() }
  }

  /**
   * Returns the [QueueMapping.Queue] with the specified [queueResourceId].
   *
   * @throws QueueNotFoundException
   */
  private fun getQueueByResourceId(queueResourceId: String): QueueMapping.Queue {
    return queueMapping.getQueueByResourceId(queueResourceId)
      ?: throw QueueNotFoundException(queueResourceId)
  }

  private fun validateWorkItem(workItem: WorkItem) {
    if (workItem.queueResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("queue_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (workItem.workItemResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (!workItem.hasWorkItemParams()) {
      throw RequiredFieldNotSetException("work_item_params")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  private fun WorkItem.sourceObject(): WorkItemSourceObject? {
    if (!workItemParams.`is`(PublicWorkItem.WorkItemParams::class.java)) {
      return null
    }
    val params = workItemParams.unpack(PublicWorkItem.WorkItemParams::class.java)
    if (!params.hasDataPathParams()) {
      return null
    }
    val dataPathParams = params.dataPathParams
    if (dataPathParams.dataPath.length > MAX_SOURCE_DATA_PATH_LENGTH) {
      throw InvalidFieldValueException("work_item_params.data_path_params.data_path")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val sourceMetadataRequired =
      serializationKey.isNotEmpty() ||
        dataPathParams.hasGeneration() ||
        dataPathParams.hasCreateTime()
    if (!sourceMetadataRequired) {
      return null
    }
    if (dataPathParams.dataPath.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_params.data_path_params.data_path")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (!dataPathParams.hasGeneration() || dataPathParams.generation <= 0L) {
      throw InvalidFieldValueException("work_item_params.data_path_params.generation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (!dataPathParams.hasCreateTime()) {
      throw RequiredFieldNotSetException("work_item_params.data_path_params.create_time")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    return WorkItemSourceObject(
      dataPathParams.dataPath,
      dataPathParams.generation,
      dataPathParams.createTime.toInstant(),
    )
  }

  private suspend fun readConcurrentEnsureWinner(request: EnsureWorkItemRequest): EnsuredWorkItem {
    val existing =
      try {
        databaseClient.singleUse().use { txn ->
          txn.getWorkItemByResourceId(queueMapping, request.workItem.workItemResourceId)
        }
      } catch (e: WorkItemNotFoundException) {
        throw WorkItemAlreadyExistsException(e).asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
      } catch (e: QueueNotFoundForWorkItem) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      }
    if (
      existing.workItem.queueResourceId != request.workItem.queueResourceId ||
        existing.workItem.workItemParams != request.workItem.workItemParams ||
        existing.workItem.serializationKey != request.workItem.serializationKey
    ) {
      throw WorkItemAlreadyExistsException().asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
    }
    when (existing.workItem.state) {
      WorkItem.State.QUEUED,
      WorkItem.State.RUNNING -> Unit
      WorkItem.State.FAILED,
      WorkItem.State.SUCCEEDED,
      WorkItem.State.STATE_UNSPECIFIED,
      WorkItem.State.UNRECOGNIZED ->
        throw WorkItemInvalidStateException(
            existing.workItem.workItemResourceId,
            existing.workItem.state,
          )
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }
    return EnsuredWorkItem(existing.workItemId, existing.workItem, created = false)
  }

  private data class EnsuredWorkItem(
    val workItemId: Long,
    val workItem: WorkItem,
    val created: Boolean,
  )

  companion object {
    private const val MAX_PAGE_SIZE = 100
    private const val DEFAULT_PAGE_SIZE = 50
    private const val INITIAL_GENERATION = 1L
    private const val MAX_SOURCE_DATA_PATH_LENGTH = 2048
  }
}
