/*
 * Copyright 2024 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.securecomputation.controlplane.v1alpha

import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import java.io.IOException
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.common.api.ResourceIds
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsPageToken
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsRequest as InternalListWorkItemsRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsRequestKt as InternalListWorkItemsRequestKt
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsResponse as InternalListWorkItemsResponse
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem as InternalWorkItem
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItemsGrpcKt.WorkItemsCoroutineStub as InternalWorkItemsCoroutineStub
import org.wfanet.measurement.internal.securecomputation.controlplane.createWorkItemRequest as internalCreateWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ensureWorkItemRequest as internalEnsureWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.failWorkItemRequest as internalFailWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.getWorkItemRequest as internalGetWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.listWorkItemsRequest as internalListWorkItemsRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.retryWorkItemRequest as internalRetryWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.workItem as internalWorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.securecomputation.service.InvalidFieldValueException
import org.wfanet.measurement.securecomputation.service.QueueKey
import org.wfanet.measurement.securecomputation.service.QueueNotFoundException
import org.wfanet.measurement.securecomputation.service.RequiredFieldNotSetException
import org.wfanet.measurement.securecomputation.service.WorkItemAlreadyExistsException
import org.wfanet.measurement.securecomputation.service.WorkItemGenerationMismatchException
import org.wfanet.measurement.securecomputation.service.WorkItemInvalidStateException
import org.wfanet.measurement.securecomputation.service.WorkItemKey
import org.wfanet.measurement.securecomputation.service.WorkItemNotFoundException
import org.wfanet.measurement.securecomputation.service.WorkItemPublicationPendingException
import org.wfanet.measurement.securecomputation.service.internal.Errors as InternalErrors

class WorkItemsService(
  private val internalWorkItemsStub: InternalWorkItemsCoroutineStub,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : WorkItemsCoroutineImplBase(coroutineContext) {

  override suspend fun createWorkItem(request: CreateWorkItemRequest): WorkItem {

    if (!request.hasWorkItem()) {
      throw RequiredFieldNotSetException("work_item")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.workItem.queue.isEmpty()) {
      throw RequiredFieldNotSetException("queue")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.workItemId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (!ResourceIds.RFC_1034_REGEX.matches(request.workItemId)) {
      throw InvalidFieldValueException("work_item_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalResponse: InternalWorkItem =
      try {
        internalWorkItemsStub.createWorkItem(
          internalCreateWorkItemRequest {
            this.workItem = internalWorkItem {
              queueResourceId = request.workItem.queue
              workItemResourceId = request.workItemId
              workItemParams = request.workItem.workItemParams
              serializationKey = request.workItem.serializationKey
            }
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.WORK_ITEM_ALREADY_EXISTS ->
            WorkItemAlreadyExistsException(request.workItem.name, e)
              .asStatusRuntimeException(e.status.code)
          InternalErrors.Reason.QUEUE_NOT_FOUND ->
            QueueNotFoundException.fromInternal(e).asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET ->
            RequiredFieldNotSetException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_GENERATION_MISMATCH,
          InternalErrors.Reason.WORK_ITEM_PUBLICATION_PENDING,
          InternalErrors.Reason.QUEUE_NOT_FOUND_FOR_WORK_ITEM,
          InternalErrors.Reason.INVALID_WORK_ITEM_STATE,
          InternalErrors.Reason.WORK_ITEM_NOT_FOUND,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.INVALID_WORK_ITEM_ATTEMPT_STATE,
          null -> backendError(e)
        }
      }

    return internalResponse.toWorkItem()
  }

  override suspend fun ensureWorkItem(request: EnsureWorkItemRequest): WorkItem {
    if (!request.hasWorkItem()) {
      throw RequiredFieldNotSetException("work_item")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.workItem.queue.isEmpty()) {
      throw RequiredFieldNotSetException("queue")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.workItemId.isEmpty()) {
      throw RequiredFieldNotSetException("work_item_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (!ResourceIds.RFC_1034_REGEX.matches(request.workItemId)) {
      throw InvalidFieldValueException("work_item_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalResponse =
      try {
        internalWorkItemsStub.ensureWorkItem(
          internalEnsureWorkItemRequest {
            workItem = internalWorkItem {
              queueResourceId = request.workItem.queue
              workItemResourceId = request.workItemId
              workItemParams = request.workItem.workItemParams
              serializationKey = request.workItem.serializationKey
            }
          }
        )
      } catch (e: StatusException) {
        if (e.status.code == Status.Code.UNIMPLEMENTED) {
          throw e
        }
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.WORK_ITEM_ALREADY_EXISTS ->
            WorkItemAlreadyExistsException("workItems/${request.workItemId}", e)
              .asStatusRuntimeException(e.status.code)
          InternalErrors.Reason.INVALID_WORK_ITEM_STATE ->
            WorkItemInvalidStateException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.WORK_ITEM_PUBLICATION_PENDING ->
            WorkItemPublicationPendingException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.QUEUE_NOT_FOUND ->
            QueueNotFoundException.fromInternal(e).asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET ->
            RequiredFieldNotSetException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_GENERATION_MISMATCH,
          InternalErrors.Reason.QUEUE_NOT_FOUND_FOR_WORK_ITEM,
          InternalErrors.Reason.WORK_ITEM_NOT_FOUND,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.INVALID_WORK_ITEM_ATTEMPT_STATE,
          null -> backendError(e)
        }
      }

    return internalResponse.toWorkItem()
  }

  override suspend fun getWorkItem(request: GetWorkItemRequest): WorkItem {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val key =
      WorkItemKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalResponse: InternalWorkItem =
      try {
        internalWorkItemsStub.getWorkItem(
          internalGetWorkItemRequest { workItemResourceId = key.workItemId }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.WORK_ITEM_NOT_FOUND ->
            WorkItemNotFoundException(request.name, e).asStatusRuntimeException(e.status.code)
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.QUEUE_NOT_FOUND,
          InternalErrors.Reason.QUEUE_NOT_FOUND_FOR_WORK_ITEM,
          InternalErrors.Reason.INVALID_WORK_ITEM_STATE,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.INVALID_WORK_ITEM_ATTEMPT_STATE,
          InternalErrors.Reason.WORK_ITEM_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_GENERATION_MISMATCH,
          InternalErrors.Reason.WORK_ITEM_PUBLICATION_PENDING,
          null -> backendError(e)
        }
      }

    return internalResponse.toWorkItem()
  }

  override suspend fun listWorkItems(request: ListWorkItemsRequest): ListWorkItemsResponse {
    if (request.pageSize < 0) {
      throw InvalidFieldValueException("page_size") { fieldName -> "$fieldName cannot be negative" }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val pageSize =
      when {
        request.pageSize == 0 -> DEFAULT_PAGE_SIZE
        request.pageSize > MAX_PAGE_SIZE -> MAX_PAGE_SIZE
        else -> request.pageSize
      }

    val internalPageToken: ListWorkItemsPageToken? =
      if (request.pageToken.isEmpty()) {
        null
      } else {
        try {
          ListWorkItemsPageToken.parseFrom(request.pageToken.base64UrlDecode())
        } catch (e: IOException) {
          throw InvalidFieldValueException("page_token", e)
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }

    val queueIds: List<String> =
      request.filter.queueInList.map { queue ->
        QueueKey.fromName(queue)?.queueId
          ?: throw InvalidFieldValueException("filter.queue_in") { fieldName ->
              "$fieldName must contain Queue resource names"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    if (
      request.filter.stateInList.any {
        it == WorkItem.State.STATE_UNSPECIFIED || it == WorkItem.State.UNRECOGNIZED
      }
    ) {
      throw InvalidFieldValueException("filter.state_in")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val internalFilter =
      InternalListWorkItemsRequestKt.filter {
        queueResourceIds += queueIds.distinct().sorted()
        states +=
          request.filter.stateInList.map { it.toInternalState() }.distinct().sortedBy { it.number }
        excludeTerminal = request.filter.excludeTerminal
      }
    // A page token continues only the listing that issued it.
    if (internalPageToken != null && internalPageToken.filter != internalFilter) {
      throw InvalidFieldValueException("page_token") { fieldName ->
          "$fieldName does not match filter"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalResponse: InternalListWorkItemsResponse =
      try {
        internalWorkItemsStub.listWorkItems(
          internalListWorkItemsRequest {
            this.pageSize = pageSize
            if (internalPageToken != null) {
              pageToken = internalPageToken
            }
            if (internalFilter != InternalListWorkItemsRequest.Filter.getDefaultInstance()) {
              filter = internalFilter
            }
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.QUEUE_NOT_FOUND -> {
            val queueId: String =
              InternalErrors.parseMetadata(requireNotNull(e.errorInfo))
                .getValue(InternalErrors.Metadata.QUEUE_RESOURCE_ID)
            QueueNotFoundException(QueueKey(queueId).toName(), e)
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
          }
          InternalErrors.Reason.INVALID_FIELD_VALUE -> {
            val fieldName = e.errorInfo?.metadataMap?.get(InternalErrors.Metadata.FIELD_NAME.key)
            if (fieldName == "page_token" && e.status.code == Status.Code.INVALID_ARGUMENT) {
              InvalidFieldValueException("page_token", e) { "$it does not match filter" }
                .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
            } else {
              backendError(e)
            }
          }
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.QUEUE_NOT_FOUND_FOR_WORK_ITEM,
          InternalErrors.Reason.INVALID_WORK_ITEM_STATE,
          InternalErrors.Reason.WORK_ITEM_NOT_FOUND,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_NOT_FOUND,
          InternalErrors.Reason.INVALID_WORK_ITEM_ATTEMPT_STATE,
          InternalErrors.Reason.WORK_ITEM_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_GENERATION_MISMATCH,
          InternalErrors.Reason.WORK_ITEM_PUBLICATION_PENDING,
          null -> backendError(e)
        }
      }

    return listWorkItemsResponse {
      workItems += internalResponse.workItemsList.map { it.toWorkItem() }
      if (internalResponse.hasNextPageToken()) {
        nextPageToken = internalResponse.nextPageToken.toByteString().base64UrlEncode()
      }
    }
  }

  override suspend fun failWorkItem(request: FailWorkItemRequest): WorkItem {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val key =
      WorkItemKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.hasExpectedWorkItemGeneration() && request.expectedWorkItemGeneration < 1L) {
      throw InvalidFieldValueException("expected_work_item_generation") { fieldName ->
          "$fieldName must be at least 1"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalResponse: InternalWorkItem =
      try {
        internalWorkItemsStub.failWorkItem(
          internalFailWorkItemRequest {
            workItemResourceId = key.workItemId
            if (request.hasExpectedWorkItemGeneration()) {
              expectedWorkItemGeneration = request.expectedWorkItemGeneration
            }
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.WORK_ITEM_NOT_FOUND ->
            WorkItemNotFoundException(request.name, e).asStatusRuntimeException(e.status.code)
          InternalErrors.Reason.WORK_ITEM_GENERATION_MISMATCH ->
            WorkItemGenerationMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.INVALID_WORK_ITEM_STATE ->
            WorkItemInvalidStateException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.WORK_ITEM_PUBLICATION_PENDING ->
            WorkItemPublicationPendingException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.QUEUE_NOT_FOUND,
          InternalErrors.Reason.QUEUE_NOT_FOUND_FOR_WORK_ITEM,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.INVALID_WORK_ITEM_ATTEMPT_STATE,
          InternalErrors.Reason.WORK_ITEM_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_ALREADY_EXISTS,
          null -> backendError(e)
        }
      }

    return internalResponse.toWorkItem()
  }

  override suspend fun retryWorkItem(request: RetryWorkItemRequest): WorkItem {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.hasExpectedWorkItemGeneration() && request.expectedWorkItemGeneration < 1L) {
      throw InvalidFieldValueException("expected_work_item_generation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val key =
      WorkItemKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalResponse =
      try {
        internalWorkItemsStub.retryWorkItem(
          internalRetryWorkItemRequest {
            workItemResourceId = key.workItemId
            if (request.hasExpectedWorkItemGeneration()) {
              expectedWorkItemGeneration = request.expectedWorkItemGeneration
            }
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.WORK_ITEM_NOT_FOUND ->
            WorkItemNotFoundException(request.name, e).asStatusRuntimeException(e.status.code)
          InternalErrors.Reason.INVALID_WORK_ITEM_STATE ->
            WorkItemInvalidStateException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.WORK_ITEM_PUBLICATION_PENDING ->
            WorkItemPublicationPendingException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.WORK_ITEM_GENERATION_MISMATCH ->
            WorkItemGenerationMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.QUEUE_NOT_FOUND,
          InternalErrors.Reason.QUEUE_NOT_FOUND_FOR_WORK_ITEM,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.INVALID_WORK_ITEM_ATTEMPT_STATE,
          InternalErrors.Reason.WORK_ITEM_ALREADY_EXISTS,
          InternalErrors.Reason.WORK_ITEM_ATTEMPT_ALREADY_EXISTS,
          null -> backendError(e)
        }
      }

    return internalResponse.toWorkItem()
  }

  private fun backendError(cause: StatusException): StatusRuntimeException {
    val status =
      if (cause.status.code == Status.Code.UNAVAILABLE) Status.UNAVAILABLE else Status.INTERNAL
    return status.withCause(cause).asRuntimeException()
  }

  companion object {
    private const val DEFAULT_PAGE_SIZE = 50
    private const val MAX_PAGE_SIZE = 100
  }
}

private fun WorkItem.State.toInternalState(): InternalWorkItem.State =
  when (this) {
    WorkItem.State.QUEUED -> InternalWorkItem.State.QUEUED
    WorkItem.State.RUNNING -> InternalWorkItem.State.RUNNING
    WorkItem.State.SUCCEEDED -> InternalWorkItem.State.SUCCEEDED
    WorkItem.State.FAILED -> InternalWorkItem.State.FAILED
    WorkItem.State.STATE_UNSPECIFIED,
    WorkItem.State.UNRECOGNIZED -> error("Unsupported state filter: $this")
  }
