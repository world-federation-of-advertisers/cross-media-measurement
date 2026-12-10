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

package org.wfanet.measurement.securecomputation.controlplane.v1alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Any
import com.google.protobuf.StringValue
import com.google.protobuf.timestamp
import com.google.rpc.errorInfo
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.never
import org.mockito.kotlin.stub
import org.mockito.kotlin.verifyBlocking
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsPageTokenKt as InternalListWorkItemsPageTokenKt
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsRequest as InternalListWorkItemsRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsRequestKt as InternalListWorkItemsRequestKt
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsResponse as InternalListWorkItemsResponse
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem as InternalWorkItem
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItemsGrpcKt
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItemsGrpcKt.WorkItemsCoroutineStub as InternalWorkItemsCoroutineStub
import org.wfanet.measurement.internal.securecomputation.controlplane.createWorkItemRequest as internalCreateWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ensureWorkItemRequest as internalEnsureWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.failWorkItemRequest as internalFailWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.getWorkItemRequest as internalGetWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.listWorkItemsPageToken as internalListWorkItemsPageToken
import org.wfanet.measurement.internal.securecomputation.controlplane.listWorkItemsRequest as internalListWorkItemsRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.listWorkItemsResponse as internalListWorkItemsResponse
import org.wfanet.measurement.internal.securecomputation.controlplane.retryWorkItemRequest as internalRetryWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.workItem as internalWorkItem
import org.wfanet.measurement.securecomputation.service.Errors
import org.wfanet.measurement.securecomputation.service.internal.InvalidFieldValueException as InternalInvalidFieldValueException
import org.wfanet.measurement.securecomputation.service.internal.QueueNotFoundException as InternalQueueNotFoundException
import org.wfanet.measurement.securecomputation.service.internal.RequiredFieldNotSetException as InternalRequiredFieldNotSetException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemAlreadyExistsException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemGenerationMismatchException as InternalWorkItemGenerationMismatchException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemInvalidStateException as InternalWorkItemInvalidStateException
import org.wfanet.measurement.securecomputation.service.internal.WorkItemNotFoundException

@RunWith(JUnit4::class)
class WorkItemServiceTest {

  private val internalServiceMock = mockService<WorkItemsGrpcKt.WorkItemsCoroutineImplBase>()

  @get:Rule val grpcTestServer = GrpcTestServerRule { addService(internalServiceMock) }

  private lateinit var service: WorkItemsService

  @Before
  fun initService() {
    service = WorkItemsService(InternalWorkItemsCoroutineStub(grpcTestServer.channel))
  }

  @Test
  fun `createWorkItem returns WorkItem`() = runBlocking {
    val internalWorkItem = internalWorkItem {
      workItemResourceId = "workItem"
      queueResourceId = "queueId"
      serializationKey = "data-availability:dataProviders/provider-1"
      state = InternalWorkItem.State.QUEUED
    }
    internalServiceMock.stub { onBlocking { createWorkItem(any()) } doReturn internalWorkItem }

    val request = createWorkItemRequest {
      workItem = workItem {
        name = "workItems/${internalWorkItem.workItemResourceId}"
        queue = "queueId"
        serializationKey = internalWorkItem.serializationKey
      }
      workItemId = "workItem"
    }
    val response = service.createWorkItem(request)

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::createWorkItem,
      )
      .isEqualTo(
        internalCreateWorkItemRequest {
          this.workItem = internalWorkItem {
            queueResourceId = "queueId"
            workItemResourceId = request.workItemId
            workItemParams = Any.getDefaultInstance()
            serializationKey = request.workItem.serializationKey
          }
        }
      )

    assertThat(response)
      .ignoringFields(
        WorkItem.CREATE_TIME_FIELD_NUMBER,
        WorkItem.UPDATE_TIME_FIELD_NUMBER,
        WorkItem.STATE_FIELD_NUMBER,
        WorkItem.GENERATION_FIELD_NUMBER,
      )
      .isEqualTo(request.workItem)
    assertThat(response.state).isEqualTo(WorkItem.State.QUEUED)
    assertThat(response.generation).isEqualTo(1L)
  }

  @Test
  fun `ensureWorkItem returns matching durable WorkItem`() = runBlocking {
    val internalWorkItem = internalWorkItem {
      workItemResourceId = "work-item"
      queueResourceId = "queue-id"
      serializationKey = "data-availability:dataProviders/provider-1"
      state = InternalWorkItem.State.QUEUED
      generation = 1L
    }
    internalServiceMock.stub { onBlocking { ensureWorkItem(any()) } doReturn internalWorkItem }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem {
        queue = "queue-id"
        serializationKey = internalWorkItem.serializationKey
      }
    }

    val response = service.ensureWorkItem(request)

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::ensureWorkItem,
      )
      .isEqualTo(
        internalEnsureWorkItemRequest {
          workItem = internalWorkItem {
            workItemResourceId = "work-item"
            queueResourceId = "queue-id"
            workItemParams = Any.getDefaultInstance()
            serializationKey = request.workItem.serializationKey
          }
        }
      )
    assertThat(response.name).isEqualTo("workItems/work-item")
    assertThat(response.serializationKey).isEqualTo(internalWorkItem.serializationKey)
    assertThat(response.state).isEqualTo(WorkItem.State.QUEUED)
    assertThat(response.generation).isEqualTo(1L)
  }

  @Test
  fun `ensureWorkItem preserves UNIMPLEMENTED from old internal service`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { ensureWorkItem(any()) } doThrow Status.UNIMPLEMENTED.asRuntimeException()
    }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queue-id" }
    }

    val exception = assertFailsWith<StatusException> { service.ensureWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNIMPLEMENTED)
  }

  @Test
  fun `ensureWorkItem maps missing queue from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { ensureWorkItem(any()) } doThrow
        InternalQueueNotFoundException("queues/missing")
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queues/missing" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.ensureWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.QUEUE_NOT_FOUND.name
          metadata[Errors.Metadata.QUEUE.key] = "queues/missing"
        }
      )
  }

  @Test
  fun `ensureWorkItem maps required field error from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { ensureWorkItem(any()) } doThrow
        InternalRequiredFieldNotSetException("work_item_params")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queues/configured" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.ensureWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "work_item_params"
        }
      )
  }

  @Test
  fun `ensureWorkItem throws REQUIRED_FIELD_NOT_SET when workItem is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.ensureWorkItem(ensureWorkItemRequest { workItemId = "work-item" })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "work_item"
        }
      )
  }

  @Test
  fun `ensureWorkItem throws REQUIRED_FIELD_NOT_SET when queue is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.ensureWorkItem(
          ensureWorkItemRequest {
            workItemId = "work-item"
            workItem = workItem {}
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "queue"
        }
      )
  }

  @Test
  fun `ensureWorkItem throws INVALID_FIELD_VALUE when workItemId is malformed`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.ensureWorkItem(
          ensureWorkItemRequest {
            workItemId = "123"
            workItem = workItem { queue = "queue-id" }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "work_item_id"
        }
      )
  }

  @Test
  fun `ensureWorkItem maps immutable conflict from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { ensureWorkItem(any()) } doThrow
        WorkItemAlreadyExistsException().asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
    }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queue-id" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.ensureWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(exception.errorInfo?.reason).isEqualTo(Errors.Reason.WORK_ITEM_ALREADY_EXISTS.name)
    assertThat(exception.errorInfo?.metadataMap?.get(Errors.Metadata.WORK_ITEM.key))
      .isEqualTo("workItems/work-item")
  }

  @Test
  fun `ensureWorkItem maps terminal state from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { ensureWorkItem(any()) } doThrow
        InternalWorkItemInvalidStateException("work-item", InternalWorkItem.State.SUCCEEDED)
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queue-id" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.ensureWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo(Errors.Reason.INVALID_WORK_ITEM_STATE.name)
    assertThat(exception.errorInfo?.metadataMap?.get(Errors.Metadata.WORK_ITEM_STATE.key))
      .isEqualTo(WorkItem.State.SUCCEEDED.name)
  }

  @Test
  fun `createWorkItem throws REQUIRED_FIELD_NOT_SET when workItem is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> { service.createWorkItem(createWorkItemRequest {}) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "work_item"
        }
      )
  }

  @Test
  fun `createWorkItem throws REQUIRED_FIELD_NOT_SET when queue id is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.createWorkItem(createWorkItemRequest { workItem = workItem {} })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "queue"
        }
      )
  }

  @Test
  fun `createWorkItem throws REQUIRED_FIELD_NOT_SET when workItemId id is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.createWorkItem(createWorkItemRequest { workItem = workItem { queue = "queueId" } })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "work_item_id"
        }
      )
  }

  @Test
  fun `createWorkItem throws INVALID_FIELD_VALUE when workItemId is malformed`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.createWorkItem(
          createWorkItemRequest {
            workItem = workItem {
              name = "workItems/workItem"
              queue = "queueId"
            }
            workItemId = "123"
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "work_item_id"
        }
      )
  }

  @Test
  fun `createWorkItem throws WORK_ITEM_ALREADY_EXISTS from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { createWorkItem(any()) } doThrow
        WorkItemAlreadyExistsException().asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
    }

    val request = createWorkItemRequest {
      workItem = workItem {
        name = "workItems/workItem"
        queue = "queueId"
      }
      workItemId = "workItem"
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.createWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.WORK_ITEM_ALREADY_EXISTS.name
          metadata[Errors.Metadata.WORK_ITEM.key] = "workItems/workItem"
        }
      )
  }

  @Test
  fun `getWorkItem returns WorkItem`() = runBlocking {
    val workItemParams = Any.pack(StringValue.of("params"))
    val internalWorkItem = internalWorkItem {
      workItemResourceId = "workItem"
      this.workItemParams = workItemParams
    }
    internalServiceMock.stub { onBlocking { getWorkItem(any()) } doReturn internalWorkItem }

    val request = getWorkItemRequest { name = "workItems/${internalWorkItem.workItemResourceId}" }
    val response = service.getWorkItem(request)

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::getWorkItem,
      )
      .isEqualTo(
        internalGetWorkItemRequest { workItemResourceId = internalWorkItem.workItemResourceId }
      )

    assertThat(response)
      .ignoringFields(WorkItem.CREATE_TIME_FIELD_NUMBER, WorkItem.UPDATE_TIME_FIELD_NUMBER)
      .isEqualTo(
        workItem {
          name = request.name
          this.workItemParams = workItemParams
          generation = 1L
        }
      )
  }

  @Test
  fun `getWorkItem throws REQUIRED_FIELD_NOT_SET when name is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.getWorkItem(GetWorkItemRequest.getDefaultInstance())
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "name"
        }
      )
  }

  @Test
  fun `getWorkItem throws INVALID_FIELD_VALUE when name is malformed`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.getWorkItem(getWorkItemRequest { name = "workItems" })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "name"
        }
      )
  }

  @Test
  fun `getWorkItem throws WORK_ITEM_NOT_FOUND from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { getWorkItem(any()) } doThrow
        WorkItemNotFoundException("workItem").asStatusRuntimeException(Status.Code.NOT_FOUND)
    }
    val request = getWorkItemRequest { name = "workItems/workItem" }
    val exception = assertFailsWith<StatusRuntimeException> { service.getWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.WORK_ITEM_NOT_FOUND.name
          metadata[Errors.Metadata.WORK_ITEM.key] = request.name
        }
      )
  }

  @Test
  fun `failWorkItem returns WorkItem`() = runBlocking {
    val internalWorkItem = internalWorkItem {
      workItemResourceId = "workItem"
      state = InternalWorkItem.State.FAILED
      generation = 2L
    }
    internalServiceMock.stub { onBlocking { failWorkItem(any()) } doReturn internalWorkItem }

    val request = failWorkItemRequest {
      name = "workItems/${internalWorkItem.workItemResourceId}"
      expectedWorkItemGeneration = 2L
    }
    val response = service.failWorkItem(request)

    val internalRequest = internalFailWorkItemRequest {
      workItemResourceId = internalWorkItem.workItemResourceId
      expectedWorkItemGeneration = request.expectedWorkItemGeneration
    }
    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::failWorkItem,
      )
      .isEqualTo(internalRequest)

    assertThat(response.state).isEqualTo(WorkItem.State.FAILED)
    assertThat(response.generation).isEqualTo(internalWorkItem.generation)
  }

  @Test
  fun `failWorkItem throws REQUIRED_FIELD_NOT_SET when name is not set`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.failWorkItem(FailWorkItemRequest.getDefaultInstance())
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "name"
        }
      )
  }

  @Test
  fun `failWorkItem throws INVALID_FIELD_VALUE when name is malformed`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.failWorkItem(failWorkItemRequest { name = "workItems" })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "name"
        }
      )
  }

  @Test
  fun `failWorkItem preserves missing expected generation`() = runBlocking {
    val internalWorkItem = internalWorkItem {
      workItemResourceId = "work-item"
      state = InternalWorkItem.State.FAILED
      generation = 1L
    }
    internalServiceMock.stub { onBlocking { failWorkItem(any()) } doReturn internalWorkItem }

    service.failWorkItem(failWorkItemRequest { name = "workItems/work-item" })

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::failWorkItem,
      )
      .isEqualTo(internalFailWorkItemRequest { workItemResourceId = "work-item" })
  }

  @Test
  fun `failWorkItem rejects explicit zero expected generation`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.failWorkItem(
          failWorkItemRequest {
            name = "workItems/work-item"
            expectedWorkItemGeneration = 0L
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "expected_work_item_generation"
        }
      )
  }

  @Test
  fun `retryWorkItem returns WorkItem`() = runBlocking {
    val internalWorkItem = internalWorkItem {
      workItemResourceId = "work-item"
      state = InternalWorkItem.State.QUEUED
    }
    internalServiceMock.stub { onBlocking { retryWorkItem(any()) } doReturn internalWorkItem }

    val request = retryWorkItemRequest {
      name = "workItems/${internalWorkItem.workItemResourceId}"
      expectedWorkItemGeneration = 3L
    }
    val response = service.retryWorkItem(request)

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::retryWorkItem,
      )
      .isEqualTo(
        internalRetryWorkItemRequest {
          workItemResourceId = internalWorkItem.workItemResourceId
          expectedWorkItemGeneration = 3L
        }
      )
    assertThat(response.state).isEqualTo(WorkItem.State.QUEUED)
  }

  @Test
  fun `retryWorkItem rejects explicit zero expected generation`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.retryWorkItem(
          retryWorkItemRequest {
            name = "workItems/work-item"
            expectedWorkItemGeneration = 0L
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo?.reason).isEqualTo(Errors.Reason.INVALID_FIELD_VALUE.name)
  }

  @Test
  fun `retryWorkItem returns generation mismatch from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { retryWorkItem(any()) } doThrow
        InternalWorkItemGenerationMismatchException("work-item", 1L, 2L)
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.retryWorkItem(
          retryWorkItemRequest {
            name = "workItems/work-item"
            expectedWorkItemGeneration = 1L
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason)
      .isEqualTo(Errors.Reason.WORK_ITEM_GENERATION_MISMATCH.name)
  }

  @Test
  fun `retryWorkItem throws INVALID_WORK_ITEM_STATE from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { retryWorkItem(any()) } doThrow
        InternalWorkItemInvalidStateException("work-item", InternalWorkItem.State.RUNNING)
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.retryWorkItem(retryWorkItemRequest { name = "workItems/work-item" })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo(Errors.Reason.INVALID_WORK_ITEM_STATE.name)
  }

  @Test
  fun `failWorkItem throws WORK_ITEM_NOT_FOUND from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { failWorkItem(any()) } doThrow
        WorkItemNotFoundException("workItem").asStatusRuntimeException(Status.Code.NOT_FOUND)
    }
    val request = failWorkItemRequest {
      name = "workItems/workItem"
      expectedWorkItemGeneration = 1L
    }
    val exception = assertFailsWith<StatusRuntimeException> { service.failWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.WORK_ITEM_NOT_FOUND.name
          metadata[Errors.Metadata.WORK_ITEM.key] = request.name
        }
      )
  }

  @Test
  fun `listWorkItems returns WorkItems`() = runBlocking {
    val internalWorkItemFirst = internalWorkItem {
      workItemResourceId = "workItemOne"
      queueResourceId = "queueId"
      state = InternalWorkItem.State.QUEUED
    }

    val internalListWorkItemsResponse = internalListWorkItemsResponse {
      workItems += internalWorkItemFirst
      nextPageToken = internalListWorkItemsPageToken {
        after = InternalListWorkItemsPageTokenKt.after { workItemResourceId = "workItemTwo" }
      }
    }
    internalServiceMock.stub {
      onBlocking { listWorkItems(any()) } doReturn internalListWorkItemsResponse
    }

    val response = service.listWorkItems(listWorkItemsRequest { pageSize = 1 })

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::listWorkItems,
      )
      .isEqualTo(internalListWorkItemsRequest { pageSize = 1 })
    assertThat(response)
      .isEqualTo(
        listWorkItemsResponse {
          workItems += internalWorkItemFirst.toWorkItem()
          nextPageToken =
            internalListWorkItemsResponse.nextPageToken.toByteString().base64UrlEncode()
        }
      )
  }

  @Test
  fun `listWorkItems translates queue names and normalizes the filter`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { listWorkItems(any()) } doReturn
        InternalListWorkItemsResponse.getDefaultInstance()
    }

    service.listWorkItems(
      listWorkItemsRequest {
        filter =
          ListWorkItemsRequestKt.filter {
            queueIn += "queues/vid-rank-builder-queue"
            queueIn += "queues/vid-labeler-queue"
            queueIn += "queues/vid-labeler-queue"
            stateIn += WorkItem.State.RUNNING
            stateIn += WorkItem.State.QUEUED
            excludeTerminal = true
          }
      }
    )

    verifyProtoArgument(
        internalServiceMock,
        WorkItemsGrpcKt.WorkItemsCoroutineImplBase::listWorkItems,
      )
      .isEqualTo(
        internalListWorkItemsRequest {
          pageSize = 50
          filter =
            InternalListWorkItemsRequestKt.filter {
              queueResourceIds += "vid-labeler-queue"
              queueResourceIds += "vid-rank-builder-queue"
              states += InternalWorkItem.State.QUEUED
              states += InternalWorkItem.State.RUNNING
              excludeTerminal = true
            }
        }
      )
  }

  @Test
  fun `listWorkItems rejects a queue that is not a Queue resource name`() = runBlocking {
    for (queue in listOf("vid-labeler-queue", "queues/", "queues/a/b")) {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.listWorkItems(
            listWorkItemsRequest { filter = ListWorkItemsRequestKt.filter { queueIn += queue } }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo?.metadata?.get(Errors.Metadata.FIELD_NAME.key))
        .isEqualTo("filter.queue_in")
    }
    verifyBlocking(internalServiceMock, never()) { listWorkItems(any()) }
  }

  @Test
  fun `listWorkItems rejects a page token issued for another filter`() = runBlocking {
    val pageToken =
      internalListWorkItemsPageToken {
          after =
            InternalListWorkItemsPageTokenKt.after {
              createdAfter = timestamp { seconds = 123L }
              workItemResourceId = "work-item-1"
            }
          filter =
            InternalListWorkItemsRequestKt.filter {
              queueResourceIds += "vid-labeler-queue"
              states += InternalWorkItem.State.QUEUED
            }
        }
        .toByteString()
        .base64UrlEncode()

    for (changedFilter in
      listOf(
        ListWorkItemsRequestKt.filter { queueIn += "queues/vid-rank-builder-queue" },
        ListWorkItemsRequestKt.filter {
          queueIn += "queues/vid-labeler-queue"
          stateIn += WorkItem.State.RUNNING
        },
        ListWorkItemsRequestKt.filter {
          queueIn += "queues/vid-labeler-queue"
          stateIn += WorkItem.State.QUEUED
          excludeTerminal = true
        },
        ListWorkItemsRequest.Filter.getDefaultInstance(),
      )) {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.listWorkItems(
            listWorkItemsRequest {
              this.pageToken = pageToken
              filter = changedFilter
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo?.metadata?.get(Errors.Metadata.FIELD_NAME.key))
        .isEqualTo("page_token")
    }
    verifyBlocking(internalServiceMock, never()) { listWorkItems(any()) }
  }

  @Test
  fun `listWorkItems reports a backend cursor rejection as invalid page token`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { listWorkItems(any()) } doThrow
        InternalInvalidFieldValueException("page_token")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val error =
      assertFailsWith<StatusRuntimeException> {
        service.listWorkItems(
          listWorkItemsRequest { filter = ListWorkItemsRequestKt.filter { excludeTerminal = true } }
        )
      }
    assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(error.errorInfo?.metadataMap?.get(Errors.Metadata.FIELD_NAME.key))
      .isEqualTo("page_token")
  }

  @Test
  fun `listWorkItems rejects unspecified state filter`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.listWorkItems(
          listWorkItemsRequest {
            filter = ListWorkItemsRequestKt.filter { stateIn += WorkItem.State.STATE_UNSPECIFIED }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `listWorkItems maps unknown filter queue to INVALID_ARGUMENT`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { listWorkItems(any()) } doThrow
        InternalQueueNotFoundException("missing")
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.listWorkItems(
          listWorkItemsRequest {
            filter = ListWorkItemsRequestKt.filter { queueIn += "queues/missing" }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo?.reason).isEqualTo(Errors.Reason.QUEUE_NOT_FOUND.name)
    assertThat(exception.errorInfo?.metadata?.get(Errors.Metadata.QUEUE.key))
      .isEqualTo("queues/missing")
  }

  @Test
  fun `listWorkItems page token advances to the next page and terminates`() = runBlocking {
    val firstWorkItem = internalWorkItem {
      workItemResourceId = "work-item-1"
      queueResourceId = "queue-id"
      state = InternalWorkItem.State.QUEUED
    }
    val secondWorkItem = internalWorkItem {
      workItemResourceId = "work-item-2"
      queueResourceId = "queue-id"
      state = InternalWorkItem.State.SUCCEEDED
    }
    val internalPageToken = internalListWorkItemsPageToken {
      after =
        InternalListWorkItemsPageTokenKt.after {
          createdAfter = timestamp {
            seconds = 123L
            nanos = 456
          }
          workItemResourceId = firstWorkItem.workItemResourceId
        }
    }
    var invocationCount = 0
    internalServiceMock.stub {
      onBlocking { listWorkItems(any()) } doAnswer
        { invocation ->
          val request = invocation.arguments.single() as InternalListWorkItemsRequest
          when (invocationCount++) {
            0 -> {
              assertThat(request.hasPageToken()).isFalse()
              internalListWorkItemsResponse {
                workItems += firstWorkItem
                nextPageToken = internalPageToken
              }
            }
            1 -> {
              assertThat(request.pageToken).isEqualTo(internalPageToken)
              internalListWorkItemsResponse { workItems += secondWorkItem }
            }
            else -> error("Unexpected ListWorkItems request")
          }
        }
    }

    val firstResponse = service.listWorkItems(listWorkItemsRequest { pageSize = 1 })
    val secondResponse =
      service.listWorkItems(
        listWorkItemsRequest {
          pageSize = 1
          pageToken = firstResponse.nextPageToken
        }
      )

    assertThat(firstResponse.workItemsList.map { it.name }).containsExactly("workItems/work-item-1")
    assertThat(firstResponse.nextPageToken)
      .isEqualTo(internalPageToken.toByteString().base64UrlEncode())
    assertThat(secondResponse.workItemsList.map { it.name })
      .containsExactly("workItems/work-item-2")
    assertThat(secondResponse.nextPageToken).isEmpty()
    assertThat(invocationCount).isEqualTo(2)
  }

  @Test
  fun `listWorkItems throws INVALID_FIELD_VALUE when page size is invalid`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.listWorkItems(listWorkItemsRequest { pageSize = -1 })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "page_size"
        }
      )
  }

  @Test
  fun `listWorkItems throws INVALID_FIELD_VALUE when page token is invalid`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.listWorkItems(listWorkItemsRequest { pageToken = "1" })
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "page_token"
        }
      )
  }

  @Test
  fun `createWorkItem preserves UNAVAILABLE from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { createWorkItem(any()) } doThrow
        Status.UNAVAILABLE.withDescription("Backend transport failure").asRuntimeException()
    }
    val request = createWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queue-id" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.createWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    assertThat(exception.status.description).isNull()
  }

  @Test
  fun `ensureWorkItem preserves UNAVAILABLE from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { ensureWorkItem(any()) } doThrow
        Status.UNAVAILABLE.withDescription("Backend transport failure").asRuntimeException()
    }
    val request = ensureWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queue-id" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.ensureWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    assertThat(exception.status.description).isNull()
  }

  @Test
  fun `getWorkItem preserves UNAVAILABLE from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { getWorkItem(any()) } doThrow
        Status.UNAVAILABLE.withDescription("Backend transport failure").asRuntimeException()
    }
    val request = getWorkItemRequest { name = "workItems/work-item" }

    val exception = assertFailsWith<StatusRuntimeException> { service.getWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    assertThat(exception.status.description).isNull()
  }

  @Test
  fun `failWorkItem preserves UNAVAILABLE from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { failWorkItem(any()) } doThrow
        Status.UNAVAILABLE.withDescription("Backend transport failure").asRuntimeException()
    }
    val request = failWorkItemRequest { name = "workItems/work-item" }

    val exception = assertFailsWith<StatusRuntimeException> { service.failWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    assertThat(exception.status.description).isNull()
  }

  @Test
  fun `retryWorkItem preserves UNAVAILABLE from backend`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { retryWorkItem(any()) } doThrow
        Status.UNAVAILABLE.withDescription("Backend transport failure").asRuntimeException()
    }
    val request = retryWorkItemRequest { name = "workItems/work-item" }

    val exception = assertFailsWith<StatusRuntimeException> { service.retryWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    assertThat(exception.status.description).isNull()
  }

  @Test
  fun `createWorkItem maps unclassified backend exhaustion to INTERNAL`() = runBlocking {
    internalServiceMock.stub {
      onBlocking { createWorkItem(any()) } doThrow
        Status.RESOURCE_EXHAUSTED.withDescription("Backend resource failure").asRuntimeException()
    }
    val request = createWorkItemRequest {
      workItemId = "work-item"
      workItem = workItem { queue = "queue-id" }
    }

    val exception = assertFailsWith<StatusRuntimeException> { service.createWorkItem(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.INTERNAL)
    assertThat(exception.status.description).isNull()
  }
}
