// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.protobuf.util.Timestamps
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import java.io.IOException
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.edpaggregator.service.EtagMismatchException
import org.wfanet.measurement.edpaggregator.service.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.RawImpressionUploadKey
import org.wfanet.measurement.edpaggregator.service.RawImpressionUploadNotFoundException
import org.wfanet.measurement.edpaggregator.service.RequiredFieldNotSetException
import org.wfanet.measurement.edpaggregator.service.UploadHealingOperationKey
import org.wfanet.measurement.edpaggregator.service.internal.Errors as InternalErrors
import org.wfanet.measurement.edpaggregator.v1alpha.AcquireRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.AcquireRawImpressionUploadEvictionFenceResponse
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceRawImpressionUploadEvictionFenceResponse
import org.wfanet.measurement.edpaggregator.v1alpha.CreateRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRawImpressionUploadRegistrationCompleteRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ReleaseRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ReleaseRawImpressionUploadEvictionFenceResponse
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingEvictionFenceState
import org.wfanet.measurement.edpaggregator.v1alpha.acquireRawImpressionUploadEvictionFenceResponse
import org.wfanet.measurement.edpaggregator.v1alpha.advanceRawImpressionUploadEvictionFenceResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsPageToken as InternalListUploadsPageToken
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsRequestKt as InternalListUploadsRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsResponse as InternalListUploadsResponse
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUpload as InternalRawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub as InternalUploadServiceStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.acquireRawImpressionUploadEvictionFenceRequest as internalAcquireEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.advanceRawImpressionUploadEvictionFenceRequest as internalAdvanceEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.createRawImpressionUploadRequest as internalCreateUploadRequest
import org.wfanet.measurement.internal.edpaggregator.getRawImpressionUploadRequest as internalGetUploadRequest
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadsRequest as internalListUploadsRequest
import org.wfanet.measurement.internal.edpaggregator.markRawImpressionUploadRegistrationCompleteRequest as internalMarkRegistrationCompleteRequest
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUpload as internalRawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.releaseRawImpressionUploadEvictionFenceRequest as internalReleaseEvictionFenceRequest

class RawImpressionUploadService(
  private val internalUploadStub: InternalUploadServiceStub,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : RawImpressionUploadServiceCoroutineImplBase(coroutineContext) {

  override suspend fun createRawImpressionUpload(
    request: CreateRawImpressionUploadRequest
  ): RawImpressionUpload {
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val dataProviderKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    if (!request.hasRawImpressionUpload()) {
      throw RequiredFieldNotSetException("raw_impression_upload")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    if (request.rawImpressionUpload.doneBlobUri.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload.done_blob_uri")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUpload.doneBlobGeneration == 0L) {
      throw RequiredFieldNotSetException("raw_impression_upload.done_blob_generation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUpload.doneBlobGeneration < 0L) {
      throw InvalidFieldValueException("raw_impression_upload.done_blob_generation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (
      request.rawImpressionUpload.hasDoneBlobCreateTime() &&
        !Timestamps.isValid(request.rawImpressionUpload.doneBlobCreateTime)
    ) {
      throw InvalidFieldValueException("raw_impression_upload.done_blob_create_time")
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
    val uploadHealingOperationKey =
      request.rawImpressionUpload.uploadHealingOperation
        .takeIf { it.isNotEmpty() }
        ?.let {
          UploadHealingOperationKey.fromName(it)
            ?: throw InvalidFieldValueException("raw_impression_upload.upload_healing_operation")
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
    if (
      uploadHealingOperationKey != null && uploadHealingOperationKey.parentKey != dataProviderKey
    ) {
      throw InvalidFieldValueException("raw_impression_upload.upload_healing_operation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalResponse: InternalRawImpressionUpload =
      try {
        internalUploadStub.createRawImpressionUpload(
          internalCreateUploadRequest {
            dataProviderResourceId = dataProviderKey.dataProviderId
            rawImpressionUpload = internalRawImpressionUpload {
              doneBlobUri = request.rawImpressionUpload.doneBlobUri
              doneBlobGeneration = request.rawImpressionUpload.doneBlobGeneration
              if (request.rawImpressionUpload.hasDoneBlobCreateTime()) {
                doneBlobCreateTime = request.rawImpressionUpload.doneBlobCreateTime
              }
            }
            requestId = request.requestId
            evictionOperationId = uploadHealingOperationKey?.uploadHealingOperationId.orEmpty()
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null ->
            if (e.status.code == Status.Code.FAILED_PRECONDITION) {
              e.status.withCause(e).asRuntimeException()
            } else {
              Status.INTERNAL.withCause(e).asRuntimeException()
            }
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND ->
            Status.NOT_FOUND.withDescription("RawImpressionUpload not found")
              .withCause(e)
              .asRuntimeException()
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS ->
            Status.ALREADY_EXISTS.withCause(e).asRuntimeException()
        }
      }

    return internalResponse.toPublic()
  }

  override suspend fun acquireRawImpressionUploadEvictionFence(
    request: AcquireRawImpressionUploadEvictionFenceRequest
  ): AcquireRawImpressionUploadEvictionFenceResponse {
    val dataProviderKey = validateEvictionFenceRequest(request.parent, request.evictionOperationId)
    validateUuid(request.requestId, "request_id")
    if (
      request.state !=
        VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING &&
        request.state != VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
    ) {
      throw InvalidFieldValueException("state")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val internalResponse =
      try {
        internalUploadStub.acquireRawImpressionUploadEvictionFence(
          internalAcquireEvictionFenceRequest {
            dataProviderResourceId = dataProviderKey.dataProviderId
            evictionOperationId = request.evictionOperationId
            state = request.state.toInternal()
            requestId = request.requestId
            if (request.hasWorkItemAttemptNumber()) {
              workItemAttemptNumber = request.workItemAttemptNumber
            }
          }
        )
      } catch (e: StatusException) {
        throw translateFenceError(e)
      }

    return acquireRawImpressionUploadEvictionFenceResponse {
      newlyAcquired = internalResponse.newlyAcquired
      state = internalResponse.state.toPublic()
      etag = internalResponse.etag
    }
  }

  override suspend fun advanceRawImpressionUploadEvictionFence(
    request: AdvanceRawImpressionUploadEvictionFenceRequest
  ): AdvanceRawImpressionUploadEvictionFenceResponse {
    val dataProviderKey = validateEvictionFenceRequest(request.parent, request.evictionOperationId)
    requireField(request.etag, "etag")
    validateUuid(request.requestId, "request_id")
    if (
      request.state != VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING &&
        request.state != VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
    ) {
      throw InvalidFieldValueException("state")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val internalResponse =
      try {
        internalUploadStub.advanceRawImpressionUploadEvictionFence(
          internalAdvanceEvictionFenceRequest {
            dataProviderResourceId = dataProviderKey.dataProviderId
            evictionOperationId = request.evictionOperationId
            state = request.state.toInternal()
            etag = request.etag
            requestId = request.requestId
          }
        )
      } catch (e: StatusException) {
        throw translateFenceError(e)
      }
    return advanceRawImpressionUploadEvictionFenceResponse { etag = internalResponse.etag }
  }

  override suspend fun releaseRawImpressionUploadEvictionFence(
    request: ReleaseRawImpressionUploadEvictionFenceRequest
  ): ReleaseRawImpressionUploadEvictionFenceResponse {
    val dataProviderKey = validateEvictionFenceRequest(request.parent, request.evictionOperationId)
    requireField(request.etag, "etag")
    validateUuid(request.requestId, "request_id")
    try {
      internalUploadStub.releaseRawImpressionUploadEvictionFence(
        internalReleaseEvictionFenceRequest {
          dataProviderResourceId = dataProviderKey.dataProviderId
          evictionOperationId = request.evictionOperationId
          etag = request.etag
          requestId = request.requestId
        }
      )
    } catch (e: StatusException) {
      throw translateFenceError(e)
    }
    return ReleaseRawImpressionUploadEvictionFenceResponse.getDefaultInstance()
  }

  private fun validateEvictionFenceRequest(
    parent: String,
    evictionOperationId: String,
  ): DataProviderKey {
    if (parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val dataProviderKey =
      DataProviderKey.fromName(parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    validateUuid(evictionOperationId, "eviction_operation_id")
    return dataProviderKey
  }

  private fun translateFenceError(e: StatusException): StatusRuntimeException =
    when (e.status.code) {
      Status.Code.INVALID_ARGUMENT,
      Status.Code.FAILED_PRECONDITION,
      Status.Code.ABORTED,
      Status.Code.ALREADY_EXISTS,
      Status.Code.UNAVAILABLE -> e.status.withCause(e).asRuntimeException()
      else -> Status.INTERNAL.withCause(e).asRuntimeException()
    }

  private fun requireField(value: String, field: String) {
    if (value.isEmpty()) {
      throw RequiredFieldNotSetException(field)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  private fun validateUuid(value: String, field: String) {
    requireField(value, field)
    try {
      val uuid = UUID.fromString(value)
      if (
        uuid.version() != 4 ||
          uuid.variant() != 2 ||
          !uuid.toString().equals(value, ignoreCase = true)
      ) {
        throw IllegalArgumentException("$field must be a UUID4")
      }
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException(field, e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  private fun VidLabelingEvictionFenceState.toInternal():
    org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState =
    when (this) {
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_UNSPECIFIED ->
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_UNSPECIFIED
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING ->
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING ->
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_DRAINING
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING ->
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_EVICTING
      VidLabelingEvictionFenceState.UNRECOGNIZED ->
        throw InvalidFieldValueException("state")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

  private fun org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
    .toPublic(): VidLabelingEvictionFenceState =
    when (this) {
      org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
        .VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING ->
        VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
      org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
        .VID_LABELING_EVICTION_FENCE_STATE_DRAINING ->
        VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING
      org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
        .VID_LABELING_EVICTION_FENCE_STATE_EVICTING ->
        VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
      org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
        .VID_LABELING_EVICTION_FENCE_STATE_UNSPECIFIED,
      org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState.UNRECOGNIZED ->
        error("Unrecognized fence state")
    }

  override suspend fun getRawImpressionUpload(
    request: GetRawImpressionUploadRequest
  ): RawImpressionUpload {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val uploadKey =
      RawImpressionUploadKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalResponse: InternalRawImpressionUpload =
      try {
        internalUploadStub.getRawImpressionUpload(
          internalGetUploadRequest {
            dataProviderResourceId = uploadKey.dataProviderId
            rawImpressionUploadResourceId = uploadKey.rawImpressionUploadId
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND ->
            RawImpressionUploadNotFoundException(request.name, e)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return internalResponse.toPublic()
  }

  override suspend fun markRawImpressionUploadRegistrationComplete(
    request: MarkRawImpressionUploadRegistrationCompleteRequest
  ): RawImpressionUpload {
    if (request.name.isEmpty()) {
      throw RequiredFieldNotSetException("name")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val uploadKey =
      RawImpressionUploadKey.fromName(request.name)
        ?: throw InvalidFieldValueException("name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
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

    return try {
      internalUploadStub
        .markRawImpressionUploadRegistrationComplete(
          internalMarkRegistrationCompleteRequest {
            dataProviderResourceId = uploadKey.dataProviderId
            rawImpressionUploadResourceId = uploadKey.rawImpressionUploadId
            etag = request.etag
            requestId = request.requestId
          }
        )
        .toPublic()
    } catch (e: StatusException) {
      throw when (InternalErrors.getReason(e)) {
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND ->
          RawImpressionUploadNotFoundException(request.name, e)
            .asStatusRuntimeException(Status.Code.NOT_FOUND)
        InternalErrors.Reason.ETAG_MISMATCH ->
          EtagMismatchException.fromInternal(e).asStatusRuntimeException(Status.Code.ABORTED)
        null ->
          if (
            e.status.code == Status.Code.ALREADY_EXISTS ||
              e.status.code == Status.Code.FAILED_PRECONDITION
          ) {
            e.status.withCause(e).asRuntimeException()
          } else {
            Status.INTERNAL.withCause(e).asRuntimeException()
          }
        else -> Status.INTERNAL.withCause(e).asRuntimeException()
      }
    }
  }

  override suspend fun listRawImpressionUploads(
    request: ListRawImpressionUploadsRequest
  ): ListRawImpressionUploadsResponse {
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val dataProviderKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    if (request.pageSize < 0) {
      throw InvalidFieldValueException("page_size")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    if (request.hasFilter()) {
      for (state in request.filter.stateInList) {
        if (
          state == RawImpressionUpload.State.STATE_UNSPECIFIED ||
            state == RawImpressionUpload.State.UNRECOGNIZED
        ) {
          throw InvalidFieldValueException("filter.state_in")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }
    }

    val pageSize =
      if (request.pageSize == 0) {
        DEFAULT_PAGE_SIZE
      } else {
        request.pageSize.coerceAtMost(MAX_PAGE_SIZE)
      }

    val internalPageToken: InternalListUploadsPageToken? =
      if (request.pageToken.isEmpty()) {
        null
      } else {
        try {
          InternalListUploadsPageToken.parseFrom(request.pageToken.base64UrlDecode())
        } catch (e: IOException) {
          throw InvalidFieldValueException("page_token", e)
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }

    val internalResponse: InternalListUploadsResponse =
      try {
        internalUploadStub.listRawImpressionUploads(
          internalListUploadsRequest {
            dataProviderResourceId = dataProviderKey.dataProviderId
            this.pageSize = pageSize
            if (internalPageToken != null) {
              pageToken = internalPageToken
            }
            if (request.hasFilter()) {
              filter =
                InternalListUploadsRequestKt.filter {
                  stateIn += request.filter.stateInList.map { it.toInternal() }
                  if (request.filter.hasCreateTimeIn()) {
                    createTimeIn = request.filter.createTimeIn
                  }
                  doneBlobUri = request.filter.doneBlobUri
                }
            }
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return listRawImpressionUploadsResponse {
      rawImpressionUploads += internalResponse.rawImpressionUploadsList.map { it.toPublic() }
      if (internalResponse.hasNextPageToken()) {
        nextPageToken = internalResponse.nextPageToken.toByteArray().base64UrlEncode()
      }
    }
  }

  companion object {
    private const val DEFAULT_PAGE_SIZE = 50
    private const val MAX_PAGE_SIZE = 100
  }
}

/** Converts an internal [InternalRawImpressionUpload] to a public one. */
fun InternalRawImpressionUpload.toPublic(): RawImpressionUpload {
  val source = this
  return rawImpressionUpload {
    name =
      RawImpressionUploadKey(source.dataProviderResourceId, source.rawImpressionUploadResourceId)
        .toName()
    state = source.state.toPublic()
    doneBlobUri = source.doneBlobUri
    doneBlobGeneration = source.doneBlobGeneration
    if (source.hasDoneBlobCreateTime()) {
      doneBlobCreateTime = source.doneBlobCreateTime
    }
    registrationComplete = source.registrationComplete
    processingDeferred = source.processingDeferred
    heldForImpressionDeletion = source.heldForImpressionDeletion
    if (source.evictionOperationId.isNotEmpty()) {
      uploadHealingOperation =
        UploadHealingOperationKey(source.dataProviderResourceId, source.evictionOperationId)
          .toName()
    }
    if (source.replacesRawImpressionUploadResourceId.isNotEmpty()) {
      replacesRawImpressionUpload =
        RawImpressionUploadKey(
            source.dataProviderResourceId,
            source.replacesRawImpressionUploadResourceId,
          )
          .toName()
    }
    createTime = source.createTime
    updateTime = source.updateTime
    etag = source.etag
  }
}

/** Converts an internal [RawImpressionUploadState] to a public [RawImpressionUpload.State]. */
internal fun RawImpressionUploadState.toPublic(): RawImpressionUpload.State {
  return when (this) {
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED ->
      RawImpressionUpload.State.CREATED
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE -> RawImpressionUpload.State.ACTIVE
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED ->
      RawImpressionUpload.State.COMPLETED
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED -> RawImpressionUpload.State.FAILED
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED ->
      RawImpressionUpload.State.CORRECTION_REQUIRED
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_REMOVED_WITHOUT_REPLACEMENT ->
      RawImpressionUpload.State.REMOVED_WITHOUT_REPLACEMENT
    RawImpressionUploadState.UNRECOGNIZED,
    RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_UNSPECIFIED -> error("Unrecognized state")
  }
}

/** Converts a public [RawImpressionUpload.State] to an internal [RawImpressionUploadState]. */
internal fun RawImpressionUpload.State.toInternal(): RawImpressionUploadState {
  return when (this) {
    RawImpressionUpload.State.CREATED ->
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED
    RawImpressionUpload.State.ACTIVE -> RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE
    RawImpressionUpload.State.COMPLETED ->
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED
    RawImpressionUpload.State.FAILED -> RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED
    RawImpressionUpload.State.CORRECTION_REQUIRED ->
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED
    RawImpressionUpload.State.REMOVED_WITHOUT_REPLACEMENT ->
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_REMOVED_WITHOUT_REPLACEMENT
    RawImpressionUpload.State.UNRECOGNIZED,
    RawImpressionUpload.State.STATE_UNSPECIFIED -> error("Unrecognized state")
  }
}
