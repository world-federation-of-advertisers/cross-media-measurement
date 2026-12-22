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

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.protobuf.Timestamp
import com.google.protobuf.util.Timestamps
import io.grpc.Status
import io.grpc.StatusException
import java.io.IOException
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.api.v2alpha.CanonicalRequisitionKey
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.edpaggregator.service.DataProviderMismatchException
import org.wfanet.measurement.edpaggregator.service.EtagMismatchException
import org.wfanet.measurement.edpaggregator.service.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.RequiredFieldNotSetException
import org.wfanet.measurement.edpaggregator.service.RequisitionMetadataAlreadyExistsByBlobUriException
import org.wfanet.measurement.edpaggregator.service.RequisitionMetadataAlreadyExistsByCmmsRequisitionException
import org.wfanet.measurement.edpaggregator.service.RequisitionMetadataAlreadyExistsException
import org.wfanet.measurement.edpaggregator.service.RequisitionMetadataKey
import org.wfanet.measurement.edpaggregator.service.RequisitionMetadataNotFoundByCmmsRequisitionException
import org.wfanet.measurement.edpaggregator.service.RequisitionMetadataNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.Errors as InternalErrors
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.CreateRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.FetchLatestCmmsCreateTimeRequest
import org.wfanet.measurement.edpaggregator.v1alpha.FulfillRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.LookupRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkWithdrawnRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.QueueRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RefuseRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RegisterQueuedRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RegisterQueuedRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ResolveReportRoutingDecisionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ResolveReportRoutingDecisionResponse
import org.wfanet.measurement.edpaggregator.v1alpha.StartProcessingRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.registerQueuedRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.reportRoutingDecision
import org.wfanet.measurement.edpaggregator.v1alpha.requisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.resolveReportRoutingDecisionResponse
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRequisitionMetadataResponse as InternalBatchCreateRequisitionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.CreateRequisitionMetadataRequest as InternalCreateRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.ListRequisitionMetadataPageToken as InternalListRequisitionMetadataPageToken
import org.wfanet.measurement.internal.edpaggregator.ListRequisitionMetadataRequest.Filter as InternalListRequisitionMetadataFilter
import org.wfanet.measurement.internal.edpaggregator.ListRequisitionMetadataRequestKt.filter as internalListRequisitionMetadataRequestFilter
import org.wfanet.measurement.internal.edpaggregator.ListRequisitionMetadataResponse as InternalListRequisitionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.RegisterQueuedRequisitionMetadataResponse as InternalRegisterQueuedRequisitionMetadataResponse
import org.wfanet.measurement.internal.edpaggregator.ReportRoutingDecision as InternalReportRoutingDecision
import org.wfanet.measurement.internal.edpaggregator.RequisitionMetadata as InternalRequisitionMetadata
import org.wfanet.measurement.internal.edpaggregator.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub as InternalRequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RequisitionMetadataState as InternalState
import org.wfanet.measurement.internal.edpaggregator.ResolveReportRoutingDecisionResponse as InternalResolveReportRoutingDecisionResponse
import org.wfanet.measurement.internal.edpaggregator.batchCreateRequisitionMetadataRequest as internalBatchCreateRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.createRequisitionMetadataRequest as internalCreateRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.fetchLatestCmmsCreateTimeRequest as internalFetchLatestCmmsCreateTimeRequest
import org.wfanet.measurement.internal.edpaggregator.fulfillRequisitionMetadataRequest as internalFulfillRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.getRequisitionMetadataRequest as internalGetRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.listRequisitionMetadataRequest as internalListRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.lookupRequisitionMetadataRequest as internalLookupRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.markWithdrawnRequisitionMetadataRequest as internalMarkWithdrawnRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.queueRequisitionMetadataRequest as internalQueueRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.refuseRequisitionMetadataRequest as internalRefuseRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.registerQueuedRequisitionMetadataRequest as internalRegisterQueuedRequisitionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.reportRoutingDecision as internalReportRoutingDecision
import org.wfanet.measurement.internal.edpaggregator.requisitionMetadata as internalRequisitionMetadata
import org.wfanet.measurement.internal.edpaggregator.resolveReportRoutingDecisionRequest as internalResolveReportRoutingDecisionRequest
import org.wfanet.measurement.internal.edpaggregator.startProcessingRequisitionMetadataRequest as internalStartProcessingRequisitionMetadataRequest
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportKey
import org.wfanet.measurement.securecomputation.service.WorkItemKey

class RequisitionMetadataService(
  private val internalClient: InternalRequisitionMetadataServiceCoroutineStub,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : RequisitionMetadataServiceCoroutineImplBase(coroutineContext) {
  override suspend fun resolveReportRoutingDecision(
    request: ResolveReportRoutingDecisionRequest
  ): ResolveReportRoutingDecisionResponse {
    val parentKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    val candidate = request.candidate
    ReportKey.fromName(candidate.report)
      ?: throw InvalidFieldValueException("candidate.report")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (
      !candidate.hasReportInterval() ||
        !candidate.reportInterval.hasStartTime() ||
        !candidate.reportInterval.hasEndTime() ||
        !Timestamps.isValid(candidate.reportInterval.startTime) ||
        !Timestamps.isValid(candidate.reportInterval.endTime) ||
        Timestamps.compare(candidate.reportInterval.startTime, candidate.reportInterval.endTime) >=
          0
    ) {
      throw InvalidFieldValueException("candidate.report_interval")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (ModelLineKey.fromName(candidate.externalModelLine) == null) {
      throw InvalidFieldValueException("candidate.external_model_line")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (ModelLineKey.fromName(candidate.selectedModelLine) == null) {
      throw InvalidFieldValueException("candidate.selected_model_line")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (
      candidate.hasSelectedKingdomModelLine() &&
        ModelLineKey.fromName(candidate.selectedKingdomModelLine) == null
    ) {
      throw InvalidFieldValueException("candidate.selected_kingdom_model_line")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (candidate.hasCutoverTime() && !Timestamps.isValid(candidate.cutoverTime)) {
      throw InvalidFieldValueException("candidate.cutover_time")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalResponse: InternalResolveReportRoutingDecisionResponse =
      try {
        internalClient.resolveReportRoutingDecision(
          internalResolveReportRoutingDecisionRequest {
            dataProviderResourceId = parentKey.dataProviderId
            this.candidate = internalReportRoutingDecision {
              report = candidate.report
              reportInterval = candidate.reportInterval
              externalModelLine = candidate.externalModelLine
              selectedModelLine = candidate.selectedModelLine
              if (candidate.hasSelectedKingdomModelLine()) {
                selectedKingdomModelLine = candidate.selectedKingdomModelLine
              }
              if (candidate.hasCutoverTime()) {
                cutoverTime = candidate.cutoverTime
              }
            }
          }
        )
      } catch (e: StatusException) {
        throw e.status.withCause(e).asRuntimeException()
      }

    return resolveReportRoutingDecisionResponse {
      reportRoutingDecision = internalResponse.reportRoutingDecision.toPublic()
      created = internalResponse.created
    }
  }

  private fun InternalReportRoutingDecision.toPublic() = reportRoutingDecision {
    report = this@toPublic.report
    reportInterval = this@toPublic.reportInterval
    externalModelLine = this@toPublic.externalModelLine
    selectedModelLine = this@toPublic.selectedModelLine
    if (this@toPublic.hasSelectedKingdomModelLine()) {
      selectedKingdomModelLine = this@toPublic.selectedKingdomModelLine
    }
    if (this@toPublic.hasCutoverTime()) {
      cutoverTime = this@toPublic.cutoverTime
    }
    createTime = this@toPublic.createTime
  }

  override suspend fun createRequisitionMetadata(
    request: CreateRequisitionMetadataRequest
  ): RequisitionMetadata {
    val parentKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("requisition_metadata.parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val requisitionMetadataKey =
      if (request.requisitionMetadata.name.isNotEmpty()) {
        RequisitionMetadataKey.fromName(request.requisitionMetadata.name)
          ?: throw InvalidFieldValueException("requisition_metadata.name")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      } else {
        null
      }

    val cmmsRequisitionKey =
      CanonicalRequisitionKey.fromName(request.requisitionMetadata.cmmsRequisition)
        ?: throw InvalidFieldValueException("requisition_metadata.cmms_requisition")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    if (cmmsRequisitionKey.dataProviderId != parentKey.dataProviderId) {
      throw DataProviderMismatchException(
          parentKey.dataProviderId,
          cmmsRequisitionKey.dataProviderId,
        )
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    // Validate report format.
    ReportKey.fromName(request.requisitionMetadata.report)
      ?: throw InvalidFieldValueException(
          "requisition_metadata.report: ${request.requisitionMetadata.report}"
        )
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalRequest = internalCreateRequisitionMetadataRequest {
      requisitionMetadata =
        request.requisitionMetadata.toInternal(parentKey, requisitionMetadataKey)
      requestId = request.requestId
    }

    val internalRequisitionMetadata =
      try {
        internalClient.createRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS ->
            RequisitionMetadataAlreadyExistsException(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return internalRequisitionMetadata.toRequisitionMetadata()
  }

  override suspend fun batchCreateRequisitionMetadata(
    request: BatchCreateRequisitionMetadataRequest
  ): BatchCreateRequisitionMetadataResponse {
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val dataProviderKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val cmmsRequisitionSet = mutableSetOf<String>()
    val requestIdSet = mutableSetOf<String>()

    val internalRequests: List<InternalCreateRequisitionMetadataRequest> =
      request.requestsList.mapIndexed { index, it ->
        if (it.parent.isNotEmpty() && it.parent != request.parent) {
          throw DataProviderMismatchException(request.parent, it.parent)
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

        // Multiple RequisitionMetadata rows may share a blob_uri: one GroupedRequisitions blob
        // covers every requisition for a (reportId, updateTime) tuple, so every metadata row in
        // such a batch points at the same blob. The legacy unique index on
        // (DataProviderResourceId, BlobUri) was dropped by drop-blob-uri-index.sql; the batch
        // path no longer dedups blob_uri across the batch.

        val cmmsRequisition = it.requisitionMetadata.cmmsRequisition
        if (!cmmsRequisitionSet.add(cmmsRequisition)) {
          throw InvalidFieldValueException(
              "requests.$index.requisition_metadata.cmms_requisition"
            ) {
              "cmms requisition $cmmsRequisition is duplicate in the batch of requests"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

        val requestId = it.requestId
        if (requestId.isNotEmpty()) {
          if (!requestIdSet.add(requestId)) {
            throw InvalidFieldValueException("requests.$index.request_id") {
                "request Id $requestId is duplicate in the batch of requests"
              }
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
          }
        }

        try {
          validateRequisitionMetadataRequest(it, "requests.$index.")
        } catch (e: RequiredFieldNotSetException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        } catch (e: InvalidFieldValueException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        } catch (e: DataProviderMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

        internalCreateRequisitionMetadataRequest {
          this.requestId = requestId
          requisitionMetadata = it.requisitionMetadata.toInternal(dataProviderKey, null)
        }
      }

    val internalResponse: InternalBatchCreateRequisitionMetadataResponse =
      try {
        internalClient.batchCreateRequisitionMetadata(
          internalBatchCreateRequisitionMetadataRequest {
            dataProviderResourceId = dataProviderKey.dataProviderId
            requests += internalRequests
          }
        )
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS ->
            RequisitionMetadataAlreadyExistsException(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI ->
            RequisitionMetadataAlreadyExistsByBlobUriException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION ->
            RequisitionMetadataAlreadyExistsByCmmsRequisitionException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return batchCreateRequisitionMetadataResponse {
      requisitionMetadata +=
        internalResponse.requisitionMetadataList.map { it.toRequisitionMetadata() }
    }
  }

  override suspend fun registerQueuedRequisitionMetadata(
    request: RegisterQueuedRequisitionMetadataRequest
  ): RegisterQueuedRequisitionMetadataResponse {
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val dataProviderKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.workItem.isEmpty()) {
      throw RequiredFieldNotSetException("work_item")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (WorkItemKey.fromName(request.workItem) == null) {
      throw InvalidFieldValueException("work_item")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val cmmsRequisitionSet = mutableSetOf<String>()
    val requestIdSet = mutableSetOf<String>()
    val internalRequests =
      request.requestsList.mapIndexed { index, subRequest ->
        if (subRequest.parent.isNotEmpty() && subRequest.parent != request.parent) {
          throw DataProviderMismatchException(request.parent, subRequest.parent)
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        if (subRequest.requisitionMetadata.refusalMessage.isNotEmpty()) {
          throw InvalidFieldValueException("requests.$index.requisition_metadata.refusal_message") {
              "refusal_message cannot be set when registering queued metadata"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        val cmmsRequisition = subRequest.requisitionMetadata.cmmsRequisition
        if (!cmmsRequisitionSet.add(cmmsRequisition)) {
          throw InvalidFieldValueException(
              "requests.$index.requisition_metadata.cmms_requisition"
            ) {
              "cmms requisition $cmmsRequisition is duplicate in the batch of requests"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        val requestId = subRequest.requestId
        if (requestId.isNotEmpty() && !requestIdSet.add(requestId)) {
          throw InvalidFieldValueException("requests.$index.request_id") {
              "request Id $requestId is duplicate in the batch of requests"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        try {
          validateRequisitionMetadataRequest(subRequest, "requests.$index.")
        } catch (e: RequiredFieldNotSetException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        } catch (e: InvalidFieldValueException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        } catch (e: DataProviderMismatchException) {
          throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
        internalCreateRequisitionMetadataRequest {
          this.requestId = requestId
          requisitionMetadata = subRequest.requisitionMetadata.toInternal(dataProviderKey, null)
        }
      }

    val internalResponse: InternalRegisterQueuedRequisitionMetadataResponse =
      try {
        internalClient.registerQueuedRequisitionMetadata(
          internalRegisterQueuedRequisitionMetadataRequest {
            dataProviderResourceId = dataProviderKey.dataProviderId
            requests += internalRequests
            workItem = request.workItem
          }
        )
      } catch (e: StatusException) {
        if (e.status.code == Status.Code.UNIMPLEMENTED) {
          throw e
        }
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS ->
            RequisitionMetadataAlreadyExistsException(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI ->
            RequisitionMetadataAlreadyExistsByBlobUriException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION ->
            RequisitionMetadataAlreadyExistsByCmmsRequisitionException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          else -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return registerQueuedRequisitionMetadataResponse {
      requisitionMetadata +=
        internalResponse.requisitionMetadataList.map { it.toRequisitionMetadata() }
    }
  }

  override suspend fun getRequisitionMetadata(
    request: GetRequisitionMetadataRequest
  ): RequisitionMetadata {
    val key =
      RequisitionMetadataKey.fromName(request.name)
        ?: throw InvalidFieldValueException("requisition_metadata.name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalRequest = internalGetRequisitionMetadataRequest {
      dataProviderResourceId = key.dataProviderId
      requisitionMetadataResourceId = key.requisitionMetadataId
    }
    val internalResponse =
      try {
        internalClient.getRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND ->
            RequisitionMetadataNotFoundException(key.dataProviderId, key.requisitionMetadataId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return internalResponse.toRequisitionMetadata()
  }

  override suspend fun listRequisitionMetadata(
    request: ListRequisitionMetadataRequest
  ): ListRequisitionMetadataResponse {
    // Validate parent.
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("parent")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val dataProviderKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    // Validate page size.
    if (request.pageSize < 0) {
      throw InvalidFieldValueException("page_size")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val pageSize =
      if (request.pageSize == 0) DEFAULT_PAGE_SIZE else request.pageSize.coerceAtMost(MAX_PAGE_SIZE)

    val internalPageToken: InternalListRequisitionMetadataPageToken? =
      if (request.pageToken.isEmpty()) {
        null
      } else {
        try {
          InternalListRequisitionMetadataPageToken.parseFrom(request.pageToken.base64UrlDecode())
        } catch (e: IOException) {
          throw InvalidFieldValueException("page_token", e)
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }

    val internalFilter: InternalListRequisitionMetadataFilter =
      internalListRequisitionMetadataRequestFilter {
        if (request.hasFilter()) {
          stateIn += request.filter.stateInList.map { it.toInternalState() }
          if (request.filter.groupId.isNotEmpty()) {
            groupId = request.filter.groupId
          }
          if (request.filter.report.isNotEmpty()) {
            report = request.filter.report
          }
        }
      }

    val internalResponse: InternalListRequisitionMetadataResponse =
      try {
        internalClient.listRequisitionMetadata(
          internalListRequisitionMetadataRequest {
            this.pageSize = pageSize
            dataProviderResourceId = dataProviderKey.dataProviderId
            filter = internalFilter
            if (internalPageToken != null) {
              pageToken = internalPageToken
            }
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
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return listRequisitionMetadataResponse {
      requisitionMetadata +=
        internalResponse.requisitionMetadataList.map { it.toRequisitionMetadata() }
      if (internalResponse.hasNextPageToken()) {
        nextPageToken = internalResponse.nextPageToken.toByteArray().base64UrlEncode()
      }
    }
  }

  override suspend fun lookupRequisitionMetadata(
    request: LookupRequisitionMetadataRequest
  ): RequisitionMetadata {
    val parentKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("requisition_metadata.parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalRequest = internalLookupRequisitionMetadataRequest {
      dataProviderResourceId = parentKey.dataProviderId
      when (request.lookupKeyCase) {
        LookupRequisitionMetadataRequest.LookupKeyCase.CMMS_REQUISITION ->
          cmmsRequisition = request.cmmsRequisition
        LookupRequisitionMetadataRequest.LookupKeyCase.LOOKUPKEY_NOT_SET ->
          throw InvalidFieldValueException("requisition_metadata.lookup_key")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }
    val internalResponse =
      try {
        internalClient.lookupRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION ->
            RequisitionMetadataNotFoundByCmmsRequisitionException(
                parentKey.dataProviderId,
                request.cmmsRequisition,
              )
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }

    return internalResponse.toRequisitionMetadata()
  }

  override suspend fun fetchLatestCmmsCreateTime(
    request: FetchLatestCmmsCreateTimeRequest
  ): Timestamp {
    val parentKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("requisition_metadata.parent")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    val internalRequest = internalFetchLatestCmmsCreateTimeRequest {
      dataProviderResourceId = parentKey.dataProviderId
    }
    return try {
      internalClient.fetchLatestCmmsCreateTime(internalRequest)
    } catch (e: StatusException) {
      throw when (InternalErrors.getReason(e)) {
        InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
        InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND,
        InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
        InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
        InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
        InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
        InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
        InternalErrors.Reason.ETAG_MISMATCH,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
        InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
        InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
        InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
        InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
        InternalErrors.Reason.INVALID_FIELD_VALUE,
        InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
        InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
        InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
        InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
        InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
        InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
        InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
        InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
        InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
        InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
        InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
        InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
        InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
        null -> Status.INTERNAL.withCause(e).asRuntimeException()
      }
    }
  }

  override suspend fun queueRequisitionMetadata(
    request: QueueRequisitionMetadataRequest
  ): RequisitionMetadata {
    val key =
      RequisitionMetadataKey.fromName(request.name)
        ?: throw InvalidFieldValueException("requisition_metadata.name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    WorkItemKey.fromName(request.workItem)
      ?: throw InvalidFieldValueException("requisition_metadata.work_item")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.etag.isEmpty()) {
      throw InvalidFieldValueException("requisition_metadata.etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val internalRequest = internalQueueRequisitionMetadataRequest {
      dataProviderResourceId = key.dataProviderId
      requisitionMetadataResourceId = key.requisitionMetadataId
      etag = request.etag
      workItem = request.workItem
    }
    val internalResponse =
      try {
        internalClient.queueRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND ->
            RequisitionMetadataNotFoundException(key.dataProviderId, key.requisitionMetadataId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH ->
            EtagMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }
    return internalResponse.toRequisitionMetadata()
  }

  override suspend fun startProcessingRequisitionMetadata(
    request: StartProcessingRequisitionMetadataRequest
  ): RequisitionMetadata {
    val key =
      RequisitionMetadataKey.fromName(request.name)
        ?: throw InvalidFieldValueException("requisition_metadata.name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.etag.isEmpty()) {
      throw InvalidFieldValueException("requisition_metadata.etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalRequest = internalStartProcessingRequisitionMetadataRequest {
      dataProviderResourceId = key.dataProviderId
      requisitionMetadataResourceId = key.requisitionMetadataId
      etag = request.etag
    }
    val internalResponse =
      try {
        internalClient.startProcessingRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND ->
            RequisitionMetadataNotFoundException(key.dataProviderId, key.requisitionMetadataId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH ->
            EtagMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }
    return internalResponse.toRequisitionMetadata()
  }

  override suspend fun fulfillRequisitionMetadata(
    request: FulfillRequisitionMetadataRequest
  ): RequisitionMetadata {
    val key =
      RequisitionMetadataKey.fromName(request.name)
        ?: throw InvalidFieldValueException("requisition_metadata.name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.etag.isEmpty()) {
      throw InvalidFieldValueException("requisition_metadata.etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalRequest = internalFulfillRequisitionMetadataRequest {
      dataProviderResourceId = key.dataProviderId
      requisitionMetadataResourceId = key.requisitionMetadataId
      etag = request.etag
    }
    val internalResponse =
      try {
        internalClient.fulfillRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND ->
            RequisitionMetadataNotFoundException(key.dataProviderId, key.requisitionMetadataId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH ->
            EtagMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }
    return internalResponse.toRequisitionMetadata()
  }

  override suspend fun refuseRequisitionMetadata(
    request: RefuseRequisitionMetadataRequest
  ): RequisitionMetadata {
    val key =
      RequisitionMetadataKey.fromName(request.name)
        ?: throw InvalidFieldValueException("requisition_metadata.name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.etag.isEmpty()) {
      throw InvalidFieldValueException("requisition_metadata.etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.refusalMessage.isEmpty()) {
      throw InvalidFieldValueException("requisition_metadata.refusal_message")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalRequest = internalRefuseRequisitionMetadataRequest {
      dataProviderResourceId = key.dataProviderId
      requisitionMetadataResourceId = key.requisitionMetadataId
      etag = request.etag
      refusalMessage = request.refusalMessage
    }
    val internalResponse =
      try {
        internalClient.refuseRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND ->
            RequisitionMetadataNotFoundException(key.dataProviderId, key.requisitionMetadataId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH ->
            EtagMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }
    return internalResponse.toRequisitionMetadata()
  }

  override suspend fun markWithdrawnRequisitionMetadata(
    request: MarkWithdrawnRequisitionMetadataRequest
  ): RequisitionMetadata {
    val key =
      RequisitionMetadataKey.fromName(request.name)
        ?: throw InvalidFieldValueException("requisition_metadata.name")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    if (request.etag.isEmpty()) {
      throw InvalidFieldValueException("requisition_metadata.etag")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val internalRequest = internalMarkWithdrawnRequisitionMetadataRequest {
      dataProviderResourceId = key.dataProviderId
      requisitionMetadataResourceId = key.requisitionMetadataId
      etag = request.etag
    }
    val internalResponse =
      try {
        internalClient.markWithdrawnRequisitionMetadata(internalRequest)
      } catch (e: StatusException) {
        throw when (InternalErrors.getReason(e)) {
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND ->
            RequisitionMetadataNotFoundException(key.dataProviderId, key.requisitionMetadataId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.ETAG_MISMATCH ->
            EtagMismatchException.fromInternal(e)
              .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
          InternalErrors.Reason.DATA_PROVIDER_MISMATCH,
          InternalErrors.Reason.REQUISITION_METADATA_NOT_FOUND_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_BLOB_URI,
          InternalErrors.Reason.REQUISITION_METADATA_ALREADY_EXISTS_BY_CMMS_REQUISITION,
          InternalErrors.Reason.REQUISITION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_NOT_FOUND,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_STATE_INVALID,
          InternalErrors.Reason.POOL_ASSIGNMENT_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.REQUIRED_FIELD_NOT_SET,
          InternalErrors.Reason.INVALID_FIELD_VALUE,
          InternalErrors.Reason.IMPRESSION_METADATA_NOT_FOUND,
          InternalErrors.Reason.IMPRESSION_METADATA_ALREADY_EXISTS,
          InternalErrors.Reason.IMPRESSION_METADATA_STATE_INVALID,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_NOT_FOUND,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_FILE_ALREADY_EXISTS,
          InternalErrors.Reason.VID_LABELING_JOB_NOT_FOUND,
          InternalErrors.Reason.VID_LABELING_JOB_STATE_INVALID,
          InternalErrors.Reason.VID_LABELING_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_NOT_FOUND,
          InternalErrors.Reason.RANKER_JOB_ALREADY_EXISTS,
          InternalErrors.Reason.RANKER_JOB_STATE_INVALID,
          InternalErrors.Reason.RANK_INDEX_BLOB_NOT_FOUND,
          InternalErrors.Reason.RANK_INDEX_BLOB_ALREADY_EXISTS,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_CONCURRENT,
          InternalErrors.Reason.RAW_IMPRESSION_UPLOAD_ALREADY_EXISTS,
          InternalErrors.Reason.POOL_ASSIGNMENT_NOT_READY,
          null -> Status.INTERNAL.withCause(e).asRuntimeException()
        }
      }
    return internalResponse.toRequisitionMetadata()
  }

  /** Converts an internal [InternalRequisitionMetadata] to a public [RequisitionMetadata]. */
  fun InternalRequisitionMetadata.toRequisitionMetadata(): RequisitionMetadata {
    val source = this
    return requisitionMetadata {
      name =
        RequisitionMetadataKey(source.dataProviderResourceId, source.requisitionMetadataResourceId)
          .toName()
      cmmsRequisition = source.cmmsRequisition
      blobUri = source.blobUri
      blobTypeUrl = source.blobTypeUrl
      groupId = source.groupId
      cmmsCreateTime = source.cmmsCreateTime
      report = source.report
      workItem = source.workItem
      state = source.state.toState()
      createTime = source.createTime
      updateTime = source.updateTime
      refusalMessage = source.refusalMessage
      etag = source.etag
    }
  }

  /**
   * Converts a public [RequisitionMetadata] to an internal [InternalRequisitionMetadata] for
   * creation.
   */
  fun RequisitionMetadata.toInternal(
    dataProviderKey: DataProviderKey,
    requisitionMetadataKey: RequisitionMetadataKey?,
  ): InternalRequisitionMetadata {
    val source = this
    return internalRequisitionMetadata {
      this.dataProviderResourceId = dataProviderKey.dataProviderId
      if (requisitionMetadataKey != null) {
        requisitionMetadataResourceId = requisitionMetadataKey.requisitionMetadataId
      }
      cmmsRequisition = source.cmmsRequisition
      blobUri = source.blobUri
      blobTypeUrl = source.blobTypeUrl
      groupId = source.groupId
      cmmsCreateTime = source.cmmsCreateTime
      report = source.report
      workItem = source.workItem
      refusalMessage = source.refusalMessage
    }
  }

  /** Converts an [InternalState] to a public [RequisitionMetadata.State]. */
  internal fun InternalState.toState(): RequisitionMetadata.State {
    return when (this) {
      InternalState.REQUISITION_METADATA_STATE_STORED -> RequisitionMetadata.State.STORED
      InternalState.REQUISITION_METADATA_STATE_QUEUED -> RequisitionMetadata.State.QUEUED
      InternalState.REQUISITION_METADATA_STATE_PROCESSING -> RequisitionMetadata.State.PROCESSING
      InternalState.REQUISITION_METADATA_STATE_FULFILLED -> RequisitionMetadata.State.FULFILLED
      InternalState.REQUISITION_METADATA_STATE_REFUSED -> RequisitionMetadata.State.REFUSED
      InternalState.REQUISITION_METADATA_STATE_WITHDRAWN -> RequisitionMetadata.State.WITHDRAWN
      InternalState.UNRECOGNIZED,
      InternalState.REQUISITION_METADATA_STATE_UNSPECIFIED -> error("Unrecognized state")
    }
  }

  fun RequisitionMetadata.State.toInternalState(): InternalState {
    return when (this) {
      RequisitionMetadata.State.STORED -> InternalState.REQUISITION_METADATA_STATE_STORED
      RequisitionMetadata.State.QUEUED -> InternalState.REQUISITION_METADATA_STATE_QUEUED
      RequisitionMetadata.State.PROCESSING -> InternalState.REQUISITION_METADATA_STATE_PROCESSING
      RequisitionMetadata.State.FULFILLED -> InternalState.REQUISITION_METADATA_STATE_FULFILLED
      RequisitionMetadata.State.REFUSED -> InternalState.REQUISITION_METADATA_STATE_REFUSED
      RequisitionMetadata.State.WITHDRAWN -> InternalState.REQUISITION_METADATA_STATE_WITHDRAWN
      RequisitionMetadata.State.UNRECOGNIZED,
      RequisitionMetadata.State.STATE_UNSPECIFIED ->
        InternalState.REQUISITION_METADATA_STATE_UNSPECIFIED
    }
  }

  /**
   * Checks whether the specified create requisition metadata request is valid.
   *
   * @throws RequiredFieldNotSetException
   * @throws InvalidFieldValueException
   * @throws DataProviderMismatchException
   */
  private fun validateRequisitionMetadataRequest(
    request: CreateRequisitionMetadataRequest,
    fieldPathPrefix: String,
  ) {
    if (request.parent.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}parent")
    }

    val parentKey =
      DataProviderKey.fromName(request.parent)
        ?: throw InvalidFieldValueException("${fieldPathPrefix}parent")

    val requestId = request.requestId
    if (requestId.isNotEmpty()) {
      try {
        UUID.fromString(requestId)
      } catch (e: IllegalArgumentException) {
        throw InvalidFieldValueException("${fieldPathPrefix}request_id", e)
      }
    }

    if (!request.hasRequisitionMetadata()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}requisition_metadata")
    }

    val requisitionMetadata = request.requisitionMetadata

    if (requisitionMetadata.cmmsRequisition.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}requisition_metadata.cmms_requisition")
    }

    val cmmsRequisitionKey =
      CanonicalRequisitionKey.fromName(request.requisitionMetadata.cmmsRequisition)
        ?: throw InvalidFieldValueException(
          "${fieldPathPrefix}requisition_metadata.cmms_requisition"
        )

    if (cmmsRequisitionKey.dataProviderId != parentKey.dataProviderId) {
      throw DataProviderMismatchException(
        parentKey.dataProviderId,
        cmmsRequisitionKey.dataProviderId,
      )
    }

    if (requisitionMetadata.blobUri.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}requisition_metadata.blob_uri")
    }

    if (requisitionMetadata.blobTypeUrl.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}requisition_metadata.blob_type_url")
    }

    if (requisitionMetadata.groupId.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}requisition_metadata.group_id")
    }

    if (requisitionMetadata.report.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}requisition_metadata.report")
    }

    ReportKey.fromName(request.requisitionMetadata.report)
      ?: throw InvalidFieldValueException("${fieldPathPrefix}requisition_metadata.report")
  }

  companion object {
    private const val DEFAULT_PAGE_SIZE = 50
    private const val MAX_PAGE_SIZE = 100
  }
}
