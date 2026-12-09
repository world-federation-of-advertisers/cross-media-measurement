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

import com.google.cloud.spanner.ErrorCode
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.SpannerException
import com.google.protobuf.Timestamp
import com.google.protobuf.util.Timestamps
import io.grpc.Status
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.collectIndexed
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.RawImpressionUploadFileResult
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findExistingUploadFilesByRequestIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findProviderUploadFilePageEnd
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRetainedReplacementFiles
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getApplyingImpressionDeletionFencePolicy
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getImpressionDeletionFencePolicy
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadFileByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getUploadFilesByResourceIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertRawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.rawImpressionUploadFileExists
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRawImpressionUploadFiles
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.softDeleteRawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.service.internal.DataProviderMismatchException
import org.wfanet.measurement.edpaggregator.service.internal.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadFileAlreadyExistsException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadFileNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RequiredFieldNotSetException
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.BatchDeleteRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.BatchDeleteRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.CreateRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.DeleteRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.GetRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesPageToken
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesPageTokenKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFile
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
import org.wfanet.measurement.internal.edpaggregator.batchCreateRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.batchDeleteRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadFilesPageToken
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadFile

/**
 * Google Cloud Spanner implementation of the internal RawImpressionUploadFile service.
 *
 * Persists [RawImpressionUploadFile] rows interleaved under their parent RawImpressionUpload,
 * deduplicates creates by `request_id`, soft-deletes via `DeleteTime`, and serves reads back with
 * keyset pagination.
 */
class SpannerRawImpressionUploadFileService(
  private val databaseClient: AsyncDatabaseClient,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  private val idGenerator: IdGenerator = IdGenerator.Default,
  private val sourceBlobCreateTimeLookup: SourceBlobCreateTimeLookup =
    SourceBlobCreateTimeLookup { _, _ ->
      null
    },
) : RawImpressionUploadFileServiceCoroutineImplBase(coroutineContext) {

  fun interface SourceBlobCreateTimeLookup {
    /** Reads the exact object generation's creation time, or returns null if unconfirmed. */
    suspend fun get(blobUri: String, generation: Long): Timestamp?
  }

  override suspend fun createRawImpressionUploadFile(
    request: CreateRawImpressionUploadFileRequest
  ): RawImpressionUploadFile {
    val file: RawImpressionUploadFile = request.rawImpressionUploadFile
    requireValidSourceBlobCreateTime(file, "raw_impression_upload_file.source_blob_create_time")
    if (file.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_file.data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (file.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException(
          "raw_impression_upload_file.raw_impression_upload_resource_id"
        )
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (file.blobUri.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_file.blob_uri")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (file.blobGeneration == 0L) {
      throw RequiredFieldNotSetException("raw_impression_upload_file.blob_generation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (file.blobGeneration < 0L) {
      throw InvalidFieldValueException("raw_impression_upload_file.blob_generation")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (!file.hasEventDate()) {
      throw RequiredFieldNotSetException("raw_impression_upload_file.event_date")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val requestId: String = request.requestId
    if (requestId.isEmpty()) {
      throw RequiredFieldNotSetException("request_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    validateRequestId(requestId, "request_id")
    val verifiedSourceTime = verifiedSourceBlobCreateTime(file)

    val transactionRunner: AsyncDatabaseClient.TransactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=createRawImpressionUploadFile"))
    val result: RawImpressionUploadFile =
      try {
        transactionRunner.run { txn ->
          val uploadResult =
            txn.getRawImpressionUploadByResourceId(
              file.dataProviderResourceId,
              file.rawImpressionUploadResourceId,
            )
          val rawImpressionUploadId = uploadResult.rawImpressionUploadId
          val existingByRequestId: Map<String, RawImpressionUploadFileResult> =
            txn.findExistingUploadFilesByRequestIds(
              file.dataProviderResourceId,
              rawImpressionUploadId,
              listOf(requestId),
            )
          if (existingByRequestId.containsKey(requestId)) {
            val existing = existingByRequestId.getValue(requestId)
            validateIdempotentCreate(existing, file)
            return@run existing.rawImpressionUploadFile
          }
          requireMutableManifest(uploadResult.rawImpressionUpload)
          val source =
            txn
              .retainedReplacementFiles(uploadResult.rawImpressionUpload, listOf(file))
              .get(file.replacementKey())
          val sourceTime =
            source?.sourceBlobCreateTime?.takeIf { source.hasSourceBlobCreateTime() }
              ?: verifiedSourceTime.takeIf { source == null }
          requireSourceAfterRawDeletionCutoff(
            sourceTime,
            txn.getRawDeletionRegistrationCutoff(file.dataProviderResourceId),
          )
          val fileId: Long =
            idGenerator.generateNewId { id ->
              txn.rawImpressionUploadFileExists(
                file.dataProviderResourceId,
                rawImpressionUploadId,
                id,
              )
            }
          val fileResourceId: String = "rawImpressionUploadFile-${UUID.randomUUID()}"
          txn.insertRawImpressionUploadFile(
            fileId,
            file.dataProviderResourceId,
            rawImpressionUploadId,
            fileResourceId,
            file.blobUri,
            file.sizeBytes,
            file.eventDate,
            requestId,
            file.blobGeneration,
            sourceTime,
            source?.replacementSource,
          )
          rawImpressionUploadFile {
            dataProviderResourceId = file.dataProviderResourceId
            rawImpressionUploadResourceId = file.rawImpressionUploadResourceId
            this.fileResourceId = fileResourceId
            blobUri = file.blobUri
            blobGeneration = file.blobGeneration
            if (sourceTime != null) sourceBlobCreateTime = sourceTime
            if (source != null) replacementSource = source.replacementSource
            sizeBytes = file.sizeBytes
            eventDate = file.eventDate
          }
        }
      } catch (e: RawImpressionUploadNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw RawImpressionUploadFileAlreadyExistsException(e)
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        }
        throw e
      }
    if (result.hasCreateTime()) {
      return result
    }
    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return result.copy {
      createTime = commitTimestamp
      updateTime = commitTimestamp
    }
  }

  override suspend fun batchCreateRawImpressionUploadFiles(
    request: BatchCreateRawImpressionUploadFilesRequest
  ): BatchCreateRawImpressionUploadFilesResponse {
    if (request.requestsList.isEmpty()) {
      return BatchCreateRawImpressionUploadFilesResponse.getDefaultInstance()
    }
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val requestIdSet = mutableSetOf<String>()
    request.requestsList.forEachIndexed { index, subRequest ->
      val file: RawImpressionUploadFile = subRequest.rawImpressionUploadFile
      requireValidSourceBlobCreateTime(
        file,
        "requests.$index.raw_impression_upload_file.source_blob_create_time",
      )
      if (
        file.dataProviderResourceId.isNotEmpty() &&
          file.dataProviderResourceId != request.dataProviderResourceId
      ) {
        throw DataProviderMismatchException(
            request.dataProviderResourceId,
            file.dataProviderResourceId,
          )
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (
        file.rawImpressionUploadResourceId.isNotEmpty() &&
          file.rawImpressionUploadResourceId != request.rawImpressionUploadResourceId
      ) {
        throw InvalidFieldValueException(
            "requests.$index.raw_impression_upload_file.raw_impression_upload_resource_id"
          ) {
            "raw_impression_upload_resource_id does not match the parent"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (file.blobUri.isEmpty()) {
        throw RequiredFieldNotSetException("requests.$index.raw_impression_upload_file.blob_uri")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (file.blobGeneration == 0L) {
        throw RequiredFieldNotSetException(
            "requests.$index.raw_impression_upload_file.blob_generation"
          )
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (file.blobGeneration < 0L) {
        throw InvalidFieldValueException(
            "requests.$index.raw_impression_upload_file.blob_generation"
          )
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!file.hasEventDate()) {
        throw RequiredFieldNotSetException("requests.$index.raw_impression_upload_file.event_date")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      val subRequestId: String = subRequest.requestId
      if (subRequestId.isEmpty()) {
        throw RequiredFieldNotSetException("requests.$index.request_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!requestIdSet.add(subRequestId)) {
        throw InvalidFieldValueException("requests.$index.request_id") {
            "request id $subRequestId is duplicate in the batch of requests"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      validateRequestId(subRequestId, "requests.$index.request_id")
    }
    // Complete external reads before opening the transaction; a Spanner retry must not repeat them.
    val verifiedSourceTimes = coroutineScope {
      request.requestsList
        .map { subRequest ->
          async { verifiedSourceBlobCreateTime(subRequest.rawImpressionUploadFile) }
        }
        .awaitAll()
    }

    val transactionRunner: AsyncDatabaseClient.TransactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=batchCreateRawImpressionUploadFiles"))
    val results: List<RawImpressionUploadFile> =
      try {
        transactionRunner.run { txn ->
          val uploadResult =
            txn.getRawImpressionUploadByResourceId(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
            )
          val rawImpressionUploadId = uploadResult.rawImpressionUploadId
          val existingByRequestId: Map<String, RawImpressionUploadFileResult> =
            txn.findExistingUploadFilesByRequestIds(
              request.dataProviderResourceId,
              rawImpressionUploadId,
              request.requestsList.map { it.requestId },
            )
          val retainedFiles =
            txn.retainedReplacementFiles(
              uploadResult.rawImpressionUpload,
              request.requestsList
                .filter { it.requestId !in existingByRequestId }
                .map { it.rawImpressionUploadFile },
            )
          val deletionCutoff = txn.getRawDeletionRegistrationCutoff(request.dataProviderResourceId)
          request.requestsList.zip(verifiedSourceTimes).map { (subRequest, verifiedSourceTime) ->
            if (
              subRequest.requestId.isNotEmpty() &&
                existingByRequestId.containsKey(subRequest.requestId)
            ) {
              val existing = existingByRequestId.getValue(subRequest.requestId)
              validateIdempotentCreate(existing, subRequest.rawImpressionUploadFile)
              return@map existing.rawImpressionUploadFile
            }
            requireMutableManifest(uploadResult.rawImpressionUpload)
            val blobUri: String = subRequest.rawImpressionUploadFile.blobUri
            val sizeBytes: Long = subRequest.rawImpressionUploadFile.sizeBytes
            val fileProto = subRequest.rawImpressionUploadFile
            val source = retainedFiles[fileProto.replacementKey()]
            val sourceTime =
              source?.sourceBlobCreateTime?.takeIf { source.hasSourceBlobCreateTime() }
                ?: verifiedSourceTime.takeIf { source == null }
            requireSourceAfterRawDeletionCutoff(sourceTime, deletionCutoff)
            val fileId: Long =
              idGenerator.generateNewId { id ->
                txn.rawImpressionUploadFileExists(
                  request.dataProviderResourceId,
                  rawImpressionUploadId,
                  id,
                )
              }
            val fileResourceId: String = "rawImpressionUploadFile-${UUID.randomUUID()}"
            txn.insertRawImpressionUploadFile(
              fileId,
              request.dataProviderResourceId,
              rawImpressionUploadId,
              fileResourceId,
              blobUri,
              sizeBytes,
              fileProto.eventDate,
              subRequest.requestId,
              fileProto.blobGeneration,
              sourceTime,
              source?.replacementSource,
            )
            rawImpressionUploadFile {
              dataProviderResourceId = request.dataProviderResourceId
              rawImpressionUploadResourceId = request.rawImpressionUploadResourceId
              this.fileResourceId = fileResourceId
              this.blobUri = blobUri
              blobGeneration = fileProto.blobGeneration
              if (sourceTime != null) sourceBlobCreateTime = sourceTime
              if (source != null) replacementSource = source.replacementSource
              this.sizeBytes = sizeBytes
              eventDate = fileProto.eventDate
            }
          }
        }
      } catch (e: RawImpressionUploadNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw RawImpressionUploadFileAlreadyExistsException(e)
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        }
        throw e
      }
    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return batchCreateRawImpressionUploadFilesResponse {
      rawImpressionUploadFiles +=
        results.map { result ->
          if (result.hasCreateTime()) {
            result
          } else {
            result.copy {
              createTime = commitTimestamp
              updateTime = commitTimestamp
            }
          }
        }
    }
  }

  private data class ReplacementKey(
    val uri: String,
    val generation: Long,
    val size: Long,
    val eventDate: com.google.type.Date,
  )

  private fun RawImpressionUploadFile.replacementKey() =
    ReplacementKey(blobUri, blobGeneration, sizeBytes, eventDate)

  private suspend fun AsyncDatabaseClient.ReadContext.retainedReplacementFiles(
    upload: RawImpressionUpload,
    files: List<RawImpressionUploadFile>,
  ): Map<ReplacementKey, RawImpressionUploadFile> {
    if (
      upload.evictionOperationId.isEmpty() || upload.replacesRawImpressionUploadResourceId.isEmpty()
    ) {
      return emptyMap()
    }
    return findRetainedReplacementFiles(upload.dataProviderResourceId, upload.doneBlobUri, files)
      .groupBy { it.replacementKey() }
      .mapValues { (_, candidates) ->
        check(candidates.map { it.replacementSource }.distinct().size == 1) {
          "Retained file has conflicting replacement sources"
        }
        candidates.firstOrNull { it.hasSourceBlobCreateTime() } ?: candidates.first()
      }
  }

  private suspend fun verifiedSourceBlobCreateTime(file: RawImpressionUploadFile): Timestamp? {
    if (!file.hasSourceBlobCreateTime()) return null
    return sourceBlobCreateTimeLookup.get(file.blobUri, file.blobGeneration)?.takeIf {
      it == file.sourceBlobCreateTime
    }
  }

  private fun validateIdempotentCreate(
    existing: RawImpressionUploadFileResult,
    requested: RawImpressionUploadFile,
  ) {
    if (
      existing.createBlobUri != requested.blobUri ||
        existing.createBlobGeneration != requested.blobGeneration ||
        (existing.rawImpressionUploadFile.hasSourceBlobCreateTime() &&
          requested.hasSourceBlobCreateTime() &&
          existing.rawImpressionUploadFile.sourceBlobCreateTime !=
            requested.sourceBlobCreateTime) ||
        existing.createSizeBytes != requested.sizeBytes ||
        existing.rawImpressionUploadFile.eventDate != requested.eventDate
    ) {
      throw RawImpressionUploadFileAlreadyExistsException()
        .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
    }
  }

  override suspend fun getRawImpressionUploadFile(
    request: GetRawImpressionUploadFileRequest
  ): RawImpressionUploadFile {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.fileResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("file_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    return try {
      databaseClient.singleUse().use { txn ->
        txn
          .getRawImpressionUploadFileByResourceId(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            request.fileResourceId,
          )
          .rawImpressionUploadFile
      }
    } catch (e: RawImpressionUploadFileNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    }
  }

  override suspend fun listRawImpressionUploadFiles(
    request: ListRawImpressionUploadFilesRequest
  ): ListRawImpressionUploadFilesResponse {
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
    val pageSize: Int =
      if (request.pageSize == 0) {
        DEFAULT_PAGE_SIZE
      } else {
        request.pageSize.coerceAtMost(MAX_PAGE_SIZE)
      }
    val after: ListRawImpressionUploadFilesPageToken.After? =
      if (request.hasPageToken()) request.pageToken.after else null
    val indexedSweep =
      request.rawImpressionUploadResourceId.isEmpty() && request.filter.blobUriInCount == 0
    val readContext =
      if (indexedSweep) databaseClient.readOnlyTransaction() else databaseClient.singleUse()
    readContext.use { txn ->
      val pageEnd =
        if (indexedSweep) {
          txn.findProviderUploadFilePageEnd(
            request.dataProviderResourceId,
            request.filter,
            pageSize + 1,
            request.showDeleted,
            after,
          ) ?: return ListRawImpressionUploadFilesResponse.getDefaultInstance()
        } else {
          null
        }
      val fileFlow =
        txn.readRawImpressionUploadFiles(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.filter,
          pageSize + 1,
          request.showDeleted,
          after,
          pageEnd,
        )
      return listRawImpressionUploadFilesResponse {
        fileFlow.collectIndexed { index, result ->
          val file = result.rawImpressionUploadFile
          if (index == pageSize) {
            nextPageToken = listRawImpressionUploadFilesPageToken {
              this.after =
                ListRawImpressionUploadFilesPageTokenKt.after {
                  createTime =
                    this@listRawImpressionUploadFilesResponse.rawImpressionUploadFiles
                      .last()
                      .createTime
                  rawImpressionUploadResourceId =
                    this@listRawImpressionUploadFilesResponse.rawImpressionUploadFiles
                      .last()
                      .rawImpressionUploadResourceId
                  fileResourceId =
                    this@listRawImpressionUploadFilesResponse.rawImpressionUploadFiles
                      .last()
                      .fileResourceId
                }
            }
          } else {
            rawImpressionUploadFiles += file
          }
        }
      }
    }
  }

  override suspend fun deleteRawImpressionUploadFile(
    request: DeleteRawImpressionUploadFileRequest
  ): RawImpressionUploadFile {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.fileResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("file_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val transactionRunner: AsyncDatabaseClient.TransactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=deleteRawImpressionUploadFile"))
    val deletedFile: RawImpressionUploadFile =
      try {
        transactionRunner.run { txn ->
          val upload =
            txn
              .getRawImpressionUploadByResourceId(
                request.dataProviderResourceId,
                request.rawImpressionUploadResourceId,
              )
              .rawImpressionUpload
          requireMutableManifest(upload)
          val result: RawImpressionUploadFileResult =
            txn.getRawImpressionUploadFileByResourceId(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.fileResourceId,
            )
          if (result.rawImpressionUploadFile.hasDeleteTime()) {
            throw RawImpressionUploadFileNotFoundException(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.fileResourceId,
            )
          }
          txn.softDeleteRawImpressionUploadFile(
            request.dataProviderResourceId,
            result.rawImpressionUploadId,
            result.fileId,
          )
          result.rawImpressionUploadFile.copy {
            clearUpdateTime()
            clearDeleteTime()
          }
        }
      } catch (e: RawImpressionUploadFileNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      }
    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return deletedFile.copy {
      updateTime = commitTimestamp
      deleteTime = commitTimestamp
    }
  }

  override suspend fun batchDeleteRawImpressionUploadFiles(
    request: BatchDeleteRawImpressionUploadFilesRequest
  ): BatchDeleteRawImpressionUploadFilesResponse {
    if (request.requestsList.isEmpty()) {
      return BatchDeleteRawImpressionUploadFilesResponse.getDefaultInstance()
    }
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val fileResourceIdSet = mutableSetOf<String>()
    request.requestsList.forEachIndexed { index, subRequest ->
      if (
        subRequest.dataProviderResourceId.isNotEmpty() &&
          subRequest.dataProviderResourceId != request.dataProviderResourceId
      ) {
        throw DataProviderMismatchException(
            request.dataProviderResourceId,
            subRequest.dataProviderResourceId,
          )
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (
        subRequest.rawImpressionUploadResourceId.isNotEmpty() &&
          subRequest.rawImpressionUploadResourceId != request.rawImpressionUploadResourceId
      ) {
        throw InvalidFieldValueException("requests.$index.raw_impression_upload_resource_id") {
            "raw_impression_upload_resource_id does not match the parent"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (subRequest.fileResourceId.isEmpty()) {
        throw RequiredFieldNotSetException("requests.$index.file_resource_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!fileResourceIdSet.add(subRequest.fileResourceId)) {
        throw InvalidFieldValueException("requests.$index.file_resource_id") {
            "file_resource_id is duplicate in the batch of requests"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }
    val transactionRunner: AsyncDatabaseClient.TransactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=batchDeleteRawImpressionUploadFiles"))
    val deletedList: List<RawImpressionUploadFile> =
      try {
        transactionRunner.run { txn ->
          val upload =
            txn
              .getRawImpressionUploadByResourceId(
                request.dataProviderResourceId,
                request.rawImpressionUploadResourceId,
              )
              .rawImpressionUpload
          requireMutableManifest(upload)
          val existingByResourceId: Map<String, RawImpressionUploadFileResult> =
            txn.getUploadFilesByResourceIds(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
              request.requestsList.map { it.fileResourceId },
            )
          request.requestsList.map { subRequest ->
            val result: RawImpressionUploadFileResult? =
              existingByResourceId[subRequest.fileResourceId]
            if (result == null || result.rawImpressionUploadFile.hasDeleteTime()) {
              throw RawImpressionUploadFileNotFoundException(
                request.dataProviderResourceId,
                request.rawImpressionUploadResourceId,
                subRequest.fileResourceId,
              )
            }
            txn.softDeleteRawImpressionUploadFile(
              request.dataProviderResourceId,
              result.rawImpressionUploadId,
              result.fileId,
            )
            result.rawImpressionUploadFile
          }
        }
      } catch (e: RawImpressionUploadFileNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      }
    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return batchDeleteRawImpressionUploadFilesResponse {
      rawImpressionUploadFiles +=
        deletedList.map {
          it.copy {
            updateTime = commitTimestamp
            deleteTime = commitTimestamp
          }
        }
    }
  }

  private suspend fun AsyncDatabaseClient.ReadContext.getRawDeletionRegistrationCutoff(
    provider: String
  ): Timestamp? {
    val fence = getVidLabelingEvictionFence(provider)
    val policy =
      if (fence?.state == VID_LABELING_EVICTION_FENCE_STATE_EVICTING) {
        getImpressionDeletionFencePolicy(provider, fence.evictionOperationId)
      } else {
        getApplyingImpressionDeletionFencePolicy(provider)
      }
    return policy?.cutoff?.toProto()
  }

  private fun requireSourceAfterRawDeletionCutoff(source: Timestamp?, cutoff: Timestamp?) {
    if (cutoff != null && (source == null || Timestamps.compare(source, cutoff) <= 0)) {
      throw Status.FAILED_PRECONDITION.withDescription(
          "Wait for impression deletion to finish before registering an older or unverified file"
        )
        .asRuntimeException()
    }
  }

  private fun requireValidSourceBlobCreateTime(file: RawImpressionUploadFile, field: String) {
    if (file.hasSourceBlobCreateTime() && !Timestamps.isValid(file.sourceBlobCreateTime)) {
      throw InvalidFieldValueException(field).asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  private fun validateRequestId(requestId: String, fieldName: String) {
    try {
      UUID.fromString(requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException(fieldName, e)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  private fun requireMutableManifest(upload: RawImpressionUpload) {
    if (
      upload.registrationComplete ||
        upload.state != RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED
    ) {
      throw Status.FAILED_PRECONDITION.withDescription(
          "RawImpressionUpload ${upload.rawImpressionUploadResourceId} manifest is immutable"
        )
        .asRuntimeException()
    }
  }

  companion object {
    private const val MAX_PAGE_SIZE = 1000
    private const val DEFAULT_PAGE_SIZE = 50
  }
}
