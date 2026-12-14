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

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.rpc.errorInfo
import io.grpc.Status
import io.grpc.StatusException
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.service.Errors
import org.wfanet.measurement.edpaggregator.service.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.RequiredFieldNotSetException
import org.wfanet.measurement.edpaggregator.service.internal.Errors as InternalErrors
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams
import org.wfanet.measurement.internal.edpaggregator.AdvanceImpressionDeletionRequest as InternalAdvanceRequest
import org.wfanet.measurement.internal.edpaggregator.CreateImpressionDeletionRequest as InternalCreateRequest
import org.wfanet.measurement.internal.edpaggregator.GetImpressionDeletionRequest as InternalGetRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletion as InternalDeletion
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionDetails
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionKey
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub

/** Public operator and coordinator API for a deletion and all of its WorkItems. */
class ImpressionDeletionService(
  private val internal: ImpressionDeletionServiceCoroutineStub,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  allowedDataProvider: String? = null,
) : ImpressionDeletionServiceCoroutineImplBase(coroutineContext) {
  private val allowedProvider =
    allowedDataProvider?.let {
      requireNotNull(DataProviderKey.fromName(it)) { "Invalid configured deletion DataProvider" }
    }

  override suspend fun createImpressionDeletion(
    request: CreateImpressionDeletionRequest
  ): ImpressionDeletion {
    required(request.parent, "parent")
    val provider = DataProviderKey.fromName(request.parent) ?: invalidField("parent")
    checkProvider(provider, "parent")
    val id = request.impressionDeletionId
    required(id, "impression_deletion_id")
    if (!DELETION_ID.matches(id)) invalidField("impression_deletion_id")
    if (!request.hasImpressionDeletion()) missingField("impression_deletion")
    val deletion = request.impressionDeletion
    required(deletion.referenceBucketColumn, "impression_deletion.reference_bucket_column")
    if (deletion.referenceBucketColumn.length > 1024) {
      invalidField("impression_deletion.reference_bucket_column")
    }
    if (!deletion.hasInputFile()) missingField("impression_deletion.input_file")
    val file = deletion.inputFile
    required(file.uri, "impression_deletion.input_file.uri")
    if (file.uri.length > 2048 || !GCS_OBJECT.matches(file.uri)) {
      invalidField("impression_deletion.input_file.uri")
    }
    if (file.generation <= 0) invalidField("impression_deletion.input_file.generation")
    val inputFormat =
      when (file.format) {
        ImpressionScrubParams.InputFormat.PLAINTEXT ->
          ImpressionDeletionDetails.InputFormat.PLAINTEXT
        ImpressionScrubParams.InputFormat.EDP_KMS -> ImpressionDeletionDetails.InputFormat.EDP_KMS
        else -> invalidField("impression_deletion.input_file.format")
      }
    val archiveAction =
      when (deletion.archivedFilesAction) {
        ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES ->
          ImpressionDeletionDetails.ArchivedFilesAction.PURGE_ARCHIVED_FILES
        ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES ->
          ImpressionDeletionDetails.ArchivedFilesAction.DELETE_ARCHIVED_FILES
        else -> invalidField("impression_deletion.archived_files_action")
      }
    val details =
      ImpressionDeletionDetails.newBuilder()
        .setReferenceBucketColumn(deletion.referenceBucketColumn)
        .setRequestFileUri(file.uri)
        .setRequestFileGeneration(file.generation)
        .setInputFormat(inputFormat)
        .setArchivedFilesAction(archiveAction)
        .setPurgeRankMaps(deletion.purgeRankMaps)
        .build()

    return translate(Operation.CREATE) {
      internal
        .createImpressionDeletion(
          InternalCreateRequest.newBuilder().setKey(key(provider, id)).setDetails(details).build()
        )
        .toPublic()
    }
  }

  override suspend fun getImpressionDeletion(
    request: GetImpressionDeletionRequest
  ): ImpressionDeletion =
    translate(Operation.GET) {
      internal
        .getImpressionDeletion(
          InternalGetRequest.newBuilder().setKey(parseName(request.name)).build()
        )
        .toPublic()
    }

  override suspend fun advanceImpressionDeletion(
    request: AdvanceImpressionDeletionRequest
  ): ImpressionDeletion {
    val key = parseName(request.name)
    required(request.etag, "etag")
    if (request.etag.length > MAX_ETAG_LENGTH) invalidField("etag")
    val state =
      when (request.targetState) {
        ImpressionDeletion.State.APPLYING -> InternalDeletion.State.APPLYING
        ImpressionDeletion.State.RANKS_CLEANED -> InternalDeletion.State.RANKS_CLEANED
        ImpressionDeletion.State.SUCCEEDED -> InternalDeletion.State.SUCCEEDED
        ImpressionDeletion.State.REJECTED -> InternalDeletion.State.REJECTED
        else -> invalidField("target_state")
      }
    val attemptField = "work_item_attempt_number"
    if (state != InternalDeletion.State.REJECTED) {
      if (!request.hasWorkItemAttemptNumber()) missingField(attemptField)
      if (request.workItemAttemptNumber <= 0) invalidField(attemptField)
    } else if (request.hasWorkItemAttemptNumber()) {
      invalidField(attemptField)
    }
    return translate(Operation.ADVANCE) {
      internal
        .advanceImpressionDeletion(
          InternalAdvanceRequest.newBuilder()
            .setKey(key)
            .setTargetState(state)
            .setEtag(request.etag)
            .apply {
              if (request.hasWorkItemAttemptNumber()) {
                setWorkItemAttemptNumber(request.workItemAttemptNumber)
              }
            }
            .build()
        )
        .toPublic()
    }
  }

  private enum class Operation {
    CREATE,
    GET,
    ADVANCE,
  }

  private suspend fun translate(
    operation: Operation,
    block: suspend () -> ImpressionDeletion,
  ): ImpressionDeletion =
    try {
      block()
    } catch (e: StatusException) {
      val info = e.errorInfo
      val superseded =
        e.status.code == Status.Code.ABORTED &&
          info?.domain == InternalErrors.DOMAIN &&
          info.reason == InternalErrors.IMPRESSION_DELETION_ATTEMPT_SUPERSEDED
      val healingInProgress =
        operation == Operation.CREATE &&
          info?.domain == InternalErrors.DOMAIN &&
          info.reason == InternalErrors.UPLOAD_HEALING_IN_PROGRESS
      val status =
        when (e.status.code) {
          Status.Code.INVALID_ARGUMENT ->
            Status.INVALID_ARGUMENT.withDescription("Invalid impression deletion request")
          Status.Code.NOT_FOUND ->
            Status.NOT_FOUND.withDescription("Impression deletion was not found")
          Status.Code.ALREADY_EXISTS ->
            Status.ALREADY_EXISTS.withDescription("Deletion ID is already in use")
          Status.Code.ABORTED ->
            Status.ABORTED.withDescription(
              if (superseded) "A different WorkItem attempt owns this deletion transition"
              else "Impression deletion changed; reread and retry"
            )
          Status.Code.FAILED_PRECONDITION ->
            Status.FAILED_PRECONDITION.withDescription(
              when {
                healingInProgress ->
                  "Finish the DataProvider's pending correction or upload healing, then retry deletion"
                operation == Operation.CREATE -> "The DataProvider has an unfinished deletion"
                else -> "The requested deletion transition is not allowed"
              }
            )
          Status.Code.UNAVAILABLE -> Status.UNAVAILABLE
          Status.Code.DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED
          Status.Code.CANCELLED -> Status.CANCELLED
          else -> Status.INTERNAL.withDescription("Could not access the impression deletion")
        }
      val reason =
        when (e.status.code) {
          Status.Code.NOT_FOUND -> Errors.Reason.IMPRESSION_DELETION_NOT_FOUND
          Status.Code.ALREADY_EXISTS -> Errors.Reason.IMPRESSION_DELETION_ALREADY_EXISTS
          Status.Code.ABORTED ->
            if (superseded) Errors.Reason.IMPRESSION_DELETION_ATTEMPT_SUPERSEDED
            else Errors.Reason.ETAG_MISMATCH
          Status.Code.FAILED_PRECONDITION ->
            when {
              healingInProgress -> Errors.Reason.UPLOAD_HEALING_IN_PROGRESS
              operation == Operation.CREATE -> Errors.Reason.IMPRESSION_DELETION_IN_PROGRESS
              else -> Errors.Reason.IMPRESSION_DELETION_STATE_INVALID
            }
          else -> null
        }
      if (reason == null) throw status.asRuntimeException()
      throw status.asRuntimeException(
        errorInfo {
          domain = Errors.DOMAIN
          this.reason = reason.name
        }
      )
    }

  private fun parseName(name: String): ImpressionDeletionKey {
    required(name, "name")
    val parts = name.split('/')
    if (parts.size != 4 || parts[2] != "impressionDeletions" || !DELETION_ID.matches(parts[3])) {
      invalidField("name")
    }
    val provider = DataProviderKey.fromName(parts.take(2).joinToString("/")) ?: invalidField("name")
    checkProvider(provider, "name")
    return key(provider, parts[3])
  }

  private fun checkProvider(provider: DataProviderKey, field: String) {
    if (allowedProvider != null && allowedProvider != provider) {
      throw Status.PERMISSION_DENIED.withDescription(
          "Impression deletions are not enabled for this DataProvider"
        )
        .asRuntimeException(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_DELETION_PROVIDER_OUT_OF_SCOPE.name
            metadata[Errors.Metadata.FIELD_NAME.key] = field
          }
        )
    }
  }

  private fun key(provider: DataProviderKey, id: String): ImpressionDeletionKey =
    ImpressionDeletionKey.newBuilder()
      .setDataProviderResourceId(provider.dataProviderId)
      .setImpressionDeletionResourceId(id)
      .build()

  private fun InternalDeletion.toPublic(): ImpressionDeletion {
    val format =
      when (details.inputFormat) {
        ImpressionDeletionDetails.InputFormat.PLAINTEXT ->
          ImpressionScrubParams.InputFormat.PLAINTEXT
        ImpressionDeletionDetails.InputFormat.EDP_KMS -> ImpressionScrubParams.InputFormat.EDP_KMS
        else -> error("Stored impression deletion has no input format")
      }
    val archiveAction =
      when (details.archivedFilesAction) {
        ImpressionDeletionDetails.ArchivedFilesAction.PURGE_ARCHIVED_FILES ->
          ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES
        ImpressionDeletionDetails.ArchivedFilesAction.DELETE_ARCHIVED_FILES ->
          ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
        else -> error("Stored impression deletion has no archives action")
      }
    val phase =
      when (state) {
        InternalDeletion.State.PREPARING -> ImpressionDeletion.State.PREPARING
        InternalDeletion.State.APPLYING -> ImpressionDeletion.State.APPLYING
        InternalDeletion.State.RANKS_CLEANED -> ImpressionDeletion.State.RANKS_CLEANED
        InternalDeletion.State.SUCCEEDED -> ImpressionDeletion.State.SUCCEEDED
        InternalDeletion.State.REJECTED -> ImpressionDeletion.State.REJECTED
        else -> error("Stored impression deletion has no state")
      }
    return ImpressionDeletion.newBuilder()
      .setName(
        "dataProviders/" +
          key.dataProviderResourceId +
          "/impressionDeletions/" +
          key.impressionDeletionResourceId
      )
      .setReferenceBucketColumn(details.referenceBucketColumn)
      .setInputFile(
        ImpressionDeletion.InputFile.newBuilder()
          .setUri(details.requestFileUri)
          .setGeneration(details.requestFileGeneration)
          .setFormat(format)
      )
      .setArchivedFilesAction(archiveAction)
      .setPurgeRankMaps(details.purgeRankMaps)
      .setState(phase)
      .setCreateTime(createTime)
      .setUpdateTime(updateTime)
      .setEtag(etag)
      .build()
  }

  private companion object {
    const val MAX_ETAG_LENGTH = 128
    val DELETION_ID = Regex("[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?")
    val GCS_OBJECT = Regex("gs://[^/]+/.+")

    fun required(value: String, field: String) {
      if (value.isBlank()) missingField(field)
    }

    fun missingField(field: String): Nothing =
      throw RequiredFieldNotSetException(field)
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

    fun invalidField(field: String): Nothing =
      throw InvalidFieldValueException(field).asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
  }
}
