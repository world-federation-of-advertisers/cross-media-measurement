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

import io.grpc.Status
import io.grpc.StatusException
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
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
) : ImpressionDeletionServiceCoroutineImplBase(coroutineContext) {
  override suspend fun createImpressionDeletion(
    request: CreateImpressionDeletionRequest
  ): ImpressionDeletion {
    val provider = DataProviderKey.fromName(request.parent) ?: throw invalidName()
    val id = request.impressionDeletionId
    if (!DELETION_ID.matches(id) || !request.hasImpressionDeletion()) throw invalidName()
    val deletion = request.impressionDeletion
    val file = deletion.inputFile
    val inputFormat =
      when (file.format) {
        ImpressionScrubParams.InputFormat.PLAINTEXT ->
          ImpressionDeletionDetails.InputFormat.PLAINTEXT
        ImpressionScrubParams.InputFormat.EDP_KMS -> ImpressionDeletionDetails.InputFormat.EDP_KMS
        else -> throw invalidOptions()
      }
    val archiveAction =
      when (deletion.archivedFilesAction) {
        ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES ->
          ImpressionDeletionDetails.ArchivedFilesAction.PURGE_ARCHIVED_FILES
        ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES ->
          ImpressionDeletionDetails.ArchivedFilesAction.DELETE_ARCHIVED_FILES
        else -> throw invalidOptions()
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
    val state =
      when (request.targetState) {
        ImpressionDeletion.State.APPLYING -> InternalDeletion.State.APPLYING
        ImpressionDeletion.State.SUCCEEDED -> InternalDeletion.State.SUCCEEDED
        ImpressionDeletion.State.REJECTED -> InternalDeletion.State.REJECTED
        else -> throw invalidOptions()
      }
    return translate(Operation.ADVANCE) {
      internal
        .advanceImpressionDeletion(
          InternalAdvanceRequest.newBuilder()
            .setKey(parseName(request.name))
            .setTargetState(state)
            .setEtag(request.etag)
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
      val status =
        when (e.status.code) {
          Status.Code.INVALID_ARGUMENT ->
            Status.INVALID_ARGUMENT.withDescription("Invalid impression deletion request")
          Status.Code.NOT_FOUND ->
            Status.NOT_FOUND.withDescription("Impression deletion was not found")
          Status.Code.ALREADY_EXISTS ->
            Status.ALREADY_EXISTS.withDescription("Deletion ID is already in use")
          Status.Code.ABORTED ->
            Status.ABORTED.withDescription("Impression deletion changed; reread and retry")
          Status.Code.FAILED_PRECONDITION ->
            Status.FAILED_PRECONDITION.withDescription(
              if (operation == Operation.CREATE) "The DataProvider has an unfinished deletion"
              else "The requested deletion transition is not allowed"
            )
          Status.Code.UNAVAILABLE -> Status.UNAVAILABLE
          Status.Code.DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED
          Status.Code.CANCELLED -> Status.CANCELLED
          else -> Status.INTERNAL.withDescription("Could not access the impression deletion")
        }
      throw status.asRuntimeException()
    }

  private fun parseName(name: String): ImpressionDeletionKey {
    val parts = name.split('/')
    if (parts.size != 4 || parts[2] != "impressionDeletions" || !DELETION_ID.matches(parts[3])) {
      throw invalidName()
    }
    val provider = DataProviderKey.fromName(parts.take(2).joinToString("/")) ?: throw invalidName()
    return key(provider, parts[3])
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
    val DELETION_ID = Regex("[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?")

    fun invalidName() =
      Status.INVALID_ARGUMENT.withDescription("Invalid impression deletion resource name")
        .asRuntimeException()

    fun invalidOptions() =
      Status.INVALID_ARGUMENT.withDescription("Invalid impression deletion options")
        .asRuntimeException()
  }
}
