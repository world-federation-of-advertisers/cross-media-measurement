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
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.edpaggregator.service.RankIndexBlobKey
import org.wfanet.measurement.edpaggregator.v1alpha.FinalizeImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.FinalizeImpressionScrubPublicationResponse
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublication
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.LookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.LookupPendingImpressionScrubPublicationResponse
import org.wfanet.measurement.edpaggregator.v1alpha.PrepareImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.PrepareImpressionScrubPublicationResponse
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubOperation
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication as InternalPublication
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub as InternalStub
import org.wfanet.measurement.internal.edpaggregator.commitImpressionScrubPublicationRequest as internalCommitRequest
import org.wfanet.measurement.internal.edpaggregator.lookupPendingImpressionScrubPublicationRequest as internalLookupRequest
import org.wfanet.measurement.internal.edpaggregator.prepareImpressionScrubPublicationRequest as internalPrepareRequest

/** Public Metadata Storage boundary for generation-pinned impression deletion publications. */
class ImpressionScrubPublicationService(
  private val internalStub: InternalStub,
  private val authorizeProvider: (String) -> Unit,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : ImpressionScrubPublicationServiceCoroutineImplBase(coroutineContext) {
  override suspend fun prepareImpressionScrubPublication(
    request: PrepareImpressionScrubPublicationRequest
  ): PrepareImpressionScrubPublicationResponse {
    val operation = authorizeOperation(request.parent, request.operationId)
    val publication = request.publication.toInternal(operation.dataProviderResourceId)
    backend {
      internalStub.prepareImpressionScrubPublication(
        internalPrepareRequest {
          this.operation = operation
          this.publication = publication
        }
      )
    }
    return PrepareImpressionScrubPublicationResponse.getDefaultInstance()
  }

  override suspend fun lookupPendingImpressionScrubPublication(
    request: LookupPendingImpressionScrubPublicationRequest
  ): LookupPendingImpressionScrubPublicationResponse {
    val operation = authorizeOperation(request.parent, request.operationId)
    val response = backend {
      internalStub.lookupPendingImpressionScrubPublication(
        internalLookupRequest { this.operation = operation }
      )
    }
    val result = LookupPendingImpressionScrubPublicationResponse.newBuilder()
    if (response.hasPublication())
      result.setPublication(response.publication.toPublic(operation.dataProviderResourceId))
    return result.build()
  }

  override suspend fun finalizeImpressionScrubPublication(
    request: FinalizeImpressionScrubPublicationRequest
  ): FinalizeImpressionScrubPublicationResponse {
    val operation = authorizeOperation(request.parent, request.operationId)
    val publication = request.publication.toInternal(operation.dataProviderResourceId)
    if (
      request.publishedGeneration <= 0 ||
        request.publishedGeneration == publication.original.generation ||
        request.publishedSizeBytes <= 0
    )
      invalidPublication()
    backend {
      internalStub.commitImpressionScrubPublication(
        internalCommitRequest {
          this.operation = operation
          this.publication = publication
          publishedGeneration = request.publishedGeneration
          publishedSizeBytes = request.publishedSizeBytes
        }
      )
    }
    return FinalizeImpressionScrubPublicationResponse.getDefaultInstance()
  }

  private fun authorizeOperation(parent: String, operationId: String): ImpressionScrubOperation {
    val provider =
      DataProviderKey.fromName(parent)
        ?: throw Status.INVALID_ARGUMENT.withDescription("Invalid data provider resource name")
          .asRuntimeException()
    authorizeProvider(provider.dataProviderId)
    val id =
      try {
        UUID.fromString(operationId)
      } catch (_: IllegalArgumentException) {
        null
      }
    if (id == null || id.version() != 4 || id.variant() != 2 || id.toString() != operationId) {
      throw Status.INVALID_ARGUMENT.withDescription("operation_id must be a UUID4")
        .asRuntimeException()
    }
    return ImpressionScrubOperation.newBuilder()
      .setDataProviderResourceId(provider.dataProviderId)
      .setOperationId(operationId)
      .build()
  }

  private fun ImpressionScrubPublication.toInternal(providerId: String): InternalPublication {
    if (!hasOriginal() || !hasStaged() || original.uri == staged.uri) invalidPublication()
    val builder =
      InternalPublication.newBuilder()
        .setOriginal(original.toInternal())
        .setStaged(staged.toInternal())
    when (targetCase) {
      ImpressionScrubPublication.TargetCase.RAW ->
        builder.setRaw(InternalPublication.Raw.getDefaultInstance())
      ImpressionScrubPublication.TargetCase.RANK -> {
        val key = RankIndexBlobKey.fromName(rank.rankIndexBlob)
        if (
          key == null ||
            key.dataProviderId != providerId ||
            rank.registeredBlobUri.isBlank() ||
            rank.registeredBlobUri.encodeToByteArray().size > MAX_URI_BYTES ||
            (!rank.oldChecksum.isEmpty && rank.oldChecksum.size() != SHA256_BYTES) ||
            rank.newChecksum.size() != SHA256_BYTES ||
            rank.oldChecksum == rank.newChecksum
        )
          invalidPublication()
        builder.setRank(
          InternalPublication.Rank.newBuilder()
            .setRawImpressionUploadResourceId(key.rawImpressionUploadId)
            .setRankIndexBlobResourceId(key.rankIndexBlobId)
            .setCatalogUri(rank.registeredBlobUri)
            .setOldChecksum(rank.oldChecksum)
            .setNewChecksum(rank.newChecksum)
        )
      }
      else -> invalidPublication()
    }
    return builder.build()
  }

  private fun ImpressionScrubPublication.ObjectVersion.toInternal():
    InternalPublication.ObjectVersion {
    if (
      generation <= 0 ||
        uri.encodeToByteArray().size > MAX_URI_BYTES ||
        !uri.startsWith("gs://") ||
        uri.indexOf('/', startIndex = 5) !in 6 until uri.lastIndex
    )
      invalidPublication()
    return InternalPublication.ObjectVersion.newBuilder()
      .setUri(uri)
      .setGeneration(generation)
      .build()
  }

  private fun InternalPublication.toPublic(providerId: String): ImpressionScrubPublication {
    val builder =
      ImpressionScrubPublication.newBuilder()
        .setOriginal(original.toPublic())
        .setStaged(staged.toPublic())
    when (targetCase) {
      InternalPublication.TargetCase.RAW ->
        builder.setRaw(ImpressionScrubPublication.Raw.getDefaultInstance())
      InternalPublication.TargetCase.RANK ->
        builder.setRank(
          ImpressionScrubPublication.Rank.newBuilder()
            .setRankIndexBlob(
              RankIndexBlobKey(
                  providerId,
                  rank.rawImpressionUploadResourceId,
                  rank.rankIndexBlobResourceId,
                )
                .toName()
            )
            .setRegisteredBlobUri(rank.catalogUri)
            .setOldChecksum(rank.oldChecksum)
            .setNewChecksum(rank.newChecksum)
        )
      else ->
        throw Status.INTERNAL.withDescription("Invalid stored publication").asRuntimeException()
    }
    return builder.build()
  }

  private fun InternalPublication.ObjectVersion.toPublic():
    ImpressionScrubPublication.ObjectVersion =
    ImpressionScrubPublication.ObjectVersion.newBuilder()
      .setUri(uri)
      .setGeneration(generation)
      .build()

  private fun invalidPublication(): Nothing =
    throw Status.INVALID_ARGUMENT.withDescription("Invalid impression publication")
      .asRuntimeException()

  private suspend fun <T> backend(block: suspend () -> T): T {
    try {
      return block()
    } catch (e: StatusException) {
      val status =
        when (e.status.code) {
          Status.Code.INVALID_ARGUMENT ->
            Status.INVALID_ARGUMENT.withDescription("Invalid impression publication")
          Status.Code.FAILED_PRECONDITION ->
            Status.FAILED_PRECONDITION.withDescription(
              "The fence or registered publication has changed"
            )
          Status.Code.ABORTED ->
            Status.ABORTED.withDescription("The publication changed concurrently")
          Status.Code.DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED
          Status.Code.RESOURCE_EXHAUSTED -> Status.RESOURCE_EXHAUSTED
          Status.Code.UNAVAILABLE -> Status.UNAVAILABLE
          else -> Status.INTERNAL.withDescription("Unable to access impression publications")
        }
      throw status.asRuntimeException()
    }
  }

  companion object {
    private const val MAX_URI_BYTES = 2_048
    private const val SHA256_BYTES = 32
  }
}
