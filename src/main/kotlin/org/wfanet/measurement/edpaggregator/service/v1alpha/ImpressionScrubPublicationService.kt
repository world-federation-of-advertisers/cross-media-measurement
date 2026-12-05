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

import com.google.rpc.ErrorInfo
import io.grpc.Status
import io.grpc.StatusException
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.service.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.RankIndexBlobKey
import org.wfanet.measurement.edpaggregator.v1alpha.FinalizeImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.FinalizeImpressionScrubPublicationResponse
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublication
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.LookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.LookupPendingImpressionScrubPublicationResponse
import org.wfanet.measurement.edpaggregator.v1alpha.PrepareImpressionScrubPublicationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.PrepareImpressionScrubPublicationResponse
import org.wfanet.measurement.edpaggregator.v1alpha.PreparedImpressionScrubPublication
import org.wfanet.measurement.edpaggregator.v1alpha.PreparedImpressionScrubPublication.Target
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubOperation
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication as InternalPublication
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub as InternalStub
import org.wfanet.measurement.internal.edpaggregator.commitImpressionScrubPublicationRequest as internalCommitRequest
import org.wfanet.measurement.internal.edpaggregator.lookupPendingImpressionScrubPublicationRequest as internalLookupRequest
import org.wfanet.measurement.internal.edpaggregator.prepareImpressionScrubPublicationRequest as internalPrepareRequest

/** Public Metadata Storage boundary for generation-pinned impression deletion publications. */
class ImpressionScrubPublicationService(
  private val internalStub: InternalStub,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : ImpressionScrubPublicationServiceCoroutineImplBase(coroutineContext) {
  override suspend fun prepareImpressionScrubPublication(
    request: PrepareImpressionScrubPublicationRequest
  ): PrepareImpressionScrubPublicationResponse {
    val operation = validateOperation(request.parent, request.evictionOperationId, request.etag)
    val publication = request.publication.toInternal(operation.dataProviderResourceId)
    val response = backend {
      internalStub.prepareImpressionScrubPublication(
        internalPrepareRequest {
          this.operation = operation
          this.publication = publication
        }
      )
    }
    return PrepareImpressionScrubPublicationResponse.newBuilder()
      .setPublicationToken(response.publicationToken)
      .build()
  }

  override suspend fun lookupPendingImpressionScrubPublication(
    request: LookupPendingImpressionScrubPublicationRequest
  ): LookupPendingImpressionScrubPublicationResponse {
    val operation = validateOperation(request.parent, request.evictionOperationId, request.etag)
    val response = backend {
      internalStub.lookupPendingImpressionScrubPublication(
        internalLookupRequest { this.operation = operation }
      )
    }
    val result = LookupPendingImpressionScrubPublicationResponse.newBuilder()
    if (response.hasPublication()) {
      result.setPublication(response.publication.toPrepared(response.publicationToken))
    }
    return result.build()
  }

  override suspend fun finalizeImpressionScrubPublication(
    request: FinalizeImpressionScrubPublicationRequest
  ): FinalizeImpressionScrubPublicationResponse {
    val operation = validateOperation(request.parent, request.evictionOperationId, request.etag)
    if (!PUBLICATION_TOKEN.matches(request.publicationToken)) invalidField("publication_token")
    if (request.publishedGeneration <= 0) invalidField("published_generation")
    if (request.hasPublishedSizeBytes() && request.publishedSizeBytes <= 0) {
      invalidField("published_size_bytes")
    }
    backend {
      internalStub.commitImpressionScrubPublication(
        internalCommitRequest {
          this.operation = operation
          publicationToken = request.publicationToken
          publishedGeneration = request.publishedGeneration
          if (request.hasPublishedSizeBytes()) publishedSizeBytes = request.publishedSizeBytes
        }
      )
    }
    return FinalizeImpressionScrubPublicationResponse.getDefaultInstance()
  }

  private fun validateOperation(
    parent: String,
    operationId: String,
    etag: String,
  ): ImpressionScrubOperation {
    val provider = DataProviderKey.fromName(parent) ?: invalidField("parent")
    val id =
      try {
        UUID.fromString(operationId)
      } catch (_: IllegalArgumentException) {
        null
      }
    if (id == null || id.version() != 4 || id.variant() != 2 || id.toString() != operationId) {
      invalidField("eviction_operation_id")
    }
    if (etag.isBlank()) invalidField("etag")
    return ImpressionScrubOperation.newBuilder()
      .setDataProviderResourceId(provider.dataProviderId)
      .setOperationId(operationId)
      .setEtag(etag)
      .build()
  }

  private fun ImpressionScrubPublication.toInternal(providerId: String): InternalPublication {
    if (!hasOriginal()) invalidField("publication.original")
    if (!hasStaged() || original.uri == staged.uri) invalidField("publication.staged")
    val builder =
      InternalPublication.newBuilder()
        .setOriginal(original.toInternal("publication.original"))
        .setStaged(staged.toInternal("publication.staged"))
    when (targetCase) {
      ImpressionScrubPublication.TargetCase.RAW ->
        builder.setRaw(InternalPublication.Raw.getDefaultInstance())
      ImpressionScrubPublication.TargetCase.RELOCATED_RAW -> {
        val uri = relocatedRaw.replacementBlobUri
        validateGcsObjectUri(uri, "publication.relocated_raw.replacement_blob_uri")
        builder.setRelocatedRaw(
          InternalPublication.RelocatedRaw.newBuilder().setReplacementBlobUri(uri)
        )
      }
      ImpressionScrubPublication.TargetCase.RANK -> {
        val key = RankIndexBlobKey.fromName(rank.rankIndexBlob)
        if (key == null || key.dataProviderId != providerId) {
          invalidField("publication.rank.rank_index_blob")
        }
        if (!rank.oldChecksum.isEmpty && rank.oldChecksum.size() != SHA256_BYTES) {
          invalidField("publication.rank.old_checksum")
        }
        if (rank.newChecksum.size() != SHA256_BYTES || rank.oldChecksum == rank.newChecksum) {
          invalidField("publication.rank.new_checksum")
        }
        validateGcsObjectUri(rank.replacementBlobUri, "publication.rank.replacement_blob_uri")
        builder.setRank(
          InternalPublication.Rank.newBuilder()
            .setRawImpressionUploadResourceId(key.rawImpressionUploadId)
            .setRankIndexBlobResourceId(key.rankIndexBlobId)
            .setOldChecksum(rank.oldChecksum)
            .setNewChecksum(rank.newChecksum)
            .setReplacementBlobUri(rank.replacementBlobUri)
        )
      }
      else -> invalidField("publication.target")
    }
    return builder.build()
  }

  private fun ImpressionScrubPublication.ObjectVersion.toInternal(
    fieldName: String
  ): InternalPublication.ObjectVersion {
    if (generation <= 0) invalidField("$fieldName.generation")
    validateGcsObjectUri(uri, "$fieldName.uri")
    return InternalPublication.ObjectVersion.newBuilder()
      .setUri(uri)
      .setGeneration(generation)
      .build()
  }

  private fun validateGcsObjectUri(uri: String, fieldName: String) {
    if (
      uri.encodeToByteArray().size > MAX_URI_BYTES ||
        !uri.startsWith("gs://") ||
        uri.indexOf('/', startIndex = 5) !in 6 until uri.lastIndex
    )
      invalidField(fieldName)
  }

  private fun InternalPublication.toPrepared(token: String): PreparedImpressionScrubPublication {
    val target =
      when (targetCase) {
        InternalPublication.TargetCase.RAW -> Target.RAW_IMPRESSION_FILE
        InternalPublication.TargetCase.RELOCATED_RAW -> Target.RELOCATED_RAW_IMPRESSION_FILE
        InternalPublication.TargetCase.RANK -> Target.RANK_INDEX_MAP
        else ->
          throw Status.INTERNAL.withDescription("Invalid stored publication").asRuntimeException()
      }
    return PreparedImpressionScrubPublication.newBuilder()
      .setPublicationToken(token)
      .setOriginal(original.toPublic())
      .setStaged(staged.toPublic())
      .setTarget(target)
      .apply {
        when (target) {
          Target.RANK_INDEX_MAP -> replacementBlobUri = rank.replacementBlobUri
          Target.RELOCATED_RAW_IMPRESSION_FILE ->
            replacementBlobUri = relocatedRaw.replacementBlobUri
          else -> {}
        }
      }
      .build()
  }

  private fun InternalPublication.ObjectVersion.toPublic():
    ImpressionScrubPublication.ObjectVersion =
    ImpressionScrubPublication.ObjectVersion.newBuilder()
      .setUri(uri)
      .setGeneration(generation)
      .build()

  private fun invalidField(fieldName: String): Nothing =
    throw InvalidFieldValueException(fieldName)
      .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

  private suspend fun <T> backend(block: suspend () -> T): T {
    try {
      return block()
    } catch (e: StatusException) {
      val detail = e.errorInfo
      val reason = detail?.reason
      val recognized = PUBLIC_ERRORS[reason]
      if (detail?.domain == ERROR_DOMAIN && recognized?.first?.code == e.status.code) {
        val (status, description) = checkNotNull(recognized)
        throw status
          .withDescription(description)
          .asRuntimeException(
            ErrorInfo.newBuilder().setDomain(ERROR_DOMAIN).setReason(reason).build()
          )
      }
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
          Status.Code.CANCELLED -> Status.CANCELLED
          else -> Status.INTERNAL.withDescription("Unable to access impression publications")
        }
      throw status.asRuntimeException()
    }
  }

  companion object {
    private const val ERROR_DOMAIN = "edpaggregator.halo-cmm.org"
    private val PUBLICATION_TOKEN = Regex("[A-Za-z0-9_-]{43}")
    private val PUBLIC_ERRORS =
      mapOf(
        "FENCE_ETAG_MISMATCH" to (Status.ABORTED to "The deletion fence changed ownership"),
        "DELETION_NOT_ACTIVE" to
          (Status.FAILED_PRECONDITION to "The impression deletion is not active"),
        "FENCE_NOT_READY" to (Status.FAILED_PRECONDITION to "The data provider fence is not ready"),
        "HEALING_PINS_PRESENT" to
          (Status.FAILED_PRECONDITION to "A correction still needs retained files"),
        "PUBLICATION_PENDING" to
          (Status.FAILED_PRECONDITION to "A publication still needs recovery"),
        "REGISTRATION_CHANGED" to (Status.ABORTED to "The registered file changed"),
        "PUBLICATION_NOT_PREPARED" to (Status.NOT_FOUND to "Publication token not found"),
        "PUBLICATION_REPLAY_MISMATCH" to
          (Status.ALREADY_EXISTS to "The replay differs from the stored publication"),
        "PUBLICATION_REPLAY_UNAVAILABLE" to
          (Status.FAILED_PRECONDITION to "The stored publication cannot verify the replay"),
      )
    private const val MAX_URI_BYTES = 2_048
    private const val SHA256_BYTES = 32
  }
}
