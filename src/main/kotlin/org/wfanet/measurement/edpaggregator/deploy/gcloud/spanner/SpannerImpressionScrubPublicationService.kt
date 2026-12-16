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

import com.google.protobuf.Empty
import com.google.rpc.ErrorInfo
import io.grpc.Status
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.ObjectVersion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Publication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.PublicationFailure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Rank
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Raw
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.RelocatedRaw
import org.wfanet.measurement.internal.edpaggregator.CommitImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubOperation
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationResponse
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationResponse

/** Internal publication journal, called by the Metadata Storage public API server. */
class SpannerImpressionScrubPublicationService(
  private val journal: ImpressionScrubPublicationJournal,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : ImpressionScrubPublicationServiceCoroutineImplBase(coroutineContext) {

  override suspend fun prepareImpressionScrubPublication(
    request: PrepareImpressionScrubPublicationRequest
  ): PrepareImpressionScrubPublicationResponse =
    request.operation.withValidatedOperation {
      val publication = request.publication.toPublication(dataProviderResourceId)
      val token = journal.prepare(dataProviderResourceId, operationId, etag, publication)
      PrepareImpressionScrubPublicationResponse.newBuilder()
        .setPublicationToken(token)
        .apply { (publication.target as? RelocatedRaw)?.let { replacementBlobUri = it.uri } }
        .build()
    }

  override suspend fun lookupPendingImpressionScrubPublication(
    request: LookupPendingImpressionScrubPublicationRequest
  ): LookupPendingImpressionScrubPublicationResponse =
    request.operation.withValidatedOperation {
      val builder = LookupPendingImpressionScrubPublicationResponse.newBuilder()
      journal.pending(dataProviderResourceId, operationId, etag).singleOrNull()?.let {
        builder.setPublication(it.toProto()).setPublicationToken(it.token)
      }
      builder.build()
    }

  override suspend fun commitImpressionScrubPublication(
    request: CommitImpressionScrubPublicationRequest
  ): Empty =
    request.operation.withValidatedOperation {
      journal.commit(
        dataProviderResourceId,
        operationId,
        etag,
        request.publicationToken,
        request.publishedGeneration,
        if (request.hasPublishedSizeBytes()) request.publishedSizeBytes else null,
      )
      Empty.getDefaultInstance()
    }

  private suspend fun <T> ImpressionScrubOperation.withValidatedOperation(
    block: suspend ImpressionScrubOperation.() -> T
  ): T {
    try {
      require(
        dataProviderResourceId.isNotBlank() &&
          UUID.fromString(operationId).toString() == operationId &&
          etag.isNotBlank()
      )
      return block()
    } catch (e: IllegalArgumentException) {
      throw Status.INVALID_ARGUMENT.withDescription("Invalid scrub publication request")
        .asRuntimeException()
    } catch (e: PublicationFailure) {
      val status =
        when (e.reason) {
          ImpressionScrubPublicationJournal.Failure.REGISTRATION_CHANGED,
          ImpressionScrubPublicationJournal.Failure.FENCE_ETAG_MISMATCH -> Status.ABORTED
          ImpressionScrubPublicationJournal.Failure.PUBLICATION_NOT_PREPARED -> Status.NOT_FOUND
          ImpressionScrubPublicationJournal.Failure.PUBLICATION_REPLAY_MISMATCH ->
            Status.ALREADY_EXISTS
          else -> Status.FAILED_PRECONDITION
        }
      throw status.asRuntimeException(
        ErrorInfo.newBuilder()
          .setDomain("edpaggregator.halo-cmm.org")
          .setReason(e.reason.name)
          .build()
      )
    }
  }

  private fun ImpressionScrubPublication.toPublication(provider: String): Publication {
    val original = original.toVersion()
    val staged = staged.toVersion()
    return when (targetCase) {
      ImpressionScrubPublication.TargetCase.RAW -> Publication(original, staged, Raw)
      ImpressionScrubPublication.TargetCase.RELOCATED_RAW ->
        journal.relocatedRawPublication(provider, original, staged)
      ImpressionScrubPublication.TargetCase.RANK -> Publication(original, staged, Rank(rank))
      else -> throw IllegalArgumentException("A scrub target is required")
    }
  }

  private fun ImpressionScrubPublication.ObjectVersion.toVersion() = ObjectVersion(uri, generation)

  private fun ObjectVersion.toProto(): ImpressionScrubPublication.ObjectVersion =
    ImpressionScrubPublication.ObjectVersion.newBuilder()
      .setUri(uri)
      .setGeneration(generation)
      .build()

  private fun Publication.toProto(): ImpressionScrubPublication {
    val builder =
      ImpressionScrubPublication.newBuilder()
        .setOriginal(original.toProto())
        .setStaged(staged.toProto())
    when (val value = target) {
      Raw -> builder.setRaw(ImpressionScrubPublication.Raw.getDefaultInstance())
      is RelocatedRaw ->
        builder.setRelocatedRaw(
          ImpressionScrubPublication.RelocatedRaw.newBuilder().setReplacementBlobUri(value.uri)
        )
      is Rank -> builder.setRank(value.details)
    }
    return builder.build()
  }
}
