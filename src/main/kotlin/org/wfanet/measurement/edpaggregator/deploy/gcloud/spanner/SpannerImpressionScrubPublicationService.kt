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
import io.grpc.Context
import io.grpc.Contexts
import io.grpc.Grpc
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.Status
import java.security.MessageDigest
import java.security.cert.X509Certificate
import java.util.HexFormat
import java.util.UUID
import javax.net.ssl.SSLPeerUnverifiedException
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Labeled
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.ObjectVersion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Publication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Raw
import org.wfanet.measurement.internal.edpaggregator.CommitImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubOperation
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.LookupPendingImpressionScrubPublicationResponse
import org.wfanet.measurement.internal.edpaggregator.PrepareImpressionScrubPublicationRequest

/** Expose only with [ScrubPublicationPeerInterceptor] on an authenticated TLS listener. */
class SpannerImpressionScrubPublicationService(
  private val journal: ImpressionScrubPublicationJournal,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : ImpressionScrubPublicationServiceCoroutineImplBase(coroutineContext) {

  override suspend fun prepareImpressionScrubPublication(
    request: PrepareImpressionScrubPublicationRequest
  ): Empty =
    request.operation.authorized {
      journal.prepare(dataProviderResourceId, operationId, request.publication.toPublication())
      Empty.getDefaultInstance()
    }

  override suspend fun lookupPendingImpressionScrubPublication(
    request: LookupPendingImpressionScrubPublicationRequest
  ): LookupPendingImpressionScrubPublicationResponse =
    request.operation.authorized {
      val builder = LookupPendingImpressionScrubPublicationResponse.newBuilder()
      journal.pending(dataProviderResourceId, operationId).singleOrNull()?.let {
        builder.setPublication(it.toProto())
      }
      builder.build()
    }

  override suspend fun commitImpressionScrubPublication(
    request: CommitImpressionScrubPublicationRequest
  ): Empty =
    request.operation.authorized {
      journal.commit(
        dataProviderResourceId,
        operationId,
        request.publication.toPublication(),
        request.publishedGeneration,
        request.publishedSizeBytes,
      )
      Empty.getDefaultInstance()
    }

  private suspend fun <T> ImpressionScrubOperation.authorized(
    block: suspend ImpressionScrubOperation.() -> T
  ): T {
    if (
      dataProviderResourceId.isEmpty() ||
        dataProviderResourceId !in ScrubPublicationPeerInterceptor.DATA_PROVIDERS.get().orEmpty()
    ) {
      throw Status.PERMISSION_DENIED.withDescription(
          "Scrub worker is not authorized for this DataProvider"
        )
        .asRuntimeException()
    }
    try {
      require(UUID.fromString(operationId).toString() == operationId)
      return block()
    } catch (e: IllegalArgumentException) {
      throw Status.INVALID_ARGUMENT.withDescription("Invalid scrub publication request")
        .asRuntimeException()
    } catch (e: IllegalStateException) {
      throw Status.FAILED_PRECONDITION.withDescription(e.message).asRuntimeException()
    }
  }

  private fun ImpressionScrubPublication.toPublication(): Publication =
    Publication(
      original.toVersion(),
      staged.toVersion(),
      when (targetCase) {
        ImpressionScrubPublication.TargetCase.RAW -> Raw
        ImpressionScrubPublication.TargetCase.LABELED ->
          Labeled(labeled.modelLine, labeled.sidecarsList.map { it.toVersion() })
        else -> throw IllegalArgumentException("A scrub target is required")
      },
    )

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
      is Labeled ->
        builder.setLabeled(
          ImpressionScrubPublication.Labeled.newBuilder()
            .setModelLine(value.modelLine)
            .addAllSidecars(value.sidecars.map { it.toProto() })
        )
    }
    return builder.build()
  }
}

/** Admits only explicitly configured peer certificates, using the validated TLS session. */
class ScrubPublicationPeerInterceptor(private val providersByLeafDigest: Map<String, Set<String>>) :
  ServerInterceptor {
  init {
    require(providersByLeafDigest.isNotEmpty())
    require(providersByLeafDigest.keys.all { it.matches(Regex("[0-9a-f]{64}")) })
  }

  override fun <ReqT : Any, RespT : Any> interceptCall(
    call: ServerCall<ReqT, RespT>,
    headers: Metadata,
    next: ServerCallHandler<ReqT, RespT>,
  ): ServerCall.Listener<ReqT> {
    val leaf =
      try {
        call.attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION)?.peerCertificates?.firstOrNull()
          as? X509Certificate
      } catch (_: SSLPeerUnverifiedException) {
        null
      }
    val digest =
      leaf?.let {
        HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(it.encoded))
      }
    val providers = digest?.let(providersByLeafDigest::get)
    if (providers.isNullOrEmpty()) {
      call.close(
        Status.PERMISSION_DENIED.withDescription("Unrecognized impression scrub worker"),
        Metadata(),
      )
      return object : ServerCall.Listener<ReqT>() {}
    }
    return Contexts.interceptCall(
      Context.current().withValue(DATA_PROVIDERS, providers),
      call,
      headers,
      next,
    )
  }

  companion object {
    internal val DATA_PROVIDERS = Context.key<Set<String>>("impression-scrub-data-provider-ids")
  }
}
