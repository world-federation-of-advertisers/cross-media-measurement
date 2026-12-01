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

package org.wfanet.measurement.edpaggregator.deploy.common.server

import io.grpc.Context
import io.grpc.Contexts
import io.grpc.ForwardingServerCallListener
import io.grpc.Grpc
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.Status
import java.io.File
import java.security.MessageDigest
import java.security.cert.X509Certificate
import java.util.HexFormat
import javax.net.ssl.SSLPeerUnverifiedException
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.edpaggregator.service.RawImpressionUploadKey
import org.wfanet.measurement.edpaggregator.v1alpha.AcquireRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpc
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpc
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpc
import org.wfanet.measurement.edpaggregator.v1alpha.ReleaseRawImpressionUploadEvictionFenceRequest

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
    val providers = peerDigest(call)?.let(providersByLeafDigest::get)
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

  /** Limits known worker identities on the ordinary public Metadata Storage services. */
  fun restrictWorkerPeers(): ServerInterceptor =
    object : ServerInterceptor {
      override fun <ReqT : Any, RespT : Any> interceptCall(
        call: ServerCall<ReqT, RespT>,
        headers: Metadata,
        next: ServerCallHandler<ReqT, RespT>,
      ): ServerCall.Listener<ReqT> {
        val providers =
          peerDigest(call)?.let(providersByLeafDigest::get) ?: return next.startCall(call, headers)
        if (call.methodDescriptor.fullMethodName !in WORKER_METHODS) {
          deny(call)
          return object : ServerCall.Listener<ReqT>() {}
        }
        val listener = next.startCall(call, headers)
        return object :
          ForwardingServerCallListener.SimpleForwardingServerCallListener<ReqT>(listener) {
          private var rejected = false

          override fun onMessage(message: ReqT) {
            if (rejected) return
            val provider = providerId(message)
            if (provider == null || provider !in providers) {
              rejected = true
              deny(call)
              return
            }
            super.onMessage(message)
          }

          override fun onHalfClose() {
            if (!rejected) super.onHalfClose()
          }
        }
      }
    }

  private fun deny(call: ServerCall<*, *>) {
    call.close(
      Status.PERMISSION_DENIED.withDescription("Scrub worker is not authorized for this request"),
      Metadata(),
    )
  }

  private fun providerId(request: Any): String? =
    when (request) {
      is ListRawImpressionUploadsRequest -> DataProviderKey.fromName(request.parent)?.dataProviderId
      is ListRawImpressionUploadFilesRequest ->
        RawImpressionUploadKey.fromName(request.parent)?.dataProviderId
      is ListImpressionMetadataRequest -> DataProviderKey.fromName(request.parent)?.dataProviderId
      is AcquireRawImpressionUploadEvictionFenceRequest ->
        DataProviderKey.fromName(request.parent)?.dataProviderId
      is AdvanceRawImpressionUploadEvictionFenceRequest ->
        DataProviderKey.fromName(request.parent)?.dataProviderId
      is ReleaseRawImpressionUploadEvictionFenceRequest ->
        DataProviderKey.fromName(request.parent)?.dataProviderId
      else -> null
    }

  private fun peerDigest(call: ServerCall<*, *>): String? {
    val leaf =
      try {
        call.attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION)?.peerCertificates?.firstOrNull()
          as? X509Certificate
      } catch (_: SSLPeerUnverifiedException) {
        null
      }
    return leaf?.let {
      HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(it.encoded))
    }
  }

  companion object {
    fun fromFile(file: File): ScrubPublicationPeerInterceptor =
      ScrubPublicationPeerInterceptor(
        file
          .readLines()
          .filter { it.isNotBlank() }
          .map {
            val parts = it.trim().split(Regex("\\s+"))
            require(parts.size == 2 && parts[1].length in 1..63) {
              "Expected a TLS leaf SHA-256 fingerprint and a DataProvider resource ID"
            }
            parts[0] to parts[1]
          }
          .groupBy({ it.first }, { it.second })
          .mapValues { it.value.toSet() }
      )

    fun requireProvider(id: String) {
      if (id.isEmpty() || id !in DATA_PROVIDERS.get().orEmpty()) {
        throw Status.PERMISSION_DENIED.withDescription(
            "Scrub worker is not authorized for this DataProvider"
          )
          .asRuntimeException()
      }
    }

    private val WORKER_METHODS =
      setOf(
          ImpressionMetadataServiceGrpc.getListImpressionMetadataMethod(),
          RawImpressionUploadServiceGrpc.getListRawImpressionUploadsMethod(),
          RawImpressionUploadFileServiceGrpc.getListRawImpressionUploadFilesMethod(),
          RawImpressionUploadServiceGrpc.getAcquireRawImpressionUploadEvictionFenceMethod(),
          RawImpressionUploadServiceGrpc.getAdvanceRawImpressionUploadEvictionFenceMethod(),
          RawImpressionUploadServiceGrpc.getReleaseRawImpressionUploadEvictionFenceMethod(),
        )
        .mapTo(mutableSetOf()) { it.fullMethodName }

    private val DATA_PROVIDERS = Context.key<Set<String>>("impression-scrub-data-provider-ids")
  }
}
