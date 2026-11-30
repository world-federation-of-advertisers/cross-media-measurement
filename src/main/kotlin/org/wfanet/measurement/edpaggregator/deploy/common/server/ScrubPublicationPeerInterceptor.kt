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

  /** A worker leaf is a scrub-only identity, even though the TLS listener is shared. */
  fun denyWorkerPeers(): ServerInterceptor =
    object : ServerInterceptor {
      override fun <ReqT : Any, RespT : Any> interceptCall(
        call: ServerCall<ReqT, RespT>,
        headers: Metadata,
        next: ServerCallHandler<ReqT, RespT>,
      ): ServerCall.Listener<ReqT> {
        val digest = peerDigest(call)
        if (digest != null && digest in providersByLeafDigest) {
          call.close(
            Status.PERMISSION_DENIED.withDescription("Scrub workers may use only the scrub relay"),
            Metadata(),
          )
          return object : ServerCall.Listener<ReqT>() {}
        }
        return next.startCall(call, headers)
      }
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

    private val DATA_PROVIDERS = Context.key<Set<String>>("impression-scrub-data-provider-ids")
  }
}
