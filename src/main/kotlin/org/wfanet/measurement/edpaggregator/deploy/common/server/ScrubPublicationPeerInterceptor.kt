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

import io.grpc.Grpc
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.Status
import java.security.cert.X509Certificate
import javax.net.ssl.SSLPeerUnverifiedException

/** Limits publication RPCs to the configured operator or API relay identity. */
class ScrubPublicationPeerInterceptor(
  private val allowedCertificates: (String) -> Set<X509Certificate>,
  private val denialDescription: String,
) : ServerInterceptor {
  constructor(clientCertificate: X509Certificate) : this(
    { setOf(clientCertificate) },
    "Unauthorized publication client",
  )

  override fun <ReqT : Any, RespT : Any> interceptCall(
    call: ServerCall<ReqT, RespT>,
    headers: Metadata,
    next: ServerCallHandler<ReqT, RespT>,
  ): ServerCall.Listener<ReqT> {
    val peerCertificate =
      try {
        call.attributes.get(Grpc.TRANSPORT_ATTR_SSL_SESSION)?.peerCertificates?.firstOrNull()
          as? X509Certificate
      } catch (_: SSLPeerUnverifiedException) {
        null
      }
    if (peerCertificate == null || peerCertificate !in allowedCertificates(call.methodDescriptor.fullMethodName)) {
      call.close(
        Status.PERMISSION_DENIED.withDescription(denialDescription),
        Metadata(),
      )
      return object : ServerCall.Listener<ReqT>() {}
    }
    return next.startCall(call, headers)
  }
}
