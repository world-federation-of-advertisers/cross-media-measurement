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

import io.grpc.ServerInterceptor
import java.security.cert.X509Certificate
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpc

/** Applies the deletion role matrix to a public service using the mTLS leaf certificate. */
fun impressionDeletionPeerInterceptor(
  submitter: X509Certificate,
  worker: X509Certificate,
): ServerInterceptor {
  require(
    submitter != worker && !submitter.publicKey.encoded.contentEquals(worker.publicKey.encoded)
  ) {
    "Impression deletion submission and execution require separate certificates and keys"
  }
  val certificatesByMethod =
    mapOf(
      ImpressionDeletionServiceGrpc.getCreateImpressionDeletionMethod().fullMethodName to
        setOf(submitter),
      ImpressionDeletionServiceGrpc.getGetImpressionDeletionMethod().fullMethodName to
        setOf(submitter, worker),
      ImpressionDeletionServiceGrpc.getAdvanceImpressionDeletionMethod().fullMethodName to
        setOf(worker),
    )
  return ScrubPublicationPeerInterceptor(
    { method -> certificatesByMethod[method].orEmpty() },
    "Unauthorized impression deletion client",
  )
}
