/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.common.api.grpc

import com.google.protobuf.Message
import com.google.rpc.ErrorInfo
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo

/** Identified batch request/response size failures, distinct from quota exhaustion. */
object BatchSizeErrors {
  const val DOMAIN = "halo.wfanet.org"
  const val REASON = "BATCH_TOO_LARGE"

  private const val GRPC_MESSAGE_LIMIT_BYTES = 4 * 1024 * 1024

  /** Checks the serialized protobuf against gRPC's default receive limit before sending it. */
  fun checkMessageSize(message: Message) {
    if (message.serializedSize > GRPC_MESSAGE_LIMIT_BYTES) {
      val error = asPublicException()
      throw error.status.asException(error.trailers)
    }
  }

  fun isMessageSizeError(exception: StatusException): Boolean {
    if (exception.status.code != Status.Code.RESOURCE_EXHAUSTED) {
      return false
    }
    val errorInfo = exception.errorInfo
    if (errorInfo != null) {
      return errorInfo.domain == DOMAIN && errorInfo.reason == REASON
    }
    // gRPC transport failures have no ErrorInfo and use these library-generated descriptions.
    val description = exception.status.description.orEmpty()
    return description.startsWith("gRPC message exceeds maximum size ") ||
      description.startsWith("Decompressed gRPC message exceeds maximum size ")
  }

  /** Constructs a public size error without forwarding internal descriptions or metadata. */
  fun asPublicException(cause: StatusException? = null): StatusRuntimeException {
    return Status.RESOURCE_EXHAUSTED.withDescription(
        "Batch request or response is too large. Retry with fewer resources."
      )
      .withCause(cause)
      .asRuntimeException(ErrorInfo.newBuilder().setDomain(DOMAIN).setReason(REASON).build())
  }
}
