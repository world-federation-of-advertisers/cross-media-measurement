// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.common

import com.google.api.client.http.HttpResponseException
import java.security.GeneralSecurityException
import java.util.Collections
import java.util.IdentityHashMap

/** Classifies HTTP service errors wrapped by clients such as Tink's KMS AEAD. */
object KmsHttpErrors {
  /**
   * Whether a KMS [error] reports throttling, gateway failure, unavailability or a timeout.
   *
   * Use only for KMS operations. Callers must bound retries and establish that replay is safe. HTTP
   * 500 is excluded because its status alone does not identify a temporary failure.
   */
  fun isRetryable(error: GeneralSecurityException): Boolean =
    statusCode(error) in RETRYABLE_STATUS_CODES

  /** Returns the nearest HTTP status in [error]'s cause chain, or null if none is present. */
  fun statusCode(error: GeneralSecurityException): Int? = findHttpResponse(error)?.statusCode

  /** Returns the nearest HTTP response in [error]'s cause chain. */
  fun findHttpResponse(error: GeneralSecurityException): HttpResponseException? {
    val seen = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
    var cause: Throwable? = error
    while (cause != null && seen.add(cause)) {
      if (cause is HttpResponseException) return cause
      cause = cause.cause
    }
    return null
  }

  private val RETRYABLE_STATUS_CODES = setOf(429, 502, 503, 504)
}
