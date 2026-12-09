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

import com.google.api.client.http.HttpHeaders
import com.google.api.client.http.HttpResponseException
import com.google.common.truth.Truth.assertThat
import java.security.GeneralSecurityException
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(JUnit4::class)
class KmsHttpErrorsTest {
  @Test
  fun `temporary HTTP failures remain retryable through crypto wrappers`() {
    for (code in listOf(429, 502, 503, 504)) {
      val error =
        GeneralSecurityException("decryption failed", IllegalStateException(httpError(code)))

      assertThat(KmsHttpErrors.isRetryable(error)).isTrue()
      assertThat(KmsHttpErrors.statusCode(error)).isEqualTo(code)
    }
  }

  @Test
  fun `generic server errors and rejected requests are not classified as temporary`() {
    for (code in listOf(400, 401, 403, 404, 500, 501)) {
      assertThat(KmsHttpErrors.isRetryable(GeneralSecurityException(httpError(code)))).isFalse()
    }
  }

  @Test
  fun `cryptographic failures without an HTTP status remain unclassified`() {
    val error = GeneralSecurityException("invalid ciphertext")

    assertThat(KmsHttpErrors.isRetryable(error)).isFalse()
    assertThat(KmsHttpErrors.statusCode(error)).isNull()
  }

  @Test
  fun `nearest HTTP status takes precedence over nested errors`() {
    val error = GeneralSecurityException(httpError(403).apply { initCause(httpError(503)) })

    assertThat(KmsHttpErrors.isRetryable(error)).isFalse()
    assertThat(KmsHttpErrors.statusCode(error)).isEqualTo(403)
  }

  @Test
  fun `cyclic cause chains do not hang classification`() {
    val first = GeneralSecurityException("first")
    val second = Exception("second", first)
    first.initCause(second)

    assertThat(KmsHttpErrors.isRetryable(first)).isFalse()
    assertThat(KmsHttpErrors.statusCode(first)).isNull()
  }

  private fun httpError(code: Int): HttpResponseException =
    HttpResponseException.Builder(code, "HTTP failure", HttpHeaders()).build()
}
