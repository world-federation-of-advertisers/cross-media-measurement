/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.testing

import com.google.api.client.http.GenericUrl
import com.google.api.client.http.HttpResponseException
import com.google.api.client.http.HttpTransport
import com.google.auth.http.HttpCredentialsAdapter
import com.google.auth.http.HttpTransportFactory
import com.google.auth.oauth2.GoogleCredentials
import com.google.auth.oauth2.IdTokenCredentials
import com.google.auth.oauth2.IdTokenProvider
import com.google.auth.oauth2.IdentityPoolCredentials
import com.google.auth.oauth2.ImpersonatedCredentials
import java.net.SocketTimeoutException
import java.net.URI
import java.util.logging.Logger
import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull

/** Triggers RequisitionFetcher using refreshable, audience-scoped Google ID tokens. */
class RequisitionFetcherClient(
  private val endpoint: URI,
  credentials: GoogleCredentials,
  transport: HttpTransport,
  private val blockingContext: CoroutineContext = Dispatchers.IO,
  private val timeSource: TimeSource = TimeSource.Monotonic,
) {
  private val idTokenCredentials =
    IdTokenCredentials.newBuilder()
      .setIdTokenProvider(idTokenProvider(credentials, transport))
      .setTargetAudience(endpoint.toString())
      .setOptions(listOf(IdTokenProvider.Option.INCLUDE_EMAIL))
      .build()

  private val requestFactory =
    transport.createRequestFactory(HttpCredentialsAdapter(idTokenCredentials))

  /** Attempts one scan. A busy fetcher or a request timeout leaves fulfillment to the scheduler. */
  suspend fun trigger() {
    val started = timeSource.markNow()
    // Authentication failures and its deadline remain failures. Only the authenticated fetch is
    // best effort: the scheduler can fulfill the measurement when that request times out.
    val request =
      withTimeout(TRIGGER_BUDGET) {
        runInterruptible(blockingContext) { requestFactory.buildGetRequest(GenericUrl(endpoint)) }
      }
    val completed =
      withTimeoutOrNull(TRIGGER_BUDGET - started.elapsedNow()) {
        val coroutineContext = currentCoroutineContext()
        runInterruptible(blockingContext) {
          coroutineContext.ensureActive()
          val remainingMillis = (TRIGGER_BUDGET - started.elapsedNow()).inWholeMilliseconds
          if (remainingMillis <= 1) return@runInterruptible false
          // Connect and read share the original three-minute budget, including authentication.
          val connectMillis = minOf(REQUEST_TIMEOUT.inWholeMilliseconds, remainingMillis / 3)
          request.connectTimeout = connectMillis.coerceAtLeast(1).toInt()
          request.readTimeout =
            minOf(REQUEST_TIMEOUT.inWholeMilliseconds, remainingMillis - connectMillis).toInt()
          request.numberOfRetries = 0
          request.unsuccessfulResponseHandler = null
          request.throwExceptionOnExecuteError = false
          val response =
            try {
              request.execute()
            } catch (_: SocketTimeoutException) {
              return@runInterruptible false
            }
          try {
            when (response.statusCode) {
              200 -> Unit
              429 -> logger.info("RequisitionFetcher is busy; waiting for measurement results")
              else -> throw HttpResponseException(response)
            }
          } finally {
            response.disconnect()
          }
          true
        }
      }
    // withTimeoutOrNull handles only this fetch deadline, preserving parent-job cancellation.
    if (completed != true) {
      logger.info("RequisitionFetcher request timed out; waiting for measurement results")
    }
  }

  companion object {
    private val logger = Logger.getLogger(RequisitionFetcherClient::class.java.name)
    private val REQUEST_TIMEOUT = 120.seconds
    private val TRIGGER_BUDGET = 3.minutes
    private val SCOPES = listOf("https://www.googleapis.com/auth/cloud-platform")

    private fun idTokenProvider(
      credentials: GoogleCredentials,
      transport: HttpTransport,
    ): IdTokenProvider {
      if (credentials is IdTokenProvider) return credentials

      require(credentials is IdentityPoolCredentials) {
        "RequisitionFetcher requires service-account, compute, impersonated, or identity-pool ADC"
      }
      val serviceAccount =
        requireNotNull(credentials.serviceAccountEmail) {
          "Identity-pool ADC must configure service-account impersonation"
        }
      // Use the federated identity directly, avoiding a service account impersonating itself.
      val sourceCredentials =
        IdentityPoolCredentials.newBuilder(credentials)
          .apply { setAccessToken(null) }
          .setServiceAccountImpersonationUrl(null)
          .setScopes(SCOPES)
          .build()
      return ImpersonatedCredentials.newBuilder()
        .setSourceCredentials(sourceCredentials)
        .setTargetPrincipal(serviceAccount)
        .setScopes(SCOPES)
        .setHttpTransportFactory(HttpTransportFactory { transport })
        .build()
    }
  }
}
