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

package org.wfanet.measurement.edpaggregator.validation.testing

import com.google.auth.oauth2.IdToken
import com.google.auth.oauth2.IdTokenProvider
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetAddress
import java.net.InetSocketAddress
import java.util.concurrent.CopyOnWriteArrayList
import java.util.logging.Level
import java.util.logging.Logger
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryRequest
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponse
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.impressionCount
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.skipDetail
import org.wfanet.measurement.api.v2alpha.dataProviderImpressionQueryResponse

/**
 * In-process impression-query endpoint backed by a fake publisher, for tests.
 *
 * Unlike [FakeImpressionQueryFunction], which runs in its own process with a count fixed at start,
 * this server runs in the test's process and answers each request with [answer], so a test can
 * count the publisher's own impressions for the requested entities and interval, skip the query, or
 * fail it.
 *
 * Requests carry no verified ID token: use [idTokenProvider] for the caller.
 */
class FakeImpressionQueryServer : AutoCloseable {
  private val server: HttpServer = HttpServer.create(InetSocketAddress(LOOPBACK_ADDRESS, 0), 0)
  private val receivedRequests = CopyOnWriteArrayList<DataProviderImpressionQueryRequest>()
  private val failures = CopyOnWriteArrayList<Exception>()

  /** How the publisher answers a request. */
  sealed interface Answer {
    /** Answers with the publisher's impression count. */
    data class Count(val value: Long) : Answer

    /** Answers that the publisher skipped the query. */
    data class Skipped(val reason: DataProviderImpressionQueryResponse.SkipDetail.SkipReason) :
      Answer

    /** Answers with a non-success HTTP status and no body. */
    data class HttpError(val status: Int) : Answer
  }

  /** Returns the publisher's answer to a request. */
  @Volatile var answer: (DataProviderImpressionQueryRequest) -> Answer = { Answer.Count(0L) }

  /** Requests received so far, in order. */
  val requests: List<DataProviderImpressionQueryRequest>
    get() = receivedRequests.toList()

  /** Exceptions thrown while answering requests, each answered with HTTP 500. */
  val handlerErrors: List<Exception>
    get() = failures.toList()

  /** URI of this endpoint. */
  val endpointUri: String
    get() = "http://${LOOPBACK_ADDRESS.hostAddress}:${server.address.port}/"

  init {
    server.createContext("/") { exchange ->
      exchange.use {
        try {
          respond(it)
        } catch (e: Exception) {
          logger.log(Level.WARNING, e) { "Fake impression query failed" }
          failures.add(e)
          it.sendResponseHeaders(HTTP_INTERNAL_ERROR, NO_RESPONSE_BODY)
        }
      }
    }
    server.start()
  }

  private fun respond(exchange: HttpExchange) {
    val request = DataProviderImpressionQueryRequest.parseFrom(exchange.requestBody.readBytes())
    receivedRequests.add(request)
    val response =
      when (val answer = answer(request)) {
        is Answer.HttpError -> {
          exchange.sendResponseHeaders(answer.status, NO_RESPONSE_BODY)
          return
        }
        is Answer.Count ->
          dataProviderImpressionQueryResponse {
            requestId = request.requestId
            result = impressionCount { value = answer.value }
          }
        is Answer.Skipped ->
          dataProviderImpressionQueryResponse {
            requestId = request.requestId
            skipped = skipDetail { reason = answer.reason }
          }
      }.toByteArray()
    exchange.responseHeaders.set("Content-Type", CONTENT_TYPE_PROTOBUF)
    exchange.sendResponseHeaders(HTTP_OK, response.size.toLong())
    exchange.responseBody.write(response)
  }

  override fun close() {
    server.stop(0)
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private const val CONTENT_TYPE_PROTOBUF = "application/x-protobuf"
    private const val HTTP_OK = 200
    private const val HTTP_INTERNAL_ERROR = 500
    private const val NO_RESPONSE_BODY = -1L

    /** IPv4 loopback, which the validation config loader accepts for plain HTTP. */
    private val LOOPBACK_ADDRESS: InetAddress = InetAddress.getByAddress(byteArrayOf(127, 0, 0, 1))

    // Sample expired JWT, used only to satisfy IdToken parsing.
    private const val SAMPLE_JWT =
      "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwi" +
        "YWRtaW4iOnRydWUsImlhdCI6MTUxNjIzOTAyMiwiZXhwIjoxNTE2MjQyNjIyfQ.KMUFsIDTnFmyG3nMiGM6H9FN" +
        "FUROf3wh7SmqJp-QV30"

    /** [IdTokenProvider] that returns a fixed sample token without contacting Google. */
    val idTokenProvider: IdTokenProvider = IdTokenProvider { _, _ -> IdToken.create(SAMPLE_JWT) }
  }
}
