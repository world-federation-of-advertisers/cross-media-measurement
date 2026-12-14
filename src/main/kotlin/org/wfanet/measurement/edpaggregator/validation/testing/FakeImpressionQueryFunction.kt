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

import com.google.cloud.functions.HttpFunction
import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import java.nio.file.Files
import java.nio.file.Paths
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryRequest
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponse
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.impressionCount
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.skipDetail
import org.wfanet.measurement.api.v2alpha.dataProviderImpressionQueryResponse

/**
 * Impression-query Cloud Function backed by a deterministic fake publisher, for tests.
 *
 * It answers every `DataProviderImpressionQueryRequest` as its environment variables direct:
 * * `FAKE_HTTP_STATUS`: if set, responds with this HTTP status and no body.
 * * `FAKE_SKIP_REASON`: otherwise, if set, skips with this `SkipReason` name.
 * * `FAKE_IMPRESSION_COUNT`: otherwise, returns this impression count.
 *
 * If `FAKE_REQUEST_FILE` is set, it writes each request it receives to that path, so a test can
 * check what the caller sent.
 */
class FakeImpressionQueryFunction : HttpFunction {
  override fun service(request: HttpRequest, response: HttpResponse) {
    val requestBytes = request.inputStream.use { it.readBytes() }
    val requestFile: String? = System.getenv(REQUEST_FILE_ENV)
    if (requestFile != null) {
      Files.write(Paths.get(requestFile), requestBytes)
    }

    val httpStatus = System.getenv(HTTP_STATUS_ENV)
    if (httpStatus != null) {
      response.setStatusCode(httpStatus.toInt())
      return
    }

    val queryRequest = DataProviderImpressionQueryRequest.parseFrom(requestBytes)
    val skipReason = System.getenv(SKIP_REASON_ENV)
    val queryResponse = dataProviderImpressionQueryResponse {
      requestId = queryRequest.requestId
      if (skipReason != null) {
        skipped = skipDetail {
          reason = DataProviderImpressionQueryResponse.SkipDetail.SkipReason.valueOf(skipReason)
        }
      } else {
        val count =
          checkNotNull(System.getenv(IMPRESSION_COUNT_ENV)) { "$IMPRESSION_COUNT_ENV is not set" }
        result = impressionCount { value = count.toLong() }
      }
    }
    response.setContentType(CONTENT_TYPE_PROTOBUF)
    response.outputStream.use { queryResponse.writeTo(it) }
  }

  companion object {
    const val HTTP_STATUS_ENV = "FAKE_HTTP_STATUS"
    const val SKIP_REASON_ENV = "FAKE_SKIP_REASON"
    const val IMPRESSION_COUNT_ENV = "FAKE_IMPRESSION_COUNT"
    const val REQUEST_FILE_ENV = "FAKE_REQUEST_FILE"
    private const val CONTENT_TYPE_PROTOBUF = "application/x-protobuf"
  }
}
