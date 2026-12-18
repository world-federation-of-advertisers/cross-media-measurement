// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.auth.Credentials
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpHeaders
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.apache.hadoop.conf.Configuration
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever

class GcsStagingUploadsTest {
  private val storage: Storage = mock()
  private val http: HttpClient = mock()
  private val uploads = GcsStagingUploads(storage, http)
  private val location = GcsImpressionScrubFiles.ObjectPrefix("fixture", "staging")
  private val destination = BlobId.of("fixture", "staging/part")
  private val session =
    StagingUploadSession(
      "gs://fixture/staging/part",
      "https://storage.googleapis.com/upload/storage/v1/b/fixture/o?uploadType=resumable&name=staging%2Fpart&upload_id=synthetic",
    )

  @Test
  fun `recovery cancels an incomplete session before allowing cleanup`() = runBlocking {
    respond(308, 499)
    uploads.settle(session, location)
    val requests = argumentCaptor<HttpRequest>()
    verify(http, times(2)).send(requests.capture(), any<HttpResponse.BodyHandler<Void>>())
    assertThat(requests.allValues.map { it.method() }).containsExactly("PUT", "DELETE").inOrder()
    assertThat(requests.firstValue.headers().firstValue("Content-Range").orElse(""))
      .isEqualTo("bytes */*")
  }

  @Test
  fun `a finished session must have an exact staging object before cleanup`() = runBlocking {
    respond(200)
    assertFailsWith<IllegalStateException> { uploads.settle(session, location) }
    val completed: Blob = mock()
    whenever(completed.bucket).thenReturn(destination.bucket)
    whenever(completed.name).thenReturn(destination.name)
    whenever(completed.generation).thenReturn(123L)
    whenever(storage.get(destination)).thenReturn(completed)
    uploads.settle(session, location)
  }

  @Test
  fun `unknown cancellation leaves the session unresolved`() = runBlocking {
    respond(308, 503)
    val error = assertFailsWith<IllegalStateException> { uploads.settle(session, location) }
    assertThat(error).hasMessageThat().doesNotContain(session.sessionUri)
  }

  @Test
  fun `upload bytes only after its session is recorded`() = runBlocking {
    confirmDestination()
    val opened = openResponse()
    val complete: HttpResponse<Void> = mock()
    whenever(complete.statusCode()).thenReturn(201)
    var registered = false
    var acknowledged = false
    whenever(http.send(any<HttpRequest>(), any<HttpResponse.BodyHandler<Void>>())).thenAnswer {
      val request = it.getArgument<HttpRequest>(0)
      if (request.method() == "POST") {
        assertThat(registered).isFalse()
        opened
      } else {
        assertThat(registered).isTrue()
        assertThat(request.method()).isEqualTo("PUT")
        assertThat(request.headers().firstValue("Content-Range").orElse(""))
          .isEqualTo("bytes 0-2/3")
        complete
      }
    }
    val staging =
      ImpressionScrubAttempt.StagingUploads { record ->
        assertThat(record.sessionUri).isEqualTo(session.sessionUri)
        assertThat(record.destinationUri).isEqualTo(session.destinationUri)
        registered = true
        suspend { acknowledged = true }
      }
    uploads.write(destination, staging, flowOf(ByteString.copyFromUtf8("abc")))
    assertThat(acknowledged).isTrue()
    assertThat(staging.isSettled).isTrue()
  }

  @Test
  fun `Parquet staging registers before sending chunks and confirms after the final chunk`() =
    runBlocking {
      confirmDestination()
      val opened = openResponse()
      val incomplete: HttpResponse<Void> = mock()
      whenever(incomplete.statusCode()).thenReturn(308)
      whenever(incomplete.headers())
        .thenReturn(HttpHeaders.of(mapOf("range" to listOf("bytes=0-8388607"))) { _, _ -> true })
      val complete: HttpResponse<Void> = mock()
      whenever(complete.statusCode()).thenReturn(201)
      val ranges = mutableListOf<String>()
      var registered = false
      var confirmed = false
      whenever(http.send(any<HttpRequest>(), any<HttpResponse.BodyHandler<Void>>())).thenAnswer {
        val request = it.getArgument<HttpRequest>(0)
        if (request.method() == "POST") {
          assertThat(registered).isFalse()
          opened
        } else {
          assertThat(registered).isTrue()
          assertThat(confirmed).isFalse()
          assertThat(request.method()).isEqualTo("PUT")
          val range = request.headers().firstValue("Content-Range").orElseThrow()
          ranges += range
          if (range.endsWith("/*")) incomplete else complete
        }
      }
      val staging =
        ImpressionScrubAttempt.StagingUploads { record ->
          assertThat(record.sessionUri).isEqualTo(session.sessionUri)
          assertThat(record.destinationUri).isEqualTo(session.destinationUri)
          registered = true
          suspend {
            assertThat(ranges).hasSize(2)
            confirmed = true
          }
        }
      val schema = MessageTypeParser.parseMessageType("message input { required binary payload; }")
      val payload = Binary.fromConstantByteArray(ByteArray(9 * 1024 * 1024))
      uploads.writeParquet(destination, staging) { output ->
        ExampleParquetWriter.builder(output)
          .withConf(Configuration())
          .withType(schema)
          .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
          .withDictionaryEncoding(false)
          .build()
          .use { it.write(SimpleGroupFactory(schema).newGroup().append("payload", payload)) }
      }
      assertThat(ranges).hasSize(2)
      assertThat(ranges[0]).isEqualTo("bytes 0-8388607/*")
      val finalOffset = ranges[1].substringAfter("8388608-").substringBefore('/').toLong()
      assertThat(ranges[1]).isEqualTo("bytes 8388608-$finalOffset/${finalOffset + 1}")
      assertThat(finalOffset).isAtLeast(9L * 1024 * 1024)
      assertThat(confirmed).isTrue()
      assertThat(staging.isSettled).isTrue()
    }

  @Test
  fun `cancelled Parquet staging leaves its session available for recovery`() = runBlocking {
    val opened = openResponse()
    whenever(http.send(any<HttpRequest>(), any<HttpResponse.BodyHandler<Void>>()))
      .thenReturn(opened)
    val staging =
      ImpressionScrubAttempt.StagingUploads {
        suspend { error("A cancelled upload cannot be confirmed") }
      }

    assertFailsWith<CancellationException> {
      uploads.writeParquet(destination, staging) { output ->
        output.create(0).use { it.write(1) }
        throw CancellationException("The WorkItem stopped")
      }
    }
    val request = argumentCaptor<HttpRequest>()
    verify(http).send(request.capture(), any<HttpResponse.BodyHandler<Void>>())
    assertThat(request.firstValue.method()).isEqualTo("POST")
    assertThat(staging.isSettled).isFalse()
  }

  private fun openResponse(): HttpResponse<Void> {
    val clientOptions: StorageOptions = mock()
    val credentials: Credentials = mock()
    whenever(storage.options).thenReturn(clientOptions)
    whenever(clientOptions.credentials).thenReturn(credentials)
    whenever(credentials.getRequestMetadata(any<URI>())).thenReturn(emptyMap())
    val opened: HttpResponse<Void> = mock()

    whenever(opened.statusCode()).thenReturn(200)
    whenever(opened.headers())
      .thenReturn(HttpHeaders.of(mapOf("location" to listOf(session.sessionUri))) { _, _ -> true })
    return opened
  }

  private fun confirmDestination() {
    val entry: Blob = mock()
    whenever(entry.bucket).thenReturn(destination.bucket)
    whenever(entry.name).thenReturn(destination.name)
    whenever(entry.generation).thenReturn(123L)
    whenever(storage.get(destination)).thenReturn(entry)
  }

  private fun respond(first: Int, second: Int? = null) {
    fun response(status: Int): HttpResponse<Void> =
      mock<HttpResponse<Void>>().also { whenever(it.statusCode()).thenReturn(status) }
    val a = response(first)
    val b = second?.let(::response)
    val result = whenever(http.send(any<HttpRequest>(), any<HttpResponse.BodyHandler<Void>>()))
    if (b == null) result.thenReturn(a) else result.thenReturn(a, b)
  }
}
