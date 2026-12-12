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

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.protobuf.ByteString
import java.io.IOException
import java.io.OutputStream
import java.net.URI
import java.net.URLDecoder
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import org.apache.parquet.io.OutputFile
import org.apache.parquet.io.PositionOutputStream
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubAttempt.StagingUploads
import org.wfanet.measurement.storage.SelectedStorageClient

/** Writes to recoverable GCS resumable sessions and resolves them after a worker attempt stops. */
class GcsStagingUploads(
  private val storage: Storage,
  private val http: HttpClient =
    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build(),
) {
  /** Registers the upload before Parquet writes and confirms it only after a successful close. */
  suspend fun writeParquet(id: BlobId, uploads: StagingUploads, write: (OutputFile) -> Unit) {
    val writer = open(id, uploads)
    val output =
      object : OutputFile {
        private var opened = false

        override fun create(blockSizeHint: Long): PositionOutputStream {
          check(!opened) { "The Parquet staging stream has already been opened" }
          opened = true
          return object : PositionOutputStream() {
            override fun getPos(): Long = writer.position

            override fun write(b: Int) = writer.write(b)

            override fun write(b: ByteArray, off: Int, len: Int) = writer.write(b, off, len)
          }
        }

        override fun createOrOverwrite(blockSizeHint: Long): PositionOutputStream =
          create(blockSizeHint)

        override fun supportsBlockSize(): Boolean = false

        override fun defaultBlockSize(): Long = 0L
      }
    runInterruptible { write(output) }
    writer.finish()
  }

  suspend fun write(id: BlobId, uploads: StagingUploads, content: Flow<ByteString>) =
    withContext(Dispatchers.IO) {
      val writer = open(id, uploads)
      content.collect { chunk -> chunk.writeTo(writer) }
      writer.finish()
    }

  /** After this returns, GCS has either completed the exact write or closed its session. */
  suspend fun settle(
    record: StagingUploadSession,
    allowedPrefix: GcsImpressionScrubFiles.ObjectPrefix,
  ) =
    withContext(Dispatchers.IO) {
      val objectUri = SelectedStorageClient.parseBlobUri(record.destinationUri)
      require(objectUri.scheme == "gs")
      val destination = BlobId.of(objectUri.bucket, objectUri.key)
      require(allowedPrefix.contains(destination)) { "Deletion staging session is outside scope" }
      val session = checkedSession(record.sessionUri, destination)
      val status = status(session)
      when (status) {
        200,
        201 -> verifyDestination(destination, required = true)
        404,
        410 -> verifyDestination(destination, required = false)
        308 -> {
          when (val canceled = send(request(session).DELETE().build()).statusCode()) {
            499 -> verifyDestination(destination, required = false)
            404,
            410 -> {
              // Completion can win a race with cancellation. Read the session state again.
              when (val resolved = status(session)) {
                200,
                201 -> verifyDestination(destination, required = true)
                404,
                410 -> verifyDestination(destination, required = false)
                else -> error("Deletion staging upload did not reach a terminal state: $resolved")
              }
            }
            else -> error("Could not confirm cancellation of deletion staging upload: $canceled")
          }
        }
        else -> error("Could not determine deletion staging upload state: $status")
      }
    }

  private suspend fun open(id: BlobId, uploads: StagingUploads): Writer {
    val uri =
      URI.create(
        "https://$HOST${path(id.bucket)}?uploadType=resumable&ifGenerationMatch=0&name=${encode(id.name)}"
      )
    val initiate =
      request(uri)
        .header("Content-Type", "application/json")
        .header("X-Upload-Content-Type", "application/octet-stream")
    storage.options.credentials.getRequestMetadata(uri).forEach { (key, values) ->
      values.forEach { initiate.header(key, it) }
    }
    val response = runInterruptible {
      send(initiate.POST(HttpRequest.BodyPublishers.ofString("{}")).build())
    }
    check(response.statusCode() in 200..299) {
      "Could not start deletion staging upload: ${response.statusCode()}"
    }
    val session = checkedSession(response.headers().firstValue("location").orElse(""), id)
    val confirm =
      uploads.register(
        StagingUploadSession("gs://${id.bucket}/${id.name}", session.toASCIIString())
      )
    // Neither opening the session nor recording its identity writes any object bytes.
    return Writer(id, session, confirm)
  }

  private inner class Writer(
    private val destination: BlobId,
    private val session: URI,
    private val acknowledge: suspend () -> Unit,
  ) : OutputStream() {
    private val buffer = ByteArray(CHUNK_BYTES)
    private var sent = 0L
    private var pending = 0
    private var finished = false
    private var failed = false

    val position: Long
      get() = sent + pending

    override fun write(b: Int) {
      check(!finished && !failed)
      if (pending == buffer.size) sendChunk(final = false)
      buffer[pending++] = b.toByte()
    }

    override fun write(b: ByteArray, off: Int, len: Int) {
      check(!finished && !failed)
      java.util.Objects.checkFromIndexSize(off, len, b.size)
      var consumed = 0
      while (consumed < len) {
        if (pending == buffer.size) sendChunk(final = false)
        val size = minOf(len - consumed, buffer.size - pending)
        b.copyInto(buffer, pending, off + consumed, off + consumed + size)
        consumed += size
        pending += size
      }
    }

    suspend fun finish() {
      if (finished || failed) return
      check(pending > 0) { "An empty deletion staging upload cannot be published" }
      runInterruptible {
        sendChunk(final = true)
        verifyDestination(destination, required = true)
      }
      acknowledge()
      finished = true
    }

    private fun sendChunk(final: Boolean) {
      try {
        val end = position - 1
        val request =
          request(session)
            .header("Content-Type", "application/octet-stream")
            .header("Content-Range", "bytes $sent-$end/${if (final) position.toString() else "*"}")
            .PUT(HttpRequest.BodyPublishers.ofByteArray(buffer, 0, pending))
            .build()
        val response = send(request)
        val code = response.statusCode()
        if (final) {
          check(code == 200 || code == 201) { "Deletion staging upload did not finish: $code" }
        } else {
          check(
            code == 308 && response.headers().firstValue("range").orElse("") == "bytes=0-$end"
          ) {
            "Deletion staging chunk was not acknowledged: $code"
          }
        }
        sent += pending
        pending = 0
      } catch (e: Exception) {
        failed = true
        throw e
      }
    }
  }

  private fun status(session: URI): Int =
    send(
        request(session)
          .header("Content-Range", "bytes */*")
          .PUT(HttpRequest.BodyPublishers.noBody())
          .build()
      )
      .statusCode()

  private fun verifyDestination(destination: BlobId, required: Boolean) {
    val actual = storage.get(destination)
    check(
      (!required && actual == null) ||
        (actual?.bucket == destination.bucket &&
          actual.name == destination.name &&
          actual.generation > 0)
    ) {
      "Could not verify the exact deletion staging destination"
    }
  }

  private fun checkedSession(value: String, destination: BlobId): URI {
    val uri =
      try {
        URI.create(value)
      } catch (_: IllegalArgumentException) {
        error("Invalid deletion staging session URI")
      }
    check(
      uri.scheme == "https" &&
        uri.host == HOST &&
        uri.rawPath == path(destination.bucket) &&
        uri.port == -1 &&
        uri.userInfo == null &&
        uri.fragment == null &&
        uri.rawQuery?.split('&')?.any { it.startsWith("upload_id=") && it.length > 10 } == true
    ) {
      "Invalid deletion staging session URI"
    }
    val names = checkNotNull(uri.rawQuery).split('&').filter { it.startsWith("name=") }
    check(
      names.size <= 1 &&
        names.all {
          try {
            URLDecoder.decode(it.substringAfter('='), UTF_8) == destination.name
          } catch (_: IllegalArgumentException) {
            false
          }
        }
    ) {
      "Deletion staging session has a different destination"
    }
    return uri
  }

  private fun request(uri: URI): HttpRequest.Builder =
    HttpRequest.newBuilder(uri).timeout(Duration.ofMinutes(2))

  private fun send(request: HttpRequest): HttpResponse<Void> =
    try {
      http.send(request, HttpResponse.BodyHandlers.discarding())
    } catch (_: IOException) {
      // HTTP exceptions can contain the capability URI.
      throw IOException("Could not communicate with GCS for deletion staging")
    }

  private companion object {
    const val HOST = "storage.googleapis.com"
    const val CHUNK_BYTES = 8 * 1024 * 1024

    fun path(bucket: String): String = "/upload/storage/v1/b/${encode(bucket)}/o"

    fun encode(value: String): String = URLEncoder.encode(value, UTF_8).replace("+", "%20")
  }
}
