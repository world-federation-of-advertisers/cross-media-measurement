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

import com.google.api.client.http.HttpResponseException
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.crypto.tink.KmsClient
import com.google.gson.JsonParseException
import com.google.gson.JsonParser
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.security.GeneralSecurityException
import javax.crypto.AEADBadTagException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.KmsHttpErrors
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.storage.SelectedStorageClient

/** Reads the exact staged ID file from the configured per-EDP input location. */
class StagedImpressionScrubIdFile(
  private val storage: Storage,
  private val sourceBucket: String,
  private val sourcePrefix: String,
  private val kmsClient: KmsClient,
  private val kekUri: String,
) {
  class MissingGeneration(cause: StorageException) :
    IOException("The staged ID file generation was not found", cause)

  suspend fun read(request: ImpressionScrubRequest): ByteArray =
    withContext(Dispatchers.IO) {
      val blobUri = SelectedStorageClient.parseBlobUri(request.idFile.uri)
      val dataProviderId = request.scope.dataProvider.substringAfterLast('/')
      val prefix = sourcePrefix.trim('/') + "/" + dataProviderId + "/"
      require(blobUri.bucket == sourceBucket && blobUri.key.startsWith(prefix)) {
        "ID file is outside the DataProvider's staging location"
      }
      val id = BlobId.of(blobUri.bucket, blobUri.key, request.idFile.generation)
      val bytes = ByteArrayOutputStream()
      val buffer = ByteBuffer.allocate(16 * 1024)
      try {
        storage.reader(id, Storage.BlobSourceOption.generationMatch()).use { reader ->
          while (true) {
            ensureActive()
            buffer.clear()
            val count = reader.read(buffer)
            if (count < 0) break
            if (request.inputFormat == InputFormat.EDP_KMS) {
              require(bytes.size() + count <= MAX_KMS_CIPHERTEXT_BYTES) {
                "Encrypted ID file exceeds the size limit"
              }
            }
            bytes.write(buffer.array(), 0, count)
          }
        }
      } catch (e: StorageException) {
        if (e.code == 404) throw MissingGeneration(e)
        throw e
      }
      return@withContext when (request.inputFormat) {
        InputFormat.PLAINTEXT -> bytes.toByteArray()
        InputFormat.EDP_KMS -> {
          val aead = kmsClient.getAead(kekUri)
          try {
            aead.decrypt(bytes.toByteArray(), byteArrayOf())
          } catch (e: GeneralSecurityException) {
            // Tink wraps Cloud KMS HTTP failures in GeneralSecurityException. Only bad input can
            // release the EDP's active request; outages, quotas and key configuration must retry.
            val kmsError = KmsHttpErrors.findHttpResponse(e)
            if (e is AEADBadTagException || kmsError?.isInvalidCiphertext() == true) {
              throw IllegalArgumentException("Could not decrypt the ID file using the EDP key")
            }
            throw e
          }
        }
        else -> throw IllegalArgumentException("Unsupported ID file format")
      }
    }

  private fun HttpResponseException.isInvalidCiphertext(): Boolean {
    if (statusCode != 400) return false
    val body = content ?: return false
    val parsed =
      try {
        JsonParser.parseString(body)
      } catch (_: JsonParseException) {
        return false
      }
    if (!parsed.isJsonObject) return false
    val root = parsed.asJsonObject
    // The HTTP client may expose either the full body or the extracted error object.
    val nested = root.get("error")
    val error = if (nested?.isJsonObject == true) nested.asJsonObject else root
    val status = error.get("status")
    if (status?.isJsonPrimitive != true || status.asString != "INVALID_ARGUMENT") return false
    // Cloud KMS also uses INVALID_ARGUMENT for transport integrity (CRC32C) errors.
    // Only classify an explicit ciphertext failure as permanent.
    val message = error.get("message")
    return message?.isJsonPrimitive == true &&
      message.asString
        .trim()
        .trimEnd('.')
        .equals("Decryption failed: the ciphertext is invalid", ignoreCase = true)
  }

  companion object {
    /** Direct Cloud KMS encryption allows up to 64 KiB of plaintext plus ciphertext framing. */
    const val MAX_KMS_CIPHERTEXT_BYTES = 128 * 1024
  }
}
