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

package org.wfanet.measurement.edpaggregator.vidrankbuilder

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.protobuf.ByteString
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.withContext
import kotlinx.coroutines.yield
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient

/** Opens Cloud Storage resumable uploads before the worker asks Metadata Storage to admit them. */
internal class GcsRankPublicationUploads(private val storage: Storage, private val bucket: String) {
  suspend fun prepare(
    delegate: ConditionalOperationStorageClient,
    keys: List<String>,
  ): ConditionalOperationStorageClient {
    val channels =
      withContext(Dispatchers.IO) {
        keys
          .associateWith { key ->
            storage.writer(
              BlobInfo.newBuilder(BlobId.of(bucket, key)).build(),
              Storage.BlobWriteOption.doesNotExist(),
            )
          }
          .toMutableMap()
      }
    return object : ConditionalOperationStorageClient by delegate {
      override suspend fun writeBlobIfNotFound(
        blobKey: String,
        content: Flow<ByteString>,
      ): StorageClient.Blob {
        val channel = checkNotNull(channels.remove(blobKey)) { "No prepared rank upload" }
        withContext(Dispatchers.IO) {
          content.collect { bytes ->
            val buffer = bytes.asReadOnlyByteBuffer()
            while (buffer.hasRemaining()) {
              currentCoroutineContext().ensureActive()
              if (channel.write(buffer) == 0) yield()
            }
          }
          currentCoroutineContext().ensureActive()
          // close() finalizes the upload. Never close from an error or cancellation path.
          channel.close()
        }
        return checkNotNull(delegate.getBlob(blobKey)) { "Completed rank object is absent" }
      }
    }
  }
}
