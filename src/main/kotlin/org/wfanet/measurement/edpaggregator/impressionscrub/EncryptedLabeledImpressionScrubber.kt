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

import com.google.crypto.tink.KmsClient
import com.google.protobuf.ByteString
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.onEach
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient

/** Rewrites an exact labeled input to a private encrypted staging destination. */
class EncryptedLabeledImpressionScrubber(private val kmsClient: KmsClient) {
  /** Returns false without creating a destination when no record matches. */
  suspend fun stage(
    inputStorage: ConditionalOperationStorageClient,
    inputKey: String,
    stagingStorage: ConditionalOperationStorageClient,
    stagingKey: String,
    encryptedDek: EncryptedDek,
    replacements: VidReplacementPopulation.Replacements,
  ): Boolean {
    require(inputStorage !== stagingStorage || inputKey != stagingKey) {
      "Scrub output must be staged separately"
    }
    val input =
      EncryptedStorage.buildEncryptedMesosStorageClient(
          inputStorage,
          kmsClient,
          encryptedDek.kekUri,
          encryptedDek,
        )
        .getBlob(inputKey) ?: error("Labeled impression source no longer exists")
    val hasMatches =
      input.read().firstOrNull { LabeledImpressionScrubber.containsMatch(it, replacements) } != null
    if (!hasMatches) return false

    val output =
      EncryptedStorage.buildEncryptedMesosStorageClient(
        StagingWriter(stagingStorage, stagingKey, inputKey),
        kmsClient,
        encryptedDek.kekUri,
        encryptedDek,
      )
    var expectedCount = 0L
    val staged =
      output.writeBlob(
        inputKey,
        LabeledImpressionScrubber.scrub(input.read(), replacements).onEach { expectedCount++ },
      )
    var verifiedCount = 0L
    staged.read().collect {
      check(!LabeledImpressionScrubber.containsMatch(it, replacements)) {
        "A staged labeled replacement still contains a matching VID"
      }
      verifiedCount++
    }
    check(verifiedCount == expectedCount) { "Staged labeled record count differs from source" }
    return true
  }

  // RecordIO encryption binds the ciphertext to its blob key. Write under the final logical
  // key while the backing store sends those bytes only to the private staging object.
  private class StagingWriter(
    private val backing: ConditionalOperationStorageClient,
    private val stagingKey: String,
    private val finalKey: String,
  ) : ConditionalOperationStorageClient {
    override suspend fun writeBlob(blobKey: String, content: Flow<ByteString>): StorageClient.Blob {
      check(blobKey == finalKey)
      return backing.writeBlobIfNotFound(stagingKey, content)
    }

    override suspend fun getBlob(blobKey: String) = unsupported()

    override suspend fun listBlobs(prefix: String?) = unsupported()

    override suspend fun getFreshnessToken(blobKey: String) = unsupported()

    override suspend fun writeBlobIfUnchanged(blob: StorageClient.Blob, content: Flow<ByteString>) =
      unsupported()

    override suspend fun writeBlobIfUnchanged(
      blobKey: String,
      freshnessToken: String,
      content: Flow<ByteString>,
    ) = unsupported()

    override suspend fun writeBlobIfNotFound(blobKey: String, content: Flow<ByteString>) =
      unsupported()

    private fun unsupported(): Nothing = error("Only writing the private staging object is allowed")
  }
}
