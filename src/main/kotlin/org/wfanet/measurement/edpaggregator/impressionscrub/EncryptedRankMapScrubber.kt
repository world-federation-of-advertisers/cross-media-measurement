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
import java.security.MessageDigest
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.rawimpressions.EventIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexMap
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient

/**
 * Removes selected event fingerprints while preserving their neighbors' rank and last-seen date.
 */
class EncryptedRankMapScrubber(private val kmsClient: KmsClient) {
  suspend fun stage(
    inputStorage: ConditionalOperationStorageClient,
    inputKey: String,
    oldChecksum: ByteString?,
    stagingStorage: ConditionalOperationStorageClient,
    stagingKey: String,
    encryptedDek: EncryptedDek,
    fingerprints: Set<EventIdDigest>,
    outputKey: String = inputKey,
    stagingUploads: ImpressionScrubAttempt.StagingUploads? = null,
  ): ByteString? {
    if (fingerprints.isEmpty()) return null
    val source = RankIndexStore(inputStorage, kmsClient)
    fun input() = source.readBlob(inputKey, encryptedDek, oldChecksum)
    var hasMatches = false
    input().collect { if (it.contains(fingerprints)) hasMatches = true }
    if (!hasMatches) return null

    val output =
      EncryptedStorage.buildEncryptedMesosStorageClient(
        StagingWriter(stagingStorage, stagingKey, outputKey, stagingUploads),
        kmsClient,
        encryptedDek.kekUri,
        encryptedDek,
      )
    val expected = MessageDigest.getInstance("SHA-256")
    val staged =
      output.writeBlob(
        outputKey,
        input().map { record ->
          record.without(fingerprints).toByteString().also {
            expected.update(it.asReadOnlyByteBuffer())
          }
        },
      )
    val actual = MessageDigest.getInstance("SHA-256")
    staged.read().collect {
      check(!RankIndexMap.parseFrom(it).contains(fingerprints)) {
        "A staged rank map still contains a matching event fingerprint"
      }
      actual.update(it.asReadOnlyByteBuffer())
    }
    val checksum = actual.digest()
    check(checksum.contentEquals(expected.digest())) {
      "Staged rank map checksum differs from output"
    }
    return ByteString.copyFrom(checksum)
  }

  private fun RankIndexMap.contains(targets: Set<EventIdDigest>): Boolean {
    val bytes = checkedFingerprints()
    return (0 until ranksCount).any { bytes.nextDigest() in targets }
  }

  private fun RankIndexMap.without(targets: Set<EventIdDigest>): RankIndexMap {
    val bytes = checkedFingerprints()
    val retained = toBuilder().clearFingerprints().clearRanks().clearLastSeenDays()
    val retainedFingerprints = ByteString.newOutput()
    val retainedDays = ByteString.newOutput()
    var removed = false
    for (i in 0 until ranksCount) {
      val digest = bytes.nextDigest()
      if (digest in targets) {
        removed = true
        continue
      }
      fingerprints.substring(i * 12, (i + 1) * 12).writeTo(retainedFingerprints)
      retained.addRanks(getRanks(i))
      if (!lastSeenDays.isEmpty) lastSeenDays.substring(i * 2, (i + 1) * 2).writeTo(retainedDays)
    }
    if (!removed) return this
    return retained
      .setFingerprints(retainedFingerprints.toByteString())
      .setLastSeenDays(retainedDays.toByteString())
      .build()
  }

  private fun RankIndexMap.checkedFingerprints(): java.nio.ByteBuffer {
    check(fingerprints.size().toLong() == ranksCount.toLong() * 12L) { "Corrupt rank fingerprints" }
    check(lastSeenDays.isEmpty || lastSeenDays.size().toLong() == ranksCount.toLong() * 2L) {
      "Corrupt rank retention dates"
    }
    return fingerprints.asReadOnlyByteBuffer()
  }

  private fun java.nio.ByteBuffer.nextDigest() = EventIdDigest(long, int)

  // RecordIO encryption binds the ciphertext to its blob key. Write under the final logical
  // key while the backing store sends those bytes only to the private staging object.
  private class StagingWriter(
    private val backing: ConditionalOperationStorageClient,
    private val stagingKey: String,
    private val finalKey: String,
    private val stagingUploads: ImpressionScrubAttempt.StagingUploads?,
  ) : ConditionalOperationStorageClient {
    override suspend fun writeBlob(blobKey: String, content: Flow<ByteString>): StorageClient.Blob {
      check(blobKey == finalKey)
      val acknowledge = stagingUploads?.begin()
      val blob = backing.writeBlobIfNotFound(stagingKey, content)
      acknowledge?.invoke()
      return blob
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
