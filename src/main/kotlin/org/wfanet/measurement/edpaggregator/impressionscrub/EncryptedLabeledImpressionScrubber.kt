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
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.onEach
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.storage.ConditionalOperationStorageClient

/** Rewrites an exact labeled input to a private encrypted staging destination. */
class EncryptedLabeledImpressionScrubber(private val kmsClient: KmsClient) {
  /** Returns false without creating a destination when no record matches. */
  suspend fun stage(
    inputStorage: ConditionalOperationStorageClient,
    inputKey: String,
    stagingStorage: ConditionalOperationStorageClient,
    stagingKey: String,
    encryptedDek: EncryptedDek,
    vids: Set<Long>,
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
      input.read().firstOrNull { LabeledImpressionScrubber.containsMatch(it, vids) } != null
    if (!hasMatches) return false

    val output =
      EncryptedStorage.buildEncryptedMesosStorageClient(
        stagingStorage,
        kmsClient,
        encryptedDek.kekUri,
        encryptedDek,
      )
    var expectedCount = 0L
    val staged =
      output.writeBlob(
        stagingKey,
        LabeledImpressionScrubber.scrub(input.read(), vids).onEach { expectedCount++ },
      )
    var verifiedCount = 0L
    staged.read().collect {
      check(!LabeledImpressionScrubber.containsMatch(it, vids)) {
        "A staged labeled replacement still contains a matching VID"
      }
      verifiedCount++
    }
    check(verifiedCount == expectedCount) { "Staged labeled record count differs from source" }
    return true
  }
}
