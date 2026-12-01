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

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import com.google.protobuf.ByteString
import java.nio.ByteBuffer
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Test
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.edpaggregator.rawimpressions.EventIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

class EncryptedRankMapScrubberTest {
  @Test
  fun `rank staging preserves legacy records and an empty pool while verifying both checksums`() =
    runBlocking {
      AeadConfig.register()
      val kms = FakeKmsClient()
      val kek = "fake-kms://test/provider"
      kms.setAead(
        kek,
        KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
          .getPrimitive(RegistryConfiguration.get(), Aead::class.java),
      )
      val storage = InMemoryStorageClient()
      val store = RankIndexStore(storage, kms)
      val dek = store.generateDek(kek)
      val selected = EventIdDigest(13, 1)
      val neighbor = EventIdDigest(19, 2)
      val legacy = rankIndexMap {
        poolOffset = 10
        rankedSize = 100
        fingerprints = selected.bytes().concat(neighbor.bytes())
        ranks += listOf(45, 55)
      }
      val dated = rankIndexMap {
        poolOffset = 110
        rankedSize = 100
        fingerprints = selected.bytes()
        ranks += 42
        lastSeenDays = ByteString.copyFrom(byteArrayOf(1, 2))
      }
      val input = listOf(legacy, dated)
      val oldChecksum = store.writeBlob("original", dek, input.asFlow())
      val scrubber = EncryptedRankMapScrubber(kms)
      assertThrows(IllegalStateException::class.java) {
        runBlocking {
          scrubber.stage(
            storage,
            "original",
            ByteString.copyFrom(ByteArray(32)),
            storage,
            "corrupt",
            dek,
            setOf(selected),
          )
        }
      }
      assertThat(storage.getBlob("corrupt")).isNull()
      val newChecksum =
        checkNotNull(
          scrubber.stage(storage, "original", oldChecksum, storage, "stage", dek, setOf(selected))
        )
      assertThat(newChecksum).isNotEqualTo(oldChecksum)
      assertThat(store.readBlob("original", dek, oldChecksum).toList())
        .containsExactlyElementsIn(input)
        .inOrder()
      val archivedChecksum =
        checkNotNull(
          scrubber.stage(
            storage,
            "original",
            null,
            storage,
            "archive-stage",
            dek,
            setOf(selected),
            outputKey = "archive",
          )
        )
      storage.writeBlob("archive", checkNotNull(storage.getBlob("archive-stage")).read())
      assertThat(archivedChecksum).isEqualTo(newChecksum)
      assertThat(store.readBlob("archive", dek, archivedChecksum).toList().first().fingerprints)
        .isEqualTo(neighbor.bytes())
      storage.writeBlob("original", checkNotNull(storage.getBlob("stage")).read())
      assertThat(store.readBlob("original", dek, newChecksum).toList())
        .containsExactly(
          legacy.toBuilder().setFingerprints(neighbor.bytes()).clearRanks().addRanks(55).build(),
          dated.toBuilder().clearFingerprints().clearRanks().clearLastSeenDays().build(),
        )
        .inOrder()
      assertThat(
          scrubber.stage(storage, "original", newChecksum, storage, "retry", dek, setOf(selected))
        )
        .isNull()
      assertThat(storage.getBlob("retry")).isNull()
    }

  private fun EventIdDigest.bytes(): ByteString =
    ByteString.copyFrom(ByteBuffer.allocate(12).putLong(high).putInt(low).array())
}
