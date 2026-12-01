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
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.rawimpressions.EncryptedRecordIoStore
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

class EncryptedLabeledImpressionScrubberTest {
  @Test
  fun `staged replacement decrypts at its published key and keeps every impression`() =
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
      val envelope = object : EncryptedRecordIoStore(storage, kms) {}
      val dek = envelope.generateDek(kek)
      val encrypted = EncryptedStorage.buildEncryptedMesosStorageClient(storage, kms, kek, dek)
      val original = listOf(record(13), record(19), record(13))
      encrypted.writeBlob("original", original.map { it.toByteString() }.asFlow())
      val scrubber = EncryptedLabeledImpressionScrubber(kms)
      val population =
        VidReplacementPopulation(
          populationSpec {
            subpopulations +=
              PopulationSpecKt.subPopulation {
                vidRanges +=
                  PopulationSpecKt.vidRange {
                    startVid = 13
                    endVidInclusive = 14
                  }
              }
          }
        )
      val replacements = population.excluding(setOf(13L))
      assertThat(scrubber.stage(storage, "original", storage, "stage", dek, replacements)).isTrue()
      assertThat(checkNotNull(encrypted.getBlob("original")).read().toList())
        .containsExactlyElementsIn(original.map { it.toByteString() })
        .inOrder()
      val staged = checkNotNull(storage.getBlob("stage"))
      // Publication copies the ciphertext without decrypting it.
      storage.writeBlob("original", staged.read())
      val records =
        checkNotNull(encrypted.getBlob("original")).read().toList().map {
          LabeledImpression.parseFrom(it)
        }
      assertThat(records)
        .containsExactly(
          original[0].toBuilder().setVid(14).build(),
          original[1],
          original[2].toBuilder().setVid(14).build(),
        )
        .inOrder()
      assertThat(staged.read().toList()).isNotEqualTo(records.map { it.toByteString() })
      assertThat(scrubber.stage(storage, "original", storage, "retry", dek, replacements)).isFalse()
      assertThat(storage.getBlob("retry")).isNull()
    }

  private fun record(vid: Long): LabeledImpression =
    LabeledImpression.newBuilder().setVid(vid).setEventGroupReferenceId("example").build()
}
