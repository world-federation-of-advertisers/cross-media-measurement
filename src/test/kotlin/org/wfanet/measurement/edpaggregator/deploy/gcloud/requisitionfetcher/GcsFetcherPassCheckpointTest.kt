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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.requisitionfetcher

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever

class GcsFetcherPassCheckpointTest {
  private val storage: Storage = mock()
  private val objects = mutableMapOf<BlobId, Blob>()
  private var conflictAfterWrite = false

  init {
    whenever(storage.get(any<BlobId>())).thenAnswer { objects[it.getArgument(0)] }
    whenever(storage.create(any<BlobInfo>(), any<ByteArray>(), any())).thenAnswer {
      val info = it.getArgument<BlobInfo>(0)
      assertThat(it.getArgument<ByteArray>(1)).isEmpty()
      assertThat(it.getArgument<Storage.BlobTargetOption>(2))
        .isEqualTo(Storage.BlobTargetOption.doesNotExist())
      write(info, metageneration = 1)
    }
    whenever(
        storage.update(
          any<BlobInfo>(),
          any<Storage.BlobTargetOption>(),
          any<Storage.BlobTargetOption>(),
        )
      )
      .thenAnswer {
        val info = it.getArgument<BlobInfo>(0)
        val current = objects.getValue(info.blobId)
        assertThat(it.getArgument<Storage.BlobTargetOption>(1))
          .isEqualTo(Storage.BlobTargetOption.generationMatch(current.generation))
        assertThat(it.getArgument<Storage.BlobTargetOption>(2))
          .isEqualTo(Storage.BlobTargetOption.metagenerationMatch(current.metageneration))
        write(info, metageneration = current.metageneration + 1)
      }
  }

  @Test
  fun `second failure survives a fresh writer and clean pass clears it`() = runBlocking {
    val first = writer().record(START, true)
    assertThat(first.streakStart).isNull()
    assertThat(writer("other").record(START.plusSeconds(1), true).streakStart).isNull()

    val second = writer().record(START.plusSeconds(1200), true)
    assertThat(second.streakStart).isEqualTo(START)
    val clean = writer().record(START.plusSeconds(2400), false)
    assertThat(clean.streakStart).isNull()
    assertThat(clean.versionMillis).isGreaterThan(second.versionMillis)
    assertThat(writer().record(START.plusSeconds(3600), true).streakStart).isNull()

    assertThat(objects.keys)
      .containsExactly(
        BlobId.of("configured-bucket", "fetcher-monitoring/pass-outcomes/provider.checkpoint"),
        BlobId.of("configured-bucket", "fetcher-monitoring/pass-outcomes/other.checkpoint"),
      )
      .inOrder()
  }

  @Test
  fun `an out of order clean pass breaks the streak without reviving old outcomes`() = runBlocking {
    writer().record(START, true)
    val second = writer().record(START.plusSeconds(2400), true)
    assertThat(second.streakStart).isEqualTo(START)

    val clean = writer().record(START.plusSeconds(1200), false)
    assertThat(clean.streakStart).isNull()
    assertThat(clean.versionMillis).isGreaterThan(second.versionMillis)
    assertThat(writer().record(START.minusSeconds(5), true)).isEqualTo(clean)
  }

  @Test
  fun `reread after a conditional conflict does not count the same pass twice`() = runBlocking {
    conflictAfterWrite = true
    assertThat(writer().record(START, true).streakStart).isNull()
    assertThat(writer().record(START.plusSeconds(1200), true).streakStart).isEqualTo(START)
  }

  private fun writer(provider: String = "provider") =
    GcsFetcherPassCheckpoint({ storage }, "configured-bucket", "dataProviders/$provider", CLOCK)

  private fun write(info: BlobInfo, metageneration: Long): Blob {
    val blob: Blob = mock()
    whenever(blob.metadata).thenReturn(info.metadata)
    whenever(blob.generation).thenReturn(1L)
    whenever(blob.metageneration).thenReturn(metageneration)
    objects[info.blobId] = blob
    if (conflictAfterWrite) {
      conflictAfterWrite = false
      throw StorageException(412, "Observed a concurrent checkpoint version")
    }
    return blob
  }

  private companion object {
    val START: Instant = Instant.parse("2026-12-17T14:20:00Z")
    val CLOCK: Clock = Clock.fixed(START, ZoneOffset.UTC)
  }
}
