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

import com.google.api.gax.paging.Page
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.common.truth.Truth.assertThat
import kotlin.test.assertFailsWith
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever

class ImpressionScrubFixtureRawSeedsTest {
  private val storage: Storage = mock()
  private val bucket = ImpressionScrubCloudFixtureBinding.DEV.bucket
  private val recovery = ImpressionScrubFixtureRawSeeds(storage, bucket)
  private val path = "2026-01-01/550e8400-e29b-41d4-a716-446655440000"
  private val marker = BlobId.of(bucket, "fixture-raw-seeds/$path", 10L)
  private val rawName = "raw/$path.parquet"
  private val doneName = "fixture-done/$path"
  private val ownership = mapOf("edpa-seed-marker-generation" to "10")
  private val older = BlobId.of(bucket, rawName, 20L)
  private val live = BlobId.of(bucket, rawName, 21L)

  @Test
  fun `the seed record is exclusive and supplies the ownership tag before writes`() {
    val info = BlobInfo.newBuilder(bucket, marker.name).build()
    val created = blob(marker)
    whenever(storage.create(info, byteArrayOf(), Storage.BlobTargetOption.doesNotExist()))
      .thenReturn(created)
    val plan = recovery.begin(rawName)
    assertThat(plan.marker).isEqualTo(marker)
    assertThat(plan.rawNames).containsExactly(rawName)
    assertThat(plan.doneName).isEqualTo(doneName)
    assertThat(plan.ownershipMetadata).isEqualTo(ownership)
  }

  @Test
  fun `cleans only the exact owned generations of an interrupted unregistered file`() {
    val plan = plan()
    setLive(blob(live, ownership))
    val before = page(blob(older, ownership), blob(live, ownership))
    val after = page()
    whenever(
        storage.list(
          bucket,
          Storage.BlobListOption.prefix(rawName),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(before, after)
    recovery.apply(recovery.inspect(listOf(plan), emptyMap()))
    verify(storage).delete(older, Storage.BlobSourceOption.generationMatch(20L))
    verify(storage).delete(live, Storage.BlobSourceOption.generationMatch(21L))
    verify(storage).delete(marker, Storage.BlobSourceOption.generationMatch(10L))
  }

  @Test
  fun `preserves both live and archived versions when the file was registered`() {
    val plan = plan()
    setLive(blob(live))
    recovery.apply(recovery.inspect(listOf(plan), mapOf(plan.rawUri(rawName) to setOf(21L))))
    verify(storage, never()).delete(older, Storage.BlobSourceOption.generationMatch(20L))
    verify(storage, never()).delete(live, Storage.BlobSourceOption.generationMatch(21L))
    verify(storage).delete(marker, Storage.BlobSourceOption.generationMatch(10L))
  }

  @Test
  fun `does not delete anything if the manifest cannot prove ownership of every version`() {
    val plan = plan()
    setLive(blob(live, ownership))
    val versions = page(blob(older), blob(live, ownership))
    whenever(
        storage.list(
          bucket,
          Storage.BlobListOption.prefix(rawName),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(versions)
    assertFailsWith<IllegalStateException> {
      recovery.apply(recovery.inspect(listOf(plan), emptyMap()))
    }
    verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())
  }

  @Test
  fun `stops on an unrecorded raw file or a mismatch with the registered generation`() {
    val plan = plan()
    setLive(blob(live, ownership))
    assertFailsWith<IllegalStateException> {
      recovery.apply(recovery.inspect(emptyList(), emptyMap()))
    }
    assertFailsWith<IllegalStateException> {
      recovery.apply(recovery.inspect(listOf(plan), mapOf(plan.rawUri(rawName) to setOf(20L))))
    }
    verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())
  }

  @Test
  fun `incomplete registration must point to the exact owned done generation`() {
    val plan = plan()
    val done = BlobId.of(bucket, doneName, 22L)
    val owned = blob(done, ownership)
    val unknown = blob(done)
    whenever(storage.get(done)).thenReturn(owned, unknown)
    recovery.requireOwnedDone(plan, 22L)
    assertFailsWith<IllegalStateException> { recovery.requireOwnedDone(plan, 22L) }
  }

  @Test
  fun `retains the seed record when a generation still exists after cleanup`() {
    val plan = plan()
    val ownedLive = blob(live, ownership)
    setLive(ownedLive)
    val listing = page(ownedLive)
    whenever(
        storage.list(
          bucket,
          Storage.BlobListOption.prefix(rawName),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(listing)
    assertFailsWith<IllegalStateException> {
      recovery.apply(recovery.inspect(listOf(plan), emptyMap()))
    }
    verify(storage, never()).delete(marker, Storage.BlobSourceOption.generationMatch(10L))
  }

  @Test
  fun `recovers an interrupted benchmark batch and preserves its registered files`() {
    val run = "550e8400-e29b-41d4-a716-446655440000"
    val record = BlobId.of(bucket, "fixture-raw-seeds/scale/$run/1-2", 10L)
    val registeredName = "raw/2026-01-03/scale/$run/00100.parquet"
    val created = blob(record)
    val abandonedName = "raw/2026-01-03/scale/$run/00101.parquet"
    whenever(
        storage.create(
          BlobInfo.newBuilder(bucket, record.name).build(),
          byteArrayOf(),
          Storage.BlobTargetOption.doesNotExist(),
        )
      )
      .thenReturn(created)
    val plan = recovery.beginScale(run, 1, 2)
    assertThat(plan.rawNames).containsExactly(registeredName, abandonedName).inOrder()
    assertThat(plan.doneName).isEqualTo("fixture-done/scale/$run/1")
    val done = BlobId.of(bucket, plan.doneName, 23L)
    val ownedDone = blob(done, ownership)
    whenever(storage.get(done)).thenReturn(ownedDone)
    recovery.requireOwnedDone(plan, 23L)
    val registered = BlobId.of(bucket, registeredName, 21L)
    val abandoned = BlobId.of(bucket, abandonedName, 22L)
    val unregistered = blob(abandoned, ownership)
    setLive(blob(registered, ownership), unregistered)
    val before = page(unregistered)
    val after = page()
    whenever(
        storage.list(
          bucket,
          Storage.BlobListOption.prefix(abandonedName),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(before, after)

    recovery.apply(recovery.inspect(listOf(plan), mapOf(plan.rawUri(registeredName) to setOf(21L))))

    verify(storage, never()).delete(registered, Storage.BlobSourceOption.generationMatch(21L))
    verify(storage).delete(abandoned, Storage.BlobSourceOption.generationMatch(22L))
    verify(storage).delete(record, Storage.BlobSourceOption.generationMatch(10L))
  }

  private fun plan(): ImpressionScrubFixtureRawSeeds.Plan {
    val markers = page(blob(marker))
    whenever(storage.list(bucket, Storage.BlobListOption.prefix("fixture-raw-seeds/")))
      .thenReturn(markers)
    return recovery.pending().single()
  }

  private fun setLive(vararg blobs: Blob) {
    val listing = page(*blobs)
    whenever(storage.list(bucket, Storage.BlobListOption.prefix("raw/"))).thenReturn(listing)
  }

  private fun blob(id: BlobId, tags: Map<String, String> = emptyMap()): Blob = mock {
    on { blobId }.thenReturn(id)
    on { bucket }.thenReturn(id.bucket)
    on { name }.thenReturn(id.name)
    on { generation }.thenReturn(id.generation)
    on { metadata }.thenReturn(tags)
  }

  private fun page(vararg blobs: Blob): Page<Blob> = mock {
    on { iterateAll() }.thenReturn(blobs.asList())
  }
}
