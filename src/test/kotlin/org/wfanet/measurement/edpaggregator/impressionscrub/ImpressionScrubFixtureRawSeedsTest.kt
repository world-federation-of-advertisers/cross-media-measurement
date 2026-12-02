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
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.BUCKET

class ImpressionScrubFixtureRawSeedsTest {
  private val storage: Storage = mock()
  private val recovery = ImpressionScrubFixtureRawSeeds(storage)
  private val path = "2026-01-01/550e8400-e29b-41d4-a716-446655440000"
  private val marker = BlobId.of(BUCKET, "fixture-raw-seeds/$path", 10L)
  private val rawName = "raw/$path.parquet"
  private val doneName = "fixture-done/$path"
  private val ownership = mapOf("edpa-seed-marker-generation" to "10")
  private val older = BlobId.of(BUCKET, rawName, 20L)
  private val live = BlobId.of(BUCKET, rawName, 21L)

  @Test
  fun `the seed record is exclusive and supplies the ownership tag before writes`() {
    val info = BlobInfo.newBuilder(BUCKET, marker.name).build()
    val created = blob(marker)
    whenever(storage.create(info, byteArrayOf(), Storage.BlobTargetOption.doesNotExist()))
      .thenReturn(created)
    val plan = recovery.begin(rawName)
    assertEquals(marker, plan.marker)
    assertEquals(rawName, plan.rawName)
    assertEquals(doneName, plan.doneName)
    assertEquals(ownership, plan.ownershipMetadata)
  }

  @Test
  fun `cleans only the exact owned generations of an interrupted unregistered file`() {
    val plan = plan()
    setLive(blob(live, ownership))
    val before = page(blob(older, ownership), blob(live, ownership))
    val after = page()
    whenever(
        storage.list(
          BUCKET,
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
    recovery.apply(recovery.inspect(listOf(plan), mapOf(plan.rawUri to setOf(21L))))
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
          BUCKET,
          Storage.BlobListOption.prefix(rawName),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(versions)
    assertThrows(IllegalStateException::class.java) {
      recovery.apply(recovery.inspect(listOf(plan), emptyMap()))
    }
    verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())
  }

  @Test
  fun `stops on an unrecorded raw file or a mismatch with the registered generation`() {
    val plan = plan()
    setLive(blob(live, ownership))
    assertThrows(IllegalStateException::class.java) {
      recovery.apply(recovery.inspect(emptyList(), emptyMap()))
    }
    assertThrows(IllegalStateException::class.java) {
      recovery.apply(recovery.inspect(listOf(plan), mapOf(plan.rawUri to setOf(20L))))
    }
    verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())
  }

  @Test
  fun `incomplete registration must point to the exact owned done generation`() {
    val plan = plan()
    val done = BlobId.of(BUCKET, doneName, 22L)
    val owned = blob(done, ownership)
    val unknown = blob(done)
    whenever(storage.get(done)).thenReturn(owned, unknown)
    recovery.requireOwnedDone(plan, 22L)
    assertThrows(IllegalStateException::class.java) { recovery.requireOwnedDone(plan, 22L) }
  }

  @Test
  fun `retains the seed record when a generation still exists after cleanup`() {
    val plan = plan()
    val ownedLive = blob(live, ownership)
    setLive(ownedLive)
    val listing = page(ownedLive)
    whenever(
        storage.list(
          BUCKET,
          Storage.BlobListOption.prefix(rawName),
          Storage.BlobListOption.versions(true),
        )
      )
      .thenReturn(listing)
    assertThrows(IllegalStateException::class.java) {
      recovery.apply(recovery.inspect(listOf(plan), emptyMap()))
    }
    verify(storage, never()).delete(marker, Storage.BlobSourceOption.generationMatch(10L))
  }

  private fun plan(): ImpressionScrubFixtureRawSeeds.Plan {
    val markers = page(blob(marker))
    whenever(storage.list(BUCKET, Storage.BlobListOption.prefix("fixture-raw-seeds/")))
      .thenReturn(markers)
    return recovery.pending().single()
  }

  private fun setLive(vararg blobs: Blob) {
    val listing = page(*blobs)
    whenever(storage.list(BUCKET, Storage.BlobListOption.prefix("raw/"))).thenReturn(listing)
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
