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
import com.google.cloud.ReadChannel
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Bucket
import com.google.cloud.storage.BucketInfo
import com.google.cloud.storage.CopyWriter
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import java.nio.ByteBuffer
import java.time.Duration
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever

class GcsImpressionScrubVersionsTest {
  private val storage: Storage = mock()
  private val versions = GcsImpressionScrubVersions(storage)
  private val active = ScrubObjectVersion("gs://bucket/edp/object", 71L)
  private val activeId = BlobId.of("bucket", "edp/object")
  private val prefix = Storage.BlobListOption.prefix(activeId.name)

  @Test
  fun `copy compares both source and destination generations`() = runBlocking {
    val staged = ScrubObjectVersion("gs://staging/verified", 81L)
    val copy: CopyWriter = mock()
    val published = blob(generation = 15L)
    whenever(copy.result).thenReturn(published)
    val bucket: Bucket = mock()
    whenever(storage.get(activeId.bucket)).thenReturn(bucket)
    whenever(bucket.versioningEnabled()).thenReturn(true)
    whenever(storage.copy(any<Storage.CopyRequest>())).thenReturn(copy)

    assertThat(versions.publish(active, staged)).isEqualTo(active.copy(generation = 15L))

    val requests = argumentCaptor<Storage.CopyRequest>()
    verify(storage).copy(requests.capture())
    val request = requests.firstValue
    assertThat(request.source).isEqualTo(BlobId.of("staging", "verified", 81L))
    assertThat(request.sourceOptions).contains(Storage.BlobSourceOption.generationMatch(81L))
    assertThat(request.target.blobId).isEqualTo(activeId)
    assertThat(request.targetOptions).contains(Storage.BlobTargetOption.generationMatch(71L))
  }

  @Test
  fun `does not overwrite when the destination bucket is unversioned`() {
    val bucket: Bucket = mock()
    whenever(storage.get(activeId.bucket)).thenReturn(bucket)
    whenever(bucket.versioningEnabled()).thenReturn(false)

    assertFailsWith<IllegalStateException> {
      runBlocking { versions.publish(active, ScrubObjectVersion("gs://staging/verified", 81L)) }
    }
    verify(storage, never()).copy(any<Storage.CopyRequest>())
  }

  @Test
  fun `deletes only unpinned versions and reports versions still recoverable`() = runBlocking {
    val live = blob(active.generation)
    val obsolete = blob(generation = 94L)
    val pinned = blob(generation = 49L)
    val held = blob(generation = 69L, held = true)
    val adjacent = blob(generation = 13L, name = "edp/object-neighbor")
    val listingBefore = page(live, obsolete, pinned, held, adjacent)
    val listingAfter = page(live, pinned, held, adjacent)
    val softDeleted = page(obsolete)
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
      .thenReturn(live)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(listingBefore, listingAfter)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(softDeleted)
    whenever(storage.delete(obsolete.blobId, Storage.BlobSourceOption.generationMatch(94L)))
      .thenReturn(true)

    assertThat(versions.purgeRetired(active, setOf(49L))).isEqualTo(3L)

    verify(storage).delete(obsolete.blobId, Storage.BlobSourceOption.generationMatch(94L))
    for (version in listOf(live, pinned, held, adjacent)) {
      verify(storage, never())
        .delete(version.blobId, Storage.BlobSourceOption.generationMatch(version.generation))
    }
  }

  @Test
  fun `reports complete after verifying no archived or soft deleted copies remain`() = runBlocking {
    val live = blob(active.generation)
    val obsolete = blob(generation = 94L)
    val listingBefore = page(live, obsolete)
    val listingAfter = page(live)
    val softDeleted = page()
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
      .thenReturn(live)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(listingBefore, listingAfter)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(softDeleted)
    whenever(storage.delete(obsolete.blobId, Storage.BlobSourceOption.generationMatch(94L)))
      .thenReturn(true)

    assertThat(versions.purgeRetired(active, emptySet())).isEqualTo(0L)
  }

  @Test
  fun `purges a retired-only object without deleting a pinned generation`() = runBlocking {
    val expired = blob(94L)
    val pinned = blob(95L)
    val before = page(expired, pinned)
    val after = page(pinned)
    val deleted = page()
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(before, after)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(deleted)

    assertThat(versions.purgeRetiredOnly(active.uri, setOf(95L))).isEqualTo(1L)

    verify(storage).delete(expired.blobId, Storage.BlobSourceOption.generationMatch(94L))
    verify(storage, never()).delete(pinned.blobId, Storage.BlobSourceOption.generationMatch(95L))
    Unit
  }

  @Test
  fun `leaves a retired-only object alone if it becomes current`() {
    val appeared = blob(94L)
    val listing = page(appeared)
    whenever(storage.get(activeId)).thenReturn(null, appeared)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(listing)

    assertFailsWith<IllegalStateException> {
      runBlocking { versions.purgeRetiredOnly(active.uri, emptySet()) }
    }

    verify(storage, never()).delete(appeared.blobId, Storage.BlobSourceOption.generationMatch(94L))
  }

  @Test
  fun `does not purge after the live generation changes`() {
    val live = blob(active.generation)
    val obsolete = blob(generation = 94L)
    val listing = page(live, obsolete)
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
      .thenReturn(live)
      .thenThrow(StorageException(412, "generation changed"))
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(listing)

    assertFailsWith<StorageException> { runBlocking { versions.purgeRetired(active, emptySet()) } }

    verify(storage, never()).delete(obsolete.blobId, Storage.BlobSourceOption.generationMatch(94L))
  }

  @Test
  fun `reconciles a lost copy reply by checking both exact ciphertext versions`() = runBlocking {
    val staged = ScrubObjectVersion("gs://staging/verified", 81L)
    val stagedId = BlobId.of("staging", "verified", 81L)
    val published = blob(generation = 14L)
    val prepared = blob(generation = 81L)
    whenever(prepared.size).thenReturn(3L)
    whenever(published.size).thenReturn(3L)
    whenever(storage.get(activeId)).thenReturn(published)
    whenever(storage.get(stagedId)).thenReturn(prepared)
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(14L)))
      .thenReturn(published)
    val stagedReader = reader(byteArrayOf(1, 2, 3))
    val nextStagedReader = reader(byteArrayOf(1, 2, 3))
    val correct = reader(byteArrayOf(1, 2, 3))
    val wrong = reader(byteArrayOf(1, 2, 4))
    val genMatch = Storage.BlobSourceOption.generationMatch()
    whenever(storage.reader(stagedId, genMatch)).thenReturn(stagedReader, nextStagedReader)
    whenever(storage.reader(published.blobId, genMatch)).thenReturn(correct, wrong)

    assertThat(versions.reconcile(active, staged)).isEqualTo(active.copy(generation = 14L))

    assertFailsWith<IllegalStateException> { runBlocking { versions.reconcile(active, staged) } }
    Unit
  }

  @Test
  fun `400 from the soft delete list requires independently verified bucket history`() {
    val live = blob(active.generation)
    val listing = page(live)
    val bucket: Bucket = mock()
    val policy =
      BucketInfo.SoftDeletePolicy.newBuilder().setRetentionDuration(Duration.ZERO).build()
    whenever(bucket.softDeletePolicy).thenReturn(policy)
    whenever(storage.get(activeId.bucket)).thenReturn(bucket)
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
      .thenReturn(live)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(listing)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenThrow(StorageException(400, "No soft delete policy"))

    assertFailsWith<StorageException> { runBlocking { versions.purgeRetired(active, emptySet()) } }
    val verified =
      GcsImpressionScrubVersions(storage, verifiedNoSoftDeletedCopies = setOf(activeId.bucket))
    runBlocking {
      assertThat(verified.purgeRetired(active, emptySet())).isEqualTo(0L)
      whenever(bucket.softDeletePolicy).thenReturn(null)
      assertThat(verified.purgeRetired(active, emptySet())).isEqualTo(0L)

      val enabledPolicy =
        BucketInfo.SoftDeletePolicy.newBuilder().setRetentionDuration(Duration.ofDays(7)).build()
      whenever(bucket.softDeletePolicy).thenReturn(enabledPolicy)
      assertFailsWith<StorageException> { verified.purgeRetired(active, emptySet()) }

      whenever(storage.get(activeId.bucket)).thenReturn(null)
      assertFailsWith<StorageException> { verified.purgeRetired(active, emptySet()) }
    }
  }

  private fun reader(contents: ByteArray): ReadChannel {
    val channel: ReadChannel = mock()
    var exhausted = false
    whenever(channel.read(any<ByteBuffer>())).thenAnswer {
      if (exhausted) -1
      else {
        exhausted = true
        it.getArgument<ByteBuffer>(0).put(contents)
        contents.size
      }
    }
    return channel
  }

  private fun blob(generation: Long, name: String = activeId.name, held: Boolean = false): Blob {
    val blob: Blob = mock()
    whenever(blob.blobId).thenReturn(BlobId.of(activeId.bucket, name, generation))
    whenever(blob.generation).thenReturn(generation)
    whenever(blob.bucket).thenReturn(activeId.bucket)
    whenever(blob.name).thenReturn(name)
    whenever(blob.temporaryHold).thenReturn(held)
    return blob
  }

  private fun page(vararg objects: Blob): Page<Blob> {
    val page: Page<Blob> = mock()
    whenever(page.iterateAll()).thenReturn(objects.asList())
    return page
  }
}
