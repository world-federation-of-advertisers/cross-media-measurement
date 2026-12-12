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
import java.time.Instant
import java.time.ZoneOffset
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever

class GcsImpressionScrubVersionsTest {
  private val storage: Storage = mock()
  private val versions = GcsImpressionScrubVersions(storage)
  private val active = ScrubObjectVersion("gs://bucket/edp/object", 71L)
  private val activeId = BlobId.of("bucket", "edp/object")
  private val prefix = Storage.BlobListOption.prefix(activeId.name)

  @Test
  fun `only the registered rank version does not count as an archive`() = runBlocking {
    val listing = page(blob(active.generation))
    val none = page()
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(listing)
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(none)

    assertThat(versions.hasRetiredRankVersions(active.uri, active.generation)).isFalse()
    assertThat(versions.hasRetiredRankVersions(active.uri, null)).isTrue()
  }

  @Test
  fun `finds both noncurrent and soft-deleted rank generations`() =
    runBlocking<Unit> {
      val live = blob(active.generation)
      val withNoncurrent = page(live, blob(60L))
      val liveOnly = page(live)
      val softDeleted = page(blob(50L))
      val softDeletedOption = Storage.BlobListOption.softDeleted(true)
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(withNoncurrent, liveOnly)
      whenever(storage.list(activeId.bucket, prefix, softDeletedOption)).thenReturn(softDeleted)

      assertThat(versions.hasRetiredRankVersions(active.uri, active.generation)).isTrue()
      verify(storage, never()).list(activeId.bucket, prefix, softDeletedOption)

      assertThat(versions.hasRetiredRankVersions(active.uri, active.generation)).isTrue()
      verify(storage).list(activeId.bucket, prefix, softDeletedOption)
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
  fun `moves only a pre-cutoff registered version to the managed path`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val staged = ScrubObjectVersion("gs://bucket/private-stage/verified", 81L)
      val stage = blob(81L, name = "private-stage/verified")
      val current = blob(501L)
      val original = blob(active.generation)
      val managed = "gs://bucket/managed/raw"
      val managedId = BlobId.of("bucket", "managed/raw")
      val saved = blob(91L, name = "managed/raw")
      val copy: CopyWriter = mock()
      whenever(current.createTimeOffsetDateTime)
        .thenReturn(cutoff.plusSeconds(1).atOffset(ZoneOffset.UTC))
      whenever(original.createTimeOffsetDateTime).thenReturn(cutoff.atOffset(ZoneOffset.UTC))
      whenever(storage.get(activeId)).thenReturn(current)
      whenever(storage.get(original.blobId)).thenReturn(original)
      whenever(storage.get(stage.blobId)).thenReturn(stage)
      whenever(stage.size).thenReturn(100L)
      whenever(stage.crc32c).thenReturn("aaaaaa==")
      whenever(saved.size).thenReturn(100L)
      whenever(saved.crc32c).thenReturn("aaaaaa==")
      whenever(storage.get(managedId, Storage.BlobGetOption.generationMatch(91L))).thenReturn(saved)
      whenever(copy.result).thenReturn(saved)
      whenever(storage.copy(any<Storage.CopyRequest>())).thenReturn(copy)

      assertThat(versions.isDisplacedRaw(active.copy(generation = current.generation), cutoff))
        .isFalse()
      assertThat(versions.relocateRaw(active, staged, managed, cutoff))
        .isEqualTo(ScrubObjectVersion(managed, 91L))

      val requests = argumentCaptor<Storage.CopyRequest>()
      verify(storage).copy(requests.capture())
      assertThat(requests.firstValue.source).isEqualTo(stage.blobId)
      assertThat(requests.firstValue.sourceOptions)
        .contains(Storage.BlobSourceOption.generationMatch(staged.generation))
      assertThat(requests.firstValue.target.blobId).isEqualTo(managedId)
      assertThat(requests.firstValue.targetOptions)
        .contains(Storage.BlobTargetOption.generationMatch(0L))
      verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())
    }

  @Test
  fun `recovers a verified managed copy after the displaced source expires`() =
    runBlocking<Unit> {
      val staged = ScrubObjectVersion("gs://bucket/private-stage/verified", 81L)
      val stage = blob(81L, name = "private-stage/verified")
      val managed = "gs://bucket/managed/raw"
      val managedId = BlobId.of("bucket", "managed/raw")
      val saved = blob(91L, name = "managed/raw")
      val match = Storage.BlobSourceOption.generationMatch()
      whenever(storage.get(managedId)).thenReturn(saved)
      whenever(saved.metadata).thenReturn(mapOf("edpa-raw-relocation-origin" to "71:${active.uri}"))
      whenever(storage.get(stage.blobId)).thenReturn(stage)
      whenever(stage.size).thenReturn(3L)
      whenever(saved.size).thenReturn(3L)
      val stagedReader = reader(byteArrayOf(1, 2, 3))
      val savedReader = reader(byteArrayOf(1, 2, 3))
      whenever(storage.reader(stage.blobId, match)).thenReturn(stagedReader)
      whenever(storage.reader(saved.blobId, match)).thenReturn(savedReader)

      assertThat(versions.relocateRaw(active, staged, managed, Instant.EPOCH))
        .isEqualTo(ScrubObjectVersion(managed, 91L))
      verify(storage, never()).copy(any<Storage.CopyRequest>())
    }

  @Test
  fun `preserved archive compares ciphertext checksums before approving the copy`() = runBlocking {
    val staged = ScrubObjectVersion("gs://bucket/private-stage/scrubbed", 81L)
    val stage = blob(81L, name = "private-stage/scrubbed")
    val archive = "gs://bucket/archive/copy"
    val destination = BlobId.of("bucket", "archive/copy")
    val saved = blob(51L, name = "archive/copy")
    val copy: CopyWriter = mock()
    whenever(stage.size).thenReturn(100L)
    whenever(stage.crc32c).thenReturn("aaaaaa==")
    whenever(saved.size).thenReturn(100L)
    whenever(saved.crc32c).thenReturn("bbbbbb==", "aaaaaa==")
    whenever(storage.get(stage.blobId)).thenReturn(stage)
    whenever(storage.get(destination, Storage.BlobGetOption.generationMatch(51L))).thenReturn(saved)
    whenever(copy.result).thenReturn(saved)
    whenever(storage.copy(any<Storage.CopyRequest>())).thenReturn(copy)

    assertFailsWith<IllegalStateException> {
      runBlocking { versions.writeArchive(staged, archive, null, mapOf("origin" to "generation")) }
    }
    assertThat(versions.writeArchive(staged, archive, 19L, mapOf("origin" to "generation")))
      .isEqualTo(ScrubObjectVersion(archive, 51L))

    val requests = argumentCaptor<Storage.CopyRequest>()
    verify(storage, times(2)).copy(requests.capture())
    assertThat(requests.firstValue.source).isEqualTo(stage.blobId)
    assertThat(requests.firstValue.target.blobId).isEqualTo(destination)
    assertThat(requests.firstValue.targetOptions)
      .contains(Storage.BlobTargetOption.generationMatch(0L))
    assertThat(requests.secondValue.targetOptions)
      .contains(Storage.BlobTargetOption.generationMatch(19L))
  }

  @Test
  fun `archive rewrite never touches the current or unmatched version and waits for the verified copy`() =
    runBlocking {
      val current = blob(active.generation)
      val matched = blob(94L)
      val unmatched = blob(93L)
      val protected = blob(92L, held = true)
      val pinned = blob(91L)
      whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
        .thenReturn(current)
      val visible = page(current, matched, unmatched, protected, pinned)
      val softDeleted = page()
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(visible)
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
        .thenReturn(softDeleted)

      assertFailsWith<IllegalStateException> {
        runBlocking {
          versions.transformRetired(active.uri, active.generation, setOf(91L)) {
            error("Archive copy was not verified")
          }
        }
      }
      verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())

      val seen = mutableListOf<ScrubObjectVersion>()
      val recoverable =
        versions.transformRetired(active.uri, active.generation, setOf(91L)) {
          seen += it
          it.generation != unmatched.generation
        }

      assertThat(seen.map { it.generation }).containsExactly(94L, 93L, 92L, 91L)
      assertThat(recoverable).isEqualTo(2L)
      verify(storage).delete(matched.blobId, Storage.BlobSourceOption.generationMatch(94L))
      for (version in listOf(current, unmatched, protected, pinned)) {
        verify(storage, never())
          .delete(version.blobId, Storage.BlobSourceOption.generationMatch(version.generation))
      }
    }

  @Test
  fun `raw cutoff keeps newer archives when deleting old archives under a new live object`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val current = blob(active.generation)
      val old = blob(90L)
      val newer = blob(10L)
      val softDeletedNewer = blob(21L)
      val beforeCleanup = page(current, old, newer)
      val afterCleanup = page(current, newer)
      val softDeleted = page(softDeletedNewer)
      for (blob in listOf(current, newer, softDeletedNewer)) {
        whenever(blob.createTimeOffsetDateTime)
          .thenReturn(cutoff.plusSeconds(1).atOffset(ZoneOffset.UTC))
      }
      whenever(old.createTimeOffsetDateTime).thenReturn(cutoff.atOffset(ZoneOffset.UTC))
      whenever(storage.get(activeId)).thenReturn(current)
      whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
        .thenReturn(current)
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(beforeCleanup, afterCleanup)
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
        .thenReturn(softDeleted)

      assertThat(versions.purgeRetiredOnly(active.uri, emptySet(), cutoff)).isEqualTo(0L)

      verify(storage).delete(old.blobId, Storage.BlobSourceOption.generationMatch(90L))
      verify(storage, never()).delete(newer.blobId, Storage.BlobSourceOption.generationMatch(10L))
      verify(storage, never())
        .delete(current.blobId, Storage.BlobSourceOption.generationMatch(active.generation))
    }

  @Test
  fun `raw cutoff stages only the old archives and does not wait for newer soft deletes`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val current = blob(active.generation)
      val old = blob(90L)
      val newer = blob(10L)
      val softDeletedNewer = blob(21L)
      val regular = page(current, old, newer)
      val softDeleted = page(softDeletedNewer)
      for (blob in listOf(current, newer, softDeletedNewer)) {
        whenever(blob.createTimeOffsetDateTime)
          .thenReturn(cutoff.plusSeconds(1).atOffset(ZoneOffset.UTC))
      }
      whenever(old.createTimeOffsetDateTime).thenReturn(cutoff.atOffset(ZoneOffset.UTC))
      whenever(storage.get(activeId)).thenReturn(current)
      whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
        .thenReturn(current)
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(regular)
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
        .thenReturn(softDeleted)

      val staged = mutableListOf<Long>()
      assertThat(
          versions.transformRetired(active.uri, null, emptySet(), cutoff = cutoff) {
            staged += it.generation
            true
          }
        )
        .isEqualTo(0L)

      assertThat(staged).containsExactly(old.generation)
      verify(storage).delete(old.blobId, Storage.BlobSourceOption.generationMatch(90L))
      verify(storage, never()).delete(newer.blobId, Storage.BlobSourceOption.generationMatch(10L))
    }

  @Test
  fun `a soft deleted original blocks archive rewrite without restoring it`() = runBlocking {
    val current = blob(active.generation)
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
      .thenReturn(current)
    val softDeleted = page(blob(94L))
    whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(softDeleted)

    assertThat(
        versions.transformRetired(active.uri, active.generation, emptySet()) {
          error("Soft-deleted inputs cannot be read")
        }
      )
      .isEqualTo(1L)
    verify(storage, never()).delete(any<BlobId>(), any<Storage.BlobSourceOption>())
    Unit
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
  fun `rank swap creates a new object and verifies the exact staged copy on retry`() = runBlocking {
    val staged = ScrubObjectVersion("gs://staging/verified", 81L)
    val stagedId = BlobId.of("staging", "verified", 81L)
    val replacementUri = "gs://bucket/edp/scrubbed-rank-new"
    val replacementId = BlobId.of("bucket", "edp/scrubbed-rank-new")
    val saved = blob(14L, name = replacementId.name)
    val original = blob(active.generation)
    val prepared = blob(81L)
    val copy: CopyWriter = mock()
    whenever(storage.get(activeId, Storage.BlobGetOption.generationMatch(active.generation)))
      .thenReturn(original)
    whenever(copy.result).thenReturn(saved)
    whenever(storage.copy(any<Storage.CopyRequest>())).thenReturn(copy)

    val expected = ScrubObjectVersion(replacementUri, 14L)
    assertThat(versions.publishRankReplacement(active, staged, replacementUri)).isEqualTo(expected)
    val requests = argumentCaptor<Storage.CopyRequest>()
    verify(storage).copy(requests.capture())
    assertThat(requests.firstValue.target.blobId).isEqualTo(replacementId)
    assertThat(requests.firstValue.targetOptions).contains(Storage.BlobTargetOption.doesNotExist())
    assertThat(requests.firstValue.source).isEqualTo(stagedId)
    assertThat(requests.firstValue.sourceOptions)
      .contains(Storage.BlobSourceOption.generationMatch(81L))

    whenever(storage.get(replacementId)).thenReturn(saved)
    whenever(storage.get(stagedId)).thenReturn(prepared)
    whenever(storage.get(replacementId, Storage.BlobGetOption.generationMatch(14L)))
      .thenReturn(saved)
    whenever(prepared.size).thenReturn(3L)
    whenever(saved.size).thenReturn(3L)
    val match = Storage.BlobSourceOption.generationMatch()
    val stagedFirstRead = reader(byteArrayOf(1, 2, 3))
    val stagedSecondRead = reader(byteArrayOf(1, 2, 3))
    val exactCopy = reader(byteArrayOf(1, 2, 3))
    val incorrectCopy = reader(byteArrayOf(1, 2, 4))
    val savedId = saved.blobId
    whenever(storage.reader(stagedId, match)).thenReturn(stagedFirstRead, stagedSecondRead)
    whenever(storage.reader(savedId, match)).thenReturn(exactCopy, incorrectCopy)

    assertThat(versions.reconcileRankReplacement(active, staged, replacementUri))
      .isEqualTo(expected)
    assertFailsWith<IllegalStateException> {
      versions.reconcileRankReplacement(active, staged, replacementUri)
    }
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

  @Test
  fun `staging cleanup deletes exact generations and rejects recoverable staging copies`() {
    val stagedPrefix = "edp/private-stage/"
    val prefixOption = Storage.BlobListOption.prefix(stagedPrefix)
    val live = blob(5L, stagedPrefix + "1/raw.parquet")
    val previous = blob(2L, stagedPrefix + "1/raw.parquet")
    val held = blob(3L, stagedPrefix + "1/rank", held = true)
    val all = page(live, previous, held)
    val retained = page(held)
    val softened = page(previous)
    val empty = page()
    whenever(storage.list(activeId.bucket, prefixOption, Storage.BlobListOption.versions(true)))
      .thenReturn(all, retained, empty)
    whenever(storage.list(activeId.bucket, prefixOption, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(empty, softened, empty)
    val staging = "gs://bucket/edp/private-stage"
    repeat(2) {
      val error =
        assertFailsWith<IllegalStateException> {
          runBlocking { versions.purgeStagedReplacements(staging, 1) }
        }
      assertThat(error)
        .hasMessageThat()
        .contains("staged impression replacements remain recoverable")
    }
    runBlocking { versions.purgeStagedReplacements(staging, 1) }
    verify(storage).delete(live.blobId, Storage.BlobSourceOption.generationMatch(5L))
    verify(storage).delete(previous.blobId, Storage.BlobSourceOption.generationMatch(2L))
    verify(storage, never()).delete(held.blobId, Storage.BlobSourceOption.generationMatch(3L))
  }

  @Test
  fun `delayed cleanup cannot delete the retry staging generations`() {
    val prefix = "edp/private-stage/deletion/"
    val old = blob(4L, prefix + "1/old.parquet")
    val next = blob(5L, prefix + "2/pending.parquet")
    val both = page(old, next)
    val onlyNext = page(next)
    val empty = page()
    val option = Storage.BlobListOption.prefix(prefix)
    whenever(storage.list(activeId.bucket, option, Storage.BlobListOption.versions(true)))
      .thenReturn(both, onlyNext, onlyNext, empty)
    whenever(storage.list(activeId.bucket, option, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(empty)
    val uri = "gs://bucket/" + prefix.trimEnd('/')

    runBlocking { versions.purgeStagedReplacements(uri, 1) }
    verify(storage).delete(old.blobId, Storage.BlobSourceOption.generationMatch(4L))
    verify(storage, never()).delete(next.blobId, Storage.BlobSourceOption.generationMatch(5L))

    runBlocking { versions.purgeStagedReplacements(uri, 2) }
    verify(storage).delete(next.blobId, Storage.BlobSourceOption.generationMatch(5L))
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
