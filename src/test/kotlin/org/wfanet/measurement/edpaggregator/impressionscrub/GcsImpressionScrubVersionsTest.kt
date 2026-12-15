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
import com.google.cloud.storage.CopyWriter
import com.google.cloud.storage.Storage
import com.google.common.truth.Truth.assertThat
import java.nio.ByteBuffer
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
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
  fun `copy compares both generations regardless of the bucket policy`() = runBlocking {
    val staged = ScrubObjectVersion("gs://staging/verified", 81L)
    val copy: CopyWriter = mock()
    val published = blob(generation = 15L)
    whenever(copy.result).thenReturn(published)
    whenever(storage.copy(any<Storage.CopyRequest>())).thenReturn(copy)

    assertThat(versions.publish(active, staged)).isEqualTo(active.copy(generation = 15L))

    verify(storage, never()).get(activeId.bucket)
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
  fun `staging cleanup deletes exact generations and rejects recoverable staging copies`() {
    val stagedPrefix = "edp/private-stage/"
    val prefixOption = Storage.BlobListOption.prefix(stagedPrefix)
    val live = blob(5L, stagedPrefix + "1/raw.parquet")
    val previous = blob(2L, stagedPrefix + "1/raw.parquet")
    val held = blob(3L, stagedPrefix + "1/rank", held = true)
    val all = page(live, previous, held)
    val retained = page(held)
    val empty = page()
    whenever(storage.list(activeId.bucket, prefixOption, Storage.BlobListOption.versions(true)))
      .thenReturn(all, retained, empty)
    val staging = "gs://bucket/edp/private-stage"
    val error =
      assertFailsWith<IllegalStateException> {
        runBlocking { versions.purgeStagedReplacements(staging, 1) }
      }
    assertThat(error).hasMessageThat().contains("staged impression replacements remain recoverable")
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
    val uri = "gs://bucket/" + prefix.trimEnd('/')

    runBlocking { versions.purgeStagedReplacements(uri, 1) }
    verify(storage).delete(old.blobId, Storage.BlobSourceOption.generationMatch(4L))
    verify(storage, never()).delete(next.blobId, Storage.BlobSourceOption.generationMatch(5L))

    runBlocking { versions.purgeStagedReplacements(uri, 2) }
    verify(storage).delete(next.blobId, Storage.BlobSourceOption.generationMatch(5L))
  }

  @Test
  fun `batched cleanup overlaps exact generation deletes and verifies the result`() =
    runBlocking<Unit> {
      val path = "edp/private-stage/batched/del-${"a".repeat(32)}-plan"
      val first = blob(5L, "$path/1/1/first.parquet")
      val peer = blob(6L, "$path/2/1/peer.parquet")
      val prefix = Storage.BlobListOption.prefix("$path/")
      val staged = page(first, peer)
      val empty = page()
      whenever(storage.list(activeId.bucket, prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(staged, empty)
      val deletes = CountDownLatch(2)
      whenever(storage.delete(any<BlobId>(), any<Storage.BlobSourceOption>())).thenAnswer {
        deletes.countDown()
        check(deletes.await(5, TimeUnit.SECONDS))
        true
      }

      versions.purgeBatchedStaging("gs://bucket/$path", maxFilesInParallel = 2)

      verify(storage).delete(first.blobId, Storage.BlobSourceOption.generationMatch(5L))
      verify(storage).delete(peer.blobId, Storage.BlobSourceOption.generationMatch(6L))
      verify(storage, times(2)).list(activeId.bucket, prefix, Storage.BlobListOption.versions(true))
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
