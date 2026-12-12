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

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import java.time.LocalDate
import java.util.Properties
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchReceipt

class ImpressionDeletionManifestsTest {
  @Test
  fun `writer registration retries a create race without losing the older attempt`() =
    runBlocking<Unit> {
      val storage: Storage = mock()
      val existing: Blob = mock()
      val builder: Blob.Builder = mock()
      val updated: Blob = mock()
      val key = "attempt-1/writers/0"
      val prefix = ObjectPrefix("private", "deletion-manifests/request")
      val id = BlobId.of(prefix.bucket, "${prefix.key}/$key")
      whenever(storage.get(id)).thenReturn(null, existing)
      whenever(
          storage.create(
            any<BlobInfo>(),
            any<ByteArray>(),
            eq(Storage.BlobTargetOption.doesNotExist()),
          )
        )
        .thenThrow(StorageException(412, "Another writer created the gate"))
      whenever(existing.metadata)
        .thenReturn(
          mapOf("latest-attempt" to "1", "outstanding-attempts" to "1", "closed" to "false")
        )
      whenever(existing.toBuilder()).thenReturn(builder)
      whenever(builder.setMetadata(any())).thenReturn(builder)
      whenever(builder.build()).thenReturn(updated)

      val objects = GcsImpressionDeletionManifestObjects(storage, prefix)
      val state =
        objects.updateStagingState(key) {
          it.copy(latestAttempt = 2, outstandingAttempts = it.outstandingAttempts + 2)
        }

      assertThat(state.outstandingAttempts).containsExactly(1, 2)
      val metadata = argumentCaptor<Map<String, String>>()
      verify(builder).setMetadata(metadata.capture())
      assertThat(metadata.firstValue)
        .containsExactly("latest-attempt", "2", "outstanding-attempts", "1,2", "closed", "false")
      verify(storage)
        .update(
          updated,
          Storage.BlobTargetOption.generationMatch(),
          Storage.BlobTargetOption.metagenerationMatch(),
        )
    }

  @Test
  fun `interrupted planning does not expose unfinished batches`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val config = configuration(lanes = 3)
      assertFailsWith<IllegalStateException> {
        manifests.seal(
          1,
          config,
          flow {
            emit(family(1))
            error("Storage listing interrupted")
          },
        )
      }
      assertThat(manifests.getPlan()).isNull()

      val plan = manifests.seal(2, config, flowOf(family(2), family(3)))
      assertThat(plan.attempt).isEqualTo(2)
      assertThat(plan.dispatch.maxConcurrentBatches).isEqualTo(3)
      assertThat(manifests.loadBatch(plan, 0).families)
        .containsExactly(family(2).withoutPlanningSizes())
      assertThat(manifests.loadBatch(plan, 1).families)
        .containsExactly(family(3).withoutPlanningSizes())
      val retry = manifests.seal(3, configuration(lanes = 4), emptyFlow())
      assertThat(retry).isEqualTo(plan)
      assertThat(manifests.baseline(plan).toList())
        .containsExactlyElementsIn(listOf(0, 1).flatMap { manifests.loadBatch(plan, it).families })
        .inOrder()
    }

  @Test
  fun `inventory retains an early batch index when a later batch fills first`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val early = family(1)
      val later = checkNotNull(early.eventDate).plusDays(1)
      val b = family(2).copy(eventDate = later)
      val c = family(3).copy(eventDate = later)
      val config =
        ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxFilesPerBatch = 2))

      val plan = manifests.seal(1, config, flowOf(early, b, c))

      assertThat(manifests.loadBatch(plan, 0).families)
        .containsExactly(early.withoutPlanningSizes())
      assertThat(manifests.loadBatch(plan, 1).families)
        .containsExactly(b.withoutPlanningSizes(), c.withoutPlanningSizes())
        .inOrder()
      assertThat(manifests.indexedBaseline(plan).toList())
        .containsExactly(
          ImpressionDeletionManifests.IndexedFamily(early.withoutPlanningSizes(), 0),
          ImpressionDeletionManifests.IndexedFamily(b.withoutPlanningSizes(), 1),
          ImpressionDeletionManifests.IndexedFamily(c.withoutPlanningSizes(), 1),
        )
        .inOrder()
    }

  @Test
  fun `empty receipts are durable and the last receipt in each lane proves completion`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val plan =
        manifests.seal(1, configuration(lanes = 2), flowOf(family(1), family(2), family(3)))
      val first = manifests.loadBatch(plan, 0)
      val second = manifests.loadBatch(plan, 1)
      val tail = manifests.loadBatch(plan, 2)
      assertThat(manifests.loadReceipt(plan, first)).isNull()
      assertFailsWith<IllegalStateException> { manifests.recordReceipt(plan, tail, emptyList()) }

      manifests.recordReceipt(plan, first, emptyList())
      assertThat(manifests.allStaged(plan)).isFalse()
      assertThat(manifests.loadReceipt(plan, first)).isEmpty()

      val replacement =
        StagedReplacement(
          ScrubObjectVersion(family(3).uri, 3),
          ScrubObjectVersion("gs://staging/verified.parquet", 10),
        )
      assertFailsWith<IllegalStateException> {
        manifests.recordReceipt(plan, tail, listOf(replacement, replacement))
      }
      manifests.recordReceipt(plan, tail, listOf(replacement))
      assertThat(manifests.recordReceipt(plan, tail, emptyList())).containsExactly(replacement)
      // The highest-index receipt is present, but the other lane is still unfinished.
      assertThat(manifests.allStaged(plan)).isFalse()

      manifests.recordReceipt(plan, second, emptyList())
      storage.readKeys.clear()
      assertThat(manifests.allStaged(plan)).isTrue()
      assertThat(storage.readKeys.filter { "/receipts/" in it })
        .containsExactly("attempt-1/receipts/1.pb", "attempt-1/receipts/2.pb")
    }

  @Test
  fun `staging checks predecessor presence but receipt creation validates it`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1), family(2)))
      val batch = manifests.loadBatch(plan, 1)
      storage.readKeys.clear()

      assertFailsWith<IllegalStateException> { manifests.assertPredecessorStaged(plan, 1) }

      // This object passes the metadata check but cannot prove that its batch completed.
      storage.create(
        "attempt-1/receipts/0.pb",
        ImpressionDeletionBatchReceipt.newBuilder().setIndex(7).build().toByteArray(),
      )
      manifests.assertPredecessorStaged(plan, 1)
      assertThat(storage.readKeys).isEmpty()

      assertFailsWith<IllegalStateException> { manifests.recordReceipt(plan, batch, emptyList()) }
      assertThat(manifests.loadReceipt(plan, batch)).isNull()
    }

  @Test
  fun `rejects a receipt for a batch that differs from the sealed inventory`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))
      val batch = manifests.loadBatch(plan, 0)
      val failure =
        assertFailsWith<IllegalStateException> {
          manifests.recordReceipt(plan, batch.copy(families = emptyList()), emptyList())
        }
      assertThat(failure).hasMessageThat().contains("does not match the sealed batch")
      assertThat(manifests.loadReceipt(plan, batch)).isNull()
      assertThat(manifests.allStaged(plan)).isFalse()
    }

  @Test
  fun `rejects a tail receipt for a different batch`() =
    runBlocking<Unit> {
      val storage = MemoryImpressionDeletionManifestObjects()
      val manifests = ImpressionDeletionManifests(storage)
      val plan = manifests.seal(1, configuration(lanes = 1), flowOf(family(1)))
      storage.create(
        "attempt-1/receipts/0.pb",
        ImpressionDeletionBatchReceipt.newBuilder().setIndex(7).build().toByteArray(),
      )
      assertFailsWith<IllegalStateException> { manifests.allStaged(plan) }
    }

  @Test
  fun `rejects a different generation at the same source URI as staging`() {
    val source = ScrubObjectVersion(family(1).uri, 1L)
    assertFailsWith<IllegalArgumentException> {
      StagedReplacement(source, source.copy(generation = 2L))
    }
  }

  @Test
  fun `byte limits apply before saving live and archived generations without sizes`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val first =
        family(1)
          .copy(archived = listOf(Generation(3, 40), Generation(4, 80, isSoftDeleted = true)))
      val second = family(2)
      val config =
        ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxBytesPerBatch = 200))

      val plan = manifests.seal(1, config, flowOf(first, second))

      assertThat(plan.dispatch.batchCount).isEqualTo(2)
      assertThat(manifests.loadBatch(plan, 0).families)
        .containsExactly(first.withoutPlanningSizes())
      assertThat(manifests.loadBatch(plan, 1).families)
        .containsExactly(second.withoutPlanningSizes())
    }

  @Test
  fun `reads deployment limits for files bytes and workers`() {
    val properties =
      Properties().apply {
        setProperty("max-files-per-batch", "2")
        setProperty("max-bytes-per-batch", "100")
        setProperty("max-concurrent-batches", "5")
      }
    assertThat(ImpressionDeletionBatchConfiguration.fromProperties(properties))
      .isEqualTo(ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(2, 100), 5))
    properties.setProperty("max-concurrent-batches", "0")
    assertFailsWith<IllegalArgumentException> {
      ImpressionDeletionBatchConfiguration.fromProperties(properties)
    }
  }

  private companion object {
    fun family(index: Long) =
      ImpressionScrubFileFamily(
        "gs://fixture/raw/$index.parquet",
        LocalDate.of(2026, 12, 2),
        Generation(index, 100),
        emptyList(),
      )

    fun ImpressionScrubFileFamily.withoutPlanningSizes() =
      copy(
        live = live?.copy(sizeBytes = null),
        archived = archived.map { it.copy(sizeBytes = null) },
      )

    fun configuration(lanes: Int) =
      ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxFilesPerBatch = 1), lanes)
  }
}
