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
import java.time.LocalDate
import java.util.Properties
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation

class ImpressionDeletionManifestsTest {
  @Test
  fun `interrupted planning does not expose unfinished batches`() =
    runBlocking<Unit> {
      val storage = MemoryObjects()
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
      assertThat(manifests.loadBatch(plan, 0).families).containsExactly(family(2))
      assertThat(manifests.loadBatch(plan, 1).families).containsExactly(family(3))
      assertThat(manifests.baseline(plan).toList()).containsExactly(family(2), family(3)).inOrder()
      val retry = manifests.seal(3, configuration(lanes = 4), emptyFlow())
      assertThat(retry).isEqualTo(plan)
    }

  @Test
  fun `inventory retains an early batch index when a later batch fills first`() =
    runBlocking<Unit> {
      val manifests = ImpressionDeletionManifests(MemoryObjects())
      val a = family(1)
      val b = family(2).copy(eventDate = a.eventDate!!.plusDays(1))
      val c = family(3).copy(eventDate = b.eventDate)
      val plan =
        manifests.seal(
          1,
          ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxFilesPerBatch = 2)),
          flowOf(a, b, c),
        )

      assertThat(manifests.loadBatch(plan, 0).families).containsExactly(a)
      assertThat(manifests.loadBatch(plan, 1).families).containsExactly(b, c).inOrder()
      assertThat(manifests.indexedBaseline(plan).toList().map { it.family to it.batchIndex })
        .containsExactly(a to 0, b to 1, c to 1)
        .inOrder()
    }

  @Test
  fun `empty receipts are durable and the last receipt in each lane proves completion`() =
    runBlocking<Unit> {
      val storage = MemoryObjects()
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
      storage.expectNoPayloadReads = true
      manifests.recordReceipt(plan, tail, listOf(replacement))
      assertThat(manifests.recordReceipt(plan, tail, emptyList())).containsExactly(replacement)
      // The highest-index receipt is present, but the other lane is still unfinished.
      assertThat(manifests.allStaged(plan)).isFalse()

      manifests.recordReceipt(plan, second, emptyList())
      assertThat(manifests.allStaged(plan)).isTrue()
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

  private class MemoryObjects : ImpressionDeletionManifests.Objects {
    private val objects = mutableMapOf<String, ByteArray>()

    var expectNoPayloadReads = false

    override suspend fun read(key: String): ByteArray? {
      check(!expectNoPayloadReads) { "Unexpected payload read for $key" }
      return objects[key]
    }

    override suspend fun exists(key: String): Boolean = key in objects

    override suspend fun create(key: String, value: ByteArray): ByteArray =
      objects.getOrPut(key) { value }
  }

  private companion object {
    fun family(index: Long) =
      ImpressionScrubFileFamily(
        "gs://fixture/raw/$index.parquet",
        LocalDate.of(2026, 12, 2),
        Generation(index, 100),
        emptyList(),
      )

    fun configuration(lanes: Int) =
      ImpressionDeletionBatchConfiguration(ImpressionScrubBatchLimits(maxFilesPerBatch = 1), lanes)
  }
}
