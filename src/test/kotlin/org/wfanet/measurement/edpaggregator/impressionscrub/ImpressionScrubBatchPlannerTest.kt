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
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test

class ImpressionScrubBatchPlannerTest {
  @Test
  fun `keeps exact generations together without splitting on impression dates`() =
    runBlocking<Unit> {
      val a = family("a", FIRST_DATE)
      val b = family("b", SECOND_DATE)
      val c = family("c", FIRST_DATE)
      val d = family("d", SECOND_DATE)
      val retired = family("retired", null)
      val planner = ImpressionScrubBatchPlanner(ImpressionScrubBatchLimits(maxFilesPerBatch = 2))

      val batches = planner.plan(listOf(a, b, c, d, retired).asFlow()).toList()

      assertThat(batches)
        .containsExactly(
          ImpressionScrubBatch(0, listOf(a, b)),
          ImpressionScrubBatch(1, listOf(c, d)),
          ImpressionScrubBatch(2, listOf(retired)),
        )
        .inOrder()
    }

  @Test
  fun `repeating more than 32 dates still fills batches and assigns each family once`() =
    runBlocking<Unit> {
      val families =
        List(1200) { index ->
          family(index.toString().padStart(4, '0'), FIRST_DATE.plusDays((index % 33).toLong()))
        }
      val assignments = mutableListOf<Pair<ImpressionScrubFileFamily, Long>>()
      val planner = ImpressionScrubBatchPlanner(ImpressionScrubBatchLimits())

      val batches =
        planner.plan(families.asFlow()) { family, index -> assignments += family to index }.toList()

      assertThat(batches.map { it.families.size }).containsExactly(500, 500, 200).inOrder()
      assertThat(batches.flatMap { it.families }).containsExactlyElementsIn(families).inOrder()
      assertThat(assignments)
        .containsExactlyElementsIn(
          batches.flatMap { batch -> batch.families.map { it to batch.index } }
        )
        .inOrder()
    }

  @Test
  fun `counts archived sizes and isolates a family over the byte budget`() =
    runBlocking<Unit> {
      val a = family("a", FIRST_DATE, 4)
      val b = family("b", FIRST_DATE, 3)
      val oversized = family("large", FIRST_DATE, 15)
      val c = family("c", FIRST_DATE, 3)
      val planner = ImpressionScrubBatchPlanner(ImpressionScrubBatchLimits(maxBytesPerBatch = 10))

      val batches = planner.plan(listOf(a, b, oversized, c).asFlow()).toList()

      assertThat(batches.map { it.families })
        .containsExactly(listOf(a), listOf(b), listOf(oversized), listOf(c))
        .inOrder()
    }

  @Test
  fun `retains archive metadata but only budgets the generations staging can read`() =
    runBlocking<Unit> {
      val a = family("a", FIRST_DATE, 2)
      val largeArchive = ImpressionScrubFileFamily.Generation(3, 30)
      val b = family("b", FIRST_DATE, 1).copy(archived = listOf(largeArchive))
      val softDeleted = largeArchive.copy(isSoftDeleted = true)
      val c = family("c", FIRST_DATE, 1).copy(archived = listOf(softDeleted))
      val limits = ImpressionScrubBatchLimits(maxBytesPerBatch = 5)

      assertThat(
          ImpressionScrubBatchPlanner(limits, keepArchives = false)
            .plan(listOf(a, b, c).asFlow())
            .toList()
            .map { it.families }
        )
        .containsExactly(listOf(a, b, c))
      assertThat(
          ImpressionScrubBatchPlanner(limits).plan(listOf(a, c).asFlow()).toList().map {
            it.families
          }
        )
        .containsExactly(listOf(a, c))
    }

  @Test
  fun `flushes the oldest date when the open batch limit is reached`() =
    runBlocking<Unit> {
      val families = (0L..32L).map { family("file-$it", FIRST_DATE.plusDays(it)) }
      val repeated = family("another-first-date-file", FIRST_DATE)
      val planner = ImpressionScrubBatchPlanner(ImpressionScrubBatchLimits())

      val batches = planner.plan((families + repeated).asFlow()).toList()

      assertThat(batches.map { it.families })
        .containsExactlyElementsIn((families + repeated).map { listOf(it) })
        .inOrder()
    }

  @Test
  fun `uses the configured budgets and rejects invalid settings`() {
    val properties =
      Properties().apply {
        setProperty("max-files-per-batch", "1000")
        setProperty("max-bytes-per-batch", "85899345920")
      }

    assertThat(ImpressionScrubBatchLimits.fromProperties(properties))
      .isEqualTo(ImpressionScrubBatchLimits(1000, 80L * 1024 * 1024 * 1024))
    assertThat(ImpressionScrubBatchLimits.fromProperties(Properties()))
      .isEqualTo(ImpressionScrubBatchLimits(500, 64L * 1024 * 1024 * 1024))

    properties.setProperty("max-files-per-batch", "0")
    assertFailsWith<IllegalArgumentException> {
      ImpressionScrubBatchLimits.fromProperties(properties)
    }
  }

  private companion object {
    private val FIRST_DATE = LocalDate.of(2026, 1, 1)
    private val SECOND_DATE = FIRST_DATE.plusDays(1)

    fun family(key: String, date: LocalDate?, bytes: Long = 2): ImpressionScrubFileFamily =
      ImpressionScrubFileFamily(
        "gs://impressions/raw/$key.parquet",
        date,
        if (date == null) null else ImpressionScrubFileFamily.Generation(5, bytes),
        listOf(ImpressionScrubFileFamily.Generation(2, bytes)),
      )
  }
}
