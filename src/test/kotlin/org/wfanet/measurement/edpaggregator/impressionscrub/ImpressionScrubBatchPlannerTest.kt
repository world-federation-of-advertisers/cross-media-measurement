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
import java.util.Properties
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test

class ImpressionScrubBatchPlannerTest {
  @Test
  fun `caps the number of files without skipping any exact generations`() =
    runBlocking<Unit> {
      // Many registered generations may reuse the same object name.
      val files = (1L..1200L).map { registeredFile("a", it) }
      val batches =
        ImpressionScrubBatchPlanner(ImpressionScrubBatchLimits()).plan(files.asFlow()).toList()
      assertThat(batches.map { it.files.size }).containsExactly(500, 500, 200).inOrder()
      assertThat(batches.flatMap { it.files })
        .containsExactlyElementsIn(files.map { it.version })
        .inOrder()
    }

  @Test
  fun `uses registered sizes and isolates an oversized file`() =
    runBlocking<Unit> {
      val a = registeredFile("a", 1, 4)
      val b = registeredFile("b", 2, 3)
      val oversized = registeredFile("large", 3, 15)
      val c = registeredFile("c", 4, 3)
      val batches =
        ImpressionScrubBatchPlanner(ImpressionScrubBatchLimits(maxBytesPerBatch = 10))
          .plan(listOf(a, b, oversized, c).asFlow())
          .toList()
      assertThat(batches.map { it.files })
        .containsExactly(listOf(a.version, b.version), listOf(oversized.version), listOf(c.version))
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

  private fun registeredFile(key: String, generation: Long, sizeBytes: Long = 1) =
    RegisteredImpressionFile(
      ScrubObjectVersion("gs://fixture/raw/$key.parquet", generation),
      sizeBytes,
    )
}
