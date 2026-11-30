// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.integration.testing

import com.google.common.truth.Truth.assertThat
import org.junit.Test

class GaussianReachAndFrequencyBoundsTest {
  @Test
  fun `healthy release can contain counts in empty buckets`() {
    // A Gaussian release can gain mass in empty buckets when negative counts are clipped.
    val release = longArrayOf(14, 953, 16, 870, 25, 40, 9, 31, 0, 2)
    assertThat(accepts(1912, release)).isTrue()
  }

  @Test
  fun `duplicate fixture day like the head nightly fails even if reach is correct`() {
    val release = longArrayOf(4, 812, 124, 622, 202, 68, 24, 0, 26, 0)
    assertThat(1900L in bounds.reach).isTrue()
    assertThat(accepts(1900, release)).isFalse()
  }

  @Test
  fun `missing publisher fails even though the remaining publisher reaches the same people`() {
    val release = longArrayOf(944, 883, 40, 21, 1, 0, 0, 0, 0, 0)
    assertThat(1889L in bounds.reach).isTrue()
    assertThat(accepts(1889, release)).isFalse()
  }

  private fun accepts(reach: Long, counts: LongArray): Boolean {
    val total = counts.sum().toDouble()
    return reach in bounds.reach &&
      counts.indices.all { counts[it] / total in bounds.frequencies[it] }
  }

  companion object {
    private val bounds by lazy {
      // The fixture has the same impressions for each publisher, so only even buckets have counts.
      GaussianReachAndFrequencyBounds.fromExpectedCounts(
        longArrayOf(0, 944, 0, 883, 0, 40, 0, 21, 0, 1),
        reachEpsilon = 0.1,
        reachDelta = 1e-6,
        frequencyEpsilon = 0.1,
        frequencyDelta = 1e-6,
      )
    }
  }
}
