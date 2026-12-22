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
import com.google.common.truth.Truth.assertWithMessage
import com.google.privacy.differentialprivacy.GaussianNoise
import java.util.SplittableRandom
import java.util.logging.Logger
import kotlin.math.roundToLong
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
    assertThat(1900L in bounds.reach).isTrue()
    assertThat(accepts(1900, DUPLICATE_DAY_COUNTS)).isFalse()
  }

  @Test
  fun `missing publisher fails even though the remaining publisher reaches the same people`() {
    assertThat(1889L in bounds.reach).isTrue()
    assertThat(accepts(1889, MISSING_PUBLISHER_COUNTS)).isFalse()
  }

  @Test
  fun `independent replay stays within the false failure budget and catches regressions`() {
    val healthyRejections = replayRejections(CLEAN_COUNTS)
    val duplicateDayRejections = replayRejections(DUPLICATE_DAY_COUNTS)
    val missingPublisherRejections = replayRejections(MISSING_PUBLISHER_COUNTS)
    logger.info(
      "Rejected out of $REPLAY_DRAWS per scenario: healthy=$healthyRejections, " +
        "duplicate day=$duplicateDayRejections, missing publisher=$missingPublisherRejections"
    )

    assertWithMessage("Healthy false failures must be below 0.1% across the whole result")
      .that(healthyRejections)
      .isLessThan(REPLAY_DRAWS / 1000)
    assertWithMessage("The duplicate day should be detected in at least 99% of draws")
      .that(duplicateDayRejections)
      .isAtLeast(REPLAY_DRAWS * 99 / 100)
    assertWithMessage("The missing publisher should be detected in at least 99% of draws")
      .that(missingPublisherRejections)
      .isAtLeast(REPLAY_DRAWS * 99 / 100)
  }

  private fun replayRejections(rawCounts: LongArray): Int {
    // Use a different generator and seed from the one used to calibrate the bands.
    val random = SplittableRandom(REPLAY_SEED)
    val sigma = GaussianNoise.getSigma(1.0, EPSILON, DELTA)
    val rawReach = rawCounts.sum()
    val counts = LongArray(rawCounts.size)
    var rejected = 0
    repeat(REPLAY_DRAWS) {
      val reach = (rawReach + (sigma * random.nextGaussian()).roundToLong()).coerceAtLeast(0)
      for (bucket in counts.indices) {
        counts[bucket] =
          (rawCounts[bucket] + (sigma * random.nextGaussian()).roundToLong()).coerceAtLeast(0)
      }
      if (!accepts(reach, counts)) rejected++
    }
    return rejected
  }

  private fun accepts(reach: Long, counts: LongArray): Boolean {
    val total = counts.sum().coerceAtLeast(1).toDouble()
    return reach in bounds.reach &&
      counts.indices.all { counts[it] / total in bounds.frequencies[it] }
  }

  companion object {
    private val logger = Logger.getLogger(GaussianReachAndFrequencyBoundsTest::class.java.name)

    private const val EPSILON = 0.1
    private const val DELTA = 1e-6
    private const val REPLAY_DRAWS = 1_000_000
    private const val REPLAY_SEED = 217502L

    // Both publishers have the same impressions, so the clean fixture has only even buckets.
    private val CLEAN_COUNTS = longArrayOf(0, 944, 0, 883, 0, 40, 0, 21, 0, 1)
    private val DUPLICATE_DAY_COUNTS = longArrayOf(4, 812, 124, 622, 202, 68, 24, 0, 26, 0)
    private val MISSING_PUBLISHER_COUNTS = longArrayOf(944, 883, 40, 21, 1, 0, 0, 0, 0, 0)

    private val bounds by lazy {
      GaussianReachAndFrequencyBounds.fromExpectedCounts(
        CLEAN_COUNTS,
        reachEpsilon = EPSILON,
        reachDelta = DELTA,
        frequencyEpsilon = EPSILON,
        frequencyDelta = DELTA,
      )
    }
  }
}
