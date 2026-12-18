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

import com.google.privacy.differentialprivacy.GaussianNoise
import java.util.Random
import kotlin.math.roundToLong

/** Acceptance bands for a full-sample TrusTEE result with Gaussian noise and no suppression. */
class GaussianReachAndFrequencyBounds
private constructor(val reach: LongRange, val frequencies: List<ClosedFloatingPointRange<Double>>) {
  companion object {
    private const val CALIBRATION_DRAWS = 440_000
    // Budget 0.05% across reach and the entire histogram, with headroom for the finite calibration.
    private const val CALIBRATION_FALSE_FAILURE_RATE = 0.0005

    fun fromExpectedCounts(
      counts: LongArray,
      reachEpsilon: Double,
      reachDelta: Double,
      frequencyEpsilon: Double,
      frequencyDelta: Double,
    ): GaussianReachAndFrequencyBounds {
      val expectedReach = counts.sum()
      require(expectedReach > 0 && counts.all { it >= 0 })
      val reachSigma = GaussianNoise.getSigma(1.0, reachEpsilon, reachDelta)
      val frequencySigma = GaussianNoise.getSigma(1.0, frequencyEpsilon, frequencyDelta)
      val reachSamples = LongArray(CALIBRATION_DRAWS)
      val frequencySamples = List(counts.size) { DoubleArray(CALIBRATION_DRAWS) }
      val noisedCounts = LongArray(counts.size)
      // The seed makes the reference bands reproducible; the live measurement draws its own noise.
      val random = Random(0)
      for (draw in reachSamples.indices) {
        reachSamples[draw] =
          (expectedReach + (random.nextGaussian() * reachSigma).roundToLong()).coerceAtLeast(0)
        for (bucket in counts.indices) {
          noisedCounts[bucket] =
            (counts[bucket] + (random.nextGaussian() * frequencySigma).roundToLong()).coerceAtLeast(
              0
            )
        }
        val denominator = noisedCounts.sum().coerceAtLeast(1).toDouble()
        for (bucket in counts.indices) {
          frequencySamples[bucket][draw] = noisedCounts[bucket] / denominator
        }
      }

      // Split the budget across both tails of every assertion, regardless of bucket correlation.
      val tailRank =
        (CALIBRATION_DRAWS * CALIBRATION_FALSE_FAILURE_RATE / (2 * (1 + counts.size))).toInt()
      require(tailRank > 0)
      val lower = tailRank - 1
      val upper = CALIBRATION_DRAWS - tailRank
      reachSamples.sort()
      return GaussianReachAndFrequencyBounds(
        reach = reachSamples[lower]..reachSamples[upper],
        frequencies =
          frequencySamples.map {
            it.sort()
            it[lower]..it[upper]
          },
      )
    }
  }
}
