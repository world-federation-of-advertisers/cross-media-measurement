/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.duchy.mill.trustee.v2

/**
 * Scales the impressions of a query's cells so that they add up to the impressions its summands'
 * `DataProvider`s reported.
 *
 * A base vector saturates each VID's count at [QueryEvaluator.MAX_HISTOGRAM_FREQUENCY], and a
 * cell's impressions are counted at a clip, so a query's cells undercount what was reported. A cell
 * counted at clip `c` is scaled by the ratio of the reported total to the whole population's
 * impressions at the same clip.
 */
fun interface ImpressionReconciler {
  /** Returns the factor the impressions of [cell], counted at [clip], are scaled by. */
  fun ratio(cell: QueryEvaluator.Cell, clip: Int?): Double

  companion object {
    /** Leaves every cell's impressions unscaled. */
    val UNSCALED = ImpressionReconciler { _, _ -> 1.0 }

    /**
     * Returns the reconciler of a query whose summands reported [reportedTotal] impressions in all.
     *
     * @param noise the noise of the multimeasurement, which noises the population impressions
     * @param reportedTotal the summands' reported impressions, or `null` if none reported any, in
     *   which case the cells are unscaled
     * @param populationHistogram the query's histogram from [QueryEvaluator.populationHistograms]
     */
    fun of(
      noise: CellNoise,
      reportedTotal: Long?,
      populationHistogram: LongArray,
    ): ImpressionReconciler =
      if (reportedTotal == null) {
        UNSCALED
      } else {
        ImpressionReconciler { cell, clip ->
          var clipped = 0L
          for ((index, count) in populationHistogram.withIndex()) {
            val frequency = index + 1
            clipped += (if (clip == null) frequency else minOf(frequency, clip)) * count
          }
          val noisedClipped: Long = noise.populationImpressions(cell, clipped, clip)
          if (noisedClipped > 0L) reportedTotal.toDouble() / noisedClipped else 1.0
        }
      }
  }
}
