/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.testing

import java.math.BigDecimal
import java.math.RoundingMode
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ResultsFulfillerParamsValidator
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams

/**
 * Fulfilled impression counts that impression validation rates PASS, WARNING and FAIL against the
 * `DataProvider`'s own count.
 *
 * A band triggers only when the deviation is strictly greater than both its threshold fraction of
 * the `DataProvider`'s count and its minimum absolute deviation, so a deviation triggers it exactly
 * when it exceeds the larger of the two.
 */
object ImpressionValidationCases {
  enum class Verdict {
    PASS,
    WARNING,
    FAIL,
  }

  /**
   * Returns a fulfilled count for each verdict, given the `DataProvider`'s [expected] count.
   *
   * The WARNING count deviates by the midpoint of the warning band and the FAIL count by twice the
   * failure limit, so neither sits on a boundary. Counts are below [expected] where possible, which
   * keeps the impressions to write small.
   */
  fun fulfilledCounts(expected: Long, params: ImpressionValidationParams): Map<Verdict, Long> {
    require(params.hasWarning() && params.hasFailure()) {
      "Impression validation needs both a warning and a failure band"
    }
    // Impression validation skips a DataProvider count of zero.
    require(expected > 0) { "The expected count must be positive" }
    val minimumImpressionCount =
      if (params.hasMinimumImpressionCount()) params.minimumImpressionCount
      else ResultsFulfillerParamsValidator.DEFAULT_MINIMUM_IMPRESSION_COUNT
    require(expected >= minimumImpressionCount) {
      "The expected count is below the minimum impression count, so validation would be skipped"
    }
    val warningLimit = limit(expected, params.warning)
    val failureLimit = limit(expected, params.failure)
    val lowestWarning = warningLimit + 1
    require(lowestWarning <= failureLimit) {
      "The warning and failure bands leave no WARNING deviation for the expected count"
    }
    val warningDeviation = (lowestWarning + failureLimit) / 2
    val failureDeviation = Math.addExact(Math.multiplyExact(failureLimit, 2L), 1L)
    return mapOf(
      Verdict.PASS to expected,
      Verdict.WARNING to deviate(expected, warningDeviation),
      Verdict.FAIL to deviate(expected, failureDeviation),
    )
  }

  /** Largest deviation that does not trigger [band], i.e. floor(max(fraction * expected, min)). */
  private fun limit(expected: Long, band: ImpressionValidationParams.ToleranceBand): Long {
    // BigDecimal avoids a binary rounding error that would put the limit one impression low.
    val fractional =
      BigDecimal(band.thresholdFraction.toString())
        .multiply(BigDecimal.valueOf(expected))
        .setScale(0, RoundingMode.FLOOR)
        .longValueExact()
    return maxOf(fractional, band.minimumAbsoluteDeviation)
  }

  private fun deviate(expected: Long, deviation: Long): Long =
    if (deviation < expected) expected - deviation else Math.addExact(expected, deviation)
}
