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

import com.google.common.truth.Truth.assertThat
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.config.edpaggregator.toleranceBand as configToleranceBand
import org.wfanet.measurement.config.edpaggregator.toleranceConfig
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt.ImpressionValidationParamsKt.toleranceBand
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParamsKt.impressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.validation.ToleranceEvaluator
import org.wfanet.measurement.integration.testing.ImpressionValidationCases.Verdict

@RunWith(JUnit4::class)
class ImpressionValidationCasesTest {
  @Test
  fun `fulfilledCounts returns counts that the bands rate as each verdict`() {
    for (expected in listOf(5_000L, 4_321L, 50_000L, 123_457L, 10_000_000L)) {
      val counts = ImpressionValidationCases.fulfilledCounts(expected, PARAMS)

      assertThat(counts.mapValues { (_, count) -> verdict(expected, count, PARAMS) })
        .containsExactly(
          Verdict.PASS,
          Verdict.PASS,
          Verdict.WARNING,
          Verdict.WARNING,
          Verdict.FAIL,
          Verdict.FAIL,
        )
    }
  }

  @Test
  fun `fulfilledCounts uses the minimum absolute deviation when it exceeds the fraction`() {
    // 2% and 10% of 1,000 are 20 and 100, below the 100 and 300 minimums.
    val params =
      PARAMS.copy {
        failure = toleranceBand {
          thresholdFraction = 0.1
          minimumAbsoluteDeviation = 300
        }
      }

    val counts = ImpressionValidationCases.fulfilledCounts(1_000L, params)

    assertThat(counts)
      .containsExactly(Verdict.PASS, 1_000L, Verdict.WARNING, 800L, Verdict.FAIL, 399L)
  }

  @Test
  fun `fulfilledCounts keeps the fraction exact for decimal thresholds`() {
    // 0.29 * 100 is 28.999999999999996 in binary floating point, which floors to 28.
    val params = impressionValidationParams {
      warning = toleranceBand { thresholdFraction = 0.29 }
      failure = toleranceBand { thresholdFraction = 0.35 }
      minimumImpressionCount = 0
    }

    val counts = ImpressionValidationCases.fulfilledCounts(100L, params)

    assertThat(counts).containsExactly(Verdict.PASS, 100L, Verdict.WARNING, 68L, Verdict.FAIL, 29L)
  }

  @Test
  fun `fulfilledCounts throws when the expected count is below the minimum impression count`() {
    assertFailsWith<IllegalArgumentException> {
      ImpressionValidationCases.fulfilledCounts(999L, PARAMS)
    }
  }

  @Test
  fun `fulfilledCounts throws when the bands leave no warning deviation`() {
    val params = PARAMS.copy { failure = warning }

    assertFailsWith<IllegalArgumentException> {
      ImpressionValidationCases.fulfilledCounts(50_000L, params)
    }
  }

  @Test
  fun `fulfilledCounts returns a FAIL count above expected when the failure limit is half of it`() {
    val params =
      PARAMS.copy {
        failure = toleranceBand {
          thresholdFraction = 0.5
          minimumAbsoluteDeviation = 100
        }
      }

    val counts = ImpressionValidationCases.fulfilledCounts(1_000L, params)

    assertThat(counts)
      .containsExactly(Verdict.PASS, 1_000L, Verdict.WARNING, 700L, Verdict.FAIL, 2_001L)
    assertThat(verdict(1_000L, counts.getValue(Verdict.FAIL), params)).isEqualTo(Verdict.FAIL)
  }

  @Test
  fun `fulfilledCounts throws when the expected count is zero`() {
    val params = PARAMS.copy { minimumImpressionCount = 0 }

    assertFailsWith<IllegalArgumentException> {
      ImpressionValidationCases.fulfilledCounts(0L, params)
    }
  }

  @Test
  fun `fulfilledCounts throws when the FAIL count overflows`() {
    val params = impressionValidationParams {
      warning = toleranceBand { thresholdFraction = 0.5 }
      failure = toleranceBand { thresholdFraction = 1.0 }
      minimumImpressionCount = 0
    }

    assertFailsWith<ArithmeticException> {
      ImpressionValidationCases.fulfilledCounts(Long.MAX_VALUE / 2 + 1, params)
    }
  }

  @Test
  fun `fulfilledCounts throws without a warning band`() {
    val params = PARAMS.copy { clearWarning() }

    assertFailsWith<IllegalArgumentException> {
      ImpressionValidationCases.fulfilledCounts(50_000L, params)
    }
  }

  @Test
  fun `fulfilledCounts throws without a failure band`() {
    val params = PARAMS.copy { clearFailure() }

    assertFailsWith<IllegalArgumentException> {
      ImpressionValidationCases.fulfilledCounts(50_000L, params)
    }
  }

  /**
   * Rates [fulfilled] with the evaluator Results Fulfiller uses, converting [params] as it does.
   */
  private fun verdict(
    expected: Long,
    fulfilled: Long,
    params: ImpressionValidationParams,
  ): Verdict {
    val config = toleranceConfig {
      warning = params.warning.toConfigBand()
      failure = params.failure.toConfigBand()
    }
    return Verdict.valueOf(ToleranceEvaluator.evaluate(fulfilled, expected, config).verdict.name)
  }

  private fun ImpressionValidationParams.ToleranceBand.toConfigBand() = configToleranceBand {
    thresholdFraction = this@toConfigBand.thresholdFraction
    minimumAbsoluteDeviation = this@toConfigBand.minimumAbsoluteDeviation
  }

  companion object {
    private val PARAMS = impressionValidationParams {
      endpointUri = "https://example.com/query"
      warning = toleranceBand {
        thresholdFraction = 0.02
        minimumAbsoluteDeviation = 100
      }
      failure = toleranceBand {
        thresholdFraction = 0.1
        minimumAbsoluteDeviation = 100
      }
    }
  }
}
