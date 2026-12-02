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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.common.truth.Truth.assertThat
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.TrusTeeV2Config.ImpressionCountMode

@RunWith(JUnit4::class)
class TrusTeeV2ImpressionCountTest {

  @Test
  fun `the unnoised mode reports every impression at both thresholds`() {
    val details =
      assertNotNull(
        buildDetails(
          ImpressionCountMode.UNNOISED,
          ResultMinimumThresholds(minUsers = 4, minImpressions = 213),
        )
      )

    // Every impression, including the ones past the cell's own ceiling of 127.
    assertThat(details.impression.value).isEqualTo(213L)
    assertThat(details.impression.noiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
    assertThat(details.impression.hasDeterministicCount()).isTrue()
    assertThat(details.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(0)
  }

  @Test
  fun `a noised count at the pre-noise threshold is reported with its clip`() {
    val thresholds = ResultMinimumThresholds(minUsers = 4, minImpressions = 10)
    val details =
      assertNotNull(buildDetails(ImpressionCountMode.NOISED, thresholds, maxFrequencyPerUser = 3))

    assertThat(details.impression.noiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
    // Clipped sum of 3 + 1 + 3 + 3 = 10, plus a seeded draw of -5 at sensitivity 3. Pins the whole
    // chain: the clip, the seed encoding and the sampler. An unnoised count would read 10.
    assertThat(details.impression.value).isEqualTo(5L)
    // The clip is the sensitivity the TEE needs to reason about the value it was given.
    assertThat(details.impression.deterministicCount.customMaximumFrequencyPerUser).isEqualTo(3)
    assertThat(details.impression.hasCustomDirectMethodology()).isFalse()
    // The draw is seeded from the vector, so the same population repeats the same count.
    assertThat(buildDetails(ImpressionCountMode.NOISED, thresholds, maxFrequencyPerUser = 3))
      .isEqualTo(details)
  }

  @Test
  fun `a fixed clip omits a total below the pre-noise impression threshold`() {
    // The same vector has 213 uncapped impressions but only 10 under the configured clip.
    assertThat(
        buildDetails(
          ImpressionCountMode.NOISED,
          ResultMinimumThresholds(minUsers = 4, minImpressions = 11),
          maxFrequencyPerUser = 3,
        )
      )
      .isNull()
  }

  @Test
  fun `an unset clip is chosen from the data and reported as a variance`() {
    val thresholds = ResultMinimumThresholds(minUsers = 1, minImpressions = 1)
    val details = assertNotNull(buildDetails(ImpressionCountMode.NOISED, thresholds))

    assertThat(details.impression.noiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
    // The clip came from the data, so the variance travels instead of the clip.
    assertThat(details.impression.customDirectMethodology.variance.scalar).isGreaterThan(0.0)
    assertThat(details.impression.hasDeterministicCount()).isFalse()
    assertThat(buildDetails(ImpressionCountMode.NOISED, thresholds)).isEqualTo(details)
  }

  @Test
  fun `a dynamic clip omits a total below the impression threshold`() {
    // The methodology sees at most 140 impressions across the saturated vector.
    assertThat(
        buildDetails(
          ImpressionCountMode.NOISED,
          ResultMinimumThresholds(minUsers = 4, minImpressions = 141),
        )
      )
      .isNull()
  }

  @Test
  fun `an unnoised total is sent without thresholds`() {
    val details = assertNotNull(buildDetails(ImpressionCountMode.UNNOISED, thresholds = null))

    assertThat(details.hasImpression()).isTrue()
    assertThat(details.impression.value).isEqualTo(213L)
  }

  @Test
  fun `a dynamically clipped total is sent without thresholds`() {
    val details = assertNotNull(buildDetails(ImpressionCountMode.NOISED, thresholds = null))

    assertThat(details.hasImpression()).isTrue()
    assertThat(details.impression.hasCustomDirectMethodology()).isTrue()
  }

  @Test
  fun `a clip is read only under the noised mode`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        TrusTeeV2ImpressionCount.validateConfig(
          ImpressionCountMode.UNNOISED,
          maxFrequencyPerUser = 3,
        )
      }

    assertThat(exception).hasMessageThat().contains("read only under NOISED")
  }

  @Test
  fun `a zero clip is refused rather than read as unset`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        TrusTeeV2ImpressionCount.validateConfig(ImpressionCountMode.NOISED, maxFrequencyPerUser = 0)
      }

    assertThat(exception).hasMessageThat().contains("must be in 1..127")
  }

  @Test
  fun `a clip beyond what a cell holds is refused`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        TrusTeeV2ImpressionCount.validateConfig(
          ImpressionCountMode.NOISED,
          maxFrequencyPerUser = 128,
        )
      }

    assertThat(exception).hasMessageThat().contains("saturates at the largest signed byte")
  }

  private fun buildDetails(
    mode: ImpressionCountMode,
    thresholds: ResultMinimumThresholds?,
    maxFrequencyPerUser: Int? = null,
  ) =
    TrusTeeV2ImpressionCount.buildFulfillmentDetails(
      mode,
      maxFrequencyPerUser,
      VECTOR.getByteArray(),
      VECTOR.getTotalUncappedImpressions(),
      thresholds,
    )

  companion object {
    /** Four VIDs reached 5, 1, 200 and 7 times. */
    private val VECTOR =
      StripedByteFrequencyVector(size = 4).apply {
        repeat(5) { increment(0) }
        increment(1)
        repeat(200) { increment(2) }
        repeat(7) { increment(3) }
      }
  }
}
