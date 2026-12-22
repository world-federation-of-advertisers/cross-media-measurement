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

import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.computation.DeterministicDynamicClippingNoiseSource
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceParams
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceResultNoiser
import org.wfanet.measurement.computation.DynamicallyClippedImpressions
import org.wfanet.measurement.computation.ImpressionComputations
import org.wfanet.measurement.computation.NoNoise
import org.wfanet.measurement.computation.ResultNoiser
import org.wfanet.measurement.eventdataprovider.noiser.DpParams
import org.wfanet.measurement.eventdataprovider.privacybudgetmanagement.AcdpParamsConverter
import org.wfanet.measurement.internal.duchy.NoiseMechanism

/**
 * The deterministic noise of the cells of a multimeasurement.
 *
 * As in TrusTEE, each draw is seeded only by the
 * [DeterministicTruncatedLaplaceResultNoiser.fingerprint] of the data it noises, so the same data
 * draws the same noise whatever query, query id or `Measurement` it is released under. A cell's
 * figures are seeded by [QueryEvaluator.Cell.fingerprint].
 */
class CellNoise(private val params: CellPrivacyParams) {
  /**
   * Whether cells are noised, with deterministic truncated-Laplace noise. [CellPrivacyParams]
   * allows no other mechanism than `NONE`.
   */
  private val noised: Boolean =
    params.noiseMechanism == NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE

  /**
   * Returns the noiser for the released reach and frequency bins of [cell], seeded from its
   * fingerprint. Impressions are noised by [impressions] instead.
   */
  fun cellNoiser(cell: QueryEvaluator.Cell): ResultNoiser = noiser(cell.fingerprint)

  /** The mechanism every cell is noised with, as the public API reports it. */
  val publicNoiseMechanism: ProtocolConfig.NoiseMechanism
    get() =
      if (noised) {
        ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
      } else {
        ProtocolConfig.NoiseMechanism.NONE
      }

  /** Variance of the noise on a reach or a frequency bin, each of which a VID moves by 1. */
  val unitVariance: Double
    get() = variance(UNIT_SENSITIVITY)

  /**
   * Returns the in-sample impressions of [cell] and their variance.
   *
   * Under noise, the impressions are counted at a per-VID clip that a search over [cell]'s own
   * histogram chooses, with seeded Gaussian draws charged at the compiled-in privacy params, as the
   * EDP Aggregator counts a `DataProvider`'s impressions. Otherwise they are exact and uncapped.
   */
  // TODO(world-federation-of-advertisers/cross-media-measurement#5354): Scale these impressions to
  //  the whole population, as reported impressions are, and add the sampling variance to the
  //  scaled noise variance.
  fun impressions(cell: QueryEvaluator.Cell): Impressions {
    if (!noised) {
      return Impressions(cell.impressions, variance = 0.0, clip = null)
    }
    val clipped: DynamicallyClippedImpressions =
      ImpressionComputations.computeDynamicallyClippedImpressionCount(
        // No clip exceeds the largest count a base vector holds.
        frequencyHistogram = cell.foldedHistogram(QueryEvaluator.MAX_VECTOR_COUNT),
        queryRho = IMPRESSION_QUERY_RHO,
        maxFrequency = QueryEvaluator.MAX_VECTOR_COUNT,
        noiseSource = DeterministicDynamicClippingNoiseSource(cell.fingerprint),
        // Counted in-sample, like reach. CellReleaser scales both.
        vidSamplingIntervalWidth = 1.0,
        // CellReleaser thresholds the cell.
        resultMinimumThresholds = null,
      )
    return Impressions(clipped.value, clipped.variance, clipped.clip)
  }

  /**
   * In-sample impressions of a cell.
   *
   * @property value the impression count, at least zero
   * @property variance the variance of [value]
   * @property clip the per-VID clip [value] was counted at, or `null` if it is uncapped
   */
  data class Impressions(val value: Long, val variance: Double, val clip: Int?)

  private fun noiser(fingerprint: ByteArray): ResultNoiser =
    if (noised) {
      DeterministicTruncatedLaplaceResultNoiser.fromSeed(
        seed = fingerprint,
        // Only reach and frequency bins are drawn from this noiser, each at unit sensitivity.
        maxFrequencyPerUser = 1,
      )
    } else {
      NoNoise
    }

  /** Returns the variance of a draw of L1 [sensitivity]. */
  private fun variance(sensitivity: Double): Double =
    if (noised) DeterministicTruncatedLaplaceParams.variance(sensitivity) else 0.0

  companion object {
    private const val UNIT_SENSITIVITY = 1.0

    // TODO(world-federation-of-advertisers/cross-media-measurement#5392): Take this charge from
    //  `computation`, shared with the EDP Aggregator, rather than from `eventdataprovider`.
    /**
     * The charge of an impression count, from the compiled-in privacy params at the unit
     * sensitivity of one bar of the clip search's cumulative histogram.
     */
    private val IMPRESSION_QUERY_RHO: Double =
      AcdpParamsConverter.getDirectAcdpCharge(
          DpParams(
            DeterministicTruncatedLaplaceParams.EPSILON,
            DeterministicTruncatedLaplaceParams.DELTA,
          ),
          UNIT_SENSITIVITY,
        )
        .rho
  }
}
