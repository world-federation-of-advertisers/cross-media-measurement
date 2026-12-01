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

import java.nio.ByteBuffer
import java.security.MessageDigest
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
 * The deterministic noise of the cells of one multimeasurement.
 *
 * Each draw is seeded from [measurementName], the cell's query id and grouping values, and a
 * fingerprint of the data it noises, so that rerunning a computation returns the same figures and
 * two measurements whose cells hold the same data do not share noise. A cell's released figures are
 * seeded by the cell's fingerprint, and each `DataProvider` slice test by that slice's fingerprint
 * alone, so that no `DataProvider`'s vectors change the noise on another's slice test.
 *
 * @param measurementName resource name of the `Measurement` the computation belongs to
 */
class CellNoise(private val params: CellPrivacyParams, private val measurementName: String) {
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
  fun cellNoiser(cell: QueryEvaluator.Cell): ResultNoiser = noiser {
    seed(CELL_DOMAIN, cell, cell.fingerprint, dataProvider = null)
  }

  /**
   * Returns the noiser for the slice test of [dataProvider]'s slice of [cell], seeded from that
   * slice's fingerprint.
   */
  fun sliceNoiser(cell: QueryEvaluator.Cell, dataProvider: String): ResultNoiser = noiser {
    seed(SLICE_DOMAIN, cell, cell.sliceFingerprints.getValue(dataProvider), dataProvider)
  }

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
  fun impressions(cell: QueryEvaluator.Cell): Impressions {
    if (!noised) {
      return Impressions(cell.impressions, variance = 0.0, clip = null)
    }
    val clipped: DynamicallyClippedImpressions =
      ImpressionComputations.computeDynamicallyClippedImpressionCount(
        frequencyHistogram = cell.histogram,
        queryRho = IMPRESSION_QUERY_RHO,
        maxFrequency = QueryEvaluator.MAX_HISTOGRAM_FREQUENCY,
        noiseSource =
          DeterministicDynamicClippingNoiseSource(
            seed(IMPRESSION_DOMAIN, cell, cell.fingerprint, dataProvider = null)
          ),
        // Released in-sample, like reach.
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

  /**
   * Returns [impressions], a whole-population impression count of [cell]'s query clipped at [clip],
   * noised at sensitivity [clip], or exactly when cells are not noised.
   */
  fun populationImpressions(cell: QueryEvaluator.Cell, impressions: Long, clip: Int?): Long =
    if (noised) {
      DeterministicTruncatedLaplaceResultNoiser.fromSeed(
          seed = seed(POPULATION_DOMAIN, cell, cell.fingerprint, dataProvider = null),
          maxFrequencyPerUser = checkNotNull(clip),
        )
        .noiseImpressions(impressions)
    } else {
      impressions
    }

  /**
   * Returns [total], the sum of the counts of base vector [vector], noised at the sensitivity of a
   * saturated count, or exactly when cells are not noised.
   */
  fun vectorTotal(vector: Int, total: Long): Long =
    if (noised) {
      val digest = MessageDigest.getInstance(SEED_ALGORITHM)
      digest.updatePart(VECTOR_DOMAIN.toByteArray(Charsets.UTF_8))
      digest.updatePart(measurementName.toByteArray(Charsets.UTF_8))
      digest.updateLength(vector)
      DeterministicTruncatedLaplaceResultNoiser.fromSeed(
          seed = digest.digest(),
          maxFrequencyPerUser = QueryEvaluator.MAX_HISTOGRAM_FREQUENCY,
        )
        .noiseImpressions(total)
    } else {
      total
    }

  private fun noiser(computeSeed: () -> ByteArray): ResultNoiser =
    if (noised) {
      DeterministicTruncatedLaplaceResultNoiser.fromSeed(
        seed = computeSeed(),
        // Only reach and frequency bins are drawn from this noiser, each at unit sensitivity.
        maxFrequencyPerUser = 1,
      )
    } else {
      NoNoise
    }

  /** Returns the variance of a draw of L1 [sensitivity]. */
  private fun variance(sensitivity: Double): Double =
    if (noised) DeterministicTruncatedLaplaceParams.variance(sensitivity) else 0.0

  /**
   * Returns SHA-256 over the length-prefixed seed inputs of [cell]: [domain], [measurementName],
   * the query id, each grouping value, [fingerprint] and, for a slice, [dataProvider].
   */
  private fun seed(
    domain: String,
    cell: QueryEvaluator.Cell,
    fingerprint: ByteArray,
    dataProvider: String?,
  ): ByteArray {
    val digest = MessageDigest.getInstance(SEED_ALGORITHM)
    digest.updatePart(domain.toByteArray(Charsets.UTF_8))
    digest.updatePart(measurementName.toByteArray(Charsets.UTF_8))
    digest.updatePart(cell.queryId.toByteArray(Charsets.UTF_8))
    digest.updateLength(cell.attributeValues.size)
    for (value in cell.attributeValues) {
      // An unset value has its own length, so it is not confused with an empty symbol.
      if (value == null) {
        digest.updateLength(UNSET_LENGTH)
      } else {
        digest.updatePart(value.toByteArray(Charsets.UTF_8))
      }
    }
    digest.updatePart(fingerprint)
    if (dataProvider != null) {
      digest.updatePart(dataProvider.toByteArray(Charsets.UTF_8))
    }
    return digest.digest()
  }

  private fun MessageDigest.updatePart(part: ByteArray) {
    updateLength(part.size)
    update(part)
  }

  private fun MessageDigest.updateLength(length: Int) {
    update(ByteBuffer.allocate(Int.SIZE_BYTES).putInt(length).array())
  }

  companion object {
    private const val SEED_ALGORITHM = "SHA-256"
    private const val CELL_DOMAIN = "cell"
    private const val SLICE_DOMAIN = "slice"
    private const val IMPRESSION_DOMAIN = "impressions"
    private const val POPULATION_DOMAIN = "population"
    private const val VECTOR_DOMAIN = "vector"
    private const val UNSET_LENGTH = -1
    private const val UNIT_SENSITIVITY = 1.0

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
