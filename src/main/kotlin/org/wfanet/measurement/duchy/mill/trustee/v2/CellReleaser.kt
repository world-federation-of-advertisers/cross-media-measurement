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

import org.wfanet.measurement.api.v2alpha.Measurement.Result.MultimeasurementResult.QueryResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt.QueryResultKt
import org.wfanet.measurement.api.v2alpha.PopulationAttributeValue
import org.wfanet.measurement.api.v2alpha.populationAttributeValue
import org.wfanet.measurement.computation.ReachAndFrequencyComputations
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.computation.ResultNoiser

/**
 * Noises a cell and thresholds it as a result: the second level of small-cell suppression.
 *
 * Figures counted from the base vectors cover only the VID sampling interval. As in TrusTEE v1,
 * they are noised in-sample and released scaled by 1 / [vidSamplingIntervalWidth]. Their variances
 * add the sampling variance to the noise variance, both scaled by the square of that factor, by
 * the formulas the measurement consumer uses for frequency-vector measurements
 * (`FrequencyVectorBasedVariance` and the deterministic impression variance). Impressions the
 * `DataProvider`s reported already cover the whole population, so they are released as reported,
 * with the variance reported with them.
 *
 * @param populationSize the number of VIDs in the whole population. The sampling interval is drawn
 *   across the whole population rather than within a cell's group, so the sampling variance of
 *   every count is computed against it.
 */
class CellReleaser(
  private val resultMinimumThresholds: ResultMinimumThresholds?,
  private val noise: CellNoise,
  private val vidSamplingIntervalWidth: Double,
  private val populationSize: Long,
) {
  init {
    require(vidSamplingIntervalWidth > 0.0 && vidSamplingIntervalWidth <= 1.0) {
      "VID sampling interval width must be in (0, 1], got $vidSamplingIntervalWidth"
    }
    require(populationSize > 0L) { "Population size must be positive, got $populationSize" }
  }

  /**
   * Returns the released [cell].
   *
   * Reach and each frequency bin are noised by [CellNoise.cellNoiser]. Impressions are
   * [reportedImpressions] if given, and otherwise counted by [CellNoise.impressions]. If the scaled
   * noised reach is below `min_users` or the scaled impressions below `min_impressions`, the cell
   * is suppressed. Otherwise its histogram is folded down by
   * [ReachAndFrequencyComputations.foldDownBelowThresholds].
   *
   * @param reportedImpressions the whole-population impressions the `DataProvider`s reported for
   *   [cell], or `null` to count them from [cell]
   */
  fun release(
    cell: QueryEvaluator.Cell,
    reportedImpressions: MultimeasurementEvaluator.ReportedImpressions?,
  ): QueryResult.Cell {
    val noiser: ResultNoiser = noise.cellNoiser(cell)
    val reach: Long = scale(noiser.noiseReach(cell.reach).coerceAtLeast(0L))
    val reachVariance: Double = countVariance(reach, noise.unitVariance)
    val impressions: Long
    val impressionVariance: Double
    if (reportedImpressions == null) {
      val counted: CellNoise.Impressions = noise.impressions(cell)
      impressions = scale(counted.value)
      impressionVariance = countedImpressionVariance(impressions, counted, cell)
    } else {
      impressions = reportedImpressions.value
      impressionVariance = reportedImpressions.variance
    }
    val bins =
      LongArray(cell.frequencyHistogram.size) { index ->
        noiser
          .noiseFrequencyBucket(
            index,
            cell.frequencyHistogram[index],
            openEnded = index == cell.frequencyHistogram.size - 1,
          )
          .coerceAtLeast(0L)
      }
    val binVariances = DoubleArray(bins.size) { noise.unitVariance }

    val thresholds: ResultMinimumThresholds? = resultMinimumThresholds
    // TODO(world-federation-of-advertisers/cross-media-measurement#5354): Scale only
    //  vector-derived impressions by the sampling width here, since reported impressions already
    //  cover the whole population.
    if (thresholds != null) {
      if (
        !thresholds.meets(
          scaledReach = reach.toDouble(),
          scaledImpressions = impressions.toDouble(),
        )
      ) {
        return suppressed(cell)
      }
      // A folded bin's variance is carried into the next lower bin along with its count.
      ReachAndFrequencyComputations.foldDownBelowThresholds(
        bins,
        thresholds,
        vidSamplingIntervalWidth,
      ) { index ->
        if (index > 0) {
          binVariances[index - 1] += binVariances[index]
        }
        binVariances[index] = 0.0
      }
    }

    // TODO(world-federation-of-advertisers/cross-media-measurement#5354): Scale the values to the
    //  whole population and add the VID-sampling variance to each variance, so a cell has nonzero
    //  variance even with no noise, once TrusTEE v2 supports a sampling width below 1.
    return QueryResultKt.cell {
      attributeValues += cell.toAttributeValues()
      this.reach = reach
      this.reachVariance = reachVariance
      this.impressions = impressions
      this.impressionVariance = impressionVariance
      val scaledBins: List<Long> = bins.map { scale(it) }
      frequencyBins += scaledBins
      frequencyBinVariance +=
        scaledBins.mapIndexed { index, bin ->
          countVariance(bin, binVariances[index])
        }
      populationSize = cell.populationSize
    }
  }

  /** Returns in-sample [count] scaled up to the whole population. */
  private fun scale(count: Long): Long = (count / vidSamplingIntervalWidth).toLong()

  /**
   * Returns the variance of a released count of VIDs, [scaledCount], out of the whole
   * [populationSize]: the sampling variance of counting it on the sampling interval plus
   * [noiseVariance], the variance of the noise drawn on the in-sample count, both scaled up by
   * [scale].
   *
   * This is `FrequencyVectorBasedVariance.reachVariance`, with the size of the VID universe known
   * rather than derived from the sampled vector's size, and the count kept within it, as noise can
   * push it out.
   */
  private fun countVariance(scaledCount: Long, noiseVariance: Double): Double {
    val width: Double = vidSamplingIntervalWidth
    val samplingVariance: Double =
      if (populationSize > 1L) {
        val count: Double = scaledCount.coerceIn(0L, populationSize).toDouble()
        width * (1.0 - width) * count * (populationSize - count) / (populationSize - 1)
      } else {
        0.0
      }
    return (samplingVariance + noiseVariance) / (width * width)
  }

  /**
   * Returns the variance of [scaledImpressions], the scaled impressions [counted] from [cell]: the
   * deterministic impression variance the measurement consumer uses, at a per-VID maximum of the
   * clip, or of the largest count in [cell] when the impressions are uncapped.
   */
  private fun countedImpressionVariance(
    scaledImpressions: Long,
    counted: CellNoise.Impressions,
    cell: QueryEvaluator.Cell,
  ): Double {
    val width: Double = vidSamplingIntervalWidth
    val maxPerVid: Int =
      counted.clip ?: (cell.histogram.indexOfLast { it > 0L } + 1).coerceAtLeast(1)
    val samplingVariance: Double = maxPerVid * scaledImpressions * width * (1.0 - width)
    return (samplingVariance + counted.variance) / (width * width)
  }

  /** Returns [cell] suppressed: zero metrics, no variances, and `suppressed` set. */
  fun suppressed(cell: QueryEvaluator.Cell): QueryResult.Cell {
    return QueryResultKt.cell {
      attributeValues += cell.toAttributeValues()
      reach = 0L
      impressions = 0L
      frequencyBins += List(cell.frequencyHistogram.size) { 0L }
      suppressed = true
      populationSize = cell.populationSize
    }
  }

  /**
   * Returns the grouping values of [this] as public API values. An unset value is an empty
   * [PopulationAttributeValue], keeping the values positional.
   */
  private fun QueryEvaluator.Cell.toAttributeValues(): List<PopulationAttributeValue> =
    attributeValues.map { value ->
      if (value == null) {
        PopulationAttributeValue.getDefaultInstance()
      } else {
        populationAttributeValue { enumValue = value }
      }
    }
}
