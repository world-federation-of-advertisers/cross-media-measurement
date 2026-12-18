// Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.computation

import kotlin.math.min

object ReachAndFrequencyComputations {

  /**
   * Computes the reach from a [ReachAndFrequency], applying [noiser] to the released quantities.
   *
   * @param sampled The in-sample reach and frequency histogram. [ReachAndFrequency.sampledReach] is
   *   the reach in the sample; [ReachAndFrequency.frequencyHistogram] supplies the impression count
   *   for the small-cell suppression threshold.
   * @param vidSamplingIntervalWidth The sampling rate used to select VIDs.
   * @param vectorSize The total size of the frequency vector space, used for capping the result
   *   before scaling. If null, no capping is applied.
   * @param noiser The noise mechanism. Use [NoNoise] to release the raw values.
   * @param resultMinimumThresholds Optional result minimum thresholds.
   * @return The reach value, or 0 when it does not meet [resultMinimumThresholds].
   */
  fun computeReach(
    sampled: ReachAndFrequency,
    vidSamplingIntervalWidth: Double,
    vectorSize: Int?,
    noiser: ResultNoiser,
    resultMinimumThresholds: ResultMinimumThresholds?,
  ): Long {
    val maxPossibleScaledReach =
      if (vectorSize != null) {
        (vectorSize / vidSamplingIntervalWidth).toLong()
      } else {
        Long.MAX_VALUE
      }

    val noisedReachInSample = noiser.noiseReach(sampled.sampledReach)
    val scaledNoisedReach =
      if (noisedReachInSample < 0) 0L else (noisedReachInSample / vidSamplingIntervalWidth).toLong()
    val minScaledNoisedReach = min(scaledNoisedReach, maxPossibleScaledReach)

    if (resultMinimumThresholds == null) {
      return minScaledNoisedReach
    }

    val impressionCount = noiser.noiseImpressionsFromFrequencyHistogram(sampled.frequencyHistogram)
    val scaledImpressionCount = (impressionCount / vidSamplingIntervalWidth).toLong()
    return if (
      resultMinimumThresholds.meets(
        scaledReach = minScaledNoisedReach.toDouble(),
        scaledImpressions = scaledImpressionCount.toDouble(),
      )
    ) {
      minScaledNoisedReach
    } else {
      0
    }
  }

  /**
   * Computes the reach from a raw histogram, deriving the in-sample reach as the histogram sum.
   *
   * Equivalent to [computeReach] on `ReachAndFrequency(rawHistogram.sum(), rawHistogram)`.
   *
   * @param rawHistogram A histogram of counts for frequencies 1 to `maxFrequency`.
   */
  fun computeReach(
    rawHistogram: LongArray,
    vidSamplingIntervalWidth: Double,
    vectorSize: Int?,
    noiser: ResultNoiser,
    resultMinimumThresholds: ResultMinimumThresholds?,
  ): Long =
    computeReach(
      ReachAndFrequency(rawHistogram.sum(), rawHistogram),
      vidSamplingIntervalWidth,
      vectorSize,
      noiser,
      resultMinimumThresholds,
    )

  /**
   * Computes the frequency distribution among VIDs with non-zero frequencies, applying differential
   * privacy noise if parameters are provided.
   *
   * When [resultMinimumThresholds] is set, each returned rate uses the noised active-register count
   * before small-cell suppression as its denominator. If suppression removes the 1+ bucket, the
   * returned rates are not renormalized and can sum to less than 1; the missing mass represents the
   * suppressed share of reached VIDs.
   *
   * @param rawHistogram A histogram of counts for frequencies 1 to `maxFrequency`.
   * @param maxFrequency The maximum frequency to reveal in the distribution. The input
   *   `rawHistogram` must have this size.
   * @param noiser The noise mechanism. Use [NoNoise] to release the raw values.
   * @param resultMinimumThresholds Optional result minimum thresholds.
   * @param vidSamplingIntervalWidth The sampling rate used to select VIDs. Required if small-cell
   *   suppression thresholds are set.
   * @return A map representing the frequency distribution for frequencies 1 through `maxFrequency`.
   */
  fun computeFrequencyDistribution(
    rawHistogram: LongArray,
    maxFrequency: Int,
    noiser: ResultNoiser,
    resultMinimumThresholds: ResultMinimumThresholds?,
    vidSamplingIntervalWidth: Double?,
  ): Map<Long, Double> {
    require(rawHistogram.size == maxFrequency) {
      "Invalid histogram size: ${rawHistogram.size} against maxFrequency: $maxFrequency"
    }
    val noisedHistogram =
      LongArray(maxFrequency) { index ->
        noiser.noiseFrequencyBucket(
          index,
          rawHistogram[index],
          openEnded = index == maxFrequency - 1,
        )
      }
    val numNoisedActiveRegisters = noisedHistogram.sum()
    if (numNoisedActiveRegisters == 0L) {
      return (1..maxFrequency).associate { it.toLong() to 0.0 }
    }

    if (resultMinimumThresholds == null) {
      return noisedHistogram.withIndex().associate { (index, count) ->
        val frequency = index + 1L
        frequency to count.toDouble() / numNoisedActiveRegisters
      }
    }

    requireNotNull(vidSamplingIntervalWidth) {
      "vidSamplingIntervalWidth must be set if resultMinimumThresholds are set"
    }
    val thresholdedHistogram = noisedHistogram.copyOf()
    foldDownBelowThresholds(thresholdedHistogram, resultMinimumThresholds, vidSamplingIntervalWidth)
    // Keep the pre-threshold denominator so suppressing 1+ does not redistribute its users.
    return thresholdedHistogram.withIndex().associate { (index, count) ->
      val frequency = index + 1L
      frequency to count.toDouble() / numNoisedActiveRegisters
    }
  }

  /**
   * Folds [histogram], a histogram of in-sample counts for frequencies 1 to its size, down from its
   * highest frequency in place.
   *
   * A bucket whose count, scaled by [vidSamplingIntervalWidth], is below `min_users`, or whose
   * scaled impressions are below `min_impressions`, is zeroed and its count added to the next lower
   * bucket, which is then tested in turn.
   *
   * @param onFold called with the index of each zeroed bucket, before the next lower one is tested
   */
  fun foldDownBelowThresholds(
    histogram: LongArray,
    resultMinimumThresholds: ResultMinimumThresholds,
    vidSamplingIntervalWidth: Double,
    onFold: (index: Int) -> Unit = {},
  ) {
    for (index in histogram.indices.reversed()) {
      val frequency = index + 1L
      val count = histogram[index]
      if (
        !resultMinimumThresholds.meets(
          scaledReach = count / vidSamplingIntervalWidth,
          scaledImpressions = frequency * count / vidSamplingIntervalWidth,
        )
      ) {
        histogram[index] = 0
        if (index > 0) {
          histogram[index - 1] += count
        }
        onFold(index)
      }
    }
  }
}
