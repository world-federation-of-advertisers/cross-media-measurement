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

import org.wfanet.measurement.api.v2alpha.CustomDirectMethodologyKt
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequestKt
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.impression
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.customDirectMethodology
import org.wfanet.measurement.api.v2alpha.deterministicCount
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceResultNoiser
import org.wfanet.measurement.computation.HistogramComputations
import org.wfanet.measurement.computation.ImpressionComputations
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.edpaggregator.resultsfulfiller.compute.protocols.direct.DirectDynamicClipping
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.TrusTeeV2Config

/** The impression count a `TrusTeeV2` fulfillment carries alongside its frequency vector. */
object TrusTeeV2ImpressionCount {
  /** The clip a frequency vector cell can represent, since a cell is one signed byte. */
  private const val MAX_REPRESENTABLE_CLIP = 127

  /** One released quantity draws from the seed, as on the Direct path. */
  private const val CONTRIBUTION_COUNT = 1

  /**
   * Builds the impression count a `TrusTeeV2` fulfillment carries alongside its frequency vector.
   *
   * [frequencyData] is the caller's own snapshot of the population, one byte per VID, so nothing
   * here clones the vector a second time.
   *
   * The count covers the whole population, so it carries no sampling error.
   * [TrusTeeV2Config.ImpressionCountMode.UNNOISED] reports [totalUncappedImpressions], which
   * `StripedByteFrequencyVector` accumulates before a cell saturates
   * at 127. [TrusTeeV2Config.ImpressionCountMode.NOISED] sums the saturated cells under a clip.
   *
   * @return the total, or null if counts are disabled or the whole vector fails a configured
   *   threshold. Configured thresholds use raw reach and the impression count before noise at the
   *   selected clip, if any.
   * @throws IllegalArgumentException if [mode] and [maxFrequencyPerUser] are a combination
   *   [validateConfig] rejects
   */
  fun buildFulfillmentDetails(
    mode: TrusTeeV2Config.ImpressionCountMode,
    maxFrequencyPerUser: Int?,
    frequencyData: ByteArray,
    totalUncappedImpressions: Long,
    resultMinimumThresholds: ResultMinimumThresholds?,
  ): FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails? {
    validateConfig(mode, maxFrequencyPerUser)
    if (mode == TrusTeeV2Config.ImpressionCountMode.UNSPECIFIED) {
      return null
    }

    val approvedImpression =
      when {
        mode == TrusTeeV2Config.ImpressionCountMode.UNNOISED -> {
          if (
            resultMinimumThresholds != null &&
              (totalUncappedImpressions < resultMinimumThresholds.minImpressions ||
                frequencyData.count { it > 0 } < resultMinimumThresholds.minUsers)
          ) {
            return null
          }
          impression {
            value = totalUncappedImpressions
            noiseMechanism = ProtocolConfig.NoiseMechanism.NONE
            // No per-user clip accompanies an uncapped count, so none is reported with it.
            deterministicCount = deterministicCount {}
          }
        }
        maxFrequencyPerUser != null -> {
          val histogram = HistogramComputations.buildHistogram(frequencyData, maxFrequencyPerUser)
          if (resultMinimumThresholds?.permits(histogram) == false) {
            return null
          }
          impression {
            value =
              ImpressionComputations.computeImpressionCount(
                rawHistogram = histogram,
                // The count spans the whole population, so nothing scales it.
                vidSamplingIntervalWidth = 1.0,
                noiser =
                  DeterministicTruncatedLaplaceResultNoiser(
                    combinedFrequencyVector = frequencyData,
                    contributionCount = CONTRIBUTION_COUNT,
                    maxFrequencyPerUser = maxFrequencyPerUser,
                  ),
                resultMinimumThresholds = null,
              )
            noiseMechanism = ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
            deterministicCount = deterministicCount {
              customMaximumFrequencyPerUser = maxFrequencyPerUser
            }
          }
        }
        else -> {
          val clipped =
            DirectDynamicClipping.computeDeterministicImpressions(
              frequencyData = frequencyData,
              vidSamplingIntervalWidth = 1.0,
              resultMinimumThresholds = null,
            )
          if (resultMinimumThresholds != null) {
            // Use the selected clip on the raw frequencies for the threshold decision.
            val histogram = HistogramComputations.buildHistogram(frequencyData, clipped.clip)
            if (!resultMinimumThresholds.permits(histogram)) {
              return null
            }
          }
          impression {
            value = clipped.value
            noiseMechanism = ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
            // The clip came from the data, so the variance travels instead of the clip.
            customDirectMethodology = customDirectMethodology {
              variance = CustomDirectMethodologyKt.variance { scalar = clipped.variance }
            }
          }
        }
      }
    return FulfillRequisitionRequestKt.HeaderKt.TrusTeeV2Kt.fulfillmentDetails {
      impression = approvedImpression
    }
  }

  private fun ResultMinimumThresholds.permits(histogram: LongArray): Boolean =
    histogram.sum() >= minUsers &&
      histogram.indices.sumOf { index -> (index + 1L) * histogram[index] } >= minImpressions

  /**
   * Checks that [mode] and [maxFrequencyPerUser] are a combination a count can be built from.
   *
   * Called at config load so a provider learns of a bad combination before a requisition arrives,
   * and again where the count is built.
   *
   * @throws IllegalArgumentException with what to set instead
   */
  fun validateConfig(mode: TrusTeeV2Config.ImpressionCountMode, maxFrequencyPerUser: Int?) {
    when (mode) {
      TrusTeeV2Config.ImpressionCountMode.NOISED ->
        require(maxFrequencyPerUser == null || maxFrequencyPerUser in 1..MAX_REPRESENTABLE_CLIP) {
          "max_frequency_per_user must be in 1..$MAX_REPRESENTABLE_CLIP under NOISED, or null to " +
            "clip dynamically, got $maxFrequencyPerUser. A frequency vector cell saturates at the " +
            "largest signed byte."
        }
      TrusTeeV2Config.ImpressionCountMode.UNSPECIFIED,
      TrusTeeV2Config.ImpressionCountMode.UNNOISED ->
        require(maxFrequencyPerUser == null) {
          "max_frequency_per_user is read only under NOISED, got $maxFrequencyPerUser under $mode."
        }
      TrusTeeV2Config.ImpressionCountMode.UNRECOGNIZED ->
        throw IllegalArgumentException("Unrecognized impression_count_mode")
    }
  }
}

/**
 * The configured per-user clip, or null when `max_frequency_per_user` is unset.
 *
 * The proto encodes "unset" as 0, since a scalar field cannot be absent. Null is what the
 * computation code reads, so the sentinel stops at this boundary.
 */
val TrusTeeV2Config.maxFrequencyPerUserOrNull: Int?
  get() = if (maxFrequencyPerUser == 0) null else maxFrequencyPerUser
