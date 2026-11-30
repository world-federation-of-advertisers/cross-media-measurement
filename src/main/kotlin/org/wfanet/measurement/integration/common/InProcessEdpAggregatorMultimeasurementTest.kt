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

package org.wfanet.measurement.integration.common

import kotlin.math.ceil
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.common.testing.ProviderRule
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceParams
import org.wfanet.measurement.duchy.mill.trustee.v2.CellPrivacyParams
import org.wfanet.measurement.gcloud.spanner.testing.SpannerDatabaseAdmin
import org.wfanet.measurement.internal.duchy.NoiseMechanism
import org.wfanet.measurement.kingdom.deploy.common.service.DataServices
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub

/**
 * Tests a TrusTEE v2 multimeasurement end to end: the `MeasurementConsumer` creates it through the
 * Kingdom public API, the EDP Aggregator fulfills one `Requisition` per base vector, and the
 * TrusTEE Duchy evaluates the `Query`s over those vectors.
 *
 * This is abstract so that different implementations of dependencies can all run the same tests
 * easily.
 *
 * @param trusTeeV2PrivacyParams the privacy params of the TrusTEE v2 Mill. Under noise, reach is
 *   checked to within the truncation bound of its draw and impressions to within
 *   [IMPRESSION_STANDARD_DEVIATIONS] of their reported variance.
 */
abstract class InProcessEdpAggregatorMultimeasurementTest(
  kingdomDataServicesRule: ProviderRule<DataServices>,
  duchyDependenciesRule:
    ProviderRule<(String, ComputationLogEntriesCoroutineStub) -> InProcessDuchy.DuchyDependencies>,
  secureComputationDatabaseAdmin: SpannerDatabaseAdmin,
  private val trusTeeV2PrivacyParams: CellPrivacyParams =
    InProcessDuchy.EXACT_TRUS_TEE_V2_PRIVACY_PARAMS,
) :
  InProcessEdpAggregatorLifeOfAMeasurementIntegrationTest(
    kingdomDataServicesRule,
    duchyDependenciesRule,
    secureComputationDatabaseAdmin,
    hmssEnabled = false,
    trusTeeEnabled = true,
    // Makes every DataProvider fulfill without noise, so that only the Mill noises the results.
    resultMinimumThresholdsByEdp = SUPPRESSING_RESULT_MINIMUM_THRESHOLDS_BY_EDP,
    trusTeeV2PrivacyParams = trusTeeV2PrivacyParams,
  ) {

  @Test
  fun `createMeasurement for a TrusTEE v2 multimeasurement completes with the expected results`() =
    runBlocking {
      val noised: Boolean =
        trusTeeV2PrivacyParams.noiseMechanism == NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
      mcSimulator.testMultimeasurement(
        "trustee-v2-multimeasurement-1234",
        eventGroupFilter = { it.eventGroupReferenceId in VECTOR_EVENT_GROUP_REF_IDS },
        groupingPaths = GROUPING_PATHS,
        noiseMechanism =
          if (noised) {
            ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
          } else {
            ProtocolConfig.NoiseMechanism.NONE
          },
        reachTolerance =
          if (noised) {
            ceil(DeterministicTruncatedLaplaceParams.truncationBound(UNIT_SENSITIVITY)).toLong()
          } else {
            0L
          },
        impressionStandardDeviations = if (noised) IMPRESSION_STANDARD_DEVIATIONS else 0.0,
      )
    }

  companion object {
    private const val UNIT_SENSITIVITY = 1.0

    /**
     * How many standard deviations impressions may differ by under noise. The reported variance
     * covers the clipped count's noise but not the bounded draw on the reconciliation's
     * denominator, which can add about another three.
     */
    private const val IMPRESSION_STANDARD_DEVIATIONS = 6.0

    /**
     * One base vector per entry, from two TrusTEE v2 DataProviders whose data come from different
     * synthetic specs, so that their union differs from either vector.
     */
    /**
     * Groups by every attribute of the population spec, whose synthetic events reach only a few of
     * its subpopulations, so that some groups are unreached.
     */
    private val GROUPING_PATHS = listOf("common.gender", "common.age_group", "common.us_state")

    private val VECTOR_EVENT_GROUP_REF_IDS =
      setOf(TRUSTEE_V2_SPEC_2_EVENT_GROUP_REF_ID, "ad_group/edpa-eg-reference-id-3")
  }
}
