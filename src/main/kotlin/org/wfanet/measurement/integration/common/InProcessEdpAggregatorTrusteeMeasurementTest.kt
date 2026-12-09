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

import com.google.common.truth.Truth.assertThat
import kotlin.test.assertFailsWith
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.common.testing.ProviderRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerDatabaseAdmin
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage
import org.wfanet.measurement.kingdom.deploy.common.service.DataServices
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub

abstract class InProcessEdpAggregatorTrusteeMeasurementTest(
  kingdomDataServicesRule: ProviderRule<DataServices>,
  duchyDependenciesRule:
    ProviderRule<(String, ComputationLogEntriesCoroutineStub) -> InProcessDuchy.DuchyDependencies>,
  secureComputationDatabaseAdmin: SpannerDatabaseAdmin,
) :
  InProcessEdpAggregatorLifeOfAMeasurementIntegrationTest(
    kingdomDataServicesRule,
    duchyDependenciesRule,
    secureComputationDatabaseAdmin,
    hmssEnabled = false,
    trusTeeEnabled = true,
    useTrusTeeWorkItems = true,
    resultMinimumThresholdsByEdp = SUPPRESSING_RESULT_MINIMUM_THRESHOLDS_BY_EDP,
  ) {

  // The inherited success tests use thresholds that would erase every EDP contribution unless
  // the multi-party suppression opt-out is propagated through ResultsFulfillerApp. Their exact
  // reach and frequency assertions prove that TrusTee receives the unsuppressed vectors.

  @Test
  fun `create a TrusTee reach-only measurement and check the result is equal to the expected result`() =
    runBlocking {
      inProcessEdpAggregatorComponents.allowTrusTeeLastEdpToFetch()
      mcSimulator.testReachOnly(
        "1234",
        ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE,
        eventGroupFilter = {
          it.eventGroupReferenceId != MULTIPARTY_NO_NOISE_EDP_EVENT_GROUP_REF_ID &&
            it.eventGroupReferenceId !in MULTI_ENTITY_KEY_REF_IDS
        },
      )
      assertTrusTeeStageWork()
    }

  @Test
  fun `create a TrusTee RF measurement and check the result is equal to the expected result`() =
    runBlocking {
      val measurement = async {
        mcSimulator.testReachAndFrequency(
          "1234",
          ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE,
          eventGroupFilter = {
            it.eventGroupReferenceId != MULTIPARTY_NO_NOISE_EDP_EVENT_GROUP_REF_ID &&
              it.eventGroupReferenceId !in MULTI_ENTITY_KEY_REF_IDS
          },
        )
      }
      val globalId = inProcessEdpAggregatorComponents.awaitTrusTeeInitialization()
      val aggregator = inProcessCmmsComponents.duchies.single { it.externalDuchyId == "aggregator" }
      aggregator.awaitPartialTrusTeeFulfillment(globalId)
      aggregator.awaitTrusTeeReconciliation()
      assertThat(inProcessEdpAggregatorComponents.listTrusTeeStageWork()).hasSize(1)

      inProcessEdpAggregatorComponents.allowTrusTeeLastEdpToFetch()
      measurement.await()
      assertTrusTeeStageWork()
      inProcessEdpAggregatorComponents.assertTrusTeeRedelivery()
    }

  private suspend fun assertTrusTeeStageWork() {
    val stages = inProcessEdpAggregatorComponents.awaitTrusTeeStageWork()
    assertThat(stages.map { it.first.globalComputationId }.toSet()).hasSize(1)
    assertThat(stages.map { it.first.stage }).containsExactly(Stage.INITIALIZED, Stage.COMPUTING)
    assertThat(stages.map { it.second }).containsExactly(1, 1)
    val aggregator = inProcessCmmsComponents.duchies.single { it.externalDuchyId == "aggregator" }
    assertThat(aggregator.trusTeePollingClaims).isEqualTo(0)
  }

  @Test
  fun `TrusTee measurement fails when EDP requires no noise`() {
    inProcessEdpAggregatorComponents.allowTrusTeeLastEdpToFetch()
    assertFailsWith<IllegalStateException>("Expected measurement to fail") {
      runBlocking {
        mcSimulator.testReachOnly(
          "trustee-no-noise-1234",
          ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE,
          eventGroupFilter = { it.eventGroupReferenceId in TRUSTEE_NO_NOISE_EVENT_GROUP_REF_IDS },
        )
      }
    }
  }
}
