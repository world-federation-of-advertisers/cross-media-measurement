/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.integration.k8s

import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import kotlin.test.assertFailsWith
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ListEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.eventGroup
import org.wfanet.measurement.api.v2alpha.listEventGroupsResponse
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.loadtest.measurementconsumer.MeasurementConsumerSimulator

class EdpAggregatorFixtureDiscoveryTest {
  private val pages = mutableMapOf<String, ListEventGroupsResponse>()
  private val requests = mutableListOf<ListEventGroupsRequest>()

  @get:Rule
  val server = GrpcTestServerRule {
    addService(
      object : EventGroupsCoroutineImplBase() {
        override suspend fun listEventGroups(
          request: ListEventGroupsRequest
        ): ListEventGroupsResponse {
          requests += request
          return pages[request.pageToken] ?: throw Status.DEADLINE_EXCEEDED.asException()
        }
      }
    )
  }

  private class DiscoveryComplete : RuntimeException()

  private fun fixtureTest() =
    object :
      AbstractEdpAggregatorCorrectnessTest(
        object : AbstractEdpAggregatorCorrectnessTest.MeasurementSystem {
          override val runId = "fixture-discovery"
          // Reaching the simulator proves the actual correctness test completed its preflight.
          override val mcSimulator: MeasurementConsumerSimulator
            get() = throw DiscoveryComplete()

          override val publicEventGroupsStub = EventGroupsCoroutineStub(server.channel)
          override val measurementConsumerName = "measurementConsumers/test"
          override val apiAuthenticationKey = "test-key"
          override val dataProviderNames = listOf("dataProviders/test")
        }
      ) {
      override val EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS = null
      override val EVENT_GROUP_FILTERING_LAMBDA_CROSS_PUB = null
    }

  private fun page(vararg ids: String, next: String = "") = listEventGroupsResponse {
    eventGroups += ids.map { eventGroup { eventGroupReferenceId = it } }
    nextPageToken = next
  }

  private fun discover() =
    fixtureTest()
      .`direct measurement with multi-entity-key blob filtering to one entity key succeeds`()

  @Test
  fun `both fixtures on a later page stop before a failing next page`() {
    pages[""] = page("unrelated", next = "later")
    pages["later"] =
      page(
        AbstractEdpAggregatorCorrectnessTest.MULTI_CREATIVE_A_REF_ID,
        AbstractEdpAggregatorCorrectnessTest.MULTI_CREATIVE_B_REF_ID,
        next = "must-not-read",
      )

    assertFailsWith<DiscoveryComplete> { discover() }

    assertThat(requests.map { it.pageToken }).containsExactly("", "later").inOrder()
    for (request in requests) {
      assertThat(request.parent).isEqualTo("measurementConsumers/test")
      assertThat(request.filter.dataProviderInList).containsExactly("dataProviders/test")
      assertThat(request.filter.entityTypeInList).containsExactly("creative-id")
    }
  }

  @Test
  fun `duplicate reference IDs do not complete discovery`() {
    pages[""] =
      page(
        AbstractEdpAggregatorCorrectnessTest.MULTI_CREATIVE_A_REF_ID,
        AbstractEdpAggregatorCorrectnessTest.MULTI_CREATIVE_A_REF_ID,
        next = "later",
      )
    pages["later"] = page(AbstractEdpAggregatorCorrectnessTest.MULTI_CREATIVE_B_REF_ID)

    assertFailsWith<DiscoveryComplete> { discover() }

    assertThat(requests.map { it.pageToken }).containsExactly("", "later").inOrder()
  }

  @Test
  fun `missing fixture fails before invoking the simulator`() {
    pages[""] = page(AbstractEdpAggregatorCorrectnessTest.MULTI_CREATIVE_A_REF_ID)

    assertFailsWith<AssertionError> { discover() }

    assertThat(requests).hasSize(1)
  }
}
