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

package org.wfanet.measurement.loadtest.reporting

import com.google.common.truth.Truth.assertThat
import java.time.Duration
import java.time.LocalDate
import kotlinx.coroutines.test.runTest
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.EventGroupsGrpcKt
import org.wfanet.measurement.reporting.v2alpha.ReportingSetsGrpcKt
import org.wfanet.measurement.reporting.v2alpha.eventGroup
import org.wfanet.measurement.reporting.v2alpha.listEventGroupsResponse
import org.wfanet.measurement.reporting.v2alpha.reportingSet

class ReportingUserSimulatorTest {
  private data class ObservedCall(
    val method: String,
    val timeoutNanos: Long,
    val readTimeoutMillis: Int,
  )

  @Test
  fun `create configures a deadline for the entire HTTP call`(): Unit = runTest {
    withSimulator { simulator, calls ->
      assertThat(createReport(simulator).state).isEqualTo(BasicReport.State.SUCCEEDED)
      val create = calls.single { it.method == "POST" }
      assertThat(create.timeoutNanos).isEqualTo(Duration.ofSeconds(1).toNanos())
      assertThat(create.readTimeoutMillis).isEqualTo(1000)
    }
  }

  @Test
  fun `create timeout does not shorten result polling`(): Unit = runTest {
    withSimulator { simulator, calls ->
      assertThat(createReport(simulator).state).isEqualTo(BasicReport.State.SUCCEEDED)
      val poll = calls.single { it.method == "GET" }
      assertThat(poll.timeoutNanos).isEqualTo(Duration.ofSeconds(20).toNanos())
      assertThat(poll.readTimeoutMillis).isEqualTo(10_000)
    }
  }

  @Test
  fun `create deadline override applies to only one POST`(): Unit = runTest {
    withSimulator { simulator, calls ->
      createReport(simulator, createTimeoutOverride = Duration.ofSeconds(3))
      createReport(simulator)
      assertThat(calls)
        .containsExactly(
          ObservedCall("POST", Duration.ofSeconds(3).toNanos(), 3000),
          ObservedCall("GET", Duration.ofSeconds(20).toNanos(), 10_000),
          ObservedCall("POST", Duration.ofSeconds(1).toNanos(), 1000),
          ObservedCall("GET", Duration.ofSeconds(20).toNanos(), 10_000),
        )
        .inOrder()
    }
  }

  private suspend fun createReport(
    simulator: ReportingUserSimulator,
    createTimeoutOverride: Duration? = null,
  ) =
    simulator.createBasicReportOverEventGroups(
      runId = "timeout-test",
      reportTitle = "timeout test",
      campaignGroupDisplayName = "campaign",
      eventGroupReferenceIds = setOf("reference"),
      eventGroupEntityTypes = setOf("ad"),
      reportStart = LocalDate.of(2025, 1, 1),
      reportEnd = LocalDate.of(2025, 1, 2),
      qualificationFilters = emptyList(),
      createTimeoutOverride = createTimeoutOverride,
      buildResultGroupSpecs = { emptyList() },
    )

  private suspend fun withSimulator(
    test: suspend (ReportingUserSimulator, List<ObservedCall>) -> Unit
  ) {
    val eventGroupsClient = mock<EventGroupsGrpcKt.EventGroupsCoroutineStub>()
    whenever(eventGroupsClient.listEventGroups(any(), any()))
      .thenReturn(
        listEventGroupsResponse {
          eventGroups += eventGroup {
            name = "measurementConsumers/mc/eventGroups/eg"
            cmmsEventGroup = "dataProviders/dp/eventGroups/eg"
            eventGroupReferenceId = "reference"
          }
        }
      )
    val reportingSetsClient = mock<ReportingSetsGrpcKt.ReportingSetsCoroutineStub>()
    whenever(reportingSetsClient.createReportingSet(any(), any()))
      .thenReturn(reportingSet { name = "measurementConsumers/mc/reportingSets/campaign" })
    val calls = mutableListOf<ObservedCall>()
    val client =
      OkHttpClient.Builder()
        .readTimeout(Duration.ofSeconds(10))
        .callTimeout(Duration.ofSeconds(20))
        .addInterceptor { chain ->
          // Observe the actual boundary policy selected by the simulator, without clock races.
          val request = chain.request()
          calls +=
            ObservedCall(
              request.method,
              chain.call().timeout().timeoutNanos(),
              chain.readTimeoutMillis(),
            )
          Response.Builder()
            .request(request)
            .protocol(Protocol.HTTP_1_1)
            .code(200)
            .message("OK")
            .body(
              (if (request.method == "POST")
                  """{"name":"measurementConsumers/mc/basicReports/test"}"""
                else """{"state":"SUCCEEDED"}""")
                .toResponseBody("application/json".toMediaType())
            )
            .build()
        }
        .build()
    val simulator =
      ReportingUserSimulator(
        measurementConsumerName = "measurementConsumers/mc",
        dataProvidersClient = mock<DataProvidersGrpcKt.DataProvidersCoroutineStub>(),
        eventGroupsClient = eventGroupsClient,
        reportingSetsClient = reportingSetsClient,
        okHttpReportingClient = client,
        reportingGatewayScheme = "http",
        reportingGatewayHost = "test.invalid",
        reportingGatewayPort = 80,
        getReportingAccessToken = { "test-token" },
        modelLineName = "modelProviders/mp/modelSuites/ms/modelLines/ml",
        initialResultPollingDelay = Duration.ofMillis(1),
        maximumResultPollingDelay = Duration.ofMillis(1),
        basicReportCreateTimeout = Duration.ofSeconds(1),
      )
    test(simulator, calls)
  }
}
