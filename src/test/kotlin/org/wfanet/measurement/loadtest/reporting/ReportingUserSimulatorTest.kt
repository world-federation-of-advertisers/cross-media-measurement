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
import com.sun.net.httpserver.HttpServer
import java.io.IOException
import java.net.InetSocketAddress
import java.time.Duration
import java.time.LocalDate
import java.util.concurrent.Executors
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import okhttp3.OkHttpClient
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
  @Test
  fun `create timeout covers a response body that keeps arriving`(): Unit = runBlocking {
    withServer(slowCreateBody = true, slowPoll = false) { simulator ->
      // Every chunk arrives sooner than the read timeout; only the whole-call deadline fails.
      assertFailsWith<IOException> { createReport(simulator) }
    }
  }

  @Test
  fun `create timeout does not shorten result polling`(): Unit = runBlocking {
    withServer(slowCreateBody = false, slowPoll = true) { simulator ->
      assertThat(createReport(simulator).state).isEqualTo(BasicReport.State.SUCCEEDED)
    }
  }

  private suspend fun createReport(simulator: ReportingUserSimulator) =
    simulator.createBasicReportOverEventGroups(
      runId = "timeout-test",
      reportTitle = "timeout test",
      campaignGroupDisplayName = "campaign",
      eventGroupReferenceIds = setOf("reference"),
      eventGroupEntityTypes = setOf("ad"),
      reportStart = LocalDate.of(2025, 1, 1),
      reportEnd = LocalDate.of(2025, 1, 2),
      qualificationFilters = emptyList(),
      buildResultGroupSpecs = { emptyList() },
    )

  private suspend fun withServer(
    slowCreateBody: Boolean,
    slowPoll: Boolean,
    test: suspend (ReportingUserSimulator) -> Unit,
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
    val executor = Executors.newCachedThreadPool()
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.executor = executor
    server.createContext("/") { exchange ->
      try {
        exchange.requestBody.use { it.readBytes() }
        val create = exchange.requestMethod == "POST"
        val body = if (create) "{\"title\":\"${"x".repeat(600)}\"}" else "{\"state\":\"SUCCEEDED\"}"
        val bytes = body.toByteArray()
        if (!create && slowPoll) Thread.sleep(1500)
        exchange.responseHeaders.set("Content-Type", "application/json")
        exchange.sendResponseHeaders(200, bytes.size.toLong())
        exchange.responseBody.use { response ->
          if (create && slowCreateBody) {
            for (chunk in bytes.toList().chunked(20)) {
              response.write(chunk.toByteArray())
              response.flush()
              Thread.sleep(100)
            }
          } else response.write(bytes)
        }
      } catch (_: IOException) {
        // The timed-out client closes its connection while the server is still streaming.
      } catch (_: InterruptedException) {
        Thread.currentThread().interrupt()
      } finally {
        exchange.close()
      }
    }
    server.start()
    try {
      val simulator =
        ReportingUserSimulator(
          measurementConsumerName = "measurementConsumers/mc",
          dataProvidersClient = mock<DataProvidersGrpcKt.DataProvidersCoroutineStub>(),
          eventGroupsClient = eventGroupsClient,
          reportingSetsClient = reportingSetsClient,
          okHttpReportingClient =
            OkHttpClient.Builder().readTimeout(Duration.ofSeconds(10)).build(),
          reportingGatewayScheme = "http",
          reportingGatewayHost = "127.0.0.1",
          reportingGatewayPort = server.address.port,
          getReportingAccessToken = { "test-token" },
          modelLineName = "modelProviders/mp/modelSuites/ms/modelLines/ml",
          initialResultPollingDelay = Duration.ofMillis(1),
          maximumResultPollingDelay = Duration.ofMillis(1),
          basicReportCreateTimeout = Duration.ofSeconds(1),
        )
      test(simulator)
    } finally {
      server.stop(0)
      executor.shutdownNow()
    }
  }
}
