/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.integration.testing

import com.google.protobuf.Any
import com.google.protobuf.Timestamp
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.ClientInterceptor
import io.grpc.ClientInterceptors
import io.grpc.Deadline
import io.grpc.MethodDescriptor
import io.grpc.Status
import io.grpc.StatusException
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.api.v2alpha.ProtocolConfigKt
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.measurement
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.protocolConfig
import org.wfanet.measurement.api.v2alpha.signedMessage
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.ListReportsRequest
import org.wfanet.measurement.reporting.v2alpha.ListReportsResponse
import org.wfanet.measurement.reporting.v2alpha.MetricResult
import org.wfanet.measurement.reporting.v2alpha.Report
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineImplBase
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineStub

class ReportProtocolChecksTest {
  private val parent = "measurementConsumers/mc"
  private val basicReport =
    BasicReport.newBuilder()
      .setName(parent + "/basicReports/test")
      .setCreateTime(Timestamp.newBuilder().setSeconds(100))
      .build()
  private val pages = mutableMapOf<String, ListReportsResponse>()
  private val listRequests = mutableListOf<ListReportsRequest>()
  private var listFailure: Status? = null
  private var inventory: List<Report>? = null

  @get:Rule
  val reportServer = GrpcTestServerRule {
    addService(
      object : ReportsCoroutineImplBase(Dispatchers.Unconfined) {
        override suspend fun listReports(request: ListReportsRequest): ListReportsResponse {
          listRequests += request
          listFailure?.let { throw it.asException() }
          inventory?.let { reports ->
            val selected =
              if (request.filter == "basic_report == \"${basicReport.name}\"") {
                reports.filter { it.basicReport == basicReport.name }
              } else {
                reports
              }
            check(selected.all { it.basicReport == basicReport.name }) {
              "Unrelated large Report reached metric assembly"
            }
            return ListReportsResponse.newBuilder().addAllReports(selected).build()
          }
          return pages.getValue(request.pageToken)
        }
      }
    )
  }

  private fun linkedReport(
    owner: String = basicReport.name,
    seconds: Long = 200,
    names: List<String> = listOf("A", "B", "A"),
    state: Report.State = Report.State.SUCCEEDED,
  ): Report =
    Report.newBuilder()
      .setName(parent + "/reports/report")
      .setBasicReport(owner)
      .setCreateTime(Timestamp.newBuilder().setSeconds(seconds))
      .setState(state)
      .addMetricCalculationResults(
        Report.MetricCalculationResult.newBuilder()
          .addResultAttributes(
            Report.MetricCalculationResult.ResultAttribute.newBuilder()
              .setMetricResult(MetricResult.newBuilder().addAllCmmsMeasurements(names))
          )
      )
      .build()

  private fun page(report: Report? = null, next: String = ""): ListReportsResponse =
    ListReportsResponse.newBuilder()
      .setNextPageToken(next)
      .apply { if (report != null) addReports(report) }
      .build()

  @Test
  fun lookupStopsAtOwnerAndDeduplicatesMeasurements() = runTest {
    pages[""] = page(linkedReport(), next = "historical")
    assertEquals(
      listOf("A", "B"),
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel)),
    )
    assertEquals(1, listRequests.size)
    assertEquals(parent, listRequests.single().parent)
  }

  @Test
  fun lookupFiltersBeforeAssemblingUnrelatedReports() = runTest {
    inventory =
      listOf(
        linkedReport(owner = parent + "/basicReports/other", names = listOf("unrelated")),
        linkedReport(),
      )

    assertEquals(
      listOf("A", "B"),
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel)),
    )

    assertEquals(1, listRequests.size)
  }

  @Test
  fun lookupSkipsNewerUnrelatedReports() = runTest {
    pages[""] = page(linkedReport(owner = parent + "/basicReports/other"), next = "owner")
    pages["owner"] = page(linkedReport())
    assertEquals(
      listOf("A", "B"),
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel)),
    )
    assertEquals(listOf("", "owner"), listRequests.map { it.pageToken })
  }

  @Test
  fun lookupUsesOneDeadlineAcrossPages() = runTest {
    pages[""] = page(linkedReport(owner = parent + "/basicReports/other"), next = "owner")
    pages["owner"] = page(linkedReport())
    val deadlines = mutableListOf<Deadline>()
    val channel =
      ClientInterceptors.intercept(
        reportServer.channel,
        object : ClientInterceptor {
          override fun <ReqT, RespT> interceptCall(
            method: MethodDescriptor<ReqT, RespT>,
            callOptions: CallOptions,
            next: Channel,
          ): ClientCall<ReqT, RespT> {
            deadlines += checkNotNull(callOptions.deadline)
            return next.newCall(method, callOptions)
          }
        },
      )
    assertEquals(
      listOf("A", "B"),
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(channel)),
    )
    assertEquals(2, deadlines.size)
    assertEquals(0, deadlines[0].compareTo(deadlines[1]))
    assertEquals(
      listOf("basic_report == \"${basicReport.name}\"", "basic_report == \"${basicReport.name}\""),
      listRequests.map { it.filter },
    )
  }

  @Test
  fun lookupStopsBeforeOlderHistory() = runTest {
    pages[""] = page(linkedReport(seconds = 99), next = "older")
    assertFailsWith<IllegalStateException> {
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel))
    }
    assertEquals(1, listRequests.size)
  }

  @Test
  fun lookupFollowsAnEmptyPageWithAToken() = runTest {
    pages[""] = page(next = "owner")
    pages["owner"] = page(linkedReport())
    assertEquals(
      listOf("A", "B"),
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel)),
    )
  }

  @Test
  fun lookupRejectsRepeatedPageTokens() = runTest {
    pages[""] = page(next = "loop")
    pages["loop"] = page(next = "loop")
    assertFailsWith<IllegalStateException> {
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel))
    }
    assertEquals(2, listRequests.size)
  }

  @Test
  fun lookupRejectsMissingOwner() = runTest {
    pages[""] = page()
    assertFailsWith<IllegalStateException> {
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel))
    }
  }

  @Test
  fun lookupRejectsOwnerWithoutMeasurements() = runTest {
    pages[""] = page(linkedReport(names = emptyList()))
    assertFailsWith<IllegalStateException> {
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel))
    }
  }

  @Test
  fun lookupRejectsUnfinishedOwner() = runTest {
    pages[""] = page(linkedReport(state = Report.State.RUNNING))
    assertFailsWith<IllegalStateException> {
      ReportProtocolChecks.measurementNames(basicReport, ReportsCoroutineStub(reportServer.channel))
    }
  }

  @Test
  fun lookupPropagatesRpcFailure() = runTest {
    listFailure = Status.UNAVAILABLE
    val failure =
      assertFailsWith<StatusException> {
        ReportProtocolChecks.measurementNames(
          basicReport,
          ReportsCoroutineStub(reportServer.channel),
        )
      }
    assertEquals(Status.Code.UNAVAILABLE, failure.status.code)
  }

  @Test
  fun `HMSS and TrusTEE both cover cross-publisher reach and frequency plus DIRECT`() {
    for (protocol in listOf(ProtocolCase.TRUS_TEE, ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE)) {
      ReportProtocolChecks.verify(
        listOf(
          value(3, protocol, measurementSpec { reach = MeasurementSpecKt.reach {} }),
          value(
            2,
            protocol,
            measurementSpec { reachAndFrequency = MeasurementSpecKt.reachAndFrequency {} },
          ),
          value(1, ProtocolCase.DIRECT, measurementSpec { reach = MeasurementSpecKt.reach {} }),
          value(
            3,
            ProtocolCase.DIRECT,
            measurementSpec { impression = MeasurementSpecKt.impression {} },
          ),
        ),
        protocol,
      )
    }
  }

  @Test
  fun `unexpected cross-publisher protocol fails`() {
    assertFailsWith<AssertionError> {
      ReportProtocolChecks.verify(
        listOf(
          value(3, ProtocolCase.TRUS_TEE, measurementSpec { reach = MeasurementSpecKt.reach {} })
        ),
        ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE,
      )
    }
  }

  @Test
  fun `single publisher using an MPC protocol fails`() {
    assertFailsWith<AssertionError> {
      ReportProtocolChecks.verify(
        listOf(
          value(1, ProtocolCase.TRUS_TEE, measurementSpec { reach = MeasurementSpecKt.reach {} })
        ),
        ProtocolCase.TRUS_TEE,
      )
    }
  }

  @Test
  fun `failed Measurement cannot pass protocol validation`() {
    assertFailsWith<AssertionError> {
      ReportProtocolChecks.verify(
        listOf(
          value(3, ProtocolCase.TRUS_TEE, measurementSpec { reach = MeasurementSpecKt.reach {} })
            .copy { state = Measurement.State.FAILED }
        ),
        ProtocolCase.TRUS_TEE,
      )
    }
  }

  private fun value(count: Int, protocol: ProtocolCase, spec: MeasurementSpec): Measurement =
    measurement {
      name = "measurementConsumers/mc/measurements/m"
      state = Measurement.State.SUCCEEDED
      measurementSpec = signedMessage { message = Any.pack(spec) }
      dataProviders +=
        (1..count).map { MeasurementKt.dataProviderEntry { key = "dataProviders/edp$it" } }
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            when (protocol) {
              ProtocolCase.DIRECT -> direct = ProtocolConfig.Direct.getDefaultInstance()
              ProtocolCase.TRUS_TEE -> trusTee = ProtocolConfig.TrusTee.getDefaultInstance()
              ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE ->
                honestMajorityShareShuffle =
                  ProtocolConfig.HonestMajorityShareShuffle.getDefaultInstance()
              else -> error("unsupported protocol")
            }
          }
      }
    }
}
