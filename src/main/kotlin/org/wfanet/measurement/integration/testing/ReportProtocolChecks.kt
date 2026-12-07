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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.util.Timestamps
import java.util.concurrent.TimeUnit
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.Report
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.listReportsRequest

/**
 * Verifies each public Measurement uses the expected protocol for its type and participant count.
 */
object ReportProtocolChecks {
  /**
   * Finds the Measurements of the one Report created by BasicReports.CreateBasicReport.
   *
   * The fixture creates a unique BasicReport once; no other Report references its name. This lookup
   * relies on that test invariant, rather than proving arbitrary Report ownership.
   *
   * Filter by the owning BasicReport before assembling metric results, so overlapping suites do not
   * hydrate one another's large Reports. One deadline bounds the entire paginated lookup.
   */
  suspend fun measurementNames(report: BasicReport, reports: ReportsCoroutineStub): List<String> {
    val lookup = reports.withDeadlineAfter(90, TimeUnit.SECONDS)
    var pageToken = ""
    val tokens = mutableSetOf<String>()
    do {
      val page =
        lookup.listReports(
          listReportsRequest {
            parent = report.name.substringBeforeLast("/basicReports/")
            pageSize = 1
            filter = "basic_report == \"${report.name}\""
            this.pageToken = pageToken
          }
        )
      for (underlying in page.reportsList) {
        // ListReports is newest-first; Reports predating the BasicReport cannot belong to it.
        check(Timestamps.compare(underlying.createTime, report.createTime) >= 0) {
          "No Report linked to " + report.name
        }
        if (underlying.basicReport != report.name) continue
        check(underlying.state == Report.State.SUCCEEDED) { "Linked Report is not SUCCEEDED" }
        val names =
          underlying.metricCalculationResultsList
            .flatMap { it.resultAttributesList }
            .flatMap { it.metricResult.cmmsMeasurementsList }
            .distinct()
        check(names.isNotEmpty()) { "No Measurements linked to " + report.name }
        return names
      }
      pageToken = page.nextPageToken
      check(pageToken.isEmpty() || tokens.add(pageToken)) { "Repeated Reports page token" }
    } while (pageToken.isNotEmpty())
    error("No Report linked to " + report.name)
  }

  fun verify(measurements: List<Measurement>, crossPublisherProtocol: ProtocolCase) {
    for (measurement in measurements) {
      assertThat(measurement.state).isEqualTo(Measurement.State.SUCCEEDED)
      val spec = measurement.measurementSpec.message.unpack(MeasurementSpec::class.java)
      val multiParty =
        measurement.dataProvidersCount > 1 && (spec.hasReach() || spec.hasReachAndFrequency())
      val expected = if (multiParty) crossPublisherProtocol else ProtocolCase.DIRECT
      assertThat(measurement.protocolConfig.protocolsList.map { it.protocolCase })
        .containsExactly(expected)
    }
  }
}
