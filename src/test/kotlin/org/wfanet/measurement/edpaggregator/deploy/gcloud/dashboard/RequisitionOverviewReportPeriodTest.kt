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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard

import com.google.common.truth.Truth.assertThat
import com.google.gson.JsonElement
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import com.google.protobuf.util.JsonFormat
import com.google.type.date
import com.google.type.dateTime
import com.google.type.timeZone
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.testing.DashboardSqlTemplates.readSqlFile
import org.wfanet.measurement.internal.reporting.v2.BasicReportDetails
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.reportingInterval

/**
 * Evaluates the measurement-period expressions that `requisition_overview.sql` pushes down to the
 * reporting Spanner database against the JSON of real [BasicReportDetails] messages.
 *
 * The Spanner emulator does not support `TO_JSON` on proto columns, so the expressions cannot be
 * executed locally. Spanner's `TO_JSON` of `BasicReportDetails` produces the proto3 JSON mapping
 * that [JsonFormat] prints, so this test applies each expression's JSON paths, in `COALESCE` order,
 * to that JSON.
 */
@RunWith(JUnit4::class)
class RequisitionOverviewReportPeriodTest {

  /** The measurement-period date parts read for one BasicReport. */
  private data class Period(
    val startYear: String?,
    val startMonth: String?,
    val startDay: String?,
    val endYear: String?,
    val endMonth: String?,
    val endDay: String?,
  )

  @Test
  fun `start is read from reportStart when the report uses a DateTime`() {
    val details = basicReportDetails {
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2026
          month = 3
          day = 1
          hours = 5
          timeZone = timeZone { id = "America/New_York" }
        }
        reportEnd = date {
          year = 2026
          month = 4
          day = 1
        }
      }
    }

    assertThat(readPeriod(details)).isEqualTo(Period("2026", "3", "1", "2026", "4", "1"))
  }

  @Test
  fun `start is read from reportStartDate when the report uses a Date`() {
    val details = basicReportDetails {
      reportingInterval = reportingInterval {
        reportStartDate = date {
          year = 2026
          month = 5
          day = 2
        }
        reportEnd = date {
          year = 2026
          month = 6
          day = 2
        }
      }
    }

    assertThat(readPeriod(details)).isEqualTo(Period("2026", "5", "2", "2026", "6", "2"))
  }

  @Test
  fun `start stays NULL when the report sets neither start field`() {
    // The BasicReport's CreateTime is a column, not part of BasicReportDetails, so it cannot fill
    // in for a missing measurement start.
    val details = basicReportDetails {
      reportingInterval = reportingInterval {
        reportEnd = date {
          year = 2026
          month = 8
          day = 3
        }
      }
    }

    assertThat(readPeriod(details)).isEqualTo(Period(null, null, null, "2026", "8", "3"))
  }

  private fun readPeriod(details: BasicReportDetails): Period {
    val json: JsonObject = JsonParser.parseString(JsonFormat.printer().print(details)).asJsonObject
    return Period(
      evaluate("ReportStartYear", json),
      evaluate("ReportStartMonth", json),
      evaluate("ReportStartDay", json),
      evaluate("ReportEndYear", json),
      evaluate("ReportEndMonth", json),
      evaluate("ReportEndDay", json),
    )
  }

  /**
   * Returns the value of the pushed-down column [alias] for [json]: the first of its JSON paths
   * that is present, as `COALESCE(JSON_VALUE(...), ...)` returns.
   */
  private fun evaluate(alias: String, json: JsonObject): String? =
    jsonPaths(alias).firstNotNullOfOrNull { path -> valueAt(json, path) }

  private fun valueAt(json: JsonObject, path: List<String>): String? {
    var node: JsonElement = json
    for (field in path) {
      node = (node as? JsonObject)?.get(field) ?: return null
    }
    return if (node.isJsonPrimitive) node.asString else null
  }

  companion object {
    /**
     * The BasicReport query `requisition_overview.sql` pushes to reporting Spanner, lifted verbatim
     * from the Terraform template so the test reads production SQL rather than a copy.
     */
    private val PUSHED_DOWN_QUERY: String by lazy {
      val template = readSqlFile("requisition_overview.sql")
      val connectionIndex = template.indexOf("reporting-conn")
      check(connectionIndex >= 0) { "reporting-conn not found in requisition_overview.sql" }
      val start = template.indexOf("'''", connectionIndex)
      check(start >= 0) { "pushed-down query not found after the connection reference" }
      val end = template.indexOf("'''", start + 3)
      check(end >= 0) { "pushed-down query is not terminated" }
      template.substring(start + 3, end)
    }

    private val JSON_PATH = Regex("""'\$\.([\w.]+)'""")

    /**
     * Returns the JSON paths in the select expression for [alias], in order. The expression spans
     * from the end of the previous select item to `AS <alias>`.
     */
    private fun jsonPaths(alias: String): List<List<String>> {
      val aliasIndex = PUSHED_DOWN_QUERY.indexOf(" AS $alias,")
      check(aliasIndex >= 0) { "$alias not found in the pushed-down query" }
      val expressionStart =
        Regex(""" AS \w+,""").findAll(PUSHED_DOWN_QUERY.substring(0, aliasIndex)).last().range.last
      val paths =
        JSON_PATH.findAll(PUSHED_DOWN_QUERY.substring(expressionStart, aliasIndex))
          .map { it.groupValues[1].split('.') }
          .toList()
      check(paths.isNotEmpty()) { "No JSON paths found for $alias" }
      return paths
    }
  }
}
