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

import com.google.cloud.spanner.Struct
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.util.JsonFormat
import com.google.type.DayOfWeek
import com.google.type.date
import com.google.type.dateTime
import com.google.type.timeZone
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.testing.DashboardSqlTemplates.readSqlFile
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.gcloud.spanner.testing.UsingSpannerEmulator
import org.wfanet.measurement.internal.reporting.v2.BasicReportDetails
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.metricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.reportingImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.reportingInterval
import org.wfanet.measurement.internal.reporting.v2.resultGroupSpec
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.testing.Schemata

/**
 * Executes the BasicReport query that `requisition_overview.sql` pushes down to the reporting
 * Spanner database, with the `BasicReports` table replaced by fixture rows.
 *
 * The Spanner emulator does not support `TO_JSON` on proto columns, so each fixture carries the
 * proto3 JSON of a real [BasicReportDetails] in place of `TO_JSON(br.BasicReportDetails)`.
 * Spanner's `TO_JSON` of `BasicReportDetails` produces that same mapping. Everything else in the
 * query runs as deployed.
 */
@RunWith(JUnit4::class)
class RequisitionOverviewBasicReportQueryTest :
  UsingSpannerEmulator(Schemata.REPORTING_CHANGELOG_PATH) {

  /** The measurement-period date parts of one output row. */
  private data class Period(
    val startYear: String?,
    val startMonth: String?,
    val startDay: String?,
    val endYear: String?,
    val endMonth: String?,
    val endDay: String?,
  )

  @Test
  fun `start date is read from either report start field`() {
    val rows: Map<String, Struct> = runPushedDownQuery(PERIOD_FIXTURES)

    assertThat(rows.mapValues { (_, row) -> row.period() })
      .containsExactly(
        REPORT_START_DATE_TIME,
        Period("2026", "3", "1", "2026", "4", "1"),
        REPORT_START_DATE,
        Period("2026", "5", "2", "2026", "6", "2"),
        // The BasicReport's CreateTime is a column, not part of BasicReportDetails, so it cannot
        // fill in for a missing measurement start.
        NO_REPORT_START,
        Period(null, null, null, "2026", "8", "3"),
      )
  }

  @Test
  fun `metric frequencies list the frequency of each result group in order`() {
    val rows: Map<String, Struct> = runPushedDownQuery(RESULT_GROUP_FIXTURES)

    assertThat(rows.mapValues { (_, row) -> row.stringOrNull("ResultGroupMetricFrequencies") })
      .containsExactly(
        WEEKLY_THEN_TOTAL,
        "weekly,total",
        TOTAL_THEN_WEEKLY,
        "total,weekly",
        UNTITLED_THEN_TITLED,
        "weekly,total",
        PUNCTUATED_TITLES,
        "total,weekly",
        NO_RESULT_GROUPS,
        null,
      )
  }

  @Test
  fun `result group titles list titles in result group order`() {
    val rows: Map<String, Struct> = runPushedDownQuery(RESULT_GROUP_FIXTURES)

    assertThat(rows.mapValues { (_, row) -> row.stringOrNull("ResultGroupTitles") })
      .containsExactly(
        WEEKLY_THEN_TOTAL,
        "Weekly reach,Total reach",
        TOTAL_THEN_WEEKLY,
        "Total reach,Weekly reach",
        UNTITLED_THEN_TITLED,
        ",Total reach",
        PUNCTUATED_TITLES,
        "Reach, frequency,Weekly \"reach\"",
        NO_RESULT_GROUPS,
        null,
      )
  }

  @Test
  fun `impression qualification filters prefer the effective filters`() {
    val rows: Map<String, Struct> = runPushedDownQuery(FILTER_FIXTURES)

    assertThat(rows.mapValues { (_, row) -> row.stringOrNull("ImpressionQualificationFilters") })
      .containsExactly(
        // The client relied on the default filters, so only the effective filters are set.
        DEFAULT_FILTERS,
        """[{"externalImpressionQualificationFilterId":"ami"},""" +
          """{"externalImpressionQualificationFilterId":"mrc"}]""",
        // The server added the default AMI filter to the supplied MRC filter.
        EXPLICIT_AND_EFFECTIVE_FILTERS,
        """[{"externalImpressionQualificationFilterId":"ami"},""" +
          """{"externalImpressionQualificationFilterId":"mrc"}]""",
        // BasicReports created before effective filters existed fall back to the supplied filters.
        EXPLICIT_FILTERS_ONLY,
        """[{"externalImpressionQualificationFilterId":"ami"}]""",
        NO_FILTERS,
        null,
      )
  }

  /** Runs the pushed-down query over [fixtures] and returns each output row by report ID. */
  private fun runPushedDownQuery(fixtures: Map<String, BasicReportDetails>): Map<String, Struct> =
    runBlocking {
      val rows: List<Struct> =
        spannerDatabase.databaseClient
          .singleUse()
          .executeQuery(statement(withFixtures(PUSHED_DOWN_QUERY, fixtures)))
          .toList()
      rows.associateBy { it.getString("ExternalReportId") }
    }

  private fun Struct.period() =
    Period(
      stringOrNull("ReportStartYear"),
      stringOrNull("ReportStartMonth"),
      stringOrNull("ReportStartDay"),
      stringOrNull("ReportEndYear"),
      stringOrNull("ReportEndMonth"),
      stringOrNull("ReportEndDay"),
    )

  private fun Struct.stringOrNull(column: String): String? =
    if (isNull(column)) null else getString(column)

  companion object {
    private const val REPORT_START_DATE_TIME = "report-start-date-time"
    private const val REPORT_START_DATE = "report-start-date"
    private const val NO_REPORT_START = "no-report-start"

    private const val WEEKLY_THEN_TOTAL = "weekly-then-total"
    private const val TOTAL_THEN_WEEKLY = "total-then-weekly"
    private const val UNTITLED_THEN_TITLED = "untitled-then-titled"
    private const val PUNCTUATED_TITLES = "punctuated-titles"
    private const val NO_RESULT_GROUPS = "no-result-groups"

    private const val DEFAULT_FILTERS = "default-filters"
    private const val EXPLICIT_AND_EFFECTIVE_FILTERS = "explicit-and-effective-filters"
    private const val EXPLICIT_FILTERS_ONLY = "explicit-filters-only"
    private const val NO_FILTERS = "no-filters"

    private const val TABLE = "FROM BasicReports br"
    private const val DETAILS_JSON = "TO_JSON(br.BasicReportDetails)"

    private val WEEKLY = metricFrequencySpec { weekly = DayOfWeek.WEDNESDAY }
    private val TOTAL = metricFrequencySpec { total = true }

    private val AMI = reportingImpressionQualificationFilter {
      externalImpressionQualificationFilterId = "ami"
    }
    private val MRC = reportingImpressionQualificationFilter {
      externalImpressionQualificationFilterId = "mrc"
    }

    /**
     * BasicReport details keyed by report ID. One sets each member of the `report_start_time` oneof
     * and one sets neither.
     */
    private val PERIOD_FIXTURES: Map<String, BasicReportDetails> =
      mapOf(
        REPORT_START_DATE_TIME to
          basicReportDetails {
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
          },
        REPORT_START_DATE to
          basicReportDetails {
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
          },
        NO_REPORT_START to
          basicReportDetails {
            reportingInterval = reportingInterval {
              reportEnd = date {
                year = 2026
                month = 8
                day = 3
              }
            }
          },
      )

    /**
     * BasicReport details keyed by report ID, with result groups using each member of the
     * `MetricFrequencySpec.selector` oneof in both orders, one untitled result group, titles with
     * commas and quotes, and none at all.
     */
    private val RESULT_GROUP_FIXTURES: Map<String, BasicReportDetails> =
      mapOf(
        WEEKLY_THEN_TOTAL to
          basicReportDetails {
            resultGroupSpecs += resultGroupSpec {
              title = "Weekly reach"
              metricFrequency = WEEKLY
            }
            resultGroupSpecs += resultGroupSpec {
              title = "Total reach"
              metricFrequency = TOTAL
            }
          },
        TOTAL_THEN_WEEKLY to
          basicReportDetails {
            resultGroupSpecs += resultGroupSpec {
              title = "Total reach"
              metricFrequency = TOTAL
            }
            resultGroupSpecs += resultGroupSpec {
              title = "Weekly reach"
              metricFrequency = WEEKLY
            }
          },
        UNTITLED_THEN_TITLED to
          basicReportDetails {
            resultGroupSpecs += resultGroupSpec { metricFrequency = WEEKLY }
            resultGroupSpecs += resultGroupSpec {
              title = "Total reach"
              metricFrequency = TOTAL
            }
          },
        PUNCTUATED_TITLES to
          basicReportDetails {
            resultGroupSpecs += resultGroupSpec {
              title = "Reach, frequency"
              metricFrequency = TOTAL
            }
            resultGroupSpecs += resultGroupSpec {
              title = "Weekly \"reach\""
              metricFrequency = WEEKLY
            }
          },
        NO_RESULT_GROUPS to basicReportDetails { title = "no result groups" },
      )

    /**
     * BasicReport details keyed by report ID, covering each combination of supplied and effective
     * impression qualification filters.
     */
    private val FILTER_FIXTURES: Map<String, BasicReportDetails> =
      mapOf(
        DEFAULT_FILTERS to
          basicReportDetails {
            effectiveImpressionQualificationFilters += AMI
            effectiveImpressionQualificationFilters += MRC
          },
        EXPLICIT_AND_EFFECTIVE_FILTERS to
          basicReportDetails {
            impressionQualificationFilters += MRC
            effectiveImpressionQualificationFilters += AMI
            effectiveImpressionQualificationFilters += MRC
          },
        EXPLICIT_FILTERS_ONLY to basicReportDetails { impressionQualificationFilters += AMI },
        NO_FILTERS to basicReportDetails { title = "no filters" },
      )

    /**
     * The BasicReport query `requisition_overview.sql` pushes to reporting Spanner, lifted verbatim
     * from the Terraform template so the test exercises production SQL rather than a copy.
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

    /**
     * Returns [query] reading [fixtures] instead of the `BasicReports` table, with each fixture's
     * details as a JSON value where the query converts the proto column.
     */
    private fun withFixtures(query: String, fixtures: Map<String, BasicReportDetails>): String {
      check(query.contains(TABLE)) { "Expected the query to read $TABLE" }
      check(query.contains(DETAILS_JSON)) { "Expected the query to read $DETAILS_JSON" }
      val printer = JsonFormat.printer().omittingInsignificantWhitespace()
      val rows =
        fixtures.entries.withIndex().joinToString("\n  UNION ALL\n  ") { (index, entry) ->
          // Escape backslashes before quotes so the JSON survives the SQL string literal.
          val json = printer.print(entry.value).replace("\\", "\\\\").replace("'", "\\'")
          "SELECT ${index + 1} AS BasicReportId, 4 AS State, '${entry.key}' AS ExternalReportId, " +
            "JSON '$json' AS BasicReportDetails"
        }
      return query
        .replace(DETAILS_JSON, "br.BasicReportDetails")
        .replace(TABLE, "FROM (\n  $rows\n) br")
    }
  }
}
