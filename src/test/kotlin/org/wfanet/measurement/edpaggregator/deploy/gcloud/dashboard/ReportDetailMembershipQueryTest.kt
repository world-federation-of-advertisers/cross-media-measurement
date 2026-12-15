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
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ListValue
import com.google.protobuf.NullValue
import com.google.protobuf.Struct as JsonStruct
import com.google.protobuf.Value as JsonValue
import com.google.protobuf.util.JsonFormat
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.testing.DashboardSqlTemplates.readSqlFile
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.gcloud.spanner.testing.UsingSpannerEmulator
import org.wfanet.measurement.internal.reporting.v2.BasicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.ResultGroup
import org.wfanet.measurement.internal.reporting.v2.ResultGroup.MetricMetadata.ReportingUnitComponentSummary
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.testing.Schemata

/**
 * Executes the production membership CTEs with synthetic federated inputs in Spanner GoogleSQL. The
 * Reporting Spanner projection reads real proto parameters. Campaign Group recursion executes
 * separately against Postgres in [ReportDetailCampaignGroupQueryTest]. This does not validate
 * BigQuery federation or the final dashboard MERGE.
 */
@RunWith(JUnit4::class)
class ReportDetailMembershipQueryTest : UsingSpannerEmulator(Schemata.REPORTING_CHANGELOG_PATH) {
  private data class Report(
    val id: String = "report-1",
    val consumer: String = "mc-alpha",
    val campaignGroup: String = "missing-group",
    val details: BasicReportResultDetails = BasicReportResultDetails.getDefaultInstance(),
    val state: Int = 4,
  )

  private data class Membership(
    val consumer: String = "mc-alpha",
    val report: String = "report-1",
    val provider: String?,
    val eventGroup: String?,
    val source: String = "RECORDED_RESULTS",
    val unresolved: Boolean = false,
  )

  @Test
  fun `recorded campaigns resolve without any ReportingSet references`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-1")))))
      .containsExactly(Membership(provider = "dp-a", eventGroup = "eg-1"))
  }

  @Test
  fun `recorded membership takes precedence over a broader Campaign Group`() {
    assertThat(
        resolve(Report(campaignGroup = "broad-group", details = details(component("dp-a", "eg-1"))))
      )
      .containsExactly(Membership(provider = "dp-a", eventGroup = "eg-1"))
  }

  @Test
  fun `blank provider resolves by unique ownership in the report directory`() {
    assertThat(resolve(Report(details = details(component("", "eg-1")))))
      .containsExactly(Membership(provider = "dp-a", eventGroup = "eg-1"))
  }

  @Test
  fun `ambiguous ownership remains unresolved without broad Campaign Group fallback`() {
    assertThat(
        resolve(Report(campaignGroup = "broad-group", details = details(component("", "eg-dup"))))
      )
      .containsExactly(Membership(provider = null, eventGroup = null, unresolved = true))
  }

  @Test
  fun `known provider distinguishes EventGroup IDs shared by providers`() {
    assertThat(resolve(Report(details = details(component("dp-b", "eg-dup")))))
      .containsExactly(Membership(provider = "dp-b", eventGroup = "eg-dup"))
  }

  @Test
  fun `foreign consumer reference cannot supply campaign metadata`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-1", consumer = "mc-beta")))))
      .containsExactly(Membership(provider = "dp-a", eventGroup = null, unresolved = true))
  }

  @Test
  fun `omitted consumer uses only the report owner's directory`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-1", consumer = "")))))
      .containsExactly(Membership(provider = "dp-a", eventGroup = "eg-1"))
  }

  @Test
  fun `another consumer's directory cannot resolve an unknown EventGroup`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-beta")))))
      .containsExactly(Membership(provider = "dp-a", eventGroup = null, unresolved = true))
  }

  @Test
  fun `incorrect populated provider is preserved only as an unresolved diagnostic`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-3")))))
      .containsExactly(Membership(provider = "dp-a", eventGroup = null, unresolved = true))
  }

  @Test
  fun `one broken provider does not hide another provider's recorded campaigns`() {
    assertThat(
        resolve(Report(details = details(component("dp-a", "eg-1"), component("dp-b", "unknown"))))
      )
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1"),
        Membership(provider = "dp-b", eventGroup = null, unresolved = true),
      )
  }

  @Test
  fun `valid references survive another unresolved EventGroup in the same component`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-1", "unknown")))))
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1"),
        Membership(provider = "dp-a", eventGroup = null, unresolved = true),
      )
  }

  @Test
  fun `partial scopes and repeated weekly summaries produce distinct campaign associations`() {
    val first = result(component("dp-a", "eg-1", "eg-1"), component("dp-b", "eg-3"))
    val second = result(component("dp-a", "eg-2"))
    val reportDetails =
      BasicReportResultDetails.newBuilder()
        .addResultGroups(
          ResultGroup.newBuilder().addResults(first).addResults(second).addResults(first)
        )
        .addResultGroups(ResultGroup.newBuilder().addResults(second))
        .build()
    assertThat(resolve(Report(details = reportDetails)))
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1"),
        Membership(provider = "dp-a", eventGroup = "eg-2"),
        Membership(provider = "dp-b", eventGroup = "eg-3"),
      )
  }

  @Test
  fun `an empty component remains a diagnostic when other recorded memberships exist`() {
    assertThat(resolve(Report(details = details(component("dp-a", "eg-1"), component("dp-b")))))
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1"),
        Membership(provider = "dp-b", eventGroup = null, unresolved = true),
      )
  }

  @Test
  fun `absent saved summaries retain Campaign Group membership`() {
    assertThat(resolve(Report(campaignGroup = "broad-group")))
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1", source = "CAMPAIGN_GROUP"),
        Membership(provider = "dp-a", eventGroup = "eg-2", source = "CAMPAIGN_GROUP"),
        Membership(provider = "dp-b", eventGroup = "eg-3", source = "CAMPAIGN_GROUP"),
      )
  }

  @Test
  fun `summaries containing only ReportingSet IDs retain Campaign Group membership`() {
    val summary = component("dp-a").toBuilder().setExternalReportingSetId("component-set").build()
    assertThat(resolve(Report(campaignGroup = "broad-group", details = details(summary))))
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1", source = "CAMPAIGN_GROUP"),
        Membership(provider = "dp-a", eventGroup = "eg-2", source = "CAMPAIGN_GROUP"),
        Membership(provider = "dp-b", eventGroup = "eg-3", source = "CAMPAIGN_GROUP"),
      )
  }

  @Test
  fun `absent summaries and missing Campaign Group leave a platform diagnostic`() {
    assertThat(resolve(Report()))
      .containsExactly(
        Membership(provider = null, eventGroup = null, source = "CAMPAIGN_GROUP", unresolved = true)
      )
  }

  @Test
  fun `Campaign Group IDs shared by consumers remain scoped`() {
    assertThat(resolve(Report(consumer = "mc-beta", campaignGroup = "broad-group")))
      .containsExactly(
        Membership(
          consumer = "mc-beta",
          provider = "dp-a",
          eventGroup = "eg-beta",
          source = "CAMPAIGN_GROUP",
        )
      )
  }

  @Test
  fun `report IDs shared by consumers do not mix saved memberships`() {
    assertThat(
        resolve(
          Report(details = details(component("dp-a", "eg-1"))),
          Report(
            consumer = "mc-beta",
            details = details(component("dp-a", "eg-beta", consumer = "mc-beta")),
          ),
        )
      )
      .containsExactly(
        Membership(provider = "dp-a", eventGroup = "eg-1"),
        Membership(consumer = "mc-beta", provider = "dp-a", eventGroup = "eg-beta"),
      )
  }

  @Test
  fun `failed and invalid reports remain included while nonterminal reports are excluded`() {
    assertThat(
        resolve(
            Report(id = "failed", campaignGroup = "broad-group", state = 5),
            Report(id = "invalid", campaignGroup = "broad-group", state = 6),
            Report(id = "pending", campaignGroup = "broad-group", state = 2),
          )
          .map { it.report }
          .toSet()
      )
      .containsExactly("failed", "invalid")
  }

  @Test
  fun `stacked order and incomplete vectors do not affect campaign membership`() {
    val result = result(component("dp-b", "eg-3"), component("", "eg-1")).toBuilder()
    result.metricSetBuilder.reportingUnitBuilder.addStackedIncrementalReach(51337)
    val reportDetails =
      BasicReportResultDetails.newBuilder()
        .addResultGroups(ResultGroup.newBuilder().addResults(result))
        .build()
    assertThat(resolve(Report(details = reportDetails)))
      .containsExactly(
        Membership(provider = "dp-b", eventGroup = "eg-3"),
        Membership(provider = "dp-a", eventGroup = "eg-1"),
      )
    val projected = runBlocking {
      serializeMemberships(
        projectReports(listOf(Report(details = reportDetails)))
          .single()
          .getStructList("RecordedEventGroups")
      )
    }
    assertThat(projected).contains("eg-1")
    assertThat(projected).doesNotContain("51337")
    assertThat(projected).doesNotContain("stackedIncrementalReach")
    assertThat(projected).doesNotContain("metricSet")
    assertThat(projected).doesNotContain("externalReportingSetId")
  }

  private fun resolve(vararg reports: Report): Set<Membership> = runBlocking {
    val projectedReports = projectReports(reports.toList())
    if (projectedReports.isEmpty()) return@runBlocking emptySet()
    val template = readSqlFile("report_detail.sql")
    val start = template.indexOf("WITH basic_reports AS (")
    val end = template.indexOf("\n%{ if include_platform_columns }", start)
    check(start >= 0 && end > start)
    val ctes = template.substring(start, end)
    val reportRows =
      projectedReports.indices.joinToString("\nUNION ALL\n") { index ->
        "SELECT " + REPORT_COLUMNS.joinToString(", ") { name -> "@${name}_$index AS $name" }
      }
    val query =
      EXTERNAL_QUERY.replace(ctes) { match ->
        when (match.groupValues[1]) {
          "reporting-conn" -> reportRows
          "reporting-postgres-conn" ->
            if (match.groupValues[2].contains("WITH RECURSIVE")) CAMPAIGN_GROUPS else EVENT_GROUPS
          else -> error("Unexpected connection ${match.groupValues[1]}")
        }
      } + "\nSELECT * FROM memberships"
    spannerDatabase.databaseClient
      .singleUse()
      .executeQuery(
        statement(query) {
          for ((index, report) in projectedReports.withIndex()) {
            for (name in REPORT_COLUMNS) {
              if (name == "RecordedEventGroups") {
                bind("${name}_$index").to(serializeMemberships(report.getStructList(name)))
              } else {
                bind("${name}_$index").to(report.getValue(name))
              }
            }
          }
        }
      )
      .toList()
      .map { row ->
        Membership(
          consumer = row.getString("CmmsMeasurementConsumerId"),
          report = row.getString("ExternalReportId"),
          provider = row.stringOrNull("CmmsDataProvider"),
          eventGroup = row.stringOrNull("CmmsEventGroupId"),
          source = row.getString("MembershipSource"),
          unresolved = !row.isNull("UnresolvedMembership"),
        )
      }
      .toSet()
  }

  private suspend fun projectReports(reports: List<Report>): List<Struct> {
    // Only the unsupported serialization is removed; the production field extraction executes.
    val query =
      withFixtureTables(externalQueries().first().groupValues[2], reports)
        .replace("TO_JSON_STRING(ARRAY(", "ARRAY(")
        .replace(")) AS RecordedEventGroups", ") AS RecordedEventGroups")
    return spannerDatabase.databaseClient
      .singleUse()
      .executeQuery(
        statement(query) {
          for ((index, report) in reports.withIndex()) {
            bind("result_details_$index").to(Value.protoMessage(report.details))
          }
        }
      )
      .toList()
  }

  private fun serializeMemberships(rows: List<Struct>): String {
    val array = ListValue.newBuilder()
    for (row in rows) {
      val json = JsonStruct.newBuilder()
      for (field in row.type.structFields) {
        val value =
          if (row.isNull(field.name)) {
            JsonValue.newBuilder().setNullValue(NullValue.NULL_VALUE).build()
          } else {
            JsonValue.newBuilder().setStringValue(row.getString(field.name)).build()
          }
        json.putFields(field.name, value)
      }
      array.addValues(JsonValue.newBuilder().setStructValue(json))
    }
    return JsonFormat.printer().omittingInsignificantWhitespace().print(array)
  }

  private fun Struct.stringOrNull(column: String): String? =
    if (isNull(column)) null else getString(column)

  private fun externalQueries(): List<MatchResult> =
    EXTERNAL_QUERY.findAll(readSqlFile("report_detail.sql")).toList()

  private fun withFixtureTables(query: String, reports: List<Report>): String {
    val rows =
      reports
        .mapIndexed { index, report ->
          val consumerId = if (report.consumer == "mc-alpha") 1 else 2
          "SELECT $consumerId AS MeasurementConsumerId, '${report.id}' AS ExternalBasicReportId, " +
            "'${report.id}' AS ExternalReportId, '${report.campaignGroup}' AS ExternalCampaignGroupId, " +
            "${report.state} AS State, TIMESTAMP '2026-01-01T00:00:00Z' AS CreateTime, " +
            "@result_details_$index AS BasicReportResultDetails"
        }
        .joinToString("\nUNION ALL\n")
    return query
      .replace("FROM BasicReports br", "FROM ($rows) br")
      .replace("JOIN MeasurementConsumers mc", "JOIN ($CONSUMERS) mc")
  }

  @Suppress("DEPRECATION") // Legacy membership is the input under test.
  private fun component(
    provider: String,
    vararg eventGroups: String,
    consumer: String = "mc-alpha",
  ): ReportingUnitComponentSummary =
    ReportingUnitComponentSummary.newBuilder()
      .setCmmsDataProviderId(provider)
      .addAllEventGroupSummaries(
        eventGroups.map { eventGroup ->
          ReportingUnitComponentSummary.EventGroupSummary.newBuilder()
            .setCmmsMeasurementConsumerId(consumer)
            .setCmmsEventGroupId(eventGroup)
            .build()
        }
      )
      .build()

  private fun result(vararg components: ReportingUnitComponentSummary): ResultGroup.Result {
    val result = ResultGroup.Result.newBuilder()
    result.metadataBuilder.reportingUnitSummaryBuilder.addAllReportingUnitComponentSummary(
      components.toList()
    )
    return result.build()
  }

  private fun details(vararg components: ReportingUnitComponentSummary): BasicReportResultDetails =
    BasicReportResultDetails.newBuilder()
      .addResultGroups(ResultGroup.newBuilder().addResults(result(*components)))
      .build()

  companion object {
    private val REPORT_COLUMNS =
      listOf(
        "CmmsMeasurementConsumerId",
        "ExternalBasicReportId",
        "ExternalReportId",
        "ExternalCampaignGroupId",
        "State",
        "CreateTime",
        "RecordedEventGroups",
      )

    private val EXTERNAL_QUERY =
      Regex(
        "SELECT\\s+\\*\\s+FROM\\s+EXTERNAL_QUERY\\(\\s*'[^']*/connections/([^']+)',\\s*'''(.*?)'''\\)",
        RegexOption.DOT_MATCHES_ALL,
      )
    private const val CONSUMERS =
      "SELECT 1 AS MeasurementConsumerId, 'mc-alpha' AS CmmsMeasurementConsumerId UNION ALL SELECT 2, 'mc-beta'"
    private const val EVENT_GROUPS =
      """
      SELECT 'mc-alpha' AS CmmsMeasurementConsumerId, 'dp-a' AS CmmsDataProvider, 'eg-1' AS CmmsEventGroupId
      UNION ALL SELECT 'mc-alpha', 'dp-a', 'eg-2'
      UNION ALL SELECT 'mc-alpha', 'dp-b', 'eg-3'
      UNION ALL SELECT 'mc-alpha', 'dp-a', 'eg-dup'
      UNION ALL SELECT 'mc-alpha', 'dp-b', 'eg-dup'
      UNION ALL SELECT 'mc-beta', 'dp-a', 'eg-beta'
    """
    private const val CAMPAIGN_GROUPS =
      """
      SELECT 'mc-alpha' AS CmmsMeasurementConsumerId, 'broad-group' AS ExternalCampaignGroupId, 'dp-a' AS CmmsDataProvider, 'eg-1' AS CmmsEventGroupId
      UNION ALL SELECT 'mc-alpha', 'broad-group', 'dp-a', 'eg-2'
      UNION ALL SELECT 'mc-alpha', 'broad-group', 'dp-b', 'eg-3'
      UNION ALL SELECT 'mc-beta', 'broad-group', 'dp-a', 'eg-beta'
    """
  }
}
