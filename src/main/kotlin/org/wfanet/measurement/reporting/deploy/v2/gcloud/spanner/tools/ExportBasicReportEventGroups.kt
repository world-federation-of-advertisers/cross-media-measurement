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

package org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.tools

import com.google.protobuf.Timestamp
import com.google.protobuf.util.Timestamps
import io.r2dbc.spi.ConnectionFactories
import java.io.Writer
import java.nio.file.Files
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.db.r2dbc.boundStatement
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import org.wfanet.measurement.gcloud.postgres.PostgresConnectionFactories
import org.wfanet.measurement.gcloud.postgres.PostgresFlags
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.SpannerFlags
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.gcloud.spanner.usingSpanner
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageTokenKt
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequestKt
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsPageToken
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.readBasicReports
import picocli.CommandLine

/** Exports candidate report associations for one provider without modifying either database. */
@CommandLine.Command(
  name = "ExportBasicReportEventGroups",
  description = ["Exports CSV report-to-EventGroup associations for one DataProvider. Read-only."],
  mixinStandardHelpOptions = true,
)
class ExportBasicReportEventGroups : Runnable {
  @CommandLine.Spec private lateinit var spec: CommandLine.Model.CommandSpec
  @CommandLine.Mixin private lateinit var spannerFlags: SpannerFlags
  @CommandLine.ArgGroup(exclusive = true, multiplicity = "1")
  private lateinit var postgresConnection: PostgresConnection

  @CommandLine.Option(
    names = ["--data-provider"],
    required = true,
    description = ["DataProvider resource name, e.g. dataProviders/provider-id."],
  )
  private lateinit var dataProvider: String

  @CommandLine.Option(
    names = ["--create-time-after"],
    description = ["Only export BasicReports created after this RFC 3339 timestamp."],
  )
  private var createTimeAfter: String? = null

  private class PostgresConnection {
    @CommandLine.ArgGroup(exclusive = false) var cloudSql: PostgresFlags? = null

    @CommandLine.Option(
      names = ["--postgres-connection-url"],
      description = ["R2DBC connection URL for a direct Postgres connection."],
    )
    var url: String? = null
  }

  override fun run() {
    val provider =
      DataProviderKey.fromName(dataProvider)
        ?: throw CommandLine.ParameterException(
          spec.commandLine(),
          "Expected dataProviders/provider-id.",
        )
    val after: Timestamp? =
      createTimeAfter?.let {
        try {
          Timestamps.parse(it)
        } catch (e: java.text.ParseException) {
          throw CommandLine.ParameterException(
            spec.commandLine(),
            "Expected an RFC 3339 creation timestamp.",
          )
        }
      }
    // Stage the complete export so a database failure does not publish a partial CSV.
    val output = Files.createTempFile("report-event-groups-", ".csv")
    try {
      val counts = runBlocking {
        val connection =
          postgresConnection.cloudSql?.let {
            PostgresConnectionFactories.buildConnectionFactory(it)
          } ?: ConnectionFactories.get(checkNotNull(postgresConnection.url))
        val postgres = PostgresDatabaseClient.fromConnectionFactory(connection)
        spannerFlags.usingSpanner { spanner ->
          Files.newBufferedWriter(output).use { writer ->
            BasicReportEventGroupExporter(spanner.databaseClient, postgres, provider, after)
              .export(writer)
          }
        }
      }
      Files.newInputStream(output).use { it.copyTo(System.out) }
      if (System.out.checkError()) error("Unable to write export.")
      spec
        .commandLine()
        .err
        .println(
          "Exported ${counts.reports} report(s), ${counts.associations} association(s) for ${provider.toName()}."
        )
    } catch (e: Exception) {
      // Database exceptions can contain identifiers or credentials. Never include them in shareable
      // output.
      throw IllegalStateException("Export failed. No complete export was produced.")
    } finally {
      Files.deleteIfExists(output)
    }
  }
}

private class BasicReportEventGroupExporter(
  private val spanner: AsyncDatabaseClient,
  private val postgres: PostgresDatabaseClient,
  private val provider: DataProviderKey,
  private val createTimeAfter: Timestamp?,
) {
  data class Counts(val reports: Int, val associations: Int)

  private data class DirectoryRow(val reportingSet: String, val eventGroup: String)

  private data class Directory(
    val ownedEventGroups: Set<String>,
    val reportingSets: Map<String, Set<String>>,
  )

  suspend fun export(writer: Writer): Counts {
    writer.write(
      "MeasurementConsumer,BasicReport,Report,CreateTime,State,DataProvider,EventGroup,Sources\n"
    )
    val consumers =
      spanner.readOnlyTransaction().use { txn ->
        txn
          .executeQuery(
            statement(
              "SELECT CmmsMeasurementConsumerId FROM MeasurementConsumers ORDER BY CmmsMeasurementConsumerId"
            )
          )
          .map { it.getString("CmmsMeasurementConsumerId") }
          .toList()
      }
    var reportCount = 0
    var associationCount = 0
    for (consumer in consumers) {
      val directory = readDirectory(consumer)
      if (directory.ownedEventGroups.isEmpty()) continue
      var pageToken: ListBasicReportsPageToken? = null
      do {
        val page =
          spanner.readOnlyTransaction().use { txn ->
            txn
              .readBasicReports(
                filter =
                  ListBasicReportsRequestKt.filter {
                    cmmsMeasurementConsumerId = consumer
                    if (this@BasicReportEventGroupExporter.createTimeAfter != null) {
                      createTimeAfter = this@BasicReportEventGroupExporter.createTimeAfter
                    }
                  },
                limit = PAGE_SIZE + 1,
                pageToken = pageToken,
              )
              .toList()
          }
        val hasNextPage = page.size > PAGE_SIZE
        val reports = page.take(PAGE_SIZE)
        for (result in reports) {
          val report = result.basicReport
          val associations = associations(report, directory)
          if (associations.isEmpty()) continue
          reportCount++
          for ((eventGroup, sources) in associations.toSortedMap()) {
            check(eventGroup in directory.ownedEventGroups)
            writeRow(
              writer,
              listOf(
                "measurementConsumers/$consumer",
                "measurementConsumers/$consumer/basicReports/${report.externalBasicReportId}",
                if (report.externalReportId.isEmpty()) ""
                else "measurementConsumers/$consumer/reports/${report.externalReportId}",
                Timestamps.toString(report.createTime),
                report.state.name,
                provider.toName(),
                "${provider.toName()}/eventGroups/$eventGroup",
                sources.sorted().joinToString("|"),
              ),
            )
            associationCount++
          }
        }
        pageToken =
          if (hasNextPage) {
            val last = reports.last().basicReport
            listBasicReportsPageToken {
              lastBasicReport =
                ListBasicReportsPageTokenKt.previousPageEnd {
                  createTime = last.createTime
                  cmmsMeasurementConsumerId = consumer
                  externalBasicReportId = last.externalBasicReportId
                }
            }
          } else null
      } while (pageToken != null)
    }
    return Counts(reportCount, associationCount)
  }

  @Suppress("DEPRECATION") // Legacy saved summaries are the primary membership evidence.
  private fun associations(report: BasicReport, directory: Directory): Map<String, Set<String>> {
    val memberships = mutableMapOf<String, MutableSet<String>>()
    val hasRecordedEventGroups =
      report.resultDetails.resultGroupsList.any { group ->
        group.resultsList.any { result ->
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.any { component ->
            component.eventGroupSummariesList.any { it.cmmsEventGroupId.isNotEmpty() }
          }
        }
      }

    fun add(eventGroups: Collection<String>, source: String) {
      for (eventGroup in eventGroups) {
        if (eventGroup in directory.ownedEventGroups) {
          memberships.getOrPut(eventGroup) { mutableSetOf() }.add(source)
        }
      }
    }
    for (group in report.resultDetails.resultGroupsList) {
      for (result in group.resultsList) {
        for (component in result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList) {
          if (
            component.cmmsDataProviderId.isNotEmpty() &&
              component.cmmsDataProviderId != provider.dataProviderId
          )
            continue
          val recorded =
            component.eventGroupSummariesList
              .filter {
                it.cmmsMeasurementConsumerId.isEmpty() ||
                  it.cmmsMeasurementConsumerId == report.cmmsMeasurementConsumerId
              }
              .map { it.cmmsEventGroupId }
          if (component.eventGroupSummariesCount > 0) {
            add(recorded, "RECORDED_RESULTS")
          } else {
            add(
              directory.reportingSets[component.externalReportingSetId].orEmpty(),
              "COMPONENT_REPORTING_SET",
            )
          }
        }
      }
    }
    if (memberships.isNotEmpty() || hasRecordedEventGroups) return memberships
    for (spec in report.details.resultGroupSpecsList) {
      for (key in spec.reportingUnit.reportingSetKeys.reportingSetKeysList) {
        if (
          key.cmmsMeasurementConsumerId.isNotEmpty() &&
            key.cmmsMeasurementConsumerId != report.cmmsMeasurementConsumerId
        )
          continue
        add(directory.reportingSets[key.externalReportingSetId].orEmpty(), "REQUEST_REPORTING_SET")
      }
    }
    val requestedUnits = report.details.resultGroupSpecsList.map { it.reportingUnit }
    val selectedProviderRequested =
      requestedUnits.any { unit ->
        unit.dataProviderKeys.dataProviderKeysList.any {
          it.cmmsDataProviderId == provider.dataProviderId
        }
      }
    val hasExplicitRequestScope =
      requestedUnits.any { it.hasDataProviderKeys() || it.hasReportingSetKeys() }
    if (memberships.isEmpty() && (selectedProviderRequested || !hasExplicitRequestScope)) {
      add(directory.reportingSets[report.externalCampaignGroupId].orEmpty(), "CAMPAIGN_GROUP")
    }
    return memberships
  }

  private suspend fun readDirectory(consumer: String): Directory {
    val txn = postgres.readTransaction()
    val rows =
      try {
        txn
          .executeQuery(
            boundStatement(MEMBERSHIP_SQL) {
              bind("\$1", consumer)
              bind("\$2", provider.dataProviderId)
            }
          )
          .consume { row -> DirectoryRow(row["ExternalReportingSetId"], row["CmmsEventGroupId"]) }
          .toList()
      } finally {
        txn.close()
      }
    return Directory(
      rows.filter { it.reportingSet.isEmpty() }.map { it.eventGroup }.toSet(),
      rows
        .filter { it.reportingSet.isNotEmpty() }
        .groupBy { it.reportingSet }
        .mapValues { (_, members) -> members.map { it.eventGroup }.toSet() },
    )
  }

  private fun writeRow(writer: Writer, fields: List<String>) {
    writer.write(fields.joinToString(",") { "\"${it.replace("\"", "\"\"")}\"" })
    writer.write("\n")
  }

  companion object {
    private const val PAGE_SIZE = 1000
    private const val MEMBERSHIP_SQL =
      """
      WITH RECURSIVE
      consumer AS (
        SELECT measurementconsumerid FROM measurementconsumers
        WHERE cmmsmeasurementconsumerid = ${'$'}1
      ),
      owned_event_groups AS (
        SELECT eg.measurementconsumerid, eg.eventgroupid, eg.cmmseventgroupid
        FROM eventgroups eg JOIN consumer mc USING (measurementconsumerid)
        WHERE eg.cmmsdataproviderid = ${'$'}2 AND eg.cmmseventgroupid <> ''
      ),

      -- Edges between expression nodes inside one ReportingSet tree. Split into
      -- a non-recursive CTE so the recursive term below self-references once,
      -- which is all Postgres permits.
      expression_edges AS (
        SELECT measurementconsumerid, reportingsetid,
               setexpressionid AS parentsetexpressionid,
               lefthandsetexpressionid AS childsetexpressionid
        FROM setexpressions
        WHERE lefthandsetexpressionid IS NOT NULL
        UNION ALL
        SELECT measurementconsumerid, reportingsetid,
               setexpressionid, righthandsetexpressionid
        FROM setexpressions
        WHERE righthandsetexpressionid IS NOT NULL
      ),
      -- Expression nodes that name another ReportingSet as an operand.
      expression_reporting_sets AS (
        SELECT measurementconsumerid, reportingsetid, setexpressionid,
               lefthandreportingsetid AS referencedreportingsetid
        FROM setexpressions
        WHERE lefthandreportingsetid IS NOT NULL
        UNION ALL
        SELECT measurementconsumerid, reportingsetid, setexpressionid,
               righthandreportingsetid
        FROM setexpressions
        WHERE righthandreportingsetid IS NOT NULL
      ),
      -- Every expression node reachable from a composite ReportingSet root.
      expression_nodes AS (
        SELECT measurementconsumerid, reportingsetid, setexpressionid
        FROM reportingsets
        WHERE setexpressionid IS NOT NULL AND measurementconsumerid IN (SELECT measurementconsumerid FROM consumer)
        UNION
        SELECT e.measurementconsumerid, e.reportingsetid, e.childsetexpressionid
        FROM expression_edges e
        JOIN expression_nodes n
          ON n.measurementconsumerid = e.measurementconsumerid
          AND n.reportingsetid = e.reportingsetid
          AND n.setexpressionid = e.parentsetexpressionid
      ),
      -- ReportingSet -> ReportingSet references, collapsed across the tree.
      reporting_set_edges AS (
        SELECT DISTINCT n.measurementconsumerid,
               n.reportingsetid AS parentreportingsetid,
               r.referencedreportingsetid AS childreportingsetid
        FROM expression_nodes n
        JOIN expression_reporting_sets r
          ON r.measurementconsumerid = n.measurementconsumerid
          AND r.reportingsetid = n.reportingsetid
          AND r.setexpressionid = n.setexpressionid
      ),
      -- Transitive closure. UNION dedupes, so a reference cycle terminates.
      campaign_group_members AS (
        SELECT measurementconsumerid,
               reportingsetid AS rootreportingsetid,
               reportingsetid AS memberreportingsetid
        FROM reportingsets
        WHERE measurementconsumerid IN (SELECT measurementconsumerid FROM consumer)
        UNION
        SELECT m.measurementconsumerid, m.rootreportingsetid, e.childreportingsetid
        FROM campaign_group_members m
        JOIN reporting_set_edges e
          ON e.measurementconsumerid = m.measurementconsumerid
          AND e.parentreportingsetid = m.memberreportingsetid
      )
      SELECT ''::text AS "ExternalReportingSetId", cmmseventgroupid AS "CmmsEventGroupId"
      FROM owned_event_groups
      UNION
      SELECT rs.externalreportingsetid, eg.cmmseventgroupid
      FROM reportingsets rs
      JOIN campaign_group_members m
        ON m.measurementconsumerid = rs.measurementconsumerid
        AND m.rootreportingsetid = rs.reportingsetid
      JOIN reportingseteventgroups rseg
        ON rseg.measurementconsumerid = m.measurementconsumerid
        AND rseg.reportingsetid = m.memberreportingsetid
      JOIN owned_event_groups eg
        ON eg.measurementconsumerid = rseg.measurementconsumerid
        AND eg.eventgroupid = rseg.eventgroupid
    """
  }
}

fun main(args: Array<String>) = commandLineMain(ExportBasicReportEventGroups(), args)
