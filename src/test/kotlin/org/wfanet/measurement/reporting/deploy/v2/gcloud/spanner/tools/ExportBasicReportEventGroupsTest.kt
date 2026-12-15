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

import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.Spanner
import com.google.cloud.spanner.connection.SpannerPool
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.util.Timestamps
import io.r2dbc.spi.ConnectionFactories
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.sql.DriverManager
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.ClassRule
import org.junit.Test
import org.junit.rules.ExternalResource
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.testcontainers.postgresql.PostgreSQLContainer
import org.wfanet.measurement.common.db.liquibase.Liquibase
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulator
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ResultGroup
import org.wfanet.measurement.internal.reporting.v2.basicReport
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.createReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.measurementConsumer
import org.wfanet.measurement.internal.reporting.v2.reportingSet
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.getBasicReportByExternalId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertBasicReport
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertMeasurementConsumer
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.updateBasicReportResultDetails
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresMeasurementConsumersService
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresReportingSetsService
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata as PostgresSchemata

/**
 * Exercises the command's main entry point against real databases with read-only Postgres grants.
 */
@RunWith(JUnit4::class)
class ExportBasicReportEventGroupsTest {
  private lateinit var database: String
  private lateinit var spanner: Spanner
  private lateinit var client: AsyncDatabaseClient
  private lateinit var postgres: PostgresDatabaseClient
  private lateinit var reportingSets: PostgresReportingSetsService
  private var reportId = 0L
  private var id = 0L
  private val ids =
    object : IdGenerator {
      override fun generateInternalId() = InternalId(++id)

      override fun generateExternalId() = ExternalId(++id)
    }

  @Before
  fun setUp() = runBlocking {
    database = "export-${++databaseNumber}"
    DriverManager.getConnection(
        SpannerEmulator.buildJdbcConnectionString(
          emulator.emulatorHost,
          "test-project",
          "test-instance",
          database,
        )
      )
      .use { Liquibase.update(it, Schemata.REPORTING_CHANGELOG_PATH) }
    spanner = buildSpanner("test-project", emulator.emulatorHost)
    client =
      spanner.getAsyncDatabaseClient(DatabaseId.of("test-project", "test-instance", database))
    DriverManager.getConnection(container.jdbcUrl, container.username, container.password).use {
      connection ->
      connection.createStatement().use { it.execute("TRUNCATE measurementconsumers CASCADE") }
    }
    postgres = PostgresDatabaseClient.fromConnectionFactory(ConnectionFactories.get(adminUrl()))
    reportingSets = PostgresReportingSetsService(ids, postgres, validateCreateReportingSet = false)
    createConsumer("mc-alpha", 1)
    createSet("directory-a", "dp-a", "eg-a", "eg-b", "eg-c")
    createSet("directory-other", "dp-other", "secret-other-eg")
  }

  @After
  fun tearDown() {
    if (::spanner.isInitialized) {
      spanner.databaseAdminClient.dropDatabase("test-instance", database)
      spanner.close()
    }
  }

  @Test
  fun `main exports only the selected provider from a mixed report`() = runBlocking {
    insert(
      "mixed",
      components = listOf(component("dp-other", "secret-other-eg"), component("dp-a", "eg-a")),
    )
    val output = export()
    assertThat(output).contains("dataProviders/dp-a/eventGroups/eg-a")
    assertThat(output).contains("RECORDED_RESULTS")
    assertPrivate(output)
    assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(2)
  }

  @Test
  fun `main omits reports with no selected EventGroups`() = runBlocking {
    insert("secret-other-report", components = listOf(component("dp-other", "secret-other-eg")))
    val output = export()
    assertThat(output).isEqualTo(HEADER)
    assertThat(output).doesNotContain("secret-other-report")
    assertPrivate(output)
  }

  @Test
  fun `main infers a blank provider only through the selected ownership directory`() = runBlocking {
    insert("blank-provider", components = listOf(component("", "eg-a", "secret-other-eg")))
    val output = export()
    assertThat(output).contains("eventGroups/eg-a")
    assertPrivate(output)
  }

  @Test
  fun `main never exports a foreign EventGroup mislabeled with the selected provider`() =
    runBlocking {
      insert("mislabeled", components = listOf(component("dp-a", "secret-other-eg")))
      assertThat(export()).isEqualTo(HEADER)
    }

  @Test
  fun `main does not reinterpret another provider's populated identity`() = runBlocking {
    insert("wrong-identity", components = listOf(component("dp-other", "eg-a")))
    assertThat(export()).isEqualTo(HEADER)
  }

  @Test
  fun `main rejects foreign consumer summary references`() = runBlocking {
    insert(
      "foreign-consumer",
      components = listOf(component("dp-a", "eg-a", consumer = "mc-foreign")),
    )
    assertThat(export()).isEqualTo(HEADER)
  }

  @Test
  fun `main accepts an omitted consumer within the report owner's directory`() = runBlocking {
    insert("omitted-consumer", components = listOf(component("dp-a", "eg-a", consumer = "")))
    assertThat(export()).contains("eventGroups/eg-a")
  }

  @Test
  fun `main skips unknown EventGroups without emitting their IDs`() = runBlocking {
    insert("unknown", components = listOf(component("dp-a", "unknown-secret-eg")))
    assertThat(export()).isEqualTo(HEADER)
  }

  @Test
  fun `main retains a valid reference alongside unresolved and foreign components`() = runBlocking {
    insert(
      "partial",
      components =
        listOf(
          component("dp-a", "eg-a", "unknown-secret-eg"),
          component("dp-other", "secret-other-eg"),
        ),
    )
    val output = export()
    assertThat(output).contains("eventGroups/eg-a")
    assertThat(output).doesNotContain("unknown-secret-eg")
    assertPrivate(output)
  }

  @Test
  fun `main combines partial scopes and deduplicates repeated groups and copies`() = runBlocking {
    val report =
      insert(
        "repeated",
        components = listOf(component("dp-a", "eg-a", "eg-a"), component("dp-a", "eg-b")),
      )
    val duplicated =
      report.resultDetails
        .toBuilder()
        .addResultGroups(report.resultDetails.getResultGroups(0))
        .build()
    client.readWriteTransaction().run { txn ->
      txn.updateBasicReportResultDetails(1, reportId, report.externalCampaignGroupId, duplicated)
    }
    val output = export()
    assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(3)
    assertThat(export()).isEqualTo(output)
  }

  @Test
  fun `main exports already valid ReportingSet references without changing the report`() =
    runBlocking {
      val summary =
        component("dp-a", "eg-a").toBuilder().setExternalReportingSetId("directory-a").build()
      val before = insert("valid", components = listOf(summary))
      assertThat(export()).contains("eventGroups/eg-a")
      val after =
        client.readOnlyTransaction().use {
          it.getBasicReportByExternalId("mc-alpha", "valid").basicReport
        }
      assertThat(after).isEqualTo(before)
    }

  @Test
  fun `main includes failed invalid and nonterminal reports`() = runBlocking {
    for (state in
      BasicReport.State.values().filter {
        it != BasicReport.State.UNRECOGNIZED && it.number in 1..8
      }) {
      insert("state-${state.number}", state = state, components = listOf(component("dp-a", "eg-a")))
    }
    val output = export()
    for (state in
      BasicReport.State.values().filter {
        it != BasicReport.State.UNRECOGNIZED && it.number in 1..8
      }) {
      assertThat(output).contains("\"${state.name}\"")
    }
    assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(9)
  }

  @Test
  fun `main recovers a component ReportingSet only when its saved EventGroups are absent`() =
    runBlocking {
      val setOnly = component("dp-a").toBuilder().setExternalReportingSetId("directory-a").build()
      insert("set-only", components = listOf(setOnly))
      val output = export()
      assertThat(output).contains("COMPONENT_REPORTING_SET")
      assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(4)
      assertPrivate(output)
    }

  @Test
  fun `main preserves recorded scope instead of expanding its ReportingSet`() = runBlocking {
    val scoped =
      component("dp-a", "eg-a").toBuilder().setExternalReportingSetId("directory-a").build()
    insert("narrow", campaignGroup = "directory-a", components = listOf(scoped))
    val output = export()
    assertThat(output).contains("eventGroups/eg-a")
    assertThat(output).doesNotContain("eventGroups/eg-b")
    assertThat(output).doesNotContain("CAMPAIGN_GROUP")
  }

  @Test
  fun `main exports selected membership of a custom mixed-provider ReportingSet`() = runBlocking {
    createComposite("mixed-set", "directory-a", "directory-other")
    val setOnly = component("").toBuilder().setExternalReportingSetId("mixed-set").build()
    insert("custom", components = listOf(setOnly))
    val output = export()
    assertThat(output).contains("COMPONENT_REPORTING_SET")
    assertPrivate(output)
  }

  @Test
  fun `main labels Campaign Group fallback as inferred membership`() = runBlocking {
    createComposite("group", "directory-a", "directory-other")
    insert("fallback", campaignGroup = "group")
    val output = export()
    assertThat(output).contains("CAMPAIGN_GROUP")
    assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(4)
    assertPrivate(output)
  }

  @Test
  fun `main follows nested union difference and intersection references without interpreting metrics`() =
    runBlocking {
      createComposite("inner", "directory-a", "directory-other")
      for (operation in
        listOf(
          ReportingSet.SetExpression.Operation.UNION,
          ReportingSet.SetExpression.Operation.DIFFERENCE,
          ReportingSet.SetExpression.Operation.INTERSECTION,
        )) {
        createComposite("group-${operation.name}", "inner", "directory-other", operation)
        insert("report-${operation.name}", campaignGroup = "group-${operation.name}")
      }
      val output = export()
      assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(10)
      assertPrivate(output)
    }

  @Test
  fun `main terminates recursive ReportingSet cycles and keeps reachable owned EventGroups`() =
    runBlocking {
      createComposite("cycle", "directory-a", "directory-other")
      DriverManager.getConnection(container.jdbcUrl, container.username, container.password).use {
        connection ->
        connection.createStatement().use {
          it.executeUpdate(
            """
        UPDATE setexpressions SET righthandreportingsetid =
          (SELECT reportingsetid FROM reportingsets WHERE externalreportingsetid = 'cycle')
        WHERE reportingsetid = (SELECT reportingsetid FROM reportingsets WHERE externalreportingsetid = 'cycle')
      """
          )
        }
      }
      insert("cycle-report", campaignGroup = "cycle")
      val output = export()
      assertThat(output).contains("eventGroups/eg-a")
      assertPrivate(output)
    }

  @Test
  fun `main never resolves an EventGroup through another consumer's directory`() = runBlocking {
    createConsumer("mc-beta", 2)
    createSet("beta-directory", "dp-a", "secret-beta-eg", consumer = "mc-beta")
    insert("cross-consumer", components = listOf(component("dp-a", "secret-beta-eg")))
    assertThat(export()).isEqualTo(HEADER)
  }

  @Test
  fun `main scopes shared ReportingSet and Report IDs by consumer`() = runBlocking {
    createConsumer("mc-beta", 2)
    createSet("directory-a", "dp-a", "beta-owned-eg", consumer = "mc-beta")
    insert("shared-report", campaignGroup = "directory-a")
    insert("shared-report", campaignGroup = "directory-a", consumer = "mc-beta", consumerId = 2)
    val output = export()
    assertThat(output).contains("measurementConsumers/mc-alpha/basicReports/shared-report")
    assertThat(output).contains("measurementConsumers/mc-beta/basicReports/shared-report")
    assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(5)
  }

  @Test
  fun `main emits a BasicReport even when its linked Report ID is absent`() = runBlocking {
    insert("unlinked", components = listOf(component("dp-a", "eg-a")), linkedReport = "")
    val output = export()
    assertThat(output).contains("basicReports/unlinked\",\"\"")
  }

  @Test
  fun `main quotes legacy names containing commas and quotes`() = runBlocking {
    insert("report,\"quoted\"", components = listOf(component("dp-a", "eg-a")))
    assertThat(export()).contains("basicReports/report,\"\"quoted\"\"")
  }

  @Test
  fun `main applies the creation timestamp filter`() = runBlocking {
    val report = insert("dated", components = listOf(component("dp-a", "eg-a")))
    val before = report.createTime.toBuilder().setSeconds(report.createTime.seconds - 1).build()
    val after = report.createTime.toBuilder().setSeconds(report.createTime.seconds + 1).build()
    assertThat(export("--create-time-after=${Timestamps.toString(before)}"))
      .contains("basicReports/dated")
    assertThat(export("--create-time-after=${Timestamps.toString(after)}")).isEqualTo(HEADER)
  }

  @Test
  fun `main pages through more than one thousand reports without duplicates or gaps`() =
    runBlocking {
      client.readWriteTransaction().run { txn ->
        repeat(1001) { index ->
          txn.insertBasicReport(
            index + 1L,
            1,
            makeReport(
              "page-${index.toString().padStart(4, '0')}",
              listOf(component("dp-a", "eg-a")),
            ),
            BasicReport.State.SUCCEEDED,
            null,
          )
        }
      }
      val output = export()
      val lines = output.lines().filter { it.isNotEmpty() }
      assertThat(lines).hasSize(1002)
      assertThat(lines.toSet()).hasSize(1002)
      assertThat(output).contains("basicReports/page-1000")
      assertPrivate(output)
    }

  @Test
  fun `main recovers stored request ReportingSets and omits foreign consumer request keys`() =
    runBlocking {
      val key =
        org.wfanet.measurement.internal.reporting.v2.ReportingSetKey.newBuilder()
          .setCmmsMeasurementConsumerId("mc-alpha")
          .setExternalReportingSetId("directory-a")
      val unit = org.wfanet.measurement.internal.reporting.v2.ReportingUnit.newBuilder()
      unit.reportingSetKeysBuilder.addReportingSetKeys(key)
      val spec =
        org.wfanet.measurement.internal.reporting.v2.ResultGroupSpec.newBuilder()
          .setReportingUnit(unit)
      val details = basicReportDetails { resultGroupSpecs += spec.build() }
      insert("requested", details = details)
      unit.reportingSetKeysBuilder
        .clearReportingSetKeys()
        .addReportingSetKeys(key.setCmmsMeasurementConsumerId("mc-beta"))
      insert(
        "foreign-request",
        campaignGroup = "directory-a",
        details = basicReportDetails { resultGroupSpecs += spec.setReportingUnit(unit).build() },
      )
      val output = export()
      assertThat(output).contains("REQUEST_REPORTING_SET")
      assertThat(output).doesNotContain("foreign-request")
    }

  @Test
  fun `main does not widen stored other-provider ReportingSets through a broader Campaign Group`() =
    runBlocking {
      val unit = org.wfanet.measurement.internal.reporting.v2.ReportingUnit.newBuilder()
      unit.reportingSetKeysBuilder.addReportingSetKeys(
        org.wfanet.measurement.internal.reporting.v2.ReportingSetKey.newBuilder()
          .setCmmsMeasurementConsumerId("mc-alpha")
          .setExternalReportingSetId("directory-other")
      )
      insert(
        "other-request",
        campaignGroup = "directory-a",
        details =
          basicReportDetails {
            resultGroupSpecs +=
              org.wfanet.measurement.internal.reporting.v2.ResultGroupSpec.newBuilder()
                .setReportingUnit(unit)
                .build()
          },
      )
      assertThat(export()).isEqualTo(HEADER)
    }

  @Test
  fun `main uses Campaign Group fallback only for requested providers or unspecified legacy scopes`() =
    runBlocking {
      for (providerId in listOf("dp-a", "dp-other", "")) {
        val unit = org.wfanet.measurement.internal.reporting.v2.ReportingUnit.newBuilder()
        val keys =
          org.wfanet.measurement.internal.reporting.v2.ReportingUnit.DataProviderKeys.newBuilder()
        if (providerId.isNotEmpty()) {
          keys.addDataProviderKeys(
            org.wfanet.measurement.internal.reporting.v2.DataProviderKey.newBuilder()
              .setCmmsDataProviderId(providerId)
          )
        }
        unit.setDataProviderKeys(keys)
        insert(
          "provider-request-$providerId",
          campaignGroup = "directory-a",
          details =
            basicReportDetails {
              resultGroupSpecs +=
                org.wfanet.measurement.internal.reporting.v2.ResultGroupSpec.newBuilder()
                  .setReportingUnit(unit)
                  .build()
            },
        )
      }
      val output = export()
      assertThat(output).contains("basicReports/provider-request-dp-a")
      assertThat(output.lines().filter { it.isNotEmpty() }).hasSize(4)
      assertThat(output).doesNotContain("basicReports/provider-request-\"")
      assertPrivate(output)
    }

  @Test
  fun `main omits recorded other-provider-only reports even when their Campaign Group includes the selected provider`() =
    runBlocking {
      createComposite("broad-group", "directory-a", "directory-other")
      insert(
        "other-only",
        campaignGroup = "broad-group",
        components = listOf(component("dp-other", "secret-other-eg")),
      )
      assertThat(export()).isEqualTo(HEADER)
    }

  @Test
  fun `main does not widen unresolved recorded scopes through Campaign Group fallback`() =
    runBlocking {
      insert(
        "unresolved-scope",
        campaignGroup = "directory-a",
        components = listOf(component("dp-a", "unknown-secret-eg")),
      )
      assertThat(export()).isEqualTo(HEADER)
    }

  @Test
  fun `main exports no reports when the selected provider has no owned directory entries`() =
    runBlocking {
      insert("known-report", components = listOf(component("dp-a", "eg-a")))
      assertThat(export(dataProviderId = "dp-unregistered")).isEqualTo(HEADER)
    }

  private suspend fun createConsumer(consumer: String, consumerId: Long) {
    PostgresMeasurementConsumersService(ids, postgres)
      .createMeasurementConsumer(measurementConsumer { cmmsMeasurementConsumerId = consumer })
    client.readWriteTransaction().run {
      it.insertMeasurementConsumer(
        consumerId,
        measurementConsumer { cmmsMeasurementConsumerId = consumer },
      )
    }
  }

  @Test
  fun `main exports memberships despite an incomplete stacked vector and conflicting metric identities`() =
    runBlocking {
      val report =
        insert(
          "stacked",
          components = listOf(component("dp-other", "secret-other-eg"), component("dp-a", "eg-a")),
        )
      val details = report.resultDetails.toBuilder()
      val metrics = details.getResultGroupsBuilder(0).getResultsBuilder(0).metricSetBuilder
      metrics.reportingUnitBuilder.addStackedIncrementalReach(917362548019327615L)
      metrics.addComponentsBuilder().setKey("dp-other").valueBuilder.cumulativeBuilder.reach =
        917362548019327615L
      client.readWriteTransaction().run {
        it.updateBasicReportResultDetails(
          1,
          reportId,
          report.externalCampaignGroupId,
          details.build(),
        )
      }
      val output = export()
      assertThat(output).contains("eventGroups/eg-a")
      assertThat(output).doesNotContain("917362548019327615")
      assertThat(output).doesNotContain("stackedIncrementalReach")
      assertPrivate(output)
    }

  private suspend fun createSet(
    name: String,
    provider: String,
    vararg groups: String,
    consumer: String = "mc-alpha",
  ) {
    reportingSets.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = name
        reportingSet = reportingSet {
          cmmsMeasurementConsumerId = consumer
          externalReportingSetId = name
          primitive =
            ReportingSet.Primitive.newBuilder()
              .addAllEventGroupKeys(
                groups.map {
                  ReportingSet.Primitive.EventGroupKey.newBuilder()
                    .setCmmsDataProviderId(provider)
                    .setCmmsEventGroupId(it)
                    .build()
                }
              )
              .build()
        }
      }
    )
  }

  private suspend fun createComposite(
    name: String,
    left: String,
    right: String,
    operation: ReportingSet.SetExpression.Operation = ReportingSet.SetExpression.Operation.UNION,
  ) {
    // Seed a historical expression graph directly; the export does not consume metric expansions.
    createSet(name, "dp-a", "eg-a")
    DriverManager.getConnection(container.jdbcUrl, container.username, container.password).use {
      connection ->
      connection
        .prepareStatement(
          """
        DELETE FROM ReportingSetEventGroups WHERE ReportingSetId =
          (SELECT ReportingSetId FROM ReportingSets WHERE ExternalReportingSetId = ?)
        """
        )
        .use { statement ->
          statement.setString(1, name)
          statement.executeUpdate()
        }
      connection
        .prepareStatement(
          """
        INSERT INTO SetExpressions
          (MeasurementConsumerId, ReportingSetId, SetExpressionId, Operation,
           LeftHandReportingSetId, RightHandReportingSetId)
        SELECT root.MeasurementConsumerId, root.ReportingSetId, 1, ?, lhs.ReportingSetId,
          rhs.ReportingSetId
        FROM ReportingSets root
        JOIN ReportingSets lhs ON lhs.MeasurementConsumerId = root.MeasurementConsumerId
        JOIN ReportingSets rhs ON rhs.MeasurementConsumerId = root.MeasurementConsumerId
        WHERE root.ExternalReportingSetId = ? AND lhs.ExternalReportingSetId = ?
          AND rhs.ExternalReportingSetId = ?
        """
        )
        .use { statement ->
          statement.setInt(1, operation.number)
          statement.setString(2, name)
          statement.setString(3, left)
          statement.setString(4, right)
          statement.executeUpdate()
        }
      connection
        .prepareStatement(
          "UPDATE ReportingSets SET SetExpressionId = 1 WHERE ExternalReportingSetId = ?"
        )
        .use { statement ->
          statement.setString(1, name)
          statement.executeUpdate()
        }
    }
  }

  private fun makeReport(
    name: String,
    components: List<ResultGroup.MetricMetadata.ReportingUnitComponentSummary>,
  ) = basicReport {
    cmmsMeasurementConsumerId = "mc-alpha"
    externalBasicReportId = name
    externalReportId = name
    val result = ResultGroup.Result.newBuilder()
    result.metadataBuilder.reportingUnitSummaryBuilder.addAllReportingUnitComponentSummary(
      components
    )
    resultDetails =
      BasicReportResultDetails.newBuilder()
        .addResultGroups(ResultGroup.newBuilder().addResults(result))
        .build()
  }

  private suspend fun insert(
    name: String,
    components: List<ResultGroup.MetricMetadata.ReportingUnitComponentSummary> = emptyList(),
    campaignGroup: String = "missing",
    state: BasicReport.State = BasicReport.State.SUCCEEDED,
    consumer: String = "mc-alpha",
    consumerId: Long = 1,
    linkedReport: String = name,
    details: org.wfanet.measurement.internal.reporting.v2.BasicReportDetails =
      org.wfanet.measurement.internal.reporting.v2.BasicReportDetails.getDefaultInstance(),
  ): BasicReport {
    val report =
      makeReport(name, components)
        .toBuilder()
        .setCmmsMeasurementConsumerId(consumer)
        .setExternalCampaignGroupId(campaignGroup)
        .setState(state)
        .setExternalReportId(linkedReport)
        .setDetails(details)
        .build()
    client.readWriteTransaction().run {
      it.insertBasicReport(++reportId, consumerId, report, state, null)
    }
    return client.readOnlyTransaction().use {
      it.getBasicReportByExternalId(consumer, name).basicReport
    }
  }

  @Suppress("DEPRECATION")
  private fun component(
    provider: String,
    vararg groups: String,
    consumer: String = "mc-alpha",
  ): ResultGroup.MetricMetadata.ReportingUnitComponentSummary {
    return ResultGroup.MetricMetadata.ReportingUnitComponentSummary.newBuilder()
      .setCmmsDataProviderId(provider)
      .addAllEventGroupSummaries(
        groups.map {
          ResultGroup.MetricMetadata.ReportingUnitComponentSummary.EventGroupSummary.newBuilder()
            .setCmmsMeasurementConsumerId(consumer)
            .setCmmsEventGroupId(it)
            .build()
        }
      )
      .build()
  }

  private fun export(vararg extra: String, dataProviderId: String = "dp-a"): String {
    val stdout = ByteArrayOutputStream()
    val stderr = ByteArrayOutputStream()
    val oldOut = System.out
    val oldErr = System.err
    try {
      System.setOut(PrintStream(stdout))
      System.setErr(PrintStream(stderr))
      main(
        arrayOf(
          "--data-provider=dataProviders/$dataProviderId",
          "--spanner-project=test-project",
          "--spanner-instance=test-instance",
          "--spanner-database=$database",
          "--spanner-emulator-host=${emulator.emulatorHost}",
          "--postgres-connection-url=${readerUrl()}",
          *extra,
        )
      )
    } finally {
      System.setOut(oldOut)
      System.setErr(oldErr)
    }
    assertPrivate(stdout.toString() + stderr.toString())
    return stdout.toString()
  }

  private fun assertPrivate(output: String) {
    assertThat(output).doesNotContain("secret-other-eg")
    assertThat(output).doesNotContain("dp-other")
    assertThat(output).doesNotContain("directory-other")
  }

  companion object {
    private const val HEADER =
      "MeasurementConsumer,BasicReport,Report,CreateTime,State,DataProvider,EventGroup,Sources\n"
    private var databaseNumber = 0
    private val emulator = SpannerEmulator()
    private val container = PostgreSQLContainer("postgres:15")

    private fun adminUrl() =
      "r2dbc:postgresql://${container.username}:${container.password}@${container.host}:${container.firstMappedPort}/${container.databaseName}"

    private fun readerUrl() =
      "r2dbc:postgresql://export_reader:reader_password@${container.host}:${container.firstMappedPort}/${container.databaseName}"

    @get:ClassRule
    @JvmStatic
    val databases: ExternalResource =
      object : ExternalResource() {
        override fun before() {
          emulator.start()
          container.start()
          DriverManager.getConnection(container.jdbcUrl, container.username, container.password)
            .use { connection ->
              Liquibase.update(connection, PostgresSchemata.REPORTING_CHANGELOG_PATH)
            }
          DriverManager.getConnection(container.jdbcUrl, container.username, container.password)
            .use { connection ->
              connection.createStatement().use { statement ->
                statement.execute("CREATE ROLE export_reader LOGIN PASSWORD 'reader_password'")
                statement.execute("GRANT USAGE ON SCHEMA public TO export_reader")
                statement.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO export_reader")
              }
            }
        }

        override fun after() {
          SpannerPool.closeSpannerPool()
          emulator.close()
          container.stop()
        }
      }
  }
}
