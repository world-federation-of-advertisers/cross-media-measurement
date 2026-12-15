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

import com.google.cloud.Timestamp as CloudTimestamp
import com.google.cloud.spanner.Struct
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.Truth.assertWithMessage
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.type.dateTime
import com.google.type.timeZone
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.db.r2dbc.boundStatement
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import org.wfanet.measurement.common.db.r2dbc.postgres.testing.PostgresDatabaseProviderRule
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingUnit
import org.wfanet.measurement.internal.reporting.v2.ReportingUnitKt
import org.wfanet.measurement.internal.reporting.v2.ResultGroupKt as InternalResultGroupKt
import org.wfanet.measurement.internal.reporting.v2.StreamReportingSetsRequestKt
import org.wfanet.measurement.internal.reporting.v2.basicReport as internalBasicReport
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.basicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.createReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.dataProviderKey
import org.wfanet.measurement.internal.reporting.v2.measurementConsumer
import org.wfanet.measurement.internal.reporting.v2.reportingSet as internalReportingSet
import org.wfanet.measurement.internal.reporting.v2.reportingSetKey
import org.wfanet.measurement.internal.reporting.v2.reportingUnit
import org.wfanet.measurement.internal.reporting.v2.resultGroup as internalResultGroup
import org.wfanet.measurement.internal.reporting.v2.resultGroupSpec
import org.wfanet.measurement.internal.reporting.v2.streamReportingSetsRequest
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.getBasicReportByExternalId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertBasicReport
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertMeasurementConsumer
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertReportResult
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.setBasicReportStateToSucceeded
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.setBasicReportStateToUnprocessedResultsReady
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.updateBasicReportResultDetails
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresMeasurementConsumersService
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresReportingSetsService
import org.wfanet.measurement.reporting.deploy.v2.postgres.readers.ReportingSetReader
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata as PostgresSchemata
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportingSetKey
import org.wfanet.measurement.reporting.service.api.v2alpha.toBasicReport
import org.wfanet.measurement.reporting.v2alpha.BasicReport as PublicBasicReport

@RunWith(JUnit4::class)
class BasicReportReportingSetBackfillerTest {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.REPORTING_CHANGELOG_PATH)

  private lateinit var spannerClient: AsyncDatabaseClient
  private lateinit var postgresClient: PostgresDatabaseClient
  private lateinit var reportingSetsService: PostgresReportingSetsService

  @Before
  fun initClients() = runBlocking {
    spannerClient = spannerDatabase.databaseClient
    postgresClient = postgresDatabaseProvider.createDatabase()

    PostgresMeasurementConsumersService(ID_GENERATOR, postgresClient)
      .createMeasurementConsumer(
        measurementConsumer { cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID }
      )
    // The backfill inputs intentionally include malformed legacy ReportingSets.
    reportingSetsService =
      PostgresReportingSetsService(ID_GENERATOR, postgresClient, validateCreateReportingSet = false)

    // BasicReports is interleaved in MeasurementConsumers, so the parent row must exist.
    spannerClient.readWriteTransaction().run { txn ->
      txn.insertMeasurementConsumer(
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        measurementConsumer =
          measurementConsumer { cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID },
      )
    }
  }

  @Test
  fun `metric evidence does not infer from a result missing its stored request group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val report = readInternalBasicReport().toBuilder()
      val missingRequestGroup = report.resultDetails.getResultGroups(0).toBuilder()
      missingRequestGroup
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .cmmsDataProviderId = ""
      report.resultDetailsBuilder.addResultGroups(missingRequestGroup)
      writeTestReport(report.build())
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence does not restrict known providers when metric keys cover a subset`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.standardReportsBackfilled).isEqualTo(1)
      assertThat(result.optInReports).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertOnlyCampaignGroupAndComponentIdsChanged(before, readInternalBasicReport())
      assertThat(newBackfiller(dryRun = false).run().alreadyValid).isEqualTo(1)
    }

  @Test
  fun `scenario hint creation dates print in every mode without changing the skipped report`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(2)))
      addStackedReachToHintFixture()
      val createTime = "2025-10-31T12:34:56.123456Z"
      setTestReportCreateTime(BASIC_REPORT_ID, createTime)
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      for (dryRun in listOf(true, false)) {
        for (allowPartial in listOf(false, true)) {
          val output = ByteArrayOutputStream()
          val originalOut = System.out
          val result =
            try {
              PrintStream(output, true, "UTF-8").use { stream ->
                System.setOut(stream)
                newBackfiller(dryRun, allowPartial).run()
              }
            } finally {
              System.setOut(originalOut)
            }
          assertThat(result.unmatchedScenarioHints.values).containsExactly(1)
          val range = result.unmatchedScenarioCreateTimeRanges.values.single()
          assertThat(range.earliestCreateTime).isEqualTo(before.createTime)
          assertThat(range.latestCreateTime).isEqualTo(before.createTime)
          val text = output.toString("UTF-8")
          assertThat(text).contains("createTimeFrom=$createTime; createTimeTo=$createTime")
          assertThat(text).contains("A+B vs C")
          assertThat(text).doesNotContain(EXTERNAL_BASIC_REPORT_ID)
          assertThat(text).doesNotContain(EVENT_GROUP_ID_1)
          assertThat(text).doesNotContain(CMMS_DATA_PROVIDER_ID)
          assertThat(result.updated).isEqualTo(0)
          assertThat(result.skipped).isEqualTo(1)
          assertThat(readInternalBasicReport()).isEqualTo(before)
          assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
        }
      }
    }

  @Test
  fun `scenario hint creation dates aggregate precisely and stay separate by shape`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val createTimes =
        listOf(
          "2025-01-01T00:00:00.123456Z",
          "2024-01-01T00:00:00Z",
          "2025-01-01T00:00:00.123457Z",
          "2026-01-01T00:00:00Z",
        )
      for ((index, createTime) in createTimes.withIndex()) {
        insertTestBasicReport(
          basicReportId = BASIC_REPORT_ID + index,
          externalBasicReportId = "private-date-report-$index",
          externalCampaignGroupId = CAMPAIGN_GROUP_ID,
          components =
            List(if (index % 2 == 0) 1 else 2) { provider ->
              ComponentSpec(
                cmmsDataProviderId = "private-date-provider-$index-$provider",
                cmmsEventGroupIds = listOf("private-date-event-group-$index-$provider"),
              )
            },
        )
        setTestReportCreateTime(BASIC_REPORT_ID + index, createTime)
      }
      for (dryRun in listOf(true, false)) {
        val result = newBackfiller(dryRun).run()
        assertThat(result.skipped).isEqualTo(4)
        assertThat(result.unmatchedScenarioHints.values).containsExactly(2, 2)
        assertThat(result.unmatchedScenarioCreateTimeRanges.keys)
          .containsExactlyElementsIn(result.unmatchedScenarioHints.keys)
        for ((hint, range) in result.unmatchedScenarioCreateTimeRanges) {
          val indexes = if ("A+B" in hint) 1 to 3 else 0 to 2
          assertThat(range.earliestCreateTime)
            .isEqualTo(CloudTimestamp.parseTimestamp(createTimes[indexes.first]).toProto())
          assertThat(range.latestCreateTime)
            .isEqualTo(CloudTimestamp.parseTimestamp(createTimes[indexes.second]).toProto())
          assertThat(hint).doesNotContain("private-")
        }
      }
    }

  @Test
  fun `scenario hint creation dates cover only reports included by the time filter`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val createTimes = listOf("2024-01-01T00:00:00Z", "2026-01-01T00:00:00Z")
      for ((index, createTime) in createTimes.withIndex()) {
        insertTestBasicReport(
          basicReportId = BASIC_REPORT_ID + index,
          externalBasicReportId = "private-filtered-report-$index",
          externalCampaignGroupId = CAMPAIGN_GROUP_ID,
          components = listOf(ComponentSpec(cmmsEventGroupIds = listOf("private-unknown-eg"))),
        )
        setTestReportCreateTime(BASIC_REPORT_ID + index, createTime)
      }
      val result =
        BasicReportReportingSetBackfiller(
            spannerClient,
            postgresClient,
            ID_GENERATOR,
            dryRun = true,
            createTimeAfter = CloudTimestamp.parseTimestamp(createTimes.first()).toProto(),
          )
          .run()
      assertThat(result.examined).isEqualTo(1)
      assertThat(result.unmatchedScenarioHints.values).containsExactly(1)
      val range = result.unmatchedScenarioCreateTimeRanges.values.single()
      assertThat(range.earliestCreateTime)
        .isEqualTo(CloudTimestamp.parseTimestamp(createTimes.last()).toProto())
      assertThat(range.latestCreateTime).isEqualTo(range.earliestCreateTime)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
    }

  @Test
  fun `scenario hint creation dates include earlier reports from a later consumer scan`() =
    runBlocking<Unit> {
      insertTestBasicReport(listOf(ComponentSpec(cmmsDataProviderId = "")))
      val laterTime = "2026-01-01T00:00:00Z"
      val earlierTime = "2024-01-01T00:00:00Z"
      setTestReportCreateTime(BASIC_REPORT_ID, laterTime)
      val otherReport = readInternalBasicReport().toBuilder()
      otherReport.cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID
      otherReport.externalBasicReportId = "private-other-consumer-report"
      for (summary in
        otherReport.resultDetailsBuilder
          .getResultGroupsBuilder(0)
          .getResultsBuilder(0)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .reportingUnitComponentSummaryBuilderList) {
        for (eventGroup in summary.eventGroupSummariesBuilderList) {
          eventGroup.cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID
        }
      }
      spannerClient.readWriteTransaction().run { txn ->
        txn.insertMeasurementConsumer(
          measurementConsumerId = MEASUREMENT_CONSUMER_ID + 1,
          measurementConsumer =
            measurementConsumer { cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID },
        )
        txn.insertBasicReport(
          basicReportId = BASIC_REPORT_ID + 1,
          measurementConsumerId = MEASUREMENT_CONSUMER_ID + 1,
          basicReport = otherReport.build(),
          state = BasicReport.State.SUCCEEDED,
          requestId = null,
        )
      }
      setTestReportCreateTime(BASIC_REPORT_ID + 1, earlierTime, MEASUREMENT_CONSUMER_ID + 1)
      val result = newBackfiller(dryRun = true).run()
      assertThat(result.examined).isEqualTo(2)
      assertThat(result.skipped).isEqualTo(2)
      assertThat(result.unmatchedScenarioHints.values).containsExactly(2)
      val range = result.unmatchedScenarioCreateTimeRanges.values.single()
      assertThat(range.earliestCreateTime)
        .isEqualTo(CloudTimestamp.parseTimestamp(earlierTime).toProto())
      assertThat(range.latestCreateTime)
        .isEqualTo(CloudTimestamp.parseTimestamp(laterTime).toProto())
      assertAnonymousHint(result)
    }

  @Test
  fun `scenario hints retain a distinct late shape after repeated weekly results`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(List(7) { listOf(0, 1) } + listOf(listOf(2)))
      addStackedReachToHintFixture()
      val result = newBackfiller(dryRun = true).run()
      assertThat(result.unmatchedScenarioHints.keys.single()).contains("A+B (7 results) vs C")
      assertAnonymousHint(result)
    }

  @Test
  fun `scenario hints explain A plus B versus C in every mode without resource IDs`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(2)))
      addStackedReachToHintFixture()
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      var hints: Map<String, Int>? = null
      for (dryRun in listOf(true, false)) {
        for (allowPartial in listOf(false, true)) {
          val result = newBackfiller(dryRun, allowPartial).run()
          assertThat(result.updated).isEqualTo(0)
          assertThat(result.unmatchedScenarioHints.values).containsExactly(1)
          val hint = result.unmatchedScenarioHints.keys.single()
          assertThat(hint).contains("A+B vs C")
          assertThat(hint).contains("unsupported-legacy-shape")
          assertThat(hint).contains("stacked=true")
          if (hints != null) assertThat(result.unmatchedScenarioHints).isEqualTo(hints)
          hints = result.unmatchedScenarioHints
          assertAnonymousHint(result)
          assertThat(readInternalBasicReport()).isEqualTo(before)
          assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
        }
      }
    }

  @Test
  fun `scenario hints distinguish changing exact scopes for one provider`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      addStackedReachToHintFixture()
      val result = newBackfiller(dryRun = true, allowPartialLegacyResults = true).run()
      assertThat(result.unmatchedScenarioHints.keys.single()).contains("A1+B vs A2+C")
      assertAnonymousHint(result)
    }

  @Test
  fun `scenario hints preserve repeated-component structure`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      addStackedReachToHintFixture()
      val result = newBackfiller(dryRun = true, allowPartialLegacyResults = true).run()
      assertThat(result.unmatchedScenarioHints.keys.single()).contains("A+A+B vs A+C")
      assertAnonymousHint(result)
    }

  @Test
  fun `scenario hints aggregate equivalent shapes despite different private identities`() =
    runBlocking<Unit> {
      createCampaignGroup()
      for (index in 0..1) {
        insertTestBasicReport(
          basicReportId = BASIC_REPORT_ID + index,
          externalBasicReportId = "private-report-$index",
          externalCampaignGroupId = CAMPAIGN_GROUP_ID,
          components =
            listOf(
              ComponentSpec(
                cmmsDataProviderId = "private-provider-$index-a",
                cmmsEventGroupIds = listOf("private-eg-$index-a"),
              ),
              ComponentSpec(
                cmmsDataProviderId = "private-provider-$index-b",
                cmmsEventGroupIds = listOf("private-eg-$index-b"),
              ),
            ),
        )
      }
      val result = newBackfiller(dryRun = true).run()
      assertThat(result.skipped).isEqualTo(2)
      assertThat(result.unmatchedScenarioHints.values).containsExactly(2)
      val hint = result.unmatchedScenarioHints.keys.single()
      assertThat(hint).contains("A+B")
      assertThat(hint).contains("missing-membership")
      assertThat(hint).doesNotContain("private-")
    }

  @Test
  fun `scenario hints identify unknown component identity without guessing its provider`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(listOf(ComponentSpec(cmmsDataProviderId = "")))
      val result = newBackfiller(dryRun = true, allowPartialLegacyResults = true).run()
      assertThat(result.unmatchedScenarioHints.keys.single()).contains("component-identity: U")
      assertAnonymousHint(result)
    }

  @Test
  fun `scenario hints exclude eligible partial repairs skipped only by the opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val result = newBackfiller(dryRun = true).run()
      assertThat(result.optInReportsSkipped).isEqualTo(1)
      assertThat(result.unmatchedScenarioHints).isEmpty()
      assertThat(result.unmatchedScenarioCreateTimeRanges).isEmpty()
    }

  @Test
  fun `scenario hints give missing membership reasons without exposing unknown EventGroups`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(
        listOf(ComponentSpec(cmmsEventGroupIds = listOf("private-unknown-event-group")))
      )
      val result = newBackfiller(dryRun = true).run()
      assertThat(result.unmatchedScenarioHints.keys.single()).contains("missing-membership: A")
      assertThat(result.unmatchedScenarioHints.toString())
        .doesNotContain("private-unknown-event-group")
      assertAnonymousHint(result)
    }

  @Test
  fun `scenario hints bound wide component previews while retaining their count`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(
        List(17) { ComponentSpec(cmmsEventGroupIds = listOf("private-unknown-event-group")) }
      )
      val result = newBackfiller(dryRun = true).run()
      val hint = result.unmatchedScenarioHints.keys.single()
      assertThat(hint).contains("+...(17 components)")
      assertThat(hint.count { it == '+' }).isEqualTo(12)
      assertAnonymousHint(result)
    }

  @Test
  fun `metric evidence dry run counts and skips a blank provider without request specs`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `metric evidence dry run restores a blank provider without request specs`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `metric evidence apply counts and skips a blank provider without request specs`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `metric evidence apply restores a blank provider without request specs`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `metric evidence restores two blank providers from explicit metric keys`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 2,
        expectedProviderIdsFilled = 2,
      )
    }

  @Test
  fun `metric evidence preserves repeated exact scopes while filling blank providers`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 2,
      )
    }

  @Test
  fun `metric evidence retains an exact populated ReportingSet while filling its provider`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = childId,
          )
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 0,
        expectedProviderIdsFilled = 1,
      )
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(childId)
    }

  @Test
  fun `metric evidence keeps unknown EventGroups blocking`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf("unknown-recorded-id"))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence keeps a metric provider contradicting membership blocking`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence does not infer from mixed custom and provider metrics`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf("custom-metric-component"),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence keeps ambiguous ownership blocking without a stored request`() =
    runBlocking<Unit> {
      createAmbiguousCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence does not choose among multiple metric providers with ambiguous ownership`() =
    runBlocking<Unit> {
      createAmbiguousCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence keeps empty provider metric identities blocking`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(""),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence keeps an additional metric provider without a summary blocking`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, "unknown-metric-provider"),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `metric evidence restores blank providers identified by intersection keys`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        null,
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
        ),
        emptyList(),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      val report = readInternalBasicReport()
      val details = report.resultDetails.toBuilder()
      details
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metricSetBuilder
        .addComponentIntersections(
          InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
            cmmsDataProviderIds += listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)
          }
        )
      spannerClient.readWriteTransaction().run { txn ->
        txn.updateBasicReportResultDetails(
          MEASUREMENT_CONSUMER_ID,
          BASIC_REPORT_ID,
          CAMPAIGN_GROUP_ID,
          details.build(),
        )
      }
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 2,
        expectedProviderIdsFilled = 2,
      )
    }

  @Test
  fun `provider inference counts a shared ID constrained by one requested provider in dry run`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )

      assertProviderInferenceMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference repairs a shared ID constrained by one requested provider`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )

      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference uses the complete membership to resolve a shared ID`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )

      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 2,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference uses the complete membership with the partial option enabled`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )

      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 2,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference proposes a request-constrained shared ID with the opt in`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )
      assertProviderInferenceMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference repairs a request-constrained shared ID with the opt in`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )
      assertProviderInferenceMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 1,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference proposes a complete-membership selection with the opt in`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )
      assertProviderInferenceMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 2,
        expectedProviderIdsFilled = 1,
      )
    }

  @Test
  fun `provider inference keeps multiple complete requested providers blocking`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )

      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `provider inference keeps memberships spanning different providers blocking`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_2, OTHER_EVENT_GROUP_ID),
      )

      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `provider inference does not select a complete provider excluded by the request`() =
    runBlocking<Unit> {
      insertProviderInferenceReport(
        requestedProviderIds = listOf(CMMS_DATA_PROVIDER_ID),
        missingProviderEventGroupIds = listOf(EVENT_GROUP_ID_1, OTHER_EVENT_GROUP_ID),
      )

      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore one provider with changing memberships`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0), listOf(0)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .removeEventGroupSummaries(0)
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `independent scopes do not substitute a smaller candidate`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = true,
      )
      val smallerId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      val report =
        readInternalBasicReport().toBuilder().setExternalCampaignGroupId(CAMPAIGN_GROUP_ID)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
      val group = readInternalBasicReport().resultDetails.getResultGroups(0)
      for (result in group.resultsList) {
        assertThat(
            result.metadata.reportingUnitSummary
              .getReportingUnitComponentSummary(0)
              .externalReportingSetId
          )
          .isNotEqualTo(smallerId)
      }
    }

  @Test
  fun `independent scopes exclude exact candidates in another Campaign Group`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = true,
      )
      val originalGroup = readReportingSet(CAMPAIGN_GROUP_ID)
      reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = "other-campaign-group"
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalCampaignGroupId = "other-campaign-group"
            primitive = originalGroup.primitive
          }
        }
      )
      reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = "z-other-group-scope"
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalCampaignGroupId = "other-campaign-group"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2)
              }
          }
        }
      )
      val report =
        readInternalBasicReport().toBuilder().setExternalCampaignGroupId(CAMPAIGN_GROUP_ID)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
      val summary =
        readInternalBasicReport()
          .resultDetails
          .getResultGroups(0)
          .getResults(0)
          .metadata
          .reportingUnitSummary
          .getReportingUnitComponentSummary(0)
      assertThat(summary.externalReportingSetId).isNotEqualTo("z-other-group-scope")
    }

  @Test
  fun `independent scopes count repairs in default dry run`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 4,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes count repairs in opt in dry run`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 4,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes count repairs in default apply`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 4,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes count repairs in opt in apply`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 4,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes restore scope changes with the same other provider`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = true,
      )

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes restore disjoint scopes for the same provider`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = true,
        sameOtherProvider = true,
      )

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes preserve repeated copies of different provider scopes`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = true,
        disjointScopes = false,
        sameOtherProvider = false,
      )

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 4,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore three exact scopes without a complete reference`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      val third = group.getResults(0).toBuilder()
      third.metadataBuilder.reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .removeEventGroupSummaries(1)
      third.metadataBuilder.reportingUnitSummaryBuilder.addReportingUnitComponentSummary(
        group.getResults(1).metadata.reportingUnitSummary.getReportingUnitComponentSummary(1)
      )
      third.metricSetBuilder.addComponents(group.getResults(1).metricSet.getComponents(1))
      group.addResults(third)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 5,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes preserve EventGroup order and repeated summaries`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = true,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      val summaries =
        report.resultDetailsBuilder
          .getResultGroupsBuilder(0)
          .getResultsBuilder(0)
          .metadataBuilder
          .reportingUnitSummaryBuilder
      val repeated = summaries.getReportingUnitComponentSummaryBuilder(0)
      repeated.addEventGroupSummaries(repeated.getEventGroupSummaries(0))
      val reordered = summaries.getReportingUnitComponentSummaryBuilder(1)
      val eventGroups = reordered.eventGroupSummariesList.reversed()
      reordered.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 4,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `independent scopes choose deterministically among equivalent ReportingSets`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = true,
      )
      for (id in listOf("a-exact-scope", "z-exact-scope")) {
        reportingSetsService.createReportingSet(
          createReportingSetRequest {
            externalReportingSetId = id
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalCampaignGroupId = CAMPAIGN_GROUP_ID
              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
                  eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2)
                }
            }
          }
        )
      }
      val report =
        readInternalBasicReport().toBuilder().setExternalCampaignGroupId(CAMPAIGN_GROUP_ID)
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
      val summary =
        readInternalBasicReport()
          .resultDetails
          .getResultGroups(0)
          .getResults(0)
          .metadata
          .reportingUnitSummary
          .getReportingUnitComponentSummary(0)
      assertThat(summary.externalReportingSetId).isEqualTo("z-exact-scope")
    }

  @Test
  fun `independent scopes preserve a populated exact ID despite equivalent candidates`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = true,
      )
      for (id in listOf("a-exact-scope", "z-exact-scope")) {
        reportingSetsService.createReportingSet(
          createReportingSetRequest {
            externalReportingSetId = id
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalCampaignGroupId = CAMPAIGN_GROUP_ID
              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
                  eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2)
                }
            }
          }
        )
      }
      val report =
        readInternalBasicReport().toBuilder().setExternalCampaignGroupId(CAMPAIGN_GROUP_ID)
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .externalReportingSetId = "a-exact-scope"
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
      val summary =
        readInternalBasicReport()
          .resultDetails
          .getResultGroups(0)
          .getResults(0)
          .metadata
          .reportingUnitSummary
          .getReportingUnitComponentSummary(0)
      assertThat(summary.externalReportingSetId).isEqualTo("a-exact-scope")
    }

  @Test
  fun `independent scopes exclude filtered candidates with identical EventGroups`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = true,
      )
      reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = "z-filtered-scope"
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalCampaignGroupId = CAMPAIGN_GROUP_ID
            filter = CUSTOM_COMPONENT_FILTER
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2)
              }
          }
        }
      )
      val report =
        readInternalBasicReport().toBuilder().setExternalCampaignGroupId(CAMPAIGN_GROUP_ID)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
      val summary =
        readInternalBasicReport()
          .resultDetails
          .getResultGroups(0)
          .getResults(0)
          .metadata
          .reportingUnitSummary
          .getReportingUnitComponentSummary(0)
      assertThat(summary.externalReportingSetId).isNotEqualTo("z-filtered-scope")
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes keep unknown membership blocking`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .getEventGroupSummariesBuilder(0)
        .cmmsEventGroupId = "unknown-event-group"
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes keep foreign consumer metadata blocking`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .getEventGroupSummariesBuilder(0)
        .cmmsMeasurementConsumerId = "other-consumer"
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes keep missing membership evidence blocking`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .clearEventGroupSummaries()
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  fun `independent scopes keep stacked metric positions blocking`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  fun `independent scopes keep conflicting metric identities blocking`() =
    runBlocking<Unit> {
      insertIndependentScopeReport(
        repeatedProviders = false,
        disjointScopes = false,
        sameOtherProvider = false,
      )
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metricSetBuilder
        .getComponentsBuilder(0)
        .key = "unrecorded-provider"
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  fun `mode counts distinguish skips in default dry run`() =
    runBlocking<Unit> { assertRepairModeCounts(dryRun = true, allowPartialLegacyResults = false) }

  @Test
  fun `mode counts distinguish skips in default apply`() =
    runBlocking<Unit> { assertRepairModeCounts(dryRun = false, allowPartialLegacyResults = false) }

  @Test
  fun `mode counts distinguish skips in opt in dry run`() =
    runBlocking<Unit> { assertRepairModeCounts(dryRun = true, allowPartialLegacyResults = true) }

  @Test
  fun `mode counts distinguish skips in opt in apply`() =
    runBlocking<Unit> { assertRepairModeCounts(dryRun = false, allowPartialLegacyResults = true) }

  @Test
  fun `partial restoration counts eligible reports without enabling writes`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      for (dryRun in listOf(true, false)) {
        val result = newBackfiller(dryRun).run()
        assertThat(result.partialLegacyReports).isEqualTo(1)
        assertThat(result.partialLegacyReportsBackfilled).isEqualTo(0)
        assertThat(result.standardReportsBackfilled).isEqualTo(0)
        assertThat(result.updated).isEqualTo(0)
        assertThat(result.skipped).isEqualTo(1)
        assertThat(result.alreadyValid).isEqualTo(0)
        assertThat(result.reportingSetsCreated).isEqualTo(0)
        assertThat(result.readyToRemoveReadPathFallback).isFalse()
        assertThat(readInternalBasicReport()).isEqualTo(before)
        assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      }
    }

  @Test
  fun `partial restoration repairs primitive legacy references with opt in`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val seeded = readInternalBasicReport().toBuilder()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      group.getResultsBuilder(1).metricSetBuilder.reportingUnitBuilder.addStackedIncrementalReach(7)
      writeTestReport(seeded.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `partial restoration repairs components under a valid Campaign Group with opt in`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertPartialLegacyReport(CAMPAIGN_GROUP_ID)

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `partial restoration preserves populated IDs under a valid Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertPartialLegacyReport(CAMPAIGN_GROUP_ID, firstProviderReportingSetId = childId)

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
      val result = readInternalBasicReport().resultDetails.resultGroupsList.single()
      for (entry in result.resultsList) {
        assertThat(
            entry.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
              .first()
              .externalReportingSetId
          )
          .isEqualTo(childId)
      }
    }

  @Test
  fun `partial restoration keeps ambiguous populated IDs blocking during migration`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID, firstProviderReportingSetId = childId)

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `partial restoration keeps missing metric component identities blocking`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val seeded = readInternalBasicReport().toBuilder()
      val firstResult = seeded.resultDetails.getResultGroups(0).getResults(0)
      seeded.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .addComponents(
          firstResult.metricSet.getComponents(0).toBuilder().setKey(OTHER_CMMS_DATA_PROVIDER_ID)
        )
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `partial restoration keeps request backed provider coverage strict`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID, keepRequestSpecs = true)

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `partial restoration keeps shifted stacked metric positions blocking`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val seeded = readInternalBasicReport().toBuilder()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val firstResult = group.getResults(0)
      val partialResult = group.getResultsBuilder(1)
      partialResult.metadataBuilder.reportingUnitSummaryBuilder
        .clearReportingUnitComponentSummary()
        .addReportingUnitComponentSummary(
          firstResult.metadata.reportingUnitSummary.getReportingUnitComponentSummary(1)
        )
      partialResult.metricSetBuilder
        .clearComponents()
        .addComponents(
          firstResult.metricSet.getComponents(0).toBuilder().setKey(OTHER_CMMS_DATA_PROVIDER_ID)
        )
      partialResult.metricSetBuilder.reportingUnitBuilder.addStackedIncrementalReach(3)
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `partial restoration keeps incorrect stacked metric cardinality blocking`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val seeded = readInternalBasicReport().toBuilder()
      seeded.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `run blocks inconsistent legacy provider coverage before migration`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val incompleteResult = group.getResults(0).toBuilder()
      incompleteResult.metadataBuilder.reportingUnitSummaryBuilder
        .removeReportingUnitComponentSummary(1)
      group.addResults(incompleteResult)
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks inconsistent legacy provider coverage with a valid Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val incompleteResult = group.getResults(0).toBuilder()
      incompleteResult.metadataBuilder.reportingUnitSummaryBuilder
        .removeReportingUnitComponentSummary(1)
      group.addResults(incompleteResult)
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run restores different legacy scopes independently during migration with the opt in`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val conflictingResult = group.getResults(0).toBuilder()
      val summary =
        conflictingResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.addEventGroupSummaries(
        summary.getEventGroupSummaries(0).toBuilder().setCmmsEventGroupId(EVENT_GROUP_ID_2)
      )
      group.addResults(conflictingResult)
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
      val before = readInternalBasicReport()
      val dryRun = newBackfiller(dryRun = true, allowPartialLegacyResults = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.complementaryPartialLegacyReportsBackfilled).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      val result = newBackfiller(dryRun = false, allowPartialLegacyResults = true).run()
      assertThat(result.updated).isEqualTo(1)
      assertOnlyCampaignGroupAndComponentIdsChanged(before, readInternalBasicReport())
      val summaries =
        readInternalBasicReport().resultDetails.resultGroupsList.single().resultsList.map {
          it.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.single()
        }
      assertThat(readReportingSet(summaries[0].externalReportingSetId).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1))
      assertThat(readReportingSet(summaries[1].externalReportingSetId).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      assertThat(newBackfiller(dryRun = false).run().alreadyValid).isEqualTo(1)
    }

  @Test
  fun `run accepts different legacy scopes when their exact references are already valid`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val firstChildId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      val secondChildId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = firstChildId,
          )
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val conflictingResult = group.getResults(0).toBuilder()
      val summary =
        conflictingResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.externalReportingSetId = secondChildId
      summary.addEventGroupSummaries(
        summary.getEventGroupSummaries(0).toBuilder().setCmmsEventGroupId(EVENT_GROUP_ID_2)
      )
      group.addResults(conflictingResult)
      writeTestReport(seeded.build())

      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      for (dryRun in listOf(true, false)) {
        for (allowPartial in listOf(false, true)) {
          val result = newBackfiller(dryRun, allowPartial).run()
          assertThat(result.alreadyValid).isEqualTo(1)
          assertThat(result.updated).isEqualTo(0)
          assertThat(result.skipped).isEqualTo(0)
          assertThat(result.optInReports).isEqualTo(0)
          assertThat(result.unmatchedScenarioHints).isEmpty()
          assertThat(readInternalBasicReport()).isEqualTo(before)
          assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
        }
      }
    }

  @Test
  fun `run migrates legacy EventGroup repetition with matching membership`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val repeatedResult = group.getResults(0).toBuilder()
      val summary =
        repeatedResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
      group.addResults(repeatedResult)
      writeTestReport(seeded.build())

      assertLegacyEventGroupSetRestoration(allowPartialLegacyResults = false)
    }

  @Test
  fun `run accepts complete IDs despite legacy EventGroup repetition`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(externalReportingSetId = childId)),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val repeatedResult = group.getResults(0).toBuilder()
      val summary =
        repeatedResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
      group.addResults(repeatedResult)
      writeTestReport(seeded.build())

      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      for (allowPartialLegacyResults in listOf(false, true)) {
        for (dryRun in listOf(true, false)) {
          val result = newBackfiller(dryRun, allowPartialLegacyResults).run()
          assertThat(result.updated).isEqualTo(0)
          assertThat(result.alreadyValid).isEqualTo(1)
          assertThat(result.skipped).isEqualTo(0)
          assertThat(result.partialLegacyReports).isEqualTo(0)
          assertThat(result.readyToRemoveReadPathFallback).isTrue()
          assertThat(readInternalBasicReport()).isEqualTo(before)
          assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
        }
      }
    }

  @Test
  fun `partial restoration accepts legacy EventGroup repetition with opt in`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val seeded = readInternalBasicReport().toBuilder()
      val summary =
        seeded.resultDetailsBuilder
          .getResultGroupsBuilder(0)
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
      writeTestReport(seeded.build())

      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      for (dryRun in listOf(true, false)) {
        val result = newBackfiller(dryRun).run()
        assertThat(result.updated).isEqualTo(0)
        assertThat(result.partialLegacyReports).isEqualTo(1)
        assertThat(result.partialLegacyReportsSkipped).isEqualTo(1)
        assertThat(result.otherReportsSkipped).isEqualTo(0)
        assertThat(result.skipped).isEqualTo(1)
        assertThat(readInternalBasicReport()).isEqualTo(before)
        assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      }

      assertLegacyEventGroupSetRestoration(allowPartialLegacyResults = true)
    }

  @Test
  fun `run preserves consistent legacy EventGroup repetition with reordered EventGroups`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val summary =
        group
          .getResultsBuilder(0)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
      val reorderedResult = group.getResults(0).toBuilder()
      val reorderedSummary =
        reorderedResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      val eventGroups = reorderedSummary.eventGroupSummariesList.sortedBy { it.cmmsEventGroupId }
      reorderedSummary.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      group.addResults(reorderedResult)
      writeTestReport(seeded.build())

      assertLegacyEventGroupSetRestoration(allowPartialLegacyResults = false)
    }

  @Test
  fun `partial restoration preserves consistent EventGroup repetition with opt in`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertPartialLegacyReport(INVALID_CAMPAIGN_GROUP_ID)
      val seeded = readInternalBasicReport().toBuilder()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      for (result in group.resultsBuilderList) {
        val summary =
          result.metadataBuilder.reportingUnitSummaryBuilder
            .getReportingUnitComponentSummaryBuilder(0)
        summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
      }
      val reorderedSummary =
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      val eventGroups = reorderedSummary.eventGroupSummariesList.sortedBy { it.cmmsEventGroupId }
      reorderedSummary.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      writeTestReport(seeded.build())

      assertLegacyEventGroupSetRestoration(allowPartialLegacyResults = true)
    }

  @Test
  fun `independent scopes preserve EventGroup repetitions across different memberships`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      val summary =
        group
          .getResultsBuilder(0)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
      val conflictingResult = group.getResults(0).toBuilder()
      val conflictingSummary =
        conflictingResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      val eventGroups =
        conflictingSummary.eventGroupSummariesList.filter {
          it.cmmsEventGroupId == EVENT_GROUP_ID_1
        }
      conflictingSummary.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      group.addResults(conflictingResult)
      writeTestReport(seeded.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `legacy provider order restores complete membership without opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(1, 0)))

      assertLegacyProviderOrderRestoration(allowPartialLegacyResults = false)
    }

  @Test
  fun `legacy provider order restores complete membership with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(1, 0)))

      assertLegacyProviderOrderRestoration(allowPartialLegacyResults = true)
    }

  @Test
  fun `legacy provider order counts reordered partial results without opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1, 2), listOf(2, 1)))
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      for (dryRun in listOf(true, false)) {
        val result = newBackfiller(dryRun).run()
        assertThat(result.partialLegacyReports).isEqualTo(1)
        assertThat(result.partialLegacyReportsSkipped).isEqualTo(1)
        assertThat(result.otherReportsSkipped).isEqualTo(0)
        assertThat(result.updated).isEqualTo(0)
        assertThat(result.standardReportsBackfilled).isEqualTo(0)
        assertThat(result.partialLegacyReportsBackfilled).isEqualTo(0)
        assertThat(result.skipped).isEqualTo(1)
        assertThat(result.reportingSetsCreated).isEqualTo(0)
        assertThat(result.readyToRemoveReadPathFallback).isFalse()
        assertThat(readInternalBasicReport()).isEqualTo(before)
        assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      }
    }

  @Test
  fun `legacy provider order restores reordered partial results with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1, 2), listOf(2, 1)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `legacy provider order blocks mixed stacked and unordered results`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(1, 0)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore reordered results with different memberships`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(1, 0)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(1)
        .removeEventGroupSummaries(0)
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `legacy repeated providers restore interleaved identities without opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 1, 0)))

      assertLegacyProviderOrderRestoration(allowPartialLegacyResults = false)
      assertRepeatedProviderReferences(expectedReportingSetCount = 2)
    }

  @Test
  fun `legacy repeated providers restore full matches in default dry run`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        repeatEventGroups = false,
        distinctMemberships = false,
      )
    }

  @Test
  fun `legacy repeated providers restore full matches in default apply`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        repeatEventGroups = false,
        distinctMemberships = false,
      )
    }

  @Test
  fun `legacy repeated providers restore full matches in opt in dry run`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        repeatEventGroups = false,
        distinctMemberships = false,
      )
    }

  @Test
  fun `legacy repeated providers restore full matches in opt in apply`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        repeatEventGroups = false,
        distinctMemberships = false,
      )
    }

  @Test
  fun `legacy repeated providers preserve EventGroup order and repetition`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        repeatEventGroups = true,
        distinctMemberships = false,
      )
    }

  @Test
  fun `legacy repeated providers restore distinct memberships in default dry run`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        repeatEventGroups = false,
        distinctMemberships = true,
      )
    }

  @Test
  fun `legacy repeated providers restore distinct memberships in default apply`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        repeatEventGroups = false,
        distinctMemberships = true,
      )
    }

  @Test
  fun `legacy repeated providers restore distinct memberships in opt in dry run`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        repeatEventGroups = false,
        distinctMemberships = true,
      )
    }

  @Test
  fun `legacy repeated providers restore distinct memberships in opt in apply`() =
    runBlocking<Unit> {
      assertRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        repeatEventGroups = false,
        distinctMemberships = true,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `legacy repeated providers restore reordered distinct memberships`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for ((index, componentIndex) in listOf(1, 2).withIndex()) {
        group
          .getResultsBuilder(index)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(componentIndex)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertLegacyProviderOrderRestoration(allowPartialLegacyResults = false)
      assertRepeatedProviderReferences(expectedReportingSetCount = 3)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore repeated providers with changed memberships`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val result = report.resultDetailsBuilder.getResultGroupsBuilder(0).getResultsBuilder(1)
      for (componentIndex in listOf(1, 2)) {
        result.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(componentIndex)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `legacy repeated providers keep reordered stacked reach blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3, 0))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers allow differing scope copy counts with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 1), listOf(1, 0, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(2)
        .removeEventGroupSummaries(0)
      for (componentIndex in listOf(2, 3)) {
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(componentIndex)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `partial repeated providers restore identical scopes with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 1)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `partial repeated providers count identical scopes in default dry run`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = false)

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 2,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count identical scopes in opt in dry run`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = false)

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 2,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count identical scopes in default apply`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = false)

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 2,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count identical scopes in opt in apply`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = false)

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 2,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count distinct scopes in default dry run`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count distinct scopes in opt in dry run`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count distinct scopes in default apply`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count distinct scopes in opt in apply`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers restore with reference after subset`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(1, 0), listOf(0, 1, 0)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers restore different retained scopes across three results`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 0), listOf(0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for (index in listOf(0, 1)) {
        group
          .getResultsBuilder(index)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(1)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers preserve EventGroup order and repetitions`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      val repeated =
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(1)
      repeated.addEventGroupSummaries(repeated.getEventGroupSummaries(0))
      val reordered =
        group
          .getResultsBuilder(0)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      val eventGroups = reordered.eventGroupSummariesList.reversed()
      reordered.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers reuse populated references`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = false)
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      val report = readInternalBasicReport().toBuilder()
      report.externalCampaignGroupId = CAMPAIGN_GROUP_ID
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(1)
        .externalReportingSetId = childId
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
      assertThat(
          readInternalBasicReport()
            .resultDetails
            .getResultGroups(0)
            .getResults(1)
            .metadata
            .reportingUnitSummary
            .getReportingUnitComponentSummary(1)
            .externalReportingSetId
        )
        .isEqualTo(childId)
    }

  @Test
  fun `partial repeated providers count reduced identical scope repetitions`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 1), listOf(1, 0, 0)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `partial repeated providers do not infer omitted component metrics`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .removeComponents(0)
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `partial repeated providers allow excess identical copy counts with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1, 2), listOf(0, 0, 0, 1)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore recorded scopes absent from the longest result`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(1)
        .getEventGroupSummariesBuilder(0)
        .cmmsEventGroupId = EVENT_GROUP_ID_1
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `partial repeated providers keep stacked subset blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 0)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  fun `partial repeated providers keep stacked reference blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 0)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3, 0))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers keep unknown membership blocking`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for (index in listOf(0, 1)) {
        group
          .getResultsBuilder(index)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(1)
          .getEventGroupSummariesBuilder(0)
          .cmmsEventGroupId = "unknown-event-group"
      }
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  fun `partial repeated providers keep conflicting metric identity blocking`() =
    runBlocking<Unit> {
      insertPartialRepeatedProviderReport(distinctMemberships = true)
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .getComponentsBuilder(1)
        .key = "dp3"
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
      val result = newBackfiller(dryRun = true, allowPartialLegacyResults = true).run()
      assertThat(result.metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `partial repeated providers count differing identical copy counts in default dry run`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1, 2), listOf(0, 0, 0, 1)))

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count differing identical copy counts in opt in dry run`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1, 2), listOf(0, 0, 0, 1)))

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count differing identical copy counts in default apply`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1, 2), listOf(0, 0, 0, 1)))

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers count differing identical copy counts in opt in apply`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1, 2), listOf(0, 0, 0, 1)))

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers count differing distinct copy counts in default dry run`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 1), listOf(1, 0, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(2)
        .removeEventGroupSummaries(0)
      for (index in listOf(2, 3)) {
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(index)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers count differing distinct copy counts in opt in dry run`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 1), listOf(1, 0, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(2)
        .removeEventGroupSummaries(0)
      for (index in listOf(2, 3)) {
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(index)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers count differing distinct copy counts in default apply`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 1), listOf(1, 0, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(2)
        .removeEventGroupSummaries(0)
      for (index in listOf(2, 3)) {
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(index)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `partial repeated providers count differing distinct copy counts in opt in apply`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 1), listOf(1, 0, 0, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(2)
        .removeEventGroupSummaries(0)
      for (index in listOf(2, 3)) {
        group
          .getResultsBuilder(1)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(index)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 0,
      )
    }

  @Test
  fun `partial repeated providers use scope reference with fewer copies than subset`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 0, 0, 1), listOf(0, 0, 1, 2)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 0)
    }

  @Test
  fun `complementary repeated providers count repairs in default dry run`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `complementary repeated providers count repairs in opt in dry run`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))

      assertPartialRepeatedProviderMode(
        dryRun = true,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `complementary repeated providers count repairs in default apply`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = false,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `complementary repeated providers count repairs in opt in apply`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  fun `complementary repeated providers restore disjoint scopes`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0), listOf(1, 1)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary repeated providers restore three overlapping subsets`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 2, 2), listOf(0, 2)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary repeated providers restore differing copy counts`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 0, 0, 2)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary repeated providers preserve independent complete groups`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetails.getResultGroups(0)
      report.resultDetailsBuilder.addResultGroups(
        group.toBuilder().clearResults().addResults(group.getResults(0))
      )
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary repeated providers reuse populated references`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0), listOf(1, 1)))
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      val report = readInternalBasicReport().toBuilder()
      report.externalCampaignGroupId = CAMPAIGN_GROUP_ID
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .externalReportingSetId = childId
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
      val summaries =
        readInternalBasicReport()
          .resultDetails
          .getResultGroups(0)
          .getResults(0)
          .metadata
          .reportingUnitSummary
          .reportingUnitComponentSummaryList
      assertThat(summaries.map { it.externalReportingSetId }).containsExactly(childId, childId)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `complementary repeated providers preserve EventGroup order and repetitions`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      val result = report.resultDetailsBuilder.getResultGroupsBuilder(0).getResultsBuilder(0)
      val repeated =
        result.metadataBuilder.reportingUnitSummaryBuilder.getReportingUnitComponentSummaryBuilder(
          0
        )
      repeated.addEventGroupSummaries(repeated.getEventGroupSummaries(0))
      val reordered =
        result.metadataBuilder.reportingUnitSummaryBuilder.getReportingUnitComponentSummaryBuilder(
          1
        )
      val eventGroups = reordered.eventGroupSummariesList.reversed()
      reordered.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      writeTestReport(report.build())

      assertPartialRepeatedProviderMode(
        dryRun = false,
        allowPartialLegacyResults = true,
        expectedReportingSetCount = 3,
        expectedComplementaryReports = 1,
      )
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore complementary repeated providers with different memberships`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for ((resultIndex, componentIndex) in listOf(1, 0).withIndex()) {
        group
          .getResultsBuilder(resultIndex)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(componentIndex)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary repeated providers keep stacked reach blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `complementary repeated providers keep unknown membership blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for ((resultIndex, indexes) in listOf(listOf(0, 1), listOf(0)).withIndex()) {
        for (index in indexes) {
          group
            .getResultsBuilder(resultIndex)
            .metadataBuilder
            .reportingUnitSummaryBuilder
            .getReportingUnitComponentSummaryBuilder(index)
            .getEventGroupSummariesBuilder(0)
            .cmmsEventGroupId = "unknown-event-group"
        }
      }
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `complementary repeated providers keep foreign membership blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(2)
        .getEventGroupSummariesBuilder(0)
        .cmmsEventGroupId = EVENT_GROUP_ID_4
      writeTestReport(report.build())

      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
      assertBlockingIdentityRuns()
    }

  @Test
  fun `complementary partial results count repairs without opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(2, 1)))
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      for (dryRun in listOf(true, false)) {
        val result = newBackfiller(dryRun).run()
        assertThat(result.partialLegacyReports).isEqualTo(1)
        assertThat(result.complementaryPartialLegacyReports).isEqualTo(1)
        assertThat(result.referencedPartialLegacyReports).isEqualTo(0)
        assertThat(result.partialLegacyReportsSkipped).isEqualTo(1)
        assertThat(result.complementaryPartialLegacyReportsSkipped).isEqualTo(1)
        assertThat(result.referencedPartialLegacyReportsSkipped).isEqualTo(0)
        assertThat(result.complementaryPartialLegacyReportsBackfilled).isEqualTo(0)
        assertThat(result.updated).isEqualTo(0)
        assertThat(result.skipped).isEqualTo(1)
        assertThat(result.otherReportsSkipped).isEqualTo(0)
        assertThat(result.reportingSetsCreated).isEqualTo(0)
        assertThat(result.reportWritesSuppressedByDryRun).isEqualTo(0)
        assertThat(result.readyToRemoveReadPathFallback).isFalse()
        assertThat(readInternalBasicReport()).isEqualTo(before)
        assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      }
    }

  @Test
  fun `complementary partial results restore overlapping subsets with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary partial results restore disjoint subsets with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0), listOf(1)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary partial results restore three overlapping subsets with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(1, 2), listOf(2, 0)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary partial results preserve independent complete groups`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1, 2), listOf(2, 1, 0)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      val completeGroup = group.build()
      for ((index, removedIndex) in listOf(2, 1).withIndex()) {
        val result = group.getResultsBuilder(index)
        result.metadataBuilder.reportingUnitSummaryBuilder.removeReportingUnitComponentSummary(
          removedIndex
        )
        result.metricSetBuilder.removeComponents(removedIndex)
      }
      report.resultDetailsBuilder.addResultGroups(completeGroup)
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary partial results preserve populated references under a valid Campaign Group`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0), listOf(1)))
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      val report = readInternalBasicReport().toBuilder()
      report.externalCampaignGroupId = CAMPAIGN_GROUP_ID
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .externalReportingSetId = childId
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
      val summary =
        readInternalBasicReport()
          .resultDetails
          .getResultGroups(0)
          .getResults(0)
          .metadata
          .reportingUnitSummary
          .getReportingUnitComponentSummary(0)
      assertThat(summary.externalReportingSetId).isEqualTo(childId)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `independent scopes restore complementary results with different memberships`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .removeEventGroupSummaries(0)
      writeTestReport(report.build())

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  fun `complementary partial results keep stacked reach blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  fun `complementary repeated providers restore identical scopes with opt in`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 0, 2)))

      assertPartialLegacyRestoration(expectedComplementaryReports = 1)
    }

  @Test
  @Suppress("DEPRECATION")
  fun `complementary partial results keep unknown EventGroups blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(1)
        .getEventGroupSummariesBuilder(0)
        .cmmsEventGroupId = "unknown-event-group"
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  @Suppress("DEPRECATION")
  fun `complementary partial results keep foreign consumer metadata blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(1)
        .getEventGroupSummariesBuilder(0)
        .cmmsMeasurementConsumerId = "other-consumer"
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  fun `complementary partial results keep conflicting metric identities blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metricSetBuilder
        .addComponents(group.getResults(1).metricSet.getComponents(1))
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  fun `complementary partial results keep stored request coverage strict`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2)))
      val report = readInternalBasicReport().toBuilder()
      report.detailsBuilder.addResultGroupSpecs(
        resultGroupSpec {
          reportingUnit =
            dataProviderReportingUnit(
              listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID, "dp3")
            )
        }
      )
      writeTestReport(report.build())

      assertLegacyMembershipConflict()
    }

  @Test
  fun `complementary partial results keep empty results blocking`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(0, 2), emptyList()))

      assertLegacyMembershipConflict()
    }

  @Test
  fun `legacy provider order treats stacked reach independently per group`() =
    runBlocking<Unit> {
      insertLegacyProviderOrderReport(listOf(listOf(0, 1), listOf(1, 0)))
      val report = readInternalBasicReport().toBuilder()
      val stackedGroup = report.resultDetails.getResultGroups(0).toBuilder()
      stackedGroup.clearResults()
      val stackedResult = report.resultDetails.getResultGroups(0).getResults(0).toBuilder()
      stackedResult.metricSetBuilder.reportingUnitBuilder.addAllStackedIncrementalReach(
        listOf(7, 3)
      )
      stackedGroup.addResults(stackedResult).addResults(stackedResult)
      report.resultDetailsBuilder.addResultGroups(stackedGroup)
      writeTestReport(report.build())

      assertLegacyProviderOrderRestoration(allowPartialLegacyResults = false)
    }

  @Test
  fun `run blocks inconsistent legacy component order with stacked reach`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      group
        .getResultsBuilder(0)
        .metricSetBuilder
        .reportingUnitBuilder
        .addAllStackedIncrementalReach(listOf(7, 3))
      val conflictingResult = group.getResults(0).toBuilder()
      val summary = conflictingResult.metadataBuilder.reportingUnitSummaryBuilder
      val components = summary.reportingUnitComponentSummaryList.reversed()
      summary.clearReportingUnitComponentSummary().addAllReportingUnitComponentSummary(components)
      group.addResults(conflictingResult)
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
      assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    }

  @Test
  fun `run migrates consistent legacy provider coverage with partial metrics`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      group.addResults(group.getResults(0))
      writeTestReport(seeded.build())
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.skipped).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val applied = newBackfiller(dryRun = false).run()
      assertThat(applied.updated).isEqualTo(1)
      assertThat(applied.readyToRemoveReadPathFallback).isTrue()
      assertOnlyCampaignGroupAndComponentIdsChanged(before, readInternalBasicReport())
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `run migrates independent legacy result groups with reordered EventGroups`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val firstGroup = seeded.resultDetails.getResultGroups(0).toBuilder()
      firstGroup
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .removeReportingUnitComponentSummary(1)
      val reorderedResult = firstGroup.getResults(0).toBuilder()
      val summary =
        reorderedResult.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
      val eventGroups = summary.eventGroupSummariesList.reversed()
      summary.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      firstGroup.addResults(reorderedResult)
      val secondGroup = seeded.resultDetails.getResultGroups(0).toBuilder()
      secondGroup
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .removeReportingUnitComponentSummary(0)
      secondGroup.getResultsBuilder(0).metricSetBuilder.clearComponents()
      seeded.resultDetailsBuilder
        .clearResultGroups()
        .addResultGroups(firstGroup)
        .addResultGroups(secondGroup)
      writeTestReport(seeded.build())
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.skipped).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val applied = newBackfiller(dryRun = false).run()
      assertThat(applied.updated).isEqualTo(1)
      assertThat(applied.readyToRemoveReadPathFallback).isTrue()
      assertOnlyCampaignGroupAndComponentIdsChanged(before, readInternalBasicReport())
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `run counts legacy component repairs without a Campaign Group migration`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      writeTestReport(seeded.build())
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.backfilledWithoutRequestSpecs).isEqualTo(1)
      assertThat(dryRun.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(dryRun.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val applied = newBackfiller(dryRun = false).run()
      assertThat(applied.updated).isEqualTo(1)
      assertThat(applied.backfilledWithoutRequestSpecs).isEqualTo(1)
      assertThat(applied.toString()).contains("backfilledWithoutRequestSpecs=1")
      assertThat(applied.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(applied.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertOnlyCampaignGroupAndComponentIdsChanged(before, readInternalBasicReport())
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.backfilledWithoutRequestSpecs).isEqualTo(0)
    }

  @Test
  fun `run migrates a primitive Campaign Group without stored result group specs`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
      group.title = "legacy result group"
      group
        .getResultsBuilder(0)
        .metricSetBuilder
        .getComponentsBuilder(0)
        .valueBuilder
        .nonCumulativeBuilder
        .reach = 344000
      group.addResults(group.getResults(0))
      seeded.resultDetailsBuilder.addResultGroups(group.build())
      writeTestReport(seeded.build())
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      val dryRun = newBackfiller(dryRun = true).run()

      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.standardReportsBackfilled).isEqualTo(1)
      assertThat(dryRun.partialLegacyReports).isEqualTo(0)
      assertThat(dryRun.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(dryRun.backfilledWithoutRequestSpecs).isEqualTo(1)
      assertThat(dryRun.componentSummariesFilled).isEqualTo(4)
      assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.standardReportsBackfilled).isEqualTo(1)
      assertThat(result.partialLegacyReports).isEqualTo(0)
      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.backfilledWithoutRequestSpecs).isEqualTo(1)
      assertThat(result.componentSummariesFilled).isEqualTo(4)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.externalCampaignGroupId).isNotEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      val campaignGroup = readReportingSet(migrated.externalCampaignGroupId)
      assertThat(campaignGroup.externalCampaignGroupId).isEqualTo(migrated.externalCampaignGroupId)
      assertThat(campaignGroup.primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      assertOnlyCampaignGroupAndComponentIdsChanged(before, migrated)
      assertThat(readReportingSet(INVALID_CAMPAIGN_GROUP_ID))
        .isEqualTo(reportingSetsBefore.single())
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.backfilledWithoutRequestSpecs).isEqualTo(0)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `run migrates a composite Campaign Group without stored result group specs`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metricSetBuilder
        .getComponentsBuilder(0)
        .valueBuilder
        .nonCumulativeBuilder
        .reach = 344000
      seeded.resultDetailsBuilder.addResultGroups(seeded.resultDetails.getResultGroups(0))
      writeTestReport(seeded.build())
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()

      val dryRun = newBackfiller(dryRun = true).run()

      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(dryRun.backfilledWithoutRequestSpecs).isEqualTo(1)
      assertThat(dryRun.componentSummariesFilled).isEqualTo(4)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.backfilledWithoutRequestSpecs).isEqualTo(1)
      assertThat(result.componentSummariesFilled).isEqualTo(4)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.externalCampaignGroupId).isNotEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      val campaignGroup = readReportingSet(migrated.externalCampaignGroupId)
      assertThat(campaignGroup.externalCampaignGroupId).isEqualTo(migrated.externalCampaignGroupId)
      assertThat(campaignGroup.primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      val componentIds =
        migrated.resultDetails.resultGroupsList
          .first()
          .resultsList
          .single()
          .metadata
          .reportingUnitSummary
          .reportingUnitComponentSummaryList
          .map { it.externalReportingSetId }
      assertThat(componentIds.toSet()).hasSize(2)
      for (id in componentIds) {
        assertThat(readReportingSet(id).externalCampaignGroupId)
          .isEqualTo(migrated.externalCampaignGroupId)
      }
      assertOnlyCampaignGroupAndComponentIdsChanged(before, migrated)
      for (reportingSet in reportingSetsBefore) {
        assertThat(readReportingSet(reportingSet.externalReportingSetId)).isEqualTo(reportingSet)
      }
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `run blocks an empty legacy result group without stored request specs`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        INVALID_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder.addResultGroups(internalResultGroup {})
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks empty legacy component summaries without stored request specs`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .addResults(InternalResultGroupKt.result {})
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks conflicting legacy metric identities without stored request specs`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `run blocks linked legacy results without stored request specs`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      writeTestReport(seeded.build())
      linkReportResult()

      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().linkedResultsBlocking).isEqualTo(1)
    }

  @Test
  fun `run blocks a populated legacy component ID before primitive migration`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        INVALID_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec(externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID)),
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks mixed populated and blank legacy component IDs before composite migration`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createNonCampaignGroup(CUSTOM_COMPONENT_ID, listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      val components = compositeUniverseComponents().toMutableList()
      components[0] = components[0].copy(externalReportingSetId = CUSTOM_COMPONENT_ID)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components,
      )
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks an empty legacy group with a valid Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport()
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder.addResultGroups(internalResultGroup {})
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks empty legacy summaries with a valid Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport()
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder
        .getResultGroupsBuilder(0)
        .addResults(InternalResultGroupKt.result {})
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks missing legacy groups with a valid Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport()
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder.clearResultGroups()
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks empty legacy groups even when all component IDs are populated`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val componentId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport(externalReportingSetId = componentId)
      val seeded = readInternalBasicReport().toBuilder()
      seeded.detailsBuilder.clearResultGroupSpecs()
      seeded.resultDetailsBuilder.addResultGroups(internalResultGroup {})
      writeTestReport(seeded.build())

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run migrates a primitive Campaign Group with a populated filtered custom component`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          )
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val customBefore = readReportingSet(CUSTOM_COMPONENT_ID)
      val setsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.componentSummariesFilled).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.externalCampaignGroupId).isNotEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(migrated)
        .isEqualTo(before.copy { externalCampaignGroupId = migrated.externalCampaignGroupId })
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID)).isEqualTo(customBefore)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  @Test
  fun `run continues past 65535 distinct unknown EventGroups`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec(cmmsEventGroupIds = List(65535) { "unknown-$it" })),
      )
      val unresolvedBefore = readInternalBasicReport()
      val nextReportId = "next-report"
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID + 1,
        externalBasicReportId = nextReportId,
        externalCampaignGroupId = CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.examined).isEqualTo(2)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(unresolvedBefore)
      assertThat(readComponentSummaryReportingSetId(nextReportId)).isNotEmpty()
    }

  @Test
  fun `run blocks missing requested result group`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val original = readInternalBasicReport()
      writeTestReport(
        original.copy {
          details =
            details.copy {
              resultGroupSpecs += resultGroupSpec {
                reportingUnit = dataProviderReportingUnit(listOf(OTHER_CMMS_DATA_PROVIDER_ID))
              }
            }
        }
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks requested result group has zero results`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val original = readInternalBasicReport()
      writeTestReport(
        original.copy {
          details =
            details.copy {
              resultGroupSpecs += resultGroupSpec {
                reportingUnit = dataProviderReportingUnit(listOf(OTHER_CMMS_DATA_PROVIDER_ID))
              }
            }
          resultDetails = resultDetails.copy { resultGroups += internalResultGroup {} }
        }
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks populated custom contradiction with another blank ID`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      createNonCampaignGroup("second-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "second-custom-component")),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          ),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        listOf(CUSTOM_COMPONENT_ID, "second-custom-component"),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks populated custom contradiction with all complete IDs`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          )
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks missing populated provider ReportingSet with sibling repair`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(externalReportingSetId = "missing-provider-reporting-set"),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks populated provider ReportingSet has different membership`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val wrongId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(externalReportingSetId = wrongId),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks missing populated provider ReportingSet with all IDs complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(externalReportingSetId = "missing-provider-reporting-set")),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks populated filtered provider ReportingSet retained during repair`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          ),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks foreign consumer in provider EventGroup evidence`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      changeRecordedEventGroupConsumer("foreign-consumer")
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks foreign consumer in custom EventGroup evidence`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      changeRecordedEventGroupConsumer("foreign-consumer")
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run preserves valid populated provider retained during sibling repair`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val validId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(externalReportingSetId = validId),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val out = newBackfiller(dryRun = false).run()
      assertThat(out.updated).isEqualTo(1)
      assertThat(out.skipped).isEqualTo(0)
      assertThat(out.readyToRemoveReadPathFallback).isTrue()
      val migrated =
        readInternalBasicReport().resultDetails.resultGroupsList.single().resultsList.single()
      assertThat(migrated.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.first())
        .isEqualTo(
          before.resultDetails.resultGroupsList
            .single()
            .resultsList
            .single()
            .metadata
            .reportingUnitSummary
            .reportingUnitComponentSummaryList
            .first()
        )
      assertThat(migrated.metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
    }

  @Test
  fun `run preserves valid populated custom retained during sibling repair`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      createNonCampaignGroup("second-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "second-custom-component")),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          ),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        listOf("second-custom-component"),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val out = newBackfiller(dryRun = false).run()
      assertThat(out.updated).isEqualTo(1)
      assertThat(out.skipped).isEqualTo(0)
      assertThat(out.readyToRemoveReadPathFallback).isTrue()
      val migrated =
        readInternalBasicReport().resultDetails.resultGroupsList.single().resultsList.single()
      assertThat(migrated.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.first())
        .isEqualTo(
          before.resultDetails.resultGroupsList
            .single()
            .resultsList
            .single()
            .metadata
            .reportingUnitSummary
            .reportingUnitComponentSummaryList
            .first()
        )
      assertThat(migrated.metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
    }

  private suspend fun changeRecordedEventGroupConsumer(consumerId: String) {
    val details = readInternalBasicReport().resultDetails.toBuilder()
    val summary =
      details
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
    @Suppress("DEPRECATION")
    for (eventGroup in summary.eventGroupSummariesBuilderList) {
      eventGroup.cmmsMeasurementConsumerId = consumerId
    }
    replaceTestResultDetails(details.build())
  }

  @Test
  fun `run blocks an extra result group without a requested group`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      writeTestReport(
        before.copy {
          resultDetails =
            resultDetails.copy { resultGroups += before.resultDetails.resultGroupsList.single() }
        }
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks foreign EventGroup ownership with populated provider ID`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(externalReportingSetId = childId)),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      changeRecordedEventGroupConsumer("foreign-consumer")
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks foreign EventGroup ownership with populated custom ID`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          )
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      changeRecordedEventGroupConsumer("foreign-consumer")
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run accepts absent legacy EventGroup consumer identity`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      changeRecordedEventGroupConsumer("")
      val before = readInternalBasicReport()
      val setsBefore = readAllReportingSets()
      assertThat(newBackfiller(dryRun = true).run().updated).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)
      val applied = newBackfiller(dryRun = false).run()
      assertThat(applied.updated).isEqualTo(1)
      assertThat(applied.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `run blocks populated provider membership mismatch with all IDs complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(externalReportingSetId = childId)),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run fills proven blank DataProvider identity and preserves public metric identity`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.dataProviderIdsFilled).isEqualTo(1)
      assertThat(dryRun.backfilledWithoutRequestSpecs).isEqualTo(0)
      assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(1)
      assertThat(result.backfilledWithoutRequestSpecs).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val publicResult = readPublicBasicReport().resultGroupsList.single().resultsList.single()
      assertThat(publicResult.metricSet.componentsList.single().key).isEqualTo("dataProviders/dp")
      assertThat(
          publicResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
            .single()
            .component
        )
        .isEqualTo(publicResult.metricSet.componentsList.single().key)
      assertThat(readInternalBasicReport().details).isEqualTo(before.details)
      assertThat(
          readInternalBasicReport()
            .resultDetails
            .resultGroupsList
            .single()
            .resultsList
            .single()
            .metricSet
        )
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  @Test
  fun `run fills proven DataProvider identity even when its ReportingSet ID is populated`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = childId,
          )
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(1)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(childId)
    }

  @Test
  fun `run blocks blank DataProvider without request evidence despite unique membership`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(listOf(ComponentSpec(cmmsDataProviderId = "")))
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks DataProvider identity conflicting with stored request`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks inferred DataProvider whose EventGroups belong to another provider`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks blank DataProvider spanning multiple providers`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, OTHER_EVENT_GROUP_ID),
          )
        ),
        emptyList(),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks conflicting DataProvider metric identities before writes`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks a requested provider missing from summaries and metrics`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvedComponents).isEqualTo(1)
    }

  @Test
  fun `run blocks empty provider summaries in a sibling result group`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val original = readInternalBasicReport()
      writeTestReport(
        original.copy {
          details =
            details.copy {
              resultGroupSpecs += resultGroupSpec {
                reportingUnit = dataProviderReportingUnit(listOf(OTHER_CMMS_DATA_PROVIDER_ID))
              }
            }
          resultDetails =
            resultDetails.copy {
              resultGroups += internalResultGroup { results += InternalResultGroupKt.result {} }
            }
        }
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks duplicate provider summaries masking a requested provider`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(), ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks missing provider summaries before declaring complete IDs valid`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(externalReportingSetId = childId)),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks missing requested provider after resolving a blank summary identity`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run requires requested provider summary coverage in every result`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val resultDetails = readInternalBasicReport().resultDetails.toBuilder()
      val incompleteResult = resultDetails.getResultGroups(0).getResults(0).toBuilder()
      incompleteResult.metadataBuilder.reportingUnitSummaryBuilder
        .removeReportingUnitComponentSummary(1)
      resultDetails.getResultGroupsBuilder(0).addResults(incompleteResult)
      replaceTestResultDetails(resultDetails.build())
      assertBlockingIdentityRuns()
    }

  @Test
  fun `primitive migration preserves partial metrics with complete inferred provider coverage`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
          ComponentSpec(),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.skipped).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.details).isEqualTo(before.details)
      val migratedResult = migrated.resultDetails.resultGroupsList.single().resultsList.single()
      assertThat(migratedResult.metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(
          migratedResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.map {
            it.cmmsDataProviderId
          }
        )
        .containsExactly(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID)
        .inOrder()
      assertThat(readReportingSet(migrated.externalCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `primitive migration accepts complete provider summaries without component metrics`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
        emptyList(),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(readReportingSet(migrated.externalCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
    }

  @Test
  fun `run blocks requested provider metric without a component summary`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `run blocks provider metric without a summary when summary IDs are complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = childId,
          )
        ),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks provider metric missing a summary after blank provider resolution`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `run requires provider metric summary coverage in the same result`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val resultDetails = readInternalBasicReport().resultDetails.toBuilder()
      val otherResult = resultDetails.getResultGroups(0).getResults(0).toBuilder()
      otherResult.metadataBuilder.reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .apply {
          cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID
          @Suppress("DEPRECATION") clearEventGroupSummaries()
          @Suppress("DEPRECATION")
          addEventGroupSummaries(
            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
              .eventGroupSummary {
                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                cmmsEventGroupId = OTHER_EVENT_GROUP_ID
              }
          )
        }
      resultDetails.getResultGroupsBuilder(0).addResults(otherResult)
      replaceTestResultDetails(resultDetails.build())
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks intersection naming an unrequested provider`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `run blocks intersection naming a requested provider missing from summaries`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks intersection with a blank provider identity`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, ""))
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks provider intersections for custom ReportingSet components`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run preserves intersection values with inferred reordered summaries and no component metrics`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
        ),
        emptyList(),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID))
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.dataProviderIdsFilled).isEqualTo(1)
      assertThat(dryRun.metricSetIdentityConflicts).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(1)
      assertThat(result.metricSetIdentityConflicts).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migratedResult =
        readInternalBasicReport().resultDetails.resultGroupsList.single().resultsList.single()
      assertThat(migratedResult.metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(
          migratedResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.map {
            it.cmmsDataProviderId
          }
        )
        .containsExactly(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID)
        .inOrder()
    }

  @Test
  fun `run validates intersection identities when all summaries are already complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = childId,
          )
        ),
        emptyList(),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run preserves populated DataProvider identity with reordered partial metric keys`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
          ComponentSpec(),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(
          readInternalBasicReport()
            .resultDetails
            .resultGroupsList
            .single()
            .resultsList
            .single()
            .metadata
            .reportingUnitSummary
            .reportingUnitComponentSummaryList
            .map { it.cmmsDataProviderId }
        )
        .containsExactly(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID)
        .inOrder()
    }

  @Test
  fun `run blocks conflicting custom metric ID even when the other ReportingSet exists`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_1))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf("other-custom-component"),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks blank custom metric ID before any migration writes`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf(""),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = true).run().unresolvableMetricSetComponents).isEqualTo(1)
    }

  @Test
  fun `run blocks blank metric ID even when all summary IDs are complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          )
        ),
        listOf(""),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run preserves filtered custom identities with reordered and partial metric keys`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "other-custom-component")),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        listOf("other-custom-component", CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(readComponentSummaryReportingSetIds())
        .containsExactly(CUSTOM_COMPONENT_ID, "other-custom-component")
        .inOrder()
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID).filter).isEqualTo(CUSTOM_COMPONENT_FILTER)
      assertThat(readInternalBasicReport().details).isEqualTo(before.details)
      assertThat(
          readInternalBasicReport()
            .resultDetails
            .resultGroupsList
            .single()
            .resultsList
            .single()
            .metricSet
        )
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
    }

  @Test
  fun `reuses the existing child ReportingSet when its membership matches`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.reportingSetsReused).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(childId)
    }

  @Test
  fun `creates a ReportingSet when no child membership matches`() =
    runBlocking<Unit> {
      createCampaignGroup()
      // Covers only one of the two EventGroups, so it must not match.
      createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      insertTestBasicReport()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.reportingSetsCreated).isEqualTo(1)
      assertThat(result.reportingSetsReused).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)

      val backfilledId: String = readComponentSummaryReportingSetId()
      assertThat(backfilledId).isNotEmpty()
      val created: ReportingSet =
        readCampaignGroupReportingSets().single { it.externalReportingSetId == backfilledId }
      assertThat(created.externalCampaignGroupId).isEqualTo(CAMPAIGN_GROUP_ID)
      assertThat(created.primitive.eventGroupKeysList.map { it.cmmsEventGroupId })
        .containsExactly(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2)
    }

  @Test
  fun `migrates primitive reference without changing the original ReportingSet`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()

      val originalReportingSet = readReportingSet(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(originalReportingSet.externalCampaignGroupId).isEmpty()
      assertThat(originalReportingSet.primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))

      val migratedBasicReport = readInternalBasicReport()
      val synthesizedCampaignGroupId = migratedBasicReport.externalCampaignGroupId
      assertThat(synthesizedCampaignGroupId).isNotEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(synthesizedCampaignGroupId)
      val synthesizedCampaignGroup = readReportingSet(synthesizedCampaignGroupId)
      assertThat(synthesizedCampaignGroup.externalCampaignGroupId)
        .isEqualTo(synthesizedCampaignGroupId)
      assertThat(synthesizedCampaignGroup.primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      assertThat(readPublicBasicReport().campaignGroup)
        .isEqualTo(
          ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, synthesizedCampaignGroupId).toName()
        )

      val rerunResult = newBackfiller(dryRun = false).run()

      assertThat(rerunResult.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(rerunResult.alreadyValid).isEqualTo(1)
      assertThat(rerunResult.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `reuses an equivalent valid Campaign Group for a primitive reference`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createEquivalentCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(EQUIVALENT_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(EQUIVALENT_CAMPAIGN_GROUP_ID)
      assertThat(
          readAllReportingSets().filter { it.externalCampaignGroupId == it.externalReportingSetId }
        )
        .containsExactly(readReportingSet(EQUIVALENT_CAMPAIGN_GROUP_ID))
    }

  @Test
  fun `primitive migration rewrites populated components under the new Campaign Group`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(
              cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
              externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID,
            ),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
          ),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      val migratedBasicReport = readInternalBasicReport()
      val componentReportingSetIds = readComponentSummaryReportingSetIds()
      assertThat(componentReportingSetIds).containsNoneOf(INVALID_CAMPAIGN_GROUP_ID, "")
      for (componentReportingSetId in componentReportingSetIds) {
        assertThat(readReportingSet(componentReportingSetId).externalCampaignGroupId)
          .isEqualTo(migratedBasicReport.externalCampaignGroupId)
      }
    }

  @Test
  fun `primitive migration preserves a filtered custom component identity`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertCustomComponentBasicReport(
        requestedMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID,
        recordedEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(CUSTOM_COMPONENT_ID)
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID).filter).isEqualTo(CUSTOM_COMPONENT_FILTER)
      val migratedBasicReport = readInternalBasicReport()
      assertThat(
          migratedBasicReport.details.resultGroupSpecsList
            .single()
            .reportingUnit
            .reportingSetKeys
            .reportingSetKeysList
            .single()
            .externalReportingSetId
        )
        .isEqualTo(CUSTOM_COMPONENT_ID)
      assertThat(
          migratedBasicReport.resultDetails.resultGroupsList
            .single()
            .resultsList
            .single()
            .metricSet
            .reportingSetComponentsList
            .single()
            .externalReportingSetId
        )
        .isEqualTo(CUSTOM_COMPONENT_ID)
      val publicResult = readPublicBasicReport().resultGroupsList.single().resultsList.single()
      val customComponentName =
        ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, CUSTOM_COMPONENT_ID).toName()
      assertThat(
          publicResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
            .single()
            .component
        )
        .isEqualTo(customComponentName)
      assertThat(publicResult.metricSet.componentsList.map { it.key })
        .containsExactly(customComponentName)
    }

  @Test
  fun `composite migration preserves a filtered composite custom component identity`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCompositeCustomComponent()
      insertCustomComponentBasicReport(
        requestedMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID,
        recordedEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(CUSTOM_COMPONENT_ID)
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID).filter).isEqualTo(CUSTOM_COMPONENT_FILTER)
      val publicResult = readPublicBasicReport().resultGroupsList.single().resultsList.single()
      val customComponentName =
        ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, CUSTOM_COMPONENT_ID).toName()
      assertThat(
          publicResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
            .single()
            .component
        )
        .isEqualTo(customComponentName)
      assertThat(publicResult.metricSet.componentsList.map { it.key })
        .containsExactly(customComponentName)
    }

  @Test
  fun `run blocks a custom composite component owned by another consumer`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCompositeCustomComponent()
      insertCustomComponentBasicReport(
        requestedMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID,
        recordedEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )

      val dryRunResult = newBackfiller(dryRun = true).run()

      assertThat(dryRunResult.updated).isEqualTo(0)
      assertThat(dryRunResult.skipped).isEqualTo(1)
      assertThat(dryRunResult.readyToRemoveReadPathFallback).isFalse()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets().map { it.externalReportingSetId })
        .containsExactly(
          INVALID_CAMPAIGN_GROUP_ID,
          CUSTOM_COMPONENT_ID,
          CUSTOM_COMPONENT_PRIMITIVE_1_ID,
          CUSTOM_COMPONENT_PRIMITIVE_2_ID,
        )
    }

  @Test
  fun `run blocks custom composite metadata missing a reachable EventGroup`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCompositeCustomComponent()
      insertCustomComponentBasicReport(
        requestedMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID,
        recordedEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )

      val dryRunResult = newBackfiller(dryRun = true).run()

      assertThat(dryRunResult.updated).isEqualTo(0)
      assertThat(dryRunResult.skipped).isEqualTo(1)
      assertThat(dryRunResult.readyToRemoveReadPathFallback).isFalse()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets().map { it.externalReportingSetId })
        .containsExactly(
          INVALID_CAMPAIGN_GROUP_ID,
          CUSTOM_COMPONENT_ID,
          CUSTOM_COMPONENT_PRIMITIVE_1_ID,
          CUSTOM_COMPONENT_PRIMITIVE_2_ID,
        )
    }

  @Test
  fun `primitive migration blocks a custom component owned by another consumer`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertCustomComponentBasicReport(
        requestedMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID,
        recordedEventGroupIds = listOf(EVENT_GROUP_ID_1),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets().map { it.externalReportingSetId })
        .containsExactly(INVALID_CAMPAIGN_GROUP_ID, CUSTOM_COMPONENT_ID)
    }

  @Test
  fun `primitive migration blocks conflicting custom component EventGroups`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertCustomComponentBasicReport(
        requestedMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID,
        recordedEventGroupIds = listOf(EVENT_GROUP_ID_2),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets().map { it.externalReportingSetId })
        .containsExactly(INVALID_CAMPAIGN_GROUP_ID, CUSTOM_COMPONENT_ID)
    }

  @Test
  fun `primitive migration blocks a Campaign Group change when results are linked`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )
      linkReportResult()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.linkedResultsBlocking).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets().map { it.externalReportingSetId })
        .containsExactly(INVALID_CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `primitive migration does not guess a custom identity without request evidence`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(cmmsDataProviderId = "", externalReportingSetId = AMBIGUOUS_COMPONENT_ID),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readComponentSummaryReportingSetIds())
        .containsExactly(AMBIGUOUS_COMPONENT_ID, "")
        .inOrder()
    }

  @Test
  fun `primitive migration infers a unique blank DataProvider`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      assertThat(readComponentSummaryReportingSetId())
        .isEqualTo(readInternalBasicReport().externalCampaignGroupId)
    }

  @Test
  fun `primitive migration includes report EventGroups outside the referenced subset`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createNonCampaignGroup(EVENT_GROUP_DIRECTORY_REPORTING_SET_ID, listOf(EVENT_GROUP_ID_3))
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2)),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_3)),
          ),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(0)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      val migratedBasicReport = readInternalBasicReport()
      assertThat(
          readReportingSet(migratedBasicReport.externalCampaignGroupId).primitive.eventGroupKeysList
        )
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(EVENT_GROUP_ID_3),
        )
      assertThat(readReportingSet(INVALID_CAMPAIGN_GROUP_ID).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
    }

  @Test
  fun `primitive migration resolves a blank DataProvider outside the referenced subset`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createNonCampaignGroup(EVENT_GROUP_DIRECTORY_REPORTING_SET_ID, listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      assertThat(
          readReportingSet(readInternalBasicReport().externalCampaignGroupId)
            .primitive
            .eventGroupKeysList
        )
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
    }

  @Test
  fun `primitive migration reuses a Campaign Group matching the complete report universe`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createNonCampaignGroup(EVENT_GROUP_DIRECTORY_REPORTING_SET_ID, listOf(EVENT_GROUP_ID_2))
      createEquivalentCampaignGroup(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
          ),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(EQUIVALENT_CAMPAIGN_GROUP_ID)
      assertThat(
          readAllReportingSets().filter { it.externalCampaignGroupId == it.externalReportingSetId }
        )
        .containsExactly(readReportingSet(EQUIVALENT_CAMPAIGN_GROUP_ID))
    }

  @Test
  fun `primitive migration creates distinct Campaign Groups for distinct report universes`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createNonCampaignGroup(
        EVENT_GROUP_DIRECTORY_REPORTING_SET_ID,
        listOf(EVENT_GROUP_ID_2, EVENT_GROUP_ID_3),
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
          ),
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID_2,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID_2,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_3)),
          ),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(2)
      assertThat(result.updated).isEqualTo(2)
      val firstCampaignGroupId =
        readInternalBasicReport(EXTERNAL_BASIC_REPORT_ID).externalCampaignGroupId
      val secondCampaignGroupId =
        readInternalBasicReport(EXTERNAL_BASIC_REPORT_ID_2).externalCampaignGroupId
      assertThat(firstCampaignGroupId).isNotEqualTo(secondCampaignGroupId)
      assertThat(readReportingSet(firstCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      assertThat(readReportingSet(secondCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_3))
      assertThat(readComponentSummaryReportingSetIds(EXTERNAL_BASIC_REPORT_ID))
        .containsNoneOf("", INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetIds(EXTERNAL_BASIC_REPORT_ID_2))
        .containsNoneOf("", INVALID_CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `shares child ReportingSets across legacy references resolving to one Campaign Group`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createNonCampaignGroup(
        SECOND_INVALID_CAMPAIGN_GROUP_ID,
        listOf(EVENT_GROUP_ID_2, EVENT_GROUP_ID_3),
      )
      val initialComponents =
        listOf(
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2, EVENT_GROUP_ID_3)),
        )
      val expandedComponents =
        initialComponents +
          listOf(
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_3)),
          )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = initialComponents,
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID_2,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID_2,
        externalCampaignGroupId = SECOND_INVALID_CAMPAIGN_GROUP_ID,
        components = initialComponents,
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID_3,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID_3,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = expandedComponents,
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID_4,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID_4,
        externalCampaignGroupId = SECOND_INVALID_CAMPAIGN_GROUP_ID,
        components = expandedComponents,
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.reportingSetsCreated).isEqualTo(4)
      assertThat(result.updated).isEqualTo(4)
      val migratedCampaignGroupIds =
        listOf(
            EXTERNAL_BASIC_REPORT_ID,
            EXTERNAL_BASIC_REPORT_ID_2,
            EXTERNAL_BASIC_REPORT_ID_3,
            EXTERNAL_BASIC_REPORT_ID_4,
          )
          .map { readInternalBasicReport(it).externalCampaignGroupId }
      assertThat(migratedCampaignGroupIds)
        .containsExactlyElementsIn(List(4) { migratedCampaignGroupIds.first() })
      assertThat(readComponentSummaryReportingSetIds(EXTERNAL_BASIC_REPORT_ID_3))
        .containsExactlyElementsIn(readComponentSummaryReportingSetIds(EXTERNAL_BASIC_REPORT_ID_4))

      val campaignGroupId = migratedCampaignGroupIds.first()
      val childMemberships =
        readAllReportingSets()
          .filter {
            it.externalCampaignGroupId == campaignGroupId &&
              it.externalReportingSetId != campaignGroupId
          }
          .map { reportingSet ->
            reportingSet.primitive.eventGroupKeysList.map { it.cmmsEventGroupId }.toSet()
          }
      assertThat(childMemberships)
        .containsExactly(
          setOf(EVENT_GROUP_ID_1),
          setOf(EVENT_GROUP_ID_2, EVENT_GROUP_ID_3),
          setOf(EVENT_GROUP_ID_2),
          setOf(EVENT_GROUP_ID_3),
        )
    }

  @Test
  fun `dry run creation count matches apply across legacy references`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createNonCampaignGroup(SECOND_INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_2))
      val components =
        listOf(
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = components,
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID_2,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID_2,
        externalCampaignGroupId = SECOND_INVALID_CAMPAIGN_GROUP_ID,
        components = components,
      )
      val reportingSetsBefore = readAllReportingSets()

      val dryRunResult = newBackfiller(dryRun = true).run()

      assertThat(dryRunResult.reportingSetsCreated).isEqualTo(2)
      assertThat(dryRunResult.updated).isEqualTo(2)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val appliedResult = newBackfiller(dryRun = false).run()

      assertThat(appliedResult.reportingSetsCreated).isEqualTo(dryRunResult.reportingSetsCreated)
      assertThat(appliedResult.updated).isEqualTo(dryRunResult.updated)
    }

  @Test
  fun `primitive migration does not drop EventGroups from the referenced ReportingSet`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))),
      )
      val reportingSetsBefore = readAllReportingSets()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

  @Test
  fun `primitive migration requires the referenced ReportingSet to match a component`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
          ),
      )
      val reportingSetsBefore = readAllReportingSets()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetIds()).containsExactly("", "")
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

  @Test
  fun `primitive migration skips unknown EventGroups`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components =
          listOf(ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_NOT_IN_UNIVERSE))),
      )
      val reportingSetsBefore = readAllReportingSets()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

  @Test
  fun `does not self-heal a missing Campaign Group`() =
    runBlocking<Unit> {
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = MISSING_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
    }

  @Test
  fun `does not self-heal a ReportingSet assigned to another Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = childId,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readReportingSet(childId).externalCampaignGroupId).isEqualTo(CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
    }

  @Test
  fun `composite migration blocks requested provider missing from summaries and metrics`() =
    runBlocking<Unit> {
      createCompositeCustomComponent()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CUSTOM_COMPONENT_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().compositeCampaignGroupsMigrated).isEqualTo(0)
    }

  @Test
  fun `composite migration blocks missing provider after blank summary resolution`() =
    runBlocking<Unit> {
      createCompositeCustomComponent()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CUSTOM_COMPONENT_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().compositeCampaignGroupsMigrated).isEqualTo(0)
    }

  @Test
  fun `composite migration preserves partial metrics with complete inferred provider coverage`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.skipped).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.dataProviderIdsFilled).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.details).isEqualTo(before.details)
      assertThat(migrated.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(readReportingSet(migrated.externalCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID))
        .isEqualTo(
          reportingSetsBefore.single {
            it.externalReportingSetId == COMPOSITE_NON_CAMPAIGN_GROUP_ID
          }
        )
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `migrates a composite reference to a primitive Campaign Group`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = compositeUniverseComponents(),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(2)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()

      val originalComposite = readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(originalComposite.externalCampaignGroupId).isEmpty()
      assertThat(originalComposite.hasComposite()).isTrue()

      val migratedBasicReport = readInternalBasicReport()
      val synthesizedCampaignGroupId = migratedBasicReport.externalCampaignGroupId
      assertThat(synthesizedCampaignGroupId).isNotEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      val synthesizedCampaignGroup = readReportingSet(synthesizedCampaignGroupId)
      assertThat(synthesizedCampaignGroup.externalCampaignGroupId)
        .isEqualTo(synthesizedCampaignGroupId)
      assertThat(synthesizedCampaignGroup.primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )

      val componentReportingSetIds = readComponentSummaryReportingSetIds()
      assertThat(componentReportingSetIds).hasSize(2)
      for (componentReportingSetId in componentReportingSetIds) {
        assertThat(componentReportingSetId).isNotEqualTo(synthesizedCampaignGroupId)
        assertThat(readReportingSet(componentReportingSetId).externalCampaignGroupId)
          .isEqualTo(synthesizedCampaignGroupId)
      }
      assertThat(readPublicBasicReport().campaignGroup)
        .isEqualTo(
          ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, synthesizedCampaignGroupId).toName()
        )

      val rerunResult = newBackfiller(dryRun = false).run()

      assertThat(rerunResult.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(rerunResult.alreadyValid).isEqualTo(1)
      assertThat(rerunResult.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `composite migration rewrites populated components under the new Campaign Group`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID),
            ComponentSpec(),
            ComponentSpec(
              cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
              cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
            ),
          ),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      val migratedComponentIds = readComponentSummaryReportingSetIds()
      assertThat(migratedComponentIds).doesNotContain(INVALID_CAMPAIGN_GROUP_ID)
      for (migratedComponentId in migratedComponentIds) {
        assertThat(readReportingSet(migratedComponentId).externalCampaignGroupId)
          .isEqualTo(readInternalBasicReport().externalCampaignGroupId)
      }
    }

  @Test
  fun `run fills proven blank DataProvider identities during composite migration`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
          ),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
        ),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(2)
      val publicResult = readPublicBasicReport().resultGroupsList.single().resultsList.single()
      assertThat(
          publicResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.map {
            it.component
          }
        )
        .containsExactlyElementsIn(publicResult.metricSet.componentsList.map { it.key })
      assertThat(
          readReportingSet(readInternalBasicReport().externalCampaignGroupId)
            .primitive
            .eventGroupKeysList
        )
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
    }

  @Test
  fun `run blocks composite migration with conflicting custom composite metric identities`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createCompositeCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
          )
        ),
        listOf("other-custom-component"),
        emptyList(),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks composite migration with blank metric ReportingSet identity`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        compositeUniverseComponents(),
        listOf(""),
        emptyList(),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks composite migration with blank DataProvider without request evidence`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(
          ComponentSpec(cmmsDataProviderId = ""),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        ),
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run preserves filtered composite custom identity with partial metric keys`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createCompositeCustomComponent()
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "other-custom-component")),
        listOf(
          ComponentSpec(cmmsDataProviderId = ""),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.metricSetIdentityConflicts).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID).filter).isEqualTo(CUSTOM_COMPONENT_FILTER)
      assertThat(readComponentSummaryReportingSetIds())
        .containsExactly(CUSTOM_COMPONENT_ID, "other-custom-component")
        .inOrder()
      assertThat(
          readInternalBasicReport()
            .resultDetails
            .resultGroupsList
            .single()
            .resultsList
            .single()
            .metricSet
        )
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
    }

  @Test
  fun `composite migration skips unknown EventGroups`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          listOf(ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_NOT_IN_UNIVERSE))),
      )
      val reportingSetsBefore = readAllReportingSets()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

  @Test
  fun `composite migration blocks provider metrics without component summaries`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(OTHER_CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `composite migration blocks intersections after resolving blank summary providers`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        emptyList(),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().metricSetIdentityConflicts).isEqualTo(1)
    }

  @Test
  fun `composite migration preserves valid intersections with inferred provider summaries`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
        ),
        emptyList(),
        emptyList(),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      addIntersectionMetric(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      val before = readInternalBasicReport()
      val originalComposite = readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      val reportingSetsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.metricSetIdentityConflicts).isEqualTo(0)
      assertThat(dryRun.dataProviderIdsFilled).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.metricSetIdentityConflicts).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.details).isEqualTo(before.details)
      assertThat(migrated.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)).isEqualTo(originalComposite)
    }

  @Test
  fun `composite migration includes report EventGroups outside the referenced subset`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createNonCampaignGroup(EVENT_GROUP_DIRECTORY_REPORTING_SET_ID, listOf(EVENT_GROUP_ID_4))
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          compositeUniverseComponents() +
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_4)),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(0)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.updated).isEqualTo(1)
      val migratedCampaignGroup =
        readReportingSet(readInternalBasicReport().externalCampaignGroupId)
      assertThat(migratedCampaignGroup.primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
          eventGroupKey(EVENT_GROUP_ID_4),
        )
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID).hasComposite()).isTrue()
      assertThat(readComponentSummaryReportingSetIds()).doesNotContain("")
    }

  @Test
  fun `composite migration reuses a Campaign Group matching the complete report universe`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createNonCampaignGroup(EVENT_GROUP_DIRECTORY_REPORTING_SET_ID, listOf(EVENT_GROUP_ID_4))
      reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = EQUIVALENT_CAMPAIGN_GROUP_ID
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalCampaignGroupId = EQUIVALENT_CAMPAIGN_GROUP_ID
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2)
                eventGroupKeys += eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID)
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_4)
              }
          }
        }
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          compositeUniverseComponents() +
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_4)),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(EQUIVALENT_CAMPAIGN_GROUP_ID)
      assertThat(
          readAllReportingSets().filter { it.externalCampaignGroupId == it.externalReportingSetId }
        )
        .containsExactly(readReportingSet(EQUIVALENT_CAMPAIGN_GROUP_ID))
    }

  @Test
  fun `composite migration creates distinct Campaign Groups for distinct report universes`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createNonCampaignGroup(
        EVENT_GROUP_DIRECTORY_REPORTING_SET_ID,
        listOf(EVENT_GROUP_ID_4, EVENT_GROUP_ID_5),
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          compositeUniverseComponents() +
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_4)),
      )
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID_2,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID_2,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          compositeUniverseComponents() +
            ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_5)),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(2)
      assertThat(result.updated).isEqualTo(2)
      val firstCampaignGroupId =
        readInternalBasicReport(EXTERNAL_BASIC_REPORT_ID).externalCampaignGroupId
      val secondCampaignGroupId =
        readInternalBasicReport(EXTERNAL_BASIC_REPORT_ID_2).externalCampaignGroupId
      assertThat(firstCampaignGroupId).isNotEqualTo(secondCampaignGroupId)
      assertThat(readReportingSet(firstCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
          eventGroupKey(EVENT_GROUP_ID_4),
        )
      assertThat(readReportingSet(secondCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
          eventGroupKey(EVENT_GROUP_ID_5),
        )
    }

  @Test
  fun `composite migration does not drop EventGroups from the referenced ReportingSet`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )
      val reportingSetsBefore = readAllReportingSets()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

  @Test
  fun `does not migrate a composite assigned to another Campaign Group`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createCompositeNonCampaignGroup(externalCampaignGroupId = CAMPAIGN_GROUP_ID)
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `composite migration treats an omitted right operand as empty`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      val synthesizedCampaignGroup =
        readReportingSet(readInternalBasicReport().externalCampaignGroupId)
      assertThat(synthesizedCampaignGroup.primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
    }

  @Test
  fun `composite migration reuses an equivalent primitive Campaign Group`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = compositeUniverseComponents(),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(readInternalBasicReport().externalCampaignGroupId).isEqualTo(CAMPAIGN_GROUP_ID)
      assertThat(
          readAllReportingSets().filter { it.externalCampaignGroupId == it.externalReportingSetId }
        )
        .containsExactly(readReportingSet(CAMPAIGN_GROUP_ID))
    }

  @Test
  fun `dry run simulates composite migration without writing`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = compositeUniverseComponents(),
      )
      val reportingSetsBefore = readAllReportingSets()

      val result = newBackfiller(dryRun = true).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetIds()).containsExactly("", "")
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

  @Test
  fun `does not infer blank DataProvider when EventGroup ID is ambiguous`() =
    runBlocking<Unit> {
      createAmbiguousCampaignGroup()
      insertTestBasicReport(
        listOf(ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)))
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readCampaignGroupReportingSets().map { it.externalReportingSetId })
        .containsExactly(CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `does not migrate an empty primitive with null CampaignGroupId`() =
    runBlocking<Unit> {
      createEmptyNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = EMPTY_NON_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readReportingSet(EMPTY_NON_CAMPAIGN_GROUP_ID).externalCampaignGroupId).isEmpty()
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
    }

  @Test
  fun `does not migrate a composite whose primitive universe is empty`() =
    runBlocking<Unit> {
      createEmptyCompositeNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = EMPTY_COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport().externalCampaignGroupId)
        .isEqualTo(EMPTY_COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
    }

  @Test
  fun `leaves a BasicReport that already has external_reporting_set_id untouched`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport(externalReportingSetId = childId)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.alreadyValid).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(childId)
    }

  @Test
  fun `run migrates a primitive Campaign Group when every component ID is populated`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec(externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID)),
      )
      val before = readInternalBasicReport()
      val reportingSetsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(dryRun.alreadyValid).isEqualTo(0)
      assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.alreadyValid).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.externalCampaignGroupId).isNotEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(migrated.details).isEqualTo(before.details)
      assertThat(migrated.state).isEqualTo(before.state)
      assertThat(migrated.createTime).isEqualTo(before.createTime)
      val componentId = readComponentSummaryReportingSetId()
      assertThat(componentId).isNotEqualTo(INVALID_CAMPAIGN_GROUP_ID)
      assertThat(readReportingSet(componentId).externalCampaignGroupId)
        .isEqualTo(migrated.externalCampaignGroupId)
      assertThat(readReportingSet(migrated.externalCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      assertThat(readReportingSet(INVALID_CAMPAIGN_GROUP_ID))
        .isEqualTo(
          reportingSetsBefore.single { it.externalReportingSetId == INVALID_CAMPAIGN_GROUP_ID }
        )
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `dry run writes nothing`() =
    runBlocking<Unit> {
      createCampaignGroup()
      // No matching child, so a non-dry run would create one.
      insertTestBasicReport()

      val result = newBackfiller(dryRun = true).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      // Neither database was modified.
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
      assertThat(readCampaignGroupReportingSets().map { it.externalReportingSetId })
        .containsExactly(CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `dry run simulates primitive migration without writing`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID,
        components = listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = true).run()

      assertThat(result.primitiveCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readReportingSet(INVALID_CAMPAIGN_GROUP_ID).externalCampaignGroupId).isEmpty()
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
    }

  @Test
  fun `reports not ready when a component summary has no EventGroups`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(cmmsEventGroupIds = emptyList())

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readComponentSummaryReportingSetId()).isEmpty()
    }

  @Test
  fun `mints nothing when a sibling component summary in the same BasicReport is unresolvable`() =
    runBlocking<Unit> {
      createCampaignGroup()
      insertTestBasicReport(
        listOf(
          // Resolvable, and no existing child matches, so this would be minted on its
          // own.
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2)),
          // Unresolvable: carries no EventGroups at all.
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = emptyList(),
          ),
        )
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      // The resolvable component must not have left an orphaned ReportingSet behind.
      assertThat(readCampaignGroupReportingSets().map { it.externalReportingSetId })
        .containsExactly(CAMPAIGN_GROUP_ID)
      assertThat(readComponentSummaryReportingSetIds()).containsExactly("", "")
    }

  @Test
  fun `leaves an already valid component summary untouched while backfilling its sibling`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport(
        listOf(
          ComponentSpec(externalReportingSetId = childId),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
          ),
        )
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(1)
      val reportingSetIds: List<String> = readComponentSummaryReportingSetIds()
      assertThat(reportingSetIds).hasSize(2)
      assertThat(reportingSetIds[0]).isEqualTo(childId)
      assertThat(reportingSetIds[1]).isNotEmpty()
      assertThat(reportingSetIds[1]).isNotEqualTo(childId)
    }

  @Test
  fun `backfilled BasicReport exposes reporting_set through the public read path`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport()

      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(1)

      // The read path silently omits reporting_set for an unbackfilled component summary, so
      // this
      // is what actually proves the BasicReport is serveable again.
      val componentSummary =
        readPublicBasicReport()
          .resultGroupsList
          .single()
          .resultsList
          .single()
          .metadata
          .reportingUnitSummary
          .reportingUnitComponentSummaryList
          .single()
      assertThat(componentSummary.reportingSet)
        .isEqualTo(ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, childId).toName())
    }

  private fun newBackfiller(dryRun: Boolean, allowPartialLegacyResults: Boolean = false) =
    BasicReportReportingSetBackfiller(
      spannerClient,
      postgresClient,
      ID_GENERATOR,
      dryRun,
      allowPartialLegacyResults = allowPartialLegacyResults,
    )

  @Test
  fun `run blocks an ambiguous blank DataProvider even with request evidence`() =
    runBlocking<Unit> {
      createAmbiguousCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks conflicting custom metric identity when summary IDs are already complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          )
        ),
        listOf("other-custom-component"),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run accepts partial custom metric identities without requiring one entry per component`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "other-custom-component")),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.metricSetIdentityConflicts).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(readComponentSummaryReportingSetIds())
        .containsExactly(CUSTOM_COMPONENT_ID, "other-custom-component")
        .inOrder()
    }

  @Test
  fun `run continues past metric conflict and keeps overall readiness false`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf("other-custom-component"),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val before = readInternalBasicReport()
      createCampaignGroup()
      insertTestBasicReport(
        BASIC_REPORT_ID_2,
        EXTERNAL_BASIC_REPORT_ID_2,
        CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )
      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.metricSetIdentityConflicts).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readComponentSummaryReportingSetId(EXTERNAL_BASIC_REPORT_ID_2)).isNotEmpty()
    }

  @Test
  fun `run blocks empty custom summaries in a sibling result group before migration`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      addCustomResultWithoutSummaries("other-custom-component")

      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvedComponents).isEqualTo(1)
    }

  @Test
  fun `run blocks empty custom summaries in another result of the same group`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val details = readInternalBasicReport().resultDetails
      val group = details.resultGroupsList.single()
      val emptySummaryResult =
        group.resultsList.single().copy {
          metadata =
            metadata.copy {
              reportingUnitSummary =
                reportingUnitSummary.copy { reportingUnitComponentSummary.clear() }
            }
        }
      replaceTestResultDetails(
        details.copy {
          resultGroups.clear()
          resultGroups += group.copy { results += emptySummaryResult }
        }
      )

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks empty custom summaries even when every other summary ID is complete`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1),
            externalReportingSetId = CUSTOM_COMPONENT_ID,
          )
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      addCustomResultWithoutSummaries("other-custom-component")

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks too few custom summaries even when metric entries are partial`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "other-custom-component")),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks more custom summaries than requested components`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run continues past empty custom summaries and keeps readiness false`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1))
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      addCustomResultWithoutSummaries("other-custom-component")
      val blockedBefore = readInternalBasicReport()
      createCampaignGroup()
      insertTestBasicReport(
        BASIC_REPORT_ID_2,
        EXTERNAL_BASIC_REPORT_ID_2,
        CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.examined).isEqualTo(2)
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(blockedBefore)
      assertThat(readComponentSummaryReportingSetId(EXTERNAL_BASIC_REPORT_ID_2)).isNotEmpty()
    }

  @Test
  fun `run accepts complete custom summaries without component metric entries`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_2))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID, "other-custom-component")),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_2)),
        ),
        emptyList(),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val original = readInternalBasicReport()

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.unresolvedComponents).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      assertThat(readComponentSummaryReportingSetIds())
        .containsExactly(CUSTOM_COMPONENT_ID, "other-custom-component")
        .inOrder()
      assertThat(
          readReportingSet(readInternalBasicReport().externalCampaignGroupId)
            .primitive
            .eventGroupKeysList
        )
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      assertThat(
          readInternalBasicReport()
            .resultDetails
            .resultGroupsList
            .single()
            .resultsList
            .single()
            .metricSet
        )
        .isEqualTo(original.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID).filter).isEqualTo(CUSTOM_COMPONENT_FILTER)
    }

  @Test
  fun `run preserves unrelated stored columns numeric metrics and another consumers row`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      val original = readInternalBasicReport()
      val originalGroup = original.resultDetails.resultGroupsList.single()
      val originalResult = originalGroup.resultsList.single()
      val seeded =
        original.copy {
          details = details.copy { title = "sentinel-title" }
          resultDetails =
            resultDetails.copy {
              resultGroups.clear()
              resultGroups +=
                originalGroup.copy {
                  results.clear()
                  results +=
                    originalResult.copy {
                      metricSet =
                        metricSet.copy {
                          populationSize = 12345
                          reportingUnit =
                            InternalResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                              cumulative =
                                InternalResultGroupKt.MetricSetKt.basicMetricSet {
                                  reach = 456
                                  impressions = 789
                                }
                            }
                          components.clear()
                          components +=
                            InternalResultGroupKt.MetricSetKt
                              .dataProviderComponentMetricSetMapEntry {
                                key = CMMS_DATA_PROVIDER_ID
                                value =
                                  InternalResultGroupKt.MetricSetKt.componentMetricSet {
                                    nonCumulative =
                                      InternalResultGroupKt.MetricSetKt.basicMetricSet {
                                        reach = 321
                                      }
                                  }
                              }
                        }
                    }
                }
            }
        }
      writeTestReport(seeded)
      spannerClient.readWriteTransaction().run { txn ->
        txn.bufferUpdateMutation("BasicReports") {
          set("MeasurementConsumerId").to(MEASUREMENT_CONSUMER_ID)
          set("BasicReportId").to(BASIC_REPORT_ID)
          set("ExternalReportId").to("sentinel-report")
          set("CreateReportRequestId").to("sentinel-create-report-request")
          set("CreateRequestId").to("sentinel-create-request")
          set("CmmsModelProviderId").to("sentinel-model-provider")
          set("CmmsModelSuiteId").to("sentinel-model-suite")
          set("CmmsModelLineId").to("sentinel-model-line")
          set("ModelLineSystemSpecified").to(true)
        }
        txn.insertMeasurementConsumer(
          99L,
          measurementConsumer { cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID },
        )
        txn.insertBasicReport(
          BASIC_REPORT_ID,
          99L,
          internalBasicReport {
            cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID
            externalBasicReportId = EXTERNAL_BASIC_REPORT_ID
            externalCampaignGroupId = "untouched-campaign-group"
            details = basicReportDetails { title = "other-title" }
            resultDetails = basicReportResultDetails {}
          },
          BasicReport.State.REPORT_CREATED,
          "other-request",
        )
      }
      val before = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
      val otherBefore = readStoredBasicReportRow(99L, BASIC_REPORT_ID)
      val setsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.examined).isEqualTo(1)
      assertThat(result.updated).isEqualTo(1)
      val after = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
      for (field in before.type.structFields) {
        if (field.name != "ExternalCampaignGroupId" && field.name != "BasicReportResultDetails") {
          assertWithMessage("Column %s", field.name)
            .that(after.getValue(field.name))
            .isEqualTo(before.getValue(field.name))
        }
      }
      assertThat(readStoredBasicReportRow(99L, BASIC_REPORT_ID)).isEqualTo(otherBefore)
      val actualResult =
        readInternalBasicReport().resultDetails.resultGroupsList.single().resultsList.single()
      val expectedSummary =
        seeded.resultDetails.resultGroupsList
          .single()
          .resultsList
          .single()
          .metadata
          .reportingUnitSummary
          .reportingUnitComponentSummaryList
          .single()
          .copy {
            cmmsDataProviderId = CMMS_DATA_PROVIDER_ID
            externalReportingSetId = readComponentSummaryReportingSetId()
          }
      val expectedResult =
        seeded.resultDetails.resultGroupsList.single().resultsList.single().copy {
          metadata =
            metadata.copy {
              reportingUnitSummary =
                reportingUnitSummary.copy {
                  reportingUnitComponentSummary.clear()
                  reportingUnitComponentSummary += expectedSummary
                }
            }
        }
      assertThat(actualResult).isEqualTo(expectedResult)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(after)
    }

  @Test
  fun `run visits a blocker beyond a page boundary when every create time is equal`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      spannerClient.readWriteTransaction().run { txn ->
        for (index in 0..20) {
          txn.insertBasicReport(
            100L + index,
            MEASUREMENT_CONSUMER_ID,
            internalBasicReport {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalBasicReportId = "page-${index.toString().padStart(2, '0')}"
              externalCampaignGroupId = CAMPAIGN_GROUP_ID
              details = basicReportDetails {}
              resultDetails = basicReportResultDetails {
                resultGroups += internalResultGroup {
                  results +=
                    InternalResultGroupKt.result {
                      if (index == 20) {
                        metricSet =
                          InternalResultGroupKt.metricSet {
                            reportingSetComponents +=
                              InternalResultGroupKt.MetricSetKt
                                .reportingSetComponentMetricSetMapEntry {}
                          }
                      } else {
                        metadata =
                          InternalResultGroupKt.metricMetadata {
                            reportingUnitSummary =
                              InternalResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                                reportingUnitComponentSummary +=
                                  InternalResultGroupKt.MetricMetadataKt
                                    .reportingUnitComponentSummary {
                                      cmmsDataProviderId = CMMS_DATA_PROVIDER_ID
                                      externalReportingSetId = childId
                                      @Suppress("DEPRECATION")
                                      for (eventGroupId in
                                        listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2)) {
                                        eventGroupSummaries +=
                                          InternalResultGroupKt.MetricMetadataKt
                                            .ReportingUnitComponentSummaryKt
                                            .eventGroupSummary {
                                              cmmsMeasurementConsumerId =
                                                CMMS_MEASUREMENT_CONSUMER_ID
                                              cmmsEventGroupId = eventGroupId
                                            }
                                      }
                                    }
                              }
                          }
                      }
                    }
                }
              }
            },
            BasicReport.State.SUCCEEDED,
            null,
          )
        }
      }
      val before = (0..20).map { readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, 100L + it) }
      assertThat(before.map { it.getTimestamp("CreateTime") }.toSet()).hasSize(1)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.examined).isEqualTo(21)
      assertThat(result.alreadyValid).isEqualTo(20)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvableMetricSetComponents).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat((0..20).map { readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, 100L + it) })
        .isEqualTo(before)
    }

  @Test
  fun `run ignores another consumers EventGroups with the same CMMS IDs`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      PostgresMeasurementConsumersService(ID_GENERATOR, postgresClient)
        .createMeasurementConsumer(
          measurementConsumer { cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID }
        )
      reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = "other-directory"
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1, OTHER_CMMS_DATA_PROVIDER_ID)
                eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2, OTHER_CMMS_DATA_PROVIDER_ID)
              }
          }
        }
      )
      val otherRequest = batchGetReportingSetsRequest {
        cmmsMeasurementConsumerId = OTHER_CMMS_MEASUREMENT_CONSUMER_ID
        externalReportingSetIds += "other-directory"
      }
      val otherBefore = reportingSetsService.batchGetReportingSets(otherRequest)
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val summary =
        readInternalBasicReport()
          .resultDetails
          .resultGroupsList
          .single()
          .resultsList
          .single()
          .metadata
          .reportingUnitSummary
          .reportingUnitComponentSummaryList
          .single()
      assertThat(summary.cmmsDataProviderId).isEqualTo(CMMS_DATA_PROVIDER_ID)
      assertThat(
          readReportingSet(summary.externalReportingSetId)
            .primitive
            .eventGroupKeysList
            .map { it.cmmsDataProviderId }
            .toSet()
        )
        .containsExactly(CMMS_DATA_PROVIDER_ID)
      assertThat(reportingSetsService.batchGetReportingSets(otherRequest)).isEqualTo(otherBefore)
    }

  @Test
  fun `run keeps a bounded scan not ready even when every examined report is valid`() =
    runBlocking<Unit> {
      createCampaignGroup()
      val childId = createChildReportingSet(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      insertTestBasicReport(externalReportingSetId = childId)
      val before = readInternalBasicReport()
      val cutoff = before.createTime.toBuilder().setSeconds(before.createTime.seconds - 1).build()

      val result =
        BasicReportReportingSetBackfiller(
            spannerClient,
            postgresClient,
            ID_GENERATOR,
            dryRun = false,
            createTimeAfter = cutoff,
          )
          .run()

      assertThat(result.examined).isEqualTo(1)
      assertThat(result.alreadyValid).isEqualTo(1)
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
    }

  @Test
  fun `run preserves mixed result groups while repairing noncontiguous provider blanks`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createFilteredCustomComponent()
      val childA = createChildReportingSet(listOf(EVENT_GROUP_ID_1))
      val childB = "other-provider-child"
      reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = childB
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalCampaignGroupId = CAMPAIGN_GROUP_ID
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys += eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID)
              }
          }
        }
      )
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1)),
          ComponentSpec(
            cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
            cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
            externalReportingSetId = childB,
          ),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        CAMPAIGN_GROUP_ID,
      )
      val original = readInternalBasicReport()
      val group = original.resultDetails.resultGroupsList.single()
      val first = group.resultsList.single()
      val summaryA = first.metadata.reportingUnitSummary.reportingUnitComponentSummaryList[0]
      val summaryB = first.metadata.reportingUnitSummary.reportingUnitComponentSummaryList[1]
      val second =
        first.copy {
          metadata =
            metadata.copy {
              reportingUnitSummary =
                reportingUnitSummary.copy {
                  reportingUnitComponentSummary.clear()
                  reportingUnitComponentSummary += summaryB.copy { externalReportingSetId = "" }
                  reportingUnitComponentSummary += summaryA.copy { externalReportingSetId = childA }
                }
            }
        }
      val custom =
        first.copy {
          metadata =
            metadata.copy {
              reportingUnitSummary =
                reportingUnitSummary.copy {
                  reportingUnitComponentSummary.clear()
                  reportingUnitComponentSummary +=
                    summaryA.copy {
                      cmmsDataProviderId = ""
                      externalReportingSetId = CUSTOM_COMPONENT_ID
                    }
                }
            }
          metricSet =
            InternalResultGroupKt.metricSet {
              reportingSetComponents +=
                InternalResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                  externalReportingSetId = CUSTOM_COMPONENT_ID
                  value =
                    InternalResultGroupKt.MetricSetKt.componentMetricSet {
                      cumulative = InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 123 }
                    }
                }
            }
        }
      val seeded =
        original.copy {
          details =
            details.copy {
              resultGroupSpecs += resultGroupSpec {
                reportingUnit = customReportingUnit(listOf(CUSTOM_COMPONENT_ID))
              }
            }
          resultDetails =
            resultDetails.copy {
              resultGroups.clear()
              resultGroups += group.copy { results += second }
              resultGroups += internalResultGroup { results += custom }
            }
        }
      writeTestReport(seeded)
      val setsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.componentSummariesFilled).isEqualTo(2)
      assertThat(readInternalBasicReport().resultDetails).isEqualTo(seeded.resultDetails)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.componentSummariesFilled).isEqualTo(2)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val actual = readInternalBasicReport()
      val expected = seeded.resultDetails.toBuilder()
      expected
        .getResultGroupsBuilder(0)
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .externalReportingSetId = childA
      expected
        .getResultGroupsBuilder(0)
        .getResultsBuilder(1)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .externalReportingSetId = childB
      assertThat(actual.resultDetails).isEqualTo(expected.build())
      assertThat(actual.details).isEqualTo(seeded.details)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID).filter).isEqualTo(CUSTOM_COMPONENT_FILTER)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  private suspend fun readStoredBasicReportRow(
    measurementConsumerId: Long,
    basicReportId: Long,
  ): Struct =
    spannerClient.readOnlyTransaction().use { txn ->
      txn
        .executeQuery(
          statement(
            "SELECT * FROM BasicReports WHERE MeasurementConsumerId = @mc AND BasicReportId = @report"
          ) {
            bind("mc").to(measurementConsumerId)
            bind("report").to(basicReportId)
          }
        )
        .single()
    }

  @Test
  fun `composite migration blocks empty custom summaries before any resource writes`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      createNonCampaignGroup(CUSTOM_COMPONENT_ID, listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
      createNonCampaignGroup("other-custom-component", listOf(EVENT_GROUP_ID_3))
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
          )
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      addCustomResultWithoutSummaries("other-custom-component")

      assertBlockingIdentityRuns()
    }

  @Test
  fun `composite migration rejects a ReportingSet reference cycle without writes`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      invalidateCompositeLeftOperand(COMPOSITE_NON_CAMPAIGN_GROUP_ID, referenceSelf = true)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )

      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvableCampaignGroupReferences)
        .isEqualTo(1)
    }

  @Test
  fun `run blocks a self-referential nested expression without writes`() =
    runBlocking<Unit> {
      createNestedExpressionComposite()
      setNestedExpressionReference(referenceSelf = true)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )

      assertBlockingNestedExpressionRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvableCampaignGroupReferences)
        .isEqualTo(1)
    }

  @Test
  fun `run continues past mutually recursive nested expressions`() =
    runBlocking<Unit> {
      createNestedExpressionComposite()
      setNestedExpressionReference(referenceSelf = false)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )
      createCampaignGroup()
      insertTestBasicReport(
        BASIC_REPORT_ID_2,
        EXTERNAL_BASIC_REPORT_ID_2,
        CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )
      val blockedBefore = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
      val validBefore = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID_2)
      val storageBefore = readReportingSetStorage()

      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.skipped).isEqualTo(1)
      assertThat(dryRun.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(blockedBefore)
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID_2))
        .isEqualTo(validBefore)
      assertThat(readReportingSetStorage()).containsExactlyElementsIn(storageBefore)

      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(blockedBefore)
      assertThat(readComponentSummaryReportingSetId(EXTERNAL_BASIC_REPORT_ID_2)).isNotEmpty()
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  @Test
  fun `run blocks a custom component with mutually recursive nested expressions`() =
    runBlocking<Unit> {
      createNestedExpressionComposite()
      setNestedExpressionReference(referenceSelf = false)
      insertIdentityBasicReport(
        customReportingUnit(listOf(COMPOSITE_NON_CAMPAIGN_GROUP_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
          )
        ),
        listOf(COMPOSITE_NON_CAMPAIGN_GROUP_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )

      assertBlockingNestedExpressionRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvedComponents).isEqualTo(1)
    }

  @Test
  fun `run blocks a DataProvider component with a cyclic nested ReportingSet ID`() =
    runBlocking<Unit> {
      createNestedExpressionComposite()
      setNestedExpressionReference(referenceSelf = true)
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec(externalReportingSetId = COMPOSITE_NON_CAMPAIGN_GROUP_ID)),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        INVALID_CAMPAIGN_GROUP_ID,
      )

      assertBlockingNestedExpressionRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvedComponents).isEqualTo(1)
    }

  @Test
  fun `run migrates a shared nested expression without treating it as a cycle`() =
    runBlocking<Unit> {
      createNestedExpressionComposite()
      val transaction = postgresClient.readWriteTransaction()
      try {
        transaction.executeStatement(
          boundStatement(
            """
            UPDATE SetExpressions
            SET RightHandSetExpressionId = LeftHandSetExpressionId,
              RightHandReportingSetId = NULL
            FROM ReportingSets, MeasurementConsumers
            WHERE SetExpressions.MeasurementConsumerId = ReportingSets.MeasurementConsumerId
              AND SetExpressions.ReportingSetId = ReportingSets.ReportingSetId
              AND SetExpressions.SetExpressionId = ReportingSets.SetExpressionId
              AND ReportingSets.MeasurementConsumerId = MeasurementConsumers.MeasurementConsumerId
              AND MeasurementConsumers.CmmsMeasurementConsumerId = $1
              AND ReportingSets.ExternalReportingSetId = $2
            """
              .trimIndent()
          ) {
            bind("$1", CMMS_MEASUREMENT_CONSUMER_ID)
            bind("$2", COMPOSITE_NON_CAMPAIGN_GROUP_ID)
          }
        )
        transaction.commit()
      } finally {
        transaction.close()
      }
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )
      val sourceBefore = readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      val reportBefore = readInternalBasicReport()
      val storageBefore = readReportingSetStorage()

      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(reportBefore)
      assertThat(readReportingSetStorage()).containsExactlyElementsIn(storageBefore)

      val result = newBackfiller(dryRun = false).run()
      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)).isEqualTo(sourceBefore)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  private suspend fun createNestedExpressionComposite() {
    createNonCampaignGroup()
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = COMPOSITE_NON_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          composite =
            ReportingSetKt.setExpression {
              operation = ReportingSet.SetExpression.Operation.UNION
              lhs =
                ReportingSetKt.SetExpressionKt.operand {
                  expression =
                    ReportingSetKt.setExpression {
                      operation = ReportingSet.SetExpression.Operation.UNION
                      lhs =
                        ReportingSetKt.SetExpressionKt.operand {
                          externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                        }
                    }
                }
              rhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                }
            }
          weightedSubsetUnions += weightedUnion(1, 1, listOf(INVALID_CAMPAIGN_GROUP_ID))
        }
      }
    )
  }

  private suspend fun setNestedExpressionReference(referenceSelf: Boolean) {
    val referencedExpression =
      if (referenceSelf) "SetExpressions.SetExpressionId" else "ReportingSets.SetExpressionId"
    val transaction = postgresClient.readWriteTransaction()
    try {
      transaction.executeStatement(
        boundStatement(
          """
          UPDATE SetExpressions
          SET LeftHandSetExpressionId = $referencedExpression,
            LeftHandReportingSetId = NULL
          FROM ReportingSets, MeasurementConsumers
          WHERE SetExpressions.MeasurementConsumerId = ReportingSets.MeasurementConsumerId
            AND SetExpressions.ReportingSetId = ReportingSets.ReportingSetId
            AND SetExpressions.SetExpressionId <> ReportingSets.SetExpressionId
            AND ReportingSets.MeasurementConsumerId = MeasurementConsumers.MeasurementConsumerId
            AND MeasurementConsumers.CmmsMeasurementConsumerId = $1
            AND ReportingSets.ExternalReportingSetId = $2
          """
            .trimIndent()
        ) {
          bind("$1", CMMS_MEASUREMENT_CONSUMER_ID)
          bind("$2", COMPOSITE_NON_CAMPAIGN_GROUP_ID)
        }
      )
      transaction.commit()
    } finally {
      transaction.close()
    }
  }

  private suspend fun assertBlockingNestedExpressionRuns() {
    val before = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
    val storageBefore = readReportingSetStorage()
    for (dryRun in listOf(true, false)) {
      val result = newBackfiller(dryRun).run()
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.componentSummariesFilled).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(before)
      assertThat(readReportingSetStorage()).containsExactlyElementsIn(storageBefore)
    }
  }

  private suspend fun readReportingSetStorage(): List<String> {
    val tables =
      listOf(
        "MeasurementConsumers",
        "EventGroups",
        "ReportingSets",
        "ReportingSetEventGroups",
        "SetExpressions",
        "WeightedSubsetUnions",
        "PrimitiveReportingSetBases",
        "WeightedSubsetUnionPrimitiveReportingSetBases",
        "PrimitiveReportingSetBasisFilters",
      )
    val sql =
      tables.joinToString(" UNION ALL ") { table ->
        "SELECT '$table:' || row_to_json(t)::text AS snapshot FROM $table AS t"
      }
    val readContext = postgresClient.singleUse()
    return try {
      readContext
        .executeQuery(boundStatement(sql) {})
        .consume { row ->
          val snapshot: String = row["snapshot"]
          snapshot
        }
        .toList()
    } finally {
      readContext.close()
    }
  }

  @Test
  fun `composite migration rejects a missing left operand without writes`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      invalidateCompositeLeftOperand(COMPOSITE_NON_CAMPAIGN_GROUP_ID, referenceSelf = false)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(ComponentSpec()),
      )

      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks a cyclic custom composite component before Campaign Group synthesis`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      invalidateCompositeLeftOperand(COMPOSITE_NON_CAMPAIGN_GROUP_ID, referenceSelf = true)
      insertIdentityBasicReport(
        customReportingUnit(listOf(COMPOSITE_NON_CAMPAIGN_GROUP_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
          )
        ),
        listOf(COMPOSITE_NON_CAMPAIGN_GROUP_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )

      assertBlockingIdentityRuns()
      assertThat(newBackfiller(dryRun = false).run().unresolvedComponents).isEqualTo(1)
    }

  @Test
  fun `composite migration includes both operands of a difference in the Campaign Group universe`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createOtherNonCampaignGroup()
      createBinaryComposite(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        ReportingSet.SetExpression.Operation.DIFFERENCE,
        INVALID_CAMPAIGN_GROUP_ID,
        OTHER_NON_CAMPAIGN_GROUP_ID,
        listOf(
          weightedUnion(1, 3, listOf(INVALID_CAMPAIGN_GROUP_ID, OTHER_NON_CAMPAIGN_GROUP_ID)),
          weightedUnion(-1, 2, listOf(OTHER_NON_CAMPAIGN_GROUP_ID)),
        ),
      )
      val source = readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      assertThat(
          readReportingSet(readInternalBasicReport().externalCampaignGroupId)
            .primitive
            .eventGroupKeysList
        )
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)).isEqualTo(source)
    }

  @Test
  fun `composite migration reuses a shared composite operand without treating it as a cycle`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      val parentId = "shared-composite-parent"
      createBinaryComposite(
        parentId,
        ReportingSet.SetExpression.Operation.UNION,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(weightedUnion(1, 3, listOf(INVALID_CAMPAIGN_GROUP_ID, OTHER_NON_CAMPAIGN_GROUP_ID))),
      )
      val parentBefore = readReportingSet(parentId)
      val sharedBefore = readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        parentId,
        compositeUniverseComponents(),
      )
      val reportBefore = readInternalBasicReport()
      val setsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(reportBefore)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      assertThat(
          readReportingSet(readInternalBasicReport().externalCampaignGroupId)
            .primitive
            .eventGroupKeysList
        )
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      assertThat(readReportingSet(parentId)).isEqualTo(parentBefore)
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)).isEqualTo(sharedBefore)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  @Test
  fun `run migrates a composite Campaign Group when every component ID is populated`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertTestBasicReport(
        basicReportId = BASIC_REPORT_ID,
        externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
        externalCampaignGroupId = COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        components =
          listOf(
            ComponentSpec(externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID),
            ComponentSpec(
              cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
              cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
              externalReportingSetId = OTHER_NON_CAMPAIGN_GROUP_ID,
            ),
          ),
      )
      val before = readInternalBasicReport()
      val setsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(dryRun.alreadyValid).isEqualTo(0)
      assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.alreadyValid).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.externalCampaignGroupId).isNotEqualTo(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(migrated.details).isEqualTo(before.details)
      assertThat(migrated.state).isEqualTo(before.state)
      assertThat(migrated.createTime).isEqualTo(before.createTime)
      for (id in readComponentSummaryReportingSetIds()) {
        assertThat(readReportingSet(id).externalCampaignGroupId)
          .isEqualTo(migrated.externalCampaignGroupId)
      }
      assertThat(readReportingSet(migrated.externalCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      assertThat(readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID))
        .isEqualTo(
          setsBefore.single { it.externalReportingSetId == COMPOSITE_NON_CAMPAIGN_GROUP_ID }
        )
      val rerun = newBackfiller(dryRun = false).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    }

  @Test
  fun `run migrates a composite Campaign Group with a populated filtered custom component`() =
    runBlocking<Unit> {
      createCompositeCustomComponent()
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", externalReportingSetId = CUSTOM_COMPONENT_ID)
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CUSTOM_COMPONENT_ID,
      )
      val before = readInternalBasicReport()
      val sourceBefore = readReportingSet(CUSTOM_COMPONENT_ID)
      val setsBefore = readAllReportingSets()
      val dryRun = newBackfiller(dryRun = true).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)

      val result = newBackfiller(dryRun = false).run()

      assertThat(result.updated).isEqualTo(1)
      assertThat(result.compositeCampaignGroupsMigrated).isEqualTo(1)
      assertThat(result.componentSummariesFilled).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(migrated.externalCampaignGroupId).isNotEqualTo(CUSTOM_COMPONENT_ID)
      assertThat(migrated)
        .isEqualTo(before.copy { externalCampaignGroupId = migrated.externalCampaignGroupId })
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID)).isEqualTo(sourceBefore)
      assertThat(newBackfiller(dryRun = false).run().updated).isEqualTo(0)
    }

  @Test
  fun `run blocks a composite Campaign Group whose weighted union lost all bases`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      removeStoredCompositeBases(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )
      assertBlockingIdentityRuns()
      val source = readReportingSet(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
      assertThat(source.weightedSubsetUnionsCount).isEqualTo(1)
      assertThat(source.weightedSubsetUnionsList.single().primitiveReportingSetBasesCount)
        .isEqualTo(0)
    }

  @Test
  fun `run blocks a custom composite component whose weighted union lost all bases`() =
    runBlocking<Unit> {
      createCampaignGroup()
      createCompositeCustomComponent()
      removeStoredCompositeBases(CUSTOM_COMPONENT_ID)
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = "", externalReportingSetId = CUSTOM_COMPONENT_ID)
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks a composite Campaign Group with an unspecified operation`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      setStoredCompositeOperation(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        operation = 0,
        rootExpression = true,
      )
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks a composite Campaign Group with an unrecognized operation`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      setStoredCompositeOperation(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        operation = 999,
        rootExpression = true,
      )
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `run blocks a nested composite expression with an unspecified operation`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      setStoredCompositeOperation(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        operation = 0,
        rootExpression = false,
      )
      insertTestBasicReport(
        BASIC_REPORT_ID,
        EXTERNAL_BASIC_REPORT_ID,
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        compositeUniverseComponents(),
      )
      assertBlockingIdentityRuns()
    }

  private suspend fun removeStoredCompositeBases(externalReportingSetId: String) {
    val transaction = postgresClient.readWriteTransaction()
    try {
      transaction.executeStatement(
        boundStatement(
          """
        DELETE FROM WeightedSubsetUnionPrimitiveReportingSetBases
        USING ReportingSets, MeasurementConsumers
        WHERE WeightedSubsetUnionPrimitiveReportingSetBases.MeasurementConsumerId = ReportingSets.MeasurementConsumerId
          AND WeightedSubsetUnionPrimitiveReportingSetBases.ReportingSetId = ReportingSets.ReportingSetId
          AND ReportingSets.MeasurementConsumerId = MeasurementConsumers.MeasurementConsumerId
          AND MeasurementConsumers.CmmsMeasurementConsumerId = $1
          AND ReportingSets.ExternalReportingSetId = $2
        """
            .trimIndent()
        ) {
          bind("$1", CMMS_MEASUREMENT_CONSUMER_ID)
          bind("$2", externalReportingSetId)
        }
      )
      transaction.commit()
    } finally {
      transaction.close()
    }
  }

  private suspend fun setStoredCompositeOperation(
    externalReportingSetId: String,
    operation: Int,
    rootExpression: Boolean,
  ) {
    val comparison = if (rootExpression) "=" else "<>"
    val transaction = postgresClient.readWriteTransaction()
    try {
      transaction.executeStatement(
        boundStatement(
          """
        UPDATE SetExpressions
        SET Operation = $1
        FROM ReportingSets, MeasurementConsumers
        WHERE SetExpressions.MeasurementConsumerId = ReportingSets.MeasurementConsumerId
          AND SetExpressions.ReportingSetId = ReportingSets.ReportingSetId
          AND ReportingSets.MeasurementConsumerId = MeasurementConsumers.MeasurementConsumerId
          AND MeasurementConsumers.CmmsMeasurementConsumerId = $2
          AND ReportingSets.ExternalReportingSetId = $3
          AND SetExpressions.SetExpressionId $comparison ReportingSets.SetExpressionId
        """
            .trimIndent()
        ) {
          bind("$1", operation)
          bind("$2", CMMS_MEASUREMENT_CONSUMER_ID)
          bind("$3", externalReportingSetId)
        }
      )
      transaction.commit()
    } finally {
      transaction.close()
    }
  }

  private suspend fun invalidateCompositeLeftOperand(
    externalReportingSetId: String,
    referenceSelf: Boolean,
  ) {
    val leftOperand = if (referenceSelf) "SetExpressions.ReportingSetId" else "NULL"
    val transaction = postgresClient.readWriteTransaction()
    try {
      transaction.executeStatement(
        boundStatement(
          """
        UPDATE SetExpressions
        SET LeftHandReportingSetId = $leftOperand
        FROM ReportingSets, MeasurementConsumers
        WHERE SetExpressions.MeasurementConsumerId = ReportingSets.MeasurementConsumerId
          AND SetExpressions.ReportingSetId = ReportingSets.ReportingSetId
          AND ReportingSets.MeasurementConsumerId = MeasurementConsumers.MeasurementConsumerId
          AND MeasurementConsumers.CmmsMeasurementConsumerId = $1
          AND ReportingSets.ExternalReportingSetId = $2
        """
            .trimIndent()
        ) {
          bind("$1", CMMS_MEASUREMENT_CONSUMER_ID)
          bind("$2", externalReportingSetId)
        }
      )
      transaction.commit()
    } finally {
      transaction.close()
    }
  }

  @Test
  fun `composite custom component blocks bases outside expression universe`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createOtherNonCampaignGroup()
      createBinaryComposite(
        CUSTOM_COMPONENT_ID,
        ReportingSet.SetExpression.Operation.UNION,
        INVALID_CAMPAIGN_GROUP_ID,
        INVALID_CAMPAIGN_GROUP_ID,
        listOf(weightedUnion(1, 1, listOf(OTHER_NON_CAMPAIGN_GROUP_ID))),
      )
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `composite Campaign Group blocks bases outside expression universe`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createOtherNonCampaignGroup()
      createBinaryComposite(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        ReportingSet.SetExpression.Operation.UNION,
        INVALID_CAMPAIGN_GROUP_ID,
        INVALID_CAMPAIGN_GROUP_ID,
        listOf(weightedUnion(1, 1, listOf(OTHER_NON_CAMPAIGN_GROUP_ID))),
      )
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID)),
        listOf(ComponentSpec()),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `composite custom component blocks a nonprimitive measurement basis`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createBinaryComposite(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        ReportingSet.SetExpression.Operation.UNION,
        INVALID_CAMPAIGN_GROUP_ID,
        INVALID_CAMPAIGN_GROUP_ID,
        listOf(weightedUnion(1, 1, listOf(INVALID_CAMPAIGN_GROUP_ID))),
      )
      createBinaryComposite(
        CUSTOM_COMPONENT_ID,
        ReportingSet.SetExpression.Operation.UNION,
        INVALID_CAMPAIGN_GROUP_ID,
        INVALID_CAMPAIGN_GROUP_ID,
        listOf(weightedUnion(1, 1, listOf(COMPOSITE_NON_CAMPAIGN_GROUP_ID))),
      )
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(ComponentSpec(cmmsDataProviderId = "")),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        INVALID_CAMPAIGN_GROUP_ID,
      )
      assertBlockingIdentityRuns()
    }

  @Test
  fun `composite migration accepts measurement bases omitting cancelled expression leaves`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createOtherNonCampaignGroup()
      createBinaryComposite(
        "cancelled-component",
        ReportingSet.SetExpression.Operation.DIFFERENCE,
        OTHER_NON_CAMPAIGN_GROUP_ID,
        OTHER_NON_CAMPAIGN_GROUP_ID,
        listOf(weightedUnion(0, 1, listOf(OTHER_NON_CAMPAIGN_GROUP_ID))),
      )
      createBinaryComposite(
        CUSTOM_COMPONENT_ID,
        ReportingSet.SetExpression.Operation.UNION,
        INVALID_CAMPAIGN_GROUP_ID,
        "cancelled-component",
        listOf(weightedUnion(1, 1, listOf(INVALID_CAMPAIGN_GROUP_ID))),
      )
      insertIdentityBasicReport(
        customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
        listOf(
          ComponentSpec(
            cmmsDataProviderId = "",
            cmmsEventGroupIds = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2, OTHER_EVENT_GROUP_ID),
          )
        ),
        listOf(CUSTOM_COMPONENT_ID),
        emptyList(),
        CUSTOM_COMPONENT_ID,
      )
      val before = readInternalBasicReport()
      val setsBefore = readAllReportingSets()
      val compositeBefore = readReportingSet(CUSTOM_COMPONENT_ID)
      val cancelledBefore = readReportingSet("cancelled-component")
      assertThat(newBackfiller(dryRun = true).run().updated).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(setsBefore)
      val applied = newBackfiller(dryRun = false).run()
      assertThat(applied.updated).isEqualTo(1)
      assertThat(applied.readyToRemoveReadPathFallback).isTrue()
      val migrated = readInternalBasicReport()
      assertThat(readReportingSet(migrated.externalCampaignGroupId).primitive.eventGroupKeysList)
        .containsExactly(
          eventGroupKey(EVENT_GROUP_ID_1),
          eventGroupKey(EVENT_GROUP_ID_2),
          eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        )
      assertThat(readReportingSet(CUSTOM_COMPONENT_ID)).isEqualTo(compositeBefore)
      assertThat(readReportingSet("cancelled-component")).isEqualTo(cancelledBefore)
      assertThat(readComponentSummaryReportingSetId()).isEqualTo(CUSTOM_COMPONENT_ID)
      assertThat(migrated.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
        .isEqualTo(before.resultDetails.resultGroupsList.single().resultsList.single().metricSet)
      assertThat(newBackfiller(dryRun = false).run().alreadyValid).isEqualTo(1)
    }

  @Test
  fun `primitive migration repairs mixed blank fields across results and preserves stored data`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createOtherNonCampaignGroup()
      createFilteredCustomComponent()
      assertMixedBlankFieldMigration(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
    }

  @Test
  fun `composite migration repairs mixed blank fields across results and preserves stored data`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      createCompositeCustomComponent()
      assertMixedBlankFieldMigration(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )
    }

  @Test
  fun `primitive migration blocks unsupported empty DataProvider fields without writes`() =
    runBlocking<Unit> {
      createNonCampaignGroup()
      createOtherNonCampaignGroup()
      assertEmptyDataProviderFieldsBlock(INVALID_CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `composite migration blocks unsupported empty DataProvider fields without writes`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      assertEmptyDataProviderFieldsBlock(COMPOSITE_NON_CAMPAIGN_GROUP_ID)
    }

  @Test
  fun `primitive migration blocks unsupported empty custom fields without writes`() =
    runBlocking<Unit> {
      createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
      createFilteredCustomComponent()
      assertEmptyCustomFieldsBlock(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1))
    }

  @Test
  fun `composite migration blocks unsupported empty custom fields without writes`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroupWithMissingRhs()
      createCompositeCustomComponent()
      assertEmptyCustomFieldsBlock(
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
        listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
      )
    }

  @Test
  fun `composite migration leaves linked results and blank component identities unchanged`() =
    runBlocking<Unit> {
      createCompositeNonCampaignGroup(externalCampaignGroupId = "")
      insertIdentityBasicReport(
        dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
        listOf(
          ComponentSpec(cmmsDataProviderId = ""),
          ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
        ),
        emptyList(),
        listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
        COMPOSITE_NON_CAMPAIGN_GROUP_ID,
      )
      assertDryRunRepairsStoredReport()
      linkReportResult()
      assertMalformedReportUnchanged("linked composite results")
      assertThat(newBackfiller(dryRun = false).run().linkedResultsBlocking).isEqualTo(1)
    }

  private suspend fun assertMixedBlankFieldMigration(
    sourceReportingSetId: String,
    customEventGroupIds: List<String>,
  ) {
    insertIdentityBasicReport(
      dataProviderReportingUnit(listOf(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID)),
      listOf(
        ComponentSpec(cmmsDataProviderId = "", externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID),
        ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
      ),
      emptyList(),
      listOf(OTHER_CMMS_DATA_PROVIDER_ID),
      sourceReportingSetId,
    )
    val original = readInternalBasicReport()
    val group = original.resultDetails.resultGroupsList.single()
    val first =
      group.resultsList.single().copy {
        metricSet =
          metricSet.copy {
            populationSize = 12345
            reportingUnit =
              InternalResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                cumulative =
                  InternalResultGroupKt.MetricSetKt.basicMetricSet {
                    reach = 456
                    impressions = 789
                  }
              }
            components.clear()
            components +=
              InternalResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                key = OTHER_CMMS_DATA_PROVIDER_ID
                value =
                  InternalResultGroupKt.MetricSetKt.componentMetricSet {
                    nonCumulative = InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 321 }
                  }
              }
            componentIntersections +=
              InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
                cmmsDataProviderIds += listOf(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID)
                cumulative = InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 27 }
              }
          }
      }
    val firstSummaries = first.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
    val second =
      first.copy {
        metadata =
          metadata.copy {
            reportingUnitSummary =
              reportingUnitSummary.copy {
                reportingUnitComponentSummary.clear()
                reportingUnitComponentSummary +=
                  firstSummaries[1].copy { cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID }
                reportingUnitComponentSummary +=
                  firstSummaries[0].copy {
                    cmmsDataProviderId = CMMS_DATA_PROVIDER_ID
                    externalReportingSetId = ""
                  }
              }
          }
        metricSet =
          metricSet.copy {
            components.clear()
            componentIntersections.clear()
          }
      }
    val customSummary =
      firstSummaries[0].copy {
        cmmsDataProviderId = ""
        externalReportingSetId = ""
        @Suppress("DEPRECATION") eventGroupSummaries.clear()
        @Suppress("DEPRECATION")
        eventGroupSummaries +=
          customEventGroupIds.map { id ->
            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
              .eventGroupSummary {
                // Blank legacy consumer identity is supported when the request identifies this
                // consumer.
                cmmsEventGroupId = id
              }
          }
      }
    val custom =
      first.copy {
        metadata =
          metadata.copy {
            reportingUnitSummary =
              reportingUnitSummary.copy {
                reportingUnitComponentSummary.clear()
                reportingUnitComponentSummary += customSummary
              }
          }
        metricSet =
          InternalResultGroupKt.metricSet {
            reportingSetComponents +=
              InternalResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                externalReportingSetId = CUSTOM_COMPONENT_ID
                value =
                  InternalResultGroupKt.MetricSetKt.componentMetricSet {
                    cumulative = InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 123 }
                  }
              }
          }
      }
    val seeded =
      original.copy {
        details =
          details.copy {
            title = "mixed-migration-sentinel"
            resultGroupSpecs += resultGroupSpec {
              reportingUnit = customReportingUnit(listOf(CUSTOM_COMPONENT_ID))
            }
          }
        resultDetails =
          resultDetails.copy {
            resultGroups.clear()
            resultGroups +=
              group.copy {
                results.clear()
                results += listOf(first, second)
              }
            resultGroups += internalResultGroup { results += custom }
          }
      }
    writeTestReport(seeded)
    spannerClient.readWriteTransaction().run { txn ->
      txn.bufferUpdateMutation("BasicReports") {
        set("MeasurementConsumerId").to(MEASUREMENT_CONSUMER_ID)
        set("BasicReportId").to(BASIC_REPORT_ID)
        set("ExternalReportId").to("mixed-sentinel-report")
        set("CreateReportRequestId").to("mixed-sentinel-create-report-request")
        set("CreateRequestId").to("mixed-sentinel-create-request")
        set("CmmsModelProviderId").to("mixed-sentinel-model-provider")
        set("CmmsModelSuiteId").to("mixed-sentinel-model-suite")
        set("CmmsModelLineId").to("mixed-sentinel-model-line")
        set("ModelLineSystemSpecified").to(true)
      }
    }
    val storedOriginal = readInternalBasicReport()
    val beforeRow = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
    val beforeStorage = readReportingSetStorage()
    val originalSets = readAllReportingSets()
    val dryRun = newBackfiller(dryRun = true).run()
    assertThat(dryRun.updated).isEqualTo(1)
    assertThat(dryRun.dataProviderIdsFilled).isEqualTo(2)
    assertThat(dryRun.componentSummariesFilled).isEqualTo(5)
    assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
    assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
      .isEqualTo(beforeRow)
    assertThat(readReportingSetStorage()).isEqualTo(beforeStorage)

    val applied = newBackfiller(dryRun = false).run()
    assertThat(applied.updated).isEqualTo(1)
    assertThat(applied.dataProviderIdsFilled).isEqualTo(2)
    assertThat(applied.componentSummariesFilled).isEqualTo(5)
    assertThat(applied.readyToRemoveReadPathFallback).isTrue()
    val actual = readInternalBasicReport()
    val afterRow = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
    for (field in beforeRow.type.structFields) {
      if (field.name != "ExternalCampaignGroupId" && field.name != "BasicReportResultDetails") {
        assertWithMessage("Column %s", field.name)
          .that(afterRow.getValue(field.name))
          .isEqualTo(beforeRow.getValue(field.name))
      }
    }
    val expected = seeded.resultDetails.toBuilder()
    for ((resultIndex, providerIds) in
      listOf(
          listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID),
          listOf(OTHER_CMMS_DATA_PROVIDER_ID, CMMS_DATA_PROVIDER_ID),
        )
        .withIndex()) {
      for ((componentIndex, providerId) in providerIds.withIndex()) {
        val summary =
          expected
            .getResultGroupsBuilder(0)
            .getResultsBuilder(resultIndex)
            .metadataBuilder
            .reportingUnitSummaryBuilder
            .getReportingUnitComponentSummaryBuilder(componentIndex)
        val membership =
          if (providerId == CMMS_DATA_PROVIDER_ID) {
            setOf(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
          } else {
            setOf(eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID))
          }
        val matchingSet =
          readAllReportingSets().single {
            it.externalCampaignGroupId == actual.externalCampaignGroupId &&
              it.primitive.eventGroupKeysList.toSet() == membership
          }
        summary.cmmsDataProviderId = providerId
        summary.externalReportingSetId = matchingSet.externalReportingSetId
      }
    }
    expected
      .getResultGroupsBuilder(1)
      .getResultsBuilder(0)
      .metadataBuilder
      .reportingUnitSummaryBuilder
      .getReportingUnitComponentSummaryBuilder(0)
      .externalReportingSetId = CUSTOM_COMPONENT_ID
    assertThat(actual)
      .isEqualTo(
        storedOriginal.copy {
          externalCampaignGroupId = actual.externalCampaignGroupId
          resultDetails = expected.build()
        }
      )
    assertThat(readReportingSet(actual.externalCampaignGroupId).primitive.eventGroupKeysList)
      .containsExactly(
        eventGroupKey(EVENT_GROUP_ID_1),
        eventGroupKey(EVENT_GROUP_ID_2),
        eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID),
      )
    for (reportingSet in originalSets) {
      assertThat(readReportingSet(reportingSet.externalReportingSetId)).isEqualTo(reportingSet)
    }
    val publicGroups = readPublicBasicReport().resultGroupsList
    for (result in publicGroups[0].resultsList) {
      assertThat(
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.map {
            it.component
          }
        )
        .containsExactly(
          "dataProviders/$CMMS_DATA_PROVIDER_ID",
          "dataProviders/$OTHER_CMMS_DATA_PROVIDER_ID",
        )
    }
    assertThat(
        publicGroups[1]
          .resultsList
          .single()
          .metadata
          .reportingUnitSummary
          .reportingUnitComponentSummaryList
          .single()
          .component
      )
      .isEqualTo(ReportingSetKey(CMMS_MEASUREMENT_CONSUMER_ID, CUSTOM_COMPONENT_ID).toName())
    val afterStorage = readReportingSetStorage()
    for (dry in listOf(true, false)) {
      val rerun = newBackfiller(dryRun = dry).run()
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
      assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(afterRow)
      assertThat(readReportingSetStorage()).isEqualTo(afterStorage)
    }
  }

  private suspend fun assertEmptyDataProviderFieldsBlock(sourceReportingSetId: String) {
    insertIdentityBasicReport(
      dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
      listOf(
        ComponentSpec(cmmsDataProviderId = ""),
        ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID)),
      ),
      emptyList(),
      listOf(CMMS_DATA_PROVIDER_ID),
      sourceReportingSetId,
    )
    assertDryRunRepairsStoredReport()
    val validEvidence = readInternalBasicReport()
    val cases: List<Pair<String, (BasicReport.Builder) -> Unit>> =
      listOf(
        "blank requested provider ID" to
          { report ->
            report.detailsBuilder
              .getResultGroupSpecsBuilder(0)
              .reportingUnitBuilder
              .dataProviderKeysBuilder
              .getDataProviderKeysBuilder(0)
              .cmmsDataProviderId = ""
          },
        "empty requested provider list" to
          { report ->
            report.detailsBuilder
              .getResultGroupSpecsBuilder(0)
              .reportingUnitBuilder
              .dataProviderKeysBuilder
              .clearDataProviderKeys()
          },
        "missing reporting unit" to
          { report ->
            report.detailsBuilder.getResultGroupSpecsBuilder(0).clearReportingUnit()
          },
        "empty EventGroup summaries" to
          { report ->
            @Suppress("DEPRECATION")
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .metadataBuilder
              .reportingUnitSummaryBuilder
              .getReportingUnitComponentSummaryBuilder(0)
              .clearEventGroupSummaries()
          },
        "blank EventGroup ID" to
          { report ->
            @Suppress("DEPRECATION")
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .metadataBuilder
              .reportingUnitSummaryBuilder
              .getReportingUnitComponentSummaryBuilder(0)
              .getEventGroupSummariesBuilder(0)
              .cmmsEventGroupId = ""
          },
        "blank metric provider key" to
          { report ->
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .metricSetBuilder
              .getComponentsBuilder(0)
              .key = ""
          },
        "missing result metadata" to
          { report ->
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .clearMetadata()
          },
        "blank Campaign Group ID" to { report -> report.externalCampaignGroupId = "" },
      )
    for ((name, mutation) in cases) {
      val malformed = validEvidence.toBuilder()
      mutation(malformed)
      writeTestReport(malformed.build())
      assertMalformedReportUnchanged(name)
    }
  }

  private suspend fun assertEmptyCustomFieldsBlock(
    sourceReportingSetId: String,
    customEventGroupIds: List<String>,
  ) {
    insertIdentityBasicReport(
      customReportingUnit(listOf(CUSTOM_COMPONENT_ID)),
      listOf(ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = customEventGroupIds)),
      listOf(CUSTOM_COMPONENT_ID),
      emptyList(),
      sourceReportingSetId,
    )
    assertDryRunRepairsStoredReport()
    val validEvidence = readInternalBasicReport()
    val cases: List<Pair<String, (BasicReport.Builder) -> Unit>> =
      listOf(
        "blank requested ReportingSet ID" to
          { report ->
            report.detailsBuilder
              .getResultGroupSpecsBuilder(0)
              .reportingUnitBuilder
              .reportingSetKeysBuilder
              .getReportingSetKeysBuilder(0)
              .externalReportingSetId = ""
          },
        "blank requested ReportingSet consumer" to
          { report ->
            report.detailsBuilder
              .getResultGroupSpecsBuilder(0)
              .reportingUnitBuilder
              .reportingSetKeysBuilder
              .getReportingSetKeysBuilder(0)
              .cmmsMeasurementConsumerId = ""
          },
        "empty requested ReportingSet list" to
          { report ->
            report.detailsBuilder
              .getResultGroupSpecsBuilder(0)
              .reportingUnitBuilder
              .reportingSetKeysBuilder
              .clearReportingSetKeys()
          },
        "conflicting DataProvider identity" to
          { report ->
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .metadataBuilder
              .reportingUnitSummaryBuilder
              .getReportingUnitComponentSummaryBuilder(0)
              .cmmsDataProviderId = CMMS_DATA_PROVIDER_ID
          },
        "empty custom EventGroup summaries" to
          { report ->
            @Suppress("DEPRECATION")
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .metadataBuilder
              .reportingUnitSummaryBuilder
              .getReportingUnitComponentSummaryBuilder(0)
              .clearEventGroupSummaries()
          },
        "duplicated custom EventGroup" to
          { report ->
            val summary =
              report.resultDetailsBuilder
                .getResultGroupsBuilder(0)
                .getResultsBuilder(0)
                .metadataBuilder
                .reportingUnitSummaryBuilder
                .getReportingUnitComponentSummaryBuilder(0)
            @Suppress("DEPRECATION")
            summary.addEventGroupSummaries(summary.getEventGroupSummaries(0))
          },
        "blank metric ReportingSet ID" to
          { report ->
            report.resultDetailsBuilder
              .getResultGroupsBuilder(0)
              .getResultsBuilder(0)
              .metricSetBuilder
              .getReportingSetComponentsBuilder(0)
              .externalReportingSetId = ""
          },
        "missing stored request" to { report -> report.clearDetails() },
      )
    for ((name, mutation) in cases) {
      val malformed = validEvidence.toBuilder()
      mutation(malformed)
      writeTestReport(malformed.build())
      assertMalformedReportUnchanged(name)
    }
  }

  /** Proves each malformed-field fixture is repairable before its evidence is removed. */
  private suspend fun assertDryRunRepairsStoredReport() {
    val beforeRow = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
    val beforeStorage = readReportingSetStorage()
    val result = newBackfiller(dryRun = true).run()
    assertThat(result.updated).isEqualTo(1)
    assertThat(result.skipped).isEqualTo(0)
    assertThat(result.unresolvedComponents).isEqualTo(0)
    assertThat(result.unresolvableCampaignGroupReferences).isEqualTo(0)
    assertThat(result.metricSetIdentityConflicts).isEqualTo(0)
    assertThat(result.readyToRemoveReadPathFallback).isFalse()
    assertThat(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
      .isEqualTo(beforeRow)
    assertThat(readReportingSetStorage()).isEqualTo(beforeStorage)
  }

  private suspend fun assertMalformedReportUnchanged(scenario: String) {
    val beforeRow = readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID)
    val beforeStorage = readReportingSetStorage()
    for (dryRun in listOf(true, false, false)) {
      val result = newBackfiller(dryRun = dryRun).run()
      assertWithMessage("%s dryRun=%s", scenario, dryRun).that(result.updated).isEqualTo(0)
      assertThat(result.alreadyValid).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.componentSummariesFilled).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertWithMessage("Stored BasicReport: %s", scenario)
        .that(readStoredBasicReportRow(MEASUREMENT_CONSUMER_ID, BASIC_REPORT_ID))
        .isEqualTo(beforeRow)
      assertWithMessage("Stored ReportingSets: %s", scenario)
        .that(readReportingSetStorage())
        .isEqualTo(beforeStorage)
    }
  }

  private fun weightedUnion(
    weight: Int,
    binaryRepresentation: Int,
    primitiveIds: List<String>,
  ): ReportingSet.WeightedSubsetUnion =
    ReportingSetKt.weightedSubsetUnion {
      this.weight = weight
      this.binaryRepresentation = binaryRepresentation
      primitiveReportingSetBases +=
        primitiveIds.map { id ->
          ReportingSetKt.primitiveReportingSetBasis { externalReportingSetId = id }
        }
    }

  private suspend fun createBinaryComposite(
    externalReportingSetId: String,
    operation: ReportingSet.SetExpression.Operation,
    lhsId: String,
    rhsId: String,
    weightedUnions: List<ReportingSet.WeightedSubsetUnion>,
  ) {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        this.externalReportingSetId = externalReportingSetId
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          composite =
            ReportingSetKt.setExpression {
              this.operation = operation
              lhs = ReportingSetKt.SetExpressionKt.operand { this.externalReportingSetId = lhsId }
              rhs = ReportingSetKt.SetExpressionKt.operand { this.externalReportingSetId = rhsId }
            }
          weightedSubsetUnions += weightedUnions
        }
      }
    )
  }

  private suspend fun addCustomResultWithoutSummaries(externalReportingSetId: String) {
    val original = readInternalBasicReport()
    writeTestReport(
      original.copy {
        details =
          details.copy {
            resultGroupSpecs += resultGroupSpec {
              reportingUnit = customReportingUnit(listOf(externalReportingSetId))
            }
          }
        resultDetails =
          resultDetails.copy {
            resultGroups += internalResultGroup {
              results +=
                InternalResultGroupKt.result {
                  metricSet =
                    InternalResultGroupKt.metricSet {
                      reportingSetComponents +=
                        InternalResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                          this.externalReportingSetId = externalReportingSetId
                          value =
                            InternalResultGroupKt.MetricSetKt.componentMetricSet {
                              nonCumulative =
                                InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 7 }
                              cumulative =
                                InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 11 }
                            }
                        }
                    }
                }
            }
          }
      }
    )
  }

  private fun assertOnlyCampaignGroupAndComponentIdsChanged(
    before: BasicReport,
    after: BasicReport,
  ) {
    val expected = before.toBuilder()
    expected.externalCampaignGroupId = after.externalCampaignGroupId
    assertThat(after.resultDetails.resultGroupsCount)
      .isEqualTo(before.resultDetails.resultGroupsCount)
    for ((groupIndex, group) in after.resultDetails.resultGroupsList.withIndex()) {
      val expectedGroup = expected.resultDetailsBuilder.getResultGroupsBuilder(groupIndex)
      assertThat(group.resultsCount).isEqualTo(expectedGroup.resultsCount)
      for ((resultIndex, result) in group.resultsList.withIndex()) {
        val expectedSummaries =
          expectedGroup
            .getResultsBuilder(resultIndex)
            .metadataBuilder
            .reportingUnitSummaryBuilder
            .reportingUnitComponentSummaryBuilderList
        val summaries = result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
        assertThat(summaries).hasSize(expectedSummaries.size)
        for ((componentIndex, summary) in summaries.withIndex()) {
          assertThat(summary.externalReportingSetId).isNotEmpty()
          expectedSummaries[componentIndex].externalReportingSetId = summary.externalReportingSetId
        }
      }
    }
    assertThat(after).isEqualTo(expected.build())
  }

  private suspend fun writeTestReport(report: BasicReport) {
    spannerClient.readWriteTransaction().run { txn ->
      txn.bufferUpdateMutation("BasicReports") {
        set("MeasurementConsumerId").to(MEASUREMENT_CONSUMER_ID)
        set("BasicReportId").to(BASIC_REPORT_ID)
        set("BasicReportDetails").to(report.details)
        set("BasicReportResultDetails").to(report.resultDetails)
        set("ExternalCampaignGroupId").to(report.externalCampaignGroupId)
      }
    }
  }

  private suspend fun addIntersectionMetric(providerIds: List<String>) {
    val resultDetails = readInternalBasicReport().resultDetails.toBuilder()
    resultDetails
      .getResultGroupsBuilder(0)
      .getResultsBuilder(0)
      .metricSetBuilder
      .addComponentIntersections(
        InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
          cmmsDataProviderIds += providerIds
          nonCumulative = InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 7 }
          cumulative = InternalResultGroupKt.MetricSetKt.basicMetricSet { reach = 11 }
        }
      )
    replaceTestResultDetails(resultDetails.build())
  }

  private suspend fun replaceTestResultDetails(resultDetails: BasicReportResultDetails) {
    val report = readInternalBasicReport()
    spannerClient.readWriteTransaction().run { txn ->
      txn.updateBasicReportResultDetails(
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        basicReportId = BASIC_REPORT_ID,
        externalCampaignGroupId = report.externalCampaignGroupId,
        resultDetails = resultDetails,
      )
    }
  }

  private suspend fun assertBlockingIdentityRuns(allowPartialLegacyResults: Boolean = false) {
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()
    for (dryRun in listOf(true, false)) {
      val result = newBackfiller(dryRun, allowPartialLegacyResults).run()
      assertThat(result.updated).isEqualTo(0)
      assertThat(result.backfilledWithoutRequestSpecs).isEqualTo(0)
      assertThat(result.alreadyValid).isEqualTo(0)
      assertThat(result.skipped).isEqualTo(1)
      assertThat(result.reportingSetsCreated).isEqualTo(0)
      assertThat(result.componentSummariesFilled).isEqualTo(0)
      assertThat(result.dataProviderIdsFilled).isEqualTo(0)
      assertThat(result.readyToRemoveReadPathFallback).isFalse()
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }
  }

  private suspend fun assertLegacyMembershipConflict() {
    assertBlockingIdentityRuns(allowPartialLegacyResults = true)
    assertBlockingIdentityRuns()
    for (allowPartialLegacyResults in listOf(false, true)) {
      val result = newBackfiller(dryRun = true, allowPartialLegacyResults).run()
      assertThat(result.partialLegacyReports).isEqualTo(0)
      assertThat(result.partialLegacyReportsBackfilled).isEqualTo(0)
      assertThat(result.partialLegacyReportsSkipped).isEqualTo(0)
      assertThat(result.otherReportsSkipped).isEqualTo(1)
    }
  }

  private suspend fun insertProviderInferenceReport(
    requestedProviderIds: List<String>,
    missingProviderEventGroupIds: List<String>,
  ) {
    createCampaignGroup()
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = "shared-event-group-directory"
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1, OTHER_CMMS_DATA_PROVIDER_ID)
            }
        }
      }
    )
    val components =
      mutableListOf(
        ComponentSpec(cmmsDataProviderId = "", cmmsEventGroupIds = missingProviderEventGroupIds)
      )
    if (OTHER_CMMS_DATA_PROVIDER_ID in requestedProviderIds) {
      components.add(
        ComponentSpec(
          cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
          cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
        )
      )
    }
    insertIdentityBasicReport(
      dataProviderReportingUnit(requestedProviderIds),
      components,
      emptyList(),
      requestedProviderIds,
      CAMPAIGN_GROUP_ID,
    )
  }

  private suspend fun addStackedReachToHintFixture() {
    val report = readInternalBasicReport().toBuilder()
    for (result in
      report.resultDetailsBuilder.resultGroupsBuilderList.flatMap { it.resultsBuilderList }) {
      result.metricSetBuilder.reportingUnitBuilder.addAllStackedIncrementalReach(
        List(result.metadata.reportingUnitSummary.reportingUnitComponentSummaryCount) { 10L }
      )
    }
    writeTestReport(report.build())
  }

  private suspend fun setTestReportCreateTime(
    basicReportId: Long,
    createTime: String,
    measurementConsumerId: Long = MEASUREMENT_CONSUMER_ID,
  ) {
    spannerClient.readWriteTransaction().run { txn ->
      txn.bufferUpdateMutation("BasicReports") {
        set("MeasurementConsumerId").to(measurementConsumerId)
        set("BasicReportId").to(basicReportId)
        set("CreateTime").to(CloudTimestamp.parseTimestamp(createTime))
      }
    }
  }

  private fun assertAnonymousHint(result: BasicReportReportingSetBackfiller.Result) {
    val hints = result.unmatchedScenarioHints.toString()
    for (id in
      listOf(
        CMMS_DATA_PROVIDER_ID,
        OTHER_CMMS_DATA_PROVIDER_ID,
        EVENT_GROUP_ID_1,
        EVENT_GROUP_ID_2,
        EVENT_GROUP_ID_4,
        OTHER_EVENT_GROUP_ID,
        EXTERNAL_BASIC_REPORT_ID,
        CAMPAIGN_GROUP_ID,
        INVALID_CAMPAIGN_GROUP_ID,
      )) {
      assertThat(hints).doesNotContain(id)
    }
  }

  @Suppress("DEPRECATION")
  private suspend fun assertProviderInferenceMode(
    dryRun: Boolean,
    allowPartialLegacyResults: Boolean,
    expectedReportingSetCount: Int,
    expectedProviderIdsFilled: Int,
  ) {
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()
    val result = newBackfiller(dryRun, allowPartialLegacyResults).run()
    val expectedUpdates = if (allowPartialLegacyResults) 1 else 0
    assertThat(result.updated).isEqualTo(expectedUpdates)
    assertThat(result.skipped).isEqualTo(1 - expectedUpdates)
    assertThat(result.dataProviderIdsFilled).isEqualTo(expectedUpdates * expectedProviderIdsFilled)
    assertThat(result.optInReports).isEqualTo(1)
    assertThat(result.optInReportsBackfilled).isEqualTo(expectedUpdates)
    assertThat(result.optInReportsSkipped).isEqualTo(1 - expectedUpdates)
    assertThat(result.providerInferenceReports).isEqualTo(1)
    assertThat(result.providerInferenceReportsBackfilled).isEqualTo(expectedUpdates)
    assertThat(result.providerInferenceReportsSkipped).isEqualTo(1 - expectedUpdates)
    assertThat(result.standardReportsBackfilled).isEqualTo(0)
    assertThat(result.partialLegacyReports).isEqualTo(0)
    assertThat(result.metricSetIdentityConflicts).isEqualTo(0)
    assertThat(result.reportingSetsCreated).isEqualTo(expectedReportingSetCount * expectedUpdates)
    assertThat(result.readyToRemoveReadPathFallback).isEqualTo(!dryRun && allowPartialLegacyResults)
    if (dryRun || !allowPartialLegacyResults) {
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      return
    }
    val expected = before.toBuilder()
    val expectedProvidersByEventGroup =
      mapOf(
        EVENT_GROUP_ID_1 to CMMS_DATA_PROVIDER_ID,
        EVENT_GROUP_ID_2 to CMMS_DATA_PROVIDER_ID,
        OTHER_EVENT_GROUP_ID to OTHER_CMMS_DATA_PROVIDER_ID,
      )
    for (summary in
      expected.resultDetailsBuilder.resultGroupsBuilderList
        .flatMap { it.resultsBuilderList }
        .flatMap {
          it.metadataBuilder.reportingUnitSummaryBuilder.reportingUnitComponentSummaryBuilderList
        }) {
      if (summary.cmmsDataProviderId.isEmpty()) {
        summary.cmmsDataProviderId =
          summary.eventGroupSummariesList
            .map { expectedProvidersByEventGroup.getValue(it.cmmsEventGroupId) }
            .distinct()
            .single()
      }
    }
    val after = readInternalBasicReport()
    assertOnlyCampaignGroupAndComponentIdsChanged(expected.build(), after)
    for (summary in
      after.resultDetails
        .getResultGroups(0)
        .getResults(0)
        .metadata
        .reportingUnitSummary
        .reportingUnitComponentSummaryList) {
      val membership =
        summary.eventGroupSummariesList
          .map { eventGroupKey(it.cmmsEventGroupId, summary.cmmsDataProviderId) }
          .toSet()
      assertThat(readReportingSet(summary.externalReportingSetId).primitive.eventGroupKeysList)
        .containsExactlyElementsIn(membership)
    }
    val reportingSetsAfter = readAllReportingSets()
    assertThat(reportingSetsAfter).containsAtLeastElementsIn(reportingSetsBefore)
    for (verificationDryRun in listOf(true, false)) {
      val rerun = newBackfiller(verificationDryRun).run()
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.skipped).isEqualTo(0)
      assertThat(rerun.dataProviderIdsFilled).isEqualTo(0)
      assertThat(rerun.reportingSetsCreated).isEqualTo(0)
      assertThat(readInternalBasicReport()).isEqualTo(after)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsAfter)
    }
  }

  @Suppress("DEPRECATION")
  private suspend fun insertIndependentScopeReport(
    repeatedProviders: Boolean,
    disjointScopes: Boolean,
    sameOtherProvider: Boolean,
  ) {
    val first = if (repeatedProviders) listOf(0, 0, 1) else listOf(0, 1)
    val second = listOf(0, if (sameOtherProvider) 1 else 2)
    insertLegacyProviderOrderReport(listOf(first, second))
    val report = readInternalBasicReport().toBuilder()
    val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
    group
      .getResultsBuilder(1)
      .metadataBuilder
      .reportingUnitSummaryBuilder
      .getReportingUnitComponentSummaryBuilder(0)
      .removeEventGroupSummaries(0)
    if (disjointScopes) {
      check(sameOtherProvider)
      group
        .getResultsBuilder(0)
        .metadataBuilder
        .reportingUnitSummaryBuilder
        .getReportingUnitComponentSummaryBuilder(0)
        .removeEventGroupSummaries(1)
      report.externalCampaignGroupId = CAMPAIGN_GROUP_ID
    }
    writeTestReport(report.build())
  }

  @Suppress("DEPRECATION")
  private suspend fun insertPartialRepeatedProviderReport(distinctMemberships: Boolean) {
    insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 0)))
    if (distinctMemberships) {
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for (index in listOf(0, 1)) {
        group
          .getResultsBuilder(index)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(1)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())
    }
  }

  @Suppress("DEPRECATION")
  private suspend fun assertPartialRepeatedProviderMode(
    dryRun: Boolean,
    allowPartialLegacyResults: Boolean,
    expectedReportingSetCount: Int,
    expectedComplementaryReports: Int,
  ) {
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()
    val result = newBackfiller(dryRun, allowPartialLegacyResults).run()
    assertThat(result.partialLegacyReports).isEqualTo(1)
    assertThat(result.referencedPartialLegacyReports).isEqualTo(1 - expectedComplementaryReports)
    assertThat(result.complementaryPartialLegacyReports).isEqualTo(expectedComplementaryReports)
    assertThat(result.partialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 1 else 0)
    assertThat(result.referencedPartialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 1 - expectedComplementaryReports else 0)
    assertThat(result.partialLegacyReportsSkipped)
      .isEqualTo(if (allowPartialLegacyResults) 0 else 1)
    assertThat(result.referencedPartialLegacyReportsSkipped)
      .isEqualTo(if (!allowPartialLegacyResults) 1 - expectedComplementaryReports else 0)
    assertThat(result.complementaryPartialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) expectedComplementaryReports else 0)
    assertThat(result.complementaryPartialLegacyReportsSkipped)
      .isEqualTo(if (!allowPartialLegacyResults) expectedComplementaryReports else 0)
    assertThat(result.standardReportsBackfilled).isEqualTo(0)
    assertThat(result.otherReportsSkipped).isEqualTo(0)
    assertThat(result.updated).isEqualTo(if (allowPartialLegacyResults) 1 else 0)
    assertThat(result.skipped).isEqualTo(if (allowPartialLegacyResults) 0 else 1)
    assertThat(result.reportingSetsCreated)
      .isEqualTo(if (allowPartialLegacyResults) expectedReportingSetCount else 0)
    assertThat(result.reportWritesSuppressedByDryRun)
      .isEqualTo(if (dryRun && allowPartialLegacyResults) 1 else 0)
    assertThat(result.readyToRemoveReadPathFallback).isEqualTo(!dryRun && allowPartialLegacyResults)
    if (dryRun || !allowPartialLegacyResults) {
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      return
    }

    val after = readInternalBasicReport()
    assertOnlyCampaignGroupAndComponentIdsChanged(before, after)
    val idsByMembership = mutableMapOf<Set<ReportingSet.Primitive.EventGroupKey>, String>()
    for (recorded in after.resultDetails.resultGroupsList.single().resultsList) {
      for (summary in recorded.metadata.reportingUnitSummary.reportingUnitComponentSummaryList) {
        val membership =
          summary.eventGroupSummariesList
            .map { eventGroupKey(it.cmmsEventGroupId, summary.cmmsDataProviderId) }
            .toSet()
        val previous = idsByMembership.putIfAbsent(membership, summary.externalReportingSetId)
        if (previous != null) {
          assertThat(summary.externalReportingSetId).isEqualTo(previous)
        }
        val reportingSet = readReportingSet(summary.externalReportingSetId)
        assertThat(reportingSet.externalCampaignGroupId).isEqualTo(after.externalCampaignGroupId)
        assertThat(reportingSet.primitive.eventGroupKeysList).containsExactlyElementsIn(membership)
      }
    }
    assertThat(idsByMembership).hasSize(expectedReportingSetCount)
    assertThat(idsByMembership.values).containsNoDuplicates()
    val reportingSetsAfter = readAllReportingSets()
    assertThat(reportingSetsAfter).containsAtLeastElementsIn(reportingSetsBefore)
    for (verificationDryRun in listOf(true, false)) {
      val rerun = newBackfiller(verificationDryRun).run()
      assertThat(rerun.alreadyValid).isEqualTo(1)
      assertThat(rerun.updated).isEqualTo(0)
      assertThat(rerun.skipped).isEqualTo(0)
      assertThat(rerun.partialLegacyReports).isEqualTo(0)
      assertThat(rerun.reportingSetsCreated).isEqualTo(0)
      assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
      assertThat(readInternalBasicReport()).isEqualTo(after)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsAfter)
    }
  }

  @Suppress("DEPRECATION")
  private suspend fun assertRepeatedProviderMode(
    dryRun: Boolean,
    allowPartialLegacyResults: Boolean,
    repeatEventGroups: Boolean,
    distinctMemberships: Boolean,
  ) {
    insertLegacyProviderOrderReport(listOf(listOf(0, 0, 1), listOf(1, 0, 0)))
    if (distinctMemberships) {
      val report = readInternalBasicReport().toBuilder()
      val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
      for ((index, componentIndex) in listOf(1, 2).withIndex()) {
        group
          .getResultsBuilder(index)
          .metadataBuilder
          .reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(componentIndex)
          .removeEventGroupSummaries(0)
      }
      writeTestReport(report.build())
    }
    if (repeatEventGroups) {
      val report = readInternalBasicReport().toBuilder()
      val result = report.resultDetailsBuilder.getResultGroupsBuilder(0).getResultsBuilder(0)
      val repeated =
        result.metadataBuilder.reportingUnitSummaryBuilder.getReportingUnitComponentSummaryBuilder(
          0
        )
      repeated.addEventGroupSummaries(repeated.getEventGroupSummaries(0))
      val reordered =
        result.metadataBuilder.reportingUnitSummaryBuilder.getReportingUnitComponentSummaryBuilder(
          1
        )
      val eventGroups = reordered.eventGroupSummariesList.reversed()
      reordered.clearEventGroupSummaries().addAllEventGroupSummaries(eventGroups)
      writeTestReport(report.build())
    }
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()

    val result = newBackfiller(dryRun, allowPartialLegacyResults).run()

    assertThat(result.updated).isEqualTo(1)
    assertThat(result.standardReportsBackfilled).isEqualTo(1)
    assertThat(result.partialLegacyReports).isEqualTo(0)
    assertThat(result.complementaryPartialLegacyReports).isEqualTo(0)
    assertThat(result.partialLegacyReportsSkipped).isEqualTo(0)
    assertThat(result.skipped).isEqualTo(0)
    assertThat(result.reportingSetsCreated).isEqualTo(if (distinctMemberships) 3 else 2)
    assertThat(result.reportWritesSuppressedByDryRun).isEqualTo(if (dryRun) 1 else 0)
    assertThat(result.readyToRemoveReadPathFallback).isEqualTo(!dryRun)
    if (dryRun) {
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
      return
    }

    val after = readInternalBasicReport()
    assertOnlyCampaignGroupAndComponentIdsChanged(before, after)
    assertRepeatedProviderReferences(expectedReportingSetCount = if (distinctMemberships) 3 else 2)
    val reportingSetsAfter = readAllReportingSets()
    assertThat(reportingSetsAfter).containsAtLeastElementsIn(reportingSetsBefore)
    for (verificationDryRun in listOf(true, false)) {
      val verification = newBackfiller(verificationDryRun).run()
      assertThat(verification.updated).isEqualTo(0)
      assertThat(verification.alreadyValid).isEqualTo(1)
      assertThat(verification.skipped).isEqualTo(0)
      assertThat(verification.reportingSetsCreated).isEqualTo(0)
      assertThat(verification.readyToRemoveReadPathFallback).isTrue()
      assertThat(readInternalBasicReport()).isEqualTo(after)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsAfter)
    }
  }

  @Suppress("DEPRECATION")
  private suspend fun assertRepeatedProviderReferences(expectedReportingSetCount: Int) {
    val report = readInternalBasicReport()
    val idsByMembership = mutableMapOf<Set<ReportingSet.Primitive.EventGroupKey>, String>()
    for (result in report.resultDetails.resultGroupsList.single().resultsList) {
      val summaries = result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
      assertThat(summaries).hasSize(3)
      assertThat(summaries.count { it.cmmsDataProviderId == CMMS_DATA_PROVIDER_ID }).isEqualTo(2)
      for (summary in summaries) {
        assertThat(summary.externalReportingSetId).isNotEmpty()
        val membership =
          summary.eventGroupSummariesList
            .map { eventGroupKey(it.cmmsEventGroupId, summary.cmmsDataProviderId) }
            .toSet()
        val previousId = idsByMembership.putIfAbsent(membership, summary.externalReportingSetId)
        if (previousId != null) {
          assertThat(summary.externalReportingSetId).isEqualTo(previousId)
        }
        val reportingSet = readReportingSet(summary.externalReportingSetId)
        assertThat(reportingSet.externalCampaignGroupId).isEqualTo(report.externalCampaignGroupId)
        assertThat(reportingSet.primitive.eventGroupKeysList).containsExactlyElementsIn(membership)
      }
    }
    assertThat(idsByMembership).hasSize(expectedReportingSetCount)
    assertThat(idsByMembership.values).containsNoDuplicates()
  }

  private suspend fun insertLegacyProviderOrderReport(providerIndexes: List<List<Int>>) {
    createNonCampaignGroup()
    createCampaignGroup()
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = "third-provider-directory"
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          primitive =
            ReportingSetKt.primitive { eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_4, "dp3") }
        }
      }
    )
    val components =
      compositeUniverseComponents() +
        ComponentSpec(cmmsDataProviderId = "dp3", cmmsEventGroupIds = listOf(EVENT_GROUP_ID_4))
    insertIdentityBasicReport(
      dataProviderReportingUnit(components.map { it.cmmsDataProviderId }),
      components,
      emptyList(),
      components.map { it.cmmsDataProviderId },
      INVALID_CAMPAIGN_GROUP_ID,
    )
    val report = readInternalBasicReport().toBuilder()
    report.detailsBuilder.clearResultGroupSpecs()
    val group = report.resultDetailsBuilder.getResultGroupsBuilder(0)
    val template = group.getResults(0)
    group.clearResults()
    for (indexes in providerIndexes) {
      val result = template.toBuilder()
      val summaries =
        indexes.map { template.metadata.reportingUnitSummary.getReportingUnitComponentSummary(it) }
      result.metadataBuilder.reportingUnitSummaryBuilder
        .clearReportingUnitComponentSummary()
        .addAllReportingUnitComponentSummary(summaries)
      result.metricSetBuilder.clearComponents()
      for (index in indexes.distinct()) {
        val metric = template.metricSet.getComponents(index).toBuilder()
        metric.valueBuilder.nonCumulativeBuilder.reach = 100L * (index + 1)
        metric.valueBuilder.nonCumulativeBuilder.addAllKPlusReach(listOf(80, 40))
        metric.valueBuilder.cumulativeBuilder.reach = 200L * (index + 1)
        result.metricSetBuilder.addComponents(metric)
      }
      group.addResults(result)
    }
    writeTestReport(report.build())
  }

  @Suppress("DEPRECATION")
  private suspend fun assertLegacyProviderOrderRestoration(allowPartialLegacyResults: Boolean) {
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()
    for (allowPartial in listOf(false, true)) {
      val dryRun = newBackfiller(dryRun = true, allowPartialLegacyResults = allowPartial).run()
      assertThat(dryRun.updated).isEqualTo(1)
      assertThat(dryRun.standardReportsBackfilled).isEqualTo(1)
      assertThat(dryRun.partialLegacyReports).isEqualTo(0)
      assertThat(dryRun.partialLegacyReportsBackfilled).isEqualTo(0)
      assertThat(dryRun.skipped).isEqualTo(0)
      assertThat(dryRun.reportWritesSuppressedByDryRun).isEqualTo(1)
      assertThat(readInternalBasicReport()).isEqualTo(before)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    }

    val applied = newBackfiller(dryRun = false, allowPartialLegacyResults).run()
    assertThat(applied.updated).isEqualTo(1)
    assertThat(applied.standardReportsBackfilled).isEqualTo(1)
    assertThat(applied.partialLegacyReports).isEqualTo(0)
    assertThat(applied.partialLegacyReportsBackfilled).isEqualTo(0)
    assertThat(applied.skipped).isEqualTo(0)
    assertThat(applied.reportWritesSuppressedByDryRun).isEqualTo(0)
    assertThat(applied.readyToRemoveReadPathFallback).isTrue()
    val after = readInternalBasicReport()
    assertOnlyCampaignGroupAndComponentIdsChanged(before, after)
    val reportingSetsAfter = readAllReportingSets()
    assertThat(reportingSetsAfter).containsAtLeastElementsIn(reportingSetsBefore)
    for (group in after.resultDetails.resultGroupsList) {
      for (result in group.resultsList) {
        for (summary in result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList) {
          val reportingSet = readReportingSet(summary.externalReportingSetId)
          assertThat(reportingSet.externalCampaignGroupId).isEqualTo(after.externalCampaignGroupId)
          assertThat(reportingSet.primitive.eventGroupKeysList)
            .containsExactlyElementsIn(
              summary.eventGroupSummariesList.map {
                eventGroupKey(it.cmmsEventGroupId, summary.cmmsDataProviderId)
              }
            )
        }
      }
    }
    for (dryRun in listOf(true, false)) {
      val verification = newBackfiller(dryRun).run()
      assertThat(verification.updated).isEqualTo(0)
      assertThat(verification.alreadyValid).isEqualTo(1)
      assertThat(verification.skipped).isEqualTo(0)
      assertThat(verification.readyToRemoveReadPathFallback).isTrue()
      assertThat(readInternalBasicReport()).isEqualTo(after)
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsAfter)
    }
  }

  private suspend fun assertLegacyEventGroupSetRestoration(allowPartialLegacyResults: Boolean) {
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()
    val dryRun = newBackfiller(dryRun = true, allowPartialLegacyResults).run()
    assertThat(dryRun.updated).isEqualTo(1)
    assertThat(dryRun.skipped).isEqualTo(0)
    assertThat(dryRun.standardReportsBackfilled).isEqualTo(if (allowPartialLegacyResults) 0 else 1)
    assertThat(dryRun.partialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 1 else 0)
    assertThat(readInternalBasicReport()).isEqualTo(before)
    assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

    val applied = newBackfiller(dryRun = false, allowPartialLegacyResults).run()
    assertThat(applied.updated).isEqualTo(1)
    assertThat(applied.skipped).isEqualTo(0)
    assertThat(applied.standardReportsBackfilled).isEqualTo(if (allowPartialLegacyResults) 0 else 1)
    assertThat(applied.partialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 1 else 0)
    assertThat(applied.readyToRemoveReadPathFallback).isTrue()
    val after = readInternalBasicReport()
    assertOnlyCampaignGroupAndComponentIdsChanged(before, after)
    val reportingSetsAfter = readAllReportingSets()
    assertThat(reportingSetsAfter).containsAtLeastElementsIn(reportingSetsBefore)
    for (result in after.resultDetails.resultGroupsList.single().resultsList) {
      val firstSummary = result.metadata.reportingUnitSummary.getReportingUnitComponentSummary(0)
      assertThat(readReportingSet(firstSummary.externalReportingSetId).primitive.eventGroupKeysList)
        .containsExactly(eventGroupKey(EVENT_GROUP_ID_1), eventGroupKey(EVENT_GROUP_ID_2))
      if (
        allowPartialLegacyResults &&
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryCount > 1
      ) {
        val secondSummary = result.metadata.reportingUnitSummary.getReportingUnitComponentSummary(1)
        assertThat(
            readReportingSet(secondSummary.externalReportingSetId).primitive.eventGroupKeysList
          )
          .containsExactly(eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID))
      }
    }
    val verification = newBackfiller(dryRun = true).run()
    assertThat(verification.updated).isEqualTo(0)
    assertThat(verification.alreadyValid).isEqualTo(1)
    assertThat(verification.skipped).isEqualTo(0)
    assertThat(verification.readyToRemoveReadPathFallback).isTrue()
    assertThat(readInternalBasicReport()).isEqualTo(after)
    assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsAfter)
  }

  private suspend fun insertPartialLegacyReport(
    campaignGroupId: String,
    firstProviderReportingSetId: String = "",
    keepRequestSpecs: Boolean = false,
  ) {
    insertIdentityBasicReport(
      dataProviderReportingUnit(listOf(CMMS_DATA_PROVIDER_ID, OTHER_CMMS_DATA_PROVIDER_ID)),
      compositeUniverseComponents().mapIndexed { index, component ->
        if (index == 0) component.copy(externalReportingSetId = firstProviderReportingSetId)
        else component
      },
      emptyList(),
      listOf(CMMS_DATA_PROVIDER_ID),
      campaignGroupId,
    )
    val seeded = readInternalBasicReport().toBuilder()
    if (!keepRequestSpecs) {
      seeded.detailsBuilder.clearResultGroupSpecs()
    }
    val group = seeded.resultDetailsBuilder.getResultGroupsBuilder(0)
    group
      .getResultsBuilder(0)
      .metricSetBuilder
      .getComponentsBuilder(0)
      .valueBuilder
      .nonCumulativeBuilder
      .reach = 344000
    val partialResult = group.getResults(0).toBuilder()
    partialResult.metadataBuilder.reportingUnitSummaryBuilder.removeReportingUnitComponentSummary(1)
    partialResult.metricSetBuilder.getComponentsBuilder(0).valueBuilder.nonCumulativeBuilder.reach =
      123000
    group.addResults(partialResult)
    writeTestReport(seeded.build())
  }

  private suspend fun assertRepairModeCounts(dryRun: Boolean, allowPartialLegacyResults: Boolean) {
    createCampaignGroup()
    insertPartialLegacyReport(CAMPAIGN_GROUP_ID)
    val partialReport = readInternalBasicReport()
    val standardReport =
      partialReport.toBuilder().setExternalBasicReportId(EXTERNAL_BASIC_REPORT_ID_2)
    standardReport.resultDetailsBuilder.getResultGroupsBuilder(0).removeResults(1)
    val blockedReport =
      partialReport.toBuilder().setExternalBasicReportId(EXTERNAL_BASIC_REPORT_ID_3)
    for (result in
      blockedReport.resultDetailsBuilder.getResultGroupsBuilder(0).resultsBuilderList) {
      @Suppress("DEPRECATION")
      val summary =
        result.metadataBuilder.reportingUnitSummaryBuilder
          .getReportingUnitComponentSummaryBuilder(0)
          .getEventGroupSummariesBuilder(0)
      summary.cmmsEventGroupId = "unknown-event-group"
    }
    val complementaryReport =
      partialReport.toBuilder().setExternalBasicReportId("complementary-report")
    val complementaryGroup = complementaryReport.resultDetailsBuilder.getResultGroupsBuilder(0)
    val completeResult = complementaryGroup.getResults(0)
    complementaryGroup.clearResults()
    for (summary in
      completeResult.metadata.reportingUnitSummary.reportingUnitComponentSummaryList) {
      val result = completeResult.toBuilder()
      result.metadataBuilder.reportingUnitSummaryBuilder
        .clearReportingUnitComponentSummary()
        .addReportingUnitComponentSummary(summary)
      result.metricSetBuilder.clearComponents().clearComponentIntersections()
      complementaryGroup.addResults(result)
    }
    val reportsBefore =
      listOf(
        partialReport,
        standardReport.build(),
        blockedReport.build(),
        complementaryReport.build(),
      )
    spannerClient.readWriteTransaction().run { txn ->
      for ((index, report) in reportsBefore.drop(1).withIndex()) {
        txn.insertBasicReport(
          BASIC_REPORT_ID + index + 1,
          MEASUREMENT_CONSUMER_ID,
          report,
          BasicReport.State.SUCCEEDED,
          null,
        )
      }
    }
    val storedReportsBefore =
      reportsBefore.map { readInternalBasicReport(it.externalBasicReportId) }
    val reportingSetsBefore = readAllReportingSets()

    val result = newBackfiller(dryRun, allowPartialLegacyResults).run()

    assertThat(result.dryRun).isEqualTo(dryRun)
    assertThat(result.allowPartialLegacyResults).isEqualTo(allowPartialLegacyResults)
    assertThat(result.examined).isEqualTo(4)
    assertThat(result.alreadyValid).isEqualTo(0)
    assertThat(result.standardReportsBackfilled).isEqualTo(1)
    assertThat(result.partialLegacyReports).isEqualTo(2)
    assertThat(result.referencedPartialLegacyReports).isEqualTo(1)
    assertThat(result.complementaryPartialLegacyReports).isEqualTo(1)
    assertThat(result.referencedPartialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 1 else 0)
    assertThat(result.complementaryPartialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 1 else 0)
    assertThat(result.referencedPartialLegacyReportsSkipped)
      .isEqualTo(if (allowPartialLegacyResults) 0 else 1)
    assertThat(result.complementaryPartialLegacyReportsSkipped)
      .isEqualTo(if (allowPartialLegacyResults) 0 else 1)
    assertThat(result.partialLegacyReportsBackfilled)
      .isEqualTo(if (allowPartialLegacyResults) 2 else 0)
    assertThat(result.partialLegacyReportsSkipped)
      .isEqualTo(if (allowPartialLegacyResults) 0 else 2)
    assertThat(result.otherReportsSkipped).isEqualTo(1)
    assertThat(result.skipped).isEqualTo(if (allowPartialLegacyResults) 1 else 3)
    assertThat(result.updated).isEqualTo(if (allowPartialLegacyResults) 3 else 1)
    assertThat(result.reportWritesSuppressedByDryRun).isEqualTo(if (dryRun) result.updated else 0)
    assertThat(result.examined).isEqualTo(result.alreadyValid + result.updated + result.skipped)
    assertThat(result.readyToRemoveReadPathFallback).isFalse()
    val storedReportsAfter = reportsBefore.map { readInternalBasicReport(it.externalBasicReportId) }
    assertThat(storedReportsAfter[2]).isEqualTo(storedReportsBefore[2])
    if (dryRun) {
      assertThat(storedReportsAfter).containsExactlyElementsIn(storedReportsBefore).inOrder()
      assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)
    } else {
      assertOnlyCampaignGroupAndComponentIdsChanged(storedReportsBefore[1], storedReportsAfter[1])
      if (allowPartialLegacyResults) {
        assertOnlyCampaignGroupAndComponentIdsChanged(storedReportsBefore[0], storedReportsAfter[0])
        assertOnlyCampaignGroupAndComponentIdsChanged(storedReportsBefore[3], storedReportsAfter[3])
      } else {
        assertThat(storedReportsAfter[0]).isEqualTo(storedReportsBefore[0])
        assertThat(storedReportsAfter[3]).isEqualTo(storedReportsBefore[3])
      }
      assertThat(readAllReportingSets()).containsAtLeastElementsIn(reportingSetsBefore)
    }
  }

  private suspend fun assertPartialLegacyRestoration(expectedComplementaryReports: Int) {
    val before = readInternalBasicReport()
    val reportingSetsBefore = readAllReportingSets()
    val dryRun = newBackfiller(dryRun = true, allowPartialLegacyResults = true).run()
    assertThat(dryRun.updated).isEqualTo(1)
    assertThat(dryRun.partialLegacyReports).isEqualTo(1)
    assertThat(dryRun.partialLegacyReportsBackfilled).isEqualTo(1)
    assertThat(dryRun.complementaryPartialLegacyReports).isEqualTo(expectedComplementaryReports)
    assertThat(dryRun.complementaryPartialLegacyReportsBackfilled)
      .isEqualTo(expectedComplementaryReports)
    assertThat(dryRun.complementaryPartialLegacyReportsSkipped).isEqualTo(0)
    assertThat(dryRun.referencedPartialLegacyReports).isEqualTo(1 - expectedComplementaryReports)
    assertThat(dryRun.referencedPartialLegacyReportsBackfilled)
      .isEqualTo(1 - expectedComplementaryReports)
    assertThat(dryRun.standardReportsBackfilled).isEqualTo(0)
    assertThat(dryRun.readyToRemoveReadPathFallback).isFalse()
    assertThat(readInternalBasicReport()).isEqualTo(before)
    assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsBefore)

    val applied = newBackfiller(dryRun = false, allowPartialLegacyResults = true).run()
    assertThat(applied.updated).isEqualTo(1)
    assertThat(applied.skipped).isEqualTo(0)
    assertThat(applied.partialLegacyReports).isEqualTo(1)
    assertThat(applied.partialLegacyReportsBackfilled).isEqualTo(1)
    assertThat(applied.complementaryPartialLegacyReports).isEqualTo(expectedComplementaryReports)
    assertThat(applied.complementaryPartialLegacyReportsBackfilled)
      .isEqualTo(expectedComplementaryReports)
    assertThat(applied.complementaryPartialLegacyReportsSkipped).isEqualTo(0)
    assertThat(applied.referencedPartialLegacyReports).isEqualTo(1 - expectedComplementaryReports)
    assertThat(applied.referencedPartialLegacyReportsBackfilled)
      .isEqualTo(1 - expectedComplementaryReports)
    assertThat(applied.standardReportsBackfilled).isEqualTo(0)
    assertThat(applied.backfilledWithoutRequestSpecs).isEqualTo(1)
    assertThat(applied.readyToRemoveReadPathFallback).isTrue()
    val after = readInternalBasicReport()
    assertOnlyCampaignGroupAndComponentIdsChanged(before, after)
    val reportingSetsAfter = readAllReportingSets()
    assertThat(reportingSetsAfter).containsAtLeastElementsIn(reportingSetsBefore)
    for (group in after.resultDetails.resultGroupsList) {
      for (result in group.resultsList) {
        for (summary in result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList) {
          val reportingSet = readReportingSet(summary.externalReportingSetId)
          assertThat(reportingSet.externalCampaignGroupId).isEqualTo(after.externalCampaignGroupId)
          assertThat(reportingSet.primitive.eventGroupKeysList)
            .containsExactlyElementsIn(
              summary.eventGroupSummariesList
                .map { eventGroupKey(it.cmmsEventGroupId, summary.cmmsDataProviderId) }
                .toSet()
            )
        }
      }
    }
    val rerun = newBackfiller(dryRun = false, allowPartialLegacyResults = true).run()
    assertThat(rerun.updated).isEqualTo(0)
    assertThat(rerun.alreadyValid).isEqualTo(1)
    assertThat(rerun.partialLegacyReports).isEqualTo(0)
    assertThat(rerun.complementaryPartialLegacyReports).isEqualTo(0)
    assertThat(rerun.partialLegacyReportsBackfilled).isEqualTo(0)
    assertThat(rerun.readyToRemoveReadPathFallback).isTrue()
    assertThat(readInternalBasicReport()).isEqualTo(after)
    assertThat(readAllReportingSets()).containsExactlyElementsIn(reportingSetsAfter)
    val verification = newBackfiller(dryRun = true).run()
    assertThat(verification.updated).isEqualTo(0)
    assertThat(verification.partialLegacyReports).isEqualTo(0)
    assertThat(verification.complementaryPartialLegacyReports).isEqualTo(0)
    assertThat(verification.skipped).isEqualTo(0)
    assertThat(verification.alreadyValid).isEqualTo(1)
    assertThat(verification.readyToRemoveReadPathFallback).isTrue()
  }

  private fun dataProviderReportingUnit(ids: List<String>): ReportingUnit = reportingUnit {
    dataProviderKeys =
      ReportingUnitKt.dataProviderKeys {
        dataProviderKeys += ids.map { id -> dataProviderKey { cmmsDataProviderId = id } }
      }
  }

  private fun customReportingUnit(ids: List<String>): ReportingUnit = reportingUnit {
    reportingSetKeys =
      ReportingUnitKt.reportingSetKeys {
        reportingSetKeys +=
          ids.map { id ->
            reportingSetKey {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalReportingSetId = id
            }
          }
      }
  }

  private suspend fun insertIdentityBasicReport(
    reportingUnit: ReportingUnit?,
    components: List<ComponentSpec>,
    metricReportingSetIds: List<String>,
    metricDataProviderIds: List<String>,
    externalCampaignGroupId: String,
  ) {
    val report = internalBasicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalBasicReportId = EXTERNAL_BASIC_REPORT_ID
      this.externalCampaignGroupId = externalCampaignGroupId
      details = basicReportDetails {
        if (reportingUnit != null) {
          resultGroupSpecs += resultGroupSpec { this.reportingUnit = reportingUnit }
        }
      }
      resultDetails = basicReportResultDetails {
        resultGroups += internalResultGroup {
          results +=
            InternalResultGroupKt.result {
              metadata =
                InternalResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    InternalResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        components.map { component ->
                          InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                            cmmsDataProviderId = component.cmmsDataProviderId
                            externalReportingSetId = component.externalReportingSetId
                            @Suppress("DEPRECATION")
                            eventGroupSummaries +=
                              component.cmmsEventGroupIds.map { id ->
                                InternalResultGroupKt.MetricMetadataKt
                                  .ReportingUnitComponentSummaryKt
                                  .eventGroupSummary {
                                    cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                    cmmsEventGroupId = id
                                  }
                              }
                          }
                        }
                    }
                }
              metricSet =
                InternalResultGroupKt.metricSet {
                  reportingSetComponents +=
                    metricReportingSetIds.map { id ->
                      InternalResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                        externalReportingSetId = id
                      }
                    }
                  this.components +=
                    metricDataProviderIds.map { id ->
                      InternalResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                        key = id
                      }
                    }
                }
            }
        }
      }
    }
    spannerClient.readWriteTransaction().run { txn ->
      txn.insertBasicReport(
        BASIC_REPORT_ID,
        MEASUREMENT_CONSUMER_ID,
        report,
        BasicReport.State.SUCCEEDED,
        null,
      )
    }
  }

  private suspend fun createCampaignGroup() {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalCampaignGroupId = CAMPAIGN_GROUP_ID
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
              eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_2)
              eventGroupKeys += eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID)
            }
        }
      }
    )
  }

  private suspend fun createAmbiguousCampaignGroup() {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalCampaignGroupId = CAMPAIGN_GROUP_ID
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1)
              eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1, OTHER_CMMS_DATA_PROVIDER_ID)
            }
        }
      }
    )
  }

  private suspend fun createNonCampaignGroup() {
    createNonCampaignGroup(INVALID_CAMPAIGN_GROUP_ID, listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
  }

  private suspend fun createNonCampaignGroup(
    externalReportingSetId: String,
    cmmsEventGroupIds: List<String>,
  ) {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        this.externalReportingSetId = externalReportingSetId
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys += cmmsEventGroupIds.map { eventGroupKey(it) }
            }
        }
      }
    )
  }

  private suspend fun createFilteredCustomComponent() {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = CUSTOM_COMPONENT_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          filter = CUSTOM_COMPONENT_FILTER
          primitive = ReportingSetKt.primitive { eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1) }
        }
      }
    )
  }

  private suspend fun insertCustomComponentBasicReport(
    requestedMeasurementConsumerId: String,
    recordedEventGroupIds: List<String>,
  ) {
    val basicReport = internalBasicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalBasicReportId = EXTERNAL_BASIC_REPORT_ID
      externalCampaignGroupId = INVALID_CAMPAIGN_GROUP_ID
      details = basicReportDetails {
        resultGroupSpecs += resultGroupSpec {
          reportingUnit = reportingUnit {
            reportingSetKeys =
              ReportingUnitKt.reportingSetKeys {
                reportingSetKeys += reportingSetKey {
                  cmmsMeasurementConsumerId = requestedMeasurementConsumerId
                  externalReportingSetId = CUSTOM_COMPONENT_ID
                }
              }
          }
        }
      }
      resultDetails = basicReportResultDetails {
        resultGroups += internalResultGroup {
          results +=
            InternalResultGroupKt.result {
              metadata =
                InternalResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    InternalResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          @Suppress("DEPRECATION")
                          eventGroupSummaries +=
                            recordedEventGroupIds.map { recordedEventGroupId ->
                              InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                                .eventGroupSummary {
                                  cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                  cmmsEventGroupId = recordedEventGroupId
                                }
                            }
                        }
                    }
                }
              metricSet =
                InternalResultGroupKt.metricSet {
                  reportingSetComponents +=
                    InternalResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                      externalReportingSetId = CUSTOM_COMPONENT_ID
                    }
                }
            }
        }
      }
    }
    spannerClient.readWriteTransaction().run { txn ->
      txn.insertBasicReport(
        basicReportId = BASIC_REPORT_ID,
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        basicReport = basicReport,
        state = BasicReport.State.SUCCEEDED,
        requestId = null,
      )
    }
  }

  private suspend fun createEquivalentCampaignGroup() {
    createEquivalentCampaignGroup(listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2))
  }

  private suspend fun createEquivalentCampaignGroup(cmmsEventGroupIds: List<String>) {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = EQUIVALENT_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalCampaignGroupId = EQUIVALENT_CAMPAIGN_GROUP_ID
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys += cmmsEventGroupIds.map { eventGroupKey(it) }
            }
        }
      }
    )
  }

  private suspend fun createCompositeNonCampaignGroup(externalCampaignGroupId: String) {
    createNonCampaignGroup()
    createOtherNonCampaignGroup()
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = COMPOSITE_NON_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          this.externalCampaignGroupId = externalCampaignGroupId
          composite =
            ReportingSetKt.setExpression {
              operation = ReportingSet.SetExpression.Operation.UNION
              lhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                }
              rhs =
                ReportingSetKt.SetExpressionKt.operand {
                  expression =
                    ReportingSetKt.setExpression {
                      operation = ReportingSet.SetExpression.Operation.DIFFERENCE
                      lhs =
                        ReportingSetKt.SetExpressionKt.operand {
                          externalReportingSetId = OTHER_NON_CAMPAIGN_GROUP_ID
                        }
                      rhs =
                        ReportingSetKt.SetExpressionKt.operand {
                          externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                        }
                    }
                }
            }
          weightedSubsetUnions +=
            ReportingSetKt.weightedSubsetUnion {
              weight = 1
              binaryRepresentation = 1
              primitiveReportingSetBases +=
                ReportingSetKt.primitiveReportingSetBasis {
                  externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                }
              primitiveReportingSetBases +=
                ReportingSetKt.primitiveReportingSetBasis {
                  externalReportingSetId = OTHER_NON_CAMPAIGN_GROUP_ID
                }
            }
        }
      }
    )
  }

  private suspend fun createCompositeCustomComponent() {
    createNonCampaignGroup(CUSTOM_COMPONENT_PRIMITIVE_1_ID, listOf(EVENT_GROUP_ID_1))
    createNonCampaignGroup(CUSTOM_COMPONENT_PRIMITIVE_2_ID, listOf(EVENT_GROUP_ID_2))
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = CUSTOM_COMPONENT_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          filter = CUSTOM_COMPONENT_FILTER
          composite =
            ReportingSetKt.setExpression {
              operation = ReportingSet.SetExpression.Operation.UNION
              lhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = CUSTOM_COMPONENT_PRIMITIVE_1_ID
                }
              rhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = CUSTOM_COMPONENT_PRIMITIVE_2_ID
                }
            }
          weightedSubsetUnions +=
            ReportingSetKt.weightedSubsetUnion {
              weight = 1
              binaryRepresentation = 1
              primitiveReportingSetBases +=
                ReportingSetKt.primitiveReportingSetBasis {
                  externalReportingSetId = CUSTOM_COMPONENT_PRIMITIVE_1_ID
                }
              primitiveReportingSetBases +=
                ReportingSetKt.primitiveReportingSetBasis {
                  externalReportingSetId = CUSTOM_COMPONENT_PRIMITIVE_2_ID
                }
            }
        }
      }
    )
  }

  private suspend fun createCompositeNonCampaignGroupWithMissingRhs() {
    createNonCampaignGroup()
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = COMPOSITE_NON_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          composite =
            ReportingSetKt.setExpression {
              operation = ReportingSet.SetExpression.Operation.UNION
              lhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                }
            }
          weightedSubsetUnions +=
            ReportingSetKt.weightedSubsetUnion {
              weight = 1
              binaryRepresentation = 1
              primitiveReportingSetBases +=
                ReportingSetKt.primitiveReportingSetBasis {
                  externalReportingSetId = INVALID_CAMPAIGN_GROUP_ID
                }
            }
        }
      }
    )
  }

  private suspend fun createOtherNonCampaignGroup() {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = OTHER_NON_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys += eventGroupKey(OTHER_EVENT_GROUP_ID, OTHER_CMMS_DATA_PROVIDER_ID)
            }
        }
      }
    )
  }

  private suspend fun createEmptyNonCampaignGroup() {
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = EMPTY_NON_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          primitive = ReportingSetKt.primitive { eventGroupKeys += eventGroupKey(EVENT_GROUP_ID_1) }
        }
      }
    )

    val transactionContext = postgresClient.readWriteTransaction()
    try {
      transactionContext.executeStatement(
        boundStatement(
          """
          DELETE FROM ReportingSetEventGroups
          WHERE (MeasurementConsumerId, ReportingSetId) =
            (
              SELECT MeasurementConsumerId, ReportingSetId
              FROM ReportingSets
                JOIN MeasurementConsumers USING (MeasurementConsumerId)
              WHERE CmmsMeasurementConsumerId = $1
                AND ExternalReportingSetId = $2
            )
          """
            .trimIndent()
        ) {
          bind("$1", CMMS_MEASUREMENT_CONSUMER_ID)
          bind("$2", EMPTY_NON_CAMPAIGN_GROUP_ID)
        }
      )
      transactionContext.commit()
    } finally {
      transactionContext.close()
    }
  }

  private suspend fun createEmptyCompositeNonCampaignGroup() {
    createEmptyNonCampaignGroup()
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = EMPTY_COMPOSITE_NON_CAMPAIGN_GROUP_ID
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          composite =
            ReportingSetKt.setExpression {
              operation = ReportingSet.SetExpression.Operation.UNION
              lhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = EMPTY_NON_CAMPAIGN_GROUP_ID
                }
              rhs =
                ReportingSetKt.SetExpressionKt.operand {
                  externalReportingSetId = EMPTY_NON_CAMPAIGN_GROUP_ID
                }
            }
          weightedSubsetUnions +=
            ReportingSetKt.weightedSubsetUnion {
              weight = 1
              binaryRepresentation = 1
              primitiveReportingSetBases +=
                ReportingSetKt.primitiveReportingSetBasis {
                  externalReportingSetId = EMPTY_NON_CAMPAIGN_GROUP_ID
                }
            }
        }
      }
    )
  }

  private suspend fun createChildReportingSet(cmmsEventGroupIds: List<String>): String {
    val externalId = "child-${cmmsEventGroupIds.joinToString("-")}"
    reportingSetsService.createReportingSet(
      createReportingSetRequest {
        externalReportingSetId = externalId
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalCampaignGroupId = CAMPAIGN_GROUP_ID
          primitive =
            ReportingSetKt.primitive {
              for (id in cmmsEventGroupIds) {
                eventGroupKeys += eventGroupKey(id)
              }
            }
        }
      }
    )
    return externalId
  }

  private suspend fun linkReportResult() {
    spannerClient.readWriteTransaction().run { txn ->
      txn.insertReportResult(
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        assembly = null,
        reportResultId = REPORT_RESULT_ID,
        externalReportResultId = EXTERNAL_REPORT_RESULT_ID,
        reportStart =
          dateTime {
            year = 2026
            month = 1
            day = 1
            timeZone = timeZone { id = "UTC" }
          },
      )
    }
    spannerClient.readWriteTransaction().run { txn ->
      txn.setBasicReportStateToUnprocessedResultsReady(
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        basicReportId = BASIC_REPORT_ID,
        reportResultId = REPORT_RESULT_ID,
      )
    }
    spannerClient.readWriteTransaction().run { txn ->
      txn.setBasicReportStateToSucceeded(
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        basicReportId = BASIC_REPORT_ID,
      )
    }
  }

  private fun eventGroupKey(
    cmmsEventGroupId: String,
    cmmsDataProviderId: String = CMMS_DATA_PROVIDER_ID,
  ) =
    ReportingSetKt.PrimitiveKt.eventGroupKey {
      this.cmmsDataProviderId = cmmsDataProviderId
      this.cmmsEventGroupId = cmmsEventGroupId
    }

  /** One `ReportingUnitComponentSummary` to seed into the test `BasicReport`. */
  private data class ComponentSpec(
    val cmmsDataProviderId: String = CMMS_DATA_PROVIDER_ID,
    val cmmsEventGroupIds: List<String> = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
    val externalReportingSetId: String = "",
  )

  private fun compositeUniverseComponents(): List<ComponentSpec> =
    listOf(
      ComponentSpec(),
      ComponentSpec(
        cmmsDataProviderId = OTHER_CMMS_DATA_PROVIDER_ID,
        cmmsEventGroupIds = listOf(OTHER_EVENT_GROUP_ID),
      ),
    )

  private suspend fun insertTestBasicReport(
    externalReportingSetId: String = "",
    cmmsEventGroupIds: List<String> = listOf(EVENT_GROUP_ID_1, EVENT_GROUP_ID_2),
  ) =
    insertTestBasicReport(
      listOf(
        ComponentSpec(
          cmmsEventGroupIds = cmmsEventGroupIds,
          externalReportingSetId = externalReportingSetId,
        )
      )
    )

  /** Inserts a `BasicReport` with one `ReportingUnitComponentSummary` per entry in [components]. */
  private suspend fun insertTestBasicReport(components: List<ComponentSpec>) =
    insertTestBasicReport(
      basicReportId = BASIC_REPORT_ID,
      externalBasicReportId = EXTERNAL_BASIC_REPORT_ID,
      externalCampaignGroupId = CAMPAIGN_GROUP_ID,
      components = components,
    )

  private suspend fun insertTestBasicReport(
    basicReportId: Long,
    externalBasicReportId: String,
    externalCampaignGroupId: String,
    components: List<ComponentSpec>,
  ) {
    val basicReport = internalBasicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      this.externalBasicReportId = externalBasicReportId
      this.externalCampaignGroupId = externalCampaignGroupId
      details = basicReportDetails {
        if (components.isNotEmpty() && components.all { it.cmmsDataProviderId.isNotEmpty() }) {
          resultGroupSpecs += resultGroupSpec {
            reportingUnit =
              dataProviderReportingUnit(components.map { it.cmmsDataProviderId }.distinct())
          }
        }
      }
      resultDetails = basicReportResultDetails {
        resultGroups += internalResultGroup {
          title = "title"
          results +=
            InternalResultGroupKt.result {
              metadata =
                InternalResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    InternalResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      for (component in components) {
                        reportingUnitComponentSummary +=
                          InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                            cmmsDataProviderId = component.cmmsDataProviderId
                            externalReportingSetId = component.externalReportingSetId
                            for (id in component.cmmsEventGroupIds) {
                              @Suppress("DEPRECATION") // Legacy BasicReports carry
                              // this field.
                              eventGroupSummaries +=
                                InternalResultGroupKt.MetricMetadataKt
                                  .ReportingUnitComponentSummaryKt
                                  .eventGroupSummary {
                                    cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                    cmmsEventGroupId = id
                                  }
                            }
                          }
                      }
                    }
                }
              metricSet = InternalResultGroupKt.metricSet {}
            }
        }
      }
    }

    spannerClient.readWriteTransaction().run { txn ->
      txn.insertBasicReport(
        basicReportId = basicReportId,
        measurementConsumerId = MEASUREMENT_CONSUMER_ID,
        basicReport = basicReport,
        state = BasicReport.State.SUCCEEDED,
        requestId = null,
      )
    }
  }

  private suspend fun readComponentSummaryReportingSetId(): String =
    readComponentSummaryReportingSetId(EXTERNAL_BASIC_REPORT_ID)

  private suspend fun readComponentSummaryReportingSetId(externalBasicReportId: String): String =
    readComponentSummaryReportingSetIds(externalBasicReportId).single()

  /** The `external_reporting_set_id` of every component summary, in order. */
  private suspend fun readComponentSummaryReportingSetIds(): List<String> =
    readComponentSummaryReportingSetIds(EXTERNAL_BASIC_REPORT_ID)

  private suspend fun readComponentSummaryReportingSetIds(
    externalBasicReportId: String
  ): List<String> =
    readInternalBasicReport(externalBasicReportId)
      .resultDetails
      .resultGroupsList
      .single()
      .resultsList
      .single()
      .metadata
      .reportingUnitSummary
      .reportingUnitComponentSummaryList
      .map { it.externalReportingSetId }

  private suspend fun readInternalBasicReport(): BasicReport =
    readInternalBasicReport(EXTERNAL_BASIC_REPORT_ID)

  private suspend fun readInternalBasicReport(externalBasicReportId: String): BasicReport =
    spannerClient
      .readOnlyTransaction()
      .use { txn ->
        txn.getBasicReportByExternalId(CMMS_MEASUREMENT_CONSUMER_ID, externalBasicReportId)
      }
      .basicReport

  private suspend fun readReportingSet(externalReportingSetId: String): ReportingSet {
    val readContext = postgresClient.singleUse()
    return try {
      ReportingSetReader(readContext)
        .batchGetReportingSets(
          batchGetReportingSetsRequest {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalReportingSetIds += externalReportingSetId
          }
        )
        .single()
        .reportingSet
    } finally {
      readContext.close()
    }
  }

  /** Reads the stored `BasicReport` back through the public read path. */
  private suspend fun readPublicBasicReport(): PublicBasicReport =
    readPublicBasicReport(EXTERNAL_BASIC_REPORT_ID)

  private suspend fun readPublicBasicReport(externalBasicReportId: String): PublicBasicReport =
    readInternalBasicReport(externalBasicReportId)
      .toBasicReport(populateDeprecatedReportingUnitEventGroupSummaries = false)

  private suspend fun readAllReportingSets(): List<ReportingSet> {
    val readContext = postgresClient.singleUse()
    return try {
      ReportingSetReader(readContext)
        .readReportingSets(
          streamReportingSetsRequest {
            filter =
              StreamReportingSetsRequestKt.filter {
                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              }
            limit = Int.MAX_VALUE
          }
        )
        .map { it.reportingSet }
        .toList()
    } finally {
      readContext.close()
    }
  }

  /** All ReportingSets under the Campaign Group, including the Campaign Group itself. */
  private suspend fun readCampaignGroupReportingSets(): List<ReportingSet> {
    val readContext = postgresClient.singleUse()
    return try {
      ReportingSetReader(readContext)
        .readReportingSets(
          streamReportingSetsRequest {
            filter =
              StreamReportingSetsRequestKt.filter {
                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                externalCampaignGroupId = CAMPAIGN_GROUP_ID
              }
            limit = Int.MAX_VALUE
          }
        )
        .map { it.reportingSet }
        .toList()
    } finally {
      readContext.close()
    }
  }

  companion object {
    private const val CMMS_MEASUREMENT_CONSUMER_ID = "mc"
    private const val OTHER_CMMS_MEASUREMENT_CONSUMER_ID = "other-mc"
    private const val CMMS_DATA_PROVIDER_ID = "dp"
    private const val EVENT_GROUP_ID_1 = "eg1"
    private const val EVENT_GROUP_ID_2 = "eg2"
    private const val EVENT_GROUP_ID_3 = "eg3"
    private const val EVENT_GROUP_ID_4 = "eg4"
    private const val EVENT_GROUP_ID_5 = "eg5"
    private const val OTHER_CMMS_DATA_PROVIDER_ID = "dp2"
    private const val OTHER_EVENT_GROUP_ID = "eg3"
    private const val EVENT_GROUP_ID_NOT_IN_UNIVERSE = "event-group-not-in-universe"
    private const val CAMPAIGN_GROUP_ID = "campaign-group"
    private const val INVALID_CAMPAIGN_GROUP_ID = "invalid-campaign-group"
    private const val SECOND_INVALID_CAMPAIGN_GROUP_ID = "invalid-campaign-group-2"
    private const val EVENT_GROUP_DIRECTORY_REPORTING_SET_ID = "event-group-directory"
    private const val EQUIVALENT_CAMPAIGN_GROUP_ID = "equivalent-campaign-group"
    private const val OTHER_NON_CAMPAIGN_GROUP_ID = "other-invalid-campaign-group"
    private const val COMPOSITE_NON_CAMPAIGN_GROUP_ID = "composite-non-campaign-group"
    private const val CUSTOM_COMPONENT_ID = "custom-component"
    private const val CUSTOM_COMPONENT_PRIMITIVE_1_ID = "custom-component-primitive-1"
    private const val CUSTOM_COMPONENT_PRIMITIVE_2_ID = "custom-component-primitive-2"
    private const val AMBIGUOUS_COMPONENT_ID = "ambiguous-component"
    private const val CUSTOM_COMPONENT_FILTER = "person.age_group == 1"
    private const val EMPTY_NON_CAMPAIGN_GROUP_ID = "empty-non-campaign-group"
    private const val EMPTY_COMPOSITE_NON_CAMPAIGN_GROUP_ID = "empty-composite-non-campaign-group"
    private const val MISSING_CAMPAIGN_GROUP_ID = "missing-campaign-group"
    private const val EXTERNAL_BASIC_REPORT_ID = "basic-report"
    private const val EXTERNAL_BASIC_REPORT_ID_2 = "basic-report-2"
    private const val EXTERNAL_BASIC_REPORT_ID_3 = "basic-report-3"
    private const val EXTERNAL_BASIC_REPORT_ID_4 = "basic-report-4"
    private const val MEASUREMENT_CONSUMER_ID = 1L
    private const val BASIC_REPORT_ID = 1L
    private const val BASIC_REPORT_ID_2 = 2L
    private const val BASIC_REPORT_ID_3 = 3L
    private const val BASIC_REPORT_ID_4 = 4L
    private const val REPORT_RESULT_ID = 1L
    private const val EXTERNAL_REPORT_RESULT_ID = 101L

    private var idCounter = 0L

    private val ID_GENERATOR =
      object : IdGenerator {
        override fun generateInternalId() = InternalId(++idCounter)

        override fun generateExternalId() = ExternalId(++idCounter)
      }

    @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    @JvmStatic
    val postgresDatabaseProvider =
      PostgresDatabaseProviderRule(PostgresSchemata.REPORTING_CHANGELOG_PATH)

    @get:ClassRule
    @JvmStatic
    val ruleChain: TestRule = chainRulesSequentially(spannerEmulator, postgresDatabaseProvider)
  }
}
