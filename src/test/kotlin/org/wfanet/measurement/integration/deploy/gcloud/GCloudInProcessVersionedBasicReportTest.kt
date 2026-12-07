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

package org.wfanet.measurement.integration.deploy.gcloud

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.timestamp
import com.google.type.date
import com.google.type.interval
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.api.v2alpha.DataProviderKt.dataAvailabilityMapEntry
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelReleasesGrpcKt.ModelReleasesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.PopulationsGrpcKt.PopulationsCoroutineStub
import org.wfanet.measurement.api.v2alpha.createModelLineRequest
import org.wfanet.measurement.api.v2alpha.createModelReleaseRequest
import org.wfanet.measurement.api.v2alpha.createModelRolloutRequest
import org.wfanet.measurement.api.v2alpha.createPopulationRequest
import org.wfanet.measurement.api.v2alpha.event_group_metadata.testing.SyntheticEventGroupSpecKt
import org.wfanet.measurement.api.v2alpha.event_group_metadata.testing.fieldValue
import org.wfanet.measurement.api.v2alpha.event_group_metadata.testing.syntheticEventGroupSpec
import org.wfanet.measurement.api.v2alpha.event_group_metadata.testing.vidRange
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.VersionedReportCommon.AgeGroup
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.VersionedReportCommon.AgeGroupV2
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.VersionedReportEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.versionedReportCommon
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.api.v2alpha.modelRelease
import org.wfanet.measurement.api.v2alpha.modelRollout
import org.wfanet.measurement.api.v2alpha.population
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.api.v2alpha.replaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.common.db.r2dbc.postgres.testing.PostgresDatabaseProviderRule
import org.wfanet.measurement.common.identity.withPrincipalName
import org.wfanet.measurement.common.toRange
import org.wfanet.measurement.duchy.deploy.common.postgres.testing.Schemata.DUCHY_CHANGELOG_PATH
import org.wfanet.measurement.edpaggregator.vidlabeler.labelReportEvents
import org.wfanet.measurement.eventdataprovider.eventfiltration.EventFilters
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.integration.common.ALL_DUCHY_NAMES
import org.wfanet.measurement.integration.common.IMPRESSION_QUALIFICATION_FILTER_CONFIG
import org.wfanet.measurement.integration.common.reporting.v2.InProcessLifeOfAReportIntegrationTest
import org.wfanet.measurement.integration.deploy.common.postgres.PostgresDuchyDependencyProviderRule
import org.wfanet.measurement.loadtest.dataprovider.EventQuery
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata.REPORTING_CHANGELOG_PATH
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.DimensionSpecKt
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

class GCloudInProcessVersionedBasicReportTest :
  InProcessLifeOfAReportIntegrationTest(
    KingdomDataServicesProviderRule(spannerEmulator),
    PostgresDuchyDependencyProviderRule(duchyDatabaseProvider, ALL_DUCHY_NAMES),
    SpannerAccessServicesFactory(spannerEmulator),
    InternalReportingServicesProviderRule(
      spannerEmulator,
      reportingPostgresDatabaseProvider,
      IMPRESSION_QUALIFICATION_FILTER_CONFIG,
      EVENT_DESCRIPTOR,
    ),
    hmssEnabled = false,
    trusTeeEnabled = false,
    eventMessageDescriptor = EVENT_DESCRIPTOR,
    simulatorPopulationSpec = buildPopulationSpec(),
    syntheticEventGroupSpecs = listOf(EVENT_GROUP_SPEC),
    eventQueryForModelLine = LABELED_EVENTS_BY_MODEL_LINE::getValue,
  ) {
  @get:Rule val tempFolder = TemporaryFolder()

  @Test
  fun `Legacy and Replacement age group reports complete using the same descriptor`() =
    runBlocking {
      val eventGroup = listEventGroups().first()
      val legacyModelLine = createModelLine(LEGACY_VERSION)
      val replacementModelLine = createModelLine(REPLACEMENT_VERSION)
      for ((line, ageField) in
        listOf(
          legacyModelLine to "common.age_group",
          replacementModelLine to "common.age_group_v2",
        )) {
        val vids = COHORTS.flatMap { it.vids }
        val events =
          labelReportEvents(
            line,
            eventGroup.cmmsDataProvider,
            populationSpecForVersion(line.eventTemplateVersion),
            tempFolder.newFolder(),
            vids,
            ageField,
          )
        LABELED_EVENTS_BY_MODEL_LINE[line.name] =
          labeledEventQuery(line.name, eventGroup.cmmsDataProvider, events, vids)
      }
      val channel = inProcessCmmsComponents.kingdom.publicApiChannel
      DataProvidersCoroutineStub(channel)
        .withPrincipalName(eventGroup.cmmsDataProvider)
        .replaceDataAvailabilityIntervals(
          replaceDataAvailabilityIntervalsRequest {
            name = eventGroup.cmmsDataProvider
            for (line in listOf(legacyModelLine, replacementModelLine)) {
              dataAvailabilityIntervals += dataAvailabilityMapEntry {
                key = line.name
                value = interval {
                  startTime = timestamp { seconds = 1615766400 } // March 15, 2021 UTC
                  endTime = timestamp { seconds = 1615852800 }
                }
              }
            }
          }
        )

      val baseRequest = buildCreateBasicReportRequest(listOf(eventGroup))
      val basicReports = publicBasicReportsClient.withCallCredentials(credentials)

      suspend fun createReport(id: String, ageField: String): BasicReport =
        basicReports.createBasicReport(
          baseRequest.copy {
            basicReportId = id
            basicReport =
              basicReport.copy {
                clearModelLine()
                resultGroupSpecs += resultGroupSpec {
                  title = "Age groups"
                  reportingUnit = reportingUnit { components += eventGroup.cmmsDataProvider }
                  metricFrequency = metricFrequencySpec { total = true }
                  dimensionSpec = dimensionSpec {
                    grouping = DimensionSpecKt.grouping { eventTemplateFields += ageField }
                  }
                  resultGroupMetricSpec = resultGroupMetricSpec {
                    populationSize = true
                    reportingUnit =
                      ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                        cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                      }
                  }
                }
              }
          }
        )

      val legacyReport = createReport("legacy", "common.age_group")
      val replacementReport = createReport("replacement", "common.age_group_v2")
      assertThat(legacyReport.effectiveModelLine).isEqualTo(legacyModelLine.name)
      assertThat(replacementReport.effectiveModelLine).isEqualTo(replacementModelLine.name)

      executeBasicReportsReportsJob(legacyReport.name)
      executeBasicReportsReportsJob(replacementReport.name)
      assertThat(listMeasurements().map { it.state }.distinct())
        .containsExactly(Measurement.State.SUCCEEDED)
      assertThat(QUERIED_MODEL_LINES)
        .containsExactly(legacyModelLine.name, replacementModelLine.name)
      executeReportProcessorJob()

      suspend fun assertAgeGroups(
        report: BasicReport,
        field: String,
        expectedPopulations: Map<String, Long>,
      ) {
        val completed = basicReports.getBasicReport(getBasicReportRequest { name = report.name })
        assertThat(completed.state).isEqualTo(BasicReport.State.SUCCEEDED)
        val populations =
          completed.resultGroupsList.flatMap { group ->
            group.resultsList.map { result ->
              val age = result.metadata.dimensionSpecSummary.groupingsList.single()
              assertThat(age.path).isEqualTo(field)
              age.value.enumValue to result.metricSet.populationSize
            }
          }
        assertThat(populations).containsExactlyElementsIn(expectedPopulations.toList())
      }

      assertAgeGroups(
        legacyReport,
        "common.age_group",
        mapOf("YEARS_18_TO_34" to 8000L, "YEARS_35_TO_54" to 7000L),
      )
      assertAgeGroups(
        replacementReport,
        "common.age_group_v2",
        mapOf(
          "AGE_GROUP_V2_18_TO_20" to 3000L,
          "AGE_GROUP_V2_21_TO_34" to 5000L,
          "AGE_GROUP_V2_35_TO_54" to 7000L,
        ),
      )
    }

  private fun labeledEventQuery(
    modelLine: String,
    dataProvider: String,
    events: List<LabeledEvent<VersionedReportEvent>>,
    vids: List<Long>,
  ): EventQuery<VersionedReportEvent> =
    object : EventQuery<VersionedReportEvent> {
      override fun getLabeledEvents(
        eventGroupSpec: EventQuery.EventGroupSpec
      ): Sequence<LabeledEvent<VersionedReportEvent>> {
        check(
          EventGroupKey.fromName(eventGroupSpec.eventGroup.name)?.parentKey?.toName() ==
            dataProvider
        )
        val timeRange = eventGroupSpec.spec.collectionInterval.toRange()
        val program = EventQuery.compileProgram(eventGroupSpec.spec.filter, EVENT_DESCRIPTOR)
        val matching =
          events.filter { it.timestamp in timeRange && EventFilters.matches(it.message, program) }
        check(matching.isNotEmpty()) { "No labeled events matched requisition for $modelLine" }
        QUERIED_MODEL_LINES.add(modelLine)
        return matching.asSequence()
      }

      override fun getUserVirtualIdUniverse(): Sequence<Long> = vids.asSequence()
    }

  private suspend fun createModelLine(version: Int): ModelLine {
    val channel = inProcessCmmsComponents.kingdom.publicApiChannel
    val modelProvider = inProcessCmmsComponents.modelProviderResourceName
    val modelSuite =
      checkNotNull(ModelLineKey.fromName(inProcessCmmsComponents.modelLineResourceName))
        .parentKey
        .toName()
    val line =
      ModelLinesCoroutineStub(channel)
        .withPrincipalName(modelProvider)
        .createModelLine(
          createModelLineRequest {
            parent = modelSuite
            modelLine = modelLine {
              type = ModelLine.Type.PROD
              eventTemplateVersion = version
              activeStartTime = timestamp { seconds = 1609459200L + version }
            }
          }
        )

    val pdp = inProcessCmmsComponents.getPopulationData().populationDataProviderName
    val modelPopulation =
      PopulationsCoroutineStub(channel)
        .withPrincipalName(pdp)
        .createPopulation(
          createPopulationRequest {
            parent = pdp
            population = population { populationSpec = populationSpecForVersion(version) }
          }
        )
    val release =
      ModelReleasesCoroutineStub(channel)
        .withPrincipalName(modelProvider)
        .createModelRelease(
          createModelReleaseRequest {
            parent = modelSuite
            modelRelease = modelRelease { population = modelPopulation.name }
          }
        )
    ModelRolloutsCoroutineStub(channel)
      .withPrincipalName(modelProvider)
      .createModelRollout(
        createModelRolloutRequest {
          parent = line.name
          modelRollout = modelRollout {
            instantRolloutDate = date {
              year = 2021
              month = 1
              day = 2
            }
            modelRelease = release.name
          }
        }
      )
    return line
  }

  companion object {
    private const val LEGACY_VERSION = 2
    private const val REPLACEMENT_VERSION = 5
    private val EVENT_DESCRIPTOR = VersionedReportEvent.getDescriptor()

    private data class Cohort(
      val vids: LongRange,
      val legacy: AgeGroup,
      val replacement: AgeGroupV2,
    )

    private val COHORTS =
      listOf(
        Cohort(1L..3000L, AgeGroup.YEARS_18_TO_34, AgeGroupV2.AGE_GROUP_V2_18_TO_20),
        Cohort(3001L..8000L, AgeGroup.YEARS_18_TO_34, AgeGroupV2.AGE_GROUP_V2_21_TO_34),
        Cohort(8001L..15000L, AgeGroup.YEARS_35_TO_54, AgeGroupV2.AGE_GROUP_V2_35_TO_54),
      )

    private val QUERIED_MODEL_LINES = ConcurrentHashMap.newKeySet<String>()
    private val LABELED_EVENTS_BY_MODEL_LINE =
      ConcurrentHashMap<String, EventQuery<VersionedReportEvent>>()

    private fun populationSpecForVersion(version: Int): PopulationSpec =
      buildPopulationSpec(version)

    private fun buildPopulationSpec(version: Int? = null): PopulationSpec = populationSpec {
      for (cohort in COHORTS) {
        subpopulations +=
          PopulationSpecKt.subPopulation {
            vidRanges +=
              PopulationSpecKt.vidRange {
                startVid = cohort.vids.first
                endVidInclusive = cohort.vids.last
              }
            attributes +=
              ProtoAny.pack(
                versionedReportCommon {
                  if (version == LEGACY_VERSION) ageGroup = cohort.legacy
                  if (version == REPLACEMENT_VERSION) ageGroupV2 = cohort.replacement
                }
              )
          }
      }
    }

    private val EVENT_GROUP_SPEC = syntheticEventGroupSpec {
      dateSpecs +=
        SyntheticEventGroupSpecKt.dateSpec {
          dateRange =
            SyntheticEventGroupSpecKt.DateSpecKt.dateRange {
              start = date {
                year = 2021
                month = 3
                day = 15
              }
              endExclusive = date {
                year = 2021
                month = 3
                day = 16
              }
            }
          frequencySpecs +=
            SyntheticEventGroupSpecKt.frequencySpec {
              frequency = 1
              for (cohort in COHORTS) {
                vidRangeSpecs +=
                  SyntheticEventGroupSpecKt.FrequencySpecKt.vidRangeSpec {
                    vidRange = vidRange {
                      start = cohort.vids.first
                      endExclusive = cohort.vids.last + 1
                    }
                    nonPopulationFieldValues["display.viewable_fraction"] = fieldValue {
                      floatValue = 1.0f
                    }
                  }
              }
            }
        }
    }

    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    @get:ClassRule
    @JvmStatic
    val reportingPostgresDatabaseProvider = PostgresDatabaseProviderRule(REPORTING_CHANGELOG_PATH)

    @get:ClassRule
    @JvmStatic
    val duchyDatabaseProvider = PostgresDatabaseProviderRule(DUCHY_CHANGELOG_PATH)
  }
}
