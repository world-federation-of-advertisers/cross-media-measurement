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
import com.google.protobuf.Descriptors
import com.google.protobuf.timestamp
import com.google.type.date
import com.google.type.interval
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.Description
import org.junit.runners.model.Statement
import org.wfanet.measurement.api.v2alpha.DataProviderKt.dataAvailabilityMapEntry
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelReleasesGrpcKt.ModelReleasesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.PopulationsGrpcKt.PopulationsCoroutineStub
import org.wfanet.measurement.api.v2alpha.copy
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
import org.wfanet.measurement.api.v2alpha.getDataProviderRequest
import org.wfanet.measurement.api.v2alpha.getEventGroupRequest
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.api.v2alpha.modelRelease
import org.wfanet.measurement.api.v2alpha.modelRollout
import org.wfanet.measurement.api.v2alpha.population
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.api.v2alpha.replaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.api.v2alpha.updateEventGroupRequest
import org.wfanet.measurement.common.db.r2dbc.postgres.testing.PostgresDatabaseProviderRule
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.identity.withPrincipalName
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.common.toRange
import org.wfanet.measurement.duchy.deploy.common.postgres.testing.Schemata.DUCHY_CHANGELOG_PATH
import org.wfanet.measurement.edpaggregator.service.v1alpha.ModelLineFixture
import org.wfanet.measurement.edpaggregator.service.v1alpha.VersionedReportEdpaPipeline
import org.wfanet.measurement.edpaggregator.service.v1alpha.VidLabelingPipelineTestHarness
import org.wfanet.measurement.edpaggregator.vidlabeler.labelReportEvents
import org.wfanet.measurement.eventdataprovider.eventfiltration.EventFilters
import org.wfanet.measurement.integration.common.ALL_DUCHY_NAMES
import org.wfanet.measurement.integration.common.IMPRESSION_QUALIFICATION_FILTER_CONFIG
import org.wfanet.measurement.integration.common.reporting.v2.InProcessLifeOfAReportIntegrationTest
import org.wfanet.measurement.integration.deploy.common.postgres.PostgresDuchyDependencyProviderRule
import org.wfanet.measurement.internal.reporting.v2.ReportResultsGrpcKt.ReportResultsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.getBasicReportRequest as internalGetBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.listReportingSetResultsRequest
import org.wfanet.measurement.loadtest.dataprovider.EventQuery
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata.REPORTING_CHANGELOG_PATH
import org.wfanet.measurement.reporting.service.api.v2alpha.BasicReportKey
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.CreateBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.DimensionSpecKt
import org.wfanet.measurement.reporting.v2alpha.EventGroup
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

class GCloudInProcessVersionedBasicReportTest
private constructor(private val reportingServicesRule: InternalReportingServicesProviderRule) :
  InProcessLifeOfAReportIntegrationTest(
    KingdomDataServicesProviderRule(spannerEmulator),
    PostgresDuchyDependencyProviderRule(duchyDatabaseProvider, ALL_DUCHY_NAMES),
    SpannerAccessServicesFactory(spannerEmulator),
    reportingServicesRule,
    hmssEnabled = false,
    trusTeeEnabled = false,
    eventMessageDescriptor = EVENT_DESCRIPTOR,
    simulatorPopulationSpec = buildPopulationSpec(),
    syntheticEventGroupSpecs = listOf(EVENT_GROUP_SPEC),
    eventQueryForModelLine = LABELED_EVENTS_BY_MODEL_LINE::getValue,
  ) {
  constructor() :
    this(
      InternalReportingServicesProviderRule(
        spannerEmulator,
        reportingPostgresDatabaseProvider,
        IMPRESSION_QUALIFICATION_FILTER_CONFIG,
        EVENT_DESCRIPTOR,
      )
    )

  @get:Rule val tempFolder = TemporaryFolder()

  @After
  fun resetLabeledEventFixtures() {
    LABELED_EVENTS_BY_MODEL_LINE.clear()
    QUERIED_MODEL_LINES.clear()
  }

  @Test
  fun `Legacy and Replacement age group reports complete using the same descriptor`() =
    runBlocking {
      val eventGroup = listEventGroups().first()
      val legacyModelLine = createModelLine(LEGACY_VERSION).line
      val replacementModelLine = createModelLine(REPLACEMENT_VERSION).line
      prepareLabeledEvents(eventGroup, legacyModelLine, LEGACY_AGE_FIELD)
      prepareLabeledEvents(eventGroup, replacementModelLine, REPLACEMENT_AGE_FIELD)
      publishDataAvailability(eventGroup, listOf(legacyModelLine, replacementModelLine))

      val baseRequest = buildCreateBasicReportRequest(listOf(eventGroup))
      val legacyReport = createAgeReport(baseRequest, eventGroup, "legacy", LEGACY_AGE_FIELD)
      val replacementReport =
        createAgeReport(baseRequest, eventGroup, "replacement", REPLACEMENT_AGE_FIELD)
      assertThat(legacyReport.effectiveModelLine).isEqualTo(legacyModelLine.name)
      assertThat(replacementReport.effectiveModelLine).isEqualTo(replacementModelLine.name)

      executeBasicReportsReportsJob(legacyReport.name)
      executeBasicReportsReportsJob(replacementReport.name)
      assertThat(listMeasurements().map { it.state }.distinct())
        .containsExactly(Measurement.State.SUCCEEDED)
      assertThat(QUERIED_MODEL_LINES)
        .containsExactly(legacyModelLine.name, replacementModelLine.name)
      executeReportProcessorJob()

      assertAgeGroups(legacyReport, LEGACY_AGE_FIELD, LEGACY_POPULATIONS)
      assertAgeGroups(replacementReport, REPLACEMENT_AGE_FIELD, REPLACEMENT_POPULATIONS)
    }

  @Test
  fun realEdpaFulfillsReportsUsingBothModelLineVersions() = runBlocking {
    inProcessCmmsComponents.stopEdpSimulators()
    val eventGroup = listEventGroups().first()
    val channel = inProcessCmmsComponents.kingdom.publicApiChannel
    val dataProviders =
      DataProvidersCoroutineStub(channel).withPrincipalName(eventGroup.cmmsDataProvider)
    val provider =
      dataProviders.getDataProvider(getDataProviderRequest { name = eventGroup.cmmsDataProvider })
    val displayName =
      checkNotNull(
        inProcessCmmsComponents.getDataProviderDisplayNameFromDataProviderName(provider.name)
      )
    val eventGroups = EventGroupsCoroutineStub(channel).withPrincipalName(provider.name)
    val kingdomEventGroup =
      eventGroups.getEventGroup(getEventGroupRequest { name = eventGroup.cmmsEventGroup })
    eventGroups.updateEventGroup(
      updateEventGroupRequest {
        this.eventGroup =
          kingdomEventGroup.copy {
            entityKey =
              EventGroupKt.entityKey {
                entityType = VersionedReportEdpaPipeline.ENTITY_TYPE
                entityId = VersionedReportEdpaPipeline.ENTITY_ID
              }
          }
      }
    )

    val legacyPopulation = buildPopulationSpec(LEGACY_VERSION, EDPA_COHORTS)
    val replacementPopulation = buildPopulationSpec(REPLACEMENT_VERSION, EDPA_COHORTS)
    val legacy = createModelLine(LEGACY_VERSION, legacyPopulation, REPORT_DATE)
    val replacement = createModelLine(REPLACEMENT_VERSION, replacementPopulation, REPORT_DATE)
    val fixtures =
      listOf(legacy to legacyPopulation, replacement to replacementPopulation).map { (model, spec)
        ->
        ModelLineFixture(
          name = model.line.name,
          release = model.release,
          memoized = true,
          activeStart = model.line.activeStartTime.toInstant(),
          populationSpec = spec,
        )
      }
    val modelLines =
      ModelLinesCoroutineStub(channel)
        .withPrincipalName(inProcessCmmsComponents.modelProviderResourceName)
    VersionedReportEdpaPipeline(
        provider,
        displayName,
        EVENT_DESCRIPTOR,
        REPORT_DATE,
        fixtures,
        modelLines::getModelLine,
        { dataProviders.replaceDataAvailabilityIntervals(it) },
      )
      .run {
        ingestImpressions()
        val published =
          dataProviders.getDataProvider(getDataProviderRequest { name = provider.name })
        val availabilityByModelLine =
          published.dataAvailabilityIntervalsList.associate { it.key to it.value }
        assertThat(availabilityByModelLine.keys)
          .containsExactly(legacy.line.name, replacement.line.name)
        for (interval in availabilityByModelLine.values) {
          assertThat(interval.startTime.toInstant())
            .isEqualTo(REPORT_DATE.atStartOfDay(ZoneOffset.UTC).toInstant())
          assertThat(interval.endTime.toInstant())
            .isEqualTo(REPORT_DATE.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant())
        }

        val request = buildCreateBasicReportRequest(listOf(eventGroup))
        val legacyReport = createAgeReport(request, eventGroup, "edpa-legacy", LEGACY_AGE_FIELD)
        val replacementReport =
          createAgeReport(request, eventGroup, "edpa-replacement", REPLACEMENT_AGE_FIELD)
        assertThat(legacyReport.effectiveModelLine).isEqualTo(legacy.line.name)
        assertThat(replacementReport.effectiveModelLine).isEqualTo(replacement.line.name)

        fulfillReports(
          channel,
          mapOf(
            legacy.line.name to "$LEGACY_AGE_FIELD == ${AgeGroup.YEARS_18_TO_34.number}",
            replacement.line.name to
              "$REPLACEMENT_AGE_FIELD == ${AgeGroupV2.AGE_GROUP_V2_21_TO_34.number}",
          ),
        )
        withTimeout(60_000) {
          executeBasicReportsReportsJob(legacyReport.name)
          executeBasicReportsReportsJob(replacementReport.name)
        }
        assertThat(listMeasurements().map { it.state }.distinct())
          .containsExactly(Measurement.State.SUCCEEDED)
        executeReportProcessorJob()
        assertAgeGroups(
          legacyReport,
          LEGACY_AGE_FIELD,
          mapOf(AgeGroup.YEARS_18_TO_34.name to 700L, AgeGroup.YEARS_35_TO_54.name to 100L),
        )
        assertAgeGroups(
          replacementReport,
          REPLACEMENT_AGE_FIELD,
          mapOf(
            AgeGroupV2.AGE_GROUP_V2_18_TO_20.name to 100L,
            AgeGroupV2.AGE_GROUP_V2_21_TO_34.name to 600L,
            AgeGroupV2.AGE_GROUP_V2_35_TO_54.name to 100L,
          ),
        )
      }
  }

  @Test
  fun olderDescriptorResultsArePostProcessedAfterDescriptorUpgrade() = runBlocking {
    val oldDescriptor = legacyDescriptor()
    val eventGroup = listEventGroups().first()
    val modelLine = createModelLine(LEGACY_VERSION).line
    prepareLabeledEvents(eventGroup, modelLine, LEGACY_AGE_FIELD)
    publishDataAvailability(eventGroup, listOf(modelLine))
    val report =
      createAgeReport(
        buildCreateBasicReportRequest(listOf(eventGroup)),
        eventGroup,
        "legacy-before-descriptor-upgrade",
        LEGACY_AGE_FIELD,
      )
    assertThat(report.effectiveModelLine).isEqualTo(modelLine.name)
    val reportKey = checkNotNull(BasicReportKey.fromName(report.name))
    val getReport = internalGetBasicReportRequest {
      cmmsMeasurementConsumerId = reportKey.cmmsMeasurementConsumerId
      externalBasicReportId = reportKey.basicReportId
    }
    val (listResults, storedRows) =
      withReportResultsDescriptor(oldDescriptor) { oldClient ->
        withTimeout(60_000) { executeBasicReportsReportsJob(report.name, oldClient, oldDescriptor) }
        val originalReport = reportingServer.internalBasicReportsClient.getBasicReport(getReport)
        assertThat(originalReport.externalReportResultId).isNotEqualTo(0L)
        val listResults = listReportingSetResultsRequest {
          cmmsMeasurementConsumerId = reportKey.cmmsMeasurementConsumerId
          externalReportResultId = originalReport.externalReportResultId
        }
        val rows = oldClient.listReportingSetResults(listResults).reportingSetResultsList
        assertThat(rows).isNotEmpty()
        assertThat(rows.flatMap { it.dimension.grouping.valueByPathMap.keys }.toSet())
          .containsExactly(LEGACY_AGE_FIELD)
        listResults to rows
      }

    // The old service is stopped. The new service and post-processor must use the original rows.
    val upgradedResults =
      reportingServer.internalReportResultsClient.listReportingSetResults(listResults)
    assertThat(upgradedResults.reportingSetResultsList).containsExactlyElementsIn(storedRows)
    executeReportProcessorJob()
    assertAgeGroups(report, LEGACY_AGE_FIELD, LEGACY_POPULATIONS)
    val upgradedReport = reportingServer.internalBasicReportsClient.getBasicReport(getReport)
    assertThat(upgradedReport.externalReportResultId).isEqualTo(listResults.externalReportResultId)
  }

  private fun <T : Any> withReportResultsDescriptor(
    descriptor: Descriptors.Descriptor,
    block: suspend (ReportResultsCoroutineStub) -> T,
  ): T {
    val server = GrpcTestServerRule {
      addService(
        reportingServicesRule.createReportResultsService(
          IMPRESSION_QUALIFICATION_FILTER_CONFIG,
          descriptor,
        )
      )
    }
    var result: T? = null
    server
      .apply(
        object : Statement() {
          override fun evaluate() {
            result = runBlocking { block(ReportResultsCoroutineStub(server.channel)) }
          }
        },
        Description.createTestDescription(javaClass, "legacy report-results writer"),
      )
      .evaluate()
    return checkNotNull(result)
  }

  private suspend fun prepareLabeledEvents(
    eventGroup: EventGroup,
    line: ModelLine,
    ageField: String,
  ) {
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

  private suspend fun publishDataAvailability(eventGroup: EventGroup, lines: List<ModelLine>) {
    DataProvidersCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
      .withPrincipalName(eventGroup.cmmsDataProvider)
      .replaceDataAvailabilityIntervals(
        replaceDataAvailabilityIntervalsRequest {
          name = eventGroup.cmmsDataProvider
          for (line in lines) {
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
  }

  private suspend fun createAgeReport(
    baseRequest: CreateBasicReportRequest,
    eventGroup: EventGroup,
    reportId: String,
    ageField: String,
  ): BasicReport =
    publicBasicReportsClient
      .withCallCredentials(credentials)
      .createBasicReport(
        baseRequest.copy {
          basicReportId = reportId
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

  private suspend fun assertAgeGroups(
    report: BasicReport,
    field: String,
    expectedPopulations: Map<String, Long>,
  ) {
    val completed =
      publicBasicReportsClient
        .withCallCredentials(credentials)
        .getBasicReport(getBasicReportRequest { name = report.name })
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

  private data class CreatedModelLine(val line: ModelLine, val release: String)

  private suspend fun createModelLine(
    version: Int,
    spec: PopulationSpec = populationSpecForVersion(version),
    rolloutDate: LocalDate = LocalDate.of(2021, 1, 2),
  ): CreatedModelLine {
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
              activeStartTime =
                rolloutDate.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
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
            population = population { populationSpec = spec }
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
              year = rolloutDate.year
              month = rolloutDate.monthValue
              day = rolloutDate.dayOfMonth
            }
            modelRelease = release.name
          }
        }
      )
    return CreatedModelLine(line, release.name)
  }

  companion object {
    private const val LEGACY_VERSION = 2
    private const val REPLACEMENT_VERSION = 5
    private val REPORT_DATE = LocalDate.of(2021, 3, 15)
    private val EVENT_DESCRIPTOR = VersionedReportEvent.getDescriptor()

    private const val LEGACY_AGE_FIELD = "common.age_group"
    private const val REPLACEMENT_AGE_FIELD = "common.age_group_v2"
    private val LEGACY_POPULATIONS = mapOf("YEARS_18_TO_34" to 8000L, "YEARS_35_TO_54" to 7000L)
    private val REPLACEMENT_POPULATIONS =
      mapOf(
        "AGE_GROUP_V2_18_TO_20" to 3000L,
        "AGE_GROUP_V2_21_TO_34" to 5000L,
        "AGE_GROUP_V2_35_TO_54" to 7000L,
      )

    /** Reconstructs the descriptor from before v5 introduced the replacement age field. */
    private fun legacyDescriptor(): Descriptors.Descriptor {
      val original = EVENT_DESCRIPTOR.file
      val file = original.toProto().toBuilder()
      val common = file.messageTypeBuilderList.single { it.name == "VersionedReportCommon" }
      common.removeField(common.fieldList.indexOfFirst { it.name == "age_group_v2" })
      val legacy = common.fieldBuilderList.single { it.name == "age_group" }
      val fieldAnnotation = legacy.options.getExtension(EventAnnotationsProto.templateField)
      legacy.optionsBuilder.setExtension(
        EventAnnotationsProto.templateField,
        fieldAnnotation.toBuilder().clearVersionRemoved().build(),
      )
      val event = file.messageTypeBuilderList.single { it.name == EVENT_DESCRIPTOR.name }
      val eventAnnotation = event.options.getExtension(EventAnnotationsProto.event)
      event.optionsBuilder.setExtension(
        EventAnnotationsProto.event,
        eventAnnotation.toBuilder().setCurrentVersion(4).build(),
      )
      return checkNotNull(
        Descriptors.FileDescriptor.buildFrom(file.build(), original.dependencies.toTypedArray())
          .findMessageTypeByName(EVENT_DESCRIPTOR.name)
      )
    }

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

    private fun buildPopulationSpec(
      version: Int? = null,
      cohorts: List<Cohort> = COHORTS,
    ): PopulationSpec = populationSpec {
      for (cohort in cohorts) {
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

    // The native reference model uses 10,000–10,599. Add VIDs for the other report buckets
    // to give them positive populations, while keeping their impression counts zero.
    private val EDPA_COHORTS =
      listOf(
        Cohort(10_000L..10_599L, AgeGroup.YEARS_18_TO_34, AgeGroupV2.AGE_GROUP_V2_21_TO_34),
        Cohort(10_600L..10_699L, AgeGroup.YEARS_18_TO_34, AgeGroupV2.AGE_GROUP_V2_18_TO_20),
        Cohort(10_700L..10_799L, AgeGroup.YEARS_35_TO_54, AgeGroupV2.AGE_GROUP_V2_35_TO_54),
      )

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

    @get:ClassRule @JvmStatic val spannerEmulator = VidLabelingPipelineTestHarness.spannerEmulator

    @get:ClassRule
    @JvmStatic
    val reportingPostgresDatabaseProvider = PostgresDatabaseProviderRule(REPORTING_CHANGELOG_PATH)

    @get:ClassRule
    @JvmStatic
    val duchyDatabaseProvider = PostgresDatabaseProviderRule(DUCHY_CHANGELOG_PATH)
  }
}
