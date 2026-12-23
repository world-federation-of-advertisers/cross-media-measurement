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

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.crypto.tink.InsecureSecretKeyAccess
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.TinkProtoKeysetFormat
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.TypeRegistry
import com.google.protobuf.util.JsonFormat
import com.google.type.interval
import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusException
import java.nio.file.Path
import java.nio.file.Paths
import java.security.KeyPair
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeout
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.tls.HandshakeCertificates
import okhttp3.tls.HeldCertificate
import okhttp3.tls.decodeCertificatePem
import org.measurement.integration.k8s.testing.EdpaReportingIntegrationTestConfig
import org.measurement.integration.k8s.testing.ImpressionTestDataConfig
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.ListMeasurementsRequestKt
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.api.v2alpha.batchGetMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.copy
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.display
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.testEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.video
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.listMeasurementsRequest
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.api.grpc.batchResourcesWithAdaptiveBatchSize
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.readPrivateKey
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.testing.OpenIdProvider
import org.wfanet.measurement.common.grpc.withDefaultDeadline
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.access.OpenIdProvidersConfig
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySyncLeaseRunner
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcDataAvailabilitySyncLeaseClient
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataView
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.integration.common.HighOverlapDataset
import org.wfanet.measurement.integration.common.ImpressionTestDataConfigs
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.loadtest.edpaggregator.testing.ImpressionsWriter
import org.wfanet.measurement.loadtest.reporting.ReportingUserSimulator
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.DimensionSpecKt
import org.wfanet.measurement.reporting.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub as ReportingEventGroupsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ReportingSetsGrpcKt.ReportingSetsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ResultGroup
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.getReportingSetRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

/** Seeds encrypted campaign-day impressions and verifies a completed cloud BasicReport. */
class EntityKeyReportTest(
  private val scenario: EntityKeyReportTestScenario,
  private val includeFrequencyBreakdowns: Boolean = false,
  private val expectedProtocol: ProtocolCase? = null,
) {
  private val channels = mutableListOf<ManagedChannel>()
  private val metadataTarget = environment("EDPA_PUBLIC_API_TARGET")
  private val storage: Storage =
    StorageOptions.newBuilder().setProjectId(environment("GOOGLE_CLOUD_PROJECT")).build().service
  private val modelLineId = checkNotNull(ModelLineKey.fromName(CONFIG.modelLine)).modelLineId
  private val fixtures =
    scenario.dataProviders.mapIndexed { index, provider -> ProviderFixture(index, provider) }
  private val populationSpec: PopulationSpec = run {
    val config =
      parseTextProto(
        ImpressionTestDataConfigs.resolveSpecPath(HighOverlapDataset.CONFIG_RESOURCE_PATH),
        ImpressionTestDataConfig.getDefaultInstance(),
      )
    parseTextProto(
      ImpressionTestDataConfigs.resolveSpecPath(config.populationSpecResourcePath),
      PopulationSpec.getDefaultInstance(),
      TypeRegistry.newBuilder().add(Common.getDescriptor()).build(),
    )
  }
  private val eventByVidRange =
    populationSpec.subpopulationsList
      .flatMap { subpopulation ->
        val attributes =
          subpopulation.attributesList
            .single { it.`is`(Common::class.java) }
            .unpack(Common::class.java)
        val event = testEvent {
          if (scenario.dataProviders.size == 3) {
            common = attributes.toBuilder().setMediaType(MediaType.DISPLAY).build()
            display = display { viewableFraction = 1.0f }
          } else {
            common = attributes.toBuilder().setMediaType(MediaType.VIDEO).build()
            video = video {
              completedFraction = 1.0f
              viewableFraction = 1.0f
            }
          }
        }
        subpopulation.vidRangesList.map { it to event }
      }
      .toMap()
  // Reuse event values rather than allocating one protobuf per impression.
  private val nonMrcEventByVidRange =
    eventByVidRange.mapValues { (_, event) ->
      event.copy { display = display { viewableFraction = 0.0f } }
    }
  private val multiEdpChecks =
    if (scenario.dataProviders.size == 3) {
      MultiEdpEntityKeyReportChecks(
        scenario,
        eventByVidRange.values
          .map { it.common.gender.name + "/" + it.common.ageGroup.name }
          .toSet(),
        includeFrequencyBreakdowns,
        uncorrected = expectedProtocol == ProtocolCase.TRUS_TEE_V2,
        useTrusTeeUniqueReachBounds = expectedProtocol == ProtocolCase.TRUS_TEE,
      )
    } else null
  private val vidRanges = eventByVidRange.keys.toList()
  private val populationSize = vidRanges.sumOf { it.endVidInclusive - it.startVid + 1 }

  suspend fun seed() {
    try {
      withTimeout(150.minutes) { prepareFixture(allowWrites = true) }
    } finally {
      channels.forEach { it.shutdown() }
    }
  }

  suspend fun run() {
    try {
      withTimeout(150.minutes) {
        val fixtureMode = System.getenv("ENTITY_KEY_REPORT_FIXTURE_MODE") ?: "seed"
        require(fixtureMode in setOf("seed", "verify")) {
          "ENTITY_KEY_REPORT_FIXTURE_MODE must be seed or verify"
        }
        prepareFixture(allowWrites = fixtureMode == "seed")
        if (expectedProtocol == null) {
          runReport()
        } else {
          val clients =
            scenario.dataProviders.associate { provider ->
              provider.name to
                DataProvidersCoroutineStub(
                  channel(
                      CONFIG.kingdomPublicApiTarget,
                      "${provider.certificatePrefix}_tls",
                      "kingdom_root",
                    )
                    .withDefaultDeadline(20, TimeUnit.SECONDS)
                )
            }
          ReportProtocolTestContext(clients).run(expectedProtocol) { runReport() }
        }
      }
    } finally {
      channels.forEach { it.shutdown() }
    }
  }

  private suspend fun prepareFixture(allowWrites: Boolean) {
    val metadataChannel = channel(metadataTarget, "data_availability_tls", "edp_aggregator_root")
    val metadata = ImpressionMetadataServiceCoroutineStub(metadataChannel)
    val leases =
      DataAvailabilitySyncLeaseServiceCoroutineStub(
        metadataChannel.withDefaultDeadline(20, TimeUnit.SECONDS)
      )
    // Load every provider's credentials before any seeding so missing or invalid test
    // runfiles fail immediately, rather than after writing another provider's fixture.
    val eventGroupsByFixture =
      fixtures.associateWith { fixture ->
        EventGroupsCoroutineStub(
          channel(
            CONFIG.kingdomPublicApiTarget,
            "${fixture.provider.certificatePrefix}_tls",
            "kingdom_root",
          )
        )
      }
    for (fixture in fixtures) {
      fixture.ensureEventGroups(eventGroupsByFixture.getValue(fixture), allowWrites)
      fixture.seedImpressions(metadata, leases, allowWrites)
      assertThat(fixture.adKeys.toSet()).hasSize(scenario.adsPerProvider)
      fixture.verifyMetadata(metadata, fixture.adKeys)
    }
  }

  private suspend fun runReport() {
    val referenceIds = fixtures.flatMap { it.adKeys.map { key -> referenceId(key) } }.toSet()
    assertThat(referenceIds).hasSize(scenario.totalAds)
    val dataProviders = scenario.dataProviders.map { it.name }

    var selectedEventGroups: Map<String, Set<String>> = emptyMap()
    var selectedReportingEventGroups: Map<String, Set<String>> = emptyMap()
    val report =
      reportingHarness().createBasicReportOverEventGroups(
        runId = UUID.randomUUID().toString(),
        reportTitle =
          "${scenario.totalAds} ads across ${scenario.totalFiles} campaign files over 90 days",
        campaignGroupDisplayName = "Entity key report test",
        eventGroupReferenceIds = referenceIds,
        eventGroupEntityTypes = setOf(AD_TYPE),
        reportStart = reportStart,
        reportEnd = reportEnd,
        createTimeoutOverride = Duration.ofSeconds(75),
        // Keep default embedded-summary coverage for the single-provider report. Weekly
        // three-provider rows repeat 1,500 summaries, so use the existing compact view there.
        excludeDeprecatedEventGroupSummaries = scenario.dataProviders.size > 1,
        qualificationFilters =
          multiEdpChecks?.qualificationFilters
            ?: listOf(
              reportingImpressionQualificationFilter {
                impressionQualificationFilter = "impressionQualificationFilters/ami"
              }
            ),
      ) { groups ->
        assertThat(groups.map { it.eventGroupReferenceId }.toSet())
          .containsExactlyElementsIn(referenceIds)
        assertThat(groups.map { it.cmmsDataProvider }.toSet())
          .containsExactlyElementsIn(dataProviders)
        assertThat(groups.map { it.cmmsEventGroup }.toSet()).hasSize(scenario.totalAds)
        selectedEventGroups =
          groups
            .groupBy { it.cmmsDataProvider }
            .mapValues { (_, values) -> values.map { it.cmmsEventGroup }.toSet() }
        selectedReportingEventGroups =
          groups
            .groupBy { it.cmmsDataProvider }
            .mapValues { (_, values) -> values.map { it.name }.toSet() }
        for (fixture in fixtures) {
          val selected = groups.filter { it.cmmsDataProvider == fixture.provider.name }
          assertThat(selected.map { it.eventGroupReferenceId }.toSet())
            .containsExactlyElementsIn(fixture.adKeys.map { referenceId(it) })
          assertThat(selectedEventGroups.getValue(fixture.provider.name))
            .hasSize(scenario.adsPerProvider)
        }
        multiEdpChecks?.resultGroupSpecs
          ?: listOf(
            resultGroupSpec {
              title = resultGroupTitle
              reportingUnit = reportingUnit { components += scenario.dataProviders.map { it.name } }
              metricFrequency = metricFrequencySpec { total = true }
              dimensionSpec = dimensionSpec {}
              resultGroupMetricSpec = resultGroupMetricSpec {
                reportingUnit =
                  ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                    cumulative =
                      ResultGroupMetricSpecKt.basicMetricSetSpec {
                        reach = true
                        kPlusReach = MAX_FREQUENCY
                        impressions = true
                        averageFrequency = true
                      }
                  }
              }
            },
            demographicResultGroup(DEMOGRAPHIC_REACH_TITLE, reachOnly = true),
            demographicResultGroup(DEMOGRAPHIC_FREQUENCY_TITLE, reachOnly = false),
          )
      }
    assertThat(report.state).isEqualTo(BasicReport.State.SUCCEEDED)
    var samplingWidth: Double = MultiEdpEntityKeyReportChecks.FULL_SAMPLING_WIDTH
    if (expectedProtocol == ProtocolCase.TRUS_TEE_V2) {
      samplingWidth = verifyMultimeasurements(report)
    } else if (expectedProtocol != null) {
      verifyProtocols(report, expectedProtocol)
    }
    assertThat(report.resultGroupsList).isNotEmpty()
    val reportingSets =
      ReportingSetsCoroutineStub(
        channel(CONFIG.reportingPublicApiTarget, "mc_tls", "reporting_root")
      )
    // Each component references a primitive ReportingSet. Read it once even though the same
    // membership appears in the total and demographic results.
    val membershipByReportingSet = mutableMapOf<String, Set<String>>()
    for (result in report.resultGroupsList.flatMap { it.resultsList }) {
      val components = result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
      assertThat(components.map { it.component }).containsExactlyElementsIn(dataProviders)
      for (component in components) {
        if (scenario.dataProviders.size == 1) {
          assertThat(component.eventGroupSummariesList.map { it.eventGroup }.toSet())
            .containsExactlyElementsIn(selectedReportingEventGroups.getValue(component.component))
        }
        assertThat(component.reportingSet).isNotEmpty()
        val membership =
          membershipByReportingSet[component.reportingSet]
            ?: reportingSets
              .withDeadlineAfter(20, TimeUnit.SECONDS)
              .getReportingSet(getReportingSetRequest { name = component.reportingSet })
              .also { assertThat(it.hasPrimitive()).isTrue() }
              .primitive
              .cmmsEventGroupsList
              .toSet()
              .also { membershipByReportingSet[component.reportingSet] = it }
        assertThat(membership)
          .containsExactlyElementsIn(selectedEventGroups.getValue(component.component))
      }
    }
    if (multiEdpChecks != null) {
      multiEdpChecks.verify(report, samplingWidth)
    } else {
      assertThat(report.resultGroupsList.map { it.title })
        .containsExactly(resultGroupTitle, DEMOGRAPHIC_REACH_TITLE, DEMOGRAPHIC_FREQUENCY_TITLE)
      val resultGroup = report.resultGroupsList.single { it.title == resultGroupTitle }
      val amiResult =
        resultGroup.resultsList.single {
          it.metadata.filter.impressionQualificationFilter == "impressionQualificationFilters/ami"
        }
      // Millions of impressions keep the signal well above the configured DP noise.
      assertThat(amiResult.metricSet.reportingUnit.cumulative.impressions)
        .isAtLeast((expectedImpressions * 0.85).toLong())
      assertThat(amiResult.metricSet.reportingUnit.cumulative.impressions)
        .isAtMost((expectedImpressions * 1.15).toLong())
      assertThat(amiResult.metricSet.reportingUnit.cumulative.reach)
        .isAtLeast((expectedReach * 0.85).toLong())
      assertThat(amiResult.metricSet.reportingUnit.cumulative.reach)
        .isAtMost((expectedReach * 1.15).toLong())
      assertThat(amiResult.metricSet.reportingUnit.cumulative.kPlusReachList).hasSize(MAX_FREQUENCY)
      for ((index, expected) in scenario.expectedKPlusReach.withIndex()) {
        if (expected == 0L) continue
        assertThat(amiResult.metricSet.reportingUnit.cumulative.kPlusReachList[index])
          .isAtLeast((expected * 0.85).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.kPlusReachList[index])
          .isAtMost((expected * 1.15).toLong())
      }
      assertThat(amiResult.metricSet.reportingUnit.cumulative.averageFrequency)
        .isWithin(0.3f)
        .of(scenario.expectedAverageFrequency)
      verifyDemographics(report)
    }
    logger.info(
      "Report ${report.name} SUCCEEDED for ${scenario.totalAds} ad keys across ${fixtures.size} DataProviders in ${scenario.totalFiles} campaign files"
    )
  }

  /**
   * Verifies that [report] was computed by one succeeded TrusTEE v2 multimeasurement per impression
   * qualification filter. Such a BasicReport has no Report to find them by.
   *
   * @return the VID sampling interval width the multimeasurements share
   */
  private suspend fun verifyMultimeasurements(report: BasicReport): Double {
    val measurementsStub =
      MeasurementsCoroutineStub(
          channel(CONFIG.kingdomPublicApiTarget, "mc_tls", "mc_trusted_certs")
        )
        .withAuthenticationKey(CONFIG.apiAuthenticationKey)
    val measurements = mutableListOf<Measurement>()
    var pageToken = ""
    do {
      val response =
        measurementsStub
          .withDeadlineAfter(60, TimeUnit.SECONDS)
          .listMeasurements(
            listMeasurementsRequest {
              parent = CONFIG.measurementConsumer
              // A multimeasurement may be several megabytes.
              pageSize = 1
              this.pageToken = pageToken
              filter = ListMeasurementsRequestKt.filter { createdAfter = report.createTime }
            }
          )
      measurements +=
        response.measurementsList.filter {
          it.unsignedMeasurementSpec.reportingMetadata.basicReport == report.name
        }
      pageToken = response.nextPageToken
    } while (pageToken.isNotEmpty())

    assertThat(measurements).hasSize(checkNotNull(multiEdpChecks).qualificationFilters.size)
    for (measurement in measurements) {
      assertThat(measurement.state).isEqualTo(Measurement.State.SUCCEEDED)
      assertThat(measurement.protocolConfig.protocolsList.map { it.protocolCase })
        .containsExactly(ProtocolCase.TRUS_TEE_V2)
      assertThat(measurement.multimeasurement.dataProviderVectorsList.map { it.dataProvider })
        .containsExactlyElementsIn(scenario.dataProviders.map { it.name })
    }
    val samplingWidths: Set<Float> =
      measurements.map { it.unsignedMeasurementSpec.vidSamplingInterval.width }.toSet()
    assertThat(samplingWidths).hasSize(1)
    val samplingWidth: Float = samplingWidths.single()
    logger.info(
      "Verified multimeasurements of ${report.name} at VID sampling width $samplingWidth: " +
        "${measurements.map { it.name }}"
    )
    return samplingWidth.toDouble()
  }

  private suspend fun verifyProtocols(report: BasicReport, protocol: ProtocolCase) {
    val reports =
      ReportsCoroutineStub(channel(CONFIG.reportingPublicApiTarget, "mc_tls", "reporting_root"))
    val names = ReportProtocolChecks.measurementNames(report, reports)
    val measurements =
      MeasurementsCoroutineStub(
          channel(CONFIG.kingdomPublicApiTarget, "mc_tls", "mc_trusted_certs")
        )
        .withAuthenticationKey(CONFIG.apiAuthenticationKey)
    val counts = mutableMapOf<ProtocolCase, Int>()
    measurements
      .batchResourcesWithAdaptiveBatchSize(names.toList(), startingBatchSize = 50) { batch ->
        withDeadlineAfter(20, TimeUnit.SECONDS)
          .batchGetMeasurements(
            batchGetMeasurementsRequest {
              parent = CONFIG.measurementConsumer
              this.names += batch
            }
          )
          .measurementsList
          .also { response ->
            assertThat(response.map { it.name }).containsExactlyElementsIn(batch)
          }
      }
      .collect { batch ->
        ReportProtocolChecks.verify(batch, protocol)
        for (measurement in batch) {
          val actual = measurement.protocolConfig.protocolsList.single().protocolCase
          counts[actual] = counts.getOrDefault(actual, 0) + 1
        }
      }
    check(counts.getOrDefault(protocol, 0) > 0) { "No $protocol Measurements were exercised" }
    check(counts.getOrDefault(ProtocolCase.DIRECT, 0) > 0) {
      "No DIRECT Measurements were exercised"
    }
    logger.info("Verified ${names.size} Measurements for ${report.name}: $counts")
  }

  private fun demographicResultGroup(title: String, reachOnly: Boolean) = resultGroupSpec {
    this.title = title
    reportingUnit = reportingUnit { components += scenario.dataProviders.map { it.name } }
    metricFrequency = metricFrequencySpec { total = true }
    dimensionSpec = dimensionSpec {
      grouping =
        DimensionSpecKt.grouping {
          eventTemplateFields += GENDER_FIELD
          eventTemplateFields += AGE_FIELD
        }
    }
    resultGroupMetricSpec = resultGroupMetricSpec {
      reportingUnit =
        ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
          cumulative =
            ResultGroupMetricSpecKt.basicMetricSetSpec {
              reach = true
              if (!reachOnly) {
                kPlusReach = MAX_FREQUENCY
                impressions = true
                averageFrequency = true
              }
            }
        }
    }
  }

  private fun verifyDemographics(report: BasicReport) {
    val expectedCells =
      eventByVidRange.values.map { "${it.common.gender.name}/${it.common.ageGroup.name}" }.toSet()
    assertThat(expectedCells).hasSize(6)
    for (title in listOf(DEMOGRAPHIC_REACH_TITLE, DEMOGRAPHIC_FREQUENCY_TITLE)) {
      val group = report.resultGroupsList.single { it.title == title }
      val ami =
        group.resultsList.filter {
          it.metadata.filter.impressionQualificationFilter == "impressionQualificationFilters/ami"
        }
      assertThat(ami.map { demographicOf(it) }).containsExactlyElementsIn(expectedCells)
      for (result in ami) {
        val metrics = result.metricSet.reportingUnit.cumulative
        assertThat(metrics.reach).isGreaterThan(0L)
        if (title == DEMOGRAPHIC_FREQUENCY_TITLE) {
          assertThat(metrics.impressions).isGreaterThan(0L)
          assertThat(metrics.kPlusReachList).hasSize(MAX_FREQUENCY)
          assertThat(metrics.averageFrequency).isGreaterThan(0.0f)
        }
      }
      // Broad bounds accommodate the independent DP noise of all six cells.
      val reach = ami.sumOf { it.metricSet.reportingUnit.cumulative.reach }
      assertThat(reach).isAtLeast((expectedReach * 0.75).toLong())
      assertThat(reach).isAtMost((expectedReach * 1.25).toLong())
      if (title == DEMOGRAPHIC_FREQUENCY_TITLE) {
        val impressions = ami.sumOf { it.metricSet.reportingUnit.cumulative.impressions }
        assertThat(impressions).isAtLeast((expectedImpressions * 0.75).toLong())
        assertThat(impressions).isAtMost((expectedImpressions * 1.25).toLong())
      }
    }
  }

  private fun demographicOf(result: ResultGroup.Result): String {
    val groupings = result.metadata.dimensionSpecSummary.groupingsList.associateBy { it.path }
    return "${groupings.getValue(GENDER_FIELD).value.enumValue}/${groupings.getValue(AGE_FIELD).value.enumValue}"
  }

  private inner class ProviderFixture(
    private val providerIndex: Int,
    val provider: EntityKeyReportTestScenario.DataProvider,
  ) {
    private val dataProvider = provider.name
    private val kekUri = provider.kekUri
    private val prefix = scenario.storagePrefix(provider, modelLineId)
    private val entityPrefix = scenario.entityPrefix(provider)
    val adKeys: List<EntityKey> =
      (0 until campaignsPerProvider).flatMap { campaign ->
        (0 until adsPerCampaign).map { ad -> adKey(campaign, ad) }
      }

    suspend fun ensureEventGroups(stub: EventGroupsCoroutineStub, allowWrites: Boolean) {
      val existing = mutableMapOf<String, EventGroup>()
      var template: EventGroup? = null
      var pageToken = ""
      do {
        val page = retryKingdom {
          stub
            .withDeadlineAfter(20, TimeUnit.SECONDS)
            .listEventGroups(
              listEventGroupsRequest {
                parent = dataProvider
                pageSize = 50
                this.pageToken = pageToken
                filter =
                  ListEventGroupsRequestKt.filter {
                    measurementConsumerIn += CONFIG.measurementConsumer
                    entityTypeIn += listOf("campaign", "ad_group", "creative-id", AD_TYPE)
                  }
              }
            )
        }
        for (group in page.eventGroupsList) {
          if (
            group.eventGroupReferenceId.startsWith("$AD_TYPE-$entityPrefix") ||
              group.eventGroupReferenceId.startsWith("campaign-$entityPrefix")
          ) {
            existing[group.eventGroupReferenceId] = group
          } else if (template == null && group.entityKey.entityId.startsWith("high-overlap-")) {
            template = group
          }
        }
        pageToken = page.nextPageToken
        delay(KINGDOM_REQUEST_INTERVAL)
      } while (pageToken.isNotEmpty())
      val source = checkNotNull(template) { "The high overlap EventGroups must be seeded first" }
      val keys =
        (0 until campaignsPerProvider).flatMap { campaign ->
          listOf(campaignKey(campaign)) + (0 until adsPerCampaign).map { ad -> adKey(campaign, ad) }
        }
      for ((index, key) in keys.withIndex()) {
        val referenceId = referenceId(key)
        check(allowWrites || referenceId in existing) {
          "Shared fixture EventGroup is missing; run fixture preparation"
        }
        val requestId = UUID.randomUUID().toString()
        val group =
          existing[referenceId]
            ?: retryKingdom {
              stub
                .withDeadlineAfter(20, TimeUnit.SECONDS)
                .createEventGroup(
                  createEventGroupRequest {
                    parent = dataProvider
                    this.requestId = requestId
                    eventGroup =
                      source.copy {
                        name = ""
                        eventGroupReferenceId = referenceId
                        dataAvailabilityInterval = interval {
                          startTime =
                            reportStart.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                          endTime = reportEnd.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                        }
                        entityKey =
                          EventGroupKt.entityKey {
                            entityType = key.entityType
                            entityId = key.entityId
                          }
                      }
                  }
                )
            }
        assertThat(group.state).isEqualTo(EventGroup.State.ACTIVE)
        if (scenario.dataProviders.size == 3)
          assertThat(group.mediaTypesList).contains(MediaType.DISPLAY)
        assertThat(group.measurementConsumer).isEqualTo(CONFIG.measurementConsumer)
        assertThat(group.entityKey.entityType).isEqualTo(key.entityType)
        assertThat(group.entityKey.entityId).isEqualTo(key.entityId)
        if ((index + 1) % 100 == 0)
          logger.info("Verified ${index + 1}/${keys.size} EventGroups for $dataProvider")
        if (referenceId !in existing) delay(KINGDOM_REQUEST_INTERVAL)
      }
    }

    suspend fun seedImpressions(
      metadata: ImpressionMetadataServiceCoroutineStub,
      leases: DataAvailabilitySyncLeaseServiceCoroutineStub,
      allowWrites: Boolean,
    ) {
      val existing = mutableMapOf<String, ImpressionMetadata>()
      var pageToken = ""
      do {
        val page =
          metadata
            .withDeadlineAfter(20, TimeUnit.SECONDS)
            .listImpressionMetadata(
              listImpressionMetadataRequest {
                parent = dataProvider
                pageSize = 100
                this.pageToken = pageToken
                filter =
                  ListImpressionMetadataRequestKt.filter {
                    blobUriPrefix = "gs://${CONFIG.storageBucket}/$prefix/"
                  }
              }
            )
        existing.putAll(page.impressionMetadataList.associateBy { it.blobUri })
        pageToken = page.nextPageToken
        check(existing.size <= filesPerProvider) { "Unexpected metadata in the fixture prefix" }
      } while (pageToken.isNotEmpty())
      val expectedBlobUris =
        (0 until campaignsPerProvider)
          .flatMap { campaign ->
            reportDates.map { date ->
              "gs://${CONFIG.storageBucket}/${metadataBlobKey(campaign, date)}"
            }
          }
          .toSet()
      check(allowWrites || existing.keys == expectedBlobUris) {
        "Shared fixture metadata is incomplete; run fixture preparation"
      }
      AeadConfig.register()
      StreamingAeadConfig.register()
      val kms = GcpKmsClient().withDefaultCredentials()
      assertThat(reportDates).hasSize(90)
      if (allowWrites) {
        coroutineScope {
          val permits = Semaphore(4)
          (0 until campaignsPerProvider)
            .map { campaign ->
              async(Dispatchers.IO) {
                permits.withPermit {
                  val missingDates =
                    reportDates.filter { date ->
                      val uri = "gs://${CONFIG.storageBucket}/${metadataBlobKey(campaign, date)}"
                      if (uri in existing) {
                        false
                      } else {
                        val storedMetadata =
                          storage.get(CONFIG.storageBucket, metadataBlobKey(campaign, date))
                        if (storedMetadata == null) {
                          true
                        } else {
                          val details = BlobDetails.parseFrom(storedMetadata.getContent())
                          EntityKeyFixtureObjects.verifyImpressionUri(
                            details.blobUri,
                            "gs://${CONFIG.storageBucket}/$prefix/$date/impressions-${campaignSuffix(campaign)}",
                          )
                          check(
                            storage.get(
                              CONFIG.storageBucket,
                              "$prefix/$date/impressions-${campaignSuffix(campaign)}",
                            ) != null
                          ) {
                            "The fixture metadata exists but its impressions blob is missing"
                          }
                          assertThat(details.modelLine).isEqualTo(CONFIG.modelLine)
                          assertThat(details.encryptedDek.kekUri).isEqualTo(kekUri)
                          false
                        }
                      }
                    }
                  if (missingDates.isEmpty()) return@withPermit
                  val shards =
                    missingDates.asSequence().map { date ->
                      val timestamp = date.atStartOfDay(ZoneOffset.UTC).toInstant()
                      val day = reportDates.indexOf(date)
                      val groups =
                        (0 until adsPerCampaign).asSequence().map { ad ->
                          val firstIndex =
                            ((campaign * adsPerCampaign + ad) * reportDates.size + day) *
                              impressionsPerAd.toLong()
                          EntityKeysWithLabeledEvents(
                            listOf(campaignKey(campaign), adKey(campaign, ad)),
                            (firstIndex until firstIndex + impressionsPerAd).asSequence().map {
                              index ->
                              labeledEventFor(timestamp, index, providerIndex)
                            },
                          )
                        }
                      EntityKeyedLabeledEventDateShard(date, groups)
                    }
                  ImpressionsWriter(
                      eventGroupReferenceId = "",
                      eventGroupPath = "",
                      kekUri = kekUri,
                      kmsClient = kms,
                      impressionsBucket = CONFIG.storageBucket,
                      impressionsMetadataBucket = CONFIG.storageBucket,
                      schema = "gs://",
                      outputKey = campaignSuffix(campaign),
                      includeEventGroupReferenceIdInImpressions = false,
                    )
                    .writeLabeledImpressionData(
                      shards,
                      CONFIG.modelLine,
                      flatOutputBasePath = prefix,
                    )
                }
              }
            }
            .awaitAll()
        }
      }
      val expected =
        (0 until campaignsPerProvider).flatMap { campaign ->
          reportDates.map { date ->
            impressionMetadata {
              blobUri = "gs://${CONFIG.storageBucket}/${metadataBlobKey(campaign, date)}"
              blobTypeUrl = "type.googleapis.com/${BlobDetails.getDescriptor().fullName}"
              modelLine = CONFIG.modelLine
              interval = interval {
                startTime = date.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                endTime = date.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
              }
              entityKeys +=
                (listOf(campaignKey(campaign)) +
                    (0 until adsPerCampaign).map { ad -> adKey(campaign, ad) })
                  .map { key ->
                    entityKey {
                      entityType = key.entityType
                      entityId = key.entityId
                    }
                  }
            }
          }
        }
      val leaseRunner =
        DataAvailabilitySyncLeaseRunner(
          GrpcDataAvailabilitySyncLeaseClient(leases),
          renewalDelay = { delay(it) },
        )
      for (batch in expected.filter { it.blobUri !in existing }.chunked(100)) {
        leaseRunner.run(dataProvider) { lease ->
          val response =
            metadata
              .withDeadlineAfter(20, TimeUnit.SECONDS)
              .batchCreateImpressionMetadata(
                batchCreateImpressionMetadataRequest {
                  parent = dataProvider
                  dataAvailabilitySyncLease = lease.name
                  requests +=
                    batch.map { row ->
                      createImpressionMetadataRequest {
                        parent = dataProvider
                        dataAvailabilitySyncLease = lease.name
                        requestId = UUID.randomUUID().toString()
                        impressionMetadata = row
                      }
                    }
                }
              )
          assertThat(response.impressionMetadataCount).isEqualTo(batch.size)
          existing.putAll(response.impressionMetadataList.associateBy { it.blobUri })
        }
      }
      // Verify object existence and pinned generations with one inventory pass.
      val storedBlobGenerations =
        storage
          .list(
            CONFIG.storageBucket,
            Storage.BlobListOption.prefix("$prefix/"),
            Storage.BlobListOption.fields(Storage.BlobField.NAME, Storage.BlobField.GENERATION),
          )
          .iterateAll()
          .associate { it.name to it.generation }
      val storedBlobNames = storedBlobGenerations.keys
      val expectedImpressionKeys =
        (0 until campaignsPerProvider).flatMap { campaign ->
          reportDates.map { date -> "$prefix/$date/impressions-${campaignSuffix(campaign)}" }
        }
      check(storedBlobNames.containsAll(expectedImpressionKeys)) {
        "Shared fixture impression objects are missing; repair the fixture before running reports"
      }
      val referencedMetadataKeys =
        expected.map { row ->
          existing.getValue(row.blobUri).blobUri.removePrefix("gs://${CONFIG.storageBucket}/")
        }
      check(storedBlobNames.containsAll(referencedMetadataKeys)) {
        "Shared fixture metadata objects are missing; repair the fixture before running reports"
      }
      coroutineScope {
        val permits = Semaphore(8)
        (0 until campaignsPerProvider)
          .map { campaign ->
            async(Dispatchers.IO) {
              permits.withPermit {
                for (date in reportDates) {
                  val metadataKey = metadataBlobKey(campaign, date)
                  val row = existing.getValue("gs://${CONFIG.storageBucket}/$metadataKey")
                  EntityKeyFixtureObjects.verify(
                    metadataKey,
                    row.metadataBlobGeneration,
                    storedBlobGenerations,
                  )
                  val impressionKey = "$prefix/$date/impressions-${campaignSuffix(campaign)}"
                  EntityKeyFixtureObjects.verify(
                    impressionKey,
                    row.impressionsBlobGeneration,
                    storedBlobGenerations,
                  )
                  // Unpinned fixtures need the URI that fulfillment actually opens.
                  if (row.metadataBlobGeneration == 0L || row.impressionsBlobGeneration == 0L) {
                    val details =
                      BlobDetails.parseFrom(
                        storage.readAllBytes(
                          BlobId.of(
                            CONFIG.storageBucket,
                            metadataKey,
                            storedBlobGenerations.getValue(metadataKey),
                          )
                        )
                      )
                    EntityKeyFixtureObjects.verifyImpressionUri(
                      details.blobUri,
                      "gs://${CONFIG.storageBucket}/$impressionKey",
                    )
                  }
                }
              }
            }
          }
          .awaitAll()
      }
      for (row in expected) {
        val actual = existing.getValue(row.blobUri)
        assertThat(actual.state).isEqualTo(ImpressionMetadata.State.ACTIVE)
        assertThat(actual.modelLine).isEqualTo(row.modelLine)
        assertThat(actual.interval).isEqualTo(row.interval)
        assertThat(actual.entityKeysList).containsExactlyElementsIn(row.entityKeysList)
      }
      logger.info(
        "Verified ${scenario.filesPerProvider} campaign-day files and ${scenario.adsPerProvider} ads for $dataProvider"
      )
    }

    suspend fun verifyMetadata(
      stub: ImpressionMetadataServiceCoroutineStub,
      keys: List<EntityKey>,
    ) {
      val found = mutableListOf<String>()
      val tokens = mutableSetOf<String>()
      var pageToken = ""
      var page = 0
      do {
        val timer = TimeSource.Monotonic.markNow()
        val response =
          stub
            .withDeadlineAfter(20, TimeUnit.SECONDS)
            .listImpressionMetadata(
              listImpressionMetadataRequest {
                parent = dataProvider
                pageSize = if (page == 1) 137 else 1_000
                this.pageToken = pageToken
                view = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC
                filter =
                  ListImpressionMetadataRequestKt.filter {
                    modelLine = CONFIG.modelLine
                    intervalOverlaps = interval {
                      startTime = reportStart.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                      endTime = reportEnd.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                    }
                    entityKeys +=
                      keys.map { key ->
                        entityKey {
                          entityType = key.entityType
                          entityId = key.entityId
                        }
                      }
                  }
              }
            )
        logger.info(
          "${scenario.adsPerProvider}-key metadata page for $dataProvider: ${response.impressionMetadataCount} rows in ${timer.elapsedNow()}"
        )
        for (row in response.impressionMetadataList) {
          assertThat(row.entityKeysList).isEmpty()
          found += row.blobUri
        }
        pageToken = response.nextPageToken
        if (pageToken.isNotEmpty()) {
          assertThat(response.impressionMetadataList).isNotEmpty()
          assertThat(tokens.add(pageToken)).isTrue()
        }
        check(found.size <= filesPerProvider)
        page++
      } while (pageToken.isNotEmpty())
      assertThat(found)
        .containsExactlyElementsIn(
          (0 until campaignsPerProvider).flatMap { campaign ->
            reportDates.map { date ->
              "gs://${CONFIG.storageBucket}/${metadataBlobKey(campaign, date)}"
            }
          }
        )
    }

    private fun metadataBlobKey(campaign: Int, date: LocalDate): String =
      "$prefix/$date/metadata-${campaignSuffix(campaign)}.binpb"

    private fun campaignKey(campaign: Int) =
      EntityKey("campaign", "$entityPrefix-${campaignSuffix(campaign)}")

    private fun adKey(campaign: Int, ad: Int) =
      EntityKey(
        AD_TYPE,
        "$entityPrefix-${campaignSuffix(campaign)}-ad-${ad.toString().padStart(2, '0')}",
      )
  }

  private fun reportingHarness(): ReportingUserSimulator {
    val root = runtimePath(SECRET_FILES)
    val certificate = root.resolve("mc_tls.pem").toFile().readText().decodeCertificatePem()
    val key = readPrivateKey(root.resolve("mc_tls.key").toFile(), certificate.publicKey.algorithm)
    val handshakeCertificates =
      HandshakeCertificates.Builder()
        .addTrustedCertificate(
          root.resolve("reporting_root.pem").toFile().readText().decodeCertificatePem()
        )
        .heldCertificate(HeldCertificate(KeyPair(certificate.publicKey, key), certificate))
        .build()
    val client =
      OkHttpClient.Builder()
        .sslSocketFactory(
          handshakeCertificates.sslSocketFactory(),
          handshakeCertificates.trustManager,
        )
        .connectTimeout(Duration.ofMinutes(1))
        // Polling uses a short read timeout; synchronous creation has a separate whole-call bound.
        .readTimeout(Duration.ofMinutes(1))
        .writeTimeout(Duration.ofMinutes(1))
        .build()
    val providers =
      OpenIdProvidersConfig.newBuilder()
        .also {
          JsonFormat.parser()
            .merge(
              runtimePath(Paths.get("src/main/k8s/local/open_id_providers_config.json"))
                .toFile()
                .readText(),
              it,
            )
        }
        .build()
    val provider =
      OpenIdProvider(
        providers.providerConfigByIssuerMap.keys.first(),
        TinkProtoKeysetFormat.parseKeyset(
          root.resolve("open_id_provider.tink").toFile().readBytes(),
          InsecureSecretKeyAccess.get(),
          RegistryConfiguration.get(),
        ),
      )
    val reportingChannel = channel(CONFIG.reportingPublicApiTarget, "mc_tls", "reporting_root")
    val url = CONFIG.reportingServiceEndpoint.toHttpUrl()
    return ReportingUserSimulator(
      measurementConsumerName = CONFIG.measurementConsumer,
      dataProvidersClient =
        org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub(
          channel(CONFIG.kingdomPublicApiTarget, "mc_tls", "mc_trusted_certs")
        ),
      eventGroupsClient = ReportingEventGroupsCoroutineStub(reportingChannel),
      reportingSetsClient = ReportingSetsCoroutineStub(reportingChannel),
      okHttpReportingClient = client,
      reportingGatewayScheme = url.scheme,
      reportingGatewayHost = url.host,
      reportingGatewayPort = url.port,
      getReportingAccessToken = {
        provider
          .generateCredentials(
            audience = CONFIG.reportingTokenAudience,
            subject = "mc-user@example.com",
            scopes =
              setOf(
                "reporting.basicReports.create",
                "reporting.basicReports.get",
                "reporting.reports.create",
                "reporting.metrics.create",
                "reporting.metricCalculationSpecs.create",
                "reporting.reportingSets.createPrimitive",
                "reporting.reportingSets.createComposite",
                "reporting.eventGroups.list",
              ),
            ttl = Duration.ofHours(3),
          )
          .token
      },
      modelLineName = CONFIG.modelLine,
    )
  }

  private fun channel(target: String, cert: String, root: String): ManagedChannel {
    val files = runtimePath(SECRET_FILES)
    return buildMutualTlsChannel(
        target,
        SigningCerts.fromPemFiles(
          files.resolve("$cert.pem").toFile(),
          files.resolve("$cert.key").toFile(),
          files.resolve("$root.pem").toFile(),
        ),
        "localhost",
      )
      .also { channels += it }
  }

  private suspend fun <T> retryKingdom(call: suspend () -> T): T {
    for (attempt in 0 until 5) {
      try {
        return call()
      } catch (e: StatusException) {
        if (
          attempt == 4 ||
            e.status.code !in setOf(Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED)
        )
          throw e
        delay((attempt + 1).seconds)
      }
    }
    error("Unreachable")
  }

  /**
   * Spreads VIDs across the population, with two impressions per person and populated demographics.
   */
  private fun labeledEventFor(
    timestamp: java.time.Instant,
    index: Long,
    providerIndex: Int,
  ): LabeledEvent<TestEvent> {
    check(populationSize > expectedReach)
    val person = scenario.personIndex(providerIndex, index)
    var offset = person * populationSize / expectedReach
    for (range in vidRanges) {
      val size = range.endVidInclusive - range.startVid + 1
      if (offset < size)
        return LabeledEvent(
          timestamp.plusSeconds(index % impressionsPerAd),
          range.startVid + offset,
          if (scenario.dataProviders.size == 3 && !scenario.qualifiesForMrc(index))
            nonMrcEventByVidRange.getValue(range)
          else eventByVidRange.getValue(range),
        )
      offset -= size
    }
    error("VID is outside the seeded population")
  }

  private val campaignsPerProvider
    get() = scenario.campaignsPerProvider

  private val adsPerCampaign
    get() = scenario.adsPerCampaign

  private val impressionsPerAd
    get() = scenario.impressionsPerAdPerDay

  private val resultGroupTitle
    get() = "All ${scenario.totalAds} ads"

  private val reportStart
    get() = scenario.reportStart

  private val reportEnd
    get() = scenario.reportEnd

  private val reportDates
    get() = scenario.dates

  private val filesPerProvider
    get() = scenario.filesPerProvider

  private val expectedImpressions
    get() = scenario.expectedImpressions

  private val expectedReach
    get() = scenario.expectedReach

  private val MAX_FREQUENCY
    get() = EntityKeyReportTestScenario.MAX_FREQUENCY

  companion object {
    private val logger = Logger.getLogger("EntityKeyReportTest")
    private val RUNFILES = Runfiles.preload().withSourceRepository("")
    private val SECRET_FILES = Paths.get("src/main/k8s/testing/secretfiles")
    private val CONFIG: EdpaReportingIntegrationTestConfig by lazy {
      parseTextProto(
        runtimePath(
            Paths.get(
              "src/test/kotlin/org/wfanet/measurement/integration/k8s/edpa_reporting_integration_test_config.textproto"
            )
          )
          .toFile(),
        EdpaReportingIntegrationTestConfig.getDefaultInstance(),
      )
    }
    private const val AD_TYPE = "ad"
    private const val DEMOGRAPHIC_REACH_TITLE = "Reach by age and gender"
    private const val DEMOGRAPHIC_FREQUENCY_TITLE =
      "Reach, frequency and impressions by age and gender"
    private const val GENDER_FIELD = "common.gender"
    private const val AGE_FIELD = "common.age_group"
    private val KINGDOM_REQUEST_INTERVAL = 0.25.seconds

    private fun campaignSuffix(campaign: Int): String =
      "campaign-${campaign.toString().padStart(2, '0')}"

    private fun referenceId(key: EntityKey): String = "${key.entityType}-${key.entityId}"

    private fun environment(name: String): String =
      checkNotNull(System.getenv(name)) { "$name must be set" }

    private fun runtimePath(path: Path): Path =
      checkNotNull(RUNFILES.getRuntimePath(Paths.get("wfa_measurement_system").resolve(path))) {
        "Runfile missing: $path"
      }
  }
}
