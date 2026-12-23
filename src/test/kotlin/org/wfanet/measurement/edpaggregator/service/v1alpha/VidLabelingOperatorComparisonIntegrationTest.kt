// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.Message
import com.google.protobuf.Parser
import com.google.type.DayOfWeek
import com.google.type.date
import com.google.type.dateTime
import com.google.type.interval
import com.google.type.timeZone
import io.grpc.CallOptions
import io.grpc.Channel as GrpcChannel
import io.grpc.ClientCall
import io.grpc.ClientInterceptor
import io.grpc.ClientInterceptors
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall
import io.grpc.MethodDescriptor
import io.grpc.Status
import io.grpc.StatusException
import java.io.File
import java.time.Clock
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneOffset
import kotlin.test.assertFailsWith
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.ClassRule
import org.junit.Test
import org.junit.runner.Description
import org.junit.runners.model.Statement
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.GetModelLineRequest
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelReleasesGrpcKt.ModelReleasesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.PopulationsGrpcKt.PopulationsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ReplaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createModelLineRequest
import org.wfanet.measurement.api.v2alpha.createModelReleaseRequest
import org.wfanet.measurement.api.v2alpha.createModelRolloutRequest
import org.wfanet.measurement.api.v2alpha.createPopulationRequest
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.display
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.testEvent
import org.wfanet.measurement.api.v2alpha.getDataProviderRequest
import org.wfanet.measurement.api.v2alpha.getEventGroupRequest
import org.wfanet.measurement.api.v2alpha.getMeasurementRequest
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.api.v2alpha.modelRelease
import org.wfanet.measurement.api.v2alpha.modelRollout
import org.wfanet.measurement.api.v2alpha.population
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.api.v2alpha.unpack
import org.wfanet.measurement.api.v2alpha.updateEventGroupRequest
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.db.r2dbc.postgres.testing.PostgresDatabaseProviderRule
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.identity.withPrincipalName
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.throttler.testing.FakeThrottler
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.reporting.MetricSpecConfigKt
import org.wfanet.measurement.config.reporting.metricSpecConfig
import org.wfanet.measurement.config.securecomputation.QueuesConfig
import org.wfanet.measurement.dataprovider.DataProviderData
import org.wfanet.measurement.duchy.deploy.common.postgres.testing.Schemata.DUCHY_CHANGELOG_PATH
import org.wfanet.measurement.edpaggregator.ModelLineCutover
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.client.LabeledImpressionWriter
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySyncLeaseRunner
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcDataAvailabilitySyncLeaseClient
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionFetcher
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionGrouperByReportId
import org.wfanet.measurement.edpaggregator.requisitionfetcher.RequisitionsValidator
import org.wfanet.measurement.edpaggregator.requisitionfetcher.SecureComputationRequisitionWorkItemDispatcher
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ModelLineInfo
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ResultsFulfillerApp
import org.wfanet.measurement.edpaggregator.resultsfulfiller.ResultsFulfillerMetrics
import org.wfanet.measurement.edpaggregator.resultsfulfiller.testing.TestRequisitionStubFactory
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.labeledImpression
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.InMemoryVidIndexMap
import org.wfanet.measurement.integration.common.ALL_DUCHY_NAMES
import org.wfanet.measurement.integration.common.IMPRESSION_QUALIFICATION_FILTER_MAPPING
import org.wfanet.measurement.integration.common.InProcessSecureComputationPublicApi
import org.wfanet.measurement.integration.common.getResultsFulfillerParams
import org.wfanet.measurement.integration.common.loadEncryptionPrivateKey
import org.wfanet.measurement.integration.common.loadSigningKey
import org.wfanet.measurement.integration.common.reporting.v2.InProcessLifeOfAReportIntegrationTest
import org.wfanet.measurement.integration.deploy.common.postgres.PostgresDuchyDependencyProviderRule
import org.wfanet.measurement.integration.deploy.gcloud.InternalReportingServicesProviderRule
import org.wfanet.measurement.integration.deploy.gcloud.KingdomDataServicesProviderRule
import org.wfanet.measurement.integration.deploy.gcloud.SecureComputationServicesProviderRule
import org.wfanet.measurement.integration.deploy.gcloud.SpannerAccessServicesFactory
import org.wfanet.measurement.internal.reporting.v2.getBasicReportRequest as internalGetBasicReportRequest
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata.REPORTING_CHANGELOG_PATH
import org.wfanet.measurement.reporting.service.api.v2alpha.BasicReportKey
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportKey
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.Report
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.createBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.getMetricCalculationSpecRequest
import org.wfanet.measurement.reporting.v2alpha.getMetricRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingInterval
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping
import org.wfanet.measurement.securecomputation.service.internal.WorkItemPublisher
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

/**
 * Operator comparison through the VID pipeline, persisted fulfillment, and public Reporting APIs.
 */
class VidLabelingOperatorComparisonIntegrationTest :
  InProcessLifeOfAReportIntegrationTest(
    KingdomDataServicesProviderRule(spannerEmulator),
    PostgresDuchyDependencyProviderRule(duchyDatabaseProvider, ALL_DUCHY_NAMES),
    SpannerAccessServicesFactory(spannerEmulator),
    InternalReportingServicesProviderRule(
      spannerEmulator,
      reportingDatabaseProvider,
      IMPRESSION_QUALIFICATION_FILTER_MAPPING,
    ),
    hmssEnabled = false,
    trusTeeEnabled = false,
    metricSpecConfigOverride = COMPARISON_METRIC_SPEC_CONFIG,
  ) {

  @Test
  fun `operator compares PROD and DEV across a cutover using persisted fulfillment work`() =
    runBlocking {
      inProcessCmmsComponents.stopEdpSimulators()
      val eventGroup = listEventGroups().first()
      val dataProvider =
        publicDataProvidersClient
          .withCallCredentials(credentials)
          .getDataProvider(getDataProviderRequest { name = eventGroup.cmmsDataProvider })
      val displayName =
        checkNotNull(
          inProcessCmmsComponents.getDataProviderDisplayNameFromDataProviderName(dataProvider.name)
        )
      val providerData =
        DataProviderData(
          name = dataProvider.name,
          privateEncryptionKey = loadEncryptionPrivateKey("${displayName}_enc_private.tink"),
          signingKeyHandle =
            loadSigningKey("${displayName}_cs_cert.der", "${displayName}_cs_private.der"),
          certificateKey =
            checkNotNull(DataProviderCertificateKey.fromName(dataProvider.certificate)),
        )
      val modelLines =
        ModelLinesCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
          .withPrincipalName(inProcessCmmsComponents.modelProviderResourceName)
      val existingLine =
        modelLines.getModelLine(
          getModelLineRequest { name = inProcessCmmsComponents.modelLineResourceName }
        )
      val modelSuite = checkNotNull(ModelLineKey.fromName(existingLine.name)).parentKey.toName()
      suspend fun createLine(type: ModelLine.Type): ModelLine =
        modelLines.createModelLine(
          createModelLineRequest {
            parent = modelSuite
            modelLine = modelLine {
              this.type = type
              eventTemplateVersion = 1
              activeStartTime =
                FIRST_DATE.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
            }
          }
        )
      val external = createLine(ModelLine.Type.PROD)
      val replacement = createLine(ModelLine.Type.PROD)
      val dev = createLine(ModelLine.Type.DEV)
      val populationProvider =
        inProcessCmmsComponents.getPopulationData().populationDataProviderName
      val comparisonPopulation =
        PopulationsCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
          .withPrincipalName(populationProvider)
          .createPopulation(
            createPopulationRequest {
              parent = populationProvider
              population = population { populationSpec = COMPARISON_POPULATION_SPEC }
            }
          )
      val comparisonRelease =
        ModelReleasesCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
          .withPrincipalName(inProcessCmmsComponents.modelProviderResourceName)
          .createModelRelease(
            createModelReleaseRequest {
              parent = modelSuite
              modelRelease = modelRelease { population = comparisonPopulation.name }
            }
          )
      for (line in listOf(external, replacement, dev)) {
        ModelRolloutsCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
          .withPrincipalName(inProcessCmmsComponents.modelProviderResourceName)
          .createModelRollout(
            createModelRolloutRequest {
              parent = line.name
              modelRollout = modelRollout {
                modelRelease = comparisonRelease.name
                instantRolloutDate = date {
                  year = FIRST_DATE.year
                  month = FIRST_DATE.monthValue
                  day = FIRST_DATE.minusDays(1).dayOfMonth
                }
              }
            }
          )
      }

      // A valid external ID deliberately absent from CMMS.
      val historical = "$modelSuite/modelLines/AAAAAAAAAGQ"
      val missingLine =
        assertFailsWith<StatusException> {
          modelLines.getModelLine(getModelLineRequest { name = historical })
        }
      assertThat(missingLine.status.code).isEqualTo(Status.Code.NOT_FOUND)
      val cutover =
        ModelLineCutover(
          external.name,
          historical,
          replacement.name,
          FIRST_DATE.plusDays(2),
          FIRST_DATE.plusDays(4),
          Duration.ofDays(2),
        )
      val pipeline =
        ComparisonPipeline(
          dataProvider.name,
          historical,
          replacement.name,
          dev.name,
          cutover,
          comparisonRelease.name,
        ) { request ->
          DataProvidersCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
            .withPrincipalName(dataProvider.name)
            .replaceDataAvailabilityIntervals(request)
        }
      pipeline.run {
        // The existing public EventGroup supplies the selector for both physical sources.
        val cmmsEventGroup =
          EventGroupsCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
            .withPrincipalName(dataProvider.name)
            .getEventGroup(getEventGroupRequest { name = eventGroup.cmmsEventGroup })
        EventGroupsCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
          .withPrincipalName(dataProvider.name)
          .updateEventGroup(
            updateEventGroupRequest {
              this.eventGroup =
                cmmsEventGroup.copy {
                  entityKey =
                    EventGroupKt.entityKey {
                      entityType = "person"
                      entityId = "comparison-campaign"
                    }
                }
            }
          )
        pipeline.exerciseAvailability { prodEnd, devEnd ->
          val current =
            DataProvidersCoroutineStub(inProcessCmmsComponents.kingdom.publicApiChannel)
              .withPrincipalName(dataProvider.name)
              .getDataProvider(getDataProviderRequest { name = dataProvider.name })
              .dataAvailabilityIntervalsList
              .associate { it.key to it.value }
          assertThat(current.keys).containsExactly(external.name, dev.name)
          for (coverage in current.values) {
            assertThat(coverage.startTime.toInstant()).isEqualTo(FIRST_DATE.atUtcMidnight())
          }
          assertThat(current.getValue(external.name).endTime.toInstant())
            .isEqualTo(prodEnd.atUtcMidnight())
          assertThat(current.getValue(dev.name).endTime.toInstant())
            .isEqualTo(devEnd.atUtcMidnight())
        }

        val template =
          buildCreateBasicReportRequest(listOf(eventGroup)).basicReport.copy {
            resultGroupSpecs += resultGroupSpec {
              title = "comparison"
              reportingUnit = reportingUnit { components += dataProvider.name }
              metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              dimensionSpec = dimensionSpec {}
              resultGroupMetricSpec = resultGroupMetricSpec {
                reportingUnit =
                  ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                    nonCumulative =
                      ResultGroupMetricSpecKt.basicMetricSetSpec {
                        reach = true
                        impressions = true
                      }
                  }
              }
            }
          }
        suspend fun createReport(id: String, line: String, start: LocalDate): BasicReport =
          publicBasicReportsClient
            .withCallCredentials(credentials)
            .createBasicReport(
              createBasicReportRequest {
                parent = inProcessCmmsComponents.getMeasurementConsumerData().name
                basicReportId = id
                basicReport =
                  template.copy {
                    modelLine = line
                    reportingInterval = reportingInterval {
                      reportStart = dateTime {
                        year = start.year
                        month = start.monthValue
                        day = start.dayOfMonth
                        timeZone = timeZone { this.id = "UTC" }
                      }
                      reportEnd = start.plusDays(2).toDate()
                    }
                  }
              }
            )

        val kingdomChannel = inProcessCmmsComponents.kingdom.publicApiChannel
        val fetcher = pipeline.createFetcher(providerData, displayName, kingdomChannel)
        val startDates =
          listOf(
            "before" to cutover.cutoverDate.minusDays(1),
            "at" to cutover.cutoverDate,
            "after" to cutover.cutoverDate.plusDays(1),
          )
        val resourcesByReport = mutableMapOf<Pair<String, String>, ComputationResources>()
        for ((period, start) in startDates) {
          for ((id, line) in listOf("prod" to external.name, "dev" to dev.name)) {
            val report = createReport("operator-$id-$period", line, start)
            assertThat(report.effectiveModelLine).isEqualTo(line)
            val readsHistorical = line == external.name && period == "before"
            val selected = if (readsHistorical) historical else replacement.name
            val lookups =
              if (line == external.name && !readsHistorical) {
                listOf(replacement.name, external.name)
              } else {
                listOf(line)
              }
            pipeline.fulfillReport(
              fetcher,
              kingdomChannel,
              line,
              selected,
              lookups,
              start,
              providerData,
            )
            resourcesByReport[id to period] =
              computationResources(report, expectedImpressions = if (readsHistorical) 4L else 2L)
          }
        }

        val prodResources = resourcesByReport.getValue("prod" to "before")
        val devResources = resourcesByReport.getValue("dev" to "before")
        assertThat(prodResources.specs).isNotEmpty()
        assertThat(devResources.specs).isNotEmpty()
        assertThat(prodResources.specs.intersect(devResources.specs)).isEmpty()
        assertThat(prodResources.metrics).isNotEmpty()
        assertThat(devResources.metrics).isNotEmpty()
        assertThat(prodResources.metrics.intersect(devResources.metrics)).isEmpty()
        assertThat(prodResources.measurements).isNotEmpty()
        assertThat(devResources.measurements).isNotEmpty()
        assertThat(prodResources.measurements.intersect(devResources.measurements)).isEmpty()
        for ((resources, line) in
          listOf(prodResources to external.name, devResources to dev.name)) {
          for (name in resources.specs) {
            val spec =
              publicMetricCalculationSpecsClient
                .withCallCredentials(credentials)
                .getMetricCalculationSpec(getMetricCalculationSpecRequest { this.name = name })
            assertThat(spec.modelLine).isEqualTo(line)
          }
          for (name in resources.measurements) {
            val measurement =
              publicMeasurementsClient
                .withAuthenticationKey(
                  inProcessCmmsComponents.getMeasurementConsumerData().apiAuthenticationKey
                )
                .getMeasurement(getMeasurementRequest { this.name = name })
            assertThat(measurement.measurementSpec.unpack<MeasurementSpec>().modelLine)
              .isEqualTo(line)
          }
          for (name in resources.metrics) {
            val metric =
              publicMetricsClient
                .withCallCredentials(credentials)
                .getMetric(getMetricRequest { this.name = name })
            assertThat(metric.modelLine).isEqualTo(line)
          }
        }
      }
    }

  private data class ComputationResources(
    val specs: Set<String>,
    val metrics: Set<String>,
    val measurements: Set<String>,
  )

  private suspend fun computationResources(
    basicReport: BasicReport,
    expectedImpressions: Long,
  ): ComputationResources {
    val key = checkNotNull(BasicReportKey.fromName(basicReport.name))
    val internal =
      reportingServer.internalBasicReportsClient.getBasicReport(
        internalGetBasicReportRequest {
          cmmsMeasurementConsumerId = key.cmmsMeasurementConsumerId
          externalBasicReportId = key.basicReportId
        }
      )
    val reportName =
      ReportKey(internal.cmmsMeasurementConsumerId, internal.externalReportId).toName()
    val report = withTimeout(60_000L) { pollForCompletedReport(reportName) }
    assertThat(report.state).isEqualTo(Report.State.SUCCEEDED)
    val metricNames =
      report.metricCalculationResultsList
        .flatMap { it.resultAttributesList }
        .map { it.metric }
        .toSet()
    val measurementNames = mutableSetOf<String>()
    val impressionCounts = mutableListOf<Long>()
    for (name in metricNames) {
      val metric =
        publicMetricsClient
          .withCallCredentials(credentials)
          .getMetric(getMetricRequest { this.name = name })
      measurementNames += metric.result.cmmsMeasurementsList
      if (metric.result.hasImpressionCount()) {
        impressionCounts += metric.result.impressionCount.value
      }
    }
    assertThat(impressionCounts).containsExactly(expectedImpressions)
    return ComputationResources(
      report.reportingMetricEntriesList.flatMap { it.value.metricCalculationSpecsList }.toSet(),
      metricNames,
      measurementNames,
    )
  }

  private class ComparisonPipeline(
    dataProviderName: String,
    private val historical: String,
    private val replacement: String,
    private val dev: String,
    private val cutover: ModelLineCutover,
    modelRelease: String,
    publishAvailability: suspend (ReplaceDataAvailabilityIntervalsRequest) -> Unit,
  ) :
    VidLabelingPipelineTestHarness(
      PipelineHarnessConfig(
        dataProviderName = dataProviderName,
        eventDescriptor = TestEvent.getDescriptor(),
        populationSpec = COMPARISON_POPULATION_SPEC,
        eventTemplateFieldMapping = mapOf("display.viewable_fraction" to "viewable_fraction"),
        fixedDoubleColumns = mapOf("viewable_fraction" to 1.0),
        includeDefaultModelLines = false,
        externalModelLines = setOf(historical),
        publishAvailability = publishAvailability,
        extraModelLines =
          listOf(
            ModelLineFixture(
              replacement,
              modelRelease,
              true,
              FIRST_DATE.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant(),
            )
          ),
        initiallyVisibleModelLines = setOf(replacement),
        initialToday = FIRST_DATE,
        dispatcherClockUsesToday = true,
        modelLineCutovers = listOf(cutover),
        modelLineMap = mapOf(replacement to listOf(dev)),
      )
    ) {
    private val nativeReadSources = mutableSetOf<String>()
    private val publishedWork = Channel<WorkItem>(Channel.UNLIMITED)
    private val fulfillmentServices =
      SecureComputationServicesProviderRule(
        workItemPublisher =
          object : WorkItemPublisher {
            override suspend fun publishMessage(queueName: String, message: Message) {
              check(queueName == FULFILLMENT_QUEUE)
              publishedWork.send(message as WorkItem)
            }
          },
        queueMapping =
          QueueMapping(
            QueuesConfig.newBuilder()
              .addQueueInfos(
                QueuesConfig.QueueInfo.newBuilder()
                  .setQueueResourceId(FULFILLMENT_QUEUE)
                  .setAppParamsTypeUrl(
                    Any.pack(ResultsFulfillerParams.getDefaultInstance()).typeUrl
                  )
              )
              .build()
          ),
        emulatorDatabaseAdmin = spannerEmulator,
      )
    private val fulfillmentApi = InProcessSecureComputationPublicApi({ fulfillmentServices.value })
    private val fulfillmentItems by lazy { WorkItemsCoroutineStub(fulfillmentApi.publicApiChannel) }

    private val readServer = GrpcTestServerRule {
      addService(
        object : ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase() {
          override suspend fun listImpressionMetadata(
            request: ListImpressionMetadataRequest
          ): ListImpressionMetadataResponse {
            nativeReadSources += request.filter.modelLine
            return impressionMetadataStub.listImpressionMetadata(request)
          }
        }
      )
    }

    fun run(block: suspend () -> Unit) {
      chainRulesSequentially(ruleChain, readServer, fulfillmentServices, fulfillmentApi)
        .apply(
          object : Statement() {
            override fun evaluate() {
              setUp()
              try {
                runBlocking { block() }
              } finally {
                tearDown()
              }
            }
          },
          Description.createTestDescription(javaClass, "operator comparison"),
        )
        .evaluate()
    }

    suspend fun exerciseAvailability(
      assertPublishedThrough: suspend (LocalDate, LocalDate) -> Unit
    ) {
      for (day in 0..1) writeLegacy(FIRST_DATE.plusDays(day.toLong()))
      uploadReplacement(0)
      // PROD's historical coverage is ahead of DEV's independent replacement coverage.
      assertPublishedThrough(cutover.cutoverDate, FIRST_DATE.plusDays(1))
      uploadReplacement(1)
      assertPublishedThrough(cutover.cutoverDate, cutover.cutoverDate)

      for (day in 2..4) writeLegacy(FIRST_DATE.plusDays(day.toLong()))
      uploadReplacement(2)
      assertPublishedThrough(FIRST_DATE.plusDays(3), FIRST_DATE.plusDays(3))
      val beyondGap = uploadReplacement(4)
      // Output after the gap must not make either public identity advertise incomplete coverage.
      assertPublishedThrough(FIRST_DATE.plusDays(3), FIRST_DATE.plusDays(3))

      val artifacts = snapshotOutputArtifacts(listMetadata())
      uploadReplacement(3)
      repeat(3) {
        buildVidLabelingMonitor().runDispatch()
        awaitPipelineIdle(allowFailures = true)
      }
      assertThat(listModelLines(beyondGap.name).single().state)
        .isEqualTo(RawImpressionUploadModelLine.State.COMPLETED)
      assertPublishedThrough(FIRST_DATE.plusDays(5), FIRST_DATE.plusDays(5))
      assertThat(snapshotOutputArtifacts(listMetadata()).filterKeys { it in artifacts })
        .isEqualTo(artifacts)
      assertThat(listMetadata().map { it.modelLine }.toSet())
        .containsExactly(historical, replacement)
      assertThat(listUploads().flatMap { listModelLines(it.name) }.map { it.cmmsModelLine }.toSet())
        .containsExactly(replacement)
    }

    private suspend fun writeLegacy(date: LocalDate) {
      val folder = "$externalOutputPrefix/model-line/${historical.substringAfterLast('/')}/$date"
      val blobUri = "$folder/impressions.enc.recordio"
      val sidecar = "$folder/metadata.binpb"
      val impressions =
        (0 until 2).map { index ->
          labeledImpression {
            vid = 10_000L + index
            eventTime = date.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
            event = Any.pack(testEvent { display = display { viewableFraction = 1.0f } })
            entityKeys +=
              LabeledImpressionKt.entityKey {
                entityType = "person"
                entityId = "comparison-campaign"
              }
          }
        }
      LabeledImpressionWriter.forFileSystem(kmsClient, File("/"))
        .write(
          flowOf(*impressions.toTypedArray()),
          blobUri.replace("gs://", "file:///"),
          sidecar.replace("gs://", "file:///"),
          kekUri,
          historical,
          interval {
            startTime = date.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
            endTime = date.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
          },
        )
      val doneUri = (folder + "/done").replace("gs://", "file:///")
      val done = fileStorage.writeBlob(blobKey(doneUri), flowOf(ByteString.EMPTY))
      val generation = checkNotNull(fileStorage.getFreshnessToken(done.blobKey)).toLong()
      DataAvailabilitySyncLeaseRunner(
          GrpcDataAvailabilitySyncLeaseClient(
            DataAvailabilitySyncLeaseServiceCoroutineStub(edpaPublicServer.channel)
          ),
          renewalDelay = { delay(it) },
        )
        .run(providerName) { lease ->
          externalDataAvailabilitySync.sync(
            doneUri,
            lease.name,
            generation,
            externalDoneBlobCreateTime = done.createTime,
            ensureLeaseActive = lease::invoke,
          )
        }
    }

    private suspend fun uploadReplacement(day: Int): RawImpressionUpload {
      val date = FIRST_DATE.plusDays(day.toLong())
      if (date.isAfter(today.get())) setToday(date)
      val folder = "operator-replacement-$day"
      writeRawFile(folder, "input.parquet", listOf("comparison-campaign"), date)
      val generation = finalizeRawUpload(folder)
      awaitPipelineIdle(allowFailures = true)
      val upload =
        listUploads().single {
          it.doneBlobUri.contains(folder) && it.doneBlobGeneration == generation
        }
      // The generated sidecars belong to the replacement's physical source.
      for (row in listMetadata().filter { it.rawImpressionUpload == upload.name }) {
        val key = blobKey(row.blobUri)
        val details = BlobDetails.parseFrom(checkNotNull(fileStorage.getBlob(key)).read().flatten())
        assertThat(details.modelLine).isEqualTo(replacement)
      }
      return upload
    }

    private val aliases: Map<String, String>
      get() = mapOf(cutover.externalModelLine to historical, dev to replacement)

    fun createFetcher(
      provider: DataProviderData,
      displayName: String,
      kingdomChannel: GrpcChannel,
    ): RequisitionFetcher {
      val params =
        getResultsFulfillerParams(
            edpDisplayName = displayName,
            edpResourceName = provider.name,
            edpCertificateKey = provider.certificateKey,
            labeledImpressionBlobUriPrefix = "file:///",
            noiseType = ResultsFulfillerParams.NoiseParams.NoiseType.NONE,
            supportedMultiPartyNoiseTypes = emptyList(),
            eventGroupReferenceIdEntityKeyMapping = null,
            wholeBlobEntityTypes = emptySet(),
          )
          .toBuilder()
          .putAllModelLineMap(aliases)
          .putModelLineDataSources(
            historical,
            ResultsFulfillerParams.ModelLineDataSource.newBuilder()
              .setBlobUriPrefix(externalOutputPrefix)
              .setValidEndDate(cutover.legacyRequiredThroughDate.toDate())
              .build(),
          )
          .putModelLineDataSources(
            replacement,
            ResultsFulfillerParams.ModelLineDataSource.newBuilder()
              .setBlobUriPrefix(outputPrefix)
              .setValidStartDate(cutover.cutoverDate.toDate())
              .build(),
          )
          .build()
      val dispatcher =
        SecureComputationRequisitionWorkItemDispatcher(
          workItemsStub = fulfillmentItems,
          queue = FULFILLMENT_QUEUE,
          resultsFulfillerParams = params,
          controlPlaneThrottler = FakeThrottler(),
        )
      val requisitions = RequisitionsCoroutineStub(kingdomChannel).withPrincipalName(provider.name)
      val validator =
        RequisitionsValidator(provider.privateEncryptionKey, allowMixedEventGroupSelectors = false)
      val directory = tempFolder.newFolder("comparison-requisitions")
      return RequisitionFetcher(
        requisitionsStub = requisitions,
        requisitionMetadataStub = RequisitionMetadataServiceCoroutineStub(edpaPublicServer.channel),
        storageClient = FileSystemStorageClient(directory),
        dataProviderName = provider.name,
        directStoragePathPrefix = "groups",
        blobUriPrefix = "file://${directory.absolutePath}",
        requisitionValidator = validator,
        requisitionGrouper =
          RequisitionGrouperByReportId(
            validator,
            requisitions,
            EventGroupsCoroutineStub(kingdomChannel).withPrincipalName(provider.name),
            FakeThrottler(),
            FakeThrottler(),
          ),
        metadataThrottler = FakeThrottler(),
        kingdomListThrottler = FakeThrottler(),
        workItemDispatcher = dispatcher,
        requisitionRefusalDuration = RequisitionFetcher.DEFAULT_REQUISITION_REFUSAL_DURATION,
        clock = Clock.systemUTC(),
        modelLineCutovers = listOf(cutover),
        legacyModelLineMap = aliases,
      )
    }

    suspend fun fulfillReport(
      fetcher: RequisitionFetcher,
      kingdomChannel: GrpcChannel,
      externalLine: String,
      selected: String,
      expectedLookups: List<String>,
      reportStart: LocalDate,
      provider: DataProviderData,
    ) {
      fetcher.fetchAndStoreRequisitions()
      val published = withTimeout(60_000L) { publishedWork.receive() }
      val saved = fulfillmentItems.getWorkItem(getWorkItemRequest { name = published.name })
      assertThat(saved.state).isEqualTo(WorkItem.State.QUEUED)
      assertThat(published.workItemParams).isEqualTo(saved.workItemParams)
      val workParams = saved.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      assertThat(workParams.appParams.unpack(ResultsFulfillerParams::class.java).modelLineMapMap)
        .containsExactlyEntriesIn(aliases)
      val uri = SelectedStorageClient.parseBlobUri(workParams.dataPathParams.dataPath)
      val grouped =
        Any.parseFrom(
            checkNotNull(SelectedStorageClient(uri, File("/")).getBlob(uri.key)).read().flatten()
          )
          .unpack(GroupedRequisitions::class.java)
      assertThat(grouped.modelLine).isEqualTo(externalLine)
      assertThat(grouped.selectedModelLine).isEqualTo(selected)
      assertThat(grouped.reportInterval.startTime.toInstant())
        .isEqualTo(reportStart.atUtcMidnight())

      val lookups = mutableListOf<String>()
      val observedChannel =
        ClientInterceptors.intercept(
          kingdomChannel,
          object : ClientInterceptor {
            override fun <ReqT, RespT> interceptCall(
              method: MethodDescriptor<ReqT, RespT>,
              callOptions: CallOptions,
              next: GrpcChannel,
            ): ClientCall<ReqT, RespT> =
              object : SimpleForwardingClientCall<ReqT, RespT>(next.newCall(method, callOptions)) {
                override fun sendMessage(message: ReqT) {
                  if (message is GetModelLineRequest) lookups += message.name
                  super.sendMessage(message)
                }
              }
          },
        )
      val modelInfo =
        ModelLineInfo(
          comparisonPopulationSpec,
          TestEvent.getDescriptor(),
          InMemoryVidIndexMap.build(comparisonPopulationSpec),
          localAlias = null,
        )
      val subscriber = SingleWorkItemSubscriber(published)
      val markerPrefixes = mutableListOf<String>()
      nativeReadSources.clear()
      // This worker is constructed only after persistence and receives no alias map at startup.
      val app =
        ResultsFulfillerApp(
          subscriptionId = FULFILLMENT_QUEUE,
          queueSubscriber = subscriber,
          parser = WorkItem.parser(),
          workItemsClient = fulfillmentItems,
          workItemAttemptsClient = WorkItemAttemptsCoroutineStub(fulfillmentApi.publicApiChannel),
          requisitionMetadataStub =
            RequisitionMetadataServiceCoroutineStub(edpaPublicServer.channel),
          impressionMetadataStub =
            ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub(
              readServer.channel
            ),
          requisitionStubFactory = TestRequisitionStubFactory(observedChannel, emptyMap()),
          kmsClients = mapOf(provider.name to kmsClient),
          trusTeeConfigs = emptyMap(),
          getImpressionsMetadataStorageConfig = { StorageConfig(rootDirectory = File("/")) },
          getImpressionsStorageConfig = { StorageConfig(rootDirectory = File("/")) },
          getRequisitionsStorageConfig = { StorageConfig(rootDirectory = File("/")) },
          modelLineInfoMap =
            listOf(cutover.externalModelLine, historical, replacement, dev).associateWith {
              modelInfo
            },
          requisitionsThrottler = FakeThrottler(),
          kingdomThrottler = FakeThrottler(),
          metrics = ResultsFulfillerMetrics.create(),
          logMeasurementValues = false,
          dataProvidersWithTrusTeeV2ClippingMetric = emptySet(),
          modelLineStorageClientFactory = { _, _ ->
            object : StorageClient by metadataStorage {
              override suspend fun listBlobs(prefix: String?) =
                metadataStorage.listBlobs(prefix).also { markerPrefixes += checkNotNull(prefix) }
            }
          },
        )
      withTimeout(60_000L) { app.run() }
      assertThat(subscriber.acknowledged).isTrue()
      assertThat(fulfillmentItems.getWorkItem(getWorkItemRequest { name = saved.name }).state)
        .isEqualTo(WorkItem.State.SUCCEEDED)
      assertThat(lookups).containsExactlyElementsIn(expectedLookups)
      assertThat(nativeReadSources).containsExactly(selected)
      if (externalLine == cutover.externalModelLine) {
        val prefix = if (selected == historical) externalOutputPrefix else outputPrefix
        val modelDirectory = "model-line/${selected.substringAfterLast('/')}"
        val markerRoot = SelectedStorageClient.parseBlobUri(prefix).key.trimEnd('/')
        assertThat(markerPrefixes)
          .containsExactly(
            "$markerRoot/$modelDirectory/$reportStart/",
            "$markerRoot/$modelDirectory/${reportStart.plusDays(1)}/",
          )
      } else {
        assertThat(markerPrefixes).isEmpty()
      }
    }
  }

  private class SingleWorkItemSubscriber(private val workItem: WorkItem) : QueueSubscriber {
    var acknowledged = false
      private set

    override fun <T : Message> subscribe(
      subscriptionId: String,
      parser: Parser<T>,
    ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> {
      check(subscriptionId == FULFILLMENT_QUEUE)
      val consumer =
        object : MessageConsumer {
          override fun ack() {
            acknowledged = true
          }

          override fun nack() {
            error("Fulfillment nacked ${workItem.name}")
          }
        }
      return Channel<QueueSubscriber.QueueMessage<T>>(1).apply {
        check(
          trySend(
              QueueSubscriber.QueueMessage(
                parser.parseFrom(workItem.toByteString()),
                workItem.name,
                consumer,
              )
            )
            .isSuccess
        )
        close()
      }
    }

    override fun close() {}
  }

  companion object {
    private const val FULFILLMENT_QUEUE = "operator-comparison-fulfillment"

    private fun LocalDate.atUtcMidnight() = atStartOfDay(ZoneOffset.UTC).toInstant()

    private fun LocalDate.toDate() = date {
      year = this@toDate.year
      month = this@toDate.monthValue
      day = this@toDate.dayOfMonth
    }

    private val COMPARISON_POPULATION_SPEC = populationSpec {
      val demographics =
        listOf(
          Common.Gender.MALE to Common.AgeGroup.YEARS_18_TO_34,
          Common.Gender.MALE to Common.AgeGroup.YEARS_35_TO_54,
          Common.Gender.MALE to Common.AgeGroup.YEARS_55_PLUS,
          Common.Gender.FEMALE to Common.AgeGroup.YEARS_18_TO_34,
          Common.Gender.FEMALE to Common.AgeGroup.YEARS_35_TO_54,
          Common.Gender.FEMALE to Common.AgeGroup.YEARS_55_PLUS,
        )
      for ((index, demographic) in demographics.withIndex()) {
        subpopulations +=
          PopulationSpecKt.subPopulation {
            attributes +=
              Any.pack(
                common {
                  gender = demographic.first
                  ageGroup = demographic.second
                  usState = Common.UsState.CALIFORNIA
                }
              )
            vidRanges +=
              PopulationSpecKt.vidRange {
                startVid = 10_000L + index * 100L
                endVidInclusive = startVid + 99L
              }
          }
      }
    }
    private val PRIVACY_PARAMS =
      MetricSpecConfigKt.differentialPrivacyParams {
        epsilon = 1.0
        delta = 1e-15
      }
    private val COMPARISON_METRIC_SPEC_CONFIG = metricSpecConfig {
      reachParams =
        MetricSpecConfigKt.reachParams {
          multipleDataProviderParams =
            MetricSpecConfigKt.samplingAndPrivacyParams {
              privacyParams = PRIVACY_PARAMS
              vidSamplingInterval =
                MetricSpecConfigKt.vidSamplingInterval {
                  fixedStart =
                    MetricSpecConfigKt.VidSamplingIntervalKt.fixedStart {
                      start = 0.0f
                      width = 1.0f
                    }
                }
            }
          singleDataProviderParams = multipleDataProviderParams
        }

      reachAndFrequencyParams =
        MetricSpecConfigKt.reachAndFrequencyParams {
          multipleDataProviderParams =
            MetricSpecConfigKt.reachAndFrequencySamplingAndPrivacyParams {
              reachPrivacyParams = PRIVACY_PARAMS
              frequencyPrivacyParams = PRIVACY_PARAMS
              vidSamplingInterval =
                MetricSpecConfigKt.vidSamplingInterval {
                  fixedStart =
                    MetricSpecConfigKt.VidSamplingIntervalKt.fixedStart {
                      start = 0.0f
                      width = 1.0f
                    }
                }
            }
          singleDataProviderParams = multipleDataProviderParams
          maximumFrequency = 10
        }

      impressionCountParams =
        MetricSpecConfigKt.impressionCountParams {
          params =
            MetricSpecConfigKt.samplingAndPrivacyParams {
              privacyParams = PRIVACY_PARAMS
              vidSamplingInterval =
                MetricSpecConfigKt.vidSamplingInterval {
                  fixedStart =
                    MetricSpecConfigKt.VidSamplingIntervalKt.fixedStart {
                      start = 0.0f
                      width = 1.0f
                    }
                }
            }
          maximumFrequencyPerUser = 60
        }

      watchDurationParams =
        MetricSpecConfigKt.watchDurationParams {
          params =
            MetricSpecConfigKt.samplingAndPrivacyParams {
              privacyParams = PRIVACY_PARAMS
              vidSamplingInterval =
                MetricSpecConfigKt.vidSamplingInterval {
                  fixedStart =
                    MetricSpecConfigKt.VidSamplingIntervalKt.fixedStart {
                      start = 0.0f
                      width = 1.0f
                    }
                }
            }
          maximumWatchDurationPerUser = com.google.protobuf.util.Durations.fromSeconds(4000)
        }

      populationCountParams =
        org.wfanet.measurement.config.reporting.MetricSpecConfig.PopulationCountParams
          .getDefaultInstance()
    }

    private val FIRST_DATE = LocalDate.of(2021, 3, 15)
    @get:ClassRule @JvmStatic val spannerEmulator = VidLabelingPipelineTestHarness.spannerEmulator
    @get:ClassRule
    @JvmStatic
    val reportingDatabaseProvider = PostgresDatabaseProviderRule(REPORTING_CHANGELOG_PATH)
    @get:ClassRule
    @JvmStatic
    val duchyDatabaseProvider = PostgresDatabaseProviderRule(DUCHY_CHANGELOG_PATH)
  }
}
