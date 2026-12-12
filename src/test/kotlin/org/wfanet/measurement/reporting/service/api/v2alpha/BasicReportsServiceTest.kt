/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.reporting.service.api.v2alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.UnknownFieldSet
import com.google.protobuf.duration
import com.google.protobuf.timestamp
import com.google.rpc.errorInfo
import com.google.type.DayOfWeek
import com.google.type.copy
import com.google.type.date
import com.google.type.dateTime
import com.google.type.interval
import com.google.type.timeZone
import io.grpc.Metadata
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.nio.file.Paths
import java.security.SecureRandom
import java.time.Clock
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import kotlin.random.Random
import kotlin.random.asKotlinRandom
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.never
import org.mockito.kotlin.spy
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.mockito.kotlin.wheneverBlocking
import org.wfanet.measurement.access.client.v1alpha.Authorization
import org.wfanet.measurement.access.client.v1alpha.TrustedPrincipalAuthInterceptor
import org.wfanet.measurement.access.client.v1alpha.testing.Authentication.withPrincipalAndScopes
import org.wfanet.measurement.access.client.v1alpha.testing.PrincipalMatcher.Companion.hasPrincipal
import org.wfanet.measurement.access.client.v1alpha.withTrustedPrincipalAuthentication
import org.wfanet.measurement.access.v1alpha.CheckPermissionsRequest
import org.wfanet.measurement.access.v1alpha.PermissionsGrpcKt
import org.wfanet.measurement.access.v1alpha.checkPermissionsResponse
import org.wfanet.measurement.access.v1alpha.copy
import org.wfanet.measurement.access.v1alpha.principal
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EnumerateValidModelLinesRequest
import org.wfanet.measurement.api.v2alpha.EnumerateValidModelLinesResponse
import org.wfanet.measurement.api.v2alpha.EventMessageDescriptor
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerCertificateKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.enumerateValidModelLinesRequest
import org.wfanet.measurement.api.v2alpha.enumerateValidModelLinesResponse
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedEvent
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.db.r2dbc.postgres.testing.PostgresDatabaseProviderRule
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.StatusExceptionSubject.Companion.assertThat
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.identity.RandomIdGenerator
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.config.reporting.ImpressionQualificationFilterConfig.ImpressionQualificationFilterSpec
import org.wfanet.measurement.config.reporting.ImpressionQualificationFilterConfigKt
import org.wfanet.measurement.config.reporting.ImpressionQualificationFilterConfigKt.EventTemplateFieldKt.fieldValue
import org.wfanet.measurement.config.reporting.ImpressionQualificationFilterConfigKt.impressionQualificationFilter
import org.wfanet.measurement.config.reporting.MetricSpecConfig
import org.wfanet.measurement.config.reporting.copy
import org.wfanet.measurement.config.reporting.impressionQualificationFilterConfig
import org.wfanet.measurement.config.reporting.measurementConsumerConfig
import org.wfanet.measurement.config.reporting.measurementConsumerConfigs
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.reporting.v2.AddProcessedResultValuesRequestKt
import org.wfanet.measurement.internal.reporting.v2.BasicReport as InternalBasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineImplBase as InternalBasicReportsCoroutineImplBase
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineStub as InternalBasicReportsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.CreateBasicReportRequest as InternalCreateBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.DimensionSpecKt as InternalDimensionSpecKt
import org.wfanet.measurement.internal.reporting.v2.EventTemplateFieldKt as InternalEventTemplateFieldKt
import org.wfanet.measurement.internal.reporting.v2.GetBasicReportRequest as InternalGetBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.ImpressionQualificationFilterSpec as InternalImpressionQualificationFilterSpec
import org.wfanet.measurement.internal.reporting.v2.ImpressionQualificationFiltersGrpcKt.ImpressionQualificationFiltersCoroutineStub as InternalImpressionQualificationFiltersCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageTokenKt
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequest as InternalListBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequestKt as InternalListBasicReportsRequestKt
import org.wfanet.measurement.internal.reporting.v2.ListMetricCalculationSpecsRequestKt
import org.wfanet.measurement.internal.reporting.v2.MeasurementConsumersGrpcKt.MeasurementConsumersCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpecKt
import org.wfanet.measurement.internal.reporting.v2.MetricCalculationSpecsGrpcKt.MetricCalculationSpecsCoroutineStub as InternalMetricCalculationSpecsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.MetricSpecKt
import org.wfanet.measurement.internal.reporting.v2.ReportResultsGrpcKt.ReportResultsCoroutineStub as InternalReportResultsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt.primitiveReportingSetBasis
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt.weightedSubsetUnion
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResult
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt.NoisyMetricSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt.ReportingWindowResultKt.NoisyReportResultValuesKt.noisyMetricSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt.reportingWindow
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt.reportingWindowEntry
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt.reportingWindowResult
import org.wfanet.measurement.internal.reporting.v2.ReportingSetsGrpcKt.ReportingSetsCoroutineStub as InternalReportingSetsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ReportingUnitKt as InternalReportingUnitKt
import org.wfanet.measurement.internal.reporting.v2.ResultGroupKt as InternalResultGroupKt
import org.wfanet.measurement.internal.reporting.v2.ResultGroupKt.MetricSetKt.basicMetricSet
import org.wfanet.measurement.internal.reporting.v2.ResultGroupMetricSpecKt as InternalResultGroupMetricSpecKt
import org.wfanet.measurement.internal.reporting.v2.SetExternalReportIdRequest
import org.wfanet.measurement.internal.reporting.v2.StreamReportingSetsRequestKt
import org.wfanet.measurement.internal.reporting.v2.addProcessedResultValuesRequest
import org.wfanet.measurement.internal.reporting.v2.basicReport as internalBasicReport
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.basicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.batchCreateReportingSetResultsRequest
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.createBasicReportRequest as internalCreateBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.createReportResultRequest
import org.wfanet.measurement.internal.reporting.v2.createReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.createReportingSetResultRequest
import org.wfanet.measurement.internal.reporting.v2.dataProviderKey
import org.wfanet.measurement.internal.reporting.v2.dimensionSpec as internalDimensionSpec
import org.wfanet.measurement.internal.reporting.v2.eventFilter as internalEventFilter
import org.wfanet.measurement.internal.reporting.v2.eventTemplateField as internalEventTemplateField
import org.wfanet.measurement.internal.reporting.v2.failBasicReportRequest as internalFailBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.getBasicReportRequest as internalGetBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.getMetricCalculationSpecRequest
import org.wfanet.measurement.internal.reporting.v2.impressionQualificationFilter as internalImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.impressionQualificationFilterSpec as internalImpressionQualificationFilterSpec
import org.wfanet.measurement.internal.reporting.v2.insertBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsRequest as internalListBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsResponse as internalListBasicReportsResponse
import org.wfanet.measurement.internal.reporting.v2.listMetricCalculationSpecsRequest
import org.wfanet.measurement.internal.reporting.v2.listReportComputationsRequest
import org.wfanet.measurement.internal.reporting.v2.measurementConsumer
import org.wfanet.measurement.internal.reporting.v2.metricCalculationSpec as internalMetricCalculationSpec
import org.wfanet.measurement.internal.reporting.v2.metricFrequencySpec as internalMetricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.metricSpec
import org.wfanet.measurement.internal.reporting.v2.reportResult
import org.wfanet.measurement.internal.reporting.v2.reportingImpressionQualificationFilter as internalReportingImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.reportingInterval as internalReportingInterval
import org.wfanet.measurement.internal.reporting.v2.reportingSet as internalReportingSet
import org.wfanet.measurement.internal.reporting.v2.reportingSetResult
import org.wfanet.measurement.internal.reporting.v2.reportingUnit as internalReportingUnit
import org.wfanet.measurement.internal.reporting.v2.resultGroup as internalResultGroup
import org.wfanet.measurement.internal.reporting.v2.resultGroupMetricSpec as internalResultGroupMetricSpec
import org.wfanet.measurement.internal.reporting.v2.resultGroupSpec as internalResultGroupSpec
import org.wfanet.measurement.internal.reporting.v2.setExternalReportIdRequest
import org.wfanet.measurement.internal.reporting.v2.streamReportingSetsRequest
import org.wfanet.measurement.reporting.deploy.v2.common.service.ImpressionQualificationFiltersService
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.SpannerBasicReportsService
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.SpannerReportResultsService
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresMeasurementConsumersService
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresMetricCalculationSpecsService
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresReportingSetsService
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata as PostgresSchemata
import org.wfanet.measurement.reporting.service.api.BasicReportModelLineMismatchException
import org.wfanet.measurement.reporting.service.api.Errors
import org.wfanet.measurement.reporting.service.internal.ImpressionQualificationFilterMapping
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.BasicReportsGrpcKt.BasicReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.CreateBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.CreateReportRequest
import org.wfanet.measurement.reporting.v2alpha.DimensionSpec
import org.wfanet.measurement.reporting.v2alpha.DimensionSpecKt
import org.wfanet.measurement.reporting.v2alpha.EventTemplateFieldKt
import org.wfanet.measurement.reporting.v2alpha.ListBasicReportsRequestKt
import org.wfanet.measurement.reporting.v2alpha.MediaType
import org.wfanet.measurement.reporting.v2alpha.Report
import org.wfanet.measurement.reporting.v2alpha.ReportKt
import org.wfanet.measurement.reporting.v2alpha.ReportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.ReportingImpressionQualificationFilterKt
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineImplBase
import org.wfanet.measurement.reporting.v2alpha.ReportsGrpcKt.ReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ResultGroupKt
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.basicReport
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.createBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.createReportRequest
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.eventFilter
import org.wfanet.measurement.reporting.v2alpha.eventTemplateField
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.impressionQualificationFilterSpec
import org.wfanet.measurement.reporting.v2alpha.listBasicReportsRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.report
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.reportingInterval
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroup
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

@RunWith(JUnit4::class)
class BasicReportsServiceTest {
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.REPORTING_CHANGELOG_PATH)

  private val permissionsServiceMock: PermissionsGrpcKt.PermissionsCoroutineImplBase = mockService {
    // Grant all permissions for PRINCIPAL.
    onBlocking { checkPermissions(hasPrincipal(PRINCIPAL.name)) } doAnswer
      { invocation ->
        val request: CheckPermissionsRequest = invocation.getArgument(0)
        checkPermissionsResponse { permissions += request.permissionsList }
      }
  }

  private val reportsServiceMock: ReportsCoroutineImplBase = mockService {
    onBlocking { createReport(any()) } doAnswer
      { invocation ->
        val request: CreateReportRequest = invocation.getArgument(0)
        val parentKey = checkNotNull(MeasurementConsumerKey.fromName(request.parent))
        report { name = ReportKey(parentKey, request.reportId).toName() }
      }
  }

  private val modelLinesServiceMock: ModelLinesCoroutineImplBase = mockService {
    onBlocking { enumerateValidModelLines(any()) }
      .thenReturn(enumerateValidModelLinesResponse { modelLines += ModelLine.getDefaultInstance() })
  }

  private val postgresDatabaseClient by lazy { postgresDatabaseProvider.createDatabase() }

  private lateinit var internalBasicReportsServiceImpl: SpannerBasicReportsService

  val grpcTestServerRule = GrpcTestServerRule {
    val spannerDatabaseClient = spannerDatabase.databaseClient
    val idGenerator = RandomIdGenerator(Clock.systemUTC(), Random(1))

    addService(permissionsServiceMock)
    addService(reportsServiceMock)
    internalBasicReportsServiceImpl =
      spy(
        SpannerBasicReportsService(
          spannerDatabaseClient,
          postgresDatabaseClient,
          IMPRESSION_QUALIFICATION_FILTER_MAPPING,
          validateInsertBasicReport = true,
        )
      )
    addService(internalBasicReportsServiceImpl)
    addService(
      SpannerReportResultsService(
        spannerDatabaseClient,
        IMPRESSION_QUALIFICATION_FILTER_MAPPING,
        clock = Clock.systemUTC(),
      )
    )
    addService(PostgresMeasurementConsumersService(idGenerator, postgresDatabaseClient))
    addService(PostgresMetricCalculationSpecsService(idGenerator, postgresDatabaseClient))
    addService(
      PostgresReportingSetsService(
        idGenerator,
        postgresDatabaseClient,
        validateCreateReportingSet = true,
      )
    )
    addService(ImpressionQualificationFiltersService(IMPRESSION_QUALIFICATION_FILTER_MAPPING))
    addService(modelLinesServiceMock)
  }

  @get:Rule
  val serverRuleChain: TestRule = chainRulesSequentially(spannerDatabase, grpcTestServerRule)

  private lateinit var authorization: Authorization
  private lateinit var measurementConsumersService: MeasurementConsumersCoroutineStub
  private lateinit var internalImpressionQualificationFiltersService:
    InternalImpressionQualificationFiltersCoroutineStub
  private lateinit var internalMetricCalculationSpecsService:
    InternalMetricCalculationSpecsCoroutineStub
  private lateinit var internalReportingSetsService: InternalReportingSetsCoroutineStub
  private lateinit var internalBasicReportsService: InternalBasicReportsCoroutineStub
  private lateinit var internalReportResultsService: InternalReportResultsCoroutineStub
  private lateinit var reportsService: ReportsCoroutineStub
  private lateinit var modelLinesService: ModelLinesCoroutineStub

  private lateinit var service: BasicReportsService
  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var spanExporter: InMemorySpanExporter

  @Before
  fun initService() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    measurementConsumersService = MeasurementConsumersCoroutineStub(grpcTestServerRule.channel)
    internalImpressionQualificationFiltersService =
      InternalImpressionQualificationFiltersCoroutineStub(grpcTestServerRule.channel)
    internalMetricCalculationSpecsService =
      InternalMetricCalculationSpecsCoroutineStub(grpcTestServerRule.channel)
    internalReportingSetsService = InternalReportingSetsCoroutineStub(grpcTestServerRule.channel)
    internalBasicReportsService = InternalBasicReportsCoroutineStub(grpcTestServerRule.channel)
    internalReportResultsService = InternalReportResultsCoroutineStub(grpcTestServerRule.channel)
    reportsService = ReportsCoroutineStub(grpcTestServerRule.channel)
    modelLinesService = ModelLinesCoroutineStub(grpcTestServerRule.channel)
    authorization =
      Authorization(PermissionsGrpcKt.PermissionsCoroutineStub(grpcTestServerRule.channel))

    service =
      BasicReportsService(
        internalBasicReportsService,
        internalImpressionQualificationFiltersService,
        internalReportingSetsService,
        internalMetricCalculationSpecsService,
        reportsService,
        modelLinesService,
        TEST_EVENT_DESCRIPTOR,
        METRIC_SPEC_CONFIG,
        SecureRandom().asKotlinRandom(),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        defaultReportStartHour = null,
        baseExternalImpressionQualificationFilterIds = emptyList(),
        enableReportingSetReportingUnitComponents = true,
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = emptySet(),
      )
  }

  @After
  fun cleanupTelemetry() {
    openTelemetry.close()
  }

  @Test
  fun `createBasicReport returns basic report`(): Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val campaignGroup =
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        impressionQualificationFilter =
          ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId).toName()
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        custom =
          ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
            filterSpec += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          populationSize = true
          reportingUnit =
            ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
              nonCumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                  kPlusReach = 5
                  percentKPlusReach = true
                  averageFrequency = true
                  impressions = true
                  grps = true
                }
              cumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                }
              stackedIncrementalReach = false
            }
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                  kPlusReach = 5
                  percentKPlusReach = true
                  averageFrequency = true
                  impressions = true
                  grps = true
                }
              cumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                }
              nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
            }
        }
      }
    }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(response)
      .ignoringFields(BasicReport.CREATE_TIME_FIELD_NUMBER)
      .isEqualTo(
        basicReport.copy {
          name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
          campaignGroupDisplayName = campaignGroup.displayName
          state = BasicReport.State.RUNNING
          effectiveCampaignGroup = this.campaignGroup
          reportingInterval =
            basicReport.reportingInterval.copy {
              effectiveReportStart = basicReport.reportingInterval.reportStart
            }
          effectiveImpressionQualificationFilters += basicReport.impressionQualificationFiltersList
        }
      )
    assertThat(response.createTime.seconds).isAtLeast(1)
  }

  /**
   * Creates a primitive [ReportingSet] component (empty `campaign_group`) with a single EventGroup,
   * returning its resource name.
   */
  private suspend fun createPrimitiveReportingSet(
    measurementConsumerKey: MeasurementConsumerKey,
    externalReportingSetId: String,
    cmmsDataProviderId: String,
    cmmsEventGroupId: String,
  ): String {
    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  this.cmmsDataProviderId = cmmsDataProviderId
                  this.cmmsEventGroupId = cmmsEventGroupId
                }
            }
        }
        this.externalReportingSetId = externalReportingSetId
      }
    )
    return ReportingSetKey(measurementConsumerKey, externalReportingSetId).toName()
  }

  /**
   * Builds a [CreateBasicReportRequest] whose [reportingUnit] has ReportingSet components (empty
   * `campaign_group`).
   */
  private fun reportingSetComponentBasicReportRequest(
    measurementConsumerKey: MeasurementConsumerKey,
    basicReportId: String,
    componentNames: List<String>,
  ): CreateBasicReportRequest {
    val resultGroupSpec =
      BASIC_REPORT.resultGroupSpecsList.single().copy {
        reportingUnit = reportingUnit { components += componentNames }
      }
    return createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      // campaign_group intentionally left empty (server synthesizes it).
      this.basicReport =
        BASIC_REPORT.copy {
          resultGroupSpecs.clear()
          resultGroupSpecs += resultGroupSpec
        }
      this.basicReportId = basicReportId
    }
  }

  @Test
  fun `createBasicReport synthesizes campaign group for ReportingSet reporting units`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      // Two primitive ReportingSet components with disjoint DataProvider sets.
      val reportingSetComponent1 =
        createPrimitiveReportingSet(measurementConsumerKey, "reportingset1", "dp1", "eg1")
      val reportingSetComponent2 =
        createPrimitiveReportingSet(measurementConsumerKey, "reportingset2", "dp2", "eg2")

      val request =
        reportingSetComponentBasicReportRequest(
          measurementConsumerKey,
          "a1234",
          listOf(reportingSetComponent1, reportingSetComponent2),
        )

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      // campaign_group is empty; the server-synthesized campaign group is surfaced only via
      // effective_campaign_group.
      assertThat(response.campaignGroup).isEmpty()
      assertThat(response.effectiveCampaignGroup).isNotEmpty()

      // The synthesized campaign group is a primitive, self-referencing ReportingSet whose
      // EventGroups are the union of the components' EventGroups.
      val synthesizedKey = checkNotNull(ReportingSetKey.fromName(response.effectiveCampaignGroup))
      val synthesized =
        internalReportingSetsService
          .batchGetReportingSets(
            batchGetReportingSetsRequest {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalReportingSetIds += synthesizedKey.reportingSetId
            }
          )
          .reportingSetsList
          .single()
      assertThat(synthesized.externalCampaignGroupId).isEqualTo(synthesizedKey.reportingSetId)
      assertThat(synthesized.primitive.eventGroupKeysList)
        .containsExactly(
          ReportingSetKt.PrimitiveKt.eventGroupKey {
            cmmsDataProviderId = "dp1"
            cmmsEventGroupId = "eg1"
          },
          ReportingSetKt.PrimitiveKt.eventGroupKey {
            cmmsDataProviderId = "dp2"
            cmmsEventGroupId = "eg2"
          },
        )

      // The created internal Report buckets metrics by the ReportingSet components themselves (and
      // mints the union composite referencing them, exercising the empty-campaign_group composite
      // path).
      val createReportRequest =
        argumentCaptor { verify(reportsServiceMock).createReport(capture()) }.firstValue
      assertThat(createReportRequest.report.reportingMetricEntriesList.map { it.key })
        .containsAtLeast(reportingSetComponent1, reportingSetComponent2)
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT for ReportingSet reporting units when disabled`():
    Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val reportingSetComponent1 =
      createPrimitiveReportingSet(measurementConsumerKey, "reportingset1", "dp1", "eg1")
    val reportingSetComponent2 =
      createPrimitiveReportingSet(measurementConsumerKey, "reportingset2", "dp2", "eg2")
    val request =
      reportingSetComponentBasicReportRequest(
        measurementConsumerKey,
        "a1234",
        listOf(reportingSetComponent1, reportingSetComponent2),
      )

    // A service with the ReportingSet ReportingUnit component feature disabled rejects the empty
    // campaign_group (equivalent to the pre-feature "campaign_group required" behavior).
    val serviceWithFeatureDisabled =
      BasicReportsService(
        internalBasicReportsService,
        internalImpressionQualificationFiltersService,
        internalReportingSetsService,
        internalMetricCalculationSpecsService,
        reportsService,
        modelLinesService,
        TEST_EVENT_DESCRIPTOR,
        METRIC_SPEC_CONFIG,
        SecureRandom().asKotlinRandom(),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        defaultReportStartHour = null,
        baseExternalImpressionQualificationFilterIds = emptyList(),
        enableReportingSetReportingUnitComponents = false,
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = emptySet(),
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          serviceWithFeatureDisabled.createBasicReport(request)
        }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createBasicReport reuses the synthesized campaign group for identical components`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )
      val reportingSetComponent1 =
        createPrimitiveReportingSet(measurementConsumerKey, "reportingset1", "dp1", "eg1")
      val reportingSetComponent2 =
        createPrimitiveReportingSet(measurementConsumerKey, "reportingset2", "dp2", "eg2")
      val componentNames = listOf(reportingSetComponent1, reportingSetComponent2)

      val firstResponse =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.createBasicReport(
            reportingSetComponentBasicReportRequest(measurementConsumerKey, "a1234", componentNames)
          )
        }
      val secondResponse =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.createBasicReport(
            reportingSetComponentBasicReportRequest(measurementConsumerKey, "a5678", componentNames)
          )
        }

      assertThat(secondResponse.effectiveCampaignGroup)
        .isEqualTo(firstResponse.effectiveCampaignGroup)
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when components mix DataProvider and ReportingSet`():
    Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )
    val reportingSetComponent =
      createPrimitiveReportingSet(measurementConsumerKey, "reportingset1", "dp1", "eg1")

    val request =
      reportingSetComponentBasicReportRequest(
        measurementConsumerKey,
        "a1234",
        listOf(DATA_PROVIDER_KEY.toName(), reportingSetComponent),
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }
    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createBasicReport buckets distinctly when ReportingSets share a DataProvider set`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )
      // Two primitive ReportingSet components that resolve to the SAME DataProvider set ({dp1}) but
      // contain different EventGroups. The report post-processor keys each measured set by its
      // primitive ReportingSet id (not by DataProvider combination), so these do not collide and
      // must be accepted as two distinct custom-group buckets.
      val reportingSetComponent1 =
        createPrimitiveReportingSet(measurementConsumerKey, "reportingset1", "dp1", "eg1")
      val reportingSetComponent2 =
        createPrimitiveReportingSet(measurementConsumerKey, "reportingset2", "dp1", "eg2")

      val request =
        reportingSetComponentBasicReportRequest(
          measurementConsumerKey,
          "a1234",
          listOf(reportingSetComponent1, reportingSetComponent2),
        )

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response.campaignGroup).isEmpty()
      assertThat(response.effectiveCampaignGroup).isNotEmpty()

      // The synthesized campaign group's EventGroups are the union of the two components' (both on
      // dp1 but distinct event groups).
      val synthesizedKey = checkNotNull(ReportingSetKey.fromName(response.effectiveCampaignGroup))
      val synthesized =
        internalReportingSetsService
          .batchGetReportingSets(
            batchGetReportingSetsRequest {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalReportingSetIds += synthesizedKey.reportingSetId
            }
          )
          .reportingSetsList
          .single()
      assertThat(synthesized.primitive.eventGroupKeysList)
        .containsExactly(
          ReportingSetKt.PrimitiveKt.eventGroupKey {
            cmmsDataProviderId = "dp1"
            cmmsEventGroupId = "eg1"
          },
          ReportingSetKt.PrimitiveKt.eventGroupKey {
            cmmsDataProviderId = "dp1"
            cmmsEventGroupId = "eg2"
          },
        )

      // The two same-DataProvider components remain distinct metric buckets (keyed by
      // ReportingSet).
      val createReportRequest =
        argumentCaptor { verify(reportsServiceMock).createReport(capture()) }.firstValue
      assertThat(createReportRequest.report.reportingMetricEntriesList.map { it.key })
        .containsAtLeast(reportingSetComponent1, reportingSetComponent2)
    }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when a ReportingSet does not exist`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val request =
        reportingSetComponentBasicReportRequest(
          measurementConsumerKey,
          "a1234",
          listOf(ReportingSetKey(measurementConsumerKey, "nonexistent").toName()),
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }
      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when a ReportingSet is composite`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      // A primitive ReportingSet plus a composite (UNION) ReportingSet referencing it. Composite
      // components are rejected: ReportingSet components must be primitive.
      createPrimitiveReportingSet(measurementConsumerKey, "primitive1", "dp1", "eg1")
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            composite =
              ReportingSetKt.setExpression {
                operation = ReportingSet.SetExpression.Operation.UNION
                lhs =
                  ReportingSetKt.SetExpressionKt.operand { externalReportingSetId = "primitive1" }
              }
            weightedSubsetUnions +=
              ReportingSetKt.weightedSubsetUnion {
                primitiveReportingSetBases +=
                  ReportingSetKt.primitiveReportingSetBasis {
                    externalReportingSetId = "primitive1"
                  }
                binaryRepresentation = 1
                weight = 1
              }
          }
          externalReportingSetId = "compositegroup"
        }
      )

      val request =
        reportingSetComponentBasicReportRequest(
          measurementConsumerKey,
          "a1234",
          listOf(ReportingSetKey(measurementConsumerKey, "compositegroup").toName()),
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }
      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting unit exceeds component cap`():
    Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    // 26 components exceeds the cap of 25. The cap is enforced during request validation, before
    // any ReportingSet is resolved, so the components need not exist.
    val componentNames =
      (1..26).map { ReportingSetKey(measurementConsumerKey, "reportingset$it").toName() }
    val request =
      reportingSetComponentBasicReportRequest(measurementConsumerKey, "a1234", componentNames)

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }
    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createBasicReport creates report and persists its report id`(): Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          externalCampaignGroupId = campaignGroupKey.reportingSetId
          displayName = "displayName"
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                  cmmsEventGroupId = "1235"
                }
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                  cmmsEventGroupId = "1235"
                }
            }
        }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        impressionQualificationFilter =
          ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId).toName()
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit {
          components += DATA_PROVIDER_KEY.toName()
          components += DATA_PROVIDER_KEY.toName() + "b"
        }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          populationSize = true
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
            }
        }
      }
    }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    val createdReportingSets =
      internalReportingSetsService
        .streamReportingSets(
          streamReportingSetsRequest {
            filter =
              StreamReportingSetsRequestKt.filter {
                cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              }
          }
        )
        .toList()
        .filter { it.externalReportingSetId != campaignGroupKey.reportingSetId }

    val primitiveReportingSet1 =
      createdReportingSets.first {
        it.primitive.eventGroupKeysList.first() ==
          ReportingSetKt.PrimitiveKt.eventGroupKey {
            cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
            cmmsEventGroupId = "1235"
          }
      }

    val primitiveReportingSet2 =
      createdReportingSets.first {
        it.primitive.eventGroupKeysList.last() ==
          ReportingSetKt.PrimitiveKt.eventGroupKey {
            cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
            cmmsEventGroupId = "1235"
          }
      }

    val createdMetricCalculationSpecs =
      internalMetricCalculationSpecsService
        .listMetricCalculationSpecs(
          listMetricCalculationSpecsRequest {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            limit = 50
          }
        )
        .metricCalculationSpecsList

    val nonCumulativeMetricCalculationSpec =
      createdMetricCalculationSpecs.first { it.details.hasTrailingWindow() }

    val cumulativeMetricCalculationSpec =
      createdMetricCalculationSpecs.first {
        it.details.hasMetricFrequencySpec() && !it.details.hasTrailingWindow()
      }

    val populationMetricCalculationSpec =
      createdMetricCalculationSpecs.first {
        !(it.details.hasMetricFrequencySpec() || it.details.hasTrailingWindow())
      }

    val createReportRequest =
      argumentCaptor { verify(reportsServiceMock).createReport(capture()) }.firstValue

    assertThat(createReportRequest)
      .ignoringRepeatedFieldOrder()
      .ignoringFields(
        CreateReportRequest.REPORT_ID_FIELD_NUMBER,
        CreateReportRequest.REQUEST_ID_FIELD_NUMBER,
      )
      .isEqualTo(
        createReportRequest {
          parent = request.parent
          report = report {
            this.basicReport =
              BasicReportKey(measurementConsumerKey.measurementConsumerId, request.basicReportId)
                .toName()
            reportingMetricEntries +=
              ReportKt.reportingMetricEntry {
                key =
                  ReportingSetKey(
                      measurementConsumerKey,
                      primitiveReportingSet1.externalReportingSetId,
                    )
                    .toName()
                value =
                  ReportKt.reportingMetricCalculationSpec {
                    metricCalculationSpecs +=
                      MetricCalculationSpecKey(
                          measurementConsumerKey,
                          populationMetricCalculationSpec.externalMetricCalculationSpecId,
                        )
                        .toName()
                    metricCalculationSpecs +=
                      MetricCalculationSpecKey(
                          measurementConsumerKey,
                          nonCumulativeMetricCalculationSpec.externalMetricCalculationSpecId,
                        )
                        .toName()
                    metricCalculationSpecs +=
                      MetricCalculationSpecKey(
                          measurementConsumerKey,
                          cumulativeMetricCalculationSpec.externalMetricCalculationSpecId,
                        )
                        .toName()
                  }
              }
            reportingMetricEntries +=
              ReportKt.reportingMetricEntry {
                key =
                  ReportingSetKey(
                      measurementConsumerKey,
                      primitiveReportingSet2.externalReportingSetId,
                    )
                    .toName()
                value =
                  ReportKt.reportingMetricCalculationSpec {
                    metricCalculationSpecs +=
                      MetricCalculationSpecKey(
                          measurementConsumerKey,
                          nonCumulativeMetricCalculationSpec.externalMetricCalculationSpecId,
                        )
                        .toName()
                    metricCalculationSpecs +=
                      MetricCalculationSpecKey(
                          measurementConsumerKey,
                          cumulativeMetricCalculationSpec.externalMetricCalculationSpecId,
                        )
                        .toName()
                  }
              }
            reportingInterval =
              ReportKt.reportingInterval {
                reportStart = dateTime {
                  year = 2025
                  month = 7
                  day = 3
                  hours = 5
                  timeZone = timeZone { id = "America/Los_Angeles" }
                }
                reportEnd = date {
                  year = 2026
                  month = 1
                  day = 5
                }
              }
          }
        }
      )

    assertThat(createReportRequest.reportId).isNotEmpty()
    assertThat(createReportRequest.requestId).isNotEmpty()

    val internalBasicReport =
      internalBasicReportsService.getBasicReport(
        internalGetBasicReportRequest {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          externalBasicReportId = request.basicReportId
        }
      )

    assertThat(internalBasicReport.externalReportId).isEqualTo(createReportRequest.reportId)
    assertThat(internalBasicReport.createReportRequestId).isEqualTo(createReportRequest.requestId)
  }

  @Test
  fun `createBasicReport creates only 1 basic report when request id is repeated`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport = BASIC_REPORT.copy { this.campaignGroup = campaignGroupKey.toName() }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
        requestId = UUID.randomUUID().toString()
      }

      val createdBasicReport =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      val repeatedBasicReport =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.listBasicReports(
            listBasicReportsRequest { parent = measurementConsumerKey.toName() }
          )
        }

      assertThat(response.basicReportsList).hasSize(1)
      assertThat(repeatedBasicReport.name).isEqualTo(createdBasicReport.name)
      // The repeated request does not create a second Report.
      verify(reportsServiceMock, times(1)).createReport(any())
    }

  @Test
  fun `createBasicReport links the original Report when retrying a lost create response`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )
      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
        basicReportId = "retry-report"
        requestId = UUID.randomUUID().toString()
      }

      val reportsByRequestId = mutableMapOf<String, Report>()
      val createReportRequests = mutableListOf<CreateReportRequest>()
      wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
        { invocation ->
          val createRequest: CreateReportRequest = invocation.getArgument(0)
          createReportRequests += createRequest
          val savedReport =
            reportsByRequestId.getOrPut(createRequest.requestId) {
              createRequest.report.copy {
                name = ReportKey(measurementConsumerKey, createRequest.reportId).toName()
              }
            }
          if (createReportRequests.size == 1) {
            throw Status.UNAVAILABLE.withDescription("Response lost after Report creation")
              .asRuntimeException()
          }
          savedReport
        }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }
      assertThat(exception).status().code().isEqualTo(Status.Code.INTERNAL)
      val getInternalRequest = internalGetBasicReportRequest {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        externalBasicReportId = request.basicReportId
      }
      val interruptedBasicReport = internalBasicReportsService.getBasicReport(getInternalRequest)
      assertThat(interruptedBasicReport.state).isEqualTo(InternalBasicReport.State.CREATED)
      assertThat(interruptedBasicReport.externalReportId).isEmpty()
      assertThat(reportsByRequestId).hasSize(1)

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      val persistedBasicReport = internalBasicReportsService.getBasicReport(getInternalRequest)
      assertThat(createReportRequests).hasSize(2)
      assertThat(createReportRequests[1].requestId).isEqualTo(createReportRequests[0].requestId)
      assertThat(createReportRequests[1].reportId).isNotEqualTo(createReportRequests[0].reportId)
      assertThat(reportsByRequestId).hasSize(1)
      assertThat(response.state).isEqualTo(BasicReport.State.RUNNING)
      assertThat(persistedBasicReport.state).isEqualTo(InternalBasicReport.State.REPORT_CREATED)
      assertThat(persistedBasicReport.externalReportId).isEqualTo(createReportRequests[0].reportId)
      val span = spanExporter.finishedSpanItems.last { it.name == "reporting.basic_report.create" }
      assertThat(span.attributes.get(ReportTraceAttributes.REPORT_NAME))
        .isEqualTo(reportsByRequestId.values.single().name)
    }

  @Test
  fun `createBasicReport throws ABORTED when request id is repeated after BasicReport failed`():
    Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          externalCampaignGroupId = campaignGroupKey.reportingSetId
          displayName = "displayName"
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                  cmmsEventGroupId = "1235"
                }
            }
        }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { this.campaignGroup = campaignGroupKey.toName() }
      basicReportId = "a1234"
      requestId = UUID.randomUUID().toString()
    }

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
    internalBasicReportsService.failBasicReport(
      internalFailBasicReportRequest {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        externalBasicReportId = request.basicReportId
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.ABORTED)
    // No second Report is created for the failed BasicReport.
    verify(reportsServiceMock, times(1)).createReport(any())

    val retrievedBasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.getBasicReport(
          getBasicReportRequest {
            name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
          }
        )
      }
    assertThat(retrievedBasicReport.state).isEqualTo(BasicReport.State.FAILED)
  }

  @Test
  fun `createBasicReport does not overwrite report_start when default exists`(): Unit =
    runBlocking {
      service =
        BasicReportsService(
          internalBasicReportsService,
          internalImpressionQualificationFiltersService,
          internalReportingSetsService,
          internalMetricCalculationSpecsService,
          reportsService,
          modelLinesService,
          TEST_EVENT_DESCRIPTOR,
          METRIC_SPEC_CONFIG,
          SecureRandom().asKotlinRandom(),
          authorization,
          MEASUREMENT_CONSUMER_CONFIGS,
          defaultReportStartHour =
            BasicReportsService.ZonedHour(hour = 5, zoneId = ZoneId.of("America/Los_Angeles")),
          baseExternalImpressionQualificationFilterIds = emptyList(),
          multimeasurementBasicReportsEnabled = false,
          multimeasurementBasicReportsMeasurementConsumers = emptySet(),
        )

      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport =
        BASIC_REPORT.copy {
          this.campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            BASIC_REPORT.reportingInterval.copy {
              reportStart = BASIC_REPORT.reportingInterval.reportStart.copy { clearHours() }
            }
        }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val createdBasicReport =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(createdBasicReport.reportingInterval.effectiveReportStart)
        .isEqualTo(BASIC_REPORT.reportingInterval.reportStart.copy { clearHours() })
    }

  @Test
  fun `createBasicReport doesn't require time when default exists`(): Unit = runBlocking {
    service =
      BasicReportsService(
        internalBasicReportsService,
        internalImpressionQualificationFiltersService,
        internalReportingSetsService,
        internalMetricCalculationSpecsService,
        reportsService,
        modelLinesService,
        TEST_EVENT_DESCRIPTOR,
        METRIC_SPEC_CONFIG,
        SecureRandom().asKotlinRandom(),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        defaultReportStartHour =
          BasicReportsService.ZonedHour(hour = 5, zoneId = ZoneId.of("America/Los_Angeles")),
        baseExternalImpressionQualificationFilterIds = emptyList(),
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = emptySet(),
      )

    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          externalCampaignGroupId = campaignGroupKey.reportingSetId
          displayName = "displayName"
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                  cmmsEventGroupId = "1235"
                }
            }
        }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val basicReport =
      BASIC_REPORT.copy {
        this.campaignGroup = campaignGroupKey.toName()
        reportingInterval =
          BASIC_REPORT.reportingInterval.copy {
            clearReportStart()
            reportStartDate = date {
              year = BASIC_REPORT.reportingInterval.reportStart.year
              month = BASIC_REPORT.reportingInterval.reportStart.month
              day = BASIC_REPORT.reportingInterval.reportStart.day
            }
          }
      }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val createdBasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(createdBasicReport.reportingInterval.effectiveReportStart)
      .isEqualTo(
        BASIC_REPORT.reportingInterval.reportStart.copy {
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
      )
  }

  @Test
  fun `createBasicReport returns basic report with default containing utc_offset`(): Unit =
    runBlocking {
      service =
        BasicReportsService(
          internalBasicReportsService,
          internalImpressionQualificationFiltersService,
          internalReportingSetsService,
          internalMetricCalculationSpecsService,
          reportsService,
          modelLinesService,
          TEST_EVENT_DESCRIPTOR,
          METRIC_SPEC_CONFIG,
          SecureRandom().asKotlinRandom(),
          authorization,
          MEASUREMENT_CONSUMER_CONFIGS,
          defaultReportStartHour =
            BasicReportsService.ZonedHour(hour = 5, zoneId = ZoneOffset.ofTotalSeconds(14400)),
          baseExternalImpressionQualificationFilterIds = emptyList(),
          multimeasurementBasicReportsEnabled = false,
          multimeasurementBasicReportsMeasurementConsumers = emptySet(),
        )

      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport =
        BASIC_REPORT.copy {
          this.campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            BASIC_REPORT.reportingInterval.copy {
              clearReportStart()
              reportStartDate = date {
                year = BASIC_REPORT.reportingInterval.reportStart.year
                month = BASIC_REPORT.reportingInterval.reportStart.month
                day = BASIC_REPORT.reportingInterval.reportStart.day
              }
            }
        }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val createdBasicReport =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(createdBasicReport.reportingInterval.effectiveReportStart)
        .isEqualTo(
          BASIC_REPORT.reportingInterval.reportStart.copy {
            hours = 5
            utcOffset = duration { seconds = 14400 }
          }
        )
    }

  @Test
  fun `createBasicReport returns basic report when custom IQF has no spec`(): Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val campaignGroup =
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        custom =
          ReportingImpressionQualificationFilter.CustomImpressionQualificationFilterSpec
            .getDefaultInstance()
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = DimensionSpec.getDefaultInstance()
        resultGroupMetricSpec = resultGroupMetricSpec {
          populationSize = true
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
            }
        }
      }
    }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
    assertThat(response.createTime.seconds).isAtLeast(1)
  }

  @Test
  fun `createBasicReport returns basic report when custom IQF spec has no filter`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val campaignGroup =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              displayName = "displayName"
              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                }
            }
            externalReportingSetId = campaignGroupKey.reportingSetId
          }
        )

      val basicReport = basicReport {
        title = "title"
        this.campaignGroup = campaignGroupKey.toName()
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec { mediaType = MediaType.DISPLAY }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = DimensionSpec.getDefaultInstance()
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      assertThat(response.createTime.seconds).isAtLeast(1)
    }

  @Test
  fun `createBasicReport creates new primitive reportingsets only when needed`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val campaignGroup =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              displayName = "displayName"

              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1236"
                    }
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                      cmmsEventGroupId = "1235"
                    }
                }
            }
            externalReportingSetId = campaignGroupKey.reportingSetId
          }
        )

      val streamReportingSetsRequest = streamReportingSetsRequest {
        filter =
          StreamReportingSetsRequestKt.filter {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          }
      }

      val existingReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(existingReportingSets).ignoringRepeatedFieldOrder().containsExactly(campaignGroup)

      val basicReport = basicReport {
        this.campaignGroup = campaignGroupKey.toName()
        title = "title"
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                  }
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() + "b" }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                  }
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
              }
          }
        }
      }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      val updatedReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(updatedReportingSets).hasSize(3)
      assertThat(
          updatedReportingSets.map {
            if (it.externalReportingSetId == campaignGroup.externalReportingSetId) {
              it
            } else {
              it.copy {
                clearExternalReportingSetId()
                weightedSubsetUnions.clear()
              }
            }
          }
        )
        .ignoringRepeatedFieldOrder()
        .containsExactly(
          campaignGroup,
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId

            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1236"
                  }
              }
          },
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId

            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                    cmmsEventGroupId = "1235"
                  }
              }
          },
        )

      val request2 = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "b1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request2) }

      val identicalReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(identicalReportingSets).hasSize(3)
      assertThat(updatedReportingSets)
        .ignoringRepeatedFieldOrder()
        .containsExactlyElementsIn(identicalReportingSets)
    }

  @Test
  fun `createBasicReport returns basic report when custom IQF term has a float value`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val campaignGroup =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              displayName = "displayName"
              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                }
            }
            externalReportingSetId = campaignGroupKey.reportingSetId
          }
        )

      val basicReport = basicReport {
        title = "title"
        this.campaignGroup = campaignGroupKey.toName()
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec {
                mediaType = MediaType.OTHER
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "testing_only.testing_float"
                    value = EventTemplateFieldKt.fieldValue { floatValue = 0.5f }
                  }
                }
              }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = DimensionSpec.getDefaultInstance()
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response)
        .ignoringFields(BasicReport.CREATE_TIME_FIELD_NUMBER)
        .isEqualTo(
          basicReport.copy {
            name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
            campaignGroupDisplayName = campaignGroup.displayName
            state = BasicReport.State.RUNNING
            effectiveCampaignGroup = this.campaignGroup
            effectiveImpressionQualificationFilters +=
              basicReport.impressionQualificationFiltersList
            reportingInterval =
              basicReport.reportingInterval.copy {
                effectiveReportStart = basicReport.reportingInterval.reportStart
              }
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when float value is set on a non-float field`():
    Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          externalCampaignGroupId = campaignGroupKey.reportingSetId
          displayName = "displayName"
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                  cmmsEventGroupId = "1235"
                }
            }
        }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = basicReport {
        title = "title"
        campaignGroup = campaignGroupKey.toName()
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { floatValue = 0.5f }
                  }
                }
              }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = DimensionSpec.getDefaultInstance()
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }
      basicReportId = "a1234"
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createBasicReport returns basic report when only custom IQF exists`(): Unit = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val campaignGroup =
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        custom =
          ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
            filterSpec += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = DimensionSpec.getDefaultInstance()
        resultGroupMetricSpec = resultGroupMetricSpec {
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
            }
        }
      }
    }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(response)
      .ignoringFields(BasicReport.CREATE_TIME_FIELD_NUMBER)
      .isEqualTo(
        basicReport.copy {
          name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
          campaignGroupDisplayName = campaignGroup.displayName
          state = BasicReport.State.RUNNING
          effectiveCampaignGroup = this.campaignGroup
          effectiveImpressionQualificationFilters += basicReport.impressionQualificationFiltersList
          reportingInterval =
            basicReport.reportingInterval.copy {
              effectiveReportStart = basicReport.reportingInterval.reportStart
            }
        }
      )
    assertThat(response.createTime.seconds).isAtLeast(1)

    val listMetricCalculationSpecsRequest = listMetricCalculationSpecsRequest {
      cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      filter =
        ListMetricCalculationSpecsRequestKt.filter {
          externalCampaignGroupId = campaignGroupKey.reportingSetId
        }
      limit = 50
    }

    val createdMetricCalculationSpecs =
      internalMetricCalculationSpecsService
        .listMetricCalculationSpecs(listMetricCalculationSpecsRequest)
        .metricCalculationSpecsList

    assertThat(
        createdMetricCalculationSpecs.first().details.filter.isNotEmpty() ||
          createdMetricCalculationSpecs.last().details.filter.isNotEmpty()
      )
      .isTrue()
  }

  @Test
  fun `createBasicReport creates new composite reportingsets only when needed`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val campaignGroup =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              displayName = "displayName"

              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                      cmmsEventGroupId = "1235"
                    }
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "c"
                      cmmsEventGroupId = "1235"
                    }
                }
            }
            externalReportingSetId = campaignGroupKey.reportingSetId
          }
        )

      val streamReportingSetsRequest = streamReportingSetsRequest {
        filter =
          StreamReportingSetsRequestKt.filter {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          }
      }

      val existingReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(existingReportingSets).ignoringRepeatedFieldOrder().containsExactly(campaignGroup)

      val basicReport = basicReport {
        this.campaignGroup = campaignGroupKey.toName()
        title = "title"
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit {
            components += DATA_PROVIDER_KEY.toName()
            components += DATA_PROVIDER_KEY.toName() + "b"
            components += DATA_PROVIDER_KEY.toName() + "c"
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
                stackedIncrementalReach = true
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
                stackedIncrementalReach = true
              }
          }
        }
      }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      val updatedReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(updatedReportingSets).hasSize(6)

      val componentPrimitiveReportingSets =
        updatedReportingSets
          .filter { it.hasPrimitive() && it.externalReportingSetId != it.externalCampaignGroupId }
          .sortedBy { it.primitive.eventGroupKeysList.first().cmmsDataProviderId }
          .map { it.externalReportingSetId }

      assertThat(
          updatedReportingSets
            .filter { it.hasComposite() }
            .map {
              it.copy {
                clearExternalReportingSetId()
                weightedSubsetUnions.clear()
              }
            }
        )
        .ignoringRepeatedFieldOrder()
        .containsExactly(
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            composite =
              ReportingSetKt.setExpression {
                operation = ReportingSet.SetExpression.Operation.UNION
                lhs =
                  ReportingSetKt.SetExpressionKt.operand {
                    externalReportingSetId = componentPrimitiveReportingSets[2]
                  }
                rhs =
                  ReportingSetKt.SetExpressionKt.operand {
                    expression =
                      ReportingSetKt.setExpression {
                        operation = ReportingSet.SetExpression.Operation.UNION
                        lhs =
                          ReportingSetKt.SetExpressionKt.operand {
                            externalReportingSetId = componentPrimitiveReportingSets[1]
                          }
                        rhs =
                          ReportingSetKt.SetExpressionKt.operand {
                            expression =
                              ReportingSetKt.setExpression {
                                operation = ReportingSet.SetExpression.Operation.UNION
                                lhs =
                                  ReportingSetKt.SetExpressionKt.operand {
                                    externalReportingSetId = componentPrimitiveReportingSets[0]
                                  }
                              }
                          }
                      }
                  }
              }
          },
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            composite =
              ReportingSetKt.setExpression {
                operation = ReportingSet.SetExpression.Operation.UNION
                lhs =
                  ReportingSetKt.SetExpressionKt.operand {
                    externalReportingSetId = componentPrimitiveReportingSets[1]
                  }
                rhs =
                  ReportingSetKt.SetExpressionKt.operand {
                    expression =
                      ReportingSetKt.setExpression {
                        operation = ReportingSet.SetExpression.Operation.UNION
                        lhs =
                          ReportingSetKt.SetExpressionKt.operand {
                            externalReportingSetId = componentPrimitiveReportingSets[0]
                          }
                      }
                  }
              }
          },
        )

      val request2 = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "b1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request2) }

      val identicalReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(identicalReportingSets).hasSize(6)
      assertThat(updatedReportingSets)
        .ignoringRepeatedFieldOrder()
        .containsExactlyElementsIn(identicalReportingSets)
    }

  @Test
  fun `createBasicReport creates reportingsets when filters exists in old ones`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val campaignGroup =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              displayName = "displayName"

              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                      cmmsEventGroupId = "1235"
                    }
                }
            }
            externalReportingSetId = campaignGroupKey.reportingSetId
          }
        )

      val streamReportingSetsRequest = streamReportingSetsRequest {
        filter =
          StreamReportingSetsRequestKt.filter {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          }
      }

      val existingReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(existingReportingSets).ignoringRepeatedFieldOrder().containsExactly(campaignGroup)

      val basicReport = basicReport {
        this.campaignGroup = campaignGroupKey.toName()
        title = "title"
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                  }
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() + "b" }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                  }
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
              }
          }
        }
      }

      val firstCreateBasicReportRequest = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.createBasicReport(firstCreateBasicReportRequest)
      }

      val primitiveReportingSetsOnly =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(primitiveReportingSetsOnly).hasSize(3)
      assertThat(
          primitiveReportingSetsOnly.map {
            if (it.externalReportingSetId == campaignGroup.externalReportingSetId) {
              it
            } else {
              it.copy {
                clearExternalReportingSetId()
                weightedSubsetUnions.clear()
              }
            }
          }
        )
        .ignoringRepeatedFieldOrder()
        .containsExactly(
          campaignGroup,
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId

            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          },
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId

            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                    cmmsEventGroupId = "1235"
                  }
              }
          },
        )

      val componentPrimitiveReportingSets =
        primitiveReportingSetsOnly
          .filter { it.hasPrimitive() && it.externalReportingSetId != it.externalCampaignGroupId }
          .sortedBy { it.primitive.eventGroupKeysList.first().cmmsDataProviderId }
          .map { it.externalReportingSetId }

      val unusedCompositeReportingSet =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            externalReportingSetId = "c1234"
            reportingSet = internalReportingSet {
              filter = "filter"
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              composite =
                ReportingSetKt.setExpression {
                  operation = ReportingSet.SetExpression.Operation.UNION
                  lhs =
                    ReportingSetKt.SetExpressionKt.operand {
                      externalReportingSetId = componentPrimitiveReportingSets[1]
                    }
                  rhs =
                    ReportingSetKt.SetExpressionKt.operand {
                      expression =
                        ReportingSetKt.setExpression {
                          operation = ReportingSet.SetExpression.Operation.UNION
                          lhs =
                            ReportingSetKt.SetExpressionKt.operand {
                              externalReportingSetId = componentPrimitiveReportingSets[0]
                            }
                        }
                    }
                }
              weightedSubsetUnions += weightedSubsetUnion {
                primitiveReportingSetBases += primitiveReportingSetBasis {
                  externalReportingSetId = componentPrimitiveReportingSets[0]
                }
                primitiveReportingSetBases += primitiveReportingSetBasis {
                  externalReportingSetId = componentPrimitiveReportingSets[1]
                }
                weight = 1
                binaryRepresentation = 1
              }
            }
          }
        )

      assertThat(
          internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()
        )
        .hasSize(4)

      val basicReportThatNeedsComposite = basicReport {
        this.campaignGroup = campaignGroupKey.toName()
        title = "title"
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          custom =
            ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
              filterSpec += impressionQualificationFilterSpec {
                mediaType = MediaType.DISPLAY
                filters += eventFilter {
                  terms += eventTemplateField {
                    path = "banner_ad.viewable"
                    value = EventTemplateFieldKt.fieldValue { boolValue = true }
                  }
                }
              }
            }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit {
            components += DATA_PROVIDER_KEY.toName()
            components += DATA_PROVIDER_KEY.toName() + "b"
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    percentReach = true
                    kPlusReach = 5
                    percentKPlusReach = true
                    averageFrequency = true
                    impressions = true
                    grps = true
                  }
                stackedIncrementalReach = true
              }
          }
        }
      }

      val secondCreateBasicReportRequest = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReportThatNeedsComposite
        basicReportId = "b1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.createBasicReport(secondCreateBasicReportRequest)
      }

      val updatedReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(updatedReportingSets).hasSize(5)

      assertThat(
          updatedReportingSets
            .filter { it.hasComposite() }
            .map {
              it.copy {
                clearExternalReportingSetId()
                weightedSubsetUnions.clear()
              }
            }
        )
        .ignoringRepeatedFieldOrder()
        .containsExactly(
          unusedCompositeReportingSet.copy {
            clearExternalReportingSetId()
            weightedSubsetUnions.clear()
          },
          internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            composite =
              ReportingSetKt.setExpression {
                operation = ReportingSet.SetExpression.Operation.UNION
                lhs =
                  ReportingSetKt.SetExpressionKt.operand {
                    externalReportingSetId = componentPrimitiveReportingSets[1]
                  }
                rhs =
                  ReportingSetKt.SetExpressionKt.operand {
                    expression =
                      ReportingSetKt.setExpression {
                        operation = ReportingSet.SetExpression.Operation.UNION
                        lhs =
                          ReportingSetKt.SetExpressionKt.operand {
                            externalReportingSetId = componentPrimitiveReportingSets[0]
                          }
                      }
                  }
              }
          },
        )

      val duplicateRequest = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReportThatNeedsComposite
        basicReportId = "f1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(duplicateRequest) }

      val identicalReportingSets =
        internalReportingSetsService.streamReportingSets(streamReportingSetsRequest).toList()

      assertThat(identicalReportingSets).hasSize(5)
      assertThat(updatedReportingSets)
        .ignoringRepeatedFieldOrder()
        .containsExactlyElementsIn(identicalReportingSets)
    }

  @Test
  fun `createBasicReport creates new metric calculation specs only when needed`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      val specifiedModelLine = modelLine {
        name = ModelLineKey("1234", "1234", "1234").toName()
        type = ModelLine.Type.PROD
      }
      whenever(modelLinesServiceMock.enumerateValidModelLines(any()))
        .thenReturn(enumerateValidModelLinesResponse { modelLines += specifiedModelLine })

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"

            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val listMetricCalculationSpecsRequest = listMetricCalculationSpecsRequest {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        filter =
          ListMetricCalculationSpecsRequestKt.filter {
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        limit = 50
      }

      val existingMetricCalculationSpecs =
        internalMetricCalculationSpecsService
          .listMetricCalculationSpecs(listMetricCalculationSpecsRequest)
          .metricCalculationSpecsList

      assertThat(existingMetricCalculationSpecs).hasSize(0)

      val basicReport = basicReport {
        this.campaignGroup = campaignGroupKey.toName()
        title = "title"
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        modelLine = specifiedModelLine.name
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(MRC_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = false
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = false
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    kPlusReach = 5
                    averageFrequency = true
                    impressions = true
                  }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() + "b" }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      val updatedMetricCalculationSpecs =
        internalMetricCalculationSpecsService
          .listMetricCalculationSpecs(listMetricCalculationSpecsRequest)
          .metricCalculationSpecsList

      assertThat(updatedMetricCalculationSpecs).hasSize(6)
      assertThat(updatedMetricCalculationSpecs)
        .ignoringRepeatedFieldOrder()
        .ignoringFields(MetricCalculationSpec.EXTERNAL_METRIC_CALCULATION_SPEC_ID_FIELD_NUMBER)
        .containsExactly(
          internalMetricCalculationSpec {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            cmmsModelLine = specifiedModelLine.name
            details =
              MetricCalculationSpecKt.details {
                groupings +=
                  MetricCalculationSpecKt.grouping {
                    predicates += "person.social_grade_group == 1"
                    predicates += "person.social_grade_group == 2"
                  }
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricFrequencySpec =
                  MetricCalculationSpecKt.metricFrequencySpec {
                    weekly =
                      MetricCalculationSpecKt.MetricFrequencySpecKt.weekly {
                        dayOfWeek = DayOfWeek.MONDAY
                      }
                  }
                metricSpecs += metricSpec {
                  reach =
                    MetricSpecKt.reachParams {
                      multipleDataProviderParams =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .privacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                      singleDataProviderParams =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .privacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                    }
                }
              }
          },
          internalMetricCalculationSpec {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            cmmsModelLine = specifiedModelLine.name
            details =
              MetricCalculationSpecKt.details {
                groupings +=
                  MetricCalculationSpecKt.grouping {
                    predicates += "person.social_grade_group == 1"
                    predicates += "person.social_grade_group == 2"
                  }
                metricSpecs += metricSpec {
                  populationCount = MetricSpecKt.populationCountParams {}
                }
              }
          },
          internalMetricCalculationSpec {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            cmmsModelLine = specifiedModelLine.name
            details =
              MetricCalculationSpecKt.details {
                groupings +=
                  MetricCalculationSpecKt.grouping {
                    predicates += "person.social_grade_group == 1"
                    predicates += "person.social_grade_group == 2"
                  }
                filter = "banner_ad != null && banner_ad.viewable == true"
                metricFrequencySpec =
                  MetricCalculationSpecKt.metricFrequencySpec {
                    weekly =
                      MetricCalculationSpecKt.MetricFrequencySpecKt.weekly {
                        dayOfWeek = DayOfWeek.MONDAY
                      }
                  }
                trailingWindow =
                  MetricCalculationSpecKt.trailingWindow {
                    count = 1
                    increment = MetricCalculationSpec.TrailingWindow.Increment.WEEK
                  }
                metricSpecs += metricSpec {
                  reachAndFrequency =
                    MetricSpecKt.reachAndFrequencyParams {
                      multipleDataProviderParams =
                        MetricSpecKt.reachAndFrequencySamplingAndPrivacyParams {
                          reachPrivacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams
                                  .multipleDataProviderParams
                                  .reachPrivacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams
                                  .multipleDataProviderParams
                                  .reachPrivacyParams
                                  .delta
                            }
                          frequencyPrivacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams
                                  .multipleDataProviderParams
                                  .frequencyPrivacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams
                                  .multipleDataProviderParams
                                  .frequencyPrivacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams
                                  .multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams
                                  .multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                      singleDataProviderParams =
                        MetricSpecKt.reachAndFrequencySamplingAndPrivacyParams {
                          reachPrivacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams.singleDataProviderParams
                                  .reachPrivacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams.singleDataProviderParams
                                  .reachPrivacyParams
                                  .delta
                            }
                          frequencyPrivacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams.singleDataProviderParams
                                  .frequencyPrivacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams.singleDataProviderParams
                                  .frequencyPrivacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachAndFrequencyParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                      maximumFrequency = METRIC_SPEC_CONFIG.reachAndFrequencyParams.maximumFrequency
                    }
                }
                metricSpecs += metricSpec {
                  impressionCount =
                    MetricSpecKt.impressionCountParams {
                      params =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.impressionCountParams.params.privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.impressionCountParams.params.privacyParams.delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.impressionCountParams.params.vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.impressionCountParams.params.vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                      maximumFrequencyPerUser =
                        METRIC_SPEC_CONFIG.impressionCountParams.maximumFrequencyPerUser
                    }
                }
              }
          },
          internalMetricCalculationSpec {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            cmmsModelLine = specifiedModelLine.name
            details =
              MetricCalculationSpecKt.details {
                filter =
                  "(banner_ad != null && banner_ad.viewable == true) && (person.age_group == 1)"
                metricFrequencySpec =
                  MetricCalculationSpecKt.metricFrequencySpec {
                    weekly =
                      MetricCalculationSpecKt.MetricFrequencySpecKt.weekly {
                        dayOfWeek = DayOfWeek.MONDAY
                      }
                  }
                metricSpecs += metricSpec {
                  reach =
                    MetricSpecKt.reachParams {
                      multipleDataProviderParams =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .privacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                      singleDataProviderParams =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .privacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                    }
                }
              }
          },
          internalMetricCalculationSpec {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            cmmsModelLine = specifiedModelLine.name
            details =
              MetricCalculationSpecKt.details {
                filter = "person.age_group == 1"
                metricSpecs += metricSpec {
                  populationCount = MetricSpecKt.populationCountParams {}
                }
              }
          },
          internalMetricCalculationSpec {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            cmmsModelLine = specifiedModelLine.name
            details =
              MetricCalculationSpecKt.details {
                filter =
                  "(banner_ad != null && banner_ad.viewable == true) && (person.age_group == 1)"
                metricFrequencySpec =
                  MetricCalculationSpecKt.metricFrequencySpec {
                    weekly =
                      MetricCalculationSpecKt.MetricFrequencySpecKt.weekly {
                        dayOfWeek = DayOfWeek.MONDAY
                      }
                  }
                trailingWindow =
                  MetricCalculationSpecKt.trailingWindow {
                    count = 1
                    increment = MetricCalculationSpec.TrailingWindow.Increment.WEEK
                  }
                metricSpecs += metricSpec {
                  reach =
                    MetricSpecKt.reachParams {
                      multipleDataProviderParams =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .privacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachParams.multipleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                      singleDataProviderParams =
                        MetricSpecKt.samplingAndPrivacyParams {
                          privacyParams =
                            MetricSpecKt.differentialPrivacyParams {
                              epsilon =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .privacyParams
                                  .epsilon
                              delta =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .privacyParams
                                  .delta
                            }
                          vidSamplingInterval =
                            MetricSpecKt.vidSamplingInterval {
                              start =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .start
                              width =
                                METRIC_SPEC_CONFIG.reachParams.singleDataProviderParams
                                  .vidSamplingInterval
                                  .fixedStart
                                  .width
                            }
                        }
                    }
                }
              }
          },
        )

      val request2 = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "b1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request2) }

      val identicalMetricCalculationSpecs =
        internalMetricCalculationSpecsService
          .listMetricCalculationSpecs(listMetricCalculationSpecsRequest)
          .metricCalculationSpecsList

      assertThat(identicalMetricCalculationSpecs).hasSize(6)
      assertThat(updatedMetricCalculationSpecs)
        .ignoringRepeatedFieldOrder()
        .containsExactlyElementsIn(identicalMetricCalculationSpecs)
    }

  private fun buildMultimeasurementService(
    multimeasurementBasicReportsEnabled: Boolean,
    multimeasurementBasicReportsMeasurementConsumers: Set<String> = emptySet(),
  ): BasicReportsService {
    return BasicReportsService(
      internalBasicReportsService,
      internalImpressionQualificationFiltersService,
      internalReportingSetsService,
      internalMetricCalculationSpecsService,
      reportsService,
      modelLinesService,
      TEST_EVENT_DESCRIPTOR,
      METRIC_SPEC_CONFIG,
      SecureRandom().asKotlinRandom(),
      authorization,
      measurementConsumerConfigs {
        configs[MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()] = CONFIG
      },
      defaultReportStartHour = null,
      baseExternalImpressionQualificationFilterIds = emptyList(),
      enableReportingSetReportingUnitComponents = true,
      multimeasurementBasicReportsEnabled = multimeasurementBasicReportsEnabled,
      multimeasurementBasicReportsMeasurementConsumers =
        multimeasurementBasicReportsMeasurementConsumers,
    )
  }

  private suspend fun getInternalBasicReport(basicReportId: String): InternalBasicReport {
    return internalBasicReportsService.getBasicReport(
      internalGetBasicReportRequest {
        cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
        externalBasicReportId = basicReportId
      }
    )
  }

  @Test
  fun `createBasicReport creates Report when MeasurementConsumer is not enabled for multimeasurement`():
    Unit = runBlocking {
    val service =
      buildMultimeasurementService(
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = setOf("measurementConsumers/other"),
      )
    val request = createModelLineBasicReportRequest("")

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    verify(reportsServiceMock).createReport(any())
    assertThat(getInternalBasicReport(request.basicReportId).state)
      .isEqualTo(InternalBasicReport.State.REPORT_CREATED)
  }

  @Test
  fun `createBasicReport takes multimeasurement path when MeasurementConsumer is listed`(): Unit =
    runBlocking {
      val service =
        buildMultimeasurementService(
          multimeasurementBasicReportsEnabled = false,
          multimeasurementBasicReportsMeasurementConsumers =
            setOf(MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()),
        )
      val request = createMultimeasurementBasicReportRequest()

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      verify(reportsServiceMock, never()).createReport(any())
      assertThat(getInternalBasicReport(request.basicReportId).state)
        .isEqualTo(InternalBasicReport.State.CREATED_MULTIMEASUREMENT)
    }

  @Test
  fun `createBasicReport stores ReportComputations on the multimeasurement path`(): Unit =
    runBlocking {
      val service = buildMultimeasurementService(multimeasurementBasicReportsEnabled = true)
      val request = createMultimeasurementBasicReportRequest()

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response.state).isEqualTo(BasicReport.State.RUNNING)
      verify(reportsServiceMock, never()).createReport(any())
      val internalBasicReport = getInternalBasicReport(request.basicReportId)
      assertThat(internalBasicReport.state)
        .isEqualTo(InternalBasicReport.State.CREATED_MULTIMEASUREMENT)
      assertThat(internalBasicReport.externalReportId).isEmpty()
      val reportComputations =
        internalBasicReportsService
          .listReportComputations(
            listReportComputationsRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalBasicReportId = request.basicReportId
            }
          )
          .reportComputationsList
      assertThat(reportComputations).isNotEmpty()
      assertThat(reportComputations.all { !it.multimeasurement.isEmpty && it.mappingsCount > 0 })
        .isTrue()
    }

  @Test
  fun `createBasicReport returns the multimeasurement BasicReport when retried after rollout is turned off`():
    Unit = runBlocking {
    val request =
      createMultimeasurementBasicReportRequest().copy { requestId = UUID.randomUUID().toString() }
    val created: BasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        buildMultimeasurementService(multimeasurementBasicReportsEnabled = true)
          .createBasicReport(request)
      }

    val retried: BasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        buildMultimeasurementService(multimeasurementBasicReportsEnabled = false)
          .createBasicReport(request)
      }

    assertThat(retried.name).isEqualTo(created.name)
    assertThat(retried.state).isEqualTo(BasicReport.State.RUNNING)
    verify(reportsServiceMock, never()).createReport(any())
    assertThat(getInternalBasicReport(request.basicReportId).state)
      .isEqualTo(InternalBasicReport.State.CREATED_MULTIMEASUREMENT)
  }

  @Test
  fun `createBasicReport returns the legacy BasicReport when retried after rollout is turned on`():
    Unit = runBlocking {
    // A k_plus_reach above the multimeasurement limit is valid on the legacy path.
    val request =
      createMultimeasurementBasicReportRequest().copy {
        requestId = UUID.randomUUID().toString()
        basicReport =
          basicReport.copy {
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                resultGroupMetricSpec =
                  resultGroupMetricSpec.copy {
                    component =
                      component.copy {
                        nonCumulative =
                          nonCumulative.copy {
                            kPlusReach = MultimeasurementCompiler.MAX_FREQUENCY + 1
                          }
                      }
                  }
              }
          }
      }
    val created: BasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        buildMultimeasurementService(multimeasurementBasicReportsEnabled = false)
          .createBasicReport(request)
      }

    val retried: BasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        buildMultimeasurementService(multimeasurementBasicReportsEnabled = true)
          .createBasicReport(request)
      }

    assertThat(retried.name).isEqualTo(created.name)
    assertThat(retried.state).isEqualTo(created.state)
    verify(reportsServiceMock).createReport(any())
    assertThat(getInternalBasicReport(request.basicReportId).state)
      .isEqualTo(InternalBasicReport.State.REPORT_CREATED)
  }

  @Test
  fun `createBasicReport compiles a multi-component spec with only component metrics`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )
      val componentNames =
        listOf(
          createPrimitiveReportingSet(measurementConsumerKey, "reportingset1", "dp1", "eg1"),
          createPrimitiveReportingSet(measurementConsumerKey, "reportingset2", "dp2", "eg2"),
        )
      val request =
        reportingSetComponentBasicReportRequest(measurementConsumerKey, "a1234", componentNames)
          .copy {
            basicReport =
              basicReport.copy {
                resultGroupSpecs[0] =
                  resultGroupSpecs[0].copy {
                    resultGroupMetricSpec = resultGroupMetricSpec {
                      component =
                        ResultGroupMetricSpecKt.componentMetricSetSpec {
                          cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                        }
                    }
                  }
              }
          }
      val service = buildMultimeasurementService(multimeasurementBasicReportsEnabled = true)

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      val mappings =
        internalBasicReportsService
          .listReportComputations(
            listReportComputationsRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalBasicReportId = request.basicReportId
            }
          )
          .reportComputationsList
          .flatMap { it.mappingsList }
      assertThat(mappings).isNotEmpty()
      assertThat(mappings.all { it.hasComponent() }).isTrue()
    }

  /** Returns a [CreateBasicReportRequest] with only metrics that multimeasurements compute. */
  private suspend fun createMultimeasurementBasicReportRequest(): CreateBasicReportRequest {
    val request = createModelLineBasicReportRequest("")
    return request.copy {
      basicReport =
        basicReport.copy {
          resultGroupSpecs[0] =
            resultGroupSpecs[0].copy {
              resultGroupMetricSpec =
                resultGroupMetricSpec.copy {
                  component =
                    component.copy {
                      clearNonCumulativeUnique()
                      clearCumulativeUnique()
                    }
                }
            }
        }
    }
  }

  private fun stubAvailableModelLines(availableModelLines: List<ModelLine>) {
    wheneverBlocking { modelLinesServiceMock.enumerateValidModelLines(any()) } doAnswer
      { invocation ->
        val request: EnumerateValidModelLinesRequest = invocation.getArgument(0)
        val types = request.typesList.ifEmpty { listOf(ModelLine.Type.PROD) }
        enumerateValidModelLinesResponse {
          modelLines += availableModelLines.filter { it.type in types }
        }
      }
  }

  private suspend fun createModelLineBasicReportRequest(
    requestedModelLine: String
  ): CreateBasicReportRequest {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")
    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )
    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )
    return createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          modelLine = requestedModelLine
        }
      basicReportId = "model-line-report"
    }
  }

  private suspend fun assertNoBasicReportCreated(request: CreateBasicReportRequest) {
    verify(reportsServiceMock, never()).createReport(any())
    val exception =
      assertFailsWith<StatusException> {
        internalBasicReportsService.getBasicReport(
          internalGetBasicReportRequest {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalBasicReportId = request.basicReportId
          }
        )
      }
    assertThat(exception).status().code().isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `createBasicReport reuses the saved ModelLine when the default changes on retry`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(PROD_MODEL_LINE))
      val request =
        createModelLineBasicReportRequest("").copy { requestId = UUID.randomUUID().toString() }
      val reportRequests = mutableListOf<CreateReportRequest>()
      wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
        { invocation ->
          val createRequest: CreateReportRequest = invocation.getArgument(0)
          reportRequests += createRequest
          if (reportRequests.size == 1) {
            throw Status.UNAVAILABLE.withDescription("Interrupted before Report creation")
              .asRuntimeException()
          }
          createRequest.report.copy {
            name =
              ReportKey(
                  MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID),
                  createRequest.reportId,
                )
                .toName()
          }
        }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }
      assertThat(exception).status().code().isEqualTo(Status.Code.INTERNAL)

      stubAvailableModelLines(listOf(NEW_DEFAULT_MODEL_LINE, PROD_MODEL_LINE))
      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response.effectiveModelLine).isEqualTo(PROD_MODEL_LINE.name)
      assertThat(reportRequests).hasSize(2)
      for (reportRequest in reportRequests) {
        val specNames =
          reportRequest.report.reportingMetricEntriesList
            .flatMap { it.value.metricCalculationSpecsList }
            .distinct()
        assertThat(specNames).isNotEmpty()
        for (specName in specNames) {
          val specKey = checkNotNull(MetricCalculationSpecKey.fromName(specName))
          val spec =
            internalMetricCalculationSpecsService.getMetricCalculationSpec(
              getMetricCalculationSpecRequest {
                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                externalMetricCalculationSpecId = specKey.metricCalculationSpecId
              }
            )
          assertThat(spec.cmmsModelLine).isEqualTo(PROD_MODEL_LINE.name)
        }
      }
      assertThat(reportRequests[1].requestId).isEqualTo(reportRequests[0].requestId)
    }

  @Test
  fun `createBasicReport cannot resume a saved ModelLine after coverage is withdrawn`(): Unit =
    runBlocking {
      val request = startInterruptedBasicReport()
      stubAvailableModelLines(listOf(NEW_DEFAULT_MODEL_LINE))

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.MODEL_LINE_NOT_ACTIVE.name
            metadata[Errors.Metadata.MODEL_LINE.key] = PROD_MODEL_LINE.name
          }
        )
      verify(reportsServiceMock, times(1)).createReport(any())
    }

  @Test
  fun `createBasicReport requires DEV permission when the saved ModelLine changes to DEV`(): Unit =
    runBlocking {
      val request = startInterruptedBasicReport()
      stubAvailableModelLines(
        listOf(NEW_DEFAULT_MODEL_LINE, PROD_MODEL_LINE.copy { type = ModelLine.Type.DEV })
      )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, setOf(BasicReportsService.Permission.CREATE)) {
            service.createBasicReport(request)
          }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
      assertThat(exception)
        .hasMessageThat()
        .contains(BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE)
      verify(reportsServiceMock, times(1)).createReport(any())
    }

  @Test
  fun `createBasicReport leaves a mismatched saved Report unlinked`(): Unit = runBlocking {
    val request = startInterruptedBasicReport()
    wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
      { invocation ->
        val reportRequest: CreateReportRequest = invocation.getArgument(0)
        throw BasicReportModelLineMismatchException(reportRequest.report.basicReport)
          .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.BASIC_REPORT_MODEL_LINE_MISMATCH.name
          metadata[Errors.Metadata.BASIC_REPORT.key] =
            BasicReportKey(CMMS_MEASUREMENT_CONSUMER_ID, request.basicReportId).toName()
        }
      )
    val savedBasicReport =
      internalBasicReportsService.getBasicReport(
        internalGetBasicReportRequest {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalBasicReportId = request.basicReportId
        }
      )
    assertThat(savedBasicReport.state).isEqualTo(InternalBasicReport.State.CREATED)
    assertThat(savedBasicReport.externalReportId).isEmpty()
  }

  private suspend fun startInterruptedBasicReport(): CreateBasicReportRequest {
    stubAvailableModelLines(listOf(PROD_MODEL_LINE))
    val request =
      createModelLineBasicReportRequest("").copy { requestId = UUID.randomUUID().toString() }
    wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
      {
        throw Status.UNAVAILABLE.asRuntimeException()
      }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }
    assertThat(exception).status().code().isEqualTo(Status.Code.INTERNAL)
    return request
  }

  @Test
  fun `createBasicReport cannot resume a saved DEV ModelLine through a PROD retry`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(PROD_MODEL_LINE, DEV_MODEL_LINE))
      val request =
        createModelLineBasicReportRequest(DEV_MODEL_LINE.name).copy {
          requestId = UUID.randomUUID().toString()
        }
      wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
        {
          throw Status.UNAVAILABLE.asRuntimeException()
        }
      val initialException =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }
      assertThat(initialException).status().code().isEqualTo(Status.Code.INTERNAL)

      val retry = request.copy { basicReport = basicReport.copy { clearModelLine() } }
      val retryException =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, setOf(BasicReportsService.Permission.CREATE)) {
            service.createBasicReport(retry)
          }
        }
      assertThat(retryException).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      verify(reportsServiceMock, times(1)).createReport(any())
    }

  @Test
  fun `createBasicReport uses explicitly requested DEV ModelLine`(): Unit = runBlocking {
    stubAvailableModelLines(listOf(PROD_MODEL_LINE, DEV_MODEL_LINE))
    val request = createModelLineBasicReportRequest(DEV_MODEL_LINE.name)

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(response.modelLine).isEqualTo(DEV_MODEL_LINE.name)
    assertThat(response.effectiveModelLine).isEqualTo(DEV_MODEL_LINE.name)
    val metricCalculationSpecs =
      internalMetricCalculationSpecsService
        .listMetricCalculationSpecs(
          listMetricCalculationSpecsRequest {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            filter = ListMetricCalculationSpecsRequestKt.filter { externalCampaignGroupId = "1234" }
            limit = 50
          }
        )
        .metricCalculationSpecsList
    assertThat(metricCalculationSpecs).isNotEmpty()
    assertThat(metricCalculationSpecs.map { it.cmmsModelLine }.distinct())
      .containsExactly(DEV_MODEL_LINE.name)
    val enumerationRequest =
      argumentCaptor<EnumerateValidModelLinesRequest> {
          verify(modelLinesServiceMock).enumerateValidModelLines(capture())
        }
        .firstValue
    assertThat(enumerationRequest.timeInterval)
      .isEqualTo(
        interval {
          startTime = timestamp { seconds = 1751544000 }
          endTime = timestamp { seconds = 1767618000 }
        }
      )
    assertThat(enumerationRequest.dataProvidersList).containsExactly(DATA_PROVIDER_KEY.toName())
  }

  @Test
  fun `createBasicReport uses explicitly requested PROD ModelLine`(): Unit = runBlocking {
    val otherModelLine = modelLine {
      name = "modelProviders/123/modelSuites/123/modelLines/other-prod"
      type = ModelLine.Type.PROD
    }
    stubAvailableModelLines(listOf(otherModelLine, PROD_MODEL_LINE, DEV_MODEL_LINE))
    val request = createModelLineBasicReportRequest(PROD_MODEL_LINE.name)

    val response =
      withPrincipalAndScopes(PRINCIPAL, setOf(BasicReportsService.Permission.CREATE)) {
        service.createBasicReport(request)
      }

    assertThat(response.modelLine).isEqualTo(PROD_MODEL_LINE.name)
    assertThat(response.effectiveModelLine).isEqualTo(PROD_MODEL_LINE.name)
  }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION for explicitly requested HOLDBACK ModelLine`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(PROD_MODEL_LINE, HOLDBACK_MODEL_LINE, DEV_MODEL_LINE))
    val request = createModelLineBasicReportRequest(HOLDBACK_MODEL_LINE.name)

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.MODEL_LINE_NOT_ACTIVE.name
          metadata[Errors.Metadata.MODEL_LINE.key] = HOLDBACK_MODEL_LINE.name
        }
      )
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport throws PERMISSION_DENIED for DEV ModelLine without DEV scope`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(DEV_MODEL_LINE))
      val request = createModelLineBasicReportRequest(DEV_MODEL_LINE.name)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, setOf(BasicReportsService.Permission.CREATE)) {
            service.createBasicReport(request)
          }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
      assertThat(exception)
        .hasMessageThat()
        .contains(BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE)
      assertNoBasicReportCreated(request)
    }

  @Test
  fun `createBasicReport throws PERMISSION_DENIED for DEV ModelLine without create permission`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(DEV_MODEL_LINE))
    wheneverBlocking { permissionsServiceMock.checkPermissions(any()) } doAnswer
      { invocation ->
        val request: CheckPermissionsRequest = invocation.getArgument(0)
        checkPermissionsResponse {
          permissions +=
            request.permissionsList.intersect(
              listOf("permissions/${BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE}")
            )
        }
      }
    val request = createModelLineBasicReportRequest(DEV_MODEL_LINE.name)

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
    assertThat(exception).hasMessageThat().contains(BasicReportsService.Permission.CREATE)
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport rejects explicit ModelLine newer than descriptor without grouping`():
    Unit = runBlocking {
    val modelLine = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 4)
    stubAvailableModelLines(listOf(modelLine))
    val request =
      createVersionedEventBasicReportRequest(modelLine.name, DimensionSpec.getDefaultInstance())

    val exception = withVersionedEventStub { stub ->
      assertFailsWith<StatusException> { stub.createBasicReport(request) }
    }

    assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception).hasMessageThat().contains("requires event template version 4")
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport skips default ModelLine newer than descriptor without grouping`(): Unit =
    runBlocking {
      val unsupported = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 4)
      val supported =
        versionedModelLine(
          PROD_MODEL_LINE.copy { name = "modelProviders/123/modelSuites/123/modelLines/older" },
          eventTemplateVersion = 3,
        )
      stubAvailableModelLines(listOf(unsupported, supported))
      val request = createVersionedEventBasicReportRequest("", DimensionSpec.getDefaultInstance())

      val report = withVersionedEventStub { stub -> stub.createBasicReport(request) }

      assertThat(report.effectiveModelLine).isEqualTo(supported.name)
    }

  @Test
  fun `createBasicReport replays running multimeasurement reports without starting another Report`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)))
    val request = createVersionedEventReplayRequest()
    val created = withVersionedEventStub { stub -> stub.createBasicReport(request) }

    for (savedState in
      listOf(
        InternalBasicReport.State.CREATED_MULTIMEASUREMENT,
        InternalBasicReport.State.MEASUREMENTS_CREATED,
      )) {
      val replayService =
        object : InternalBasicReportsCoroutineImplBase() {
          override suspend fun createBasicReport(
            request: InternalCreateBasicReportRequest
          ): InternalBasicReport {
            return internalBasicReportsService.createBasicReport(request).copy {
              state = savedState
            }
          }
        }
      val replayed =
        withInternalBasicReportsStub(replayService) { internalStub ->
          withVersionedEventStub(internalStub) { stub -> stub.createBasicReport(request) }
        }
      assertThat(replayed.name).isEqualTo(created.name)
      assertThat(replayed.state).isEqualTo(BasicReport.State.RUNNING)
    }
    verify(reportsServiceMock, times(1)).createReport(any())
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when grouping field removed in ModelLine version`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 3)))
    val request =
      createVersionedEventBasicReportRequest(
        PROD_MODEL_LINE.name,
        dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += RETIRED_FIELD_PATH }
        },
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          buildVersionedEventService().createBasicReport(request)
        }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("event template version 3")
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
          metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = RETIRED_FIELD_PATH
        }
      )
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when filter field removed in ModelLine version`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 3)))
    val request =
      createVersionedEventBasicReportRequest(
        PROD_MODEL_LINE.name,
        dimensionSpec {
          filters += eventFilter {
            terms += eventTemplateField {
              path = RETIRED_FIELD_PATH
              value = EventTemplateFieldKt.fieldValue { enumValue = "SEGMENT_B" }
            }
          }
        },
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          buildVersionedEventService().createBasicReport(request)
        }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("event template version 3")
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
          metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = RETIRED_FIELD_PATH
        }
      )
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when grouping field added after ModelLine version`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 1)))
    val request =
      createVersionedEventBasicReportRequest(
        PROD_MODEL_LINE.name,
        dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += LATER_FIELD_PATH }
        },
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          buildVersionedEventService().createBasicReport(request)
        }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("event template version 1")
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
          metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = LATER_FIELD_PATH
        }
      )
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport rejects a v2 population field when ModelLine version is unset`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(PROD_MODEL_LINE))
      val request = createVersionedEventReplayRequest()
      val exception = withVersionedEventStub { stub ->
        assertFailsWith<StatusException> { stub.createBasicReport(request) }
      }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("event template version 1")
      assertNoBasicReportCreated(request)
    }

  @Test
  fun `createBasicReport rejects a v2 field before synthesizing a campaign group`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(PROD_MODEL_LINE))
      val requestWithCampaignGroup = createVersionedEventReplayRequest()
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val component = createPrimitiveReportingSet(measurementConsumerKey, "component", "dp1", "eg1")
      val request =
        requestWithCampaignGroup.copy {
          basicReport =
            basicReport.copy {
              clearCampaignGroup()
              resultGroupSpecs[0] =
                resultGroupSpecs[0].copy {
                  reportingUnit = reportingUnit { components += component }
                }
            }
        }
      val reportingSetsRequest = streamReportingSetsRequest {
        filter =
          StreamReportingSetsRequestKt.filter {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          }
      }
      val existingSets =
        internalReportingSetsService.streamReportingSets(reportingSetsRequest).toList()

      val exception = withVersionedEventStub { stub ->
        assertFailsWith<StatusException> { stub.createBasicReport(request) }
      }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("event template version 1")
      assertThat(internalReportingSetsService.streamReportingSets(reportingSetsRequest).toList())
        .containsExactlyElementsIn(existingSets)
      assertNoBasicReportCreated(request)
    }

  @Test
  fun `createBasicReport accepts a v1 population field when ModelLine version is unset`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(PROD_MODEL_LINE))
      val request =
        createVersionedEventBasicReportRequest(
          PROD_MODEL_LINE.name,
          dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += RETIRED_FIELD_PATH }
          },
        )

      val response = withVersionedEventStub { stub -> stub.createBasicReport(request) }

      assertThat(response.effectiveModelLine).isEqualTo(PROD_MODEL_LINE.name)
      assertThat(
          response.resultGroupSpecsList.single().dimensionSpec.grouping.eventTemplateFieldsList
        )
        .containsExactly(RETIRED_FIELD_PATH)
    }

  @Test
  fun `createBasicReport replays Boulder when the new Aztec default rejects its fields`(): Unit =
    runBlocking {
      val boulder =
        versionedModelLine(
          PROD_MODEL_LINE.copy { name = "modelProviders/123/modelSuites/123/modelLines/boulder" },
          eventTemplateVersion = 2,
        )
      val aztec =
        versionedModelLine(
          PROD_MODEL_LINE.copy { name = "modelProviders/123/modelSuites/123/modelLines/aztec" },
          eventTemplateVersion = 1,
        )
      val request =
        createVersionedEventReplayRequest().copy {
          basicReport = basicReport.copy { clearModelLine() }
        }
      withVersionedEventStub { stub ->
        stubAvailableModelLines(listOf(boulder))
        val created = stub.createBasicReport(request)
        val otherRequest =
          request.copy {
            basicReportId = "other-boulder-report"
            requestId = UUID.randomUUID().toString()
          }
        stub.createBasicReport(otherRequest)

        stubAvailableModelLines(listOf(aztec))
        val retryService =
          object : InternalBasicReportsCoroutineImplBase() {
            override suspend fun getBasicReport(request: InternalGetBasicReportRequest) =
              internalBasicReportsService.getBasicReport(request).copy {
                state = InternalBasicReport.State.SUCCEEDED
                resultDetails = basicReportResultDetails {}
                campaignGroupDisplayName = "stale candidate display name"
              }

            override suspend fun createBasicReport(
              request: InternalCreateBasicReportRequest
            ): InternalBasicReport {
              assertThat(request.basicReport.hasResultDetails()).isFalse()
              return internalBasicReportsService.createBasicReport(request).copy {
                state = InternalBasicReport.State.SUCCEEDED
              }
            }
          }
        withInternalBasicReportsStub(retryService) { internalStub ->
          withVersionedEventStub(internalStub) { retryStub ->
            val unboundRequest = request.copy { requestId = UUID.randomUUID().toString() }
            val unboundError =
              assertFailsWith<StatusException> { retryStub.createBasicReport(unboundRequest) }
            assertThat(unboundError).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
            assertThat(unboundError).hasMessageThat().contains(aztec.name)

            val wrongBinding = request.copy { requestId = otherRequest.requestId }
            val bindingError =
              assertFailsWith<StatusException> { retryStub.createBasicReport(wrongBinding) }
            assertThat(bindingError).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
            assertThat(bindingError).hasMessageThat().contains("different report inputs")

            val replayed = retryStub.createBasicReport(request)
            assertThat(replayed.name).isEqualTo(created.name)
            assertThat(replayed.createTime).isEqualTo(created.createTime)
            assertThat(replayed.effectiveModelLine).isEqualTo(boulder.name)
            assertThat(replayed.state).isEqualTo(BasicReport.State.SUCCEEDED)
            assertThat(replayed.campaignGroupDisplayName)
              .isEqualTo(created.campaignGroupDisplayName)
          }
        }
        verify(reportsServiceMock, times(2)).createReport(any())
      }
    }

  @Test
  fun `createBasicReport does not expose details of an unavailable retry lookup`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(PROD_MODEL_LINE))
      val request = createVersionedEventReplayRequest()
      val internalDetail = "Internal lookup diagnostic"
      val internalTrailer = Metadata.Key.of("x-internal-detail", Metadata.ASCII_STRING_MARSHALLER)
      val lookupService =
        object : InternalBasicReportsCoroutineImplBase() {
          override suspend fun getBasicReport(
            request: InternalGetBasicReportRequest
          ): InternalBasicReport {
            val trailers = Metadata().apply { put(internalTrailer, internalDetail) }
            throw Status.UNAVAILABLE.withDescription(internalDetail).asException(trailers)
          }
        }

      val exception =
        withInternalBasicReportsStub(lookupService) { internalStub ->
          withVersionedEventStub(internalStub) { publicStub ->
            assertFailsWith<StatusException> { publicStub.createBasicReport(request) }
          }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.UNAVAILABLE)
      assertThat(exception).hasMessageThat().contains("Retry the request")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.BASIC_REPORT_RETRY_LOOKUP_UNAVAILABLE.name
          }
        )
      assertThat(exception).hasMessageThat().doesNotContain(internalDetail)
      assertThat(exception.trailers?.get(internalTrailer)).isNull()
    }

  @Test
  fun `createBasicReport resumes a pending report when v1 rejects its fields`(): Unit =
    runBlocking {
      verifyPendingReportResumption(replacementVersion = 1)
    }

  @Test
  fun `createBasicReport resumes a pending report when v2 accepts its fields`(): Unit =
    runBlocking {
      verifyPendingReportResumption(replacementVersion = 2)
    }

  @Test
  fun `createBasicReport resumes when only the saved start has an eligible line`(): Unit =
    runBlocking {
      verifyPendingReportResumption(replacementVersion = null)
    }

  @Test
  fun `createBasicReport rejects a pending retry whose saved ModelLine no longer supports its fields`():
    Unit = runBlocking {
    val request = createVersionedEventReplayRequest()
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)))
    wheneverBlocking { reportsServiceMock.createReport(any()) }
      .thenThrow(Status.UNAVAILABLE.asRuntimeException())
    withVersionedEventStub { stub ->
      val interrupted = assertFailsWith<StatusException> { stub.createBasicReport(request) }
      assertThat(interrupted).status().code().isEqualTo(Status.Code.INTERNAL)

      stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 1)))
      val rejected = assertFailsWith<StatusException> { stub.createBasicReport(request) }
      assertThat(rejected).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      verify(reportsServiceMock).createReport(any())
    }
  }

  private suspend fun verifyPendingReportResumption(replacementVersion: Int?) {
    val request =
      createVersionedEventReplayRequest().copy {
        basicReport =
          basicReport.copy {
            clearModelLine()
            impressionQualificationFilters[0] =
              impressionQualificationFilters[0]
                .toBuilder()
                .setUnknownFields(
                  UnknownFieldSet.newBuilder()
                    .addField(1000, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
                    .build()
                )
                .build()
            val originalStart = reportingInterval.reportStart
            reportingInterval =
              reportingInterval.copy {
                clearReportStart()
                reportStartDate = date {
                  year = originalStart.year
                  month = originalStart.month
                  day = originalStart.day
                }
              }
          }
      }
    val reportRequests = mutableListOf<CreateReportRequest>()
    wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
      { invocation ->
        val reportRequest: CreateReportRequest = invocation.getArgument(0)
        reportRequests += reportRequest
        if (reportRequests.size == 1) {
          throw Status.UNAVAILABLE.asRuntimeException()
        }
        reportRequest.report.copy {
          name = "${reportRequest.parent}/reports/${reportRequest.reportId}"
        }
      }

    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)))
    withVersionedEventStub(
      defaultReportStartHour = BasicReportsService.ZonedHour(5, ZoneOffset.UTC)
    ) { stub ->
      val interrupted = assertFailsWith<StatusException> { stub.createBasicReport(request) }
      assertThat(interrupted).status().code().isEqualTo(Status.Code.INTERNAL)
    }

    val newerModelLine = modelLine {
      name = "modelProviders/123/modelSuites/123/modelLines/newer-prod"
      type = ModelLine.Type.PROD
    }
    val originalStartTime =
      argumentCaptor<EnumerateValidModelLinesRequest> {
          verify(modelLinesServiceMock).enumerateValidModelLines(capture())
        }
        .firstValue
        .timeInterval
        .startTime
    val currentDefault = versionedModelLine(newerModelLine, eventTemplateVersion = 1)
    val originalLine = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)
    wheneverBlocking { modelLinesServiceMock.enumerateValidModelLines(any()) } doAnswer
      { invocation ->
        val lookup: EnumerateValidModelLinesRequest = invocation.getArgument(0)
        enumerateValidModelLinesResponse {
          modelLines += currentDefault
          // The saved line now covers the current 08:00 default, but not the saved 05:00 start.
          if (lookup.timeInterval.startTime.seconds > originalStartTime.seconds) {
            modelLines += originalLine
          }
        }
      }
    withVersionedEventStub(
      defaultReportStartHour = BasicReportsService.ZonedHour(8, ZoneOffset.UTC)
    ) { stub ->
      val uncovered = assertFailsWith<StatusException> { stub.createBasicReport(request) }
      assertThat(uncovered).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    }
    assertThat(reportRequests).hasSize(1)

    val savedDevLine = modelLine {
      name = PROD_MODEL_LINE.name
      type = ModelLine.Type.DEV
    }
    val newerV1 = versionedModelLine(newerModelLine, eventTemplateVersion = 1)
    stubAvailableModelLines(listOf(newerV1, savedDevLine))
    withVersionedEventStub(
      defaultReportStartHour = BasicReportsService.ZonedHour(8, ZoneOffset.UTC),
      scopes = SCOPES - BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE,
    ) { stub ->
      val denied = assertFailsWith<StatusException> { stub.createBasicReport(request) }
      assertThat(denied).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
    }
    assertThat(reportRequests).hasSize(1)

    if (replacementVersion != null) {
      val replacement =
        versionedModelLine(newerModelLine, eventTemplateVersion = replacementVersion)
      stubAvailableModelLines(listOf(replacement, originalLine))
    } else {
      wheneverBlocking { modelLinesServiceMock.enumerateValidModelLines(any()) } doAnswer
        { invocation ->
          val lookup: EnumerateValidModelLinesRequest = invocation.getArgument(0)
          enumerateValidModelLinesResponse {
            if (lookup.timeInterval.startTime == originalStartTime) {
              modelLines += originalLine
            }
          }
        }
    }
    withVersionedEventStub(
      defaultReportStartHour = BasicReportsService.ZonedHour(8, ZoneOffset.UTC)
    ) { stub ->
      val changedRequests =
        listOf(
          request.copy { basicReportId = "different-report" },
          request.copy {
            basicReport =
              basicReport.copy {
                resultGroupSpecs[0] =
                  resultGroupSpecs[0].copy {
                    dimensionSpec =
                      dimensionSpec.copy {
                        grouping = grouping.copy { eventTemplateFields += RETIRED_FIELD_PATH }
                      }
                  }
              }
          },
        )
      for (changedRequest in changedRequests) {
        val exception = assertFailsWith<StatusException> { stub.createBasicReport(changedRequest) }
        assertThat(exception)
          .status()
          .code()
          .isEqualTo(
            if (replacementVersion == null) Status.Code.FAILED_PRECONDITION
            else Status.Code.INVALID_ARGUMENT
          )
      }
      assertThat(reportRequests).hasSize(1)

      val resumed = stub.createBasicReport(request)

      assertThat(resumed.name).isEqualTo("${request.parent}/basicReports/${request.basicReportId}")
      assertThat(reportRequests).hasSize(2)
      assertThat(reportRequests[1].requestId).isEqualTo(reportRequests[0].requestId)
      assertThat(resumed.effectiveModelLine).isEqualTo(PROD_MODEL_LINE.name)
      assertThat(reportRequests[1].report.reportingMetricEntriesList)
        .isEqualTo(reportRequests[0].report.reportingMetricEntriesList)
      assertThat(reportRequests[0].report.reportingInterval.reportStart.hours).isEqualTo(5)
      assertThat(reportRequests[1].report.reportingInterval.reportStart)
        .isEqualTo(reportRequests[0].report.reportingInterval.reportStart)
    }
  }

  @Test
  fun `createBasicReport rejects changed inputs for a completed report with the same request ID`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)))
    val request = createVersionedEventReplayRequest()
    val original = withVersionedEventStub { stub -> stub.createBasicReport(request) }
    val completedService =
      object : InternalBasicReportsCoroutineImplBase() {
        override suspend fun createBasicReport(request: InternalCreateBasicReportRequest) =
          internalBasicReportsService.createBasicReport(request).copy {
            state = InternalBasicReport.State.SUCCEEDED
          }
      }
    withInternalBasicReportsStub(completedService) { internalStub ->
      withVersionedEventStub(internalStub) { stub ->
        val changed = request.copy { basicReport = basicReport.copy { title = "changed title" } }

        val error = assertFailsWith<StatusException> { stub.createBasicReport(changed) }
        assertThat(error).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertThat(error).hasMessageThat().contains("different report inputs")

        val replayed = stub.createBasicReport(request)
        assertThat(replayed.name).isEqualTo(original.name)
        assertThat(replayed.createTime).isEqualTo(original.createTime)
        assertThat(replayed.state).isEqualTo(BasicReport.State.SUCCEEDED)
      }
    }
    verify(reportsServiceMock, times(1)).createReport(any())
  }

  @Test
  fun `createBasicReport replays a completed report whose model line is no longer eligible`():
    Unit = runBlocking {
    val line = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)
    stubAvailableModelLines(listOf(line))
    val request =
      createVersionedEventReplayRequest().copy {
        basicReport = basicReport.copy { clearModelLine() }
      }
    val original = withVersionedEventStub { stub -> stub.createBasicReport(request) }
    stubAvailableModelLines(emptyList())
    val completedService =
      object : InternalBasicReportsCoroutineImplBase() {
        override suspend fun getBasicReport(request: InternalGetBasicReportRequest) =
          internalBasicReportsService.getBasicReport(request).copy {
            state = InternalBasicReport.State.SUCCEEDED
          }

        override suspend fun createBasicReport(request: InternalCreateBasicReportRequest) =
          internalBasicReportsService.createBasicReport(request).copy {
            state = InternalBasicReport.State.SUCCEEDED
          }
      }

    withInternalBasicReportsStub(completedService) { internalStub ->
      withVersionedEventStub(internalStub) { stub ->
        val unbound = request.copy { requestId = UUID.randomUUID().toString() }
        val error = assertFailsWith<StatusException> { stub.createBasicReport(unbound) }
        assertThat(error).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)

        val replayed = stub.createBasicReport(request)
        assertThat(replayed.name).isEqualTo(original.name)
        assertThat(replayed.createTime).isEqualTo(original.createTime)
        assertThat(replayed.state).isEqualTo(BasicReport.State.SUCCEEDED)
      }
    }
    verify(reportsServiceMock, times(1)).createReport(any())
  }

  @Test
  fun `createBasicReport requires DEV permission to replay an ineligible explicit line`(): Unit =
    runBlocking {
      val line = versionedModelLine(DEV_MODEL_LINE, eventTemplateVersion = 2)
      stubAvailableModelLines(listOf(line))
      val request =
        createVersionedEventReplayRequest().copy {
          basicReport = basicReport.copy { modelLine = line.name }
        }
      val original = withVersionedEventStub { stub -> stub.createBasicReport(request) }
      stubAvailableModelLines(emptyList())
      wheneverBlocking { modelLinesServiceMock.getModelLine(any()) }.thenReturn(line)
      val completedService =
        object : InternalBasicReportsCoroutineImplBase() {
          override suspend fun getBasicReport(request: InternalGetBasicReportRequest) =
            internalBasicReportsService.getBasicReport(request).copy {
              state = InternalBasicReport.State.SUCCEEDED
            }

          override suspend fun createBasicReport(request: InternalCreateBasicReportRequest) =
            internalBasicReportsService.createBasicReport(request).copy {
              state = InternalBasicReport.State.SUCCEEDED
            }
        }

      withInternalBasicReportsStub(completedService) { internalStub ->
        withVersionedEventStub(
          internalStub,
          scopes = SCOPES - BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE,
        ) { stub ->
          val denied = assertFailsWith<StatusException> { stub.createBasicReport(request) }
          assertThat(denied).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
        }
        withVersionedEventStub(internalStub) { stub ->
          assertThat(stub.createBasicReport(request).name).isEqualTo(original.name)
        }
      }
      verify(reportsServiceMock, times(1)).createReport(any())
    }

  @Test
  fun `createBasicReport resumes using saved base filters after a configuration change`(): Unit =
    runBlocking {
      verifySavedBaseFilters(newBaseFilterId = "mrc")
    }

  @Test
  fun `createBasicReport resumes using saved base filters after the base filter is removed`():
    Unit = runBlocking { verifySavedBaseFilters(newBaseFilterId = null) }

  private suspend fun verifySavedBaseFilters(newBaseFilterId: String?) {
    stubAvailableModelLines(listOf(PROD_MODEL_LINE))
    val request =
      createModelLineBasicReportRequest("").copy {
        requestId = UUID.randomUUID().toString()
        basicReport = basicReport.copy { impressionQualificationFilters.clear() }
      }
    val downstreamRequests = mutableListOf<CreateReportRequest>()
    wheneverBlocking { reportsServiceMock.createReport(any()) } doAnswer
      { invocation ->
        val createRequest: CreateReportRequest = invocation.getArgument(0)
        downstreamRequests += createRequest
        if (downstreamRequests.size == 1) {
          throw Status.UNAVAILABLE.asRuntimeException()
        }
        createRequest.report.copy {
          name = "${createRequest.parent}/reports/${createRequest.reportId}"
        }
      }
    withVersionedEventStub(
      baseExternalImpressionQualificationFilterIds = listOf("ami"),
      eventMessageDescriptor = TEST_EVENT_DESCRIPTOR,
    ) { stub ->
      val interrupted = assertFailsWith<StatusException> { stub.createBasicReport(request) }
      assertThat(interrupted).status().code().isEqualTo(Status.Code.INTERNAL)
    }
    withVersionedEventStub(
      baseExternalImpressionQualificationFilterIds = listOfNotNull(newBaseFilterId),
      eventMessageDescriptor = TEST_EVENT_DESCRIPTOR,
    ) { stub ->
      val newRequest =
        request.copy {
          basicReportId = "new-filter-report"
          requestId = UUID.randomUUID().toString()
        }
      if (newBaseFilterId != null) {
        val fresh = stub.createBasicReport(newRequest)
        assertThat(
            fresh.effectiveImpressionQualificationFiltersList.single().impressionQualificationFilter
          )
          .isEqualTo("impressionQualificationFilters/$newBaseFilterId")
      } else {
        val invalid = assertFailsWith<StatusException> { stub.createBasicReport(newRequest) }
        assertThat(invalid).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
        val missing =
          assertFailsWith<StatusException> {
            internalBasicReportsService.getBasicReport(
              internalGetBasicReportRequest {
                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                externalBasicReportId = newRequest.basicReportId
              }
            )
          }
        assertThat(missing).status().code().isEqualTo(Status.Code.NOT_FOUND)
      }

      val resumed = stub.createBasicReport(request)
      assertThat(
          resumed.effectiveImpressionQualificationFiltersList.single().impressionQualificationFilter
        )
        .isEqualTo("impressionQualificationFilters/ami")
    }
    assertThat(downstreamRequests).hasSize(if (newBaseFilterId == null) 2 else 3)
    assertThat(downstreamRequests.last().requestId).isEqualTo(downstreamRequests.first().requestId)
    assertThat(downstreamRequests.last().report.reportingMetricEntriesList)
      .isEqualTo(downstreamRequests[0].report.reportingMetricEntriesList)
    if (newBaseFilterId != null) {
      assertThat(downstreamRequests[1].report.reportingMetricEntriesList)
        .isNotEqualTo(downstreamRequests[0].report.reportingMetricEntriesList)
    }
  }

  private suspend fun createVersionedEventReplayRequest(): CreateBasicReportRequest =
    createVersionedEventBasicReportRequest(
        PROD_MODEL_LINE.name,
        dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += LATER_FIELD_PATH }
        },
      )
      .copy { requestId = UUID.randomUUID().toString() }

  @Test
  fun `createBasicReport selects the first eligible PROD line supporting the population filter`():
    Unit = runBlocking {
    val incompatible = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 1)
    val compatible =
      versionedModelLine(
        PROD_MODEL_LINE.copy { name = "modelProviders/123/modelSuites/123/modelLines/compatible" },
        eventTemplateVersion = 2,
      )
    val otherCompatible =
      compatible.copy { name = "modelProviders/123/modelSuites/123/modelLines/other-compatible" }
    stubAvailableModelLines(listOf(incompatible, compatible, otherCompatible))
    val explicitRequest =
      createVersionedEventBasicReportRequest(
        incompatible.name,
        dimensionSpec {
          filters += eventFilter {
            terms += eventTemplateField {
              path = LATER_FIELD_PATH
              value = EventTemplateFieldKt.fieldValue { enumValue = "SEGMENT_A" }
            }
          }
        },
      )
    val implicitRequest =
      explicitRequest.copy {
        basicReport = basicReport.copy { clearModelLine() }
        requestId = UUID.randomUUID().toString()
      }

    withVersionedEventStub { stub ->
      val explicitError =
        assertFailsWith<StatusException> { stub.createBasicReport(explicitRequest) }
      assertThat(explicitError).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(explicitError).hasMessageThat().contains(incompatible.name)
      assertNoBasicReportCreated(explicitRequest)

      stubAvailableModelLines(listOf(incompatible, compatible.copy { eventTemplateVersion = 1 }))
      val noCompatibleLine =
        assertFailsWith<StatusException> { stub.createBasicReport(implicitRequest) }
      assertThat(noCompatibleLine).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertNoBasicReportCreated(implicitRequest)

      stubAvailableModelLines(listOf(incompatible, compatible, otherCompatible))
      val response = stub.createBasicReport(implicitRequest)
      assertThat(response.modelLine).isEmpty()
      assertThat(response.effectiveModelLine).isEqualTo(compatible.name)

      val savedReport = stub.getBasicReport(getBasicReportRequest { name = response.name })
      assertThat(savedReport.effectiveModelLine).isEqualTo(compatible.name)
    }
  }

  @Test
  fun `createBasicReport requires one ModelLine to support every population filter term`(): Unit =
    runBlocking {
      val legacy = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 1)
      val replacement =
        legacy.copy {
          name = "modelProviders/123/modelSuites/123/modelLines/replacement"
          eventTemplateVersion = 3
        }
      val supportsBoth =
        legacy.copy {
          name = "modelProviders/123/modelSuites/123/modelLines/overlap"
          eventTemplateVersion = 2
        }
      // The replacement line dropped the retired field, and the legacy line predates the later one.
      stubAvailableModelLines(listOf(replacement, legacy))
      val request =
        createVersionedEventBasicReportRequest(
          "",
          dimensionSpec {
            filters += eventFilter {
              terms += eventTemplateField {
                path = RETIRED_FIELD_PATH
                value = EventTemplateFieldKt.fieldValue { enumValue = "SEGMENT_B" }
              }
              terms += eventTemplateField {
                path = LATER_FIELD_PATH
                value = EventTemplateFieldKt.fieldValue { enumValue = "SEGMENT_A" }
              }
            }
          },
        )

      withVersionedEventStub { stub ->
        val error = assertFailsWith<StatusException> { stub.createBasicReport(request) }
        assertThat(error).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertNoBasicReportCreated(request)

        stubAvailableModelLines(listOf(replacement, legacy, supportsBoth))
        val report = stub.createBasicReport(request)
        assertThat(report.effectiveModelLine).isEqualTo(supportsBoth.name)
      }
    }

  @Test
  fun `createBasicReport uses the concurrently saved line for downstream metric specs`(): Unit =
    runBlocking {
      val incompatible = versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 1)
      val preferred =
        versionedModelLine(
          PROD_MODEL_LINE.copy { name = "modelProviders/123/modelSuites/123/modelLines/preferred" },
          eventTemplateVersion = 2,
        )
      val persisted =
        preferred.copy { name = "modelProviders/123/modelSuites/123/modelLines/saved" }
      stubAvailableModelLines(listOf(incompatible, preferred, persisted))
      val request =
        createVersionedEventReplayRequest().copy {
          basicReport = basicReport.copy { clearModelLine() }
        }
      val winningReportRequestId = UUID.randomUUID().toString()
      val concurrentCreateService =
        object : InternalBasicReportsCoroutineImplBase() {
          override suspend fun createBasicReport(
            request: InternalCreateBasicReportRequest
          ): InternalBasicReport {
            assertThat(request.basicReport.modelLineKey.cmmsModelLineId).isEqualTo("preferred")
            // Interleave the other create before the deduplicating write.
            internalBasicReportsService.createBasicReport(
              request.copy {
                basicReport =
                  basicReport.copy {
                    modelLineKey = modelLineKey.copy { cmmsModelLineId = "saved" }
                    createReportRequestId = winningReportRequestId
                  }
              }
            )
            return internalBasicReportsService.createBasicReport(request)
          }

          override suspend fun setExternalReportId(request: SetExternalReportIdRequest) =
            internalBasicReportsService.setExternalReportId(request)
        }
      withInternalBasicReportsStub(concurrentCreateService) { internalStub ->
        withVersionedEventStub(internalStub) { stub ->
          val response = stub.createBasicReport(request)
          assertThat(response.effectiveModelLine).isEqualTo(persisted.name)
        }
      }

      val downstreamRequest =
        argumentCaptor<CreateReportRequest> { verify(reportsServiceMock).createReport(capture()) }
          .firstValue
      assertThat(downstreamRequest.requestId).isEqualTo(winningReportRequestId)
      val metricSpecs =
        internalMetricCalculationSpecsService
          .listMetricCalculationSpecs(
            listMetricCalculationSpecsRequest {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              limit = 50
            }
          )
          .metricCalculationSpecsList
      assertThat(metricSpecs.map { it.cmmsModelLine }.toSet()).containsExactly(persisted.name)
    }

  @Test
  fun `createBasicReport returns basic report when grouping fields present in ModelLine version`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(versionedModelLine(PROD_MODEL_LINE, eventTemplateVersion = 2)))
    val request =
      createVersionedEventBasicReportRequest(
        PROD_MODEL_LINE.name,
        dimensionSpec {
          grouping =
            DimensionSpecKt.grouping {
              eventTemplateFields += LATER_FIELD_PATH
              eventTemplateFields += RETIRED_FIELD_PATH
            }
        },
      )

    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        buildVersionedEventService().createBasicReport(request)
      }

    assertThat(response.effectiveModelLine).isEqualTo(PROD_MODEL_LINE.name)
    assertThat(
        response.resultGroupSpecsList.single().dimensionSpec.grouping.eventTemplateFieldsList
      )
      .containsExactly(LATER_FIELD_PATH, RETIRED_FIELD_PATH)
  }

  @Test
  fun `createBasicReport checks permissions before ModelLine event template version`(): Unit =
    runBlocking {
      stubAvailableModelLines(listOf(versionedModelLine(DEV_MODEL_LINE, eventTemplateVersion = 3)))
      val request =
        createVersionedEventBasicReportRequest(
          DEV_MODEL_LINE.name,
          dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += RETIRED_FIELD_PATH }
          },
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, setOf(BasicReportsService.Permission.CREATE)) {
            buildVersionedEventService().createBasicReport(request)
          }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
      assertNoBasicReportCreated(request)
    }

  /** Returns [base] with the specified [eventTemplateVersion]. */
  private fun versionedModelLine(base: ModelLine, eventTemplateVersion: Int): ModelLine =
    modelLine {
      name = base.name
      type = base.type
      this.eventTemplateVersion = eventTemplateVersion
    }

  private suspend fun <T> withInternalBasicReportsStub(
    service: InternalBasicReportsCoroutineImplBase,
    block: suspend (InternalBasicReportsCoroutineStub) -> T,
  ): T {
    val serverName = InProcessServerBuilder.generateName()
    val server =
      InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(service)
        .build()
        .start()
    val channel = InProcessChannelBuilder.forName(serverName).directExecutor().build()
    try {
      return block(InternalBasicReportsCoroutineStub(channel))
    } finally {
      channel.shutdownNow()
      server.shutdownNow()
    }
  }

  private suspend fun <T> withVersionedEventStub(
    internalBasicReports: InternalBasicReportsCoroutineStub = internalBasicReportsService,
    defaultReportStartHour: BasicReportsService.ZonedHour? = null,
    baseExternalImpressionQualificationFilterIds: List<String> = emptyList(),
    scopes: Set<String> = SCOPES,
    eventMessageDescriptor: EventMessageDescriptor =
      EventMessageDescriptor(VersionedEvent.getDescriptor()),
    block: suspend (BasicReportsCoroutineStub) -> T,
  ): T {
    val serverName = InProcessServerBuilder.generateName()
    val server =
      InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(
          buildVersionedEventService(
              internalBasicReports,
              defaultReportStartHour,
              baseExternalImpressionQualificationFilterIds,
              eventMessageDescriptor,
            )
            .withTrustedPrincipalAuthentication()
        )
        .build()
        .start()
    val channel = InProcessChannelBuilder.forName(serverName).directExecutor().build()
    try {
      val stub =
        BasicReportsCoroutineStub(channel)
          .withCallCredentials(TrustedPrincipalAuthInterceptor.Credentials(PRINCIPAL, scopes))
      return block(stub)
    } finally {
      channel.shutdownNow()
      server.shutdownNow()
    }
  }

  /** Builds a [BasicReportsService] for [VersionedEvent]. */
  private fun buildVersionedEventService(
    internalBasicReports: InternalBasicReportsCoroutineStub = internalBasicReportsService,
    defaultReportStartHour: BasicReportsService.ZonedHour? = null,
    baseExternalImpressionQualificationFilterIds: List<String> = emptyList(),
    eventMessageDescriptor: EventMessageDescriptor =
      EventMessageDescriptor(VersionedEvent.getDescriptor()),
  ): BasicReportsService {
    return BasicReportsService(
      internalBasicReports,
      internalImpressionQualificationFiltersService,
      internalReportingSetsService,
      internalMetricCalculationSpecsService,
      reportsService,
      modelLinesService,
      eventMessageDescriptor,
      METRIC_SPEC_CONFIG,
      SecureRandom().asKotlinRandom(),
      authorization,
      MEASUREMENT_CONSUMER_CONFIGS,
      defaultReportStartHour = defaultReportStartHour,
      baseExternalImpressionQualificationFilterIds = baseExternalImpressionQualificationFilterIds,
      enableReportingSetReportingUnitComponents = true,
      multimeasurementBasicReportsEnabled = false,
      multimeasurementBasicReportsMeasurementConsumers = emptySet(),
    )
  }

  /** Creates a [VersionedEvent] request for [modelLine] with [dimensionSpec] and no IQF terms. */
  private suspend fun createVersionedEventBasicReportRequest(
    modelLine: String,
    dimensionSpec: DimensionSpec,
  ): CreateBasicReportRequest {
    val request = createModelLineBasicReportRequest(modelLine)
    return request.copy {
      basicReport =
        request.basicReport.copy {
          impressionQualificationFilters.clear()
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilter.CustomImpressionQualificationFilterSpec
                .getDefaultInstance()
          }
          resultGroupSpecs[0] = resultGroupSpecs[0].copy { this.dimensionSpec = dimensionSpec }
        }
    }
  }

  @Test
  fun `createBasicReport selects PROD ModelLine when no line requested`(): Unit = runBlocking {
    stubAvailableModelLines(listOf(DEV_MODEL_LINE, HOLDBACK_MODEL_LINE, PROD_MODEL_LINE))
    val request = createModelLineBasicReportRequest("")

    val response =
      withPrincipalAndScopes(PRINCIPAL, setOf(BasicReportsService.Permission.CREATE)) {
        service.createBasicReport(request)
      }

    assertThat(response.modelLine).isEmpty()
    assertThat(response.effectiveModelLine).isEqualTo(PROD_MODEL_LINE.name)
  }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when only non-PROD ModelLines available and no line requested`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(DEV_MODEL_LINE, HOLDBACK_MODEL_LINE))
    val request = createModelLineBasicReportRequest("")

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.NO_ACTIVE_MODEL_LINE.name
        }
      )
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when requested DEV ModelLine unavailable`():
    Unit = runBlocking {
    stubAvailableModelLines(listOf(PROD_MODEL_LINE))
    val request = createModelLineBasicReportRequest(DEV_MODEL_LINE.name)

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.MODEL_LINE_NOT_ACTIVE.name
          metadata[Errors.Metadata.MODEL_LINE.key] = DEV_MODEL_LINE.name
        }
      )
    assertNoBasicReportCreated(request)
  }

  @Test
  fun `createBasicReport uses line when model line not set and one valid line exists`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      val defaultModelLine = modelLine {
        name = "modelProviders/123/modelSuites/123/modelLines/DEFAULT"
        type = ModelLine.Type.PROD
      }
      whenever(modelLinesServiceMock.enumerateValidModelLines(any()))
        .thenReturn(enumerateValidModelLinesResponse { modelLines += defaultModelLine })

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport =
        BASIC_REPORT.copy {
          this.campaignGroup = campaignGroupKey.toName()
          reportingInterval = reportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 7
              day = 3
              hours = 5
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2026
              month = 1
              day = 5
            }
          }
          clearModelLine()
        }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response.modelLine).isEmpty()
      assertThat(response.effectiveModelLine).isEqualTo(defaultModelLine.name)

      // Verify kingdomModelLinesStub.enumerateValidModelLines was called
      verifyProtoArgument(
          modelLinesServiceMock,
          ModelLinesCoroutineImplBase::enumerateValidModelLines,
        )
        .isEqualTo(
          enumerateValidModelLinesRequest {
            parent = "modelProviders/-/modelSuites/-"
            timeInterval = interval {
              startTime = timestamp { seconds = 1751544000 }
              endTime = timestamp { seconds = 1767618000 }
            }
            dataProviders += DATA_PROVIDER_KEY.toName()
          }
        )

      val listMetricCalculationSpecsRequest = listMetricCalculationSpecsRequest {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        filter =
          ListMetricCalculationSpecsRequestKt.filter {
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        limit = 50
      }

      val createdMetricCalculationSpecs =
        internalMetricCalculationSpecsService
          .listMetricCalculationSpecs(listMetricCalculationSpecsRequest)
          .metricCalculationSpecsList

      assertThat(createdMetricCalculationSpecs.map { it.cmmsModelLine }.distinct())
        .containsExactly(defaultModelLine.name)
    }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when no valid model lines exist`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      // Return no model lines
      whenever(modelLinesServiceMock.enumerateValidModelLines(any()))
        .thenReturn(EnumerateValidModelLinesResponse.getDefaultInstance())

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport =
        BASIC_REPORT.copy {
          this.campaignGroup = campaignGroupKey.toName()
          reportingInterval = reportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 7
              day = 3
              hours = 5
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2026
              month = 1
              day = 5
            }
          }
          clearModelLine()
        }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.NO_ACTIVE_MODEL_LINE.name
          }
        )

      verifyProtoArgument(
          modelLinesServiceMock,
          ModelLinesCoroutineImplBase::enumerateValidModelLines,
        )
        .isEqualTo(
          enumerateValidModelLinesRequest {
            parent = "modelProviders/-/modelSuites/-"
            timeInterval = interval {
              startTime = timestamp { seconds = 1751544000 }
              endTime = timestamp { seconds = 1767618000 }
            }
            dataProviders += DATA_PROVIDER_KEY.toName()
          }
        )

      val internalException =
        assertFailsWith<StatusException> {
          internalBasicReportsService.getBasicReport(
            internalGetBasicReportRequest {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalBasicReportId = request.basicReportId
            }
          )
        }
      assertThat(internalException).status().code().isEqualTo(Status.Code.NOT_FOUND)

      val reportingSets =
        internalReportingSetsService
          .streamReportingSets(
            streamReportingSetsRequest {
              filter =
                StreamReportingSetsRequestKt.filter {
                  cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
                  externalCampaignGroupId = campaignGroupKey.reportingSetId
                }
            }
          )
          .toList()
      assertThat(reportingSets.map { it.externalReportingSetId })
        .containsExactly(campaignGroupKey.reportingSetId)
    }

  @Test
  fun `createBasicReport allows for IQFs to not be set`(): Unit = runBlocking {
    service =
      BasicReportsService(
        internalBasicReportsService,
        internalImpressionQualificationFiltersService,
        internalReportingSetsService,
        internalMetricCalculationSpecsService,
        reportsService,
        modelLinesService,
        TEST_EVENT_DESCRIPTOR,
        METRIC_SPEC_CONFIG,
        SecureRandom().asKotlinRandom(),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        defaultReportStartHour = null,
        baseExternalImpressionQualificationFilterIds =
          listOf(INTERNAL_AMI_IQF.externalImpressionQualificationFilterId),
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = emptySet(),
      )

    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val campaignGroup =
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
            }
        }
      }
    }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(response)
      .ignoringFields(BasicReport.CREATE_TIME_FIELD_NUMBER)
      .isEqualTo(
        basicReport.copy {
          name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
          campaignGroupDisplayName = campaignGroup.displayName
          state = BasicReport.State.RUNNING
          effectiveCampaignGroup = this.campaignGroup
          reportingInterval =
            basicReport.reportingInterval.copy {
              effectiveReportStart = basicReport.reportingInterval.reportStart
            }
          effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
            impressionQualificationFilter =
              ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
                .toName()
          }
        }
      )
    assertThat(response.createTime.seconds).isAtLeast(1)
  }

  @Test
  fun `createBasicReport combines user-set and system-set IQFs`(): Unit = runBlocking {
    service =
      BasicReportsService(
        internalBasicReportsService,
        internalImpressionQualificationFiltersService,
        internalReportingSetsService,
        internalMetricCalculationSpecsService,
        reportsService,
        modelLinesService,
        TEST_EVENT_DESCRIPTOR,
        METRIC_SPEC_CONFIG,
        SecureRandom().asKotlinRandom(),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        defaultReportStartHour = null,
        baseExternalImpressionQualificationFilterIds =
          listOf(INTERNAL_AMI_IQF.externalImpressionQualificationFilterId),
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = emptySet(),
      )

    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val campaignGroup =
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        impressionQualificationFilter =
          ImpressionQualificationFilterKey(MRC_IQF.externalImpressionQualificationFilterId).toName()
      }
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
            }
        }
      }
    }

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(response)
      .ignoringFields(BasicReport.CREATE_TIME_FIELD_NUMBER)
      .isEqualTo(
        basicReport.copy {
          name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
          campaignGroupDisplayName = campaignGroup.displayName
          state = BasicReport.State.RUNNING
          effectiveCampaignGroup = this.campaignGroup
          effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
            impressionQualificationFilter =
              ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
                .toName()
          }
          reportingInterval =
            basicReport.reportingInterval.copy {
              effectiveReportStart = basicReport.reportingInterval.reportStart
            }
          effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
            impressionQualificationFilter =
              ImpressionQualificationFilterKey(MRC_IQF.externalImpressionQualificationFilterId)
                .toName()
          }
        }
      )
    assertThat(response.createTime.seconds).isAtLeast(1)
  }

  @Test
  fun `createBasicReport combines user-set and system-set IQFs without duplicating`(): Unit =
    runBlocking {
      service =
        BasicReportsService(
          internalBasicReportsService,
          internalImpressionQualificationFiltersService,
          internalReportingSetsService,
          internalMetricCalculationSpecsService,
          reportsService,
          modelLinesService,
          TEST_EVENT_DESCRIPTOR,
          METRIC_SPEC_CONFIG,
          SecureRandom().asKotlinRandom(),
          authorization,
          MEASUREMENT_CONSUMER_CONFIGS,
          defaultReportStartHour = null,
          baseExternalImpressionQualificationFilterIds =
            listOf(
              INTERNAL_AMI_IQF.externalImpressionQualificationFilterId,
              INTERNAL_MRC_IQF.externalImpressionQualificationFilterId,
            ),
          multimeasurementBasicReportsEnabled = false,
          multimeasurementBasicReportsMeasurementConsumers = emptySet(),
        )

      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val campaignGroup =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              displayName = "displayName"
              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                }
            }
            externalReportingSetId = campaignGroupKey.reportingSetId
          }
        )

      val basicReport = basicReport {
        title = "title"
        this.campaignGroup = campaignGroupKey.toName()
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(MRC_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping =
              DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
            filters += eventFilter {
              terms += eventTemplateField {
                path = "person.age_group"
                value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
              }
            }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response)
        .ignoringFields(BasicReport.CREATE_TIME_FIELD_NUMBER)
        .isEqualTo(
          basicReport.copy {
            name = BasicReportKey(measurementConsumerKey, request.basicReportId).toName()
            campaignGroupDisplayName = campaignGroup.displayName
            state = BasicReport.State.RUNNING
            effectiveCampaignGroup = this.campaignGroup
            reportingInterval =
              basicReport.reportingInterval.copy {
                effectiveReportStart = basicReport.reportingInterval.reportStart
              }
            effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
              impressionQualificationFilter =
                ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
                  .toName()
            }
            effectiveImpressionQualificationFilters += reportingImpressionQualificationFilter {
              impressionQualificationFilter =
                ImpressionQualificationFilterKey(MRC_IQF.externalImpressionQualificationFilterId)
                  .toName()
            }
          }
        )
      assertThat(response.createTime.seconds).isAtLeast(1)
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when parent is missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "parent"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when parent is invalid`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = "1234"
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "parent"
        }
      )
  }

  @Test
  fun `createBasicReport throws PERMISSION_DENIED when caller does not have permission`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL.copy { name = "principals/other-mc-user" }, SCOPES) {
            service.createBasicReport(request)
          }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
      assertThat(exception).hasMessageThat().contains(BasicReportsService.Permission.CREATE)
      val span =
        spanExporter.finishedSpanItems.single { it.name == "reporting.basic_report.create" }
      assertThat(span.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
        .isEqualTo(BasicReportKey(measurementConsumerKey, request.basicReportId).toName())
      assertThat(span.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
        .isEqualTo("basic_report_creation")
      assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
      assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE))
        .isEqualTo("StatusRuntimeException")
    }

  @Test
  fun `createBasicReport throws PERMISSION_DENIED when caller does not have permission for DEV ModelLine`() =
    runBlocking {
      wheneverBlocking { permissionsServiceMock.checkPermissions(any()) } doAnswer
        { invocation ->
          val request: CheckPermissionsRequest = invocation.getArgument(0)
          checkPermissionsResponse {
            permissions +=
              request.permissionsList.intersect(
                listOf("permissions/${BasicReportsService.Permission.CREATE}")
              )
          }
        }
      val devModelLine = modelLine {
        name = ModelLineKey("1234", "1234", "1234").toName()
        type = ModelLine.Type.DEV
      }
      stubAvailableModelLines(listOf(devModelLine))
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")
      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )
      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )
      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport = basicReport {
          title = "title"
          campaignGroup = campaignGroupKey.toName()
          modelLine = devModelLine.name
          reportingInterval = reportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 7
              day = 3
              hours = 5
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2026
              month = 1
              day = 5
            }
          }
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            impressionQualificationFilter =
              ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
                .toName()
          }
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                  }
                }
              }
          }
          resultGroupSpecs += resultGroupSpec {
            title = "title"
            reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
            metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
            dimensionSpec = dimensionSpec {
              grouping =
                DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "person.age_group"
                  value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
              }
            }
            resultGroupMetricSpec = resultGroupMetricSpec {
              populationSize = true
              reportingUnit =
                ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                  nonCumulative =
                    ResultGroupMetricSpecKt.basicMetricSetSpec {
                      reach = true
                      percentReach = true
                      kPlusReach = 5
                      percentKPlusReach = true
                      averageFrequency = true
                      impressions = true
                      grps = true
                    }
                  cumulative =
                    ResultGroupMetricSpecKt.basicMetricSetSpec {
                      reach = true
                      percentReach = true
                    }
                  stackedIncrementalReach = false
                }
              component =
                ResultGroupMetricSpecKt.componentMetricSetSpec {
                  nonCumulative =
                    ResultGroupMetricSpecKt.basicMetricSetSpec {
                      reach = true
                      percentReach = true
                      kPlusReach = 5
                      percentKPlusReach = true
                      averageFrequency = true
                      impressions = true
                      grps = true
                    }
                  cumulative =
                    ResultGroupMetricSpecKt.basicMetricSetSpec {
                      reach = true
                      percentReach = true
                    }
                  nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                  cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                }
            }
          }
        }
        basicReportId = "a1234"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
      assertThat(exception)
        .hasMessageThat()
        .contains(BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE)
      assertNoBasicReportCreated(request)
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when basicReportId is missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report_id"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when basicReportId is invalid`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
      basicReportId = "1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report_id"
        }
      )
  }

  @Test
  fun `createBasicReport throws ALREADY_EXISTS when basicReport already exists`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
      basicReportId = "a1234"
    }

    val createdBasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.BASIC_REPORT_ALREADY_EXISTS.name
          metadata[Errors.Metadata.BASIC_REPORT.key] = createdBasicReport.name
        }
      )
    val failureSpan =
      spanExporter.finishedSpanItems.single {
        it.name == "reporting.basic_report.create" &&
          it.attributes.get(ReportTraceAttributes.OUTCOME) == "failed"
      }
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME))
      .isEqualTo(createdBasicReport.name)
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("basic_report_creation")
    assertThat(failureSpan.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .isEqualTo("StatusRuntimeException")
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when requestId is invalid`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
      basicReportId = "a1234"
      requestId = "1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "request_id"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when campaignGroup empty and components are DataProviders`() =
    runBlocking {
      // When campaign_group is not specified, reporting_unit components must be ReportingSets.
      // BASIC_REPORT uses a DataProvider component, so this is rejected.
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport = BASIC_REPORT
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].reporting_unit.components[0]"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when campaignGroup is invalid`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { campaignGroup = "1234" }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.campaign_group"
        }
      )
  }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when campaignGroup not found`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REPORTING_SET_NOT_FOUND.name
          metadata[Errors.Metadata.REPORTING_SET.key] = campaignGroupKey.toName()
        }
      )
  }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when campaignGroup not campaignGroup`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              clearExternalCampaignGroupId()
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )
      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport = BASIC_REPORT.copy { campaignGroup = campaignGroupKey.toName() }
        basicReportId = "a1234"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.CAMPAIGN_GROUP_INVALID.name
            metadata[Errors.Metadata.REPORTING_SET.key] = request.basicReport.campaignGroup
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when modelLine is invalid`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          modelLine = "1234"
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.model_line"
        }
      )
  }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when modelLine not part of valid list`(): Unit =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      val unusedModelLine = modelLine {
        name = "modelProviders/123/modelSuites/123/modelLines/unused"
        type = ModelLine.Type.PROD
      }
      whenever(modelLinesServiceMock.enumerateValidModelLines(any()))
        .thenReturn(enumerateValidModelLinesResponse { modelLines += unusedModelLine })

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport =
        BASIC_REPORT.copy {
          this.campaignGroup = campaignGroupKey.toName()
          reportingInterval = reportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 7
              day = 3
              hours = 5
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2026
              month = 1
              day = 5
            }
          }
          modelLine = ModelLineKey("a", "b", "c").toName()
        }

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.MODEL_LINE_NOT_ACTIVE.name
            metadata[Errors.Metadata.MODEL_LINE.key] = request.basicReport.modelLine
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportingInterval missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          clearReportingInterval()
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.reporting_interval"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportingInterval reportStart missing`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval = this.reportingInterval.copy { clearReportStart() }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start_time"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportingInterval reportEnd missing`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval = this.reportingInterval.copy { clearReportEnd() }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.reporting_interval.report_end"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart year missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportStart = this.reportStart.copy { clearYear() } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start.year"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart month missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportStart = this.reportStart.copy { clearMonth() } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start.month"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart day missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportStart = this.reportStart.copy { clearDay() } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start.day"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart minutes set`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportStart = this.reportStart.copy { minutes = 5 } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start.minutes"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart seconds set`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportStart = this.reportStart.copy { seconds = 5 } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start.seconds"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart nanos set`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportStart = this.reportStart.copy { nanos = 5 } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start.nanos"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStart time offset missing`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval =
              this.reportingInterval.copy {
                reportStart = this.reportStart.copy { clearTimeOffset() }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start.time_offset"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when report_start time_zone is invalid`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval =
              this.reportingInterval.copy {
                reportStart =
                  this.reportStart.copy { timeZone = timeZone { id = "America/Atlantis" } }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when report_start utc_offset is invalid`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval =
              this.reportingInterval.copy {
                reportStart = this.reportStart.copy { utcOffset = duration { seconds = 99999 } }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStartDate set but no default`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval =
              this.reportingInterval.copy {
                clearReportStart()
                reportStartDate = date {
                  year = 2021
                  month = 5
                  day = 1
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start_date"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStartDate year missing`() =
    runBlocking {
      service =
        BasicReportsService(
          internalBasicReportsService,
          internalImpressionQualificationFiltersService,
          internalReportingSetsService,
          internalMetricCalculationSpecsService,
          reportsService,
          modelLinesService,
          TEST_EVENT_DESCRIPTOR,
          METRIC_SPEC_CONFIG,
          SecureRandom().asKotlinRandom(),
          authorization,
          MEASUREMENT_CONSUMER_CONFIGS,
          defaultReportStartHour =
            BasicReportsService.ZonedHour(hour = 5, zoneId = ZoneId.of("America/Los_Angeles")),
          baseExternalImpressionQualificationFilterIds = emptyList(),
          multimeasurementBasicReportsEnabled = false,
          multimeasurementBasicReportsMeasurementConsumers = emptySet(),
        )

      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval =
              this.reportingInterval.copy {
                clearReportStart()
                reportStartDate = date {
                  month = 5
                  day = 1
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start_date.year"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStartDate month missing`() =
    runBlocking {
      service =
        BasicReportsService(
          internalBasicReportsService,
          internalImpressionQualificationFiltersService,
          internalReportingSetsService,
          internalMetricCalculationSpecsService,
          reportsService,
          modelLinesService,
          TEST_EVENT_DESCRIPTOR,
          METRIC_SPEC_CONFIG,
          SecureRandom().asKotlinRandom(),
          authorization,
          MEASUREMENT_CONSUMER_CONFIGS,
          defaultReportStartHour =
            BasicReportsService.ZonedHour(hour = 5, zoneId = ZoneId.of("America/Los_Angeles")),
          baseExternalImpressionQualificationFilterIds = emptyList(),
          multimeasurementBasicReportsEnabled = false,
          multimeasurementBasicReportsMeasurementConsumers = emptySet(),
        )

      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            reportingInterval =
              this.reportingInterval.copy {
                clearReportStart()
                reportStartDate = date {
                  year = 2021
                  day = 5
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.reporting_interval.report_start_date.month"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportStartDate day missing`() = runBlocking {
    service =
      BasicReportsService(
        internalBasicReportsService,
        internalImpressionQualificationFiltersService,
        internalReportingSetsService,
        internalMetricCalculationSpecsService,
        reportsService,
        modelLinesService,
        TEST_EVENT_DESCRIPTOR,
        METRIC_SPEC_CONFIG,
        SecureRandom().asKotlinRandom(),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        defaultReportStartHour =
          BasicReportsService.ZonedHour(hour = 5, zoneId = ZoneId.of("America/Los_Angeles")),
        baseExternalImpressionQualificationFilterIds = emptyList(),
        multimeasurementBasicReportsEnabled = false,
        multimeasurementBasicReportsMeasurementConsumers = emptySet(),
      )

    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy {
              clearReportStart()
              reportStartDate = date {
                year = 2021
                month = 5
              }
            }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_start_date.day"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportEnd year missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportEnd = this.reportEnd.copy { clearYear() } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_end.year"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportEnd month missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportEnd = this.reportEnd.copy { clearMonth() } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_end.month"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportEnd day missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportEnd = this.reportEnd.copy { clearDay() } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.reporting_interval.report_end.day"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportEnd day negative`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          reportingInterval =
            this.reportingInterval.copy { reportEnd = this.reportEnd.copy { day = -5 } }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.reporting_interval.report_end"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting IQFs missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          impressionQualificationFilters.clear()
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.impression_qualification_filters"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting IQFs have invalid IQF name`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              impressionQualificationFilter = "1234"
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].impression_qualification_filter"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when IQFs have 2 custom filters`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          impressionQualificationFilters.clear()
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                  }
                }
              }
          }
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                  }
                }
              }
          }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.impression_qualification_filters"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom same as non-custom`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          impressionQualificationFilters.clear()
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            impressionQualificationFilter =
              ImpressionQualificationFilterKey(MRC_IQF.externalImpressionQualificationFilterId)
                .toName()
          }
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                  }
                }
              }
          }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.impression_qualification_filters"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom has spec with no media type`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {}
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].custom.filter_specs[0].media_type"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom has 2 filter spec for media type`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { boolValue = true }
                      }
                    }
                  }
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { boolValue = true }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].custom.filter_specs"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom filter spec filters missing terms`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.VIDEO
                    filters += eventFilter {}
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].custom.filter_specs[0].filters[0].terms"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom filter spec filters terms no path`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.VIDEO
                    filters += eventFilter {
                      terms += eventTemplateField {
                        value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].custom.filter_specs[0].filters[0].terms[0].path"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom filter spec filters terms no value`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField { path = "banner_ad.viewable" }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].custom.filter_specs[0].filters[0].terms[0].value"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting IQF no name nor custom`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {}
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].selector"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when result group specs missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          resultGroupSpecs.clear()
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "basic_report.result_group_specs"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when result group specs reporting unit missing`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] = resultGroupSpecs[0].copy { clearReportingUnit() }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].reporting_unit"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when two specs share dim and selector but differ in DayOfWeek`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      // Two specs share reporting_unit, dimension_spec, and selector kind
      // (weekly), but differ in DayOfWeek. The post-processor groups by
      // (selector kind), not by full metric_frequency value, so these would
      // collapse to the same dim and silently overwrite each other's
      // measurements during noise correction. Reject up front.
      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs +=
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.TUESDAY }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[1].metric_frequency"
          }
        )
      // Error message references BOTH colliding entries by index so a
      // consumer can directly inspect the prior spec, not just the
      // failing one.
      assertThat(exception.status.description).contains("result_group_specs[0].metric_frequency")
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when specs differ only in filter order and DayOfWeek`() =
    runBlocking {
      // Two specs whose dimension_spec.filters lists are the SAME conjunction
      // but in PERMUTED order, and which differ only in DayOfWeek. The
      // downstream pipeline normalizes filter order before generating RSRs
      // (Normalization.normalizeEventFilters), so these would collapse to the
      // same dim in the post-processor -- the same silent-overwrite bug as
      // the DayOfWeek-only case above. The collision key must canonicalize
      // (sort filters) before comparing, otherwise this slips through.
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            // BASIC_REPORT.resultGroupSpecs[0].dimensionSpec.filters is
            // [age_group=18_TO_34, gender=MALE]. Reverse it and pair with a
            // different DayOfWeek -- raw `toByteString()` would treat the two
            // as distinct dims.
            val original = resultGroupSpecs[0]
            val reversedFilters = original.dimensionSpec.filtersList.reversed()
            resultGroupSpecs +=
              original.copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.TUESDAY }
                dimensionSpec =
                  original.dimensionSpec.copy {
                    filters.clear()
                    filters += reversedFilters
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[1].metric_frequency"
          }
        )
      assertThat(exception.status.description).contains("result_group_specs[0].metric_frequency")
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when specs differ only in grouping field order and DayOfWeek`() =
    runBlocking {
      // Two specs whose dimension_spec.grouping.event_template_fields lists are
      // the SAME set but in PERMUTED order, paired with different DayOfWeeks.
      // Grouping is consumed as a set downstream (each path appears at most
      // once per the proto contract), so these would collapse to the same dim
      // in the post-processor. normalizeDimensionSpec sorts the grouping list
      // before keying; without that sort, raw `toByteString()` would treat the
      // two specs as distinct dims.
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            // Replace the seed spec's grouping with [gender, social_grade_group]
            // and clear filters so neither grouping path overlaps a filter path
            // (the existing validator forbids that within a single dimensionSpec).
            // Then add a sibling spec with the PERMUTED grouping order and a
            // different DayOfWeek -- the only difference between the two specs.
            val original = resultGroupSpecs[0]
            val baseGrouping = listOf("person.gender", "person.social_grade_group")
            resultGroupSpecs.clear()
            resultGroupSpecs +=
              original.copy {
                dimensionSpec =
                  original.dimensionSpec.copy {
                    grouping = DimensionSpecKt.grouping { eventTemplateFields += baseGrouping }
                    filters.clear()
                  }
              }
            resultGroupSpecs +=
              original.copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.TUESDAY }
                dimensionSpec =
                  original.dimensionSpec.copy {
                    grouping =
                      DimensionSpecKt.grouping { eventTemplateFields += baseGrouping.reversed() }
                    filters.clear()
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[1].metric_frequency"
          }
        )
      assertThat(exception.status.description).contains("result_group_specs[0].metric_frequency")
    }

  @Test
  fun `createBasicReport accepts duplicate result_group_specs with identical metric_frequency`():
    Unit = runBlocking {
    // Two specs sharing dim AND identical metric_frequency value. These
    // dedup at the job-level (collapsed to a single RSR) and must NOT be
    // rejected by the collision validator. Pins the
    // `existing.frequency != frequency` short-circuit in the
    // ResultGroupSpecCollisionKey check.
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          // Append an exact duplicate of resultGroupSpecs[0].
          resultGroupSpecs += resultGroupSpecs[0]
        }
      basicReportId = "a1234"
    }

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
  }

  @Test
  fun `createBasicReport accepts specs that differ in reporting unit and metric_frequency`(): Unit =
    runBlocking {
      // Two specs that differ in reportingUnit AND metric_frequency. The
      // collision key includes reportingUnit, so this is not a collision
      // and must NOT be rejected. Pins that the collision check isn't
      // over-eager when only metric_frequency differs.
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
              // Campaign group must contain both DPs since the second spec's
              // reportingUnit references the second DP.
              primitive =
                ReportingSetKt.primitive {
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                      cmmsEventGroupId = "1235"
                    }
                  eventGroupKeys +=
                    ReportingSetKt.PrimitiveKt.eventGroupKey {
                      cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId + "b"
                      cmmsEventGroupId = "1236"
                    }
                }
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs +=
              resultGroupSpecs[0].copy {
                reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() + "b" }
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.TUESDAY }
              }
          }
        basicReportId = "a1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
    }

  @Test
  fun `createBasicReport accepts specs that differ in dimension_spec and metric_frequency`(): Unit =
    runBlocking {
      // Two specs that differ in dimensionSpec AND metric_frequency. The
      // collision key includes dimensionSpec, so this is not a collision
      // and must NOT be rejected.
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            val original = resultGroupSpecs[0]
            resultGroupSpecs +=
              original.copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.TUESDAY }
                dimensionSpec =
                  original.dimensionSpec.copy {
                    filters.clear()
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }

      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
    }

  @Test
  fun `createBasicReport accepts specs that differ only in selector kind`(): Unit = runBlocking {
    // Two specs sharing dim but differing in metric_frequency selector
    // kind (one weekly, one total). This is the legitimate cross-window
    // pairing the reconciler in PR #4054 is designed to handle and must
    // NOT be rejected. Pins that selectorCase distinguishes the
    // collision key.
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          val original = resultGroupSpecs[0]
          resultGroupSpecs +=
            original.copy {
              metricFrequency = metricFrequencySpec { total = true }
              // When metric_frequency is total, non_cumulative metrics are
              // forbidden (redundant with cumulative). Clear them.
              resultGroupMetricSpec =
                original.resultGroupMetricSpec.copy {
                  reportingUnit =
                    original.resultGroupMetricSpec.reportingUnit.copy { clearNonCumulative() }
                  component =
                    original.resultGroupMetricSpec.component.copy {
                      clearNonCumulative()
                      clearNonCumulativeUnique()
                    }
                }
            }
        }
      basicReportId = "a1234"
    }

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting unit missing components`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] = resultGroupSpecs[0].copy { reportingUnit = reportingUnit {} }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].reporting_unit.components"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting unit component invalid format`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy { reportingUnit = reportingUnit { components += "1234" } }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].reporting_unit.components[0]"
          }
        )
    }

  @Test
  fun `createBasicReport throws FAILED_PRECONDITION when component not in campaign group`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                reportingUnit = reportingUnit { components += DataProviderKey("4321").toName() }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.DATA_PROVIDER_NOT_FOUND_FOR_CAMPAIGN_GROUP.name
            metadata[Errors.Metadata.REPORTING_SET.key] =
              "measurementConsumers/1234/reportingSets/1234"
            metadata[Errors.Metadata.DATA_PROVIDER.key] = "dataProviders/4321"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec missing`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          resultGroupSpecs[0] = resultGroupSpecs[0].copy { clearDimensionSpec() }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.result_group_specs[0].dimension_spec"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec template fields missing`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    grouping = DimensionSpecKt.grouping {}
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].dimension_spec.grouping.event_template_fields"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec template field nonexistent`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.height" }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("exist")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.height"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimensionspec templatefield not groupable`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    grouping =
                      DimensionSpecKt.grouping { eventTemplateFields += "banner_ad.viewable" }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("groupable")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "banner_ad.viewable"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec filter 0 terms`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {}
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].dimension_spec.filters[2].terms"
          }
        )
    }

  @Test
  fun `createBasicReport returns basic report when dimension spec filter has multiple terms`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    // Replaces the single-term `person.age_group` filter with a two-term
                    // disjunction, retaining the sibling `person.gender` filter so that the
                    // dimension spec is a conjunction of filters where one is a disjunction.
                    filters[0] = eventFilter {
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

      assertThat(response.createTime.seconds).isAtLeast(1)
      assertThat(response.resultGroupSpecsList[0].dimensionSpec.filtersList[0].termsList)
        .containsExactly(
          eventTemplateField {
            path = "person.age_group"
            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
          },
          eventTemplateField {
            path = "person.age_group"
            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
          },
        )
        .inOrder()
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec filter term no path`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].dimension_spec.filters[2].terms[0].path"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec filter term path not exist`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.height"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.height"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimensionspec filter term not filterable`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("filterable")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "banner_ad.viewable"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimensionspec filter term in grouping`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    grouping =
                      DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].dimension_spec.filters[0].terms[0]"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec filter term no value`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField { path = "person.age_group" }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].dimension_spec.filters[2].terms[0].value"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension string_value set for Duration`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "video_ad.length"
                        value = EventTemplateFieldKt.fieldValue { stringValue = "1s" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "video_ad.length"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension enum_value set for Duration`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "video_ad.length"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "1s" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "video_ad.length"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension bool_value set for Duration`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "video_ad.length"
                        value = EventTemplateFieldKt.fieldValue { boolValue = true }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "video_ad.length"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension float_value set for Duration`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "video_ad.length"
                        value = EventTemplateFieldKt.fieldValue { floatValue = 1.0f }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "video_ad.length"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension spec string_value set for Enum`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.gender"
                        value = EventTemplateFieldKt.fieldValue { stringValue = "MALE" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.gender"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when invalid dimension enum_value set for Enum`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.gender"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "dinosaur" }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.gender"
          }
        )
    }

  /**
   * Regression for the orphan-row property that every pre-internal-create validation block is
   * responsible for: a request that fails validation must fail on `createBasicReport` AND leave no
   * internal BasicReport row behind. Uses the "wrong enum value" rejection path
   * (`CreateBasicReportRequestValidation` -> `EventTemplateFieldInvalid`, exits at the
   * request-validation stage well before the CEL compile-check block runs). Any block that is
   * reordered past `internalCreate` -- including CEL validation -- would fail the `getBasicReport
   * ... NOT_FOUND` assertion below.
   *
   * This specifically pins request-validation ordering, not CEL-validation ordering. Every
   * user-input filter shape that would reach the CEL block on the current test event templates is
   * already rejected by `CreateBasicReportRequestValidation` upstream
   * (`validateEventTemplateFieldValue` unconditionally rejects `FLOAT_VALUE` from user input,
   * requires `selectorCase` to match the field's protobuf type for all other cases, and requires
   * enum names to be valid). The CEL block is defense-in-depth against future regressions in those
   * upstream validators or against `toCelValue` receiving a value shape it does not round-trip
   * safely (see `CelPredicates`'s KDoc for the specific classes it backstops).
   *
   * Constructing a service-level test that reaches the CEL block would require injecting a test
   * double for one of the upstream validators or adding a STRING / FLOAT-typed
   * `IMPRESSION_QUALIFICATION` field to the test event template; both are out of scope. The CEL
   * block's routing is covered directly by unit tests in `BasicReportTransformationsTest` (`Custom
   * IQF with bad CEL ...`, `Base IQF with bad CEL ...`, `Named IQF with bad CEL ...`).
   */
  @Test
  fun `createBasicReport with bad request leaves no internal BasicReport row`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          resultGroupSpecs[0] =
            resultGroupSpecs[0].copy {
              dimensionSpec =
                BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "person.gender"
                      value = EventTemplateFieldKt.fieldValue { enumValue = "dinosaur" }
                    }
                  }
                }
            }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)

    // Orphan-prevention: the failing request must not have created an internal row.
    val notFound =
      assertFailsWith<io.grpc.StatusException> {
        internalBasicReportsService.getBasicReport(
          internalGetBasicReportRequest {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalBasicReportId = request.basicReportId
          }
        )
      }
    assertThat(notFound.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension bool_value set for Enum`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.gender"
                        value = EventTemplateFieldKt.fieldValue { boolValue = true }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.gender"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when dimension float_value set for Enum`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                dimensionSpec =
                  BASIC_REPORT.resultGroupSpecsList[0].dimensionSpec.copy {
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.gender"
                        value = EventTemplateFieldKt.fieldValue { floatValue = 1f }
                      }
                    }
                  }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.gender"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF filter 0 terms`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          impressionQualificationFilters.clear()
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {}
                }
              }
          }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.impression_qualification_filters[0].custom.filter_specs[0].filters[0].terms"
        }
      )
  }

  @Test
  fun `createBasicReport returns basic report when custom IQF filter has 2 terms`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          impressionQualificationFilters.clear()
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY
                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = true }
                    }
                    terms += eventTemplateField {
                      path = "banner_ad.viewable"
                      value = EventTemplateFieldKt.fieldValue { boolValue = false }
                    }
                  }
                }
              }
          }
        }
      basicReportId = "a1234"
    }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }

    assertThat(response.createTime.seconds).isAtLeast(1)
    assertThat(
        response.impressionQualificationFiltersList
          .single()
          .custom
          .filterSpecList
          .single()
          .filtersList
          .single()
          .termsList
      )
      .hasSize(2)
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF filter term path not exist`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.height"
                        value = EventTemplateFieldKt.fieldValue { boolValue = false }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("exist")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "banner_ad.height"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF filter term not IQ`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "person.gender"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("impression qualification")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "person.gender"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF field diff media type than spec`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.VIDEO
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { boolValue = true }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("media_type")
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.impression_qualification_filters[0].custom.filter_specs[0].filters[0].terms[0].path"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF string_value set for Bool`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { stringValue = "true" }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "banner_ad.viewable"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF enum_value set for Bool`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "TRUE" }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "banner_ad.viewable"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF float_value set for Bool`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.DISPLAY
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "banner_ad.viewable"
                        value = EventTemplateFieldKt.fieldValue { floatValue = 1f }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "banner_ad.viewable"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF bool_value set for Double`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.VIDEO
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "video_ad.viewed_fraction"
                        value = EventTemplateFieldKt.fieldValue { boolValue = true }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "video_ad.viewed_fraction"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when custom IQF float_value set for Double`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              custom =
                ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                  filterSpec += impressionQualificationFilterSpec {
                    mediaType = MediaType.VIDEO
                    filters += eventFilter {
                      terms += eventTemplateField {
                        path = "video_ad.viewed_fraction"
                        value = EventTemplateFieldKt.fieldValue { floatValue = 1f }
                      }
                    }
                  }
                }
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.EVENT_TEMPLATE_FIELD_INVALID.name
            metadata[Errors.Metadata.EVENT_TEMPLATE_FIELD_PATH.key] = "video_ad.viewed_fraction"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when result group metric spec missing`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] = resultGroupSpecs[0].copy { clearResultGroupMetricSpec() }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec"
          }
        )
    }

  @Test
  fun `createBasicReport throws UNIMPLEMENTED when component intersection set`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          resultGroupSpecs[0] =
            resultGroupSpecs[0].copy {
              resultGroupMetricSpec = resultGroupMetricSpec {
                componentIntersection =
                  ResultGroupMetricSpecKt.componentIntersectionMetricSetSpec {}
              }
            }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.UNIMPLEMENTED)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.FIELD_UNIMPLEMENTED.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.result_group_specs[0].result_group_metric_spec.component_intersection"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when metric frequency not set`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
          }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val request = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      basicReport =
        BASIC_REPORT.copy {
          campaignGroup = campaignGroupKey.toName()
          resultGroupSpecs[0] = resultGroupSpecs[0].copy { clearMetricFrequency() }
        }
      basicReportId = "a1234"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] =
            "basic_report.result_group_specs[0].metric_frequency"
        }
      )
  }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting unit non cumulative with total`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { total = true }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  reportingUnit =
                    ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                      nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec {}
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.reporting_unit.non_cumulative"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when component non cumulative with total`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { total = true }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  component =
                    ResultGroupMetricSpecKt.componentMetricSetSpec {
                      nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec {}
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.component.non_cumulative"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when component non cumulative unique with total`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { total = true }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  component =
                    ResultGroupMetricSpecKt.componentMetricSetSpec {
                      nonCumulativeUnique =
                        ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.component.non_cumulative_unique"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reportingunit non cumulative 0 kplusReach`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  reportingUnit =
                    ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                      nonCumulative =
                        ResultGroupMetricSpecKt.basicMetricSetSpec {
                          kPlusReach = 0
                          percentKPlusReach = true
                        }
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.reporting_unit.non_cumulative.k_plus_reach"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when stacked reach set with weekly`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  reportingUnit =
                    ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                      stackedIncrementalReach = true
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.reporting_unit.stacked_incremental_reach"
          }
        )
    }

  @Test
  fun `createBasicReport throws UNIMPLEMENTED when reportingunit cumulative weekly impressions`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  reportingUnit =
                    ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                      cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.UNIMPLEMENTED)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.FIELD_UNIMPLEMENTED.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.reporting_unit.cumulative"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when component non cumulative 0 kplusReach`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  component =
                    ResultGroupMetricSpecKt.componentMetricSetSpec {
                      nonCumulative =
                        ResultGroupMetricSpecKt.basicMetricSetSpec {
                          kPlusReach = 0
                          percentKPlusReach = true
                        }
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.component.non_cumulative.k_plus_reach"
          }
        )
    }

  @Test
  fun `createBasicReport throws UNIMPLEMENTED when component weekly cumulative has impressions`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            resultGroupSpecs[0] =
              resultGroupSpecs[0].copy {
                metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                resultGroupMetricSpec = resultGroupMetricSpec {
                  component =
                    ResultGroupMetricSpecKt.componentMetricSetSpec {
                      cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                    }
                }
              }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.UNIMPLEMENTED)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.FIELD_UNIMPLEMENTED.name
            metadata[Errors.Metadata.FIELD_NAME.key] =
              "basic_report.result_group_specs[0].result_group_metric_spec.component.cumulative"
          }
        )
    }

  @Test
  fun `createBasicReport throws INVALID_ARGUMENT when reporting IQFs IQF not found`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
              externalCampaignGroupId = campaignGroupKey.reportingSetId
            }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val badIQF = ImpressionQualificationFilterKey("junk").toName()

      val request = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        basicReport =
          BASIC_REPORT.copy {
            campaignGroup = campaignGroupKey.toName()
            impressionQualificationFilters.clear()
            impressionQualificationFilters += reportingImpressionQualificationFilter {
              impressionQualificationFilter = badIQF
            }
          }
        basicReportId = "a1234"
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.createBasicReport(request) }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception)
        .errorInfo()
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.IMPRESSION_QUALIFICATION_FILTER_NOT_FOUND.name
            metadata[Errors.Metadata.IMPRESSION_QUALIFICATION_FILTER.key] = badIQF
          }
        )
    }

  @Test
  fun `getBasicReport with createBasicReport returns basic report when found`() = runBlocking {
    val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
    val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer {
        cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
      }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet = internalReportingSet {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
          externalCampaignGroupId = campaignGroupKey.reportingSetId
          displayName = "displayName"
          primitive =
            ReportingSetKt.primitive {
              eventGroupKeys +=
                ReportingSetKt.PrimitiveKt.eventGroupKey {
                  cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                  cmmsEventGroupId = "1235"
                }
            }
        }
        externalReportingSetId = campaignGroupKey.reportingSetId
      }
    )

    val basicReport = basicReport {
      title = "title"
      this.campaignGroup = campaignGroupKey.toName()
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        impressionQualificationFilter =
          ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId).toName()
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        custom =
          ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
            filterSpec += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          populationSize = true
          reportingUnit =
            ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
              nonCumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                  kPlusReach = 5
                  percentKPlusReach = true
                  averageFrequency = true
                  impressions = true
                  grps = true
                }
              cumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                }
              stackedIncrementalReach = false
            }
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                  kPlusReach = 5
                  percentKPlusReach = true
                  averageFrequency = true
                  impressions = true
                  grps = true
                }
              cumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                }
              nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
            }
        }
      }
    }

    val createBasicReportRequest = createBasicReportRequest {
      parent = measurementConsumerKey.toName()
      this.basicReport = basicReport
      basicReportId = "a1234"
    }

    val createdBasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.createBasicReport(createBasicReportRequest)
      }

    val request = getBasicReportRequest { name = createdBasicReport.name }

    val response = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.getBasicReport(request) }

    assertThat(response).isEqualTo(createdBasicReport)
  }

  @Test
  fun `getBasicReport with createBasicReport with model line returns basic report when found`() =
    runBlocking {
      val measurementConsumerKey = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID)
      val campaignGroupKey = ReportingSetKey(measurementConsumerKey, "1234")

      val specifiedModelLine = modelLine {
        name = ModelLineKey("1234", "1234", "1234").toName()
        type = ModelLine.Type.PROD
      }
      whenever(modelLinesServiceMock.enumerateValidModelLines(any()))
        .thenReturn(enumerateValidModelLinesResponse { modelLines += specifiedModelLine })

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer {
          cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
        }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet = internalReportingSet {
            cmmsMeasurementConsumerId = measurementConsumerKey.measurementConsumerId
            externalCampaignGroupId = campaignGroupKey.reportingSetId
            displayName = "displayName"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
                    cmmsEventGroupId = "1235"
                  }
              }
          }
          externalReportingSetId = campaignGroupKey.reportingSetId
        }
      )

      val basicReport = basicReport {
        title = "title"
        this.campaignGroup = campaignGroupKey.toName()
        reportingInterval = reportingInterval {
          reportStart = dateTime {
            year = 2025
            month = 7
            day = 3
            hours = 5
            timeZone = timeZone { id = "America/Los_Angeles" }
          }
          reportEnd = date {
            year = 2026
            month = 1
            day = 5
          }
        }
        modelLine = specifiedModelLine.name
        impressionQualificationFilters += reportingImpressionQualificationFilter {
          impressionQualificationFilter =
            ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId)
              .toName()
        }
        resultGroupSpecs += resultGroupSpec {
          title = "title"
          reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }

      val createBasicReportRequest = createBasicReportRequest {
        parent = measurementConsumerKey.toName()
        this.basicReport = basicReport
        basicReportId = "a1234"
      }

      val createdBasicReport =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.createBasicReport(createBasicReportRequest)
        }

      assertThat(createdBasicReport.effectiveModelLine).isEqualTo(createdBasicReport.modelLine)

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.getBasicReport(getBasicReportRequest { name = createdBasicReport.name })
        }

      assertThat(response).isEqualTo(createdBasicReport)
    }

  @Test
  fun `getBasicReport returns basic report when found`(): Unit = runBlocking {
    val cmmsMeasurementConsumerId = "1234"
    val cmmsDataProviderId = "1235"
    val reportingSetId = "4322"
    val basicReportId = "4321"
    val impressionQualificationFilterId = "ami"

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalCampaignGroupId = reportingSetId
          }
        externalReportingSetId = reportingSetId
      }
    )

    var internalBasicReport = internalBasicReport {
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      externalBasicReportId = basicReportId
      externalCampaignGroupId = reportingSetId
      campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
      details = basicReportDetails {
        title = "title"
        reportingInterval = internalReportingInterval {
          reportStart = dateTime { day = 3 }
          reportEnd = date { day = 5 }
        }
        impressionQualificationFilters += internalReportingImpressionQualificationFilter {
          externalImpressionQualificationFilterId = impressionQualificationFilterId
        }
        impressionQualificationFilters += internalReportingImpressionQualificationFilter {
          filterSpecs += internalImpressionQualificationFilterSpec {
            mediaType = InternalImpressionQualificationFilterSpec.MediaType.VIDEO

            filters += internalEventFilter {
              terms += internalEventTemplateField {
                path = "common.age_group"
                value = InternalEventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
              }
            }

            filters += internalEventFilter {
              terms += internalEventTemplateField {
                path = "common.gender"
                value = InternalEventTemplateFieldKt.fieldValue { enumValue = "MALE" }
              }
            }
          }

          filterSpecs += internalImpressionQualificationFilterSpec {
            mediaType = InternalImpressionQualificationFilterSpec.MediaType.DISPLAY

            filters += internalEventFilter {
              terms += internalEventTemplateField {
                path = "common.age_group"
                value = InternalEventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
              }
            }
          }

          filterSpecs += internalImpressionQualificationFilterSpec {
            mediaType = InternalImpressionQualificationFilterSpec.MediaType.OTHER

            filters += internalEventFilter {
              terms += internalEventTemplateField {
                path = "common.age_group"
                value = InternalEventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
              }
            }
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
                      reportingUnitComponentSummary +=
                        InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          this.cmmsDataProviderId = cmmsDataProviderId
                          cmmsDataProviderDisplayName = "display"
                          externalReportingSetId = COMPONENT_EXTERNAL_REPORTING_SET_ID
                          eventGroupSummaries +=
                            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                                cmmsEventGroupId = "12345"
                              }
                          eventGroupSummaries +=
                            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                                cmmsEventGroupId = "123456"
                              }
                        }
                      reportingUnitComponentSummary +=
                        InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          this.cmmsDataProviderId = cmmsDataProviderId
                          cmmsDataProviderDisplayName = "display"
                          externalReportingSetId = COMPONENT_EXTERNAL_REPORTING_SET_ID
                          eventGroupSummaries +=
                            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                                cmmsEventGroupId = "12345"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime = timestamp { seconds = 10 }
                  cumulativeMetricStartTime = timestamp { seconds = 12 }
                  metricEndTime = timestamp { seconds = 20 }
                  metricFrequencySpec = internalMetricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  dimensionSpecSummary =
                    InternalResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += internalEventTemplateField {
                        path = "person.gender"
                        value = InternalEventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }

                      filters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "person.age_group"
                          value =
                            InternalEventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                        }
                      }

                      filters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "person.social_grade_group"
                          value = InternalEventTemplateFieldKt.fieldValue { enumValue = "A_B_C1" }
                        }
                      }
                    }
                  filter = internalReportingImpressionQualificationFilter {
                    externalImpressionQualificationFilterId = impressionQualificationFilterId
                  }
                }

              metricSet =
                InternalResultGroupKt.metricSet {
                  populationSize = 1000
                  reportingUnit =
                    InternalResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 1
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 2
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      stackedIncrementalReach += 10
                      stackedIncrementalReach += 15
                    }
                  components +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = cmmsDataProviderId
                      value =
                        InternalResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 1
                              percentReach = 0.1f
                              kPlusReach += 1
                              kPlusReach += 2
                              percentKPlusReach += 0.1f
                              percentKPlusReach += 0.2f
                              averageFrequency = 0.1f
                              impressions = 1
                              grps = 0.1f
                            }
                          cumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 2
                              percentReach = 0.2f
                              kPlusReach += 2
                              kPlusReach += 4
                              percentKPlusReach += 0.2f
                              percentKPlusReach += 0.4f
                              averageFrequency = 0.2f
                              impressions = 2
                              grps = 0.2f
                            }
                          nonCumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                          cumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                        }
                    }
                  components +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = cmmsDataProviderId + "b"
                      value =
                        InternalResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 10
                              percentReach = 0.1f
                              kPlusReach += 1
                              kPlusReach += 2
                              percentKPlusReach += 0.1f
                              percentKPlusReach += 0.2f
                              averageFrequency = 0.1f
                              impressions = 1
                              grps = 0.1f
                            }
                          cumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 5
                              percentReach = 0.2f
                              kPlusReach += 2
                              kPlusReach += 4
                              percentKPlusReach += 0.2f
                              percentKPlusReach += 0.4f
                              averageFrequency = 0.2f
                              impressions = 2
                              grps = 0.2f
                            }
                          nonCumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 10 }
                          cumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 10 }
                        }
                    }
                  componentIntersections +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 15
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      cmmsDataProviderIds += cmmsDataProviderId
                      cmmsDataProviderIds += cmmsDataProviderId + "1"
                    }
                  componentIntersections +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 25
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 30
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      cmmsDataProviderIds += cmmsDataProviderId
                    }
                }
            }

          results +=
            InternalResultGroupKt.result {
              metadata =
                InternalResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    InternalResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          this.cmmsDataProviderId = cmmsDataProviderId
                          cmmsDataProviderDisplayName = "display"
                          externalReportingSetId = COMPONENT_EXTERNAL_REPORTING_SET_ID
                          eventGroupSummaries +=
                            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                                cmmsEventGroupId = "12345"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime = timestamp { seconds = 10 }
                  cumulativeMetricStartTime = timestamp { seconds = 12 }
                  metricEndTime = timestamp { seconds = 20 }
                  metricFrequencySpec = internalMetricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    InternalResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += internalEventTemplateField {
                        path = "person.gender"
                        value = InternalEventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }

                      filters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "person.age_group"
                          value =
                            InternalEventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                        }
                      }
                    }
                  filter = internalReportingImpressionQualificationFilter {
                    filterSpecs += internalImpressionQualificationFilterSpec {
                      mediaType = InternalImpressionQualificationFilterSpec.MediaType.VIDEO

                      filters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "common.age_group"
                          value = InternalEventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                        }
                      }
                    }
                  }
                }

              metricSet =
                InternalResultGroupKt.metricSet {
                  populationSize = 1000
                  reportingUnit =
                    InternalResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 1
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 2
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      stackedIncrementalReach += 10
                      stackedIncrementalReach += 15
                    }
                  components +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = cmmsDataProviderId
                      value =
                        InternalResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 1
                              percentReach = 0.1f
                              kPlusReach += 1
                              kPlusReach += 2
                              percentKPlusReach += 0.1f
                              percentKPlusReach += 0.2f
                              averageFrequency = 0.1f
                              impressions = 1
                              grps = 0.1f
                            }
                          cumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 2
                              percentReach = 0.2f
                              kPlusReach += 2
                              kPlusReach += 4
                              percentKPlusReach += 0.2f
                              percentKPlusReach += 0.4f
                              averageFrequency = 0.2f
                              impressions = 2
                              grps = 0.2f
                            }
                          nonCumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                          cumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                        }
                    }
                  componentIntersections +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 15
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      cmmsDataProviderIds += cmmsDataProviderId
                      cmmsDataProviderIds += cmmsDataProviderId + "1"
                    }
                }
            }
        }

        resultGroups += internalResultGroup {
          title = "title2"
          results +=
            InternalResultGroupKt.result {
              metadata =
                InternalResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    InternalResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        InternalResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          this.cmmsDataProviderId = cmmsDataProviderId
                          cmmsDataProviderDisplayName = "display"
                          externalReportingSetId = COMPONENT_EXTERNAL_REPORTING_SET_ID
                          eventGroupSummaries +=
                            InternalResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                                cmmsEventGroupId = "12345"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime = timestamp { seconds = 10 }
                  cumulativeMetricStartTime = timestamp { seconds = 12 }
                  metricEndTime = timestamp { seconds = 20 }
                  metricFrequencySpec = internalMetricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    InternalResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += internalEventTemplateField {
                        path = "person.gender"
                        value = InternalEventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                      }

                      filters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "person.age_group"
                          value =
                            InternalEventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                        }
                      }
                    }
                  filter = internalReportingImpressionQualificationFilter {
                    filterSpecs += internalImpressionQualificationFilterSpec {
                      mediaType = InternalImpressionQualificationFilterSpec.MediaType.VIDEO

                      filters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "common.age_group"
                          value = InternalEventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                        }
                      }
                    }
                  }
                }

              metricSet =
                InternalResultGroupKt.metricSet {
                  populationSize = 1000
                  reportingUnit =
                    InternalResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 1
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 2
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      stackedIncrementalReach += 10
                      stackedIncrementalReach += 15
                    }
                  components +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = cmmsDataProviderId
                      value =
                        InternalResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 1
                              percentReach = 0.1f
                              kPlusReach += 1
                              kPlusReach += 2
                              percentKPlusReach += 0.1f
                              percentKPlusReach += 0.2f
                              averageFrequency = 0.1f
                              impressions = 1
                              grps = 0.1f
                            }
                          cumulative =
                            InternalResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 2
                              percentReach = 0.2f
                              kPlusReach += 2
                              kPlusReach += 4
                              percentKPlusReach += 0.2f
                              percentKPlusReach += 0.4f
                              averageFrequency = 0.2f
                              impressions = 2
                              grps = 0.2f
                            }
                          nonCumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                          cumulativeUnique =
                            InternalResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                        }
                    }
                  componentIntersections +=
                    InternalResultGroupKt.MetricSetKt.dataProviderComponentIntersectionMetricSet {
                      nonCumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 15
                          percentReach = 0.1f
                          kPlusReach += 1
                          kPlusReach += 2
                          percentKPlusReach += 0.1f
                          percentKPlusReach += 0.2f
                          averageFrequency = 0.1f
                          impressions = 1
                          grps = 0.1f
                        }
                      cumulative =
                        InternalResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          percentReach = 0.2f
                          kPlusReach += 2
                          kPlusReach += 4
                          percentKPlusReach += 0.2f
                          percentKPlusReach += 0.4f
                          averageFrequency = 0.2f
                          impressions = 2
                          grps = 0.2f
                        }
                      cmmsDataProviderIds += cmmsDataProviderId
                      cmmsDataProviderIds += cmmsDataProviderId + "1"
                    }
                }
            }
        }
      }
    }

    // This read conversion fixture deliberately includes legacy component identities.
    internalBasicReport =
      SpannerBasicReportsService(
          spannerDatabase.databaseClient,
          postgresDatabaseClient,
          IMPRESSION_QUALIFICATION_FILTER_MAPPING,
          validateInsertBasicReport = false,
        )
        .insertBasicReport(insertBasicReportRequest { basicReport = internalBasicReport })

    val basicReportName =
      BasicReportKey(
          cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
          basicReportId = basicReportId,
        )
        .toName()
    // Leave exclude_deprecated_event_group_summaries unset so the deprecated
    // event_group_summaries field is populated and the full result structure is exercised.
    val request = getBasicReportRequest { name = basicReportName }
    val getBasicReportResponse: BasicReport =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.getBasicReport(request) }

    assertThat(getBasicReportResponse)
      .isEqualTo(
        basicReport {
          name = basicReportName
          title = internalBasicReport.details.title
          campaignGroup =
            ReportingSetKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                reportingSetId = reportingSetId,
              )
              .toName()
          campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
          effectiveCampaignGroup = campaignGroup
          reportingInterval = reportingInterval {
            reportStart = dateTime { day = 3 }
            effectiveReportStart = dateTime { day = 3 }
            reportEnd = date { day = 5 }
          }
          state = BasicReport.State.SUCCEEDED

          impressionQualificationFilters += reportingImpressionQualificationFilter {
            impressionQualificationFilter =
              ImpressionQualificationFilterKey(impressionQualificationFilterId).toName()
          }
          impressionQualificationFilters += reportingImpressionQualificationFilter {
            custom =
              ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.VIDEO

                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "common.age_group"
                      value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                    }
                  }

                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "common.gender"
                      value = EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                    }
                  }
                }

                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.DISPLAY

                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "common.age_group"
                      value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                    }
                  }
                }

                filterSpec += impressionQualificationFilterSpec {
                  mediaType = MediaType.OTHER

                  filters += eventFilter {
                    terms += eventTemplateField {
                      path = "common.age_group"
                      value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                    }
                  }
                }
              }
          }
          effectiveImpressionQualificationFilters += impressionQualificationFilters

          resultGroups += resultGroup {
            title = "title"
            results +=
              ResultGroupKt.result {
                metadata =
                  ResultGroupKt.metricMetadata {
                    reportingUnitSummary =
                      ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                        reportingUnitComponentSummary +=
                          ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                            component = DataProviderKey(cmmsDataProviderId).toName()
                            displayName = "display"
                            reportingSet =
                              ReportingSetKey(
                                  cmmsMeasurementConsumerId,
                                  COMPONENT_EXTERNAL_REPORTING_SET_ID,
                                )
                                .toName()
                            eventGroupSummaries +=
                              ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                                .eventGroupSummary {
                                  eventGroup =
                                    EventGroupKey(
                                        cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                                        cmmsEventGroupId = "12345",
                                      )
                                      .toName()
                                }
                            eventGroupSummaries +=
                              ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                                .eventGroupSummary {
                                  eventGroup =
                                    EventGroupKey(
                                        cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                                        cmmsEventGroupId = "123456",
                                      )
                                      .toName()
                                }
                          }
                        reportingUnitComponentSummary +=
                          ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                            component = DataProviderKey(cmmsDataProviderId).toName()
                            displayName = "display"
                            reportingSet =
                              ReportingSetKey(
                                  cmmsMeasurementConsumerId,
                                  COMPONENT_EXTERNAL_REPORTING_SET_ID,
                                )
                                .toName()
                            eventGroupSummaries +=
                              ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                                .eventGroupSummary {
                                  eventGroup =
                                    EventGroupKey(
                                        cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                                        cmmsEventGroupId = "12345",
                                      )
                                      .toName()
                                }
                          }
                      }
                    nonCumulativeMetricStartTime = timestamp { seconds = 10 }
                    cumulativeMetricStartTime = timestamp { seconds = 12 }
                    metricEndTime = timestamp { seconds = 20 }
                    metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                    dimensionSpecSummary =
                      ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                        groupings += eventTemplateField {
                          path = "person.gender"
                          value = EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                        }

                        filters += eventFilter {
                          terms += eventTemplateField {
                            path = "person.age_group"
                            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                          }
                        }

                        filters += eventFilter {
                          terms += eventTemplateField {
                            path = "person.social_grade_group"
                            value = EventTemplateFieldKt.fieldValue { enumValue = "A_B_C1" }
                          }
                        }
                      }
                    filter = reportingImpressionQualificationFilter {
                      impressionQualificationFilter =
                        ImpressionQualificationFilterKey(impressionQualificationFilterId).toName()
                    }
                  }

                metricSet =
                  ResultGroupKt.metricSet {
                    populationSize = 1000
                    reportingUnit =
                      ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 1
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 2
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        stackedIncrementalReach += 10
                        stackedIncrementalReach += 15
                      }
                    components +=
                      ResultGroupKt.MetricSetKt.componentMetricSetMapEntry {
                        key = DataProviderKey(cmmsDataProviderId).toName()
                        value =
                          ResultGroupKt.MetricSetKt.componentMetricSet {
                            nonCumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 1
                                percentReach = 0.1f
                                kPlusReach += 1
                                kPlusReach += 2
                                percentKPlusReach += 0.1f
                                percentKPlusReach += 0.2f
                                averageFrequency = 0.1f
                                impressions = 1
                                grps = 0.1f
                              }
                            cumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 2
                                percentReach = 0.2f
                                kPlusReach += 2
                                kPlusReach += 4
                                percentKPlusReach += 0.2f
                                percentKPlusReach += 0.4f
                                averageFrequency = 0.2f
                                impressions = 2
                                grps = 0.2f
                              }
                            nonCumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                            cumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                          }
                      }
                    components +=
                      ResultGroupKt.MetricSetKt.componentMetricSetMapEntry {
                        key = DataProviderKey(cmmsDataProviderId + "b").toName()
                        value =
                          ResultGroupKt.MetricSetKt.componentMetricSet {
                            nonCumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 10
                                percentReach = 0.1f
                                kPlusReach += 1
                                kPlusReach += 2
                                percentKPlusReach += 0.1f
                                percentKPlusReach += 0.2f
                                averageFrequency = 0.1f
                                impressions = 1
                                grps = 0.1f
                              }
                            cumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 5
                                percentReach = 0.2f
                                kPlusReach += 2
                                kPlusReach += 4
                                percentKPlusReach += 0.2f
                                percentKPlusReach += 0.4f
                                averageFrequency = 0.2f
                                impressions = 2
                                grps = 0.2f
                              }
                            nonCumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 10 }
                            cumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 10 }
                          }
                      }
                    componentIntersections +=
                      ResultGroupKt.MetricSetKt.componentIntersectionMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 15
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 20
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        components += DataProviderKey(cmmsDataProviderId).toName()
                        components += DataProviderKey(cmmsDataProviderId + "1").toName()
                      }
                    componentIntersections +=
                      ResultGroupKt.MetricSetKt.componentIntersectionMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 25
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 30
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        components += DataProviderKey(cmmsDataProviderId).toName()
                      }
                  }
              }

            results +=
              ResultGroupKt.result {
                metadata =
                  ResultGroupKt.metricMetadata {
                    reportingUnitSummary =
                      ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                        reportingUnitComponentSummary +=
                          ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                            component = DataProviderKey(cmmsDataProviderId).toName()
                            displayName = "display"
                            reportingSet =
                              ReportingSetKey(
                                  cmmsMeasurementConsumerId,
                                  COMPONENT_EXTERNAL_REPORTING_SET_ID,
                                )
                                .toName()
                            eventGroupSummaries +=
                              ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                                .eventGroupSummary {
                                  eventGroup =
                                    EventGroupKey(
                                        cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                                        cmmsEventGroupId = "12345",
                                      )
                                      .toName()
                                }
                          }
                      }
                    nonCumulativeMetricStartTime = timestamp { seconds = 10 }
                    cumulativeMetricStartTime = timestamp { seconds = 12 }
                    metricEndTime = timestamp { seconds = 20 }
                    metricFrequency = metricFrequencySpec { total = true }
                    dimensionSpecSummary =
                      ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                        groupings += eventTemplateField {
                          path = "person.gender"
                          value = EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                        }

                        filters += eventFilter {
                          terms += eventTemplateField {
                            path = "person.age_group"
                            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                          }
                        }
                      }
                    filter = reportingImpressionQualificationFilter {
                      custom =
                        ReportingImpressionQualificationFilterKt
                          .customImpressionQualificationFilterSpec {
                            filterSpec += impressionQualificationFilterSpec {
                              mediaType = MediaType.VIDEO

                              filters += eventFilter {
                                terms += eventTemplateField {
                                  path = "common.age_group"
                                  value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                                }
                              }
                            }
                          }
                    }
                  }

                metricSet =
                  ResultGroupKt.metricSet {
                    populationSize = 1000
                    reportingUnit =
                      ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 1
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 2
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        stackedIncrementalReach += 10
                        stackedIncrementalReach += 15
                      }
                    components +=
                      ResultGroupKt.MetricSetKt.componentMetricSetMapEntry {
                        key = DataProviderKey(cmmsDataProviderId).toName()
                        value =
                          ResultGroupKt.MetricSetKt.componentMetricSet {
                            nonCumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 1
                                percentReach = 0.1f
                                kPlusReach += 1
                                kPlusReach += 2
                                percentKPlusReach += 0.1f
                                percentKPlusReach += 0.2f
                                averageFrequency = 0.1f
                                impressions = 1
                                grps = 0.1f
                              }
                            cumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 2
                                percentReach = 0.2f
                                kPlusReach += 2
                                kPlusReach += 4
                                percentKPlusReach += 0.2f
                                percentKPlusReach += 0.4f
                                averageFrequency = 0.2f
                                impressions = 2
                                grps = 0.2f
                              }
                            nonCumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                            cumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                          }
                      }
                    componentIntersections +=
                      ResultGroupKt.MetricSetKt.componentIntersectionMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 15
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 20
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        components += DataProviderKey(cmmsDataProviderId).toName()
                        components += DataProviderKey(cmmsDataProviderId + "1").toName()
                      }
                  }
              }
          }

          resultGroups += resultGroup {
            title = "title2"
            results +=
              ResultGroupKt.result {
                metadata =
                  ResultGroupKt.metricMetadata {
                    reportingUnitSummary =
                      ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                        reportingUnitComponentSummary +=
                          ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                            component = DataProviderKey(cmmsDataProviderId).toName()
                            displayName = "display"
                            reportingSet =
                              ReportingSetKey(
                                  cmmsMeasurementConsumerId,
                                  COMPONENT_EXTERNAL_REPORTING_SET_ID,
                                )
                                .toName()
                            eventGroupSummaries +=
                              ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                                .eventGroupSummary {
                                  eventGroup =
                                    EventGroupKey(
                                        cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                                        cmmsEventGroupId = "12345",
                                      )
                                      .toName()
                                }
                          }
                      }
                    nonCumulativeMetricStartTime = timestamp { seconds = 10 }
                    cumulativeMetricStartTime = timestamp { seconds = 12 }
                    metricEndTime = timestamp { seconds = 20 }
                    metricFrequency = metricFrequencySpec { total = true }
                    dimensionSpecSummary =
                      ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                        groupings += eventTemplateField {
                          path = "person.gender"
                          value = EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
                        }

                        filters += eventFilter {
                          terms += eventTemplateField {
                            path = "person.age_group"
                            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                          }
                        }
                      }
                    filter = reportingImpressionQualificationFilter {
                      custom =
                        ReportingImpressionQualificationFilterKt
                          .customImpressionQualificationFilterSpec {
                            filterSpec += impressionQualificationFilterSpec {
                              mediaType = MediaType.VIDEO

                              filters += eventFilter {
                                terms += eventTemplateField {
                                  path = "common.age_group"
                                  value = EventTemplateFieldKt.fieldValue { enumValue = "18_TO_35" }
                                }
                              }
                            }
                          }
                    }
                  }

                metricSet =
                  ResultGroupKt.metricSet {
                    populationSize = 1000
                    reportingUnit =
                      ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 1
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 2
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        stackedIncrementalReach += 10
                        stackedIncrementalReach += 15
                      }
                    components +=
                      ResultGroupKt.MetricSetKt.componentMetricSetMapEntry {
                        key = DataProviderKey(cmmsDataProviderId).toName()
                        value =
                          ResultGroupKt.MetricSetKt.componentMetricSet {
                            nonCumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 1
                                percentReach = 0.1f
                                kPlusReach += 1
                                kPlusReach += 2
                                percentKPlusReach += 0.1f
                                percentKPlusReach += 0.2f
                                averageFrequency = 0.1f
                                impressions = 1
                                grps = 0.1f
                              }
                            cumulative =
                              ResultGroupKt.MetricSetKt.basicMetricSet {
                                reach = 2
                                percentReach = 0.2f
                                kPlusReach += 2
                                kPlusReach += 4
                                percentKPlusReach += 0.2f
                                percentKPlusReach += 0.4f
                                averageFrequency = 0.2f
                                impressions = 2
                                grps = 0.2f
                              }
                            nonCumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                            cumulativeUnique =
                              ResultGroupKt.MetricSetKt.uniqueMetricSet { reach = 5 }
                          }
                      }
                    componentIntersections +=
                      ResultGroupKt.MetricSetKt.componentIntersectionMetricSet {
                        nonCumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 15
                            percentReach = 0.1f
                            kPlusReach += 1
                            kPlusReach += 2
                            percentKPlusReach += 0.1f
                            percentKPlusReach += 0.2f
                            averageFrequency = 0.1f
                            impressions = 1
                            grps = 0.1f
                          }
                        cumulative =
                          ResultGroupKt.MetricSetKt.basicMetricSet {
                            reach = 20
                            percentReach = 0.2f
                            kPlusReach += 2
                            kPlusReach += 4
                            percentKPlusReach += 0.2f
                            percentKPlusReach += 0.4f
                            averageFrequency = 0.2f
                            impressions = 2
                            grps = 0.2f
                          }
                        components += DataProviderKey(cmmsDataProviderId).toName()
                        components += DataProviderKey(cmmsDataProviderId + "1").toName()
                      }
                  }
              }
          }

          createTime = internalBasicReport.createTime
        }
      )

    // When exclude_deprecated_event_group_summaries is set, the deprecated
    // event_group_summaries field is omitted while the ReportingSet reference remains populated.
    val excludedResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.getBasicReport(
          getBasicReportRequest {
            name = basicReportName
            excludeDeprecatedEventGroupSummaries = true
          }
        )
      }
    val excludedComponentSummary =
      excludedResponse.resultGroupsList
        .first()
        .resultsList
        .first()
        .metadata
        .reportingUnitSummary
        .reportingUnitComponentSummaryList
        .first()
    assertThat(excludedComponentSummary.eventGroupSummariesList).isEmpty()
    assertThat(excludedComponentSummary.reportingSet).isNotEmpty()
    verify(internalBasicReportsServiceImpl)
      .getBasicReport(
        internalGetBasicReportRequest {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          externalBasicReportId = basicReportId
          excludeDeprecatedEventGroupSummaries = true
        }
      )

    val excludedList =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.listBasicReports(
          listBasicReportsRequest {
            parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            pageSize = 1
            excludeDeprecatedEventGroupSummaries = true
          }
        )
      }
    assertThat(excludedList.basicReportsList).containsExactly(excludedResponse)
    verify(internalBasicReportsServiceImpl)
      .listBasicReports(
        internalListBasicReportsRequest {
          filter =
            InternalListBasicReportsRequestKt.filter {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            }
          pageSize = 1
          excludeDeprecatedEventGroupSummaries = true
        }
      )
  }

  @Test
  fun `getBasicReport throws INVALID_ARGUMENT when name is missing`() = runBlocking {
    val request = getBasicReportRequest {}
    val exception = assertFailsWith<StatusRuntimeException> { service.getBasicReport(request) }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "name"
        }
      )
  }

  @Test
  fun `getBasicReport throws INVALID_ARGUMENT when name is invalid`() = runBlocking {
    val request = getBasicReportRequest { name = "/basicReports/def" }
    val exception = assertFailsWith<StatusRuntimeException> { service.getBasicReport(request) }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "name"
        }
      )
  }

  @Test
  fun `getBasicReport throws NOT_FOUND when not found`() = runBlocking {
    val request = getBasicReportRequest { name = "measurementConsumers/abc/basicReports/def" }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.getBasicReport(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.BASIC_REPORT_NOT_FOUND.name
          metadata[Errors.Metadata.BASIC_REPORT.key] = request.name
        }
      )
    val span = spanExporter.finishedSpanItems.single { it.name == "reporting.basic_report.get" }
    assertThat(span.attributes.get(ReportTraceAttributes.BASIC_REPORT_NAME)).isEqualTo(request.name)
    assertThat(span.attributes.get(ReportTraceAttributes.LIFECYCLE_STAGE))
      .isEqualTo("basic_report_api_fetch")
    assertThat(span.attributes.get(ReportTraceAttributes.OUTCOME)).isEqualTo("failed")
    assertThat(span.attributes.get(ReportTraceAttributes.ERROR_TYPE))
      .isEqualTo("StatusRuntimeException")
  }

  @Test
  fun `getBasicReport throws PERMISSION_DENIED when caller does not have permission`() =
    runBlocking {
      val request = getBasicReportRequest { name = "measurementConsumers/abc/basicReports/def" }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withPrincipalAndScopes(PRINCIPAL.copy { name = "principals/other-mc-user" }, SCOPES) {
            service.getBasicReport(request)
          }
        }

      assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
      assertThat(exception).hasMessageThat().contains(BasicReportsService.Permission.GET)
    }

  @Test
  fun `listBasicReports retries a smaller page without changing its cursor or projection`(): Unit =
    runBlocking {
      val parent = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()
      val initialToken = listBasicReportsPageToken {
        lastBasicReport =
          ListBasicReportsPageTokenKt.previousPageEnd {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            externalBasicReportId = "previous-report"
            createTime = timestamp { seconds = 100 }
          }
      }
      val nextToken =
        initialToken.copy {
          lastBasicReport =
            lastBasicReport.copy {
              externalBasicReportId = "unreachable"
              createTime = timestamp { seconds = 200 }
            }
        }
      val unreachable = BasicReportKey(CMMS_MEASUREMENT_CONSUMER_ID, "unreachable").toName()
      val response = internalListBasicReportsResponse {
        basicReports +=
          (1..2).map { number ->
            internalBasicReport {
              cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
              externalBasicReportId = "report-" + number
              externalCampaignGroupId = "campaign"
              state = InternalBasicReport.State.SUCCEEDED
              createTime = timestamp { seconds = 200 }
              details = basicReportDetails {
                title = "title-" + number
                reportingInterval = internalReportingInterval {
                  reportStart = dateTime { day = 3 }
                  reportEnd = date { day = 5 }
                }
              }
            }
          }
        nextPageToken = nextToken
        this.unreachable += unreachable
      }
      doThrow(
          Status.RESOURCE_EXHAUSTED.withDescription(
              "gRPC message exceeds maximum size 4194304: 6000000"
            )
            .asRuntimeException()
        )
        .doReturn(response)
        .whenever(internalBasicReportsServiceImpl)
        .listBasicReports(any())
      val request = listBasicReportsRequest {
        this.parent = parent
        pageSize = 6
        pageToken = initialToken.toByteString().base64UrlEncode()
        filter = ListBasicReportsRequestKt.filter { createTimeAfter = timestamp { seconds = 50 } }
        excludeDeprecatedEventGroupSummaries = true
      }

      val result = withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.listBasicReports(request) }

      assertThat(result.basicReportsList.map { it.name })
        .containsExactly(
          BasicReportKey(CMMS_MEASUREMENT_CONSUMER_ID, "report-1").toName(),
          BasicReportKey(CMMS_MEASUREMENT_CONSUMER_ID, "report-2").toName(),
        )
        .inOrder()
      assertThat(result.basicReportsList.map { it.title })
        .containsExactly("title-1", "title-2")
        .inOrder()
      assertThat(result.nextPageToken).isEqualTo(nextToken.toByteString().base64UrlEncode())
      assertThat(result.unreachableList).containsExactly(unreachable)
      val requests = argumentCaptor<InternalListBasicReportsRequest>()
      verify(internalBasicReportsServiceImpl, times(2)).listBasicReports(requests.capture())
      val expectedRequest = internalListBasicReportsRequest {
        filter =
          InternalListBasicReportsRequestKt.filter {
            cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
            createTimeAfter = timestamp { seconds = 50 }
          }
        pageSize = 6
        pageToken = initialToken
        excludeDeprecatedEventGroupSummaries = true
      }
      assertThat(requests.allValues)
        .containsExactly(expectedRequest, expectedRequest.copy { pageSize = 3 })
        .inOrder()
    }

  @Test
  fun `listBasicReports retries down to one report and sanitizes the size error`(): Unit =
    runBlocking {
      assertUnrecoverableListSizeError(startingPageSize = 6, expectedPageSizes = listOf(6, 3, 1))
    }

  @Test
  fun `listBasicReports attempts an oversized page of one report only once`(): Unit = runBlocking {
    assertUnrecoverableListSizeError(startingPageSize = 1, expectedPageSizes = listOf(1))
  }

  private suspend fun assertUnrecoverableListSizeError(
    startingPageSize: Int,
    expectedPageSizes: List<Int>,
  ) {
    doThrow(
        Status.RESOURCE_EXHAUSTED.withDescription(
            "Decompressed gRPC message exceeds maximum size 4194304"
          )
          .asRuntimeException()
      )
      .whenever(internalBasicReportsServiceImpl)
      .listBasicReports(any())
    val request = listBasicReportsRequest {
      parent = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()
      pageSize = startingPageSize
      excludeDeprecatedEventGroupSummaries = false
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.listBasicReports(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INTERNAL)
    assertThat(exception.status.description).isNull()
    val requests = argumentCaptor<InternalListBasicReportsRequest>()
    verify(internalBasicReportsServiceImpl, times(expectedPageSizes.size))
      .listBasicReports(requests.capture())
    val expectedRequest = internalListBasicReportsRequest {
      filter =
        InternalListBasicReportsRequestKt.filter {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
        }
      excludeDeprecatedEventGroupSummaries = false
    }
    assertThat(requests.allValues)
      .containsExactlyElementsIn(
        expectedPageSizes.map { size -> expectedRequest.copy { pageSize = size } }
      )
      .inOrder()
  }

  @Test
  fun `listBasicReports does not halve on an unrelated internal error`(): Unit = runBlocking {
    doThrow(Status.INTERNAL.withDescription("private backend failure").asRuntimeException())
      .whenever(internalBasicReportsServiceImpl)
      .listBasicReports(any())
    val request = listBasicReportsRequest {
      parent = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()
      pageSize = MAX_PAGE_SIZE
      excludeDeprecatedEventGroupSummaries = true
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.listBasicReports(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INTERNAL)
    assertThat(exception.status.description).isNull()
    verify(internalBasicReportsServiceImpl, times(1)).listBasicReports(any())
  }

  @Test
  fun `listBasicReports does not retry quota exhaustion`(): Unit = runBlocking {
    doThrow(Status.RESOURCE_EXHAUSTED.withDescription("private quota failure").asRuntimeException())
      .whenever(internalBasicReportsServiceImpl)
      .listBasicReports(any())
    val request = listBasicReportsRequest {
      parent = MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()
      pageSize = MAX_PAGE_SIZE
      excludeDeprecatedEventGroupSummaries = true
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.listBasicReports(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INTERNAL)
    assertThat(exception.status.description).isNull()
    verify(internalBasicReportsServiceImpl, times(1)).listBasicReports(any())
  }

  @Test
  fun `listBasicReports returns basic report when page size 1`(): Unit = runBlocking {
    val cmmsMeasurementConsumerId = "1234"
    val reportingSetId = "4322"
    val basicReportId = "4321"

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalCampaignGroupId = reportingSetId
          }
        externalReportingSetId = reportingSetId
      }
    )

    var internalBasicReport = internalBasicReport {
      externalReportId = "2237"
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      externalBasicReportId = basicReportId
      externalCampaignGroupId = reportingSetId
      campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
      details = basicReportDetails {
        title = "title"
        reportingInterval = internalReportingInterval {
          reportStart = dateTime { day = 3 }
          reportEnd = date { day = 5 }
        }
      }
      resultDetails = basicReportResultDetails {}
    }

    internalBasicReport =
      internalBasicReportsService.insertBasicReport(
        insertBasicReportRequest { basicReport = internalBasicReport }
      )

    val listBasicReportsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.listBasicReports(
          listBasicReportsRequest {
            parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            pageSize = 1
          }
        )
      }

    assertThat(listBasicReportsResponse.basicReportsList)
      .containsExactly(
        basicReport {
          name =
            BasicReportKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                basicReportId = basicReportId,
              )
              .toName()
          campaignGroup =
            ReportingSetKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                reportingSetId = reportingSetId,
              )
              .toName()
          campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
          effectiveCampaignGroup = campaignGroup
          title = "title"
          reportingInterval = reportingInterval {
            reportStart = dateTime { day = 3 }
            effectiveReportStart = dateTime { day = 3 }
            reportEnd = date { day = 5 }
          }
          createTime = internalBasicReport.createTime
          state = BasicReport.State.SUCCEEDED
        }
      )
    assertThat(listBasicReportsResponse.nextPageToken).isEmpty()
  }

  @Test
  fun `listBasicReports returns no basic report with create_time_after when time matches`(): Unit =
    runBlocking {
      val cmmsMeasurementConsumerId = "1234"
      val reportingSetId = "4322"
      val basicReportId = "4321"

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              this.externalCampaignGroupId = reportingSetId
            }
          externalReportingSetId = reportingSetId
        }
      )

      var internalBasicReport = internalBasicReport {
        externalReportId = "2237"
        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
        externalBasicReportId = basicReportId
        externalCampaignGroupId = reportingSetId
        campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
        details = basicReportDetails {
          title = "title"
          reportingInterval = internalReportingInterval {
            reportStart = dateTime { day = 3 }
            reportEnd = date { day = 5 }
          }
        }
        resultDetails = basicReportResultDetails {}
      }

      internalBasicReport =
        internalBasicReportsService.insertBasicReport(
          insertBasicReportRequest { basicReport = internalBasicReport }
        )

      val listBasicReportsResponse =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.listBasicReports(
            listBasicReportsRequest {
              parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
              filter =
                ListBasicReportsRequestKt.filter {
                  createTimeAfter = internalBasicReport.createTime
                }
              pageSize = 1
            }
          )
        }

      assertThat(listBasicReportsResponse.basicReportsList).hasSize(0)
      assertThat(listBasicReportsResponse.nextPageToken).isEmpty()
    }

  @Test
  fun `listBasicReports returns default num basic reports when no page size`(): Unit = runBlocking {
    val cmmsMeasurementConsumerId = "1234"
    val reportingSetId = "4322"
    val basicReportId = "4321"

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalCampaignGroupId = reportingSetId
          }
        externalReportingSetId = reportingSetId
      }
    )

    val internalBasicReport = internalBasicReport {
      externalReportId = "2237"
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      externalBasicReportId = basicReportId
      externalCampaignGroupId = reportingSetId
      campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
      details = basicReportDetails {
        title = "title"
        reportingInterval = internalReportingInterval {
          reportStart = dateTime { day = 3 }
          reportEnd = date { day = 5 }
        }
      }
      resultDetails = basicReportResultDetails {}
    }

    for (i in 1..DEFAULT_PAGE_SIZE) {
      internalBasicReportsService.insertBasicReport(
        insertBasicReportRequest {
          basicReport = internalBasicReport.copy { externalBasicReportId += "$i" }
        }
      )
    }

    val listBasicReportsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.listBasicReports(
          listBasicReportsRequest {
            parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
          }
        )
      }

    assertThat(listBasicReportsResponse.basicReportsList).hasSize(DEFAULT_PAGE_SIZE)
    assertThat(listBasicReportsResponse.nextPageToken).isEmpty()
  }

  @Test
  fun `listBasicReports returns max num basic reports when pg size too big`(): Unit = runBlocking {
    val cmmsMeasurementConsumerId = "1234"
    val reportingSetId = "4322"
    val basicReportId = "4321"

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalCampaignGroupId = reportingSetId
          }
        externalReportingSetId = reportingSetId
      }
    )

    val internalBasicReport = internalBasicReport {
      externalReportId = "2237"
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      externalBasicReportId = basicReportId
      externalCampaignGroupId = reportingSetId
      campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
      details = basicReportDetails {
        title = "title"
        reportingInterval = internalReportingInterval {
          reportStart = dateTime { day = 3 }
          reportEnd = date { day = 5 }
        }
      }
      resultDetails = basicReportResultDetails {}
    }

    for (i in 1..MAX_PAGE_SIZE) {
      internalBasicReportsService.insertBasicReport(
        insertBasicReportRequest {
          basicReport = internalBasicReport.copy { externalBasicReportId += "$i" }
        }
      )
    }

    val listBasicReportsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.listBasicReports(
          listBasicReportsRequest {
            parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            pageSize = MAX_PAGE_SIZE + 1
          }
        )
      }

    assertThat(listBasicReportsResponse.basicReportsList).hasSize(MAX_PAGE_SIZE)
    assertThat(listBasicReportsResponse.nextPageToken).isEmpty()
  }

  @Test
  fun `listBasicReports returns next page token when more to list`(): Unit = runBlocking {
    val cmmsMeasurementConsumerId = "1234"
    val reportingSetId = "4322"
    val basicReportId = "4321"

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalCampaignGroupId = reportingSetId
          }
        externalReportingSetId = reportingSetId
      }
    )

    val internalBasicReport = internalBasicReport {
      externalReportId = "2237"
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      externalBasicReportId = basicReportId
      externalCampaignGroupId = reportingSetId
      campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
      details = basicReportDetails {
        title = "title"
        reportingInterval = internalReportingInterval {
          reportStart = dateTime { day = 3 }
          reportEnd = date { day = 5 }
        }
      }
      resultDetails = basicReportResultDetails {}
    }

    val internalBasicReport1 =
      internalBasicReportsService.insertBasicReport(
        insertBasicReportRequest {
          basicReport = internalBasicReport.copy { externalBasicReportId += "1" }
        }
      )

    internalBasicReportsService.insertBasicReport(
      insertBasicReportRequest {
        basicReport = internalBasicReport.copy { externalBasicReportId += "2" }
      }
    )

    val listBasicReportsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.listBasicReports(
          listBasicReportsRequest {
            parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            pageSize = 1
          }
        )
      }

    assertThat(listBasicReportsResponse.basicReportsList)
      .containsExactly(
        basicReport {
          name =
            BasicReportKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                basicReportId = internalBasicReport1.externalBasicReportId,
              )
              .toName()
          campaignGroup =
            ReportingSetKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                reportingSetId = reportingSetId,
              )
              .toName()
          campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
          effectiveCampaignGroup = campaignGroup
          title = "title"
          reportingInterval = reportingInterval {
            reportStart = dateTime { day = 3 }
            effectiveReportStart = dateTime { day = 3 }
            reportEnd = date { day = 5 }
          }
          createTime = internalBasicReport1.createTime
          state = BasicReport.State.SUCCEEDED
        }
      )
    assertThat(listBasicReportsResponse.nextPageToken)
      .isEqualTo(
        listBasicReportsPageToken {
            lastBasicReport =
              ListBasicReportsPageTokenKt.previousPageEnd {
                createTime = internalBasicReport1.createTime
                externalBasicReportId = internalBasicReport1.externalBasicReportId
                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              }
          }
          .toByteString()
          .base64UrlEncode()
      )
  }

  @Test
  fun `listBasicReports with createTimeAfter returns next token after prev token used`(): Unit =
    runBlocking {
      val cmmsMeasurementConsumerId = "1234"
      val reportingSetId = "4322"
      val basicReportId = "4321"

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              this.externalCampaignGroupId = reportingSetId
            }
          externalReportingSetId = reportingSetId
        }
      )

      val internalBasicReport = internalBasicReport {
        externalReportId = "2237"
        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
        externalBasicReportId = basicReportId
        externalCampaignGroupId = reportingSetId
        campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
        details = basicReportDetails {
          title = "title"
          reportingInterval = internalReportingInterval {
            reportStart = dateTime { day = 3 }
            reportEnd = date { day = 5 }
          }
        }
        resultDetails = basicReportResultDetails {}
      }

      val internalBasicReport1 =
        internalBasicReportsService.insertBasicReport(
          insertBasicReportRequest {
            basicReport = internalBasicReport.copy { externalBasicReportId += "1" }
          }
        )

      internalBasicReportsService.insertBasicReport(
        insertBasicReportRequest {
          basicReport = internalBasicReport.copy { externalBasicReportId += "2" }
        }
      )

      val listBasicReportsResponse =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.listBasicReports(
            listBasicReportsRequest {
              parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
              pageSize = 1
              filter =
                ListBasicReportsRequestKt.filter { createTimeAfter = timestamp { seconds = 1 } }
              pageToken =
                listBasicReportsPageToken {
                    lastBasicReport =
                      ListBasicReportsPageTokenKt.previousPageEnd {
                        createTime = timestamp { seconds = 5 }
                        externalBasicReportId = "1234"
                        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                      }
                  }
                  .toByteString()
                  .base64UrlEncode()
            }
          )
        }

      assertThat(listBasicReportsResponse.basicReportsList)
        .containsExactly(
          basicReport {
            name =
              BasicReportKey(
                  cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                  basicReportId = internalBasicReport1.externalBasicReportId,
                )
                .toName()
            campaignGroup =
              ReportingSetKey(
                  cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                  reportingSetId = reportingSetId,
                )
                .toName()
            campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
            effectiveCampaignGroup = campaignGroup
            title = "title"
            reportingInterval = reportingInterval {
              reportStart = dateTime { day = 3 }
              effectiveReportStart = dateTime { day = 3 }
              reportEnd = date { day = 5 }
            }
            createTime = internalBasicReport1.createTime
            state = BasicReport.State.SUCCEEDED
          }
        )
      assertThat(listBasicReportsResponse.nextPageToken)
        .isEqualTo(
          listBasicReportsPageToken {
              lastBasicReport =
                ListBasicReportsPageTokenKt.previousPageEnd {
                  createTime = internalBasicReport1.createTime
                  externalBasicReportId = internalBasicReport1.externalBasicReportId
                  this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                }
            }
            .toByteString()
            .base64UrlEncode()
        )
    }

  @Test
  fun `listBasicReports returns basic report when using page token`(): Unit = runBlocking {
    val cmmsMeasurementConsumerId = "1234"
    val reportingSetId = "4322"
    val basicReportId = "4321"

    measurementConsumersService.createMeasurementConsumer(
      measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
    )

    internalReportingSetsService.createReportingSet(
      createReportingSetRequest {
        reportingSet =
          INTERNAL_CAMPAIGN_GROUP.copy {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalCampaignGroupId = reportingSetId
          }
        externalReportingSetId = reportingSetId
      }
    )

    val internalBasicReport = internalBasicReport {
      externalReportId = "2237"
      this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
      externalBasicReportId = basicReportId
      externalCampaignGroupId = reportingSetId
      campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
      details = basicReportDetails {
        title = "title"
        reportingInterval = internalReportingInterval {
          reportStart = dateTime { day = 3 }
          reportEnd = date { day = 5 }
        }
      }
      resultDetails = basicReportResultDetails {}
    }

    internalBasicReportsService.insertBasicReport(
      insertBasicReportRequest {
        basicReport = internalBasicReport.copy { externalBasicReportId += "1" }
      }
    )

    val internalBasicReport2 =
      internalBasicReportsService.insertBasicReport(
        insertBasicReportRequest {
          basicReport = internalBasicReport.copy { externalBasicReportId += "2" }
        }
      )

    val nextPageToken =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service
          .listBasicReports(
            listBasicReportsRequest {
              parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
              pageSize = 1
            }
          )
          .nextPageToken
      }

    val listBasicReportsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        service.listBasicReports(
          listBasicReportsRequest {
            parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            pageSize = 1
            pageToken = nextPageToken
          }
        )
      }

    assertThat(listBasicReportsResponse.basicReportsList)
      .containsExactly(
        basicReport {
          name =
            BasicReportKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                basicReportId = internalBasicReport2.externalBasicReportId,
              )
              .toName()
          campaignGroup =
            ReportingSetKey(
                cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                reportingSetId = reportingSetId,
              )
              .toName()
          campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
          effectiveCampaignGroup = campaignGroup
          title = "title"
          reportingInterval = reportingInterval {
            reportStart = dateTime { day = 3 }
            effectiveReportStart = dateTime { day = 3 }
            reportEnd = date { day = 5 }
          }
          createTime = internalBasicReport2.createTime
          state = BasicReport.State.SUCCEEDED
        }
      )
    assertThat(listBasicReportsResponse.nextPageToken).isEmpty()
  }

  @Test
  fun `listBasicReports lists BasicReport with inconsistent results in unreachable`(): Unit =
    runBlocking {
      val cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      val campaignGroupId = "campaign-1"
      val primitiveReportingSetId = "primitive-1"
      val basicReportId = "basicreport-1"

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              externalCampaignGroupId = campaignGroupId
            }
          externalReportingSetId = campaignGroupId
        }
      )

      val primitiveReportingSet =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet =
              INTERNAL_CAMPAIGN_GROUP.copy {
                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                externalCampaignGroupId = campaignGroupId
                primitive =
                  ReportingSetKt.primitive {
                    eventGroupKeys += INTERNAL_CAMPAIGN_GROUP.primitive.eventGroupKeysList.first()
                  }
              }
            externalReportingSetId = primitiveReportingSetId
          }
        )

      val basicReportToCreate = internalBasicReport {
        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
        externalBasicReportId = basicReportId
        externalCampaignGroupId = campaignGroupId
        details = basicReportDetails {
          title = "title"
          reportingInterval = internalReportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 7
              day = 9
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            effectiveReportStart = dateTime {
              year = 2025
              month = 7
              day = 9
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2025
              month = 7
              day = 16
            }
          }
          impressionQualificationFilters += internalReportingImpressionQualificationFilter {
            externalImpressionQualificationFilterId =
              INTERNAL_AMI_IQF.externalImpressionQualificationFilterId
          }
          resultGroupSpecs += internalResultGroupSpec {
            title = "title"
            reportingUnit = internalReportingUnit {
              dataProviderKeys =
                InternalReportingUnitKt.dataProviderKeys {
                  dataProviderKeys += dataProviderKey {
                    cmmsDataProviderId =
                      primitiveReportingSet.primitive.eventGroupKeysList.first().cmmsDataProviderId
                  }
                }
            }
            metricFrequency = internalMetricFrequencySpec { weekly = DayOfWeek.WEDNESDAY }
            dimensionSpec = internalDimensionSpec {
              grouping = InternalDimensionSpecKt.grouping { eventTemplateFields += "person.gender" }
              filters += internalEventFilter {
                terms += internalEventTemplateField {
                  path = "person.age_group"
                  value = InternalEventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
              }
            }
            resultGroupMetricSpec = internalResultGroupMetricSpec {
              populationSize = true
              component =
                InternalResultGroupMetricSpecKt.componentMetricSetSpec {
                  nonCumulative =
                    InternalResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                }
            }
          }
        }
        resultDetails = basicReportResultDetails {}
        createReportRequestId = "1235"
      }

      val createdBasicReport =
        internalBasicReportsService.createBasicReport(
          internalCreateBasicReportRequest {
            basicReport = basicReportToCreate
            requestId = "1234"
          }
        )

      internalBasicReportsService.setExternalReportId(
        setExternalReportIdRequest {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          externalBasicReportId = createdBasicReport.externalBasicReportId
          externalReportId = "report1234"
        }
      )

      val reportResult =
        internalReportResultsService.createReportResult(
          createReportResultRequest {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            reportResult = reportResult {
              reportStart = createdBasicReport.details.reportingInterval.reportStart
            }
          }
        )

      // The result row's `externalReportingSetId` is intentionally not the primitive reporting set
      // id the spec expects. At list time the transformation looks up the primitive id in the
      // result map and finds only "poison-id", which throws and triggers the unreachable path.
      val createdReportingSetResults =
        internalReportResultsService
          .batchCreateReportingSetResults(
            batchCreateReportingSetResultsRequest {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              externalReportResultId = reportResult.externalReportResultId
              externalBasicReportId = createdBasicReport.externalBasicReportId
              requests += createReportingSetResultRequest {
                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                externalReportResultId = reportResult.externalReportResultId
                reportingSetResult = reportingSetResult {
                  dimension =
                    ReportingSetResultKt.dimension {
                      externalReportingSetId = "poison-id"
                      vennDiagramRegionType =
                        ReportingSetResult.Dimension.VennDiagramRegionType.PRIMITIVE
                      externalImpressionQualificationFilterId =
                        basicReportToCreate.details.impressionQualificationFiltersList
                          .first()
                          .externalImpressionQualificationFilterId
                      metricFrequencySpec = internalMetricFrequencySpec {
                        weekly =
                          basicReportToCreate.details.resultGroupSpecsList
                            .first()
                            .metricFrequency
                            .weekly
                      }
                      grouping =
                        ReportingSetResultKt.DimensionKt.grouping {
                          valueByPath["person.gender"] =
                            InternalEventTemplateFieldKt.fieldValue {
                              enumValue = Person.Gender.MALE.name
                            }
                        }
                      eventFilters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "person.age_group"
                          value =
                            InternalEventTemplateFieldKt.fieldValue {
                              enumValue = Person.AgeGroup.YEARS_18_TO_34.name
                            }
                        }
                      }
                    }
                  populationSize = 1000
                  reportingWindowResults += reportingWindowEntry {
                    key = reportingWindow {
                      nonCumulativeStart = date {
                        year = basicReportToCreate.details.reportingInterval.reportStart.year
                        month = basicReportToCreate.details.reportingInterval.reportStart.month
                        day = basicReportToCreate.details.reportingInterval.reportStart.day
                      }
                      end = date {
                        year = basicReportToCreate.details.reportingInterval.reportEnd.year
                        month = basicReportToCreate.details.reportingInterval.reportEnd.month
                        day = basicReportToCreate.details.reportingInterval.reportEnd.day
                      }
                    }
                    value = reportingWindowResult {
                      unprocessedReportResultValues =
                        ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                          nonCumulativeResults = noisyMetricSet {
                            reach = NoisyMetricSetKt.reachResult { value = 1 }
                          }
                        }
                    }
                  }
                }
              }
            }
          )
          .reportingSetResultsList

      internalReportResultsService.addProcessedResultValues(
        addProcessedResultValuesRequest {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          externalReportResultId = reportResult.externalReportResultId
          reportingSetResults[createdReportingSetResults[0].externalReportingSetResultId] =
            AddProcessedResultValuesRequestKt.processedReportingSetResult {
              reportingWindowResults +=
                AddProcessedResultValuesRequestKt.ProcessedReportingSetResultKt
                  .reportingWindowEntry {
                    key = createdReportingSetResults[0].reportingWindowResultsList[0].key
                    value =
                      ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                        nonCumulativeResults = basicMetricSet { reach = 2 }
                      }
                  }
            }
        }
      )

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.listBasicReports(
            listBasicReportsRequest {
              parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            }
          )
        }

      assertThat(response.basicReportsList).isEmpty()
      assertThat(response.unreachableList)
        .containsExactly(
          BasicReportKey(
              cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
              basicReportId = basicReportId,
            )
            .toName()
        )
    }

  @Test
  fun `listBasicReports returns healthy BasicReport and lists poisoned one in unreachable`(): Unit =
    runBlocking {
      val cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      val campaignGroupId = "campaign-1"
      val primitiveReportingSetId = "primitive-1"
      val healthyBasicReportId = "healthy-1"
      val poisonBasicReportId = "poison-1"

      measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId }
      )

      internalReportingSetsService.createReportingSet(
        createReportingSetRequest {
          reportingSet =
            INTERNAL_CAMPAIGN_GROUP.copy {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              externalCampaignGroupId = campaignGroupId
            }
          externalReportingSetId = campaignGroupId
        }
      )

      val primitiveReportingSet =
        internalReportingSetsService.createReportingSet(
          createReportingSetRequest {
            reportingSet =
              INTERNAL_CAMPAIGN_GROUP.copy {
                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                externalCampaignGroupId = campaignGroupId
                primitive =
                  ReportingSetKt.primitive {
                    eventGroupKeys += INTERNAL_CAMPAIGN_GROUP.primitive.eventGroupKeysList.first()
                  }
              }
            externalReportingSetId = primitiveReportingSetId
          }
        )

      // Healthy BasicReport: inserted directly in SUCCEEDED state with no underlying result rows.
      // The list path's withResults short-circuits on empty results and returns it as-is.
      val healthyInternalBasicReport =
        internalBasicReportsService.insertBasicReport(
          insertBasicReportRequest {
            basicReport = internalBasicReport {
              externalReportId = "2237"
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              externalBasicReportId = healthyBasicReportId
              externalCampaignGroupId = campaignGroupId
              campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
              details = basicReportDetails {
                title = "title"
                reportingInterval = internalReportingInterval {
                  reportStart = dateTime { day = 3 }
                  reportEnd = date { day = 5 }
                }
              }
              resultDetails = basicReportResultDetails {}
            }
          }
        )

      val poisonBasicReportToCreate = internalBasicReport {
        this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
        externalBasicReportId = poisonBasicReportId
        externalCampaignGroupId = campaignGroupId
        details = basicReportDetails {
          title = "title"
          reportingInterval = internalReportingInterval {
            reportStart = dateTime {
              year = 2025
              month = 7
              day = 9
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            effectiveReportStart = dateTime {
              year = 2025
              month = 7
              day = 9
              timeZone = timeZone { id = "America/Los_Angeles" }
            }
            reportEnd = date {
              year = 2025
              month = 7
              day = 16
            }
          }
          impressionQualificationFilters += internalReportingImpressionQualificationFilter {
            externalImpressionQualificationFilterId =
              INTERNAL_AMI_IQF.externalImpressionQualificationFilterId
          }
          resultGroupSpecs += internalResultGroupSpec {
            title = "title"
            reportingUnit = internalReportingUnit {
              dataProviderKeys =
                InternalReportingUnitKt.dataProviderKeys {
                  dataProviderKeys += dataProviderKey {
                    cmmsDataProviderId =
                      primitiveReportingSet.primitive.eventGroupKeysList.first().cmmsDataProviderId
                  }
                }
            }
            metricFrequency = internalMetricFrequencySpec { weekly = DayOfWeek.WEDNESDAY }
            dimensionSpec = internalDimensionSpec {
              grouping = InternalDimensionSpecKt.grouping { eventTemplateFields += "person.gender" }
              filters += internalEventFilter {
                terms += internalEventTemplateField {
                  path = "person.age_group"
                  value = InternalEventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
              }
            }
            resultGroupMetricSpec = internalResultGroupMetricSpec {
              populationSize = true
              component =
                InternalResultGroupMetricSpecKt.componentMetricSetSpec {
                  nonCumulative =
                    InternalResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                }
            }
          }
        }
        resultDetails = basicReportResultDetails {}
        createReportRequestId = "1235"
      }

      val createdPoisonBasicReport =
        internalBasicReportsService.createBasicReport(
          internalCreateBasicReportRequest {
            basicReport = poisonBasicReportToCreate
            requestId = "1234"
          }
        )

      internalBasicReportsService.setExternalReportId(
        setExternalReportIdRequest {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          externalBasicReportId = createdPoisonBasicReport.externalBasicReportId
          externalReportId = "report1234"
        }
      )

      val reportResult =
        internalReportResultsService.createReportResult(
          createReportResultRequest {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            reportResult = reportResult {
              reportStart = createdPoisonBasicReport.details.reportingInterval.reportStart
            }
          }
        )

      val createdReportingSetResults =
        internalReportResultsService
          .batchCreateReportingSetResults(
            batchCreateReportingSetResultsRequest {
              this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
              externalReportResultId = reportResult.externalReportResultId
              externalBasicReportId = createdPoisonBasicReport.externalBasicReportId
              requests += createReportingSetResultRequest {
                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                externalReportResultId = reportResult.externalReportResultId
                reportingSetResult = reportingSetResult {
                  dimension =
                    ReportingSetResultKt.dimension {
                      externalReportingSetId = "poison-id"
                      vennDiagramRegionType =
                        ReportingSetResult.Dimension.VennDiagramRegionType.PRIMITIVE
                      externalImpressionQualificationFilterId =
                        poisonBasicReportToCreate.details.impressionQualificationFiltersList
                          .first()
                          .externalImpressionQualificationFilterId
                      metricFrequencySpec = internalMetricFrequencySpec {
                        weekly =
                          poisonBasicReportToCreate.details.resultGroupSpecsList
                            .first()
                            .metricFrequency
                            .weekly
                      }
                      grouping =
                        ReportingSetResultKt.DimensionKt.grouping {
                          valueByPath["person.gender"] =
                            InternalEventTemplateFieldKt.fieldValue {
                              enumValue = Person.Gender.MALE.name
                            }
                        }
                      eventFilters += internalEventFilter {
                        terms += internalEventTemplateField {
                          path = "person.age_group"
                          value =
                            InternalEventTemplateFieldKt.fieldValue {
                              enumValue = Person.AgeGroup.YEARS_18_TO_34.name
                            }
                        }
                      }
                    }
                  populationSize = 1000
                  reportingWindowResults += reportingWindowEntry {
                    key = reportingWindow {
                      nonCumulativeStart = date {
                        year = poisonBasicReportToCreate.details.reportingInterval.reportStart.year
                        month =
                          poisonBasicReportToCreate.details.reportingInterval.reportStart.month
                        day = poisonBasicReportToCreate.details.reportingInterval.reportStart.day
                      }
                      end = date {
                        year = poisonBasicReportToCreate.details.reportingInterval.reportEnd.year
                        month = poisonBasicReportToCreate.details.reportingInterval.reportEnd.month
                        day = poisonBasicReportToCreate.details.reportingInterval.reportEnd.day
                      }
                    }
                    value = reportingWindowResult {
                      unprocessedReportResultValues =
                        ReportingSetResultKt.ReportingWindowResultKt.noisyReportResultValues {
                          nonCumulativeResults = noisyMetricSet {
                            reach = NoisyMetricSetKt.reachResult { value = 1 }
                          }
                        }
                    }
                  }
                }
              }
            }
          )
          .reportingSetResultsList

      internalReportResultsService.addProcessedResultValues(
        addProcessedResultValuesRequest {
          this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
          externalReportResultId = reportResult.externalReportResultId
          reportingSetResults[createdReportingSetResults[0].externalReportingSetResultId] =
            AddProcessedResultValuesRequestKt.processedReportingSetResult {
              reportingWindowResults +=
                AddProcessedResultValuesRequestKt.ProcessedReportingSetResultKt
                  .reportingWindowEntry {
                    key = createdReportingSetResults[0].reportingWindowResultsList[0].key
                    value =
                      ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                        nonCumulativeResults = basicMetricSet { reach = 2 }
                      }
                  }
            }
        }
      )

      val response =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          service.listBasicReports(
            listBasicReportsRequest {
              parent = MeasurementConsumerKey(cmmsMeasurementConsumerId).toName()
            }
          )
        }

      assertThat(response.basicReportsList)
        .containsExactly(
          basicReport {
            name =
              BasicReportKey(
                  cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                  basicReportId = healthyBasicReportId,
                )
                .toName()
            campaignGroup =
              ReportingSetKey(
                  cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
                  reportingSetId = campaignGroupId,
                )
                .toName()
            campaignGroupDisplayName = INTERNAL_CAMPAIGN_GROUP.displayName
            effectiveCampaignGroup = campaignGroup
            title = "title"
            reportingInterval = reportingInterval {
              reportStart = dateTime { day = 3 }
              effectiveReportStart = dateTime { day = 3 }
              reportEnd = date { day = 5 }
            }
            createTime = healthyInternalBasicReport.createTime
            state = BasicReport.State.SUCCEEDED
          }
        )
      assertThat(response.unreachableList)
        .containsExactly(
          BasicReportKey(
              cmmsMeasurementConsumerId = cmmsMeasurementConsumerId,
              basicReportId = poisonBasicReportId,
            )
            .toName()
        )
    }

  @Test
  fun `listBasicReports throws PERMISSION_DENIED when caller does not have permission`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL.copy { name = "principals/other-mc-user" }, SCOPES) {
          runBlocking {
            service.listBasicReports(
              listBasicReportsRequest { parent = "measurementConsumers/foo" }
            )
          }
        }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.PERMISSION_DENIED)
    assertThat(exception).hasMessageThat().contains(BasicReportsService.Permission.LIST)
  }

  @Test
  fun `listBasicReports throws INVALID_ARGUMENT when parent is missing`() = runBlocking {
    val request = listBasicReportsRequest { pageSize = 5 }
    val exception = assertFailsWith<StatusRuntimeException> { service.listBasicReports(request) }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "parent"
        }
      )
  }

  @Test
  fun `listBasicReports throws INVALID_ARGUMENT when parent is invalid`() = runBlocking {
    val request = listBasicReportsRequest { parent = "measurementConsumers" }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.listBasicReports(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "parent"
        }
      )
  }

  @Test
  fun `listBasicReports throws INVALID_ARGUMENT when page_size is negative`() = runBlocking {
    val request = listBasicReportsRequest {
      parent = "measurementConsumers/abc"
      pageSize = -1
    }
    val exception = assertFailsWith<StatusRuntimeException> { service.listBasicReports(request) }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "page_size"
        }
      )
  }

  @Test
  fun `listBasicReports throws INVALID_ARGUMENT when page_token is invalid`() = runBlocking {
    val request = listBasicReportsRequest {
      parent = "measurementConsumers/abc"
      pageSize = 5
      pageToken = "abc"
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) { service.listBasicReports(request) }
      }

    assertThat(exception).status().code().isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .errorInfo()
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = Errors.Reason.INVALID_FIELD_VALUE.name
          metadata[Errors.Metadata.FIELD_NAME.key] = "page_token"
        }
      )
  }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    @get:ClassRule
    @JvmStatic
    val postgresDatabaseProvider =
      PostgresDatabaseProviderRule(PostgresSchemata.REPORTING_CHANGELOG_PATH)

    private val TEST_EVENT_DESCRIPTOR = EventMessageDescriptor(TestEvent.getDescriptor())

    /** [VersionedEvent] population field removed in Event version 3. */
    private const val RETIRED_FIELD_PATH = "versioned_common.retired"

    /** [VersionedEvent] population field added in Event version 2. */
    private const val LATER_FIELD_PATH = "versioned_common.later"

    private val SECRETS_DIR =
      getRuntimePath(
          Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
        )!!
        .toFile()

    private val METRIC_SPEC_CONFIG: MetricSpecConfig =
      parseTextProto(
        SECRETS_DIR.resolve("basic_report_metric_spec_config.textproto"),
        MetricSpecConfig.getDefaultInstance(),
      )

    private const val CMMS_MEASUREMENT_CONSUMER_ID = "1234"

    // ReportingSet whose membership enumerates the EventGroups entailed by a reporting unit
    // component, referenced by ReportingUnitComponentSummary.
    private const val COMPONENT_EXTERNAL_REPORTING_SET_ID = "component-reporting-set"

    private val CONFIG = measurementConsumerConfig {
      apiKey = "api_key_1234"
      signingCertificateName =
        MeasurementConsumerCertificateKey(CMMS_MEASUREMENT_CONSUMER_ID, "1234").toName()
      signingPrivateKeyPath = "mc_cs_private.der"
    }

    private val MEASUREMENT_CONSUMER_CONFIGS = measurementConsumerConfigs {
      configs[MeasurementConsumerKey(CMMS_MEASUREMENT_CONSUMER_ID).toName()] = CONFIG
    }

    private const val DEFAULT_PAGE_SIZE = 10
    private const val MAX_PAGE_SIZE = 25

    private val ALL_PERMISSIONS =
      setOf(
        BasicReportsService.Permission.GET,
        BasicReportsService.Permission.LIST,
        BasicReportsService.Permission.CREATE,
        BasicReportsService.Permission.CREATE_WITH_DEV_MODEL_LINE,
      )
    private val SCOPES = ALL_PERMISSIONS
    private val PRINCIPAL = principal { name = "principals/mc-user" }

    private val DATA_PROVIDER_KEY = DataProviderKey("1234")

    private val NEW_DEFAULT_MODEL_LINE = modelLine {
      name = "modelProviders/123/modelSuites/123/modelLines/new-prod"
      type = ModelLine.Type.PROD
    }
    private val PROD_MODEL_LINE = modelLine {
      name = "modelProviders/123/modelSuites/123/modelLines/prod"
      type = ModelLine.Type.PROD
    }

    private val DEV_MODEL_LINE = modelLine {
      name = "modelProviders/123/modelSuites/123/modelLines/dev"
      type = ModelLine.Type.DEV
    }

    private val HOLDBACK_MODEL_LINE = modelLine {
      name = "modelProviders/123/modelSuites/123/modelLines/holdback"
      type = ModelLine.Type.HOLDBACK
    }

    private val INTERNAL_CAMPAIGN_GROUP = internalReportingSet {
      displayName = "displayName"

      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = DATA_PROVIDER_KEY.dataProviderId
              cmmsEventGroupId = "1235"
            }
        }
    }

    private val INTERNAL_AMI_IQF = internalImpressionQualificationFilter {
      externalImpressionQualificationFilterId = "ami"
      filterSpecs += internalImpressionQualificationFilterSpec {
        mediaType = InternalImpressionQualificationFilterSpec.MediaType.DISPLAY
        filters += internalEventFilter {
          terms += internalEventTemplateField {
            path = "banner_ad.viewable"
            value = InternalEventTemplateFieldKt.fieldValue { boolValue = false }
          }
        }
      }
    }

    private val INTERNAL_MRC_IQF = internalImpressionQualificationFilter {
      externalImpressionQualificationFilterId = "mrc"
      filterSpecs += internalImpressionQualificationFilterSpec {
        mediaType = InternalImpressionQualificationFilterSpec.MediaType.DISPLAY
        filters += internalEventFilter {
          terms += internalEventTemplateField {
            path = "banner_ad.viewable"
            value = InternalEventTemplateFieldKt.fieldValue { boolValue = true }
          }
        }
      }
    }

    private val AMI_IQF = impressionQualificationFilter {
      externalImpressionQualificationFilterId = "ami"
      impressionQualificationFilterId = 1
      filterSpecs +=
        ImpressionQualificationFilterConfigKt.impressionQualificationFilterSpec {
          mediaType = ImpressionQualificationFilterSpec.MediaType.DISPLAY
          filters +=
            ImpressionQualificationFilterConfigKt.eventFilter {
              terms +=
                ImpressionQualificationFilterConfigKt.eventTemplateField {
                  path = "banner_ad.viewable"
                  value = fieldValue { boolValue = false }
                }
            }
        }
    }

    private val MRC_IQF = impressionQualificationFilter {
      externalImpressionQualificationFilterId = "mrc"
      impressionQualificationFilterId = 2
      filterSpecs +=
        ImpressionQualificationFilterConfigKt.impressionQualificationFilterSpec {
          mediaType = ImpressionQualificationFilterSpec.MediaType.DISPLAY
          filters +=
            ImpressionQualificationFilterConfigKt.eventFilter {
              terms +=
                ImpressionQualificationFilterConfigKt.eventTemplateField {
                  path = "banner_ad.viewable"
                  value = fieldValue { boolValue = true }
                }
            }
        }
    }

    private val IMPRESSION_QUALIFICATION_FILTER_CONFIG = impressionQualificationFilterConfig {
      impressionQualificationFilters += AMI_IQF
      impressionQualificationFilters += MRC_IQF
    }

    private val IMPRESSION_QUALIFICATION_FILTER_MAPPING =
      ImpressionQualificationFilterMapping(
        IMPRESSION_QUALIFICATION_FILTER_CONFIG,
        TestEvent.getDescriptor(),
      )

    private val BASIC_REPORT = basicReport {
      title = "title"
      reportingInterval = reportingInterval {
        reportStart = dateTime {
          year = 2025
          month = 7
          day = 3
          hours = 5
          timeZone = timeZone { id = "America/Los_Angeles" }
        }
        reportEnd = date {
          year = 2026
          month = 1
          day = 5
        }
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        impressionQualificationFilter =
          ImpressionQualificationFilterKey(AMI_IQF.externalImpressionQualificationFilterId).toName()
      }
      impressionQualificationFilters += reportingImpressionQualificationFilter {
        custom =
          ReportingImpressionQualificationFilterKt.customImpressionQualificationFilterSpec {
            filterSpec += impressionQualificationFilterSpec {
              mediaType = MediaType.DISPLAY
              filters += eventFilter {
                terms += eventTemplateField {
                  path = "banner_ad.viewable"
                  value = EventTemplateFieldKt.fieldValue { boolValue = true }
                }
              }
            }
          }
      }
      resultGroupSpecs += resultGroupSpec {
        title = "title"
        reportingUnit = reportingUnit { components += DATA_PROVIDER_KEY.toName() }
        metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
        dimensionSpec = dimensionSpec {
          grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.social_grade_group" }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.age_group"
              value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
            }
          }
          filters += eventFilter {
            terms += eventTemplateField {
              path = "person.gender"
              value = EventTemplateFieldKt.fieldValue { enumValue = "MALE" }
            }
          }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          populationSize = true
          reportingUnit =
            ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
              nonCumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                  kPlusReach = 5
                  percentKPlusReach = true
                  averageFrequency = true
                  impressions = true
                  grps = true
                }
              cumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                }
              stackedIncrementalReach = false
            }
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              nonCumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                  kPlusReach = 5
                  percentKPlusReach = true
                  averageFrequency = true
                  impressions = true
                  grps = true
                }
              cumulative =
                ResultGroupMetricSpecKt.basicMetricSetSpec {
                  reach = true
                  percentReach = true
                }
              nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
            }
        }
      }
    }
  }
}
