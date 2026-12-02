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

package org.wfanet.measurement.integration.k8s

import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.crypto.tink.InsecureSecretKeyAccess
import com.google.crypto.tink.TinkProtoKeysetFormat
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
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
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeout
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.tls.HandshakeCertificates
import okhttp3.tls.HeldCertificate
import okhttp3.tls.decodeCertificatePem
import org.junit.Test
import org.measurement.integration.k8s.testing.EdpaReportingIntegrationTestConfig
import org.measurement.integration.k8s.testing.ImpressionTestDataConfig
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.testEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.video
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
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
import org.wfanet.measurement.reporting.v2alpha.ResultGroup
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

/** Reports on 1,000 ad entity keys in 50 encrypted campaign files per day over 90 days. */
class EntityKeyReportCloudTest {
  private val channels = mutableListOf<ManagedChannel>()
  private val dataProvider = environment("ENTITY_KEY_REPORT_DATA_PROVIDER")
  private val kekUri = environment("ENTITY_KEY_REPORT_KEK_URI")
  private val metadataTarget = environment("EDPA_PUBLIC_API_TARGET")
  private val storage: Storage =
    StorageOptions.newBuilder().setProjectId(environment("GOOGLE_CLOUD_PROJECT")).build().service
  private val modelLineId = checkNotNull(ModelLineKey.fromName(CONFIG.modelLine)).modelLineId
  private val prefix = "entity-key-report/v1/$modelLineId"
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
          common = attributes.toBuilder().setMediaType(MediaType.VIDEO).build()
          video = video {
            completedFraction = 1.0f
            viewableFraction = 1.0f
          }
        }
        subpopulation.vidRangesList.map { it to event }
      }
      .toMap()
  private val vidRanges = eventByVidRange.keys.toList()
  private val populationSize = vidRanges.sumOf { it.endVidInclusive - it.startVid + 1 }

  @Test
  fun `report over all 1000 ads in 4500 campaign files succeeds`() = runBlocking {
    try {
      withTimeout(150.minutes) {
        val eventGroups =
          EventGroupsCoroutineStub(
            channel(CONFIG.kingdomPublicApiTarget, "edp7_tls", "kingdom_root")
          )
        val metadataChannel =
          channel(metadataTarget, "data_availability_tls", "edp_aggregator_root")
        val metadata = ImpressionMetadataServiceCoroutineStub(metadataChannel)
        val leases =
          DataAvailabilitySyncLeaseServiceCoroutineStub(
            metadataChannel.withDefaultDeadline(20, TimeUnit.SECONDS)
          )

        ensureEventGroups(eventGroups)
        seedImpressions(metadata, leases)
        val adKeys =
          (0 until CAMPAIGNS).flatMap { campaign ->
            (0 until ADS_PER_CAMPAIGN).map { ad -> adKey(campaign, ad) }
          }
        assertThat(adKeys.toSet()).hasSize(1_000)
        verifyMetadata(metadata, adKeys)

        var selectedEventGroups: Set<String> = emptySet()
        val report =
          reportingHarness().createBasicReportOverEventGroups(
            runId = UUID.randomUUID().toString(),
            reportTitle = "1,000 ads across 4,500 campaign files over 90 days",
            campaignGroupDisplayName = "Entity key report test",
            eventGroupReferenceIds = adKeys.map { referenceId(it) }.toSet(),
            eventGroupEntityTypes = setOf(AD_TYPE),
            reportStart = REPORT_START,
            reportEnd = REPORT_END,
            qualificationFilters =
              listOf(
                reportingImpressionQualificationFilter {
                  impressionQualificationFilter = "impressionQualificationFilters/ami"
                }
              ),
          ) { groups ->
            assertThat(groups.map { it.eventGroupReferenceId }.toSet())
              .containsExactlyElementsIn(adKeys.map { referenceId(it) })
            assertThat(groups.map { it.cmmsDataProvider }.toSet()).containsExactly(dataProvider)
            assertThat(groups.map { it.cmmsEventGroup }.toSet()).hasSize(1_000)
            selectedEventGroups = groups.map { it.name }.toSet()
            assertThat(selectedEventGroups).hasSize(1_000)
            listOf(
              resultGroupSpec {
                title = RESULT_GROUP_TITLE
                reportingUnit = reportingUnit { components += dataProvider }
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
        assertThat(report.resultGroupsList.map { it.title })
          .containsExactly(RESULT_GROUP_TITLE, DEMOGRAPHIC_REACH_TITLE, DEMOGRAPHIC_FREQUENCY_TITLE)
        val resultGroup = report.resultGroupsList.single { it.title == RESULT_GROUP_TITLE }
        assertThat(resultGroup.resultsList).isNotEmpty()
        for (result in report.resultGroupsList.flatMap { it.resultsList }) {
          val components = result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
          assertThat(components).hasSize(1)
          assertThat(components.single().component).isEqualTo(dataProvider)
          assertThat(components.single().eventGroupSummariesList.map { it.eventGroup }.toSet())
            .containsExactlyElementsIn(selectedEventGroups)
        }
        val amiResult =
          resultGroup.resultsList.single {
            it.metadata.filter.impressionQualificationFilter == "impressionQualificationFilters/ami"
          }
        // Nine million impressions keep the signal well above the configured DP noise.
        assertThat(amiResult.metricSet.reportingUnit.cumulative.impressions)
          .isAtLeast((EXPECTED_IMPRESSIONS * 0.85).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.impressions)
          .isAtMost((EXPECTED_IMPRESSIONS * 1.15).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.reach)
          .isAtLeast((EXPECTED_REACH * 0.85).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.reach)
          .isAtMost((EXPECTED_REACH * 1.15).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.kPlusReachList)
          .hasSize(MAX_FREQUENCY)
        // Every reached person has two impressions; use the same 15% noise allowance.
        assertThat(amiResult.metricSet.reportingUnit.cumulative.kPlusReachList[1])
          .isAtLeast((EXPECTED_REACH * 0.85).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.kPlusReachList[1])
          .isAtMost((EXPECTED_REACH * 1.15).toLong())
        assertThat(amiResult.metricSet.reportingUnit.cumulative.averageFrequency)
          .isWithin(0.3f)
          .of(IMPRESSIONS_PER_PERSON.toFloat())
        verifyDemographics(report)
        logger.info("Report ${report.name} SUCCEEDED for 1,000 ad keys in 4,500 campaign files")
      }
    } finally {
      channels.forEach { it.shutdown() }
    }
  }

  private fun demographicResultGroup(title: String, reachOnly: Boolean) = resultGroupSpec {
    this.title = title
    reportingUnit = reportingUnit { components += dataProvider }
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
      assertThat(reach).isAtLeast((EXPECTED_REACH * 0.75).toLong())
      assertThat(reach).isAtMost((EXPECTED_REACH * 1.25).toLong())
      if (title == DEMOGRAPHIC_FREQUENCY_TITLE) {
        val impressions = ami.sumOf { it.metricSet.reportingUnit.cumulative.impressions }
        assertThat(impressions).isAtLeast((EXPECTED_IMPRESSIONS * 0.75).toLong())
        assertThat(impressions).isAtMost((EXPECTED_IMPRESSIONS * 1.25).toLong())
      }
    }
  }

  private fun demographicOf(result: ResultGroup.Result): String {
    val groupings = result.metadata.dimensionSpecSummary.groupingsList.associateBy { it.path }
    return "${groupings.getValue(GENDER_FIELD).value.enumValue}/${groupings.getValue(AGE_FIELD).value.enumValue}"
  }

  private suspend fun ensureEventGroups(stub: EventGroupsCoroutineStub) {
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
          group.eventGroupReferenceId.startsWith("$AD_TYPE-$ENTITY_PREFIX") ||
            group.eventGroupReferenceId.startsWith("campaign-$ENTITY_PREFIX")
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
      (0 until CAMPAIGNS).flatMap { campaign ->
        listOf(campaignKey(campaign)) + (0 until ADS_PER_CAMPAIGN).map { ad -> adKey(campaign, ad) }
      }
    for ((index, key) in keys.withIndex()) {
      val referenceId = referenceId(key)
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
                          REPORT_START.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                        endTime = REPORT_END.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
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
      assertThat(group.measurementConsumer).isEqualTo(CONFIG.measurementConsumer)
      assertThat(group.entityKey.entityType).isEqualTo(key.entityType)
      assertThat(group.entityKey.entityId).isEqualTo(key.entityId)
      if ((index + 1) % 100 == 0) logger.info("Verified ${index + 1}/${keys.size} EventGroups")
      if (referenceId !in existing) delay(KINGDOM_REQUEST_INTERVAL)
    }
  }

  private suspend fun seedImpressions(
    metadata: ImpressionMetadataServiceCoroutineStub,
    leases: DataAvailabilitySyncLeaseServiceCoroutineStub,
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
      check(existing.size <= FILE_COUNT) { "Unexpected metadata in the fixture prefix" }
    } while (pageToken.isNotEmpty())
    AeadConfig.register()
    StreamingAeadConfig.register()
    val kms = GcpKmsClient().withDefaultCredentials()
    assertThat(REPORT_DATES).hasSize(90)
    coroutineScope {
      val permits = Semaphore(4)
      (0 until CAMPAIGNS)
        .map { campaign ->
          async(Dispatchers.IO) {
            permits.withPermit {
              val missingDates =
                REPORT_DATES.filter { date ->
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
                  val day = REPORT_DATES.indexOf(date)
                  val groups =
                    (0 until ADS_PER_CAMPAIGN).asSequence().map { ad ->
                      val firstIndex =
                        ((campaign * ADS_PER_CAMPAIGN + ad) * REPORT_DATES.size + day) *
                          IMPRESSIONS_PER_AD.toLong()
                      EntityKeysWithLabeledEvents(
                        listOf(campaignKey(campaign), adKey(campaign, ad)),
                        (firstIndex until firstIndex + IMPRESSIONS_PER_AD).asSequence().map { index
                          ->
                          labeledEventFor(timestamp, index)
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
                .writeLabeledImpressionData(shards, CONFIG.modelLine, flatOutputBasePath = prefix)
            }
          }
        }
        .awaitAll()
    }
    val expected =
      (0 until CAMPAIGNS).flatMap { campaign ->
        REPORT_DATES.map { date ->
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
                  (0 until ADS_PER_CAMPAIGN).map { ad -> adKey(campaign, ad) })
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
    for (row in expected) {
      val actual = existing.getValue(row.blobUri)
      assertThat(actual.state).isEqualTo(ImpressionMetadata.State.ACTIVE)
      assertThat(actual.modelLine).isEqualTo(row.modelLine)
      assertThat(actual.interval).isEqualTo(row.interval)
      assertThat(actual.entityKeysList).containsExactlyElementsIn(row.entityKeysList)
    }
    logger.info(
      "Seeded 90 days x 50 campaign files, 20 ads per file, and 100 impressions per ad per day"
    )
  }

  private suspend fun verifyMetadata(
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
                    startTime = REPORT_START.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
                    endTime = REPORT_END.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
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
        "1,000-key metadata page: ${response.impressionMetadataCount} rows in ${timer.elapsedNow()}"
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
      check(found.size <= FILE_COUNT)
      page++
    } while (pageToken.isNotEmpty())
    assertThat(found)
      .containsExactlyElementsIn(
        (0 until CAMPAIGNS).flatMap { campaign ->
          REPORT_DATES.map { date ->
            "gs://${CONFIG.storageBucket}/${metadataBlobKey(campaign, date)}"
          }
        }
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

  private fun metadataBlobKey(campaign: Int, date: LocalDate): String =
    "$prefix/$date/metadata-${campaignSuffix(campaign)}.binpb"

  /**
   * Spreads VIDs across the population, with two impressions per person and populated demographics.
   */
  private fun labeledEventFor(timestamp: java.time.Instant, index: Long): LabeledEvent<TestEvent> {
    check(populationSize > EXPECTED_REACH)
    val person = index / IMPRESSIONS_PER_PERSON
    var offset = person * populationSize / EXPECTED_REACH
    for (range in vidRanges) {
      val size = range.endVidInclusive - range.startVid + 1
      if (offset < size)
        return LabeledEvent(
          timestamp.plusSeconds(index % IMPRESSIONS_PER_AD),
          range.startVid + offset,
          eventByVidRange.getValue(range),
        )
      offset -= size
    }
    error("VID is outside the seeded population")
  }

  companion object {
    private val logger = Logger.getLogger(EntityKeyReportCloudTest::class.java.name)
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
    private const val CAMPAIGNS = 50
    private const val ADS_PER_CAMPAIGN = 20
    private const val IMPRESSIONS_PER_AD = 100
    private const val IMPRESSIONS_PER_PERSON = 2
    private const val AD_TYPE = "ad"
    private const val ENTITY_PREFIX = "entity-key-report-v1"
    private const val RESULT_GROUP_TITLE = "All 1,000 ads"
    private const val DEMOGRAPHIC_REACH_TITLE = "Reach by age and gender"
    private const val DEMOGRAPHIC_FREQUENCY_TITLE =
      "Reach, frequency and impressions by age and gender"
    private const val GENDER_FIELD = "common.gender"
    private const val AGE_FIELD = "common.age_group"
    private const val MAX_FREQUENCY = 5
    private val REPORT_START = LocalDate.of(2026, 4, 2)
    private val REPORT_END = LocalDate.of(2026, 7, 1)
    private val REPORT_DATES =
      generateSequence(REPORT_START) { it.plusDays(1) }
        .takeWhile { it.isBefore(REPORT_END) }
        .toList()
    private const val FILE_COUNT = 90 * CAMPAIGNS
    private const val EXPECTED_IMPRESSIONS = 90L * CAMPAIGNS * ADS_PER_CAMPAIGN * IMPRESSIONS_PER_AD
    private const val EXPECTED_REACH = EXPECTED_IMPRESSIONS / IMPRESSIONS_PER_PERSON
    private val KINGDOM_REQUEST_INTERVAL = 0.25.seconds

    private fun campaignSuffix(campaign: Int): String =
      "campaign-${campaign.toString().padStart(2, '0')}"

    private fun campaignKey(campaign: Int) =
      EntityKey("campaign", "$ENTITY_PREFIX-${campaignSuffix(campaign)}")

    private fun adKey(campaign: Int, ad: Int) =
      EntityKey(
        AD_TYPE,
        "$ENTITY_PREFIX-${campaignSuffix(campaign)}-ad-${ad.toString().padStart(2, '0')}",
      )

    private fun referenceId(key: EntityKey): String = "${key.entityType}-${key.entityId}"

    private fun environment(name: String): String =
      checkNotNull(System.getenv(name)) { "$name must be set" }

    private fun runtimePath(path: Path): Path =
      checkNotNull(getRuntimePath(Paths.get("wfa_measurement_system").resolve(path))) {
        "Runfile missing: $path"
      }
  }
}
