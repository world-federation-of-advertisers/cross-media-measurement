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

import com.google.crypto.tink.InsecureSecretKeyAccess
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.TinkProtoKeysetFormat
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.ListValue
import com.google.protobuf.Struct
import com.google.protobuf.TypeRegistry
import com.google.protobuf.Value
import com.google.protobuf.util.JsonFormat
import com.google.type.Interval
import com.google.type.date
import com.google.type.dateTime
import com.google.type.interval
import com.google.type.timeZone
import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusException
import java.io.File
import java.nio.file.Path
import java.nio.file.Paths
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.measurement.integration.k8s.testing.EdpaReportingIntegrationTestConfig
import org.measurement.integration.k8s.testing.ImpressionTestDataConfig
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.ListMeasurementsRequestKt
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Video
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.testEvent
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.listMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.listRequisitionsRequest
import org.wfanet.measurement.api.v2alpha.unpack
import org.wfanet.measurement.api.v2alpha.updateEventGroupRequest
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.aws.kms.AwsKmsClientFactory
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.tink.AwsWebIdentityCredentials
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.testing.OpenIdProvider
import org.wfanet.measurement.common.grpc.withDefaultDeadline
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.access.OpenIdProvidersConfig
import org.wfanet.measurement.config.edpaggregator.RequisitionFetcherConfig
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySyncLeaseRunner
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcDataAvailabilitySyncLeaseClient
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchDeleteImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchUndeleteImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.integration.common.HighOverlapDataset
import org.wfanet.measurement.integration.common.ImpressionTestDataConfigs
import org.wfanet.measurement.integration.testing.ImpressionValidationCases
import org.wfanet.measurement.integration.testing.ImpressionValidationCases.Verdict
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.loadtest.edpaggregator.testing.ImpressionsWriter
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.BasicReportsGrpcKt.BasicReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.Metric
import org.wfanet.measurement.reporting.v2alpha.MetricsGrpcKt.MetricsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ReportingInterval
import org.wfanet.measurement.reporting.v2alpha.ReportingSetKt
import org.wfanet.measurement.reporting.v2alpha.ReportingSetsGrpcKt.ReportingSetsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.basicReport
import org.wfanet.measurement.reporting.v2alpha.createBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.createReportingSetRequest
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.getMetricRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.reportingInterval
import org.wfanet.measurement.reporting.v2alpha.reportingSet
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

/**
 * Runs one ungrouped BasicReport per impression validation verdict against the deployed Meta
 * impression-query function.
 *
 * Each BasicReport counts the impressions of a real Meta campaign whose own impression count is
 * known, from a fixture this test writes with that count, a count in the warning band or a count
 * past the failure band. Its AMI requisition's filter only checks for media types the campaign's
 * EventGroup declares, so Results Fulfiller asks the function for an unfiltered count and compares
 * it. Its MRC requisition's viewability filter is skipped with `FILTER_NOT_SUPPORTED`.
 *
 * Results Fulfiller selects impressions by entity key, so the three fixtures share the campaign's
 * key and only the current case's metadata is active. This test checks that the AMI Measurement of
 * the FAIL case is refused and the others succeed; the workflow checks the exported validation
 * metrics after it for the PASS and WARNING verdicts. Never log the campaign or its counts: they
 * are advertiser data and the test log is public. The impressions writer does log each date it
 * writes, which reveals the campaign's flight dates but not its identity.
 */
class ImpressionValidationCloudTest {
  private val channels = mutableListOf<ManagedChannel>()
  private val dataProvider = environment("IMPRESSION_VALIDATION_DATA_PROVIDER")
  private val campaign: Campaign =
    Campaign.load(File(environment("IMPRESSION_VALIDATION_TARGET_FILE")))
  private val validationParams: ImpressionValidationParams = run {
    val config =
      parseTextProto(
        File(environment("REQUISITION_FETCHER_CONFIG_FILE")),
        RequisitionFetcherConfig.getDefaultInstance(),
      )
    val params =
      config.configsList
        .single { it.dataProvider == dataProvider }
        .workItemDispatch
        .resultsFulfillerParams
    check(params.hasImpressionValidation()) {
      "$dataProvider has no impression validation in the requisition fetcher config"
    }
    params.impressionValidation
  }
  private val modelLineId = checkNotNull(ModelLineKey.fromName(CONFIG.modelLine)).modelLineId
  private val fixtureRoot = "$FIXTURE_NAME/${campaign.digest}/$modelLineId"

  @Test
  fun `impression validation rates fulfilled counts as PASS, WARNING and FAIL`(): Unit =
    runBlocking {
      val counts =
        ImpressionValidationCases.fulfilledCounts(campaign.expectedImpressions, validationParams)
      val metadataChannel =
        channel(
          environment("EDPA_PUBLIC_API_TARGET"),
          "data_availability_tls",
          "edp_aggregator_root",
        )
      val metadata = ImpressionMetadataServiceCoroutineStub(metadataChannel)
      val leases =
        DataAvailabilitySyncLeaseServiceCoroutineStub(
          metadataChannel.withDefaultDeadline(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
        )
      var failure: Throwable? = null
      try {
        withTimeout(TEST_TIMEOUT) {
          val eventGroup =
            ensureEventGroup(
              EventGroupsCoroutineStub(
                channel(CONFIG.kingdomPublicApiTarget, "edpa_meta_tls", "kingdom_root")
              )
            )
          val fixtures = counts.mapValues { (verdict, count) -> Fixture(verdict, count) }
          for (fixture in fixtures.values) {
            fixture.ensureWritten(metadata, leases)
          }

          val reporting = Reporting()
          val kingdom = channel(CONFIG.kingdomPublicApiTarget, "mc_tls", "kingdom_root")
          val measurements =
            MeasurementsCoroutineStub(kingdom).withAuthenticationKey(CONFIG.apiAuthenticationKey)
          val requisitions =
            RequisitionsCoroutineStub(kingdom).withAuthenticationKey(CONFIG.apiAuthenticationKey)
          val expectations = ListValue.newBuilder()
          val runId = UUID.randomUUID().toString().take(8)
          val startTime = Instant.now()
          val campaignGroup = reporting.createCampaignGroup(eventGroup.name, runId)
          for (verdict in Verdict.entries) {
            activateOnly(metadata, leases, fixtures.getValue(verdict))
            val basicReport = reporting.runBasicReport(campaignGroup, "$runId-${verdict.slug}")
            val (amiMeasurement, mrcMeasurement) =
              impressionMeasurements(measurements, reporting, basicReport.name, startTime)
            expectations.addValues(
              expectedOutcome(metaRequisition(requisitions, amiMeasurement), verdict.name)
            )
            expectations.addValues(
              expectedOutcome(
                metaRequisition(requisitions, mrcMeasurement),
                "SKIPPED",
                skipReason = "FILTER_NOT_SUPPORTED",
              )
            )
            // A failure band refusal refuses the AMI requisition, which fails the BasicReport.
            if (verdict == Verdict.FAIL) {
              check(
                amiMeasurement.state == Measurement.State.FAILED &&
                  amiMeasurement.failure.reason == Measurement.Failure.Reason.REQUISITION_REFUSED
              ) {
                "The FAIL AMI Measurement ended ${amiMeasurement.state} " +
                  "(${amiMeasurement.failure.reason}), expected a refused requisition"
              }
              check(basicReport.state == BasicReport.State.FAILED) {
                "The FAIL BasicReport ended ${basicReport.state}, expected FAILED"
              }
            } else {
              check(amiMeasurement.state == Measurement.State.SUCCEEDED) {
                "The $verdict AMI Measurement ended ${amiMeasurement.state}, expected SUCCEEDED"
              }
              check(basicReport.state == BasicReport.State.SUCCEEDED) {
                "The $verdict BasicReport ended ${basicReport.state}, expected SUCCEEDED"
              }
            }
            logger.info(
              "The $verdict BasicReport ended ${basicReport.state} and its AMI Measurement " +
                "${amiMeasurement.state}"
            )
          }
          val expected =
            Struct.newBuilder()
              .putFields("outcomes", Value.newBuilder().setListValue(expectations).build())
              .build()
          File(environment("IMPRESSION_VALIDATION_EXPECTATIONS_FILE"))
            .writeText(JsonFormat.printer().omittingInsignificantWhitespace().print(expected))
        }
      } catch (e: Throwable) {
        failure = e
        throw e
      } finally {
        // Clean up even when cancelled, without hiding the failure that got here.
        withContext(NonCancellable) {
          try {
            // Keep the real campaign's synthetic impressions out of any later fulfillment.
            activateOnly(metadata, leases, null)
          } catch (e: Exception) {
            failure?.addSuppressed(e) ?: throw e
          } finally {
            channels.forEach { it.shutdown() }
          }
        }
      }
    }

  /**
   * Returns the EventGroup with the campaign's entity key, creating it the first time.
   *
   * The Kingdom allows one EventGroup per entity key, so an existing one is found by that key and
   * updated to the campaign's current interval and media types, such as after the interval changes.
   */
  private suspend fun ensureEventGroup(stub: EventGroupsCoroutineStub): EventGroup {
    val referenceId = "$FIXTURE_NAME-${campaign.digest}"
    var template: EventGroup? = null
    var pageToken = ""
    do {
      val page = retryKingdom {
        stub
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .listEventGroups(
            listEventGroupsRequest {
              parent = dataProvider
              pageSize = 50
              this.pageToken = pageToken
              filter =
                ListEventGroupsRequestKt.filter {
                  measurementConsumerIn += CONFIG.measurementConsumer
                  entityTypeIn += campaign.entityType
                  entityTypeIn += HIGH_OVERLAP_ENTITY_TYPES
                }
            }
          )
      }
      for (group in page.eventGroupsList) {
        if (
          group.entityKey.entityType == campaign.entityType &&
            group.entityKey.entityId == campaign.entityId
        ) {
          check(group.state == EventGroup.State.ACTIVE) {
            "The campaign's EventGroup is not active"
          }
          if (
            group.dataAvailabilityInterval == campaign.interval &&
              group.mediaTypesList.toSet() == EVENT_GROUP_MEDIA_TYPES
          ) {
            return group
          }
          logger.info("Updating the campaign's EventGroup")
          return retryKingdom {
            stub
              .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
              .updateEventGroup(
                updateEventGroupRequest {
                  eventGroup =
                    group.copy {
                      dataAvailabilityInterval = campaign.interval
                      mediaTypes.clear()
                      mediaTypes += EVENT_GROUP_MEDIA_TYPES
                    }
                }
              )
          }
        }
        if (template == null && group.entityKey.entityId.startsWith("high-overlap-")) {
          template = group
        }
      }
      pageToken = page.nextPageToken
      if (pageToken.isNotEmpty()) delay(KINGDOM_PAGE_INTERVAL)
    } while (pageToken.isNotEmpty())

    // Copy a high overlap EventGroup for the metadata the Kingdom requires, such as ad_metadata.
    val source = checkNotNull(template) { "The high overlap EventGroups must be seeded first" }
    val requestId = UUID.randomUUID().toString()
    logger.info("Creating the campaign's EventGroup")
    return retryKingdom {
      stub
        .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
        .createEventGroup(
          createEventGroupRequest {
            parent = dataProvider
            this.requestId = requestId
            eventGroup =
              source.copy {
                name = ""
                eventGroupReferenceId = referenceId
                dataAvailabilityInterval = campaign.interval
                // Describe the campaign, not the synthetic EventGroup this was copied from.
                eventGroupMetadata = eventGroupMetadata.copy { clearEntityMetadata() }
                // AMI then covers every declared media type, so it is validated unfiltered.
                mediaTypes.clear()
                mediaTypes += EVENT_GROUP_MEDIA_TYPES
                aggregatedActivities.clear()
                entityKey =
                  EventGroupKt.entityKey {
                    entityType = campaign.entityType
                    entityId = campaign.entityId
                  }
              }
          }
        )
    }
  }

  /**
   * Makes [fixture]'s metadata the only active metadata under [fixtureRoot], or none if null.
   *
   * This also deactivates fixtures left from an earlier count, such as before a band changed.
   */
  private suspend fun activateOnly(
    metadata: ImpressionMetadataServiceCoroutineStub,
    leases: DataAvailabilitySyncLeaseServiceCoroutineStub,
    fixture: Fixture?,
  ) {
    val rows = listMetadata(metadata, "gs://${CONFIG.storageBucket}/$fixtureRoot/")
    val keep = fixture?.metadataBlobUris.orEmpty()
    val toDelete =
      rows
        .filter { it.state == ImpressionMetadata.State.ACTIVE && it.blobUri !in keep }
        .map { it.name }
    val toUndelete =
      rows
        .filter { it.state == ImpressionMetadata.State.DELETED && it.blobUri in keep }
        .map { it.name }
    for (names in toDelete.chunked(METADATA_BATCH_SIZE)) {
      metadata
        .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
        .batchDeleteImpressionMetadata(
          batchDeleteImpressionMetadataRequest {
            parent = dataProvider
            this.names += names
          }
        )
    }
    for (names in toUndelete.chunked(METADATA_BATCH_SIZE)) {
      // Undelete, unlike delete, requires a data availability sync lease.
      leaseRunner(leases).run(dataProvider) { lease ->
        metadata
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .batchUndeleteImpressionMetadata(
            batchUndeleteImpressionMetadataRequest {
              parent = dataProvider
              this.names += names
              dataAvailabilitySyncLease = lease.name
            }
          )
      }
    }
    if (fixture != null) {
      val active =
        listMetadata(metadata, "gs://${CONFIG.storageBucket}/$fixtureRoot/")
          .filter { it.state == ImpressionMetadata.State.ACTIVE }
          .map { it.blobUri }
          .toSet()
      check(active == keep) { "Only the ${fixture.verdict} fixture's metadata should be active" }
    }
  }

  private fun leaseRunner(leases: DataAvailabilitySyncLeaseServiceCoroutineStub) =
    DataAvailabilitySyncLeaseRunner(
      GrpcDataAvailabilitySyncLeaseClient(leases),
      renewalDelay = { delay(it) },
    )

  private suspend fun listMetadata(
    metadata: ImpressionMetadataServiceCoroutineStub,
    blobUriPrefix: String,
  ): List<ImpressionMetadata> {
    val rows = mutableListOf<ImpressionMetadata>()
    var pageToken = ""
    do {
      val page =
        metadata
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .listImpressionMetadata(
            listImpressionMetadataRequest {
              parent = dataProvider
              pageSize = 100
              this.pageToken = pageToken
              showDeleted = true
              filter = ListImpressionMetadataRequestKt.filter { this.blobUriPrefix = blobUriPrefix }
            }
          )
      rows += page.impressionMetadataList
      pageToken = page.nextPageToken
    } while (pageToken.isNotEmpty())
    return rows
  }

  /**
   * Encrypted impressions of the campaign, one file per UTC day of its interval, totalling [count].
   *
   * The path is keyed by a digest of the campaign, [verdict] and [count], so a changed count writes
   * a new fixture rather than reusing a stale one, without putting the count in a logged path.
   */
  private inner class Fixture(val verdict: Verdict, private val count: Long) {
    private val prefix =
      "$fixtureRoot/${verdict.slug}-${campaign.digestWith("video/$verdict/$count")}"
    private val start: Instant = campaign.interval.startTime.toInstant()
    private val end: Instant = campaign.interval.endTime.toInstant()
    private val dates: List<LocalDate> = run {
      val first = start.atZone(ZoneOffset.UTC).toLocalDate()
      val last = end.minusSeconds(1).atZone(ZoneOffset.UTC).toLocalDate()
      generateSequence(first) { it.plusDays(1) }
        .takeWhile { !it.isAfter(last) }
        .filter {
          firstIndexAtOrAfter(dayStart(it)) < firstIndexAtOrAfter(dayStart(it.plusDays(1)))
        }
        .toList()
    }
    val metadataBlobUris: Set<String> =
      dates.map { "gs://${CONFIG.storageBucket}/$prefix/$it/metadata-$OUTPUT_KEY.binpb" }.toSet()

    suspend fun ensureWritten(
      metadata: ImpressionMetadataServiceCoroutineStub,
      leases: DataAvailabilitySyncLeaseServiceCoroutineStub,
    ) {
      val registered =
        listMetadata(metadata, "gs://${CONFIG.storageBucket}/$prefix/").map { it.blobUri }.toSet()
      val missing = dates.filter { metadataBlobUri(it) !in registered }
      if (missing.isEmpty()) return
      logger.info("Writing ${missing.size} day files of the $verdict fixture")
      ImpressionsWriter(
          eventGroupReferenceId = "",
          eventGroupPath = "",
          kekUri = environment("EDPA_META_KEK_URI"),
          kmsClient = kmsClient,
          impressionsBucket = CONFIG.storageBucket,
          impressionsMetadataBucket = CONFIG.storageBucket,
          schema = "gs://",
          outputKey = OUTPUT_KEY,
          includeEventGroupReferenceIdInImpressions = false,
        )
        .writeLabeledImpressionData(
          missing.asSequence().map { date ->
            EntityKeyedLabeledEventDateShard(
              date,
              sequenceOf(
                EntityKeysWithLabeledEvents(
                  listOf(EntityKey(campaign.entityType, campaign.entityId)),
                  eventsOn(date),
                )
              ),
            )
          },
          CONFIG.modelLine,
          flatOutputBasePath = prefix,
        )
      // Register as new metadata so Results Fulfiller can find it. New metadata starts active, and
      // the test activates only one case at a time before running its Report.
      val leaseRunner = leaseRunner(leases)
      for (batch in missing.chunked(METADATA_BATCH_SIZE)) {
        leaseRunner.run(dataProvider) { lease ->
          metadata
            .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
            .batchCreateImpressionMetadata(
              batchCreateImpressionMetadataRequest {
                parent = dataProvider
                dataAvailabilitySyncLease = lease.name
                requests +=
                  batch.map { date ->
                    createImpressionMetadataRequest {
                      parent = dataProvider
                      dataAvailabilitySyncLease = lease.name
                      requestId = UUID.randomUUID().toString()
                      impressionMetadata = impressionMetadata {
                        blobUri = metadataBlobUri(date)
                        blobTypeUrl = "type.googleapis.com/${BlobDetails.getDescriptor().fullName}"
                        modelLine = CONFIG.modelLine
                        interval = interval {
                          startTime = dayStart(date).toProtoTime()
                          endTime = dayStart(date.plusDays(1)).toProtoTime()
                        }
                        entityKeys += entityKey {
                          entityType = campaign.entityType
                          entityId = campaign.entityId
                        }
                      }
                    }
                  }
              }
            )
        }
      }
    }

    private fun metadataBlobUri(date: LocalDate) =
      "gs://${CONFIG.storageBucket}/$prefix/$date/metadata-$OUTPUT_KEY.binpb"

    /** Spreads [count] impressions evenly over the interval, so each lies inside it. */
    private fun eventsOn(date: LocalDate): Sequence<LabeledEvent<TestEvent>> {
      val span = Duration.between(start, end).seconds
      return (firstIndexAtOrAfter(dayStart(date)) until
          firstIndexAtOrAfter(dayStart(date.plusDays(1))))
        .asSequence()
        .map { index ->
          LabeledEvent(
            start.plusSeconds(Math.multiplyExact(index, span) / count),
            vidFor(index),
            EVENT,
          )
        }
    }

    /**
     * Index of the first impression at or after [instant]; impression i is at start + i*span/count.
     */
    private fun firstIndexAtOrAfter(instant: Instant): Long {
      val span = Duration.between(start, end).seconds
      val offset = Duration.between(start, instant).seconds.coerceIn(0, span)
      // Smallest i with floor(i * span / count) >= offset is ceil(offset * count / span).
      return Math.floorDiv(Math.multiplyExact(offset, count) + span - 1, span)
    }
  }

  /**
   * Returns the AMI impression Measurement of [basicReport], whose requisition impression
   * validation compares.
   *
   * The MRC Measurement's filter also checks viewability, while the AMI filter only checks media
   * types.
   */
  private suspend fun impressionMeasurements(
    measurements: MeasurementsCoroutineStub,
    reporting: Reporting,
    basicReport: String,
    startTime: Instant,
  ): Pair<Measurement, Measurement> {
    val impressionMeasurements = mutableListOf<Measurement>()
    var pageToken = ""
    do {
      val page = retryKingdom {
        measurements
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .listMeasurements(
            listMeasurementsRequest {
              parent = CONFIG.measurementConsumer
              pageSize = 100
              this.pageToken = pageToken
              filter = ListMeasurementsRequestKt.filter { updatedAfter = startTime.toProtoTime() }
            }
          )
      }
      impressionMeasurements +=
        page.measurementsList.filter {
          val spec = it.measurementSpec.unpack<MeasurementSpec>()
          spec.hasImpression() && spec.reportingMetadata.basicReport == basicReport
        }
      pageToken = page.nextPageToken
      if (pageToken.isNotEmpty()) delay(KINGDOM_PAGE_INTERVAL)
    } while (pageToken.isNotEmpty())

    val (ami, mrc) =
      impressionMeasurements.partition { measurement ->
        val metric = measurement.measurementSpec.unpack<MeasurementSpec>().reportingMetadata.metric
        reporting.getMetric(metric).filtersList.all { MEDIA_PRESENCE_ONLY.matches(it) }
      }
    check(ami.size == 1 && mrc.size == 1) {
      "Expected one AMI and one MRC impression Measurement, found ${ami.size} and ${mrc.size}"
    }
    return ami.single() to mrc.single()
  }

  private suspend fun metaRequisition(
    requisitions: RequisitionsCoroutineStub,
    measurement: Measurement,
  ): String {
    val matches = mutableListOf<String>()
    var pageToken = ""
    do {
      val page = retryKingdom {
        requisitions
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .listRequisitions(
            listRequisitionsRequest {
              parent = measurement.name
              pageSize = 50
              this.pageToken = pageToken
            }
          )
      }
      matches +=
        page.requisitionsList
          .filter {
            it.measurement == measurement.name && it.name.startsWith("$dataProvider/requisitions/")
          }
          .map { it.name }
      pageToken = page.nextPageToken
    } while (pageToken.isNotEmpty())
    check(matches.size == 1) { "Expected one Meta Requisition, found ${matches.size}" }
    return matches.single()
  }

  private fun expectedOutcome(
    requisition: String,
    verdict: String,
    skipReason: String? = null,
  ): Value {
    val expectation =
      Struct.newBuilder()
        .putFields("requisition", Value.newBuilder().setStringValue(requisition).build())
        .putFields("verdict", Value.newBuilder().setStringValue(verdict).build())
    if (skipReason != null) {
      expectation.putFields("skip_reason", Value.newBuilder().setStringValue(skipReason).build())
    }
    return Value.newBuilder().setStructValue(expectation).build()
  }

  /** Reporting API calls as the MeasurementConsumer user the reporting suites use. */
  private inner class Reporting {
    private val channel = channel(CONFIG.reportingPublicApiTarget, "mc_tls", "reporting_root")
    private val credentials = run {
      val root = runtimePath(SECRET_FILES)
      val providers =
        OpenIdProvidersConfig.newBuilder()
          .also {
            JsonFormat.parser()
              .ignoringUnknownFields()
              .merge(runtimePath(OPEN_ID_PROVIDERS_CONFIG).toFile().readText(), it)
          }
          .build()
      OpenIdProvider(
          providers.providerConfigByIssuerMap.keys.first(),
          TinkProtoKeysetFormat.parseKeyset(
            root.resolve("open_id_provider.tink").toFile().readBytes(),
            InsecureSecretKeyAccess.get(),
            RegistryConfiguration.get(),
          ),
        )
        .generateCredentials(
          audience = CONFIG.reportingTokenAudience,
          subject = REPORTING_SUBJECT,
          // CreateBasicReport creates Reports, Metrics and MetricCalculationSpecs on the caller's
          // behalf.
          scopes =
            setOf(
              "reporting.reportingSets.createPrimitive",
              "reporting.basicReports.create",
              "reporting.basicReports.get",
              "reporting.reports.create",
              "reporting.metricCalculationSpecs.create",
              "reporting.metrics.create",
              "reporting.metrics.get",
            ),
          ttl = Duration.ofHours(3),
        )
    }
    private val reportingSets = ReportingSetsCoroutineStub(channel).withCallCredentials(credentials)
    private val basicReports = BasicReportsCoroutineStub(channel).withCallCredentials(credentials)
    private val metrics = MetricsCoroutineStub(channel).withCallCredentials(credentials)

    /** Creates a campaign group of the campaign's EventGroup. */
    suspend fun createCampaignGroup(eventGroup: String, runId: String): String {
      val reportingSetId = "$FIXTURE_NAME-$runId"
      return reportingSets
        .withDeadlineAfter(1, TimeUnit.MINUTES)
        .createReportingSet(
          createReportingSetRequest {
            parent = CONFIG.measurementConsumer
            this.reportingSetId = reportingSetId
            reportingSet = reportingSet {
              displayName = "Impression validation campaign"
              primitive = ReportingSetKt.primitive { cmmsEventGroups += eventGroup }
              campaignGroup = "${CONFIG.measurementConsumer}/reportingSets/$reportingSetId"
            }
          }
        )
        .name
    }

    /**
     * Runs an ungrouped BasicReport of the campaign's AMI and MRC impressions over its interval and
     * returns it once it ends.
     */
    suspend fun runBasicReport(campaignGroup: String, basicReportId: String): BasicReport {
      val created =
        basicReports
          .withDeadlineAfter(5, TimeUnit.MINUTES)
          .createBasicReport(
            createBasicReportRequest {
              parent = CONFIG.measurementConsumer
              this.basicReportId = "$FIXTURE_NAME-$basicReportId"
              requestId = UUID.randomUUID().toString()
              basicReport = basicReport {
                title = "Impression validation"
                this.campaignGroup = campaignGroup
                modelLine = CONFIG.modelLine
                reportingInterval = campaign.reportingInterval()
                for (filter in listOf(AMI_FILTER, MRC_FILTER)) {
                  impressionQualificationFilters += reportingImpressionQualificationFilter {
                    impressionQualificationFilter = filter
                  }
                }
                resultGroupSpecs += resultGroupSpec {
                  title = "Impressions"
                  reportingUnit = reportingUnit { components += dataProvider }
                  metricFrequency = metricFrequencySpec { total = true }
                  dimensionSpec = dimensionSpec {}
                  resultGroupMetricSpec = resultGroupMetricSpec {
                    reportingUnit =
                      ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                        cumulative =
                          ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                      }
                  }
                }
              }
            }
          )
      while (true) {
        val basicReport =
          basicReports
            .withDeadlineAfter(1, TimeUnit.MINUTES)
            .getBasicReport(getBasicReportRequest { name = created.name })
        when (basicReport.state) {
          BasicReport.State.SUCCEEDED,
          BasicReport.State.FAILED -> return basicReport
          BasicReport.State.INVALID -> error("The BasicReport is INVALID")
          else -> delay(REPORT_POLL_INTERVAL)
        }
      }
    }

    suspend fun getMetric(name: String): Metric =
      metrics
        .withDeadlineAfter(1, TimeUnit.MINUTES)
        .getMetric(getMetricRequest { this.name = name })
  }

  private val kmsClient by lazy {
    AwsKmsClientFactory()
      .getKmsClient(
        AwsWebIdentityCredentials(
          roleArn = environment("EDPA_META_AWS_ROLE_ARN"),
          webIdentityTokenFilePath = environment("AWS_WEB_IDENTITY_TOKEN_FILE"),
          roleSessionName = AWS_ROLE_SESSION_NAME,
          region = environment("EDPA_META_AWS_REGION"),
        )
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
        ) {
          throw e
        }
        delay((attempt + 1).seconds)
      }
    }
    error("Unreachable")
  }

  /**
   * The Meta campaign whose impressions the deployed function counts, from a properties file the
   * workflow writes from a secret.
   *
   * @property digest stable, non-reversible name for the campaign and interval in resource IDs
   */
  private class Campaign(
    val entityType: String,
    val entityId: String,
    val expectedImpressions: Long,
    val interval: Interval,
  ) {
    private val identity =
      "$entityType/$entityId/${interval.startTime.seconds}/${interval.endTime.seconds}"
    val digest: String = digestOf(identity)

    /**
     * Digest of the campaign and [suffix], which keeps a small value such as a count from being
     * recovered by trying each candidate.
     */
    fun digestWith(suffix: String): String = digestOf("$identity/$suffix")

    /**
     * The campaign's interval as a BasicReport interval, which starts on a whole UTC hour and ends
     * at that hour on its end date.
     */
    fun reportingInterval(): ReportingInterval {
      val start = interval.startTime.toInstant().atZone(ZoneOffset.UTC)
      val end = interval.endTime.toInstant().atZone(ZoneOffset.UTC)
      require(
        start.minute == 0 &&
          start.second == 0 &&
          end.minute == 0 &&
          end.second == 0 &&
          start.hour == end.hour
      ) {
        "The impression validation interval must start and end at the same whole UTC hour"
      }
      return reportingInterval {
        reportStart = dateTime {
          year = start.year
          month = start.monthValue
          day = start.dayOfMonth
          hours = start.hour
          timeZone = timeZone { id = "UTC" }
        }
        reportEnd = date {
          year = end.year
          month = end.monthValue
          day = end.dayOfMonth
        }
      }
    }

    companion object {
      private fun digestOf(value: String): String =
        MessageDigest.getInstance("SHA-256").digest(value.toByteArray()).take(8).joinToString("") {
          "%02x".format(it)
        }

      fun load(file: File): Campaign {
        val properties = Properties().apply { file.reader().use { load(it) } }
        fun property(name: String): String =
          checkNotNull(properties.getProperty(name)?.takeIf { it.isNotBlank() }) {
            "$name is missing from the impression validation target"
          }
        // Name the field, not the value, so a malformed secret is not logged.
        fun longProperty(name: String): Long =
          property(name).trim().toLongOrNull()
            ?: throw IllegalArgumentException(
              "$name in the impression validation target is not an integer"
            )
        val start = longProperty("start_epoch_seconds")
        val end = longProperty("end_epoch_seconds")
        require(start < end) { "The impression validation interval is empty" }
        return Campaign(
          entityType = property("entity_type"),
          entityId = property("entity_id"),
          expectedImpressions = longProperty("expected_impressions"),
          interval =
            interval {
              startTime = Instant.ofEpochSecond(start).toProtoTime()
              endTime = Instant.ofEpochSecond(end).toProtoTime()
            },
        )
      }
    }
  }

  companion object {
    init {
      // The KMS key encryption key is an Aead and the data encryption key is a StreamingAead.
      AeadConfig.register()
      StreamingAeadConfig.register()
    }

    private val logger = Logger.getLogger(ImpressionValidationCloudTest::class.java.name)
    private val RUNFILES = Runfiles.preload().withSourceRepository("")
    private val SECRET_FILES = Paths.get("src/main/k8s/testing/secretfiles")
    private val OPEN_ID_PROVIDERS_CONFIG =
      Paths.get("src/main/k8s/local/open_id_providers_config.json")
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
    private const val FIXTURE_NAME = "impression-validation"
    private const val OUTPUT_KEY = "campaign"
    private const val AWS_ROLE_SESSION_NAME = "impression-validation-cloud-test"
    private const val REPORTING_SUBJECT = "mc-user@example.com"
    private const val AMI_FILTER = "impressionQualificationFilters/ami"
    private const val MRC_FILTER = "impressionQualificationFilters/mrc"
    private val EVENT_GROUP_MEDIA_TYPES: Set<MediaType> = setOf(MediaType.DISPLAY, MediaType.VIDEO)

    /** A filter of only event template presence checks, as the AMI filter is. */
    private val MEDIA_PRESENCE_ONLY =
      Regex("""^[\s(]*\w+\s*!=\s*null[\s)]*(\|\|[\s(]*\w+\s*!=\s*null[\s)]*)*$""")
    private const val METADATA_BATCH_SIZE = 100
    private const val RPC_DEADLINE_SECONDS = 20L
    private val KINGDOM_PAGE_INTERVAL = 1.seconds
    private val REPORT_POLL_INTERVAL = 30.seconds
    private val TEST_TIMEOUT = 150.minutes

    /** Population VID ranges, cycled through so every impression has a valid VID. */
    private val HIGH_OVERLAP_CONFIG: ImpressionTestDataConfig by lazy {
      parseTextProto(
        ImpressionTestDataConfigs.resolveSpecPath(HighOverlapDataset.CONFIG_RESOURCE_PATH),
        ImpressionTestDataConfig.getDefaultInstance(),
      )
    }

    /** Entity types of the high overlap EventGroups, one of which is the template to copy. */
    private val HIGH_OVERLAP_ENTITY_TYPES: Set<String> by lazy {
      HIGH_OVERLAP_CONFIG.eventGroupsList
        .flatMap { group -> group.entityKeySpecsList.map { it.entityType } }
        .toSet()
    }

    private val VID_RANGES: List<PopulationSpec.VidRange> by lazy {
      parseTextProto(
          ImpressionTestDataConfigs.resolveSpecPath(HIGH_OVERLAP_CONFIG.populationSpecResourcePath),
          PopulationSpec.getDefaultInstance(),
          TypeRegistry.newBuilder().add(Common.getDescriptor()).build(),
        )
        .subpopulationsList
        .flatMap { it.vidRangesList }
    }
    private val POPULATION_SIZE: Long by lazy {
      VID_RANGES.sumOf { it.endVidInclusive - it.startVid + 1 }
    }
    // Sets a media template, so the AMI filter selects every impression.
    private val EVENT: TestEvent = testEvent { video = Video.getDefaultInstance() }

    private val Verdict.slug: String
      get() = name.lowercase()

    private fun vidFor(index: Long): Long {
      var offset = index % POPULATION_SIZE
      for (range in VID_RANGES) {
        val size = range.endVidInclusive - range.startVid + 1
        if (offset < size) return range.startVid + offset
        offset -= size
      }
      error("Unreachable")
    }

    private fun dayStart(date: LocalDate): Instant = date.atStartOfDay(ZoneOffset.UTC).toInstant()

    private fun environment(name: String): String =
      checkNotNull(System.getenv(name)?.takeIf { it.isNotEmpty() }) { "$name must be set" }

    private fun runtimePath(path: Path): Path =
      checkNotNull(RUNFILES.getRuntimePath(Paths.get("wfa_measurement_system").resolve(path))) {
        "Runfile missing: $path"
      }
  }
}
