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

import com.google.crypto.tink.KmsClient
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.TypeRegistry
import com.google.type.interval
import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusException
import java.io.File
import java.nio.file.Path
import java.nio.file.Paths
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import org.measurement.integration.k8s.testing.EdpaReportingIntegrationTestConfig
import org.measurement.integration.k8s.testing.ImpressionTestDataConfig
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Video
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.testEvent
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.withDefaultDeadline
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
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
import org.wfanet.measurement.integration.testing.ImpressionValidationCases.Verdict
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.EntityKeyedLabeledEventDateShard
import org.wfanet.measurement.loadtest.dataprovider.EntityKeysWithLabeledEvents
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.loadtest.edpaggregator.testing.ImpressionsWriter
import org.wfanet.measurement.loadtest.edpaggregator.testing.OutputLogMode
import org.wfanet.measurement.storage.SelectedStorageClient

/**
 * The deployed services and storage that the impression validation cloud test and the job that
 * seeds its fixtures share.
 *
 * Fixtures live under [fixtureRoot], keyed by a digest of the campaign and its interval, with a
 * manifest naming the fixture of each verdict.
 */
class ImpressionValidationEnvironment : AutoCloseable {
  val dataProvider: String = environment("IMPRESSION_VALIDATION_DATA_PROVIDER")
  private val modelLineId = checkNotNull(ModelLineKey.fromName(CONFIG.modelLine)).modelLineId
  private val channels = mutableListOf<ManagedChannel>()
  private val metadataChannel: ManagedChannel by lazy {
    channel(environment("EDPA_PUBLIC_API_TARGET"), "data_availability_tls", "edp_aggregator_root")
  }
  private val metadata: ImpressionMetadataServiceCoroutineStub by lazy {
    ImpressionMetadataServiceCoroutineStub(metadataChannel)
  }
  private val leases: DataAvailabilitySyncLeaseServiceCoroutineStub by lazy {
    DataAvailabilitySyncLeaseServiceCoroutineStub(
      metadataChannel.withDefaultDeadline(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
    )
  }
  val eventGroups: EventGroupsCoroutineStub by lazy {
    EventGroupsCoroutineStub(
      channel(CONFIG.kingdomPublicApiTarget, "edpa_meta_tls", "kingdom_root")
    )
  }

  fun fixtureRoot(campaign: ImpressionValidationCampaign): String =
    "$FIXTURE_NAME/${campaign.digest}/$modelLineId"

  /**
   * Prefix of the fixture of [verdict] with [count] impressions.
   *
   * It is keyed by a digest of the campaign, [verdict] and [count], so a changed count writes a new
   * fixture rather than reusing a stale one, without putting the count in a logged path.
   */
  fun fixturePrefix(campaign: ImpressionValidationCampaign, verdict: Verdict, count: Long): String =
    "${fixtureRoot(campaign)}/${verdict.slug}-${campaign.digestWith("video/$verdict/$count")}"

  private fun manifestKey(campaign: ImpressionValidationCampaign): String =
    "${fixtureRoot(campaign)}/manifest.properties"

  private fun storageClient(key: String) =
    SelectedStorageClient(
      blobUri = SelectedStorageClient.parseBlobUri("gs://${CONFIG.storageBucket}/$key"),
      rootDirectory = null,
      projectId = System.getenv("GOOGLE_CLOUD_PROJECT")?.takeIf { it.isNotEmpty() },
    )

  /** Returns the manifest of the campaign's fixtures, or null if none was seeded. */
  suspend fun readManifest(campaign: ImpressionValidationCampaign): ImpressionValidationManifest? {
    val key = manifestKey(campaign)
    val blob = storageClient(key).getBlob(key) ?: return null
    return ImpressionValidationManifest.parse(blob.read().flatten())
  }

  suspend fun writeManifest(
    campaign: ImpressionValidationCampaign,
    manifest: ImpressionValidationManifest,
  ) {
    val key = manifestKey(campaign)
    storageClient(key).writeBlob(key, manifest.toByteString())
  }

  /** Returns the data provider's EventGroups of the MeasurementConsumer with [entityTypes]. */
  suspend fun listEventGroups(entityTypes: Set<String>): List<EventGroup> {
    val groups = mutableListOf<EventGroup>()
    var pageToken = ""
    do {
      val page = retryKingdom {
        eventGroups
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .listEventGroups(
            listEventGroupsRequest {
              parent = dataProvider
              pageSize = 50
              this.pageToken = pageToken
              filter =
                ListEventGroupsRequestKt.filter {
                  measurementConsumerIn += CONFIG.measurementConsumer
                  entityTypeIn += entityTypes
                }
            }
          )
      }
      groups += page.eventGroupsList
      pageToken = page.nextPageToken
      if (pageToken.isNotEmpty()) delay(KINGDOM_PAGE_INTERVAL)
    } while (pageToken.isNotEmpty())
    return groups
  }

  /** Returns the blob URIs of the metadata registered under [prefix], including deleted ones. */
  suspend fun metadataBlobUris(prefix: String): Set<String> =
    listMetadata("gs://${CONFIG.storageBucket}/$prefix/").map { it.blobUri }.toSet()

  /**
   * Makes the metadata with [keep] blob URIs the only active metadata under [fixtureRoot].
   *
   * This also deactivates fixtures left from an earlier count, such as before a band changed.
   */
  suspend fun activateOnly(fixtureRoot: String, keep: Set<String>) {
    val rows = listMetadata("gs://${CONFIG.storageBucket}/$fixtureRoot/")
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
      leaseRunner().run(dataProvider) { lease ->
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
    val active =
      listMetadata("gs://${CONFIG.storageBucket}/$fixtureRoot/")
        .filter { it.state == ImpressionMetadata.State.ACTIVE }
        .map { it.blobUri }
        .toSet()
    check(active == keep) { "Only the expected fixture metadata should be active" }
  }

  /**
   * Writes the impressions of the fixture of [verdict] with [count] impressions, if not already
   * written, and registers its metadata.
   *
   * New metadata starts active; the caller deactivates it.
   *
   * @return the fixture's prefix
   */
  suspend fun ensureFixture(
    campaign: ImpressionValidationCampaign,
    verdict: Verdict,
    count: Long,
    kmsClient: KmsClient,
    kekUri: String,
  ): String = Fixture(campaign, verdict, count).also { it.ensureWritten(kmsClient, kekUri) }.prefix

  private fun leaseRunner() =
    DataAvailabilitySyncLeaseRunner(
      GrpcDataAvailabilitySyncLeaseClient(leases),
      renewalDelay = { delay(it) },
    )

  private suspend fun listMetadata(blobUriPrefix: String): List<ImpressionMetadata> {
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

  fun channel(target: String, cert: String, root: String): ManagedChannel {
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

  override fun close() {
    channels.forEach { it.shutdown() }
    for (channel in channels) {
      if (!channel.awaitTermination(CHANNEL_SHUTDOWN_SECONDS, TimeUnit.SECONDS)) {
        channel.shutdownNow()
      }
    }
  }

  /**
   * Encrypted impressions of the campaign, one file per UTC day of its interval, totalling [count],
   * under [fixturePrefix].
   */
  private inner class Fixture(
    private val campaign: ImpressionValidationCampaign,
    private val verdict: Verdict,
    private val count: Long,
  ) {
    val prefix = fixturePrefix(campaign, verdict, count)
    private val times: Map<LocalDate, List<Instant>> = impressionTimes(campaign.interval, count)
    private val dates: List<LocalDate> = times.keys.toList()
    /** Index of each date's first impression, which picks its VIDs. */
    private val firstIndexByDate: Map<LocalDate, Long> = run {
      var next = 0L
      times.mapValues { (_, dayTimes) -> next.also { next += dayTimes.size } }
    }

    suspend fun ensureWritten(kmsClient: KmsClient, kekUri: String) {
      // TODO(#5408): Make force refresh rewrite the complete owned fixture and verify both GCS
      // blobs before reusing registered metadata.
      val registered = metadataBlobUris(prefix)
      val missing = dates.filter { metadataBlobUri(it) !in registered }
      if (missing.isEmpty()) return
      logger.info("Writing ${missing.size} day files of the $verdict fixture")
      ImpressionsWriter(
          eventGroupReferenceId = "",
          eventGroupPath = "",
          kekUri = kekUri,
          kmsClient = kmsClient,
          impressionsBucket = CONFIG.storageBucket,
          impressionsMetadataBucket = CONFIG.storageBucket,
          schema = "gs://",
          outputKey = OUTPUT_KEY,
          includeEventGroupReferenceIdInImpressions = false,
          outputLogMode = OutputLogMode.REDACTED,
        )
        .writeLabeledImpressionData(
          missing.asSequence().map { date ->
            EntityKeyedLabeledEventDateShard(
              date,
              sequenceOf(
                EntityKeysWithLabeledEvents(
                  listOf(EntityKey(ImpressionValidationCampaign.ENTITY_TYPE, campaign.entityId)),
                  eventsOn(date),
                )
              ),
            )
          },
          CONFIG.modelLine,
          flatOutputBasePath = prefix,
        )
      // Register as new metadata so Results Fulfiller can find it.
      val leaseRunner = leaseRunner()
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
                          entityType = ImpressionValidationCampaign.ENTITY_TYPE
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

    private fun eventsOn(date: LocalDate): Sequence<LabeledEvent<TestEvent>> {
      val firstIndex = firstIndexByDate.getValue(date)
      return times.getValue(date).asSequence().mapIndexed { offset, time ->
        LabeledEvent(time, vidFor(firstIndex + offset), EVENT)
      }
    }
  }

  companion object {
    private val logger = Logger.getLogger(ImpressionValidationEnvironment::class.java.name)
    private val RUNFILES = Runfiles.preload().withSourceRepository("")
    private val SECRET_FILES = Paths.get("src/main/k8s/testing/secretfiles")
    val CONFIG: EdpaReportingIntegrationTestConfig by lazy {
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
    const val FIXTURE_NAME = "impression-validation"
    private const val OUTPUT_KEY = "campaign"
    private const val METADATA_BATCH_SIZE = 100
    const val RPC_DEADLINE_SECONDS = 20L
    /**
     * Deadline for listing a measurement consumer's Measurements and Requisitions, which dev's
     * Kingdom can serve slowly.
     */
    const val LIST_DEADLINE_SECONDS = 60L
    private val READ_RETRYABLE_CODES =
      setOf(Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED, Status.Code.DEADLINE_EXCEEDED)
    private val KINGDOM_PAGE_INTERVAL = 1.seconds

    /** Population VID ranges, cycled through so every impression has a valid VID. */
    private val HIGH_OVERLAP_CONFIG: ImpressionTestDataConfig by lazy {
      parseTextProto(
        ImpressionTestDataConfigs.resolveSpecPath(HighOverlapDataset.CONFIG_RESOURCE_PATH),
        ImpressionTestDataConfig.getDefaultInstance(),
      )
    }

    /** Entity types of the high overlap EventGroups, one of which the seeding job copies. */
    val HIGH_OVERLAP_ENTITY_TYPES: Set<String> by lazy {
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

    private const val CHANNEL_SHUTDOWN_SECONDS = 5L

    /**
     * Returns the impression validation params of [dataProvider] in the requisition fetcher config
     * named by `REQUISITION_FETCHER_CONFIG_FILE`.
     */
    fun impressionValidationParams(dataProvider: String): ImpressionValidationParams {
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
      return params.impressionValidation
    }

    fun environment(name: String): String =
      checkNotNull(System.getenv(name)?.takeIf { it.isNotEmpty() }) { "$name must be set" }

    fun runtimePath(path: Path): Path =
      checkNotNull(RUNFILES.getRuntimePath(Paths.get("wfa_measurement_system").resolve(path))) {
        "Runfile missing: $path"
      }

    /**
     * Retries [call] on transient Kingdom errors. A [readOnly] call is also retried after its
     * deadline expires, which would risk a duplicate write for other calls.
     */
    suspend fun <T> retryKingdom(readOnly: Boolean = false, call: suspend () -> T): T {
      val retryable =
        if (readOnly) READ_RETRYABLE_CODES
        else setOf(Status.Code.UNAVAILABLE, Status.Code.RESOURCE_EXHAUSTED)
      for (attempt in 0 until 5) {
        try {
          return call()
        } catch (e: StatusException) {
          if (attempt == 4 || e.status.code !in retryable) {
            throw e
          }
          delay((attempt + 1).seconds)
        }
      }
      error("Unreachable")
    }
  }
}
