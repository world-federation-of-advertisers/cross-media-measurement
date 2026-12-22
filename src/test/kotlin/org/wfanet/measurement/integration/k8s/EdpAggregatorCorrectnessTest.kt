/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

import com.google.api.client.http.javanet.NetHttpTransport
import com.google.auth.oauth2.GoogleCredentials
import com.google.cloud.spanner.DatabaseClient
import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.SpannerOptions
import com.google.cloud.storage.Storage.BlobListOption
import com.google.cloud.storage.StorageOptions
import com.google.common.hash.Hashing
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.TypeRegistry
import com.google.protobuf.timestamp
import com.google.type.interval
import io.grpc.ManagedChannel
import java.net.URI
import java.nio.file.Paths
import java.security.MessageDigest
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.HexFormat
import java.util.UUID
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.ClassRule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.Description
import org.junit.runners.model.Statement
import org.measurement.integration.k8s.testing.EdpaCorrectnessTestConfig
import org.measurement.integration.k8s.testing.ImpressionTestDataConfig
import org.measurement.integration.k8s.testing.copy
import org.wfanet.measurement.api.v2alpha.CertificatesGrpcKt
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt
import org.wfanet.measurement.api.v2alpha.EventGroup as CmmsEventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumersGrpcKt
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.event_group_metadata.testing.SyntheticEventGroupSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.Common
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.withDefaultDeadline
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.throttler.MaximumRateThrottler
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadValidation
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup.MediaType
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.MetadataKt.AdMetadataKt.campaignMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.MetadataKt.adMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.entityKey
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.metadata as eventGroupMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.eventGroup
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt.filter as metadataFilter
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.integration.common.EventGroupConfig
import org.wfanet.measurement.integration.common.ImpressionTestDataConfigs
import org.wfanet.measurement.integration.testing.ImpressionMetadataAwaiter
import org.wfanet.measurement.integration.testing.RequisitionFetcherClient
import org.wfanet.measurement.internal.edpaggregator.LabeledUploadValidation
import org.wfanet.measurement.loadtest.dataprovider.EntityKey
import org.wfanet.measurement.loadtest.dataprovider.LabeledEvent
import org.wfanet.measurement.loadtest.measurementconsumer.EdpAggregatorMeasurementConsumerSimulator
import org.wfanet.measurement.loadtest.measurementconsumer.MeasurementConsumerData
import org.wfanet.measurement.loadtest.measurementconsumer.MeasurementConsumerSimulator
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportKey
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient

class EdpAggregatorCorrectnessTest : AbstractEdpAggregatorCorrectnessTest(measurementSystem) {

  override val EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS: (CmmsEventGroup) -> Boolean = {
    it.eventGroupReferenceId == EDP7_DIRECT_EVENT_GROUP_REF_ID
  }

  override val EVENT_GROUP_FILTERING_LAMBDA_CROSS_PUB: (CmmsEventGroup) -> Boolean = {
    it.eventGroupReferenceId in setOf(EDP7_DIRECT_EVENT_GROUP_REF_ID, EDPA_META_EVENT_GROUP_REF_ID)
  }

  @Test
  fun `data availability sync publishes EventGroup activity`() = runBlocking {
    val modelLine = checkNotNull(provisionModelResources.nonMemoizedModelLine)
    val modelLineId = checkNotNull(ModelLineKey.fromName(modelLine)).modelLineId
    val doneBlobKey = "$EDP7_IMPRESSION_PATH/model-line/$modelLineId/$ACTIVITY_START_DATE/done"
    val storageClient = StorageOptions.getDefaultInstance().service

    withTimeout(DATA_AVAILABILITY_PUBLICATION_TIMEOUT) {
      while (true) {
        val metadata = storageClient.get(TEST_CONFIG.storageBucket, doneBlobKey)?.metadata.orEmpty()
        val syncId = metadata[DATA_AVAILABILITY_SYNC_ID_METADATA_KEY]
        if (
          syncId != null && metadata[DATA_AVAILABILITY_PUBLISHED_SYNC_ID_METADATA_KEY] == syncId
        ) {
          break
        }
        delay(EVENT_GROUP_ACTIVITY_POLLING_INTERVAL)
      }
    }

    val eventGroup =
      withTimeout(EVENT_GROUP_ACTIVITY_TIMEOUT) {
        var eventGroupWithActivity: CmmsEventGroup?
        do {
          eventGroupWithActivity = findEventGroupWithActivity()
          if (eventGroupWithActivity == null) {
            delay(EVENT_GROUP_ACTIVITY_POLLING_INTERVAL)
          }
        } while (eventGroupWithActivity == null)
        eventGroupWithActivity
      }

    assertThat(eventGroup.aggregatedActivitiesList).isNotEmpty()
  }

  private suspend fun findEventGroupWithActivity(): CmmsEventGroup? {
    var pageToken = ""
    do {
      val response =
        measurementSystem.publicEventGroupsStub
          .withAuthenticationKey(measurementSystem.apiAuthenticationKey)
          .listEventGroups(
            listEventGroupsRequest {
              parent = measurementSystem.measurementConsumerName
              pageSize = 500
              this.pageToken = pageToken
              view = CmmsEventGroup.View.WITH_ACTIVITY_SUMMARY
              filter =
                ListEventGroupsRequestKt.filter {
                  dataProviderIn += measurementSystem.dataProviderNames.first()
                  entityTypeIn += "creative-id"
                }
            }
          )
      val eventGroup =
        response.eventGroupsList.firstOrNull {
          it.eventGroupReferenceId == ACTIVITY_EVENT_GROUP_REF_ID &&
            it.aggregatedActivitiesCount > 0
        }
      if (eventGroup != null) {
        return eventGroup
      }
      pageToken = response.nextPageToken
    } while (pageToken.isNotEmpty())
    return null
  }

  private class UploadEventGroup : TestRule {

    private val bucket = TEST_CONFIG.storageBucket
    private val googleProjectId: String =
      System.getenv("GOOGLE_CLOUD_PROJECT") ?: error("GOOGLE_CLOUD_PROJECT must be set")
    private val storageClient = StorageOptions.getDefaultInstance().service

    /** Per-EDP storage config. Multiple event groups for the same EDP share one blob. */
    private data class EdpStorage(
      val objectMapKey: String,
      val objectKey: String,
      val blobUri: String,
      val eventGroupReferenceIds: Set<String>,
    )

    private val edpStorageList: List<EdpStorage> =
      listOf(
        EdpStorage(
          objectMapKey = "edp7/event-groups-map/edp7-event-group.binpb",
          objectKey = "edp7/event-groups/edp7-event-group.binpb",
          blobUri = "gs://$bucket/edp7/event-groups/edp7-event-group.binpb",
          eventGroupReferenceIds =
            setOf(
              EDP7_DIRECT_EVENT_GROUP_REF_ID,
              CREATIVE_ID_EVENT_GROUP_REF_ID,
              ACTIVITY_EVENT_GROUP_REF_ID,
            ) + MULTI_CREATIVE_REF_IDS,
        ),
        EdpStorage(
          objectMapKey = "edpa_meta/event-groups-map/edpa_meta-event-group.binpb",
          objectKey = "edpa_meta/event-groups/edpa_meta-event-group.binpb",
          blobUri = "gs://$bucket/edpa_meta/event-groups/edpa_meta-event-group.binpb",
          eventGroupReferenceIds = setOf(EDPA_META_EVENT_GROUP_REF_ID),
        ),
      )

    override fun apply(base: Statement, description: Description): Statement {
      return object : Statement() {
        override fun evaluate() {
          runBlocking {
            deleteExistingEventGroupsMaps()
            val allEventGroups = createEventGroups()

            for (edpStorage in edpStorageList) {
              val groups =
                allEventGroups.filter {
                  it.eventGroupReferenceId in edpStorage.eventGroupReferenceIds
                }
              uploadEventGroups(edpStorage, groups)
              waitForEventGroupSyncToComplete(edpStorage)
              logger.info("Event Group Sync completed for ${edpStorage.eventGroupReferenceIds}.")
            }

            logger.info("Event Group Sync completed.")
          }
          base.evaluate()
        }
      }
    }

    private suspend fun waitForEventGroupSyncToComplete(storage: EdpStorage) {
      withTimeout(EVENT_GROUP_SYNC_TIMEOUT) {
        while (!isEventGroupSyncDone(storage)) {
          logger.info("Waiting on Event Group Sync to complete...")
          delay(EVENT_GROUP_SYNC_POLLING_INTERVAL)
        }
      }
    }

    private fun isEventGroupSyncDone(storage: EdpStorage): Boolean {
      return storageClient.get(bucket, storage.objectMapKey) != null
    }

    private fun deleteExistingEventGroupsMaps() {
      edpStorageList.forEach { storage -> storageClient.delete(bucket, storage.objectMapKey) }
    }

    private suspend fun uploadEventGroups(storage: EdpStorage, eventGroups: List<EventGroup>) {
      val eventGroupsBlobUri = SelectedStorageClient.parseBlobUri(storage.blobUri)
      MesosRecordIoStorageClient(
          SelectedStorageClient(
            blobUri = eventGroupsBlobUri,
            rootDirectory = null,
            projectId = googleProjectId,
          )
        )
        .writeBlob(storage.objectKey, eventGroups.asFlow().map { it.toByteString() })
    }

    private fun createEventGroups(): List<EventGroup> {
      return syntheticEventGroupMap.flatMap { (eventGroupReferenceId, config) ->
        when (config) {
          is EventGroupConfig.LegacySpec ->
            buildEventGroupsFromSpec(
              eventGroupReferenceId = eventGroupReferenceId,
              spec = config.spec,
              dataEntityKey = null,
              entityMetadata = null,
            )
          is EventGroupConfig.MultiEntityKey ->
            config.entityKeySpecs.flatMap { entityKeySpec ->
              entityKeySpec.entityKeys.flatMap { entityKey ->
                buildEventGroupsFromSpec(
                  eventGroupReferenceId = "${entityKey.entityType}-${entityKey.entityId}",
                  spec = entityKeySpec.spec,
                  dataEntityKey = entityKey,
                  entityMetadata = entityKeySpec.entityMetadata,
                )
              }
            }
        }
      }
    }

    private fun buildEventGroupsFromSpec(
      eventGroupReferenceId: String,
      spec: SyntheticEventGroupSpec,
      dataEntityKey: EntityKey?,
      entityMetadata: com.google.protobuf.Struct?,
    ): List<EventGroup> {
      return spec.dateSpecsList.map { dateSpec ->
        val dateRange = dateSpec.dateRange
        val startTime =
          LocalDate.of(dateRange.start.year, dateRange.start.month, dateRange.start.day)
            .atStartOfDay(ZONE_ID)
            .toInstant()
        val endTime =
          dateRange.endExclusive
            .toLocalDate()
            .minusDays(1)
            .atTime(23, 59, 59)
            .atZone(ZONE_ID)
            .toInstant()
        eventGroup {
          this.eventGroupReferenceId = eventGroupReferenceId
          measurementConsumer = TEST_CONFIG.measurementConsumer
          dataAvailabilityInterval = interval {
            this.startTime = timestamp { seconds = startTime.epochSecond }
            this.endTime = timestamp { seconds = endTime.epochSecond }
          }
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "some-brand"
                campaign = "some-campaign"
              }
            }
            if (entityMetadata != null) {
              this.entityMetadata = entityMetadata
            }
          }
          if (dataEntityKey != null) {
            this.entityKey = entityKey {
              entityType = dataEntityKey.entityType
              entityId = dataEntityKey.entityId
            }
          }
          mediaTypes += MediaType.valueOf("VIDEO")
        }
      }
    }

    companion object {
      // 300s to absorb event-group-sync Cloud Function cold starts: a JVM gen2 CF cold start
      // after
      // a fresh deploy routinely lands in the 45-90s range, and this waits for the output
      // blob
      // (cold
      // start + processing + write-back), so 120s left too little headroom.
      private const val EVENT_GROUP_SYNC_TIMEOUT = 300_000L
      private const val EVENT_GROUP_SYNC_POLLING_INTERVAL = 3000L
    }
  }

  private class CreateDoneBlobs : TestRule {

    private val bucket = TEST_CONFIG.storageBucket
    private val googleProjectId: String =
      System.getenv("GOOGLE_CLOUD_PROJECT") ?: error("GOOGLE_CLOUD_PROJECT must be set")

    override fun apply(base: Statement, description: Description): Statement {
      return object : Statement() {
        override fun evaluate() {
          runBlocking {
            logger.info(
              "Creating DONE blobs to trigger the DataAvailabilitySync if not exists already..."
            )
            createDoneBlobs()

            logger.info("Labeled fixture synchronization completed.")
          }
          base.evaluate()
        }
      }
    }

    private suspend fun createDoneBlobs() {
      // The pipeline (and WriteReusedLabeledImpressionsRule) write under
      // `<edp_impression_path>/model-line/<modelLineId>/<date>/`, so the `done` markers that
      // trigger the DataAvailabilitySync must sit in that same per-model-line folder. Use the
      // non-memoized model line the pre-labeled data is stamped with (the line the
      // measurements
      // use).
      val modelLine = provisionModelResources.nonMemoizedModelLine ?: TEST_CONFIG.modelLine
      val modelLineId =
        requireNotNull(ModelLineKey.fromName(modelLine)) {
            "non-memoized model line must be a full ModelLine resource name: $modelLine"
          }
          .modelLineId
      val paths = buildPaths(modelLineId)
      val expectedBlobs = writeReusedLabeledImpressions.expectedBlobGenerations
      ImpressionMetadataAwaiter.requireCompleteFixtureCoverage(expectedBlobs, paths)
      val exerciseGate = System.getenv("TEST_LABELED_UPLOAD_VALIDATION") == "true"
      val spanner =
        if (exerciseGate) SpannerOptions.newBuilder().setProjectId(googleProjectId).build().service
        else null
      spanner.use {
        val workItems =
          spanner?.getDatabaseClient(
            DatabaseId.of(
              googleProjectId,
              checkNotNull(System.getenv("SPANNER_INSTANCE")),
              "secure-computation",
            )
          )
        val pilotPaths =
          paths.filter {
            SelectedStorageClient.parseBlobUri(it).key.startsWith("$EDP7_IMPRESSION_PATH/")
          }
        val rejected = workItems?.let { verifyRejectedUpload(pilotPaths.first(), it) }
        val doneBlobGenerations = mutableMapOf<String, Long>()
        paths.forEach { path ->
          val doneBlobUri = SelectedStorageClient.parseBlobUri(path)
          val selectedStorageClient =
            SelectedStorageClient(
              blobUri = doneBlobUri,
              rootDirectory = null,
              projectId = googleProjectId,
            )
          logger.info("Reading DONE blob...")
          val blob = selectedStorageClient.getBlob(doneBlobUri.key)

          if (blob != null) {
            blob.delete()
          }

          logger.info("Creating a new DONE blob at path: $path...")
          val written = selectedStorageClient.writeBlob(doneBlobUri.key, emptyFlow())
          doneBlobGenerations[path] =
            (written as ConditionalOperationStorageClient.Blob).freshnessToken.toLong()
        }
        awaitFixtureAvailability(
          modelLine,
          doneBlobGenerations,
          writeReusedLabeledImpressions.expectedBlobGenerations,
        )
        if (workItems != null) {
          for (uri in pilotPaths) {
            val generation = doneBlobGenerations.getValue(uri)
            val proof = awaitVerdict(uri, generation)
            check(proof.outcome == LabeledUploadValidation.Outcome.PASSED)
            verifySyncWorkItem(workItems, uri, generation, expected = true)
          }
          verifySyncWorkItem(
            workItems,
            pilotPaths.first(),
            checkNotNull(rejected),
            expected = false,
          )
        }
      }
    }

    private fun providerForMarker(markerUri: String): String {
      val pipeline = System.getenv("PIPELINED_DATA_PROVIDER") ?: EDPA_DATA_PROVIDERS.first()
      val path = SelectedStorageClient.parseBlobUri(markerUri).key
      return if (path.startsWith("$EDP7_IMPRESSION_PATH/")) pipeline
      else EDPA_DATA_PROVIDERS.single { it != pipeline }
    }

    private suspend fun awaitVerdict(markerUri: String, generation: Long): LabeledUploadValidation {
      val configBucket =
        checkNotNull(System.getenv("EDPA_CONFIG_STORAGE_BUCKET")).removePrefix("gs://")
      val prefix =
        ExternalLabeledUploadValidation.resultPrefix(
          providerForMarker(markerUri),
          "labeled-upload-validation",
          markerUri,
          generation,
        )
      val storage = StorageOptions.getDefaultInstance().service
      return withTimeout(DATA_AVAILABILITY_PUBLICATION_TIMEOUT) {
        var result: ByteArray?
        do {
          result =
            kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
              // This profile finalizes new markers with one stable model release.
              val verdicts = storage.list(configBucket, BlobListOption.prefix(prefix)).iterateAll()
              val files = verdicts.iterator()
              if (!files.hasNext()) {
                null
              } else {
                val file = files.next()
                check(!files.hasNext()) { "Cloud fixture requires one stable model revision" }
                file.getContent()
              }
            }
          if (result == null) delay(5.seconds)
        } while (result == null)
        LabeledUploadValidation.parseFrom(result).also {
          check(it.markerUri == markerUri && it.markerGeneration == generation)
        }
      }
    }

    private suspend fun verifySyncWorkItem(
      db: DatabaseClient,
      markerUri: String,
      generation: Long,
      expected: Boolean,
    ) {
      val pathHash = VidLabelingTraceAttributes.gcsObjectPathHash(markerUri)
      val guardedId =
        "das-" +
          UUID.nameUUIDFromBytes("dataAvailabilitySyncWorkItem:$pathHash:$generation".toByteArray())
      fun watcherId(route: String): String {
        val identity = "$route\u0000$markerUri\u0000$generation"
        return "dw-" +
          HexFormat.of()
            .formatHex(MessageDigest.getInstance("SHA-256").digest(identity.toByteArray()))
            .take(60)
      }
      val oldRouteItem = watcherId("data-availability")
      val validatorItem = watcherId("labeled-upload-validation")
      fun queueId(queue: String): Long =
        Hashing.farmHashFingerprint64().hashString(queue, Charsets.UTF_8).asLong()

      kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
        db.readOnlyTransaction().use { txn ->
          fun lookupQueue(id: String): Long? {
            val item =
              txn.readRowUsingIndex(
                "WorkItems",
                "WorkItemsByResourceId",
                Key.of(id),
                listOf("WorkItemId"),
              ) ?: return null
            return txn
              .readRow("WorkItems", Key.of(item.getLong("WorkItemId")), listOf("QueueId"))
              ?.getLong("QueueId")
          }
          check(lookupQueue(oldRouteItem) == null) {
            "The legacy watcher route enqueued a sync WorkItem"
          }
          check(lookupQueue(validatorItem) == queueId("labeled-impression-validation-queue")) {
            "The current watcher route did not enqueue validation"
          }
          // The unique resource ID index and the absence of the legacy ID establish one sync
          // WorkItem for this marker generation through the supported enqueue paths.
          val syncQueue = lookupQueue(guardedId)
          if (expected) {
            check(syncQueue == queueId("data-availability-sync-queue")) {
              "A passing upload did not create its sync WorkItem"
            }
          } else {
            check(syncQueue == null) { "A rejected upload created a sync WorkItem" }
          }
        }
      }
    }

    private suspend fun verifyRejectedUpload(markerUri: String, workItems: DatabaseClient): Long {
      val uri = SelectedStorageClient.parseBlobUri(markerUri)
      val storage =
        SelectedStorageClient(blobUri = uri, rootDirectory = null, projectId = googleProjectId)
      try {
        val (invalidKey, invalidGeneration) =
          writeReusedLabeledImpressions.rewriteLastEdp7Shard(markerUri, corruptAge = true)
        val marker =
          storage.writeBlob(uri.key, emptyFlow()) as ConditionalOperationStorageClient.Blob
        val generation = marker.freshnessToken.toLong()
        val outcome = awaitVerdict(markerUri, generation)
        check(outcome.outcome == LabeledUploadValidation.Outcome.REJECTED)
        check(outcome.rejectionReason == "population_attribute_mismatch")
        check(outcome.rejectionField == "common.age_group")
        check(outcome.rejectedObjectKey == invalidKey)
        check(outcome.rejectedObjectGeneration == invalidGeneration)
        verifySyncWorkItem(workItems, markerUri, generation, expected = false)
        val markerMetadata =
          StorageOptions.getDefaultInstance().service.get(uri.bucket, uri.key)?.metadata.orEmpty()
        check(DATA_AVAILABILITY_SYNC_ID_METADATA_KEY !in markerMetadata) {
          "The rejected marker entered availability synchronization"
        }
        val channel = AwaitVidLabelingRule.buildEdpaChannel()
        try {
          val response =
            ImpressionMetadataServiceCoroutineStub(channel)
              .listImpressionMetadata(
                listImpressionMetadataRequest {
                  parent = providerForMarker(markerUri)
                  filter = metadataFilter {
                    blobUriPrefix = markerUri.substringBeforeLast('/') + "/"
                  }
                }
              )
          check(response.impressionMetadataList.none { it.outputDoneBlobGeneration == generation })
        } finally {
          channel.shutdown()
        }
        return generation
      } finally {
        writeReusedLabeledImpressions.rewriteLastEdp7Shard(markerUri, corruptAge = false)
      }
    }

    private suspend fun awaitFixtureAvailability(
      modelLine: String,
      doneBlobs: Map<String, Long>,
      expectedBlobs: Map<String, Long>,
    ) {
      val pipelinedDataProvider =
        System.getenv("PIPELINED_DATA_PROVIDER") ?: EDPA_DATA_PROVIDERS.first()
      val parentsByPath =
        mapOf(
          EDP7_IMPRESSION_PATH to pipelinedDataProvider,
          EDPA_META_IMPRESSION_PATH to EDPA_DATA_PROVIDERS.single { it != pipelinedDataProvider },
        )
      val expectedByParent =
        expectedBlobs.entries
          .filter { it.key.substringAfterLast('/').startsWith("metadata") }
          .groupBy { (uri, _) ->
            val key = SelectedStorageClient.parseBlobUri(uri).key
            parentsByPath.getValue(key.substringBefore("/model-line/"))
          }
          .mapValues { (_, blobs) ->
            blobs.map { (uri, generation) ->
              val prefix = uri.substringBeforeLast('/')
              val suffix =
                uri.substringAfterLast('/').removePrefix("metadata").removeSuffix(".binpb")
              impressionMetadata {
                blobUri = uri
                this.modelLine = modelLine
                metadataBlobGeneration = generation
                impressionsBlobGeneration = expectedBlobs.getValue("$prefix/impressions$suffix")
                outputDoneBlobGeneration = doneBlobs.getValue("$prefix/done")
              }
            }
          }
      val channel = AwaitVidLabelingRule.buildEdpaChannel()
      try {
        ImpressionMetadataAwaiter(
            ImpressionMetadataServiceCoroutineStub(channel),
            pollInterval = 5.seconds,
            timeout = DATA_AVAILABILITY_PUBLICATION_TIMEOUT,
            rpcTimeout = 30.seconds,
          )
          .awaitCompletion(expectedByParent)
      } finally {
        channel.shutdown()
      }
    }

    companion object {
      private val bucket = TEST_CONFIG.storageBucket
      private val DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd")
      private val START_DATE: LocalDate = LocalDate.parse("2021-03-15", DATE_FORMATTER)
      private val END_DATE: LocalDate = LocalDate.parse("2021-03-21", DATE_FORMATTER)

      // Single-sourced from [Edp7PipelinedDates]. For these dates the deployed VidLabeler
      // drops
      // edp7's own `done` marker, so the test must NOT. All earlier dates use pre-labeled
      // impressions staged under edp/edp7/model-line/<id>/<date>/ (like the direct EDP), so
      // the
      // test
      // drops an edp7 `done` for them too.
      private val EDP7_PIPELINED_DATES: Set<LocalDate> = Edp7PipelinedDates.DATES

      // External fixture paths match GenerateSyntheticData, DataAvailabilitySync's external
      // configuration, and DataWatcher. The deployed VidLabeler uses its separate internal
      // path.
      private const val EDP7_IMPRESSION_PATH = "edp/edp7"
      private const val EDPA_META_IMPRESSION_PATH = "edp/edpa_meta"

      fun buildPaths(modelLineId: String): List<String> {
        return generateSequence(START_DATE) { it.plusDays(1) }
          .takeWhile { !it.isAfter(END_DATE) }
          .flatMap { date ->
            val ds = date.format(DATE_FORMATTER)
            buildList {
              // Direct EDP: test-dropped for every date.
              add("gs://$bucket/$EDPA_META_IMPRESSION_PATH/model-line/$modelLineId/$ds/done")
              // Pipelined EDP: only the pre-labeled (non-pipelined) dates get a
              // test-dropped
              // `done`;
              // the pipeline drops its own for EDP7_PIPELINED_DATES.
              if (date !in EDP7_PIPELINED_DATES) {
                add("gs://$bucket/$EDP7_IMPRESSION_PATH/model-line/$modelLineId/$ds/done")
              }
            }
          }
          .toList()
      }
    }
  }

  private class RunningMeasurementSystem : MeasurementSystem, TestRule {
    override val runId: String by lazy { UUID.randomUUID().toString() }

    private lateinit var _mcSimulator: MeasurementConsumerSimulator

    override val mcSimulator: MeasurementConsumerSimulator
      get() = _mcSimulator

    override val publicEventGroupsStub: EventGroupsGrpcKt.EventGroupsCoroutineStub by lazy {
      EventGroupsGrpcKt.EventGroupsCoroutineStub(publicApiChannel)
    }
    override val measurementConsumerName: String = TEST_CONFIG.measurementConsumer
    override val apiAuthenticationKey: String = TEST_CONFIG.apiAuthenticationKey
    override val dataProviderNames: List<String> = EDPA_DATA_PROVIDERS

    override fun apply(base: Statement, description: Description): Statement {
      return object : Statement() {
        override fun evaluate() {
          try {
            _mcSimulator = createMcSimulator()
            base.evaluate()
          } finally {
            shutDownChannels()
          }
        }
      }
    }

    private val requisitionFetcherClient: RequisitionFetcherClient by lazy {
      RequisitionFetcherClient(
        endpoint = URI.create(TEST_CONFIG.requisitionFetcherEndpoint),
        credentials = GoogleCredentials.getApplicationDefault(),
        transport = NetHttpTransport(),
      )
    }

    private fun createMcSimulator(): MeasurementConsumerSimulator {

      val reportName =
        ReportKey(
            MeasurementConsumerKey.fromName(measurementConsumerData.name)!!.measurementConsumerId,
            "some-report-id",
          )
          .toName()

      return EdpAggregatorMeasurementConsumerSimulator(
        measurementConsumerData,
        OUTPUT_DP_PARAMS,
        DataProvidersGrpcKt.DataProvidersCoroutineStub(publicApiChannel),
        EventGroupsGrpcKt.EventGroupsCoroutineStub(publicApiChannel),
        MeasurementsGrpcKt.MeasurementsCoroutineStub(publicApiChannel),
        MeasurementConsumersGrpcKt.MeasurementConsumersCoroutineStub(publicApiChannel),
        CertificatesGrpcKt.CertificatesCoroutineStub(publicApiChannel),
        ModelLinesCoroutineStub(publicApiChannel),
        MEASUREMENT_CONSUMER_SIGNING_CERTS.trustedCertificates,
        TestEvent.getDefaultInstance(),
        ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN,
        populationSpec,
        resolvedSyntheticEventGroupMap,
        reportName,
        provisionModelResources.nonMemoizedModelLine ?: TEST_CONFIG.modelLine,
        listEventGroupsEntityTypes = listOf("campaign", "creative-id"),
        listEventGroupsDataProviders = EDPA_DATA_PROVIDERS,
        kingdomApiThrottler = MaximumRateThrottler(maxPerSecond = 5.0),
        onMeasurementsCreated = { runBlocking { requisitionFetcherClient.trigger() } },
        // Compute the expected reach/frequency from the VIDs and population attributes the
        // deployed
        // non-memoized model assigns (not the raw synthetic ones), matching the pre-staged
        // and
        // pipelined labeled data.
        eventRelabeler = { impression ->
          nonMemoizedVidLabeler.relabel(
            LabeledEvent(impression.timestamp, impression.vid, impression.message as TestEvent)
          )
        },
      )
    }

    private fun shutDownChannels() {
      for (channel in channels) {
        channel.shutdown()
      }
    }

    companion object {
      private val channels = mutableListOf<ManagedChannel>()

      val publicApiChannel =
        buildMutualTlsChannel(
            TEST_CONFIG.kingdomPublicApiTarget,
            MEASUREMENT_CONSUMER_SIGNING_CERTS,
            TEST_CONFIG.kingdomPublicApiCertHost.ifEmpty { null },
          )
          .also { channels.add(it) }
          .withDefaultDeadline(RPC_DEADLINE_DURATION)

      val measurementConsumerData =
        MeasurementConsumerData(
          TEST_CONFIG.measurementConsumer,
          MC_SIGNING_KEY,
          MC_ENCRYPTION_PRIVATE_KEY,
          TEST_CONFIG.apiAuthenticationKey,
        )
    }
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private val RPC_DEADLINE_DURATION = Duration.ofSeconds(30)
    // Allow a full nine-minute sync request plus completion-marker delivery.
    private val DATA_AVAILABILITY_PUBLICATION_TIMEOUT = 10.minutes
    private val EVENT_GROUP_ACTIVITY_TIMEOUT = 5.minutes
    private val EVENT_GROUP_ACTIVITY_POLLING_INTERVAL = 3.seconds
    private const val ACTIVITY_START_DATE = "2021-03-15"
    private val ACTIVITY_ENTITY_ID = "activity-${UUID.randomUUID()}"
    private val ACTIVITY_EVENT_GROUP_REF_ID = "creative-id-$ACTIVITY_ENTITY_ID"
    private const val EDP7_IMPRESSION_PATH = "edp/edp7"
    private const val DATA_AVAILABILITY_SYNC_ID_METADATA_KEY = "data-availability-sync-id"
    private const val DATA_AVAILABILITY_PUBLISHED_SYNC_ID_METADATA_KEY =
      "data-availability-published-sync-id"
    private val CONFIG_PATH =
      Paths.get("src", "test", "kotlin", "org", "wfanet", "measurement", "integration", "k8s")
    private const val TEST_CONFIG_NAME = "edpa_correctness_test_config.textproto"
    private val TEST_CONFIG: EdpaCorrectnessTestConfig by lazy {
      val configFile = getRuntimePath(CONFIG_PATH.resolve(TEST_CONFIG_NAME)).toFile()
      parseTextProto(configFile, EdpaCorrectnessTestConfig.getDefaultInstance())
    }
    private val EDPA_DATA_PROVIDERS: List<String> =
      checkNotNull(System.getenv("EDPA_DATA_PROVIDERS")) {
          "EDPA_DATA_PROVIDERS environment variable is not set"
        }
        .split(',')
        .filter(String::isNotBlank)

    private val POPULATION_SPEC_TYPE_REGISTRY: TypeRegistry =
      TypeRegistry.newBuilder().add(Common.getDescriptor()).build()

    /**
     * `PopulationSpec` matching the pools of the compiled hash-only model at
     * `NON_MEMOIZED_MODEL_BLOB_URI`. Must stay in sync with the `population_spec_blob_uri` the
     * deployed `VidLabelingConfig` points the same model line at, or the pre-staged days and the
     * expected results will disagree with the pipelined day.
     */
    private const val MODEL_POPULATION_SPEC_RESOURCE_NAME =
      "hashonly_model_population_spec.textproto"

    private val IMPRESSION_TEST_DATA_CONFIG: ImpressionTestDataConfig by lazy {
      val configFile =
        getRuntimePath(CONFIG_PATH.resolve("impression_test_data_config.textproto"))!!.toFile()
      val config = parseTextProto(configFile, ImpressionTestDataConfig.getDefaultInstance())
      // A fresh entity key prevents historical activity from satisfying this run's assertion.
      val template = config.eventGroupsList.first { it.edpName == "edp7" }
      val activityEventGroup =
        template.copy {
          eventGroupReferenceId = ACTIVITY_EVENT_GROUP_REF_ID
          outputKey = ACTIVITY_ENTITY_ID
          entityKeySpecs.clear()
          entityKeySpecs +=
            template.entityKeySpecsList.single().copy { entityId = ACTIVITY_ENTITY_ID }
        }
      config.copy { eventGroups += activityEventGroup }
    }

    val populationSpec: PopulationSpec by lazy {
      parseTextProto(
        ImpressionTestDataConfigs.resolveSpecPath(
          IMPRESSION_TEST_DATA_CONFIG.populationSpecResourcePath
        ),
        PopulationSpec.getDefaultInstance(),
        POPULATION_SPEC_TYPE_REGISTRY,
      )
    }

    /**
     * The `PopulationSpec` describing the VID pools of the deployed non-memoized model, i.e. the
     * blob the pipeline reads as `population_spec_blob_uri`.
     *
     * Distinct from [populationSpec], which describes the *synthetic* VIDs (1..99999) the generator
     * draws declared demographics from. This one describes the VIDs the model *assigns*
     * (10000..10599) and therefore the demographics the labeled output carries. The two cannot be
     * the same file: [populationSpec] buckets VIDs 10000..19999 into a single subpopulation, which
     * would collapse all six model pools into one demo.
     */
    private val modelPopulationSpec: PopulationSpec by lazy {
      parseTextProto(
        ImpressionTestDataConfigs.resolveSpecPath(MODEL_POPULATION_SPEC_RESOURCE_NAME),
        PopulationSpec.getDefaultInstance(),
        POPULATION_SPEC_TYPE_REGISTRY,
      )
    }

    val syntheticEventGroupMap: Map<String, EventGroupConfig> =
      ImpressionTestDataConfigs.toEventGroupMap(IMPRESSION_TEST_DATA_CONFIG)

    val resolvedSyntheticEventGroupMap: Map<String, EventGroupConfig> =
      ImpressionTestDataConfigs.toFlatEventGroupMap(IMPRESSION_TEST_DATA_CONFIG)

    private val ZONE_ID = ZoneId.of("UTC")

    /**
     * edp7's flattened event-group configs (edpa_meta excluded), keyed by the flattened id (legacy
     * groups by event_group_reference_id; entity-key groups split so each entity key spec is its
     * own entry keyed "${entityType}-${entityId}"). Each entry carries its own entity key so the
     * seeder can stamp the pipelined day's raw impressions with the same entity keys the
     * out-of-band days-15-20 data uses.
     */
    private val edp7EventGroupConfigs: Map<String, EventGroupConfig> = run {
      val configs = linkedMapOf<String, EventGroupConfig>()
      for ((id, config) in resolvedSyntheticEventGroupMap) {
        if (id != AbstractEdpAggregatorCorrectnessTest.EDPA_META_EVENT_GROUP_REF_ID) {
          configs[id] = config
        }
      }
      configs
    }

    private val provisionModelResources =
      VidLabelerModelResourcesRule(
        TEST_CONFIG.kingdomPublicApiTarget,
        TEST_CONFIG.kingdomPublicApiCertHost.ifEmpty { null },
      )

    /**
     * The deployed non-memoized (hash-only) labeler, loaded once (lazily, after
     * [provisionModelResources] runs) so the out-of-band pre-staged impressions and the expected
     * results carry the same VID the pipeline assigns on the pipelined day. See
     * [NonMemoizedVidLabeler].
     */
    private val nonMemoizedVidLabeler: NonMemoizedVidLabeler by lazy {
      runBlocking {
        NonMemoizedVidLabeler.create(
          modelBlobUri = provisionModelResources.nonMemoizedModelBlobUri,
          gcsProjectId =
            System.getenv("GOOGLE_CLOUD_PROJECT") ?: error("GOOGLE_CLOUD_PROJECT must be set"),
          labelerInputFieldMapping = provisionModelResources.labelerInputFieldMapping,
          populationSpec = modelPopulationSpec,
        )
      }
    }
    private val uploadEventGroup = UploadEventGroup()
    private val seedRawImpressions = SeedRawImpressionsRule(populationSpec, edp7EventGroupConfigs)
    private val awaitVidLabeling = AwaitVidLabelingRule { seedRawImpressions.doneBlobGenerations }
    // Writes pre-labeled impressions stamped with the non-memoized model line for the dates the
    // pipeline does not produce, so the `done` blobs dropped by createDoneBlobs register them
    // under
    // that line. Each impression is relabeled with the non-memoized labeler so its VID matches
    // what
    // the pipeline assigns on the pipelined day. Must run after provisionModelResources (needs
    // nonMemoizedModelLine) and uploadEventGroup, and before createDoneBlobs.
    private val writeReusedLabeledImpressions =
      WriteReusedLabeledImpressionsRule(
        config = IMPRESSION_TEST_DATA_CONFIG,
        populationSpec = populationSpec,
        bucket = TEST_CONFIG.storageBucket,
        modelLineProvider = { provisionModelResources.nonMemoizedModelLine },
        vidLabelerProvider = { nonMemoizedVidLabeler },
      )
    private val createDoneBlobs = CreateDoneBlobs()
    private val measurementSystem = RunningMeasurementSystem()

    @ClassRule
    @JvmField
    val chainedRule =
      chainRulesSequentially(
        provisionModelResources,
        uploadEventGroup,
        seedRawImpressions,
        awaitVidLabeling,
        writeReusedLabeledImpressions,
        createDoneBlobs,
        measurementSystem,
      )
  }
}
