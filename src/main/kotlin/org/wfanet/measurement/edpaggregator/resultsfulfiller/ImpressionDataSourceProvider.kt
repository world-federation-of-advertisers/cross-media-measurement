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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.protobuf.ByteString
import com.google.protobuf.util.JsonFormat
import com.google.type.Interval
import io.grpc.Status
import io.grpc.StatusException
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.logging.Logger
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.ExponentialBackoff
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.mapConcurrently
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityBlobs
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKey
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataView
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.storage.BlobUri
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient

/**
 * Describes an impression data source for a specific time interval.
 *
 * The interval is expressed as a closed-open [Interval] , and the [blobDetails] provides the
 * information required to read and decrypt the corresponding impression blob.
 */
data class ImpressionDataSource(
  val modelLine: String,
  val interval: Interval,
  val blobDetails: BlobDetails,
  /** Finalized impressions generation, or zero for legacy current-object reads. */
  val blobGeneration: Long,
)

data class ModelLineDataSource(
  val blobUriPrefix: String,
  val validStartDate: LocalDate?,
  val validEndDate: LocalDate?,
)

/**
 * @param impressionMetadataStub used to sync impressions with the ImpressionsMetadataStorage
 * @param dataProvider The DataProvider resource name
 * @param impressionsMetadataStorageConfig configuration for metadata storage
 * @param modelLineStorageClientFactory builds a client for a configured model-line storage prefix
 * @param listMaxAttempts maximum total attempts for each `ListImpressionMetadata` page before
 *   giving up. Transient gRPC failures (`UNAVAILABLE` / `DEADLINE_EXCEEDED`, e.g. a server-side
 *   rate limit or an overloaded metadata service) are retried so they do not fail the whole report.
 * @param listRetryBackoff exponential backoff applied between transient list retries.
 * @param metadataStorageClientFactory builds a bucket-scoped client for metadata reads.
 * @param metadataReadConcurrency maximum simultaneous metadata reads on this provider.
 */
class ImpressionDataSourceProvider(
  private val impressionMetadataStub: ImpressionMetadataServiceCoroutineStub,
  private val dataProvider: String,
  private val impressionsMetadataStorageConfig: StorageConfig,
  private val modelLineDataSources: Map<String, ModelLineDataSource> = emptyMap(),
  private val modelLineStorageClientFactory: (BlobUri) -> StorageClient = { blobUri ->
    SelectedStorageClient(
        blobUri,
        impressionsMetadataStorageConfig.rootDirectory,
        impressionsMetadataStorageConfig.projectId,
      )
      .underlyingClient
  },
  private val listMaxAttempts: Int = DEFAULT_LIST_MAX_ATTEMPTS,
  private val listRetryBackoff: ExponentialBackoff = ExponentialBackoff(),
  private val metadataStorageClientFactory: (BlobUri) -> ConditionalOperationStorageClient =
    { uri ->
      SelectedStorageClient(
          uri,
          impressionsMetadataStorageConfig.rootDirectory,
          impressionsMetadataStorageConfig.projectId,
        )
        .underlyingClient
    },
  private val metadataReadConcurrency: Int = 16,
) {
  init {
    require(metadataReadConcurrency > 0) { "Metadata read concurrency must be positive" }
  }

  private val metadataReadPermits = Semaphore(metadataReadConcurrency)

  /** Lists impression data sources for [eventGroups], batching selectors by interval. */
  suspend fun listImpressionDataSources(
    modelLine: String,
    eventGroups: Collection<ResolvedEventGroup>,
    reportInterval: Interval? = null,
    requireModelLineFinalization: Boolean = false,
  ): List<ImpressionDataSource> {
    if (requireModelLineFinalization) {
      val dataSource =
        checkNotNull(modelLineDataSources[modelLine]) {
          "Missing finalization data source for selected model line $modelLine"
        }
      validateFinalizedDates(
        modelLine,
        checkNotNull(reportInterval) {
          "Missing Report interval for selected model line $modelLine"
        },
        dataSource,
      )
    }
    val eventGroupsByInterval: Map<Interval, List<ResolvedEventGroup>> =
      eventGroups
        .flatMap { eventGroup ->
          eventGroup.collectionIntervals.map { interval -> interval to eventGroup }
        }
        .groupBy({ it.first }, { it.second })
    val metadata = mutableListOf<ImpressionMetadata>()
    for ((interval, intervalEventGroups) in eventGroupsByInterval) {
      val entityKeys: Set<EntityKey> =
        intervalEventGroups
          .mapNotNull { eventGroup ->
            val labeledEntityKey = eventGroup.entityKey ?: return@mapNotNull null
            entityKey {
              entityType = labeledEntityKey.entityType
              entityId = labeledEntityKey.entityId
            }
          }
          .toSet()
      if (entityKeys.isNotEmpty()) {
        val filter =
          ListImpressionMetadataRequestKt.filter {
            this.modelLine = modelLine
            this.entityKeys += entityKeys
            intervalOverlaps = interval
          }
        metadata += getImpressionsMetadata(filter).toList()
      }

      val referenceIds: Set<String> =
        intervalEventGroups.mapNotNull { it.eventGroupReferenceId }.toSet()
      if (referenceIds.isNotEmpty()) {
        val filter =
          ListImpressionMetadataRequestKt.filter {
            this.modelLine = modelLine
            eventGroupReferenceIds += referenceIds
            intervalOverlaps = interval
          }
        metadata += getImpressionsMetadata(filter).toList()
      }
    }

    val uniqueMetadata =
      metadata.distinctBy {
        Triple(it.blobUri, it.metadataBlobGeneration, it.impressionsBlobGeneration)
      }
    logger.info(
      "Reading ${uniqueMetadata.size} impression metadata objects with concurrency $metadataReadConcurrency"
    )
    // A campaign-day inventory can contain thousands of small metadata objects. Share the
    // bucket clients for this lookup, but read each object's contents and generation afresh.
    val storageClients =
      uniqueMetadata
        .map { SelectedStorageClient.parseBlobUri(it.blobUri) }
        .distinctBy { it.scheme to it.bucket }
        .associate { uri -> (uri.scheme to uri.bucket) to metadataStorageClientFactory(uri) }
    // Cancellation waits for already-started blocking GCS calls to return. Transport timeouts
    // and retry budgets limit ordinary stalls; they are not a strict whole-operation deadline.
    val dataSources = coroutineScope {
      uniqueMetadata
        .asFlow()
        .mapConcurrently(this, metadataReadConcurrency) { metadata ->
          // mapConcurrently preserves input order but buffers additional tasks. The shared
          // permits bound actual reads, including concurrent lookups on this provider.
          metadataReadPermits.withPermit {
            val uri = SelectedStorageClient.parseBlobUri(metadata.blobUri)
            // Per-object details can overwhelm the container log stream on large inventories.
            logger.fine { "Processing impression metadata: $metadata" }
            val blobDetails =
              readBlobDetails(
                metadata.blobUri,
                metadata.metadataBlobGeneration,
                storageClients.getValue(uri.scheme to uri.bucket),
              )
            ImpressionDataSource(
              modelLine = modelLine,
              interval = metadata.interval,
              blobDetails = blobDetails,
              blobGeneration = metadata.impressionsBlobGeneration,
            )
          }
        }
        .toList()
    }
    logger.info("Read ${dataSources.size} impression metadata objects")
    return dataSources
      .groupBy { it.blobDetails.blobUri }
      .values
      .flatMap { aliases ->
        val pinned = aliases.filter { it.blobGeneration > 0L }
        pinned.ifEmpty { aliases }.distinctBy { it.blobGeneration }
      }
  }

  /** Queries impression metadata using [filter]. */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private fun getImpressionsMetadata(
    filter: ListImpressionMetadataRequest.Filter
  ): Flow<ImpressionMetadata> {
    logger.info("Resolving path for impression metadata: $filter")

    // Retry transient failures of this idempotent read without advancing the page token.
    suspend fun listPage(
      pageToken: String,
      pageSize: Int,
    ): ResourceList<ImpressionMetadata, String> {
      var attempt = 0
      while (true) {
        attempt++
        try {
          val response =
            impressionMetadataStub.listImpressionMetadata(
              listImpressionMetadataRequest {
                parent = dataProvider
                this.filter = filter
                this.pageSize = pageSize
                this.pageToken = pageToken
                view = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC
              }
            )
          return ResourceList(response.impressionMetadataList, response.nextPageToken)
        } catch (e: StatusException) {
          val retryable =
            e.status.code == Status.Code.UNAVAILABLE ||
              e.status.code == Status.Code.DEADLINE_EXCEEDED
          if (!retryable || attempt >= listMaxAttempts) {
            throw Exception(
              "Error listing ImpressionMetadata for dataProvider=$dataProvider, " +
                "filter=$filter: ${e.status}",
              e,
            )
          }
          logger.warning {
            "Transient failure listing ImpressionMetadata for dataProvider=$dataProvider on " +
              "attempt $attempt of $listMaxAttempts (${e.status.code}); retrying"
          }
          delay(listRetryBackoff.durationForAttempt(attempt).toMillis())
        }
      }
    }

    return impressionMetadataStub
      .listResources { pageToken: String ->
        listPage(pageToken, LIST_IMPRESSION_METADATA_PAGE_SIZE)
      }
      .flattenConcat()
  }

  private suspend fun validateFinalizedDates(
    modelLine: String,
    reportInterval: Interval,
    dataSource: ModelLineDataSource,
  ) {
    val modelLineId = checkNotNull(ModelLineKey.fromName(modelLine)).modelLineId
    val prefixUri = SelectedStorageClient.parseBlobUri(dataSource.blobUriPrefix)
    val storageClient = modelLineStorageClientFactory(prefixUri)
    val prefix = prefixUri.key.trimEnd('/')
    require(reportInterval.hasStartTime() && reportInterval.hasEndTime()) {
      "Invalid Report interval for selected model line $modelLine"
    }
    val start = reportInterval.startTime.toInstant()
    val end = reportInterval.endTime.toInstant()
    require(start < end) { "Invalid Report interval for selected model line $modelLine" }
    val firstDate = start.atZone(ZoneOffset.UTC).toLocalDate()
    val lastDate = end.minusNanos(1).atZone(ZoneOffset.UTC).toLocalDate()
    val dates = generateSequence(firstDate) { it.plusDays(1) }.takeWhile { it <= lastDate }.toList()
    for (date in dates) {
      require(dataSource.validStartDate == null || date >= dataSource.validStartDate) {
        "Selected model line $modelLine is not valid on $date"
      }
      require(dataSource.validEndDate == null || date <= dataSource.validEndDate) {
        "Selected model line $modelLine is not valid on $date"
      }
      val dateFolderPrefix =
        listOf(prefix, "model-line/$modelLineId/$date").filter(String::isNotEmpty).joinToString("/")
      val doneBlobs =
        storageClient.listBlobs("$dateFolderPrefix/").toList().filter {
          DataAvailabilityBlobs.isDoneBlob(it.blobKey)
        }
      check(doneBlobs.isNotEmpty()) { "Selected model line $modelLine is not finalized on $date" }
      check(doneBlobs.all(DataAvailabilityBlobs::isSynced)) {
        "Selected model line $modelLine has an unprocessed completion marker on $date"
      }
    }
  }

  /**
   * Reads `BlobDetails` from a metadata blob.
   *
   * @param metadataPath blob URI for the metadata (e.g., `file:///bucket/key`).
   * @param generation finalized metadata generation, or zero for a legacy current-object read.
   * @return parsed [BlobDetails].
   * @throws ImpressionReadException with [ImpressionReadException.Code.BLOB_NOT_FOUND] when the
   *   blob is missing.
   * @throws com.google.protobuf.InvalidProtocolBufferException if parsing fails due to invalid
   *   metadata contents.
   */
  private suspend fun readBlobDetails(
    metadataPath: String,
    generation: Long,
    storageClient: ConditionalOperationStorageClient,
  ): BlobDetails {
    val storageClientUri = SelectedStorageClient.parseBlobUri(metadataPath)
    logger.fine("Reading impression metadata from $metadataPath")
    val blob =
      GenerationMatchedStorageClient(storageClient, generation).getBlob(storageClientUri.key)
        ?: throw ImpressionReadException(
          metadataPath,
          ImpressionReadException.Code.BLOB_NOT_FOUND,
          "BlobDetails metadata not found",
        )

    val bytes: ByteString = blob.read().flatten()
    // TODO(world-federation-of-advertisers/cross-media-measurement#2948): Determine blob parsing
    // logic based on file extension
    return try {
      BlobDetails.parseFrom(bytes)
    } catch (e: com.google.protobuf.InvalidProtocolBufferException) {
      val builder = BlobDetails.newBuilder()
      JsonFormat.parser().ignoringUnknownFields().merge(bytes.toString(Charsets.UTF_8), builder)
      builder.build()
    }
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)

    /** Page size for compact impression metadata responses. */
    private const val LIST_IMPRESSION_METADATA_PAGE_SIZE = 1000

    /** Default maximum total attempts (first attempt + retries) per ListImpressionMetadata page. */
    private const val DEFAULT_LIST_MAX_ATTEMPTS = 4
  }
}
