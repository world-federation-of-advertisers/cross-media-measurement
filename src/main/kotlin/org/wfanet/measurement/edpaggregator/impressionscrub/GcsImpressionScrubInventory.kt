// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.protobuf.Timestamp
import com.google.type.Interval
import java.time.Instant
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.throttler.MaximumRateThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore.RankRegistration
import org.wfanet.measurement.edpaggregator.service.RankIndexBlobKey
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.storage.SelectedStorageClient

private val defaultMetadataReadThrottler =
  MaximumRateThrottler(
    ImpressionScrubConfiguration.DEFAULT_METADATA_INVENTORY_REQUESTS_PER_SECOND.toDouble()
  )

/** Matches the fenced Metadata API's exact pins against an exclusive GCS impression namespace. */
class GcsImpressionScrubInventory(
  private val scope: ImpressionScrubScope.ReferenceBuckets,
  private val source: ObjectPrefix,
  private val staging: ObjectPrefix,
  private val storage: Storage,
  private val files: RawImpressionUploadFileServiceCoroutineStub,
  private val ranks: RankIndexBlobServiceCoroutineStub,
  private val rankSource: ObjectPrefix?,
  override val eventIdColumns: Set<String>,
  private val managedRaw: ObjectPrefix? = null,
  private val metadataReadThrottler: Throttler = defaultMetadataReadThrottler,
) : GrpcImpressionScrubPublicationStore.Inventory {
  private val provider = scope.dataProvider
  private val rawPrefixes = listOfNotNull(source, managedRaw).sortedBy { it.toUri() + "/" }

  private fun isRaw(id: BlobId): Boolean =
    rawPrefixes.any { it.contains(id) } && isDataFile(id.name)

  override fun admitsRawRelocation(original: ScrubObjectVersion, destination: String): Boolean =
    destination != original.uri &&
      isRaw(id(original.uri)) &&
      managedRaw?.contains(id(destination)) == true &&
      isDataFile(id(destination).name)

  private val rankPrefix = if (scope.purgeRankMaps) rankSource else null

  override fun admitsPublication(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
  ): Boolean =
    staging.contains(id(staged.uri)) &&
      (isRaw(id(original.uri)) || (rankPrefix?.contains(id(original.uri)) == true))

  /** Metadata Storage records the exact generation and size, including displaced files. */
  fun registeredBefore(cutoff: Instant): Flow<RegisteredImpressionFile> =
    rawFiles(interval = Interval.newBuilder().setEndTime(cutoff.toTimestamp()).build()).map {
      RegisteredImpressionFile(it.toVersion(), it.sizeBytes)
    }

  /** Only older files that registered after admission can be missing from the sealed plan. */
  fun registeredDuringDeletion(cutoff: Instant): Flow<ScrubObjectVersion> =
    rawFiles(interval = Interval.newBuilder().setStartTime(cutoff.toTimestamp()).build())
      .filter { file ->
        val time =
          if (file.hasSourceBlobCreateTime()) {
            file.sourceBlobCreateTime.let { Instant.ofEpochSecond(it.seconds, it.nanos.toLong()) }
          } else {
            // A late registration with no verified time is still in scope if its exact
            // generation was uploaded before admission. A missing generation must fail closed.
            withContext(Dispatchers.IO) {
              val blob = storage.get(id(file.blobUri, file.blobGeneration))
              check(blob?.generation == file.blobGeneration) {
                "A registered impression generation is missing"
              }
              checkNotNull(blob).createTimeOffsetDateTime?.toInstant()
            }
          }
        time == null || !time.isAfter(cutoff)
      }
      .map { it.toVersion() }

  /** Match exact registrations for replacements, including on retry after publication. */
  suspend fun stillRegistered(versions: List<ScrubObjectVersion>): Set<ScrubObjectVersion> {
    val wanted = versions.toSet()
    val present = mutableSetOf<ScrubObjectVersion>()
    for (uris in wanted.map { it.uri }.distinct().chunked(PAGE_SIZE)) {
      rawFiles(uris = uris).collect { file ->
        val version = file.toVersion()
        if (version in wanted) present += version
      }
    }
    return present
  }

  private fun rawFiles(
    uris: List<String> = emptyList(),
    interval: Interval? = null,
  ): Flow<RawImpressionUploadFile> = flow {
    var token = ""
    do {
      val page =
        metadataReadThrottler.onReady {
          files
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRawImpressionUploadFiles(
              listRawImpressionUploadFilesRequest {
                parent = "$provider/rawImpressionUploads/-"
                pageSize = PAGE_SIZE
                pageToken = token
                if (uris.isNotEmpty() || interval != null) {
                  filter =
                    ListRawImpressionUploadFilesRequestKt.filter {
                      blobUriIn += uris
                      interval?.let { createTimeIn = it }
                    }
                }
              }
            )
        }
      for (file in page.rawImpressionUploadFilesList) {
        check(isRaw(id(file.blobUri))) {
          "A raw registration is outside the configured impression namespace"
        }
        emit(file)
      }
      token = page.nextPageToken
    } while (token.isNotEmpty())
  }

  private fun RawImpressionUploadFile.toVersion() = ScrubObjectVersion(blobUri, blobGeneration)

  private fun Instant.toTimestamp() =
    Timestamp.newBuilder().setSeconds(epochSecond).setNanos(nano).build()

  private companion object {
    // An entry may carry both a managed URI and the original URI in its provenance.
    const val PAGE_SIZE = 250
  }

  /** Checks current model line mappings without opening rank maps. */
  suspend fun firstUnmappedRankModelLine(configuredModelLines: Set<String>): String? =
    streamRankRegistrations()
      .firstOrNull { !it.hasDeleteTime() && it.cmmsModelLine !in configuredModelLines }
      ?.cmmsModelLine

  override suspend fun rankMaps(modelLines: Set<String>): List<RankRegistration> {
    val prefix = checkNotNull(rankPrefix)
    val active =
      streamRankRegistrations()
        .toList()
        .filter { !it.hasDeleteTime() && it.cmmsModelLine in modelLines }
        .groupBy { rankUri(prefix, it) }
    return active.map { (uri, entries) ->
      val entry = entries.single()
      val version = checkNotNull(current(uri)) { "A registered rank map is missing" }
      RankRegistration(
        entry.name,
        ScrubRankMap(version, entry.blobChecksum, entry.encryptedDek, entry.cmmsModelLine),
      )
    }
  }

  private fun rankUri(prefix: ObjectPrefix, blob: RankIndexBlob): String {
    check(RankIndexBlobKey.fromName(blob.name)?.dataProviderId == provider.substringAfterLast('/'))
    val uri =
      if (blob.blobUri.startsWith("gs://")) blob.blobUri
      else "gs://" + prefix.bucket + "/" + blob.blobUri
    val location = id(uri)
    check(prefix.contains(location)) {
      "A rank-map registration is outside the provider rank prefix"
    }
    return uri
  }

  private fun streamRankRegistrations(): Flow<RankIndexBlob> = flow {
    var token = ""
    do {
      val page =
        metadataReadThrottler.onReady {
          ranks
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRankIndexBlobs(
              listRankIndexBlobsRequest {
                parent = "$provider/rawImpressionUploads/-"
                pageSize = 100
                pageToken = token
              }
            )
        }
      for (blob in page.rankIndexBlobsList) {
        emit(blob)
      }
      token = page.nextPageToken
    } while (token.isNotEmpty())
  }

  override suspend fun exactSizeBytes(published: ScrubObjectVersion): Long =
    withContext(Dispatchers.IO) {
      val blob =
        checkNotNull(storage.get(id(published.uri, published.generation))) {
          "The published impression is missing"
        }
      check(blob.generation == published.generation)
      blob.size
    }

  private fun isDataFile(key: String): Boolean = key.endsWith(".parquet")

  private suspend fun current(uri: String): ScrubObjectVersion? =
    withContext(Dispatchers.IO) {
      storage.get(id(uri))?.let { ScrubObjectVersion(uri, it.generation) }
    }

  private fun id(uri: String, generation: Long? = null): BlobId {
    val location = SelectedStorageClient.parseBlobUri(uri)
    require(location.scheme == "gs")
    return BlobId.of(location.bucket, location.key, generation)
  }
}
