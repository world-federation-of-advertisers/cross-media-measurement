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
import com.google.cloud.storage.StorageException
import java.time.Instant
import java.time.LocalDate
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.mapNotNull
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.throttler.MaximumRateThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore.PlannedFile
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore.Target
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionInventory.ListedGeneration
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionInventory.Registration
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionInventory.View
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RankArchiveFamily
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RetiredOnlyFile
import org.wfanet.measurement.edpaggregator.service.RankIndexBlobKey
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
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
  private val uploads: RawImpressionUploadServiceCoroutineStub,
  private val files: RawImpressionUploadFileServiceCoroutineStub,
  private val ranks: RankIndexBlobServiceCoroutineStub,
  private val rankSource: ObjectPrefix?,
  override val eventIdColumns: Set<String>,
  private val verifiedNoSoftDeletedCopies: Set<String>,
  private val archives: ObjectPrefix? = null,
  private val metadataReadThrottler: Throttler = defaultMetadataReadThrottler,
  private val managedRaw: ObjectPrefix? = null,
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

  /** Streams generation families in object order for the deletion batch planner. */
  fun streamRawFileFamilies(
    cutoff: Instant? = null,
    alreadyMatched: (ScrubObjectVersion) -> Boolean = { false },
  ): Flow<ImpressionScrubFileFamily> =
    ImpressionDeletionInventory(
        objects = ImpressionDeletionInventory.Objects(::listRaw),
        registrations =
          object : ImpressionDeletionInventory.Registrations {
            override fun list(uris: List<String>): Flow<Registration> = rawRegistrations(uris)
          },
      )
      .list(cutoff, alreadyMatched)
      .flowOn(Dispatchers.IO)

  /** Private archive copies fall outside the batch planner's raw-file namespace. */
  fun streamSavedRawFingerprintSources(): Flow<RawFingerprintSource> =
    flow {
        val prefix = archives?.child("raw") ?: return@flow
        check(softDeletedRawGenerations(prefix).none()) {
          "Cannot identify rank entries while archived Parquet generations are soft-deleted"
        }
        val versions =
          storage.list(
            prefix.bucket,
            Storage.BlobListOption.prefix(prefix.key + "/"),
            Storage.BlobListOption.versions(true),
          )
        for (blob in versions.iterateAll()) {
          currentCoroutineContext().ensureActive()
          if (isDataFile(blob.name)) {
            emit(
              RawFingerprintSource(
                ScrubObjectVersion("gs://" + blob.bucket + "/" + blob.name, blob.generation),
                archived = true,
              )
            )
          }
        }
      }
      .flowOn(Dispatchers.IO)

  private fun listRaw(view: View, startUri: String?, endUri: String?): Iterator<ListedGeneration> =
    rawPrefixes
      .asSequence()
      .flatMap { prefix ->
        val uriPrefix = prefix.toUri() + "/"
        val includesStart = startUri?.startsWith(uriPrefix) == true
        if (
          (startUri != null && startUri > uriPrefix && !includesStart) ||
            (endUri != null && endUri <= uriPrefix)
        ) {
          emptySequence()
        } else {
          listRawPrefix(
              prefix,
              view,
              startUri?.takeIf { includesStart },
              endUri?.takeIf { it.startsWith(uriPrefix) },
            )
            .asSequence()
        }
      }
      .iterator()

  private fun listRawPrefix(
    prefix: ObjectPrefix,
    view: View,
    startUri: String?,
    endUri: String?,
  ): Iterator<ListedGeneration> {
    val options = buildList {
      add(Storage.BlobListOption.prefix(prefix.key + "/"))
      startUri?.let { add(Storage.BlobListOption.startOffset(id(it).name)) }
      endUri?.let { add(Storage.BlobListOption.endOffset(id(it).name)) }
      when (view) {
        View.LIVE -> Unit
        View.VERSIONED -> add(Storage.BlobListOption.versions(true))
        View.SOFT_DELETED -> add(Storage.BlobListOption.softDeleted(true))
      }
    }
    val page =
      try {
        storage.list(prefix.bucket, *options.toTypedArray())
      } catch (e: StorageException) {
        if (
          view != View.SOFT_DELETED ||
            e.code != 400 ||
            !storage.canSkipSoftDeletedList(prefix.bucket, verifiedNoSoftDeletedCopies)
        ) {
          throw e
        }
        return emptyList<ListedGeneration>().iterator()
      }
    return page
      .iterateAll()
      .asSequence()
      .filter { isDataFile(it.name) }
      .map {
        ListedGeneration(
          "gs://" + it.bucket + "/" + it.name,
          it.generation,
          it.size,
          it.createTimeOffsetDateTime?.toInstant(),
        )
      }
      .iterator()
  }

  private fun rawRegistrations(uris: List<String>): Flow<Registration> = flow {
    var token = ""
    do {
      val page =
        metadataReadThrottler.onReady {
          files
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRawImpressionUploadFiles(
              listRawImpressionUploadFilesRequest {
                parent = "$provider/rawImpressionUploads/-"
                pageSize = 1000
                pageToken = token
                if (uris.isNotEmpty()) {
                  filter = ListRawImpressionUploadFilesRequestKt.filter { blobUriIn += uris }
                }
              }
            )
        }
      for (file in page.rawImpressionUploadFilesList) {
        check(isRaw(id(file.blobUri))) {
          "A raw registration is outside the configured impression namespace"
        }
        val date = file.eventDate
        check(date.year > 0) { "A registered impression needs an event date" }
        emit(
          Registration(
            file.blobUri,
            file.blobGeneration,
            LocalDate.of(date.year, date.month, date.day),
            file.createTime
              .takeIf { file.hasCreateTime() }
              ?.let { Instant.ofEpochSecond(it.seconds, it.nanos.toLong()) },
            file.sourceBlobCreateTime
              .takeIf { file.hasSourceBlobCreateTime() }
              ?.let { Instant.ofEpochSecond(it.seconds, it.nanos.toLong()) },
          )
        )
      }
      token = page.nextPageToken
    } while (token.isNotEmpty())
  }

  override suspend fun plannedFiles(): List<PlannedFile> {
    val registrations = rawRegistrations()
    val objectNames = scopedGenerations()
    val live = mutableListOf<PlannedFile>()
    for ((uri, pins) in registrations) {
      check(uri in objectNames) { "A registered impression has no visible storage generations" }
      val active = checkNotNull(current(uri)) { "A registered impression has no live generation" }
      check(active in pins) { "The live impression generation is not registered" }
      val archivedPins = pins.map { it.generation }.toSet() - active.generation
      withContext(Dispatchers.IO) {
        for (generation in archivedPins) {
          ensureActive()
          check(storage.get(id(uri, generation))?.generation == generation) {
            "A registered archived impression generation is missing or unreadable"
          }
        }
      }
      live += PlannedFile(active, archivedPins, Target.Raw)
    }
    for (uri in objectNames - registrations.keys) {
      check(current(uri) == null) { "A live impression in the scrub scope is not registered" }
    }
    return live
  }

  override suspend fun fingerprintSources(): List<ScrubObjectVersion> =
    withContext(Dispatchers.IO) {
      // A soft-deleted raw file cannot be opened to tell which ranks would need to be
      // removed.
      buildList {
        val prefixes = rawPrefixes + listOfNotNull(archives?.child("raw"))
        for (prefix in prefixes) {
          check(softDeletedRawGenerations(prefix).none()) {
            "Cannot identify rank entries while raw Parquet generations are soft-deleted"
          }
          addAll(rawGenerations(prefix, Storage.BlobListOption.versions(true)))
        }
      }
    }

  /** Checks model-line mappings using registration and archive metadata. */
  suspend fun firstUnmappedRankModelLine(
    configuredModelLines: Set<String>,
    versions: GcsImpressionScrubVersions,
  ): String? {
    val preserveArchives = scope.archiveAction == PURGE_ARCHIVED_FILES
    val retired = mutableMapOf<String, String>()
    val unmapped =
      streamRankRegistrations(includeDeleted = preserveArchives).firstOrNull { blob ->
        if (blob.cmmsModelLine in configuredModelLines) return@firstOrNull false
        if (!blob.hasDeleteTime()) return@firstOrNull true
        if (preserveArchives) {
          retired[rankUri(checkNotNull(rankPrefix), blob)] = blob.cmmsModelLine
        }
        false
      }
    if (unmapped != null) return unmapped.cmmsModelLine
    if (retired.isEmpty()) return null
    for ((uri, modelLine) in retired) {
      if (versions.hasRetiredRankVersions(uri, active = null)) return modelLine
    }
    val savedRanks = checkNotNull(archives).child("ranks").toUri()
    return versions
      .archiveUris(savedRanks)
      .mapNotNull { uri ->
        versions.currentArchive(uri)?.rankArchiveOriginUri()?.let { retired[it] }
      }
      .firstOrNull()
  }

  override suspend fun rankMaps(): List<PlannedFile> {
    val prefix = checkNotNull(rankPrefix)
    val blobs = rankRegistrations()
    val active = blobs.filterNot { it.hasDeleteTime() }.groupBy { rankUri(prefix, it) }
    return active.map { (uri, entries) ->
      val entry = entries.single()
      val version = checkNotNull(current(uri)) { "A registered rank map is missing" }
      PlannedFile(
        version,
        emptySet(),
        Target.Rank(
          entry.name,
          ScrubRankMap(version, entry.blobChecksum, entry.encryptedDek, entry.cmmsModelLine),
        ),
      )
    }
  }

  override suspend fun retiredRankMaps(): List<String> {
    val prefix = checkNotNull(rankPrefix)
    val blobs = rankRegistrations()
    val active =
      blobs.filterNot { it.hasDeleteTime() }.mapTo(mutableSetOf()) { rankUri(prefix, it) }
    return blobs
      .filter { it.hasDeleteTime() }
      .map { rankUri(prefix, it) }
      .distinct()
      .filterNot { it in active }
  }

  override suspend fun archivedRankMaps(): List<RankArchiveFamily> {
    val prefix = checkNotNull(rankPrefix)
    return rankRegistrations()
      .groupBy { rankUri(prefix, it) }
      .map { (uri, entries) ->
        // Rank writers use a new attempt key for each map. We cannot guess the key
        // of an archived generation if a URI was reused with another DEK.
        val dek = entries.map { it.encryptedDek }.distinct().single()
        val active =
          if (entries.any { !it.hasDeleteTime() })
            checkNotNull(current(uri)) { "A registered rank map is missing" }.generation
          else null
        val modelLine = entries.map { it.cmmsModelLine }.distinct().single()
        RankArchiveFamily(uri, active, dek, modelLine)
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

  private suspend fun rankRegistrations(): List<RankIndexBlob> =
    streamRankRegistrations(includeDeleted = true).toList()

  private fun streamRankRegistrations(includeDeleted: Boolean): Flow<RankIndexBlob> = flow {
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
                showDeleted = includeDeleted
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

  override suspend fun retiredOnlyFiles(): List<RetiredOnlyFile> {
    val retained = plannedFiles().map { it.live.uri }.toSet()
    return (scopedGenerations() - retained).map { uri ->
      check(current(uri) == null) { "A retired impression unexpectedly has a live version" }
      RetiredOnlyFile(uri, emptySet())
    }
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

  private suspend fun rawRegistrations(): Map<String, List<ScrubObjectVersion>> {
    var uploadToken: String? = null
    val results = mutableListOf<ScrubObjectVersion>()
    do {
      val uploadPage =
        metadataReadThrottler.onReady {
          uploads
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .listRawImpressionUploads(
              listRawImpressionUploadsRequest {
                parent = provider
                pageSize = 100
                uploadToken?.let { pageToken = it }
              }
            )
        }
      for (upload in uploadPage.rawImpressionUploadsList) {
        check(upload.registrationComplete) { "A raw impression upload is still registering files" }
        var fileToken: String? = null
        do {
          val filePage =
            metadataReadThrottler.onReady {
              files
                .withDeadlineAfter(30, TimeUnit.SECONDS)
                .listRawImpressionUploadFiles(
                  listRawImpressionUploadFilesRequest {
                    parent = upload.name
                    pageSize = 100
                    fileToken?.let { pageToken = it }
                  }
                )
            }
          for (file in filePage.rawImpressionUploadFilesList) {
            val objectId = id(file.blobUri)
            check(isRaw(objectId)) {
              "A raw registration is outside the configured impression namespace"
            }
            results += ScrubObjectVersion(file.blobUri, file.blobGeneration)
          }
          fileToken = filePage.nextPageToken.ifEmpty { null }
        } while (fileToken != null)
      }
      uploadToken = uploadPage.nextPageToken.ifEmpty { null }
    } while (uploadToken != null)
    return results.groupBy { it.uri }
  }

  private suspend fun scopedGenerations(): Set<String> =
    withContext(Dispatchers.IO) {
      rawPrefixes
        .flatMap { prefix ->
          rawGenerations(prefix, Storage.BlobListOption.versions(true)) +
            softDeletedRawGenerations(prefix)
        }
        .map { it.uri }
        .toSet()
    }

  private suspend fun rawGenerations(
    prefix: ObjectPrefix,
    vararg mode: Storage.BlobListOption,
  ): List<ScrubObjectVersion> = buildList {
    val listed = storage.list(prefix.bucket, Storage.BlobListOption.prefix(prefix.key + "/"), *mode)
    for (blob in listed.iterateAll()) {
      currentCoroutineContext().ensureActive()
      if (isDataFile(blob.name)) {
        add(ScrubObjectVersion("gs://" + blob.bucket + "/" + blob.name, blob.generation))
      }
    }
  }

  private suspend fun softDeletedRawGenerations(prefix: ObjectPrefix): List<ScrubObjectVersion> {
    return try {
      rawGenerations(prefix, Storage.BlobListOption.softDeleted(true))
    } catch (e: StorageException) {
      if (
        e.code != 400 || !storage.canSkipSoftDeletedList(prefix.bucket, verifiedNoSoftDeletedCopies)
      ) {
        throw e
      }
      emptyList()
    }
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
