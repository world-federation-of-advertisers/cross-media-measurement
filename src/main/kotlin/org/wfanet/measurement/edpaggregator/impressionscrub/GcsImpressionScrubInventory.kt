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
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore.PlannedFile
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore.Target
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RetiredOnlyFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.storage.SelectedStorageClient

/** Matches the fenced Metadata API's exact pins against an exclusive GCS impression namespace. */
class GcsImpressionScrubInventory(
  private val scope: ImpressionScrubScope,
  private val source: ObjectPrefix,
  private val staging: ObjectPrefix,
  private val storage: Storage,
  private val uploads: RawImpressionUploadServiceCoroutineStub,
  private val files: RawImpressionUploadFileServiceCoroutineStub,
  override val eventIdColumns: Set<String>,
  private val verifiedNoSoftDeletedCopies: Set<String>,
) : GrpcImpressionScrubPublicationStore.Inventory {
  private val provider = scope.dataProvider

  override fun admitsPublication(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
  ): Boolean =
    source.contains(id(original.uri)) &&
      isDataFile(id(original.uri).name) &&
      staging.contains(id(staged.uri))

  override suspend fun plannedFiles(): List<PlannedFile> {
    val registrations = rawRegistrations()
    val objectNames = scopedGenerations()
    val live = mutableListOf<PlannedFile>()
    for ((uri, pins) in registrations) {
      check(uri in objectNames) { "A registered impression has no visible storage generations" }
      val active = current(uri)
      checkNotNull(active) { "A registered impression has no live generation" }
      check(pins.any { it.version == active }) {
        "The live impression generation is not registered"
      }
      val archivedPins = pins.map { it.version.generation }.toSet() - active.generation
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

  private suspend fun rawRegistrations(): Map<String, List<Registration>> {
    var uploadToken: String? = null
    val results = mutableListOf<Registration>()
    do {
      val uploadPage =
        uploads
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .listRawImpressionUploads(
            listRawImpressionUploadsRequest {
              parent = provider
              pageSize = 100
              uploadToken?.let { pageToken = it }
            }
          )
      for (upload in uploadPage.rawImpressionUploadsList) {
        check(upload.registrationComplete) { "A raw impression upload is still registering files" }
        var fileToken: String? = null
        do {
          val filePage =
            files
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .listRawImpressionUploadFiles(
                listRawImpressionUploadFilesRequest {
                  parent = upload.name
                  pageSize = 100
                  fileToken?.let { pageToken = it }
                }
              )
          for (file in filePage.rawImpressionUploadFilesList) {
            val objectId = id(file.blobUri)
            check(source.contains(objectId) && isDataFile(objectId.name)) {
              "A raw registration is outside the configured impression namespace"
            }
            results += Registration(ScrubObjectVersion(file.blobUri, file.blobGeneration))
          }
          fileToken = filePage.nextPageToken.ifEmpty { null }
        } while (fileToken != null)
      }
      uploadToken = uploadPage.nextPageToken.ifEmpty { null }
    } while (uploadToken != null)
    return results.groupBy { it.version.uri }
  }

  private suspend fun scopedGenerations(): Set<String> =
    withContext(Dispatchers.IO) {
      val names = mutableSetOf<String>()
      fun collect(mode: Storage.BlobListOption) {
        val listed =
          storage.list(source.bucket, Storage.BlobListOption.prefix(source.key + "/"), mode)
        for (blob in listed.iterateAll()) {
          ensureActive()
          if (isDataFile(blob.name)) names += "gs://" + blob.bucket + "/" + blob.name
        }
      }
      collect(Storage.BlobListOption.versions(true))
      try {
        collect(Storage.BlobListOption.softDeleted(true))
      } catch (e: StorageException) {
        if (
          e.code != 400 ||
            source.bucket !in verifiedNoSoftDeletedCopies ||
            storage.get(source.bucket)?.softDeletePolicy?.retentionDuration != Duration.ZERO
        )
          throw e
      }
      names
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

  private data class Registration(val version: ScrubObjectVersion)
}
