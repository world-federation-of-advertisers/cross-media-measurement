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
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataState
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataView
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataPageToken
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataRequestKt
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesPageToken
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsPageToken
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.listImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadsRequest
import org.wfanet.measurement.storage.SelectedStorageClient

/** Matches the fenced Metadata API's exact pins against an exclusive GCS impression namespace. */
class GcsImpressionScrubInventory(
  private val scope: ImpressionScrubScope,
  private val source: ObjectPrefix,
  private val staging: ObjectPrefix,
  private val storage: Storage,
  private val uploads: RawImpressionUploadServiceCoroutineStub,
  private val files: RawImpressionUploadFileServiceCoroutineStub,
  private val metadata: ImpressionMetadataServiceCoroutineStub,
  override val eventIdColumns: Set<String>,
  private val verifiedNoSoftDeletedCopies: Set<String>,
) : GrpcImpressionScrubPublicationStore.Inventory {
  private val provider = scope.dataProvider.substringAfterLast('/')
  private val records = mutableMapOf<ScrubObjectVersion, EncryptedDek>()

  override fun admitsPublication(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
  ): Boolean =
    source.contains(id(original.uri)) &&
      isDataFile(id(original.uri).name) &&
      staging.contains(id(staged.uri))

  override suspend fun plannedFiles(): List<PlannedFile> {
    val registrations =
      when (scope) {
        is ImpressionScrubScope.ReferenceBuckets -> rawRegistrations()
        is ImpressionScrubScope.Vids -> labeledRegistrations(scope.modelLine)
      }
    val objectNames = scopedGenerations()
    val live = mutableListOf<PlannedFile>()
    for ((uri, pins) in registrations) {
      check(uri in objectNames) { "A registered impression has no visible storage generations" }
      val active = current(uri)
      checkNotNull(active) { "A registered impression has no live generation" }
      check(pins.any { it.version == active }) {
        "The live impression generation is not registered"
      }
      val matching = pins.filter { it.version == active }
      val target =
        when (scope) {
          is ImpressionScrubScope.ReferenceBuckets -> Target.Raw
          is ImpressionScrubScope.Vids -> {
            val labeled = matching.map { checkNotNull(it.sidecar) }
            val dek = labeled.first().encryptedDek
            check(labeled.all { it.encryptedDek == dek }) {
              "The impression has conflicting encryption metadata"
            }
            records[active] = dek
            Target.Labeled(scope.modelLine, labeled.map { it.version })
          }
        }
      live +=
        PlannedFile(active, pins.map { it.version.generation }.toSet() - active.generation, target)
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

  fun getDek(original: ScrubObjectVersion): EncryptedDek =
    checkNotNull(records[original]) { "The exact impression encryption metadata was not loaded" }

  private suspend fun rawRegistrations(): Map<String, List<Registration>> {
    var uploadToken: ListRawImpressionUploadsPageToken? = null
    val results = mutableListOf<Registration>()
    do {
      val uploadPage =
        uploads
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .listRawImpressionUploads(
            listRawImpressionUploadsRequest {
              dataProviderResourceId = provider
              pageSize = 100
              uploadToken?.let { pageToken = it }
            }
          )
      for (upload in uploadPage.rawImpressionUploadsList) {
        var fileToken: ListRawImpressionUploadFilesPageToken? = null
        do {
          val filePage =
            files
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .listRawImpressionUploadFiles(
                listRawImpressionUploadFilesRequest {
                  dataProviderResourceId = provider
                  rawImpressionUploadResourceId = upload.rawImpressionUploadResourceId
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
          fileToken = filePage.nextPageToken.takeIf { filePage.hasNextPageToken() }
        } while (fileToken != null)
      }
      uploadToken = uploadPage.nextPageToken.takeIf { uploadPage.hasNextPageToken() }
    } while (uploadToken != null)
    return results.groupBy { it.version.uri }
  }

  private suspend fun labeledRegistrations(modelLine: String): Map<String, List<Registration>> {
    var token: ListImpressionMetadataPageToken? = null
    val results = mutableListOf<Registration>()
    records.clear()
    do {
      val page =
        metadata
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .listImpressionMetadata(
            listImpressionMetadataRequest {
              dataProviderResourceId = provider
              pageSize = 100
              view = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC
              filter =
                ListImpressionMetadataRequestKt.filter {
                  blobUriPrefix = "gs://" + source.bucket + "/" + source.key + "/"
                  state = ImpressionMetadataState.IMPRESSION_METADATA_STATE_ACTIVE
                }
              token?.let { pageToken = it }
            }
          )
      for (registration in page.impressionMetadataList) {
        check(registration.cmmsModelLine == modelLine) {
          "A labeled registration in the scrub namespace belongs to another model line"
        }
        val sidecar = ScrubObjectVersion(registration.blobUri, registration.metadataBlobGeneration)
        val details =
          withContext(Dispatchers.IO) {
            BlobDetails.parseFrom(storage.readAllBytes(id(sidecar.uri, sidecar.generation)))
          }
        val objectId = id(details.blobUri)
        check(
          details.modelLine == modelLine &&
            details.hasEncryptedDek() &&
            source.contains(objectId) &&
            isDataFile(objectId.name) &&
            registration.blobUri == details.blobUri + ".metadata.binpb"
        ) {
          "The labeled impression sidecar does not match its registered storage scope"
        }
        results +=
          Registration(
            ScrubObjectVersion(details.blobUri, registration.impressionsBlobGeneration),
            Sidecar(sidecar, details.encryptedDek),
          )
      }
      token = page.nextPageToken.takeIf { page.hasNextPageToken() }
    } while (token != null)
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

  private fun isDataFile(key: String): Boolean =
    when (scope) {
      is ImpressionScrubScope.ReferenceBuckets -> key.endsWith(".parquet")
      // VidLabelingSink uses a 64-character SHA256 filename. Rank files, done markers and
      // metadata sidecars are never selected, even if in the same bucket.
      is ImpressionScrubScope.Vids -> key.substringAfterLast('/').matches(LABELED_FILE_NAME)
    }

  private suspend fun current(uri: String): ScrubObjectVersion? =
    withContext(Dispatchers.IO) {
      storage.get(id(uri))?.let { ScrubObjectVersion(uri, it.generation) }
    }

  private fun id(uri: String, generation: Long? = null): BlobId {
    val location = SelectedStorageClient.parseBlobUri(uri)
    require(location.scheme == "gs")
    return BlobId.of(location.bucket, location.key, generation)
  }

  private data class Registration(val version: ScrubObjectVersion, val sidecar: Sidecar? = null)

  private data class Sidecar(val version: ScrubObjectVersion, val encryptedDek: EncryptedDek)

  companion object {
    private val LABELED_FILE_NAME = Regex("[0-9a-f]{64}")
  }
}
