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
import com.google.crypto.tink.KmsClient
import java.util.UUID
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.wfanet.measurement.edpaggregator.rawimpressions.gcsHadoopConfiguration
import org.wfanet.measurement.edpaggregator.rawimpressions.generationMatchedBlobUri
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient

/** Storage access for a scrub runner with a trusted, per-DataProvider configuration. */
class GcsImpressionScrubFiles(
  private val storage: Storage,
  private val providers: Map<String, ProviderStorage>,
) : ImpressionScrubFiles {
  data class ObjectPrefix(val bucket: String, val key: String) {
    init {
      require(bucket.isNotBlank() && key.isNotBlank() && !key.endsWith('/')) {
        "A nonempty and normalized Cloud Storage prefix is required"
      }
    }

    fun contains(id: BlobId): Boolean = id.bucket == bucket && id.name.startsWith(key + "/")
  }

  data class ProviderStorage(
    val inputs: StagedImpressionScrubIdFile,
    val privateStagingPrefix: ObjectPrefix,
    val raw: RawStorage?,
    val labeled: Map<String, LabeledStorage>,
  ) {
    init {
      for (source in listOfNotNull(raw?.source) + labeled.values.map { it.source }) {
        require(
          source.bucket != privateStagingPrefix.bucket ||
            !(source.key == privateStagingPrefix.key ||
              source.key.startsWith(privateStagingPrefix.key + "/") ||
              privateStagingPrefix.key.startsWith(source.key + "/"))
        ) {
          "Scrub staging must be separate from active impression storage"
        }
      }
    }
  }

  class RawStorage(
    val source: ObjectPrefix,
    projectId: String,
    kmsClient: KmsClient,
    kekUri: String,
  ) {
    init {
      require(kekUri.isNotBlank() && kmsClient.doesSupport(kekUri)) {
        "An EDP encryption key is required to stage raw impressions"
      }
    }

    private val readConf =
      gcsHadoopConfiguration(projectId).apply {
        ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kmsClient }))
      }
    private val writeConf =
      Configuration(readConf).apply {
        set("parquet.encryption.uniform.key", kekUri)
        setBoolean("parquet.encryption.plaintext.footer", true)
      }
    val scrubber = ParquetReferenceBucketScrubber(readConf, writeConf)
  }

  class LabeledStorage(
    val source: ObjectPrefix,
    kmsClient: KmsClient,
    loadPopulation: () -> VidReplacementPopulation,
    /** Reads the exact sidecar selected by the authoritative catalog. */
    val readDek: suspend (ScrubObjectVersion) -> EncryptedDek,
  ) {
    val scrubber = EncryptedLabeledImpressionScrubber(kmsClient)
    val population by lazy(loadPopulation)
  }

  override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
    provider(request.scope).inputs.read(request)

  override suspend fun stageParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
  ): ScrubObjectVersion? {
    val provider = provider(scope)
    val raw = requireNotNull(provider.raw) { "The DataProvider has no raw impression storage" }
    val id = objectId(original)
    require(raw.source.contains(id)) { "Raw impression is outside the DataProvider scope" }
    val staged = stagingObject(provider.privateStagingPrefix, "parquet")
    val uri = uri(staged)
    val pinnedPath = Path(generationMatchedBlobUri(original.uri, original.generation))
    if (!raw.scrubber.stage(pinnedPath, Path(uri), scope.column, buckets)) return null
    return stagedVersion(staged)
  }

  override fun prepareLabeledScrub(
    scope: ImpressionScrubScope.Vids,
    vids: Set<Long>,
  ): suspend (ScrubObjectVersion) -> ScrubObjectVersion? {
    val provider = provider(scope)
    val labeled =
      requireNotNull(provider.labeled[scope.modelLine]) {
        "The model line has no labeled impression storage for this DataProvider"
      }
    val replacements = labeled.population.excluding(vids)
    return { original -> stageLabeled(original, provider, labeled, replacements) }
  }

  private suspend fun stageLabeled(
    original: ScrubObjectVersion,
    provider: ProviderStorage,
    labeled: LabeledStorage,
    replacements: VidReplacementPopulation.Replacements,
  ): ScrubObjectVersion? {
    val id = objectId(original)
    require(labeled.source.contains(id)) { "Labeled impression is outside the model line scope" }

    val staged = stagingObject(provider.privateStagingPrefix, "recordio")
    val backing = GcsStorageClient(storage, id.bucket)
    val pinned =
      object : ConditionalOperationStorageClient by backing {
        override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
          check(blobKey == id.name) { "The labeled impression source changed during scrub" }
          val blob = backing.getBlob(blobKey) ?: return null
          check(
            (blob as ConditionalOperationStorageClient.Blob).freshnessToken ==
              original.generation.toString()
          ) {
            "The labeled impression generation changed during scrub"
          }
          return blob
        }
      }
    if (
      !labeled.scrubber.stage(
        pinned,
        id.name,
        GcsStorageClient(storage, staged.bucket),
        staged.name,
        labeled.readDek(original),
        replacements,
      )
    )
      return null
    return stagedVersion(staged)
  }

  private fun provider(scope: ImpressionScrubScope): ProviderStorage =
    requireNotNull(providers[scope.dataProvider]) { "The DataProvider is not configured for scrub" }

  private suspend fun stagedVersion(id: BlobId): ScrubObjectVersion =
    withContext(Dispatchers.IO) {
      val blob =
        checkNotNull(storage.get(id)) { "The verified staged impression object is missing" }
      ScrubObjectVersion(uri(id), blob.generation)
    }

  private fun stagingObject(prefix: ObjectPrefix, extension: String): BlobId =
    BlobId.of(prefix.bucket, prefix.key + "/" + UUID.randomUUID() + "." + extension)

  private fun objectId(version: ScrubObjectVersion): BlobId {
    val location = SelectedStorageClient.parseBlobUri(version.uri)
    return BlobId.of(location.bucket, location.key)
  }

  private fun uri(id: BlobId): String = "gs://" + id.bucket + "/" + id.name
}
