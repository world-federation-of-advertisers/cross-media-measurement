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
import com.google.protobuf.ByteString
import java.nio.ByteBuffer
import java.util.UUID
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.withContext
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.gcsHadoopConfiguration
import org.wfanet.measurement.edpaggregator.rawimpressions.generationMatchedBlobUri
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
  private val staging: GcsStagingUploads? = null,
) : ImpressionScrubFiles {
  data class ObjectPrefix(val bucket: String, val key: String) {
    init {
      require(bucket.isNotBlank() && key.isNotBlank() && !key.endsWith('/')) {
        "A nonempty and normalized Cloud Storage prefix is required"
      }
    }

    fun contains(id: BlobId): Boolean = id.bucket == bucket && id.name.startsWith(key + "/")

    fun child(name: String) = ObjectPrefix(bucket, key + "/" + name)

    fun toUri(): String = "gs://$bucket/$key"
  }

  data class ProviderStorage(
    val inputs: StagedImpressionScrubIdFile,
    val privateStagingPrefix: ObjectPrefix,
    val raw: RawStorage?,
    val ranks: RankStorage?,
    val archives: ObjectPrefix? = null,
    val managedRaw: ObjectPrefix? = null,
    val identityColumns: Set<String>,
  ) {
    fun admitsRaw(id: BlobId): Boolean =
      raw?.source?.contains(id) == true || managedRaw?.contains(id) == true

    init {
      for (source in listOfNotNull(raw?.source, ranks?.source, managedRaw)) {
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
    parquetStagingDispatcher: CoroutineDispatcher,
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
    val scrubber = ParquetReferenceBucketScrubber(readConf, writeConf, parquetStagingDispatcher)
  }

  class RankStorage(val source: ObjectPrefix, kmsClient: KmsClient, val kekUri: String) {
    val scrubber = EncryptedRankMapScrubber(kmsClient)
  }

  override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
    provider(request.scope).inputs.read(request)

  override suspend fun stageParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion? =
    stageParquet(original, scope, buckets, archived = false, attempt = attempt)

  override suspend fun stageArchivedParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion? =
    stageParquet(original, scope, buckets, archived = true, attempt = attempt)

  override suspend fun isArchivedParquetUnavailable(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
  ): Boolean =
    withContext(Dispatchers.IO) {
      val id = objectId(original)
      val provider = provider(scope)
      require(provider.admitsRaw(id) || provider.archives?.child("raw")?.contains(id) == true) {
        "Raw impressions are outside the provider scope"
      }
      storage.get(BlobId.of(id.bucket, id.name, original.generation)) == null
    }

  private suspend fun stageParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    archived: Boolean,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion? {
    val provider = provider(scope)
    val raw = requireNotNull(provider.raw) { "The DataProvider has no raw impression storage" }
    val id = objectId(original)
    require(provider.admitsRaw(id) || provider.archives?.child("raw")?.contains(id) == true) {
      "Raw impression is outside the DataProvider scope"
    }
    val staged =
      stagingObject(
        attempt.rawStagingPath.fold(provider.privateStagingPrefix, ObjectPrefix::child),
        "parquet",
        ImpressionScrubAttempt.RAW_REPLACEMENT_NAME_PREFIX,
      )
    val uri = uri(staged)
    val pinnedPath = Path(generationMatchedBlobUri(original.uri, original.generation))
    if (
      !raw.scrubber.stage(
        pinnedPath,
        Path(uri),
        scope.column,
        buckets,
        archived,
        attempt.stagingUploads,
        attempt.stagingUploads
          ?.takeIf { it.usesRecoverableSessions }
          ?.let { checkNotNull(staging).parquet(staged, it) },
        identityColumns = provider.identityColumns,
      )
    ) {
      return null
    }
    return stagedVersion(staged)
  }

  override suspend fun stageUnchangedRaw(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion {
    val provider = provider(scope)
    val id = objectId(original)
    require(provider.admitsRaw(id))
    val staged =
      stagingObject(
        attempt.rawStagingPath.fold(provider.privateStagingPrefix, ObjectPrefix::child),
        "parquet",
        ImpressionScrubAttempt.RAW_REPLACEMENT_NAME_PREFIX,
      )
    val generation = original.generation
    val source = BlobId.of(id.bucket, id.name, generation)
    val uploader = checkNotNull(staging)
    val writer = checkNotNull(attempt.stagingUploads)
    val content = flow {
      val buffer = ByteBuffer.allocate(256 * 1024)
      storage.reader(source, Storage.BlobSourceOption.generationMatch(generation)).use {
        while (true) {
          currentCoroutineContext().ensureActive()
          buffer.clear()
          if (it.read(buffer) < 0) break
          buffer.flip()
          if (buffer.hasRemaining()) emit(ByteString.copyFrom(buffer))
        }
      }
    }
    uploader.write(staged, writer, content)
    return withContext(Dispatchers.IO) {
      val expected = checkNotNull(storage.get(source))
      val actual = checkNotNull(storage.get(staged))
      check(
        expected.crc32c != null && expected.crc32c == actual.crc32c && expected.size == actual.size
      ) {
        "The preserved raw replacement differs from its source"
      }
      ScrubObjectVersion(uri(staged), actual.generation)
    }
  }

  override suspend fun hasMatchingBucket(
    original: RawFingerprintSource,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
  ): Boolean {
    val provider = provider(scope)
    val raw = requireNotNull(provider.raw)
    val version = original.version
    require(provider.admitsRaw(objectId(version))) {
      "Raw impressions are outside the provider scope"
    }
    return raw.scrubber.hasMatchingBucket(
      Path(generationMatchedBlobUri(version.uri, version.generation)),
      scope.column,
      buckets,
      original.archived,
    )
  }

  override suspend fun collectRankFingerprints(
    original: RawFingerprintSource,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    userIdColumns: Set<String>,
    emit: (column: String, digest: UserIdDigest) -> Unit,
  ) {
    val provider = provider(scope)
    val raw = requireNotNull(provider.raw)
    val version = original.version
    val id = objectId(version)
    require(provider.admitsRaw(id) || provider.archives?.child("raw")?.contains(id) == true) {
      "Raw impressions are outside the provider scope"
    }
    raw.scrubber.collectRankFingerprints(
      Path(generationMatchedBlobUri(version.uri, version.generation)),
      scope.column,
      buckets,
      userIdColumns,
      original.archived,
      emit,
    )
  }

  override suspend fun stageRankMap(
    original: ScrubRankMap,
    scope: ImpressionScrubScope.ReferenceBuckets,
    fingerprints: Set<UserIdDigest>,
    attempt: ImpressionScrubAttempt,
  ): StagedRankMap? {
    requireNotNull(original.checksum)
    val destination =
      original.version.uri.substringBeforeLast('/') + "/scrubbed-rank-" + UUID.randomUUID()
    return stageRankMap(
      original,
      destination,
      scope,
      fingerprints,
      archived = false,
      attempt = attempt,
    )
  }

  override suspend fun stageArchivedRankMap(
    original: ScrubRankMap,
    destinationUri: String,
    scope: ImpressionScrubScope.ReferenceBuckets,
    fingerprints: Set<UserIdDigest>,
    attempt: ImpressionScrubAttempt,
  ): StagedRankMap? =
    stageRankMap(original, destinationUri, scope, fingerprints, archived = true, attempt = attempt)

  private suspend fun stageRankMap(
    original: ScrubRankMap,
    destinationUri: String,
    scope: ImpressionScrubScope.ReferenceBuckets,
    fingerprints: Set<UserIdDigest>,
    archived: Boolean,
    attempt: ImpressionScrubAttempt,
  ): StagedRankMap? {
    val provider = provider(scope)
    val rank = requireNotNull(provider.ranks) { "Rank-map storage is not configured" }
    val id = objectId(original.version)
    val destination = objectId(destinationUri)
    val rankArchive = provider.archives?.child("ranks")
    if (archived) {
      require(rankArchive != null && rankArchive.contains(destination))
    } else {
      require(rank.source.contains(destination))
    }
    require(rank.source.contains(id) || (archived && rankArchive?.contains(id) == true)) {
      "Rank map is outside the provider scope"
    }
    require(rank.kekUri == original.encryptedDek.kekUri) { "Rank map uses a different EDP key" }
    if (fingerprints.isEmpty()) return null
    val staged =
      stagingObject(
        provider.privateStagingPrefix.child(attempt.operationId).child(attempt.number.toString()),
        "rank",
      )
    val backing = GcsStorageClient(storage, id.bucket)
    val input =
      object : ConditionalOperationStorageClient by backing {
        override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
          check(blobKey == id.name)
          val generation = original.version.generation
          val exact = BlobId.of(id.bucket, id.name, generation)
          val blob =
            withContext(Dispatchers.IO) {
              storage.get(exact, Storage.BlobGetOption.generationMatch(generation))
            } ?: return null
          return object : StorageClient.Blob {
            override val storageClient: StorageClient
              get() = backing

            override val blobKey: String
              get() = id.name

            override val size: Long
              get() = blob.size

            override val createTime
              get() = blob.createTimeOffsetDateTime.toInstant()

            override val updateTime
              get() = blob.updateTimeOffsetDateTime.toInstant()

            override suspend fun delete(): Nothing = error("Rank map input is read-only")

            override fun read() =
              flow {
                  val buffer = ByteBuffer.allocate(256 * 1024)
                  storage.reader(exact, Storage.BlobSourceOption.generationMatch(generation)).use {
                    while (true) {
                      currentCoroutineContext().ensureActive()
                      buffer.clear()
                      if (it.read(buffer) < 0) break
                      buffer.flip()
                      if (buffer.hasRemaining()) emit(ByteString.copyFrom(buffer))
                    }
                  }
                }
                .flowOn(Dispatchers.IO)
          }
        }
      }
    val storageClient = GcsStorageClient(storage, staged.bucket)
    val uploads = attempt.stagingUploads
    val stagingClient =
      if (uploads?.usesRecoverableSessions != true) storageClient
      else
        object : ConditionalOperationStorageClient by storageClient {
          override suspend fun writeBlobIfNotFound(
            blobKey: String,
            content: Flow<ByteString>,
          ): StorageClient.Blob {
            check(blobKey == staged.name)
            checkNotNull(staging).write(staged, uploads, content)
            return checkNotNull(storageClient.getBlob(blobKey)) {
              "A completed rank replacement is missing"
            }
          }
        }
    val checksum =
      rank.scrubber.stage(
        input,
        id.name,
        original.checksum,
        stagingClient,
        staged.name,
        original.encryptedDek,
        fingerprints,
        outputKey = destination.name,
        stagingUploads = uploads?.takeUnless { it.usesRecoverableSessions },
      ) ?: return null
    return StagedRankMap(stagedVersion(staged), checksum, destinationUri)
  }

  private fun provider(scope: ImpressionScrubScope): ProviderStorage =
    requireNotNull(providers[scope.dataProvider]) { "The DataProvider is not configured for scrub" }

  private suspend fun stagedVersion(id: BlobId): ScrubObjectVersion =
    withContext(Dispatchers.IO) {
      val blob =
        checkNotNull(storage.get(id)) { "The verified staged impression object is missing" }
      ScrubObjectVersion(uri(id), blob.generation)
    }

  private fun stagingObject(
    prefix: ObjectPrefix,
    extension: String,
    namePrefix: String = "",
  ): BlobId =
    BlobId.of(prefix.bucket, prefix.key + "/" + namePrefix + UUID.randomUUID() + "." + extension)

  private fun objectId(version: ScrubObjectVersion): BlobId = objectId(version.uri)

  private fun objectId(uri: String): BlobId {
    val location = SelectedStorageClient.parseBlobUri(uri)
    return BlobId.of(location.bucket, location.key)
  }

  private fun uri(id: BlobId): String = "gs://" + id.bucket + "/" + id.name
}
