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

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Clock
import java.time.Instant
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.withContext
import org.wfanet.measurement.storage.SelectedStorageClient

/**
 * Generation-qualified storage operations for the impression scrub catalog.
 *
 * The catalog must fence the object namespace against all publishers for both operations. It must
 * durably record the staged version before a copy and publish the returned generation to all
 * authoritative readers before purging. A version in use by another registration or operation must
 * remain pinned until those references are removed or advanced.
 */
class GcsImpressionScrubVersions(
  private val storage: Storage,
  private val clock: Clock = Clock.systemUTC(),
) {

  /** Whether an exact source from a batch receipt is still the live object. */
  suspend fun isCurrent(version: ScrubObjectVersion): Boolean =
    withContext(Dispatchers.IO) { storage.get(version.objectId)?.generation == version.generation }

  /**
   * Copies exactly [staged] over the live object if [original] is still the current generation.
   *
   * This method makes no changes to the authoritative EDPA catalog. A caller retrying a lost copy
   * response must reconcile the pending catalog entry before issuing another copy.
   */
  suspend fun publish(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
  ): ScrubObjectVersion =
    withContext(Dispatchers.IO) {
      val destination = original.objectId
      val source = staged.versionId
      require(destination.bucket != source.bucket || destination.name != source.name) {
        "The verified scrub file must be staged under a separate object name"
      }
      val request =
        Storage.CopyRequest.newBuilder()
          .setSource(source)
          .setSourceOptions(Storage.BlobSourceOption.generationMatch(staged.generation))
          .setTarget(destination, Storage.BlobTargetOption.generationMatch(original.generation))
          .build()
      val result = storage.copy(request).result
      check(result.bucket == destination.bucket && result.name == destination.name) {
        "The scrub file was copied to an unexpected object"
      }
      check(result.generation != original.generation) {
        "The scrub copy did not create a new object generation"
      }
      return@withContext ScrubObjectVersion(original.uri, result.generation)
    }

  /**
   * Reconciles a prepared publication after an attempt ended before the catalog commit. Returns
   * null if the original is still live. Otherwise verifies the live bytes against the exact staged
   * generation. An unrelated overwrite never becomes an authorized replacement.
   */
  suspend fun reconcile(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
  ): ScrubObjectVersion? =
    withContext(Dispatchers.IO) {
      val live = checkNotNull(storage.get(original.objectId)) { "The live impression is missing" }
      if (live.generation == original.generation) return@withContext null

      val stagedInfo =
        checkNotNull(storage.get(staged.versionId)) { "The prepared scrub file is missing" }
      check(
        live.size == stagedInfo.size &&
          MessageDigest.isEqual(sha256(live.blobId), sha256(staged.versionId))
      ) {
        "The live impression differs from the prepared scrub file"
      }
      val published = ScrubObjectVersion(original.uri, live.generation)
      checkLiveGeneration(published)
      published
    }

  /** Identifies an in-scope source that is no longer the live upload generation. */
  suspend fun isDisplacedRaw(original: ScrubObjectVersion, cutoff: Instant): Boolean =
    withContext(Dispatchers.IO) {
      val live = storage.get(original.objectId)
      if (live?.generation == original.generation) {
        return@withContext false
      }
      val source = storage.get(original.versionId) ?: return@withContext false
      source.generation == original.generation && !source.isNewerThan(cutoff)
    }

  /** Copies a verified replacement to protected raw storage without modifying the upload URI. */
  suspend fun relocateRaw(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
    destinationUri: String,
    cutoff: Instant,
  ): ScrubObjectVersion =
    withContext(Dispatchers.IO) {
      val destination = objectId(destinationUri)
      check(destinationUri != original.uri && destinationUri != staged.uri)
      val live = storage.get(destination)
      if (live != null) {
        val stagedInfo =
          checkNotNull(storage.get(staged.versionId)) { "The prepared raw replacement is missing" }
        check(
          live.metadata?.get(RAW_RELOCATION_ORIGIN) == rawRelocationOrigin(original) &&
            live.size == stagedInfo.size &&
            MessageDigest.isEqual(sha256(live.blobId), sha256(staged.versionId))
        ) {
          "The managed raw file differs from the prepared replacement"
        }
        return@withContext ScrubObjectVersion(destinationUri, live.generation)
      }
      check(isDisplacedRaw(original, cutoff)) { "The registered raw source is not displaced" }
      writeManagedRaw(
        staged,
        destinationUri,
        mapOf(RAW_RELOCATION_ORIGIN to rawRelocationOrigin(original)),
      )
    }

  private fun rawRelocationOrigin(version: ScrubObjectVersion) =
    "${version.generation}:${version.uri}"

  /** Publishes the verified rank blob at a fresh name without changing the original. */
  suspend fun publishRankReplacement(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
    destinationUri: String,
  ): ScrubObjectVersion =
    withContext(Dispatchers.IO) {
      val destination = rankReplacementId(original, staged, destinationUri)
      checkLiveGeneration(original)
      val request =
        Storage.CopyRequest.newBuilder()
          .setSource(staged.versionId)
          .setSourceOptions(Storage.BlobSourceOption.generationMatch(staged.generation))
          .setTarget(destination, Storage.BlobTargetOption.doesNotExist())
          .build()
      val result = storage.copy(request).result
      check(result.bucket == destination.bucket && result.name == destination.name)
      ScrubObjectVersion(destinationUri, result.generation)
    }

  /** Recovers a lost rank copy acknowledgement using the exact prepared ciphertext. */
  suspend fun reconcileRankReplacement(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
    destinationUri: String,
  ): ScrubObjectVersion? =
    withContext(Dispatchers.IO) {
      val destination = rankReplacementId(original, staged, destinationUri)
      checkLiveGeneration(original)
      val live = storage.get(destination) ?: return@withContext null
      val stagedInfo =
        checkNotNull(storage.get(staged.versionId)) { "The prepared rank file is missing" }
      check(
        live.size == stagedInfo.size &&
          MessageDigest.isEqual(sha256(live.blobId), sha256(staged.versionId))
      ) {
        "The replacement rank file differs from the prepared file"
      }
      val published = ScrubObjectVersion(destinationUri, live.generation)
      checkLiveGeneration(published)
      published
    }

  private fun rankReplacementId(
    original: ScrubObjectVersion,
    staged: ScrubObjectVersion,
    destinationUri: String,
  ): BlobId {
    require(
      destinationUri != original.uri &&
        destinationUri != staged.uri &&
        destinationUri.substringBeforeLast('/') == original.uri.substringBeforeLast('/')
    )
    return objectId(destinationUri)
  }

  /**
   * Removes exact versions under an exclusive replacement staging prefix. The caller must resolve
   * pending publication journal entries before calling this method.
   */
  suspend fun purgeStagedReplacements(prefix: String, throughAttempt: Int): Unit =
    purgeStaging(prefix) { relativeName ->
      val attempt = relativeName.substringBefore('/').toIntOrNull()
      check('/' in relativeName && attempt != null && attempt > 0) {
        "Invalid deletion staging path"
      }
      attempt <= throughAttempt
    }

  /** Deletes the exact replacement namespace of a sealed, fully staged deletion. */
  suspend fun purgeBatchedStaging(prefix: String, maxFilesInParallel: Int) {
    val parent = prefix.substringBeforeLast('/').substringAfterLast('/')
    require(
      parent == "batched" && Regex("del-[a-f0-9]{32}-plan").matches(prefix.substringAfterLast('/'))
    )
    purgeStaging(prefix, maxFilesInParallel) { relativeName ->
      val parts = relativeName.split('/')
      check(
        parts.size == 3 &&
          parts[0].toIntOrNull()?.let { it >= 0 } == true &&
          parts[1].toIntOrNull()?.let { it > 0 } == true &&
          parts[2].endsWith(".parquet")
      ) {
        "Invalid batched deletion staging path"
      }
      true
    }
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  private suspend fun purgeStaging(
    prefix: String,
    maxFilesInParallel: Int = 1,
    includes: (String) -> Boolean,
  ): Unit =
    withContext(Dispatchers.IO) {
      val location = objectId(prefix)
      val objectPrefix = location.name.trimEnd('/') + "/"
      // Earlier workers may already be in this loop when a retry takes over. Their scan
      // can only remove files from this operation through their own attempt.
      fun list(mode: Storage.BlobListOption) =
        storage
          .list(location.bucket, Storage.BlobListOption.prefix(objectPrefix), mode)
          .iterateAll()
          .asSequence()
          .filter { blob ->
            check(blob.bucket == location.bucket && blob.name.startsWith(objectPrefix))
            includes(blob.name.removePrefix(objectPrefix))
          }

      list(Storage.BlobListOption.versions(true))
        .asFlow()
        .flatMapMerge(concurrency = maxFilesInParallel) { candidate ->
          flow {
            ensureActive()
            val generation = requireNotNull(candidate.generation)
            if (!candidate.isHeld()) {
              storage.delete(candidate.blobId, Storage.BlobSourceOption.generationMatch(generation))
            }
            emit(Unit)
          }
        }
        .collect()
      val hasRecoverableCopies = list(Storage.BlobListOption.versions(true)).iterator().hasNext()
      check(!hasRecoverableCopies) {
        "Deletion pending: staged impression replacements remain recoverable"
      }
    }

  /** Copies verified bytes into a new managed raw object. */
  private suspend fun writeManagedRaw(
    staged: ScrubObjectVersion,
    destination: String,
    metadata: Map<String, String>,
  ): ScrubObjectVersion =
    withContext(Dispatchers.IO) {
      val target = objectId(destination)
      val source = staged.versionId
      check(target.bucket != source.bucket || target.name != source.name)
      val sourceInfo = checkNotNull(storage.get(source)) { "Verified raw staging file is missing" }
      val request =
        Storage.CopyRequest.newBuilder()
          .setSource(source)
          .setSourceOptions(Storage.BlobSourceOption.generationMatch(staged.generation))
          .setTarget(
            BlobInfo.newBuilder(target).setMetadata(metadata).build(),
            Storage.BlobTargetOption.generationMatch(0L),
          )
          .build()
      val result = storage.copy(request).result
      check(result.bucket == target.bucket && result.name == target.name)
      val checksum = checkNotNull(sourceInfo.crc32c) { "Raw staging file has no checksum" }
      check(result.size == sourceInfo.size && result.crc32c == checksum) {
        "Managed raw file does not match its verified staging file"
      }
      val saved = ScrubObjectVersion(destination, result.generation)
      checkLiveGeneration(saved)
      saved
    }

  private suspend fun sha256(id: BlobId): ByteArray =
    withContext(Dispatchers.IO) {
      val digest = MessageDigest.getInstance("SHA-256")
      val buffer = ByteBuffer.allocate(256 * 1024)
      storage.reader(id, Storage.BlobSourceOption.generationMatch()).use { reader ->
        while (true) {
          ensureActive()
          buffer.clear()
          if (reader.read(buffer) < 0) break
          buffer.flip()
          digest.update(buffer)
        }
      }
      digest.digest()
    }

  private fun Blob.isNewerThan(cutoff: Instant): Boolean =
    createTimeOffsetDateTime?.toInstant()?.isAfter(cutoff) == true

  private fun Blob.isHeld(): Boolean {
    val now = clock.instant()
    return temporaryHold == true ||
      eventBasedHold == true ||
      retentionExpirationTimeOffsetDateTime?.toInstant()?.isAfter(now) == true ||
      retention?.retainUntilTime?.toInstant()?.isAfter(now) == true
  }

  private fun checkLiveGeneration(active: ScrubObjectVersion) {
    val live =
      storage.get(active.objectId, Storage.BlobGetOption.generationMatch(active.generation))
    check(live?.generation == active.generation) {
      "The current impression generation changed during scrub"
    }
  }

  private fun objectId(uri: String): BlobId {
    val location = SelectedStorageClient.parseBlobUri(uri)
    return BlobId.of(location.bucket, location.key)
  }

  private val ScrubObjectVersion.objectId: BlobId
    get() = objectId(uri)

  private val ScrubObjectVersion.versionId: BlobId
    get() = objectId.let { BlobId.of(it.bucket, it.name, generation) }
}

private const val RAW_RELOCATION_ORIGIN = "edpa-raw-relocation-origin"
