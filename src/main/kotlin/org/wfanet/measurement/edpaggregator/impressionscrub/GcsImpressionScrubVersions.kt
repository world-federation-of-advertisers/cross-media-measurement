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
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Clock
import java.time.Duration
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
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
  // Only admit buckets independently verified to have no recoverable soft-deleted objects.
  private val verifiedNoSoftDeletedCopies: Set<String> = emptySet(),
) {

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
      check(storage.get(destination.bucket)?.versioningEnabled() == true) {
        "Object Versioning is required on the publication destination bucket"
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

  /**
   * Deletes noncurrent, unpinned versions of exactly [active]'s object.
   *
   * Returns the number of older generations still recoverable, including versions that remain
   * pinned, versions under a hold, and soft-deleted versions. Failures to determine object state
   * are surfaced to the caller so an incomplete purge cannot be declared complete.
   */
  suspend fun purgeRetired(active: ScrubObjectVersion, pinnedGenerations: Set<Long>): Long =
    purgeRetired(active.objectId, active.generation, pinnedGenerations)

  /**
   * Deletes unpinned versions of an object family that the fenced catalog says has no live file.
   */
  suspend fun purgeRetiredOnly(uri: String, pinnedGenerations: Set<Long>): Long =
    purgeRetired(objectId(uri), null, pinnedGenerations)

  private suspend fun purgeRetired(
    target: BlobId,
    activeGeneration: Long?,
    pinnedGenerations: Set<Long>,
  ): Long =
    withContext(Dispatchers.IO) {
      fun checkCurrent() {
        if (activeGeneration == null) {
          check(storage.get(target) == null) {
            "An impression expected to have no live generation is current"
          }
        } else {
          val live = storage.get(target, Storage.BlobGetOption.generationMatch(activeGeneration))
          check(live?.generation == activeGeneration) {
            "The current impression generation changed during scrub"
          }
        }
      }

      checkCurrent()
      for (candidate in listExact(target, Storage.BlobListOption.versions(true))) {
        ensureActive()
        val generation = requireNotNull(candidate.generation)
        if (generation == activeGeneration || generation in pinnedGenerations) continue
        if (candidate.isHeld()) continue
        // Never send a name-only deletion or rely on the relative order of GCS generation IDs.
        checkCurrent()
        storage.delete(candidate.blobId, Storage.BlobSourceOption.generationMatch(generation))
      }
      checkCurrent()
      val recoverable = mutableSetOf<Long>()
      for (candidate in listExact(target, Storage.BlobListOption.versions(true))) {
        ensureActive()
        val generation = requireNotNull(candidate.generation)
        if (generation != activeGeneration) recoverable.add(generation)
      }
      recoverable.addAll(readSoftDeletedGenerations(target))
      checkCurrent()
      recoverable.size.toLong()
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

  private fun readSoftDeletedGenerations(id: BlobId): Set<Long> =
    try {
      listExact(id, Storage.BlobListOption.softDeleted(true))
        .map { requireNotNull(it.generation) }
        .toSet()
    } catch (e: StorageException) {
      // GCS returns 400 if there is no soft delete policy. Disabling a formerly active
      // policy does not immediately erase objects already in soft delete.
      if (e.code != 400 || !storage.canSkipSoftDeletedList(id.bucket, verifiedNoSoftDeletedCopies))
        throw e
      emptySet()
    }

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

  private fun listExact(id: BlobId, mode: Storage.BlobListOption): Sequence<Blob> =
    storage
      .list(id.bucket, Storage.BlobListOption.prefix(id.name), mode)
      .iterateAll()
      .asSequence()
      .filter { it.name == id.name }

  private fun objectId(uri: String): BlobId {
    val location = SelectedStorageClient.parseBlobUri(uri)
    return BlobId.of(location.bucket, location.key)
  }

  private val ScrubObjectVersion.objectId: BlobId
    get() = objectId(uri)

  private val ScrubObjectVersion.versionId: BlobId
    get() = objectId.let { BlobId.of(it.bucket, it.name, generation) }
}

/**
 * Checks whether a bucket with independently verified history currently has soft delete disabled.
 * Turning off the policy does not remove any copies that were already soft-deleted.
 */
fun Storage.canSkipSoftDeletedList(
  bucketName: String,
  verifiedNoSoftDeletedCopies: Set<String>,
): Boolean {
  if (bucketName !in verifiedNoSoftDeletedCopies) return false
  val bucket = get(bucketName) ?: return false
  val policy = bucket.softDeletePolicy ?: return true
  return policy.retentionDuration == Duration.ZERO
}
