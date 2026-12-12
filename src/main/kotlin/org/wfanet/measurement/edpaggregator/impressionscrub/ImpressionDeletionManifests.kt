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
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import java.time.LocalDate
import java.util.Properties
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.withContext
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubAttempt.StagingUploads
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchManifest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchManifest.FileFamily
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchReceipt
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionInventoryChunk
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionPlanManifest

data class ImpressionDeletionBatchConfiguration(
  val limits: ImpressionScrubBatchLimits = ImpressionScrubBatchLimits(),
  val maxConcurrentBatches: Int = 10,
) {
  init {
    require(maxConcurrentBatches > 0) { "max-concurrent-batches must be a positive integer" }
  }

  companion object {
    fun fromProperties(properties: Properties): ImpressionDeletionBatchConfiguration {
      val raw = properties.getProperty("max-concurrent-batches")
      val maxConcurrent =
        if (raw == null) 10
        else
          requireNotNull(raw.trim().toIntOrNull()) {
            "max-concurrent-batches must be a positive integer"
          }
      return ImpressionDeletionBatchConfiguration(
        ImpressionScrubBatchLimits.fromProperties(properties),
        maxConcurrent,
      )
    }
  }
}

/** Stores a bounded batch plan and its completion receipts in an EDP-private namespace. */
class ImpressionDeletionManifests(private val storage: Objects) {
  interface Objects {
    suspend fun read(key: String): ByteArray?

    /** Checks existence without downloading the object. */
    suspend fun exists(key: String): Boolean = read(key) != null

    /** Writes only if absent. If already present, returns the existing contents. */
    suspend fun create(key: String, value: ByteArray): ByteArray

    /** Applies [update] atomically, retrying it if another attempt updates the same key. */
    suspend fun updateStagingState(
      key: String,
      update: (StagingState) -> StagingState,
    ): StagingState
  }

  /** A durable registration is retained until this attempt's writes are acknowledged. */
  data class StagingState(
    val latestAttempt: Int = 0,
    val outstandingAttempts: Set<Int> = emptySet(),
    val closed: Boolean = false,
  ) {
    init {
      require(latestAttempt >= 0 && outstandingAttempts.all { it in 1..latestAttempt })
    }
  }

  suspend fun <T> withStagingAttempt(
    plan: SealedPlan,
    batchIndex: Int?,
    attempt: Int,
    block: suspend (StagingUploads) -> T,
  ): T {
    val key = stagingKey(plan, batchIndex)
    val uploads = StagingUploads()
    withContext(NonCancellable) {
      storage.updateStagingState(key) { current ->
        check(!current.closed && attempt > current.latestAttempt) {
          "Deletion staging has already moved past attempt $attempt at $key"
        }
        // Batch attempts may prepare in parallel; only one finalizer may write at a time.
        check(batchIndex != null || current.outstandingAttempts.isEmpty()) {
          "Deletion pending: finalizer writes at $key are not settled: ${current.outstandingAttempts}"
        }
        current.copy(
          latestAttempt = attempt,
          outstandingAttempts = current.outstandingAttempts + attempt,
        )
      }
    }
    try {
      currentCoroutineContext().ensureActive()
      val result = block(uploads)
      check(uploads.isSettled) { "Deletion pending: staging writes at $key are not settled" }
      return result
    } finally {
      // Cleanup of a cancelled attempt must itself survive local cancellation. An unknown
      // storage outcome is never converted to a settled attempt by cancellation or timeout.
      if (uploads.isSettled) {
        withContext(NonCancellable) {
          storage.updateStagingState(key) { current ->
            current.copy(outstandingAttempts = current.outstandingAttempts - attempt)
          }
        }
      }
    }
  }

  /** Prevents any new batch writers; every previously registered writer must have settled. */
  suspend fun closeBatchStaging(plan: SealedPlan, batchIndex: Int) {
    val key = stagingKey(plan, batchIndex)
    val state =
      storage.updateStagingState(key) {
        check(it.latestAttempt > 0) { "Deletion pending: staging writer record at $key is missing" }
        it.copy(closed = true)
      }
    check(state.outstandingAttempts.isEmpty()) {
      "Deletion pending: staging writes at $key are not settled: ${state.outstandingAttempts}"
    }
  }

  private fun stagingKey(plan: SealedPlan, batchIndex: Int?): String {
    require(batchIndex == null || batchIndex in 0 until plan.dispatch.batchCount)
    return "attempt-${plan.attempt}/writers/${batchIndex?.toString() ?: "apply"}"
  }

  data class StagedReplacement(val original: ScrubObjectVersion, val staged: ScrubObjectVersion) {
    init {
      require(original.uri != staged.uri) { "A staged replacement must use a separate object" }
    }
  }

  data class SealedPlan(
    val attempt: Int,
    val dispatch: ImpressionDeletionCoordinator.Plan,
    val inventoryChunkCount: Int,
  ) {
    init {
      require(attempt > 0 && inventoryChunkCount >= 0)
      require((dispatch.batchCount == 0) == (inventoryChunkCount == 0))
    }
  }

  data class IndexedFamily(val family: ImpressionScrubFileFamily, val batchIndex: Int)

  /** Lists and validates the complete inventory before publishing the sealed plan. */
  suspend fun seal(
    attempt: Int,
    config: ImpressionDeletionBatchConfiguration,
    inventory: Flow<ImpressionScrubFileFamily>,
    keepArchives: Boolean = true,
  ): SealedPlan {
    getPlan()?.let {
      return it
    }
    require(attempt > 0)
    var batchCount = 0
    var chunkCount = 0
    val chunk = ArrayList<IndexedFamily>(INVENTORY_CHUNK_SIZE)
    suspend fun writeChunk() {
      val encoded =
        ImpressionDeletionInventoryChunk.newBuilder()
          .setIndex(chunkCount)
          .addAllFamilies(
            chunk.map {
              ImpressionDeletionInventoryChunk.IndexedFamily.newBuilder()
                .setFamily(it.family.toManifest())
                .setBatchIndex(it.batchIndex)
                .build()
            }
          )
          .build()
          .toByteArray()
      val previous = storage.create(inventoryChunkKey(attempt, chunkCount), encoded)
      check(previous.contentEquals(encoded)) {
        "Inventory changed during the same planning attempt"
      }
      chunkCount = Math.incrementExact(chunkCount)
      chunk.clear()
    }
    ImpressionScrubBatchPlanner(config.limits, keepArchives)
      .plan(inventory) { family, index ->
        chunk += IndexedFamily(family, Math.toIntExact(index))
        if (chunk.size == INVENTORY_CHUNK_SIZE) writeChunk()
      }
      .collect { batch ->
        val encoded = batch.toManifest().toByteArray()
        val recorded = storage.create(batchKey(attempt, Math.toIntExact(batch.index)), encoded)
        check(recorded.contentEquals(encoded)) {
          "Inventory changed during the same planning attempt"
        }
        batchCount = Math.incrementExact(batchCount)
      }
    if (chunk.isNotEmpty()) writeChunk()
    val plan =
      ImpressionDeletionPlanManifest.newBuilder()
        .setPlannerAttempt(attempt)
        .setBatchCount(batchCount)
        .setMaxConcurrentBatches(config.maxConcurrentBatches)
        .setInventoryChunkCount(chunkCount)
        .build()
    return storage.create(PLAN, plan.toByteArray()).toPlan()
  }

  suspend fun getPlan(): SealedPlan? = storage.read(PLAN)?.toPlan()

  suspend fun loadBatch(plan: SealedPlan, index: Int): ImpressionScrubBatch {
    require(index in 0 until plan.dispatch.batchCount)
    val manifest =
      ImpressionDeletionBatchManifest.parseFrom(
        checkNotNull(storage.read(batchKey(plan.attempt, index))) { "A batch manifest is missing" }
      )
    check(manifest.index == index)
    val date =
      if (manifest.hasEventEpochDay()) LocalDate.ofEpochDay(manifest.eventEpochDay) else null
    val families = manifest.familiesList.map { it.toFileFamily() }
    check(families.isNotEmpty() && families.all { it.eventDate == date }) {
      "A batch manifest must contain files from one day"
    }
    return ImpressionScrubBatch(index.toLong(), date, families)
  }

  /** Replays the original inventory without building a provider-wide in-memory map. */
  fun baseline(plan: SealedPlan): Flow<ImpressionScrubFileFamily> =
    indexedBaseline(plan).map { it.family }

  fun indexedBaseline(plan: SealedPlan): Flow<IndexedFamily> = flow {
    for (index in 0 until plan.inventoryChunkCount) {
      val chunk =
        ImpressionDeletionInventoryChunk.parseFrom(
          checkNotNull(storage.read(inventoryChunkKey(plan.attempt, index))) {
            "A deletion inventory chunk is missing"
          }
        )
      check(chunk.index == index && chunk.familiesCount in 1..INVENTORY_CHUNK_SIZE)
      for (family in chunk.familiesList) {
        check(family.hasFamily() && family.batchIndex in 0 until plan.dispatch.batchCount)
        emit(IndexedFamily(family.family.toFileFamily(), family.batchIndex))
      }
    }
  }

  /** Returns null when the batch has not been checked, or an empty list when no rows matched. */
  suspend fun loadReceipt(plan: SealedPlan, batch: ImpressionScrubBatch): List<StagedReplacement>? =
    storage.read(receiptKey(plan.attempt, batch.index))?.toReplacements(batch)

  suspend fun recordReceipt(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
    replacements: List<StagedReplacement>,
  ): List<StagedReplacement> {
    val index = Math.toIntExact(batch.index)
    check(loadBatch(plan, index) == batch) { "Receipt does not match the sealed batch" }
    checkPredecessor(plan, index) { hasValidReceipt(plan, it) }
    validateReceipt(batch, replacements)
    val receipt = ImpressionDeletionBatchReceipt.newBuilder().setIndex(Math.toIntExact(batch.index))
    for ((original, staged) in replacements) {
      receipt.addReplacements(
        ImpressionDeletionBatchReceipt.StagedReplacement.newBuilder()
          .setOriginalUri(original.uri)
          .setOriginalGeneration(original.generation)
          .setStagedUri(staged.uri)
          .setStagedGeneration(staged.generation)
      )
    }
    return storage
      .create(receiptKey(plan.attempt, batch.index), receipt.build().toByteArray())
      .toReplacements(batch)
  }

  /** Checks for a predecessor before opening any files. Receipt creation validates its contents. */
  suspend fun assertPredecessorStaged(plan: SealedPlan, index: Int) {
    checkPredecessor(plan, index) { storage.exists(receiptKey(plan.attempt, it.toLong())) }
  }

  private suspend fun checkPredecessor(
    plan: SealedPlan,
    index: Int,
    hasReceipt: suspend (Int) -> Boolean,
  ) {
    require(index in 0 until plan.dispatch.batchCount)
    val predecessor = index - plan.dispatch.maxConcurrentBatches
    if (predecessor >= 0) {
      check(hasReceipt(predecessor)) { "Previous batch in this lane has not staged" }
    }
  }

  /**
   * Only the last batch in each lane needs to be checked; receipts require a completed predecessor.
   */
  suspend fun allStaged(plan: SealedPlan): Boolean {
    val count = plan.dispatch.batchCount
    for (index in (count - minOf(plan.dispatch.maxConcurrentBatches, count)) until count) {
      if (!hasValidReceipt(plan, index)) return false
    }
    return true
  }

  private suspend fun hasValidReceipt(plan: SealedPlan, index: Int): Boolean {
    val receipt = storage.read(receiptKey(plan.attempt, index.toLong())) ?: return false
    receipt.toReplacements(loadBatch(plan, index))
    return true
  }

  private fun ByteArray.toReplacements(batch: ImpressionScrubBatch): List<StagedReplacement> {
    val receipt = ImpressionDeletionBatchReceipt.parseFrom(this)
    check(receipt.index.toLong() == batch.index)
    val replacements =
      receipt.replacementsList.map {
        StagedReplacement(
          ScrubObjectVersion(it.originalUri, it.originalGeneration),
          ScrubObjectVersion(it.stagedUri, it.stagedGeneration),
        )
      }
    validateReceipt(batch, replacements)
    return replacements
  }

  private fun validateReceipt(batch: ImpressionScrubBatch, replacements: List<StagedReplacement>) {
    val families = batch.families.associateBy { it.uri }
    val originals = HashSet<ScrubObjectVersion>()
    for ((original, _) in replacements) {
      val family = checkNotNull(families[original.uri]) { "Replacement is outside the batch" }
      check(
        family.live?.number == original.generation ||
          family.archived.any { it.number == original.generation && !it.isSoftDeleted }
      ) {
        "Replacement does not match a readable source generation"
      }
      check(originals.add(original)) { "Duplicate replacement in the batch" }
    }
  }

  private fun ByteArray.toPlan(): SealedPlan {
    val plan = ImpressionDeletionPlanManifest.parseFrom(this)
    return SealedPlan(
      plan.plannerAttempt,
      ImpressionDeletionCoordinator.Plan(plan.batchCount, plan.maxConcurrentBatches),
      plan.inventoryChunkCount,
    )
  }

  private fun ImpressionScrubBatch.toManifest(): ImpressionDeletionBatchManifest {
    val manifest = ImpressionDeletionBatchManifest.newBuilder().setIndex(Math.toIntExact(index))
    eventDate?.let { manifest.eventEpochDay = it.toEpochDay() }
    return manifest.addAllFamilies(families.map { it.toManifest() }).build()
  }

  private fun ImpressionScrubFileFamily.toManifest(): FileFamily {
    val file = FileFamily.newBuilder().setUri(uri)
    eventDate?.let { file.eventEpochDay = it.toEpochDay() }
    live?.let { file.setLive(it.toManifest()) }
    file.addAllArchived(archived.map { it.toManifest() })
    file.addAllPinnedArchivedGenerations(pinnedArchivedGenerations.sorted())
    return file.build()
  }

  private fun FileFamily.toFileFamily() =
    ImpressionScrubFileFamily(
      uri,
      if (hasEventEpochDay()) LocalDate.ofEpochDay(eventEpochDay) else null,
      if (hasLive()) live.toGeneration() else null,
      archivedList.map { it.toGeneration() },
      pinnedArchivedGenerationsList.toSet(),
    )

  private fun Generation.toManifest(): ImpressionDeletionBatchManifest.Generation =
    ImpressionDeletionBatchManifest.Generation.newBuilder()
      .setNumber(number)
      .setSoftDeleted(isSoftDeleted)
      .build()

  private fun ImpressionDeletionBatchManifest.Generation.toGeneration() =
    Generation(number, sizeBytes = null, isSoftDeleted = softDeleted)

  private companion object {
    private const val PLAN = "plan.pb"
    private const val INVENTORY_CHUNK_SIZE = 500

    private fun inventoryChunkKey(attempt: Int, index: Int) = "attempt-$attempt/inventory/$index.pb"

    private fun batchKey(attempt: Int, index: Int) = "attempt-$attempt/batches/$index.pb"

    private fun receiptKey(attempt: Int, index: Long) = "attempt-$attempt/receipts/$index.pb"
  }
}

/** Uses create-if-absent on an EDP's private staging bucket. */
class GcsImpressionDeletionManifestObjects(
  private val storage: Storage,
  private val prefix: ObjectPrefix,
) : ImpressionDeletionManifests.Objects {
  override suspend fun read(key: String): ByteArray? =
    withContext(Dispatchers.IO) { storage.get(id(key))?.let { storage.readAllBytes(it.blobId) } }

  override suspend fun exists(key: String): Boolean =
    withContext(Dispatchers.IO) { storage.get(id(key)) != null }

  override suspend fun create(key: String, value: ByteArray): ByteArray =
    withContext(Dispatchers.IO) {
      try {
        storage.create(
          BlobInfo.newBuilder(id(key)).setContentType("application/x-protobuf").build(),
          value,
          Storage.BlobTargetOption.doesNotExist(),
        )
        value
      } catch (e: StorageException) {
        if (e.code != 412) throw e
        checkNotNull(read(key)) { "An existing manifest disappeared" }
      }
    }

  override suspend fun updateStagingState(
    key: String,
    update: (ImpressionDeletionManifests.StagingState) -> ImpressionDeletionManifests.StagingState,
  ): ImpressionDeletionManifests.StagingState =
    withContext(Dispatchers.IO) {
      val id = id(key)
      while (true) {
        ensureActive()
        val blob = storage.get(id)
        val current =
          if (blob == null) ImpressionDeletionManifests.StagingState()
          else checkNotNull(blob.metadata) { "Staging writer metadata is missing" }.toStagingState()
        val next = update(current)
        if (next == current) return@withContext current
        val metadata =
          mapOf(
            "latest-attempt" to next.latestAttempt.toString(),
            "outstanding-attempts" to next.outstandingAttempts.sorted().joinToString(","),
            "closed" to next.closed.toString(),
          )
        try {
          if (blob == null) {
            storage.create(
              BlobInfo.newBuilder(id).setMetadata(metadata).build(),
              byteArrayOf(),
              Storage.BlobTargetOption.doesNotExist(),
            )
          } else {
            // Updating only metadata avoids creating more object versions in a versioned bucket.
            storage.update(
              blob.toBuilder().setMetadata(metadata).build(),
              Storage.BlobTargetOption.generationMatch(),
              Storage.BlobTargetOption.metagenerationMatch(),
            )
          }
          return@withContext next
        } catch (e: StorageException) {
          if (e.code != 412) throw e
        }
      }
      error("Unreachable")
    }

  private fun Map<String, String?>.toStagingState() =
    ImpressionDeletionManifests.StagingState(
      latestAttempt = checkNotNull(getValue("latest-attempt")).toInt(),
      outstandingAttempts =
        checkNotNull(getValue("outstanding-attempts")).let { attempts ->
          if (attempts.isEmpty()) emptySet() else attempts.split(',').map { it.toInt() }.toSet()
        },
      closed = checkNotNull(getValue("closed")).toBooleanStrict(),
    )

  private fun id(key: String) = BlobId.of(prefix.bucket, prefix.key + "/" + key)
}
