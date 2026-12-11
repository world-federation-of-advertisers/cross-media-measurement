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
import java.util.UUID
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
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
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionRankScanReceipt
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionRankSourceChunk
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionRankSources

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
class ImpressionDeletionManifests(
  private val storage: Objects,
  private val settleSession: (suspend (StagingUploadSession) -> Unit)? = null,
) {
  interface Objects {
    suspend fun read(key: String): ByteArray?

    /** Checks existence without downloading the object. */
    suspend fun exists(key: String): Boolean = read(key) != null

    /** Writes only if absent. If already present, returns the existing contents. */
    suspend fun create(key: String, value: ByteArray): ByteArray

    /** Lists keys with a strongly consistent view of all writes committed before listing starts. */
    fun listKeys(keyPrefix: String): Flow<String>

    /** Reads the current writer gate without updating it. */
    suspend fun readStagingState(key: String): StagingState?

    /** Applies [update] atomically, retrying it if another attempt updates the same key. */
    suspend fun updateStagingState(
      key: String,
      update: (StagingState) -> StagingState,
    ): StagingState
  }

  /** Tracks writer attempts. Individual uploads are tracked in separate immutable objects. */
  data class StagingState(
    val latestAttempt: Int = 0,
    val outstandingAttempts: Set<Int> = emptySet(),
    val closed: Boolean = false,
    val recoverableAttempts: Set<Int> = emptySet(),
  ) {
    init {
      require(latestAttempt >= 0 && outstandingAttempts.all { it in 1..latestAttempt })
      require(outstandingAttempts.containsAll(recoverableAttempts))
    }
  }

  suspend fun <T> withStagingAttempt(
    plan: SealedPlan,
    batchIndex: Int?,
    attempt: Int,
    rankCleanup: Boolean = false,
    block: suspend (StagingUploads) -> T,
  ): T {
    require(!rankCleanup || batchIndex == null)
    val key =
      if (rankCleanup) "attempt-${plan.attempt}/writers/clean-ranks"
      else stagingKey(plan, batchIndex)
    val uploads =
      if (settleSession == null) StagingUploads()
      else StagingUploads { session -> registerSession(key, attempt, session) }
    val enrolled =
      withContext(NonCancellable) {
        storage.updateStagingState(key) { current ->
          check(!current.closed && attempt > current.latestAttempt) {
            "Deletion staging has already moved past attempt $attempt at $key"
          }
          check(batchIndex != null || current.outstandingAttempts == current.recoverableAttempts) {
            "Deletion pending: finalizer writes at $key have no recoverable upload session"
          }
          current.copy(
            latestAttempt = attempt,
            outstandingAttempts = current.outstandingAttempts + attempt,
            recoverableAttempts =
              if (settleSession == null) current.recoverableAttempts
              else current.recoverableAttempts + attempt,
          )
        }
      }
    try {
      currentCoroutineContext().ensureActive()
      // Advancing the gate prevents an older attempt from authorizing any more writes.
      val previousAttempts = enrolled.recoverableAttempts - attempt
      if (settleSession != null && previousAttempts.isNotEmpty()) {
        settleAttempts(key, previousAttempts)
      }
      val result = block(uploads)
      check(uploads.isSettled) { "Deletion pending: staging writes at $key are not settled" }
      return result
    } finally {
      // Never treat a stopped process as proof that a storage request has finished.
      if (uploads.isSettled) {
        withContext(NonCancellable) {
          storage.updateStagingState(key) { current -> current.withoutAttempt(attempt) }
        }
      }
    }
  }

  /** Prevents further batch sessions and verifies terminal outcomes before staging cleanup. */
  suspend fun closeBatchStaging(plan: SealedPlan, batchIndex: Int) {
    val key = stagingKey(plan, batchIndex)
    val closed =
      storage.updateStagingState(key) {
        check(it.latestAttempt > 0) { "Deletion pending: staging writer record at $key is missing" }
        it.copy(closed = true)
      }
    val state =
      if (settleSession == null || closed.recoverableAttempts.isEmpty()) closed
      else settleAttempts(key, closed.recoverableAttempts)
    check(state.outstandingAttempts.isEmpty()) {
      "Deletion pending: staging writes at $key are not settled: ${state.outstandingAttempts}"
    }
  }

  private suspend fun registerSession(
    key: String,
    attempt: Int,
    session: StagingUploadSession,
  ): suspend () -> Unit {
    val id = UUID.randomUUID().toString()
    val recordKey = sessionPrefix(key, attempt) + id
    val value = "${session.destinationUri}\n${session.sessionUri}".encodeToByteArray()
    check(storage.create(recordKey, value).contentEquals(value))
    // Cleanup closes or advances the gate before listing. Any upload this read permits was
    // recorded before that list; later records cannot authorize an upload.
    val state = storage.readStagingState(key)
    check(
      state != null &&
        !state.closed &&
        state.latestAttempt == attempt &&
        attempt in state.recoverableAttempts
    ) {
      "Deletion staging no longer belongs to this attempt"
    }
    return { recordSettlement(key, attempt, id) }
  }

  private suspend fun settleAttempts(key: String, attempts: Set<Int>): StagingState {
    val settle = checkNotNull(settleSession)
    for (attempt in attempts) {
      val prefix = sessionPrefix(key, attempt)
      storage.listKeys(prefix).collect { recordKey ->
        val id = recordKey.removePrefix(prefix)
        check(SESSION_RECORD_ID.matches(id)) { "Invalid deletion staging session record ID" }
        if (storage.exists(settlementKey(key, attempt, id))) return@collect
        val stored =
          checkNotNull(storage.read(recordKey)) { "Deletion staging session record is missing" }
            .decodeToString()
            .split('\n')
        check(stored.size == 2) { "Invalid deletion staging session record" }
        settle(StagingUploadSession(stored[0], stored[1]))
        recordSettlement(key, attempt, id)
      }
    }
    return storage.updateStagingState(key) { state ->
      attempts.fold(state) { current, attempt -> current.withoutAttempt(attempt) }
    }
  }

  private fun StagingState.withoutAttempt(attempt: Int) =
    copy(
      outstandingAttempts = outstandingAttempts - attempt,
      recoverableAttempts = recoverableAttempts - attempt,
    )

  private fun sessionPrefix(key: String, attempt: Int) = "$key-sessions/$attempt/"

  private fun settlementKey(key: String, attempt: Int, id: String) = "$key-settled/$attempt/$id"

  private suspend fun recordSettlement(key: String, attempt: Int, id: String) {
    check(storage.create(settlementKey(key, attempt, id), byteArrayOf()).isEmpty())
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
        .setClearsAllIdentities(true)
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
    val families = manifest.familiesList.map { it.toFileFamily() }
    check(families.isNotEmpty()) { "A batch manifest must contain at least one object family" }
    return ImpressionScrubBatch(index.toLong(), families)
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

  data class BatchResult(
    val replacements: List<StagedReplacement>,
    val unavailableArchives: Set<ScrubObjectVersion>,
  )

  suspend fun loadReceipt(plan: SealedPlan, batch: ImpressionScrubBatch): List<StagedReplacement>? =
    loadBatchResult(plan, batch)?.replacements

  suspend fun loadRankMatches(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
  ): Set<ScrubObjectVersion>? =
    storage.read(rankScanKey(plan, batch.index.toInt()))?.toRankMatches(batch)

  suspend fun assertPredecessorRankScanned(plan: SealedPlan, index: Int) {
    val predecessor = index - plan.dispatch.maxConcurrentBatches
    if (predecessor >= 0) {
      check(storage.exists(rankScanKey(plan, predecessor))) { "Previous batch has not scanned" }
    }
  }

  suspend fun recordRankMatches(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
    matches: Set<ScrubObjectVersion>,
  ) {
    val index = Math.toIntExact(batch.index)
    check(loadBatch(plan, index) == batch) { "Rank scan does not match the sealed batch" }
    assertPredecessorRankScanned(plan, index)
    val receipt = ImpressionDeletionRankScanReceipt.newBuilder().setIndex(index)
    for (match in matches) {
      receipt.addMatches(
        ImpressionDeletionRankScanReceipt.Match.newBuilder()
          .setUri(match.uri)
          .setGeneration(match.generation)
      )
    }
    val bytes = receipt.build().toByteArray()
    check(bytes.toRankMatches(batch) == matches)
    check(storage.create(rankScanKey(plan, index), bytes).toRankMatches(batch) == matches) {
      "Rank scan retry disagrees with the recorded file versions"
    }
  }

  suspend fun allRankScansComplete(plan: SealedPlan): Boolean {
    val count = plan.dispatch.batchCount
    val firstLaneEnd = count - minOf(plan.dispatch.maxConcurrentBatches, count)
    for (index in firstLaneEnd until count) {
      if (!storage.exists(rankScanKey(plan, index))) return false
    }
    return true
  }

  private fun rankScanKey(plan: SealedPlan, index: Int): String =
    "attempt-${plan.attempt}/rank-scans/$index.pb"

  private fun ByteArray.toRankMatches(batch: ImpressionScrubBatch): Set<ScrubObjectVersion> {
    val receipt = ImpressionDeletionRankScanReceipt.parseFrom(this)
    check(receipt.index.toLong() == batch.index)
    val families = batch.families.associateBy { it.uri }
    return buildSet {
      for (match in receipt.matchesList) {
        val family = checkNotNull(families[match.uri]) { "Rank match is outside the batch" }
        check(
          family.live?.number == match.generation ||
            family.archived.any { it.number == match.generation && !it.isSoftDeleted }
        ) {
          "Rank match is outside the readable batch generations"
        }
        check(add(ScrubObjectVersion(match.uri, match.generation))) { "Duplicate rank match" }
      }
    }
  }

  /** A missing receipt means the batch did not finish. An unavailable archive is not a miss. */
  suspend fun loadBatchResult(plan: SealedPlan, batch: ImpressionScrubBatch): BatchResult? =
    storage.read(receiptKey(plan.attempt, batch.index))?.toBatchResult(batch)

  suspend fun recordReceipt(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
    replacements: List<StagedReplacement>,
    unavailableArchives: Set<ScrubObjectVersion> = emptySet(),
  ): List<StagedReplacement> {
    val index = Math.toIntExact(batch.index)
    check(loadBatch(plan, index) == batch) { "Receipt does not match the sealed batch" }
    assertPredecessorStaged(plan, index)
    validateReceipt(batch, replacements, unavailableArchives)
    val receipt =
      ImpressionDeletionBatchReceipt.newBuilder()
        .setIndex(Math.toIntExact(batch.index))
        .setClearsAllIdentities(true)
    for ((original, staged) in replacements) {
      receipt.addReplacements(
        ImpressionDeletionBatchReceipt.StagedReplacement.newBuilder()
          .setOriginalUri(original.uri)
          .setOriginalGeneration(original.generation)
          .setStagedUri(staged.uri)
          .setStagedGeneration(staged.generation)
      )
    }
    for (unavailable in unavailableArchives) {
      receipt.addUnavailableArchives(
        ImpressionDeletionBatchReceipt.UnavailableArchive.newBuilder()
          .setUri(unavailable.uri)
          .setGeneration(unavailable.generation)
      )
    }
    return storage
      .create(receiptKey(plan.attempt, batch.index), receipt.build().toByteArray())
      .toBatchResult(batch)
      .replacements
  }

  suspend fun assertPredecessorStaged(plan: SealedPlan, index: Int) {
    require(index in 0 until plan.dispatch.batchCount)
    val predecessor = index - plan.dispatch.maxConcurrentBatches
    if (predecessor >= 0) {
      check(hasReceipt(plan, predecessor)) { "Previous batch in this lane has not staged" }
    }
  }

  /**
   * Only the last batch in each lane needs to be checked; receipts require a completed predecessor.
   */
  suspend fun allStaged(plan: SealedPlan): Boolean {
    val count = plan.dispatch.batchCount
    for (index in (count - minOf(plan.dispatch.maxConcurrentBatches, count)) until count) {
      if (!hasReceipt(plan, index)) return false
    }
    return true
  }

  private suspend fun hasReceipt(plan: SealedPlan, index: Int): Boolean {
    val receipt = storage.read(receiptKey(plan.attempt, index.toLong())) ?: return false
    receipt.toReplacements(loadBatch(plan, index))
    return true
  }

  private fun ByteArray.toBatchResult(batch: ImpressionScrubBatch): BatchResult {
    val receipt = ImpressionDeletionBatchReceipt.parseFrom(this)
    check(receipt.index.toLong() == batch.index)
    check(receipt.clearsAllIdentities) {
      "Deletion batch receipt was written without clearing all configured identities"
    }
    val replacements =
      receipt.replacementsList.map {
        StagedReplacement(
          ScrubObjectVersion(it.originalUri, it.originalGeneration),
          ScrubObjectVersion(it.stagedUri, it.stagedGeneration),
        )
      }
    val unavailable =
      receipt.unavailableArchivesList.mapTo(mutableSetOf()) {
        ScrubObjectVersion(it.uri, it.generation)
      }
    check(unavailable.size == receipt.unavailableArchivesCount) { "Duplicate unavailable archive" }
    validateReceipt(batch, replacements, unavailable)
    return BatchResult(replacements, unavailable)
  }

  private fun validateReceipt(
    batch: ImpressionScrubBatch,
    replacements: List<StagedReplacement>,
    unavailableArchives: Set<ScrubObjectVersion>,
  ) {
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
    for (unavailable in unavailableArchives) {
      val family =
        checkNotNull(families[unavailable.uri]) { "Unavailable archive is outside the batch" }
      check(
        unavailable.generation !in family.pinnedArchivedGenerations &&
          family.archived.any { it.number == unavailable.generation && !it.isSoftDeleted } &&
          unavailable !in originals
      ) {
        "Unavailable source must be an unpinned archive without a replacement"
      }
    }
  }

  /**
   * Seals exact inputs before reading Parquet so readers cannot lose an expired source on retry.
   */
  fun rankSources(attempt: Int, sources: Flow<RawFingerprintSource>): Flow<RawFingerprintSource> =
    flow {
      require(attempt > 0)
      val sealed =
        storage.read(RANK_SOURCES)
          ?: run {
            val chunk = ImpressionDeletionRankSourceChunk.newBuilder()
            var count = 0
            suspend fun flush() {
              val contents = chunk.build().toByteArray()
              val stored = storage.create(rankSourceChunkKey(attempt, count), contents)
              check(stored.contentEquals(contents)) {
                "Rank sources changed during the same attempt"
              }
              count = Math.incrementExact(count)
              chunk.clear()
            }
            sources.collect { source ->
              chunk.addSources(
                ImpressionDeletionRankSourceChunk.Source.newBuilder()
                  .setUri(source.version.uri)
                  .setGeneration(source.version.generation)
                  .setArchived(source.archived)
                  .setSoftDeleted(source.isSoftDeleted)
              )
              if (chunk.sourcesCount == INVENTORY_CHUNK_SIZE) flush()
            }
            if (chunk.sourcesCount != 0) flush()
            storage.create(
              RANK_SOURCES,
              ImpressionDeletionRankSources.newBuilder()
                .setAttempt(attempt)
                .setChunkCount(count)
                .build()
                .toByteArray(),
            )
          }
      val snapshot = ImpressionDeletionRankSources.parseFrom(sealed)
      check(snapshot.attempt > 0 && snapshot.chunkCount >= 0) { "Invalid rank source snapshot" }
      for (index in 0 until snapshot.chunkCount) {
        val contents =
          checkNotNull(storage.read(rankSourceChunkKey(snapshot.attempt, index))) {
            "A rank source snapshot chunk is missing"
          }
        val chunk = ImpressionDeletionRankSourceChunk.parseFrom(contents)
        check(chunk.sourcesCount in 1..INVENTORY_CHUNK_SIZE) {
          "Invalid rank source snapshot chunk"
        }
        for (source in chunk.sourcesList) {
          emit(
            RawFingerprintSource(
              ScrubObjectVersion(source.uri, source.generation),
              source.archived,
              isSoftDeleted = source.softDeleted,
            )
          )
        }
      }
    }

  suspend fun rankCleanupComplete(): Boolean = storage.exists(RANKS_COMPLETE)

  suspend fun recordRankCleanupComplete() {
    storage.create(RANKS_COMPLETE, byteArrayOf(1))
  }

  suspend fun sawUnreadableRankSource(): Boolean = storage.exists(UNREADABLE_RANK_SOURCE)

  suspend fun recordUnreadableRankSource() {
    storage.create(UNREADABLE_RANK_SOURCE, byteArrayOf(1))
  }

  private fun ByteArray.toPlan(): SealedPlan {
    val plan = ImpressionDeletionPlanManifest.parseFrom(this)
    check(plan.clearsAllIdentities) {
      "Deletion plan was written without support for clearing all configured identities"
    }
    return SealedPlan(
      plan.plannerAttempt,
      ImpressionDeletionCoordinator.Plan(plan.batchCount, plan.maxConcurrentBatches),
      plan.inventoryChunkCount,
    )
  }

  private fun ImpressionScrubBatch.toManifest(): ImpressionDeletionBatchManifest =
    ImpressionDeletionBatchManifest.newBuilder()
      .setIndex(Math.toIntExact(index))
      .addAllFamilies(families.map { it.toManifest() })
      .build()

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
      .setSizeBytes(sizeBytes)
      .setSoftDeleted(isSoftDeleted)
      .build()

  private fun ImpressionDeletionBatchManifest.Generation.toGeneration() =
    Generation(number, sizeBytes, softDeleted)

  private companion object {
    val SESSION_RECORD_ID = Regex("[a-f0-9-]{36}")

    private const val PLAN = "plan.pb"
    private const val RANKS_COMPLETE = "rank-cleanup-complete.pb"
    private const val RANK_SOURCES = "rank-sources.pb"
    private const val UNREADABLE_RANK_SOURCE = "unreadable-rank-source.pb"
    private const val INVENTORY_CHUNK_SIZE = 500

    private fun inventoryChunkKey(attempt: Int, index: Int) = "attempt-$attempt/inventory/$index.pb"

    private fun rankSourceChunkKey(attempt: Int, index: Int) =
      "attempt-$attempt/rank-sources/$index.pb"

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

  override fun listKeys(keyPrefix: String): Flow<String> =
    flow {
        val root = "${prefix.key}/"
        // Cloud Storage object listings include all successfully created objects before this call.
        for (blob in
          storage
            .list(prefix.bucket, Storage.BlobListOption.prefix(root + keyPrefix))
            .iterateAll()) {
          emit(blob.name.removePrefix(root))
        }
      }
      .flowOn(Dispatchers.IO)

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

  override suspend fun readStagingState(key: String): ImpressionDeletionManifests.StagingState? =
    withContext(Dispatchers.IO) {
      storage.get(id(key))?.let {
        checkNotNull(it.metadata) { "Staging writer metadata is missing" }.toStagingState()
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
        val metadata = buildMap {
          put("latest-attempt", next.latestAttempt.toString())
          put("outstanding-attempts", next.outstandingAttempts.sorted().joinToString(","))
          put("closed", next.closed.toString())
          put("session-record-format", SESSION_RECORD_FORMAT)
          if (next.recoverableAttempts.isNotEmpty()) {
            put("recoverable-attempts", next.recoverableAttempts.sorted().joinToString(","))
          }
        }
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

  private fun Map<String, String?>.toStagingState(): ImpressionDeletionManifests.StagingState {
    val recoverableAttempts =
      get("recoverable-attempts")?.split(',')?.map { it.toInt() }?.toSet().orEmpty()
    val format = get("session-record-format")
    check(
      get("upload-session-ids") == null &&
        (format == SESSION_RECORD_FORMAT || (format == null && recoverableAttempts.isEmpty()))
    ) {
      "Deletion pending: staging uploads use an unsupported record format"
    }
    return ImpressionDeletionManifests.StagingState(
      latestAttempt = checkNotNull(getValue("latest-attempt")).toInt(),
      outstandingAttempts =
        checkNotNull(getValue("outstanding-attempts")).let { attempts ->
          if (attempts.isEmpty()) emptySet() else attempts.split(',').map { it.toInt() }.toSet()
        },
      closed = checkNotNull(getValue("closed")).toBooleanStrict(),
      recoverableAttempts = recoverableAttempts,
    )
  }

  private fun id(key: String) = BlobId.of(prefix.bucket, prefix.key + "/" + key)

  private companion object {
    const val SESSION_RECORD_FORMAT = "per-upload"
  }
}
