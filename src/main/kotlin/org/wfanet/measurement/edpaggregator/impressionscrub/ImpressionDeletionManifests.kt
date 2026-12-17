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
import java.security.MessageDigest
import java.util.Properties
import java.util.UUID
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.withContext
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubAttempt.StagingUploads
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchManifest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionBatchReceipt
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
    allowUnsettledResult: (T) -> Boolean = { false },
    block: suspend (StagingUploads) -> T,
  ): T =
    withWriterAttempt(
      stagingKey(plan, batchIndex),
      attempt,
      batchIndex == null,
      allowUnsettledResult,
      block,
    )

  suspend fun <T> withRankStagingAttempt(attempt: Int, block: suspend (StagingUploads) -> T): T =
    withWriterAttempt("writers/clean-ranks", attempt, true, { false }, block)

  private suspend fun <T> withWriterAttempt(
    key: String,
    attempt: Int,
    requireRecoverablePriorWrites: Boolean,
    allowUnsettledResult: (T) -> Boolean,
    block: suspend (StagingUploads) -> T,
  ): T {
    val uploads =
      if (settleSession == null) StagingUploads()
      else StagingUploads { session -> registerSession(key, attempt, session) }
    val enrolled =
      withContext(NonCancellable) {
        storage.updateStagingState(key) { current ->
          check(!current.closed && attempt > current.latestAttempt) {
            "Deletion staging has already moved past attempt $attempt at $key"
          }
          check(
            !requireRecoverablePriorWrites ||
              current.outstandingAttempts == current.recoverableAttempts
          ) {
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
      check(uploads.isSettled || allowUnsettledResult(result)) {
        "Deletion pending: staging writes at $key are not settled"
      }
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

  data class SealedPlan(val attempt: Int, val dispatch: ImpressionDeletionCoordinator.Plan) {
    init {
      require(attempt > 0)
    }
  }

  /** Publishes the plan only after all exact batches have been saved. */
  suspend fun seal(
    attempt: Int,
    config: ImpressionDeletionBatchConfiguration,
    inventory: Flow<RegisteredImpressionFile>,
  ): SealedPlan {
    getPlan()?.let {
      return it
    }
    require(attempt > 0)
    var batchCount = 0
    ImpressionScrubBatchPlanner(config.limits).plan(inventory).collect { batch ->
      val encoded = batch.toManifest().toByteArray()
      val recorded = storage.create(batchKey(attempt, Math.toIntExact(batch.index)), encoded)
      check(recorded.contentEquals(encoded)) {
        "Inventory changed during the same planning attempt"
      }
      batchCount = Math.incrementExact(batchCount)
    }
    val plan =
      ImpressionDeletionPlanManifest.newBuilder()
        .setPlannerAttempt(attempt)
        .setBatchCount(batchCount)
        .setMaxConcurrentBatches(config.maxConcurrentBatches)
        .setRegisteredInventory(
          ImpressionDeletionPlanManifest.RegisteredInventory.getDefaultInstance()
        )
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
    val files = manifest.filesList.map { ScrubObjectVersion(it.uri, it.generation) }
    check(files.isNotEmpty()) { "A batch manifest must contain at least one registered file" }
    return ImpressionScrubBatch(index.toLong(), files)
  }

  data class BatchProgress(
    val replacements: List<StagedReplacement>,
    val failedFiles: Set<ScrubObjectVersion>,
  )

  suspend fun loadProgress(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
    throughAttempt: Int,
  ): BatchProgress? {
    if (throughAttempt <= 0) return null
    val prefix = progressPrefix(plan.attempt, batch.index)
    var latest = 0
    storage.listKeys(prefix).collect { key ->
      val attempt = key.removePrefix(prefix).removeSuffix(".pb").toInt()
      if (attempt > latest && attempt <= throughAttempt) latest = attempt
    }
    if (latest == 0) return null
    val bytes = checkNotNull(storage.read("$prefix$latest.pb"))
    val progress = ImpressionDeletionBatchReceipt.parseFrom(bytes).toProgress(batch)
    check(progress.failedFiles.isNotEmpty()) { "A partial receipt must identify outstanding files" }
    return progress
  }

  suspend fun recordProgress(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
    attempt: Int,
    replacements: List<StagedReplacement>,
    failedFiles: Set<ScrubObjectVersion>,
  ) {
    check(failedFiles.isNotEmpty())
    val receipt = batchReceipt(batch, replacements, failedFiles)
    receipt.toProgress(batch)
    val key = progressPrefix(plan.attempt, batch.index) + "$attempt.pb"
    val previous = storage.create(key, receipt.toByteArray())
    check(ImpressionDeletionBatchReceipt.parseFrom(previous) == receipt) {
      "A deletion attempt already recorded different progress"
    }
  }

  /** A receipt exists only after all exact generations in the batch have been checked. */
  suspend fun loadReceipt(plan: SealedPlan, batch: ImpressionScrubBatch): List<StagedReplacement>? =
    storage.read(receiptKey(plan.attempt, batch.index))?.toReplacements(batch)

  suspend fun recordReceipt(
    plan: SealedPlan,
    batch: ImpressionScrubBatch,
    replacements: List<StagedReplacement>,
  ): List<StagedReplacement> {
    val index = Math.toIntExact(batch.index)
    check(loadBatch(plan, index) == batch) { "Receipt does not match the sealed batch" }
    checkPredecessor(plan, index) {
      hasValidReceipt(plan, it) || loadProgress(plan, loadBatch(plan, it), Int.MAX_VALUE) != null
    }
    validateReceipt(batch, replacements)
    return storage
      .create(
        receiptKey(plan.attempt, batch.index),
        batchReceipt(batch, replacements).toByteArray(),
      )
      .toReplacements(batch)
  }

  private fun batchReceipt(
    batch: ImpressionScrubBatch,
    replacements: List<StagedReplacement>,
    failedFiles: Set<ScrubObjectVersion> = emptySet(),
  ): ImpressionDeletionBatchReceipt {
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
    for (failed in failedFiles) {
      receipt.addFailedFiles(
        ImpressionDeletionBatchManifest.RegisteredFile.newBuilder()
          .setUri(failed.uri)
          .setGeneration(failed.generation)
      )
    }
    return receipt.build()
  }

  /** A predecessor can hand off to the next batch after recording partial progress. */
  suspend fun assertPredecessorRecorded(plan: SealedPlan, index: Int) {
    checkPredecessor(plan, index) {
      storage.exists(receiptKey(plan.attempt, it.toLong())) ||
        storage.listKeys(progressPrefix(plan.attempt, it.toLong())).firstOrNull() != null
    }
  }

  private suspend fun checkPredecessor(
    plan: SealedPlan,
    index: Int,
    hasReceipt: suspend (Int) -> Boolean,
  ) {
    require(index in 0 until plan.dispatch.batchCount)
    val predecessor = index - plan.dispatch.maxConcurrentBatches
    if (predecessor >= 0) {
      check(hasReceipt(predecessor)) { "Previous batch in this lane is incomplete" }
    }
  }

  suspend fun rankCleanupComplete(): Boolean = storage.exists(RANKS_COMPLETE)

  /** Persists verified rank cleanup before its Metadata Storage checkpoint is advanced. */
  suspend fun recordRankCleanupComplete() {
    storage.create(RANKS_COMPLETE, byteArrayOf())
  }

  /** A lane can finish even if an earlier batch still has outstanding files. */
  suspend fun allStaged(plan: SealedPlan): Boolean {
    val count = plan.dispatch.batchCount
    for (index in (count - minOf(plan.dispatch.maxConcurrentBatches, count)) until count) {
      if (!hasValidReceipt(plan, index)) return false
    }
    if (count <= plan.dispatch.maxConcurrentBatches) return true
    val prefix = receiptPrefix(plan.attempt)
    var completed = 0
    storage.listKeys(prefix).collect { key ->
      val index = key.removePrefix(prefix).removeSuffix(".pb").toLong()
      check(key == receiptKey(plan.attempt, index) && index in 0 until count.toLong())
      completed++
    }
    return completed == count
  }

  suspend fun checkedLateFile(version: ScrubObjectVersion): Boolean =
    storage.exists(lateNoMatchKey(version))

  suspend fun recordLateNoMatch(version: ScrubObjectVersion) {
    storage.create(lateNoMatchKey(version), byteArrayOf())
  }

  private suspend fun hasValidReceipt(plan: SealedPlan, index: Int): Boolean {
    val receipt = storage.read(receiptKey(plan.attempt, index.toLong())) ?: return false
    receipt.toReplacements(loadBatch(plan, index))
    return true
  }

  private fun ByteArray.toReplacements(batch: ImpressionScrubBatch): List<StagedReplacement> {
    val progress = ImpressionDeletionBatchReceipt.parseFrom(this).toProgress(batch)
    check(progress.failedFiles.isEmpty()) { "A completion receipt has outstanding files" }
    return progress.replacements
  }

  private fun ImpressionDeletionBatchReceipt.toProgress(
    batch: ImpressionScrubBatch
  ): BatchProgress {
    check(index.toLong() == batch.index)
    check(clearsAllIdentities) {
      "Deletion batch receipt was written without clearing all configured identities"
    }
    val replacements =
      replacementsList.map {
        StagedReplacement(
          ScrubObjectVersion(it.originalUri, it.originalGeneration),
          ScrubObjectVersion(it.stagedUri, it.stagedGeneration),
        )
      }
    validateReceipt(batch, replacements)
    val failed = failedFilesList.map { ScrubObjectVersion(it.uri, it.generation) }.toSet()
    val sources = replacements.map { it.original }.toSet()
    check(failed.size == failedFilesCount && batch.files.toSet().containsAll(failed))
    check(failed.none { it in sources }) { "An outstanding file has a completed replacement" }
    return BatchProgress(replacements, failed)
  }

  private fun validateReceipt(batch: ImpressionScrubBatch, replacements: List<StagedReplacement>) {
    val files = batch.files.toHashSet()
    val originals = HashSet<ScrubObjectVersion>()
    for ((original, _) in replacements) {
      check(original in files) { "Replacement is outside the batch" }
      check(originals.add(original)) { "Duplicate replacement in the batch" }
    }
  }

  private fun ByteArray.toPlan(): SealedPlan {
    val plan = ImpressionDeletionPlanManifest.parseFrom(this)
    check(plan.hasRegisteredInventory()) {
      "Deletion plan was written before registered-file planning"
    }
    return SealedPlan(
      plan.plannerAttempt,
      ImpressionDeletionCoordinator.Plan(plan.batchCount, plan.maxConcurrentBatches),
    )
  }

  private fun ImpressionScrubBatch.toManifest(): ImpressionDeletionBatchManifest =
    ImpressionDeletionBatchManifest.newBuilder()
      .setIndex(Math.toIntExact(index))
      .addAllFiles(
        files.map {
          ImpressionDeletionBatchManifest.RegisteredFile.newBuilder()
            .setUri(it.uri)
            .setGeneration(it.generation)
            .build()
        }
      )
      .build()

  private companion object {
    val SESSION_RECORD_ID = Regex("[a-f0-9-]{36}")

    private const val RANKS_COMPLETE = "rank-cleanup-complete.pb"
    private const val PLAN = "plan.pb"

    private fun batchKey(attempt: Int, index: Int) = "attempt-$attempt/batches/$index.pb"

    private fun receiptPrefix(attempt: Int) = "attempt-$attempt/receipts/"

    private fun receiptKey(attempt: Int, index: Long) = receiptPrefix(attempt) + "$index.pb"

    private fun progressPrefix(attempt: Int, index: Long) = "attempt-$attempt/progress/$index/"

    private fun lateNoMatchKey(version: ScrubObjectVersion): String {
      val digest = MessageDigest.getInstance("SHA-256")
      val key = "${version.uri}\u0000${version.generation}"
      return "late-no-matches/" + digest.digest(key.encodeToByteArray()).toHexString()
    }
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
        val metadata =
          mapOf(
            "latest-attempt" to next.latestAttempt.toString(),
            "outstanding-attempts" to next.outstandingAttempts.sorted().joinToString(","),
            "closed" to next.closed.toString(),
            "session-record-format" to SESSION_RECORD_FORMAT,
            // Cloud Storage removes a custom metadata key only when the patch sets it to null.
            "recoverable-attempts" to
              next.recoverableAttempts.sorted().joinToString(",").ifEmpty { null },
          )
        try {
          if (blob == null) {
            storage.create(
              BlobInfo.newBuilder(id).setMetadata(metadata.filterValues { it != null }).build(),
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
    val recoverableAttempts = parseAttempts(get("recoverable-attempts").orEmpty())
    val format = get("session-record-format")
    check(
      get("upload-session-ids") == null &&
        (format == SESSION_RECORD_FORMAT || (format == null && recoverableAttempts.isEmpty()))
    ) {
      "Deletion pending: staging uploads use an unsupported record format"
    }
    val latestAttempt = checkNotNull(getValue("latest-attempt")).toInt()
    require(recoverableAttempts.all { it in 1..latestAttempt })
    val outstandingAttempts = parseAttempts(checkNotNull(getValue("outstanding-attempts")))
    return ImpressionDeletionManifests.StagingState(
      latestAttempt = latestAttempt,
      outstandingAttempts = outstandingAttempts,
      closed = checkNotNull(getValue("closed")).toBooleanStrict(),
      // An update that omitted the recovery key can leave a stale entry in Cloud Storage.
      // An attempt leaves the outstanding set only after every upload has a durable settlement
      // record.
      recoverableAttempts = recoverableAttempts intersect outstandingAttempts,
    )
  }

  private fun parseAttempts(value: String): Set<Int> =
    if (value.isEmpty()) emptySet() else value.split(',').map { it.toInt() }.toSet()

  private fun id(key: String) = BlobId.of(prefix.bucket, prefix.key + "/" + key)

  private companion object {
    const val SESSION_RECORD_FORMAT = "per-upload"
  }
}
