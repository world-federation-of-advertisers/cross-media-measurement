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

import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionBatchStager.Context
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.IndexedFamily
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

/** Publishes rank and raw replacements under their respective publication fences. */
class ImpressionDeletionFinalizer(
  private val catalog: ImpressionScrubCatalog,
  private val files: ImpressionScrubFiles,
  private val live: ImpressionDeletionLivePublisher,
  private val rankUserIdColumnsByProvider: Map<String, Map<String, String>>,
  private val maxFilesInParallel: Int,
) : ImpressionDeletionBatchStager.Publisher {
  override suspend fun cleanRanks(
    request: ImpressionScrubRequest,
    plan: SealedPlan,
    context: Context,
    attempt: ImpressionScrubAttempt,
    progress: ImpressionDeletionCoordinator.PublicationProgress,
  ) {
    val scope = request.scope
    catalog.withScope(request, attempt) { session ->
      validate(request, context, session)
      progress.beginApplying()
      if (!context.manifests.rankCleanupComplete()) {
        check(!context.manifests.sawUnreadableRankSource()) {
          "Cannot verify rank cleanup because a required raw source was unreadable"
        }
        session.clearRankAssignments(
          scope,
          ImpressionScrubIdList.read(files.readIdFile(request), "reference_bucket"),
          attempt,
          files,
          rankUserIdColumnsByProvider[scope.dataProvider].orEmpty(),
          maxFilesInParallel,
          context.manifests.rankSources(attempt.number, rankFingerprintSources(plan, context)),
          onUnreadableRankArchive = { context.manifests.recordUnreadableRankSource() },
        )
        check(attempt.stagingUploads?.isSettled != false) {
          "Deletion pending: rank staging writes are not settled"
        }
        // If a retry follows cleanup but precedes fence release, it only has to release the fence.
        context.manifests.recordRankCleanupComplete()
      }
    }
  }

  private fun validate(
    request: ImpressionScrubRequest,
    context: Context,
    session: ImpressionScrubCatalog.Session,
  ) {
    val scope = request.scope
    require(
      scope.column in context.eligibleColumns &&
        scope.column !in context.protectedEventIdColumns &&
        scope.column !in session.eventIdColumns &&
        context.protectedIdentityColumns.isEmpty()
    ) {
      "The selected Parquet column is no longer eligible for deletion"
    }
  }

  override suspend fun apply(
    request: ImpressionScrubRequest,
    plan: SealedPlan,
    context: Context,
    attempt: ImpressionScrubAttempt,
    progress: ImpressionDeletionCoordinator.PublicationProgress,
  ) {
    val scope = request.scope
    catalog.withScope(request, attempt) { session ->
      validate(request, context, session)
      var cachedBuckets: Set<String>? = null
      suspend fun buckets(): Set<String> =
        cachedBuckets
          ?: ImpressionScrubIdList.read(files.readIdFile(request), "reference_bucket").also {
            cachedBuckets = it
          }

      val receipts = BatchReceipts(plan, context.manifests)
      progress.beginApplying()
      live.publish(request, attempt, plan, context.manifests, context.inventory, session)
      val archives =
        archiveFamilies(
          plan,
          context,
          receipts,
          preserveArchives = scope.archiveAction == PURGE_ARCHIVED_FILES,
          stage = { files.stageArchivedParquet(it, scope, buckets(), attempt) },
          copyUnchanged = { files.stageUnchangedRaw(it, scope, attempt) },
          relocate = session::publishRelocatedRaw,
        )
      val remaining =
        when (scope.archiveAction) {
          PURGE_ARCHIVED_FILES -> {
            val archiveBuckets = buckets()
            session.clearArchivedRawFilesFrom(archives) {
              files.stageArchivedParquet(it, scope, archiveBuckets, attempt)
            }
          }
          DELETE_ARCHIVED_FILES -> session.purgeRetiredVersionsFrom(archives)
          else -> error("Unexpected archived files action")
        }
      check(remaining == 0L) { "Deletion pending: affected raw archives remain recoverable" }
      check(attempt.stagingUploads?.isSettled != false) {
        "Deletion pending: finalizer staging writes are not settled"
      }
    }
    context.cleanupStaging()
  }

  /** Uses only exact, proven misses to omit reads under the rank publication fence. */
  private fun rankFingerprintSources(
    plan: SealedPlan,
    context: Context,
  ): Flow<RawFingerprintSource> = flow {
    val receipts = RankScanReceipts(plan, context.manifests)
    suspend fun unreadable(): Nothing {
      context.manifests.recordUnreadableRankSource()
      error("Cannot identify rank entries: a required raw Parquet generation is unreadable")
    }
    suspend fun validateBaseline(before: IndexedFamily, current: ImpressionScrubFileFamily?) {
      val old = before.family
      val visible = buildSet {
        current?.live?.let { add(it.number) }
        current?.archived?.forEach { add(it.number) }
      }
      val missing = (listOfNotNull(old.live) + old.archived).filter { it.number !in visible }
      if (missing.isEmpty()) return
      val matches = receipts.forFamily(before)
      for (generation in missing) {
        if (generation.isSoftDeleted || ScrubObjectVersion(old.uri, generation.number) in matches) {
          unreadable()
        }
      }
    }
    joinDeletionInventory(
        context.manifests.indexedBaseline(plan),
        context.inventory,
        onMissing = { validateBaseline(it, null) },
      ) {
        it.family.uri
      }
      .collect { (baseline, family) ->
        if (baseline != null) validateBaseline(baseline, family)
        val matches = baseline?.let { receipts.forFamily(it) }
        val checkedArchives =
          baseline
            ?.family
            ?.archived
            .orEmpty()
            .filterNot { it.isSoftDeleted }
            .mapTo(mutableSetOf()) { it.number }
        val checkedLive = baseline?.family?.live?.number
        family.live?.let { live ->
          val version = ScrubObjectVersion(family.uri, live.number)
          // An archive that becomes live must pass live-column validation.
          if (live.number != checkedLive || version in checkNotNull(matches)) {
            emit(RawFingerprintSource(version, archived = false))
          }
        }
        for (archive in family.archived) {
          val version = ScrubObjectVersion(family.uri, archive.number)
          if (
            (archive.number != checkedLive && archive.number !in checkedArchives) ||
              version in checkNotNull(matches)
          ) {
            emit(
              RawFingerprintSource(version, archived = true, isSoftDeleted = archive.isSoftDeleted)
            )
          }
        }
      }
    context.savedRawFingerprintSources.collect { emit(it) }
  }

  private class RankScanReceipts(
    private val plan: SealedPlan,
    private val manifests: ImpressionDeletionManifests,
  ) {
    private val recent = LinkedHashMap<Int, RankScanReceipt>(16, 0.75f, true)

    suspend fun forFamily(baseline: IndexedFamily): Set<ScrubObjectVersion> {
      val receipt =
        recent[baseline.batchIndex]
          ?: run {
            val batch = manifests.loadBatch(plan, baseline.batchIndex)
            RankScanReceipt(
                batch.families.associateBy { it.uri },
                checkNotNull(manifests.loadRankMatches(plan, batch)) {
                  "A required rank scan receipt is missing"
                },
              )
              .also {
                recent[baseline.batchIndex] = it
                if (recent.size > BATCH_RECEIPT_CACHE_SIZE) recent.remove(recent.keys.first())
              }
          }
      check(receipt.families[baseline.family.uri] == baseline.family) {
        "The inventory does not match its rank scan batch"
      }
      return receipt.matches
    }
  }

  private data class RankScanReceipt(
    val families: Map<String, ImpressionScrubFileFamily>,
    val matches: Set<ScrubObjectVersion>,
  )

  /**
   * Enumerates archives once under the fence. Batch receipts apply to exact generations only. When
   * a clean upload has reused a name, preserve its older registered impressions before authorizing
   * archive cleanup at the upload path.
   */
  private fun archiveFamilies(
    plan: SealedPlan,
    context: Context,
    receipts: BatchReceipts,
    preserveArchives: Boolean,
    stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
    copyUnchanged: suspend (ScrubObjectVersion) -> ScrubObjectVersion,
    relocate: suspend (ScrubObjectVersion, ScrubObjectVersion, (ScrubObjectVersion) -> Unit) -> Unit,
  ): Flow<RawScrubArchiveFamily> = flow {
    val moved = ConcurrentHashMap.newKeySet<ScrubObjectVersion>()
    joinDeletionInventory(
        context.manifests.indexedBaseline(plan),
        context.archiveInventory(moved::contains),
      ) {
        it.family.uri
      }
      .collect { (baseline, family) ->
        if (family.archived.isEmpty()) return@collect
        val checked = mutableMapOf<Long, ScrubObjectVersion?>()
        if (
          baseline != null && (preserveArchives || family.pinnedArchivedGenerations.isNotEmpty())
        ) {
          val prior = baseline.family
          val scanned = mutableSetOf<Long>()
          prior.live?.let { scanned += it.number }
          if (preserveArchives) {
            prior.archived.filterNot { it.isSoftDeleted }.mapTo(scanned) { it.number }
          }
          val reusable = family.archived.filter { !it.isSoftDeleted && it.number in scanned }
          if (reusable.isNotEmpty()) {
            val receipt = receipts.forFamily(baseline)
            for (generation in reusable) {
              val version = ScrubObjectVersion(family.uri, generation.number)
              if (version !in receipt.unavailableArchives) {
                checked[generation.number] = receipt.replacements[version]
              }
            }
          }
        }
        val relocated = mutableSetOf<Long>()
        for (generation in family.pinnedArchivedGenerations.sorted()) {
          val original = ScrubObjectVersion(family.uri, generation)
          val staged =
            if (generation in checked) checked[generation]
            else stage(original).also { checked[generation] = it }
          val replacement = staged ?: if (preserveArchives) null else copyUnchanged(original)
          if (replacement != null) {
            // This inventory has already counted every registration for the original.
            relocate(original, replacement) { moved.add(it) }
            relocated += generation
          }
        }
        emit(
          RawScrubArchiveFamily(
            family.uri,
            family.live?.let { ScrubObjectVersion(family.uri, it.number) },
            family.pinnedArchivedGenerations - relocated,
            checked,
            relocated,
          )
        )
      }
  }

  private class BatchReceipts(
    private val plan: SealedPlan,
    private val manifests: ImpressionDeletionManifests,
  ) {
    // GCS name order can interleave days and their corresponding batches.
    private val recent = LinkedHashMap<Int, BatchReceipt>(16, 0.75f, true)

    suspend fun forFamily(baseline: IndexedFamily): BatchReceipt {
      val receipt =
        recent[baseline.batchIndex]
          ?: run {
            val batch = manifests.loadBatch(plan, baseline.batchIndex)
            val staged =
              checkNotNull(manifests.loadBatchResult(plan, batch)) {
                "A required batch receipt is missing"
              }
            BatchReceipt(
                batch.families.associateBy { it.uri },
                staged.replacements.associate { it.original to it.staged },
                staged.unavailableArchives,
              )
              .also {
                recent[baseline.batchIndex] = it
                if (recent.size > BATCH_RECEIPT_CACHE_SIZE) recent.remove(recent.keys.first())
              }
          }
      check(receipt.families[baseline.family.uri] == baseline.family) {
        "The inventory does not match its batch"
      }
      return receipt
    }
  }

  private data class BatchReceipt(
    val families: Map<String, ImpressionScrubFileFamily>,
    val replacements: Map<ScrubObjectVersion, ScrubObjectVersion>,
    val unavailableArchives: Set<ScrubObjectVersion>,
  )

  private companion object {
    private const val BATCH_RECEIPT_CACHE_SIZE = 32
  }
}
