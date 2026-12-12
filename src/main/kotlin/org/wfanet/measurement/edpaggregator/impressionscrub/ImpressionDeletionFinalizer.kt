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
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionBatchStager.Context
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.IndexedFamily
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

/** Keeps archive and rank cleanup inside the same publication fence as the live cutover. */
class ImpressionDeletionFinalizer(
  private val catalog: ImpressionScrubCatalog,
  private val files: ImpressionScrubFiles,
  private val live: ImpressionDeletionLivePublisher,
  private val rankUserIdColumnsByProvider: Map<String, Map<String, String>>,
  private val maxFilesInParallel: Int,
) : ImpressionDeletionBatchStager.Publisher {
  override suspend fun apply(
    request: ImpressionScrubRequest,
    plan: SealedPlan,
    context: Context,
    attempt: ImpressionScrubAttempt,
    progress: ImpressionDeletionCoordinator.PublicationProgress,
  ) {
    val scope = request.scope
    catalog.withScope(request, attempt) { session ->
      require(
        scope.column in context.eligibleColumns &&
          scope.column !in context.protectedEventIdColumns &&
          scope.column !in session.eventIdColumns &&
          context.protectedIdentityColumns.isEmpty()
      ) {
        "The selected Parquet column is no longer eligible for deletion"
      }
      var cachedBuckets: Set<String>? = null
      suspend fun buckets(): Set<String> =
        cachedBuckets
          ?: ImpressionScrubIdList.read(files.readIdFile(request), "reference_bucket").also {
            cachedBuckets = it
          }

      val receipts = BatchReceipts(plan, context.manifests)
      progress.beginApplying()
      if (
        scope.purgeRankMaps && !progress.ranksCleaned && !context.manifests.rankCleanupComplete()
      ) {
        session.clearRankAssignments(
          scope,
          buckets(),
          attempt,
          files,
          rankUserIdColumnsByProvider[scope.dataProvider].orEmpty(),
          maxFilesInParallel,
          rankFingerprintSources(
            plan,
            context,
            receipts,
            checkedArchived = scope.archiveAction == PURGE_ARCHIVED_FILES,
          ),
        )
        check(attempt.stagingUploads?.isSettled != false) {
          "Deletion pending: rank staging writes are not settled"
        }
        context.manifests.recordRankCleanupComplete()
      }
      if (scope.purgeRankMaps && !progress.ranksCleaned) {
        progress.recordRanksCleaned()
      }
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

  /**
   * A receipt proves that an exact generation without a replacement did not match. Keep looking at
   * unchecked generations, including private archives and versions that arrived during staging.
   */
  private fun rankFingerprintSources(
    plan: SealedPlan,
    context: Context,
    receipts: BatchReceipts,
    checkedArchived: Boolean,
  ): Flow<RawFingerprintSource> = flow {
    joinDeletionInventory(context.manifests.indexedBaseline(plan), context.inventory) {
        it.family.uri
      }
      .collect { (baseline, family) ->
        check(family.archived.none { it.isSoftDeleted }) {
          "Cannot identify rank entries while raw Parquet generations are soft-deleted"
        }
        val checked =
          baseline
            ?.family
            ?.let {
              buildSet {
                it.live?.let { live -> add(live.number) }
                if (checkedArchived) {
                  it.archived
                    .filterNot { version -> version.isSoftDeleted }
                    .mapTo(this) { version -> version.number }
                }
              }
            }
            .orEmpty()
        val replacements =
          if (baseline != null && checked.isNotEmpty()) receipts.forFamily(baseline) else emptyMap()

        suspend fun emitCandidate(generation: Long, archived: Boolean) {
          val version = ScrubObjectVersion(family.uri, generation)
          // A historical file may have lacked the column. Revalidate it if it becomes live.
          val previouslyChecked =
            if (archived) generation in checked else generation == baseline?.family?.live?.number
          if (!previouslyChecked || version in replacements) {
            emit(RawFingerprintSource(version, archived))
          }
        }
        family.live?.let { emitCandidate(it.number, archived = false) }
        for (version in family.archived) {
          emitCandidate(version.number, archived = true)
        }
      }
    emitAll(context.savedRawFingerprintSources)
  }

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
            val replacements = receipts.forFamily(baseline)
            for (generation in reusable) {
              checked[generation.number] =
                replacements[ScrubObjectVersion(family.uri, generation.number)]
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

    suspend fun forFamily(baseline: IndexedFamily): Map<ScrubObjectVersion, ScrubObjectVersion> {
      val receipt =
        recent[baseline.batchIndex]
          ?: run {
            val batch = manifests.loadBatch(plan, baseline.batchIndex)
            val staged =
              checkNotNull(manifests.loadReceipt(plan, batch)) {
                "A required batch receipt is missing"
              }
            BatchReceipt(
                batch.families.associateBy { it.uri },
                staged.associate { it.original to it.staged },
              )
              .also {
                recent[baseline.batchIndex] = it
                if (recent.size > BATCH_RECEIPT_CACHE_SIZE) recent.remove(recent.keys.first())
              }
          }
      check(receipt.families[baseline.family.uri] == baseline.family) {
        "The inventory does not match its batch"
      }
      return receipt.replacements
    }
  }

  private data class BatchReceipt(
    val families: Map<String, ImpressionScrubFileFamily>,
    val replacements: Map<ScrubObjectVersion, ScrubObjectVersion>,
  )

  private companion object {
    private const val BATCH_RECEIPT_CACHE_SIZE = 32
  }
}
