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

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionBatchStager.Context
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

/** Keeps archive and rank cleanup inside the same publication fence as the live cutover. */
class ImpressionDeletionFinalizer(
  private val catalog: ImpressionScrubCatalog,
  private val files: ImpressionScrubFiles,
  private val live: ImpressionDeletionLivePublisher,
  private val rankEventIdColumnsByProvider: Map<String, Map<String, String>>,
  private val maxFilesInParallel: Int,
) : ImpressionDeletionBatchStager.Publisher {
  override suspend fun apply(
    request: ImpressionScrubRequest,
    plan: SealedPlan,
    context: Context,
    attemptNumber: Int,
    beginApplying: suspend () -> Unit,
  ) {
    val scope = request.scope
    val attempt = ImpressionScrubAttempt(request, attemptNumber)
    catalog.withScope(request, attempt) { session ->
      require(
        scope.column in context.eligibleColumns &&
          scope.column !in context.protectedEventIdColumns &&
          scope.column !in session.eventIdColumns
      ) {
        "The selected Parquet column is no longer eligible for deletion"
      }
      var cachedBuckets: Set<String>? = null
      suspend fun buckets(): Set<String> =
        cachedBuckets
          ?: ImpressionScrubIdList.read(files.readIdFile(request), "reference_bucket").also {
            cachedBuckets = it
          }

      beginApplying()
      if (scope.purgeRankMaps) {
        session.clearRankAssignments(
          scope,
          buckets(),
          attempt,
          files,
          rankEventIdColumnsByProvider[scope.dataProvider].orEmpty(),
          maxFilesInParallel,
        )
      }
      live.publish(request, attempt, plan, context.manifests, context.inventory, session)
      val remaining =
        when (scope.archiveAction) {
          PURGE_ARCHIVED_FILES -> {
            val archiveBuckets = buckets()
            session.clearArchivedRawFilesFrom(archivesWithReceipts(plan, context)) { version ->
              files.stageArchivedParquet(version, scope, archiveBuckets, attempt)
            }
          }
          DELETE_ARCHIVED_FILES ->
            session.purgeRetiredVersionsFrom(
              context.inventory.filter { it.archived.isNotEmpty() }.map { it.toArchiveFamily() }
            )
          else -> error("Unexpected archived files action")
        }
      check(remaining == 0L) { "Deletion pending: affected raw archives remain recoverable" }
    }
    context.cleanupStaging()
  }

  /**
   * A complete batch receipt also proves which exact versions had no matches. Reusing that result
   * keeps Parquet reads under the fence limited to versions added since planning. The current
   * inventory still supplies live and pinned generations for the guarded archive mutation.
   */
  private fun archivesWithReceipts(
    plan: SealedPlan,
    context: Context,
  ): Flow<RawScrubArchiveFamily> {
    val manifests = context.manifests
    // GCS name order can interleave dates and their batches. Keep a bounded cache per
    // collection.
    return flow {
      val recent = LinkedHashMap<Int, ArchiveReceipt>(16, 0.75f, true)
      joinDeletionInventory(manifests.indexedBaseline(plan), context.inventory) { it.family.uri }
        .collect { (baseline, family) ->
          if (family.archived.isEmpty()) return@collect
          val checked = mutableMapOf<Long, ScrubObjectVersion?>()
          if (baseline != null) {
            val prior = baseline.family
            val originalReadable =
              prior.archived.filterNot { it.isSoftDeleted }.map { it.number }.toMutableSet()
            prior.live?.let { originalReadable += it.number }
            val reusable =
              family.archived.filter { !it.isSoftDeleted && it.number in originalReadable }
            if (reusable.isNotEmpty()) {
              val archiveReceipt =
                recent[baseline.batchIndex]
                  ?: run {
                    val batch = manifests.loadBatch(plan, baseline.batchIndex)
                    val receipt =
                      checkNotNull(manifests.loadReceipt(plan, batch)) {
                        "A required archive batch receipt is missing"
                      }
                    ArchiveReceipt(
                        batch.families.associateBy { it.uri },
                        receipt.associate { it.original to it.staged },
                      )
                      .also {
                        recent[baseline.batchIndex] = it
                        if (recent.size > ARCHIVE_RECEIPT_CACHE_SIZE)
                          recent.remove(recent.keys.first())
                      }
                  }
              check(archiveReceipt.families[family.uri] == prior) {
                "The archive inventory does not match its batch"
              }
              for (generation in reusable) {
                checked[generation.number] =
                  archiveReceipt.replacements[ScrubObjectVersion(family.uri, generation.number)]
              }
            }
          }
          emit(family.toArchiveFamily(checked))
        }
    }
  }

  private fun ImpressionScrubFileFamily.toArchiveFamily(
    staged: Map<Long, ScrubObjectVersion?> = emptyMap()
  ) =
    RawScrubArchiveFamily(
      uri,
      live?.let { ScrubObjectVersion(uri, it.number) },
      pinnedArchivedGenerations,
      staged,
    )

  private data class ArchiveReceipt(
    val families: Map<String, ImpressionScrubFileFamily>,
    val replacements: Map<ScrubObjectVersion, ScrubObjectVersion>,
  )

  private companion object {
    private const val ARCHIVE_RECEIPT_CACHE_SIZE = 32
  }
}
