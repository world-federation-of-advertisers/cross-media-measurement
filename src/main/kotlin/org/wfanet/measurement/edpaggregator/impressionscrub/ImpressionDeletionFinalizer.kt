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
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionBatchStager.Context
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.IndexedFamily
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan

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
    context: Context,
    attempt: ImpressionScrubAttempt,
    progress: ImpressionDeletionCoordinator.PublicationProgress,
  ) {
    val scope = request.scope
    catalog.withScope(request, attempt) { session ->
      validate(request, context, session)
      if (!context.manifests.rankCleanupComplete()) {
        check(context.firstUnmappedRankModelLine() == null) {
          "A retained rank map no longer has a scalar user ID mapping"
        }
        progress.beginApplying()
        session.clearRankAssignments(
          scope,
          ImpressionScrubIdList.read(
            files.readIdFile(request),
            "reference_bucket",
            exactRankKeys = request.scope.purgeRankMaps,
          ),
          attempt,
          files,
          rankUserIdColumnsByProvider[scope.dataProvider].orEmpty(),
          maxFilesInParallel,
        )
        check(attempt.stagingUploads?.isSettled != false) {
          "Deletion pending: rank staging writes are not settled"
        }
        // If a retry follows cleanup but precedes fence release, it only has to release the fence.
        context.manifests.recordRankCleanupComplete()
      } else {
        progress.beginApplying()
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
          ?: ImpressionScrubIdList.read(
              files.readIdFile(request),
              "reference_bucket",
              exactRankKeys = request.scope.purgeRankMaps,
            )
            .also { cachedBuckets = it }

      val receipts = BatchReceipts(plan, context.manifests)
      progress.beginApplying()
      live.publish(request, attempt, plan, context.manifests, context.inventory, session)
      updateDisplacedRegistrations(
        plan,
        context,
        receipts,
        stage = { files.stageArchivedParquet(it, scope, buckets(), attempt) },
        relocate = session::publishRelocatedRaw,
      )
      check(attempt.stagingUploads?.isSettled != false) {
        "Deletion pending: finalizer staging writes are not settled"
      }
    }
    context.cleanupStaging()
  }

  /** Replaces matching older generations that still back registered impressions. */
  private suspend fun updateDisplacedRegistrations(
    plan: SealedPlan,
    context: Context,
    receipts: BatchReceipts,
    stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
    relocate: suspend (ScrubObjectVersion, ScrubObjectVersion, (ScrubObjectVersion) -> Unit) -> Unit,
  ) {
    val moved = ConcurrentHashMap.newKeySet<ScrubObjectVersion>()
    joinDeletionInventory(
        context.manifests.indexedBaseline(plan),
        context.archiveInventory(moved::contains),
      ) {
        it.family.uri
      }
      .collect { (baseline, family) ->
        for (generation in family.pinnedArchivedGenerations.sorted()) {
          val original = ScrubObjectVersion(family.uri, generation)
          val replacement =
            if (baseline != null && baseline.family.live?.number == generation) {
              receipts.forFamily(baseline).replacements[original]
            } else {
              stage(original)
            }
          if (replacement != null) {
            relocate(original, replacement) { moved.add(it) }
          }
        }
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
  )

  private companion object {
    private const val BATCH_RECEIPT_CACHE_SIZE = 32
  }
}
