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

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan

/** Applies staged live replacements after the provider's publication fence is acquired. */
class ImpressionDeletionLivePublisher(
  private val files: ImpressionScrubFiles,
  private val maxFilesInParallel: Int,
) {
  init {
    require(maxFilesInParallel > 0)
  }

  /**
   * Reprocesses live generations that changed while the batches staged, then publishes the original
   * staged replacements that still match the live generations. The publication journal's
   * compare-and-set protects both paths. Existing readers remain fenced until the caller has
   * completed archive cleanup.
   */
  @OptIn(ExperimentalCoroutinesApi::class)
  suspend fun publish(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    plan: SealedPlan,
    manifests: ImpressionDeletionManifests,
    currentInventory: Flow<ImpressionScrubFileFamily>,
    session: ImpressionScrubCatalog.Session,
  ) {
    val buckets by lazy { BucketList() }
    manifests
      .baseline(plan)
      .unstagedImpressionGenerations(currentInventory)
      .filter { !it.archived }
      .flatMapMerge(concurrency = maxFilesInParallel) { generation ->
        flow {
          val original = generation.original
          val ids = buckets.get(request)
          val staged = files.stageParquet(original, request.scope, ids, attempt)
          if (staged != null) emit(original to staged)
        }
      }
      .buffer(0)
      .collect { (original, staged) ->
        check(session.publishIfCurrent(original, staged)) {
          "A live impression unexpectedly changed during deletion cutover"
        }
      }

    for (index in 0 until plan.dispatch.batchCount) {
      val batch = manifests.loadBatch(plan, index)
      val live =
        batch.families
          .mapNotNull { family -> family.live?.let { ScrubObjectVersion(family.uri, it.number) } }
          .toHashSet()
      val receipt =
        checkNotNull(manifests.loadReceipt(plan, batch)) { "A required batch receipt is missing" }
      for ((original, staged) in receipt) {
        if (original in live) session.publishIfCurrent(original, staged)
      }
    }
  }

  private inner class BucketList {
    private val mutex = kotlinx.coroutines.sync.Mutex()
    private var ids: Set<String>? = null

    suspend fun get(request: ImpressionScrubRequest): Set<String> {
      mutex.lock()
      try {
        ids?.let {
          return it
        }
        return ImpressionScrubIdList.read(
            files.readIdFile(request),
            "reference_bucket",
            exactRankKeys = request.scope.purgeRankMaps,
          )
          .also { ids = it }
      } finally {
        mutex.unlock()
      }
    }
  }
}
