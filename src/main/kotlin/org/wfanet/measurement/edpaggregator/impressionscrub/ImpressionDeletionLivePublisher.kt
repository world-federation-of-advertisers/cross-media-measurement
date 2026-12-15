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
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement

/** Publishes staged replacements after the provider's publication fence is acquired. */
class ImpressionDeletionLivePublisher(
  private val files: ImpressionScrubFiles,
  private val maxFilesInParallel: Int,
  private val maxPublicationsInParallel: Int = 1,
) {
  init {
    require(maxFilesInParallel > 0)
    require(maxPublicationsInParallel > 0)
  }

  /**
   * Publishes verified exact generations and checks older files registered after admission. An
   * original can become noncurrent during staging. In that case, move only its registration while
   * leaving the new generation at the upload URI untouched.
   */
  @OptIn(ExperimentalCoroutinesApi::class)
  suspend fun publish(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    plan: SealedPlan,
    manifests: ImpressionDeletionManifests,
    lateRegistrations: Flow<ScrubObjectVersion>,
    stillRegistered: suspend (List<ScrubObjectVersion>) -> Set<ScrubObjectVersion>,
    session: ImpressionScrubCatalog.Session,
  ) {
    suspend fun publishRegistered(replacements: List<StagedReplacement>) {
      if (replacements.isEmpty()) return
      val registered = stillRegistered(replacements.map { it.original })
      // Keep exact generations of the same object in order. Different names have independent
      // journal entries under this fence, so they can be published concurrently.
      replacements
        .distinctBy { it.original }
        .filter { it.original in registered }
        .groupBy { it.original.uri }
        .values
        .asFlow()
        .flatMapMerge(concurrency = maxPublicationsInParallel) { versions ->
          flow {
            for ((original, staged) in versions) {
              if (!session.publishIfCurrent(original, staged)) {
                session.publishRelocatedRaw(original, staged)
              }
            }
            emit(Unit)
          }
        }
        .collect()
    }

    for (index in 0 until plan.dispatch.batchCount) {
      val batch = manifests.loadBatch(plan, index)
      val receipt =
        checkNotNull(manifests.loadReceipt(plan, batch)) { "A required batch receipt is missing" }
      publishRegistered(receipt)
    }

    val buckets by lazy { BucketList() }
    var failedFiles = 0
    val lateMatches = ArrayList<StagedReplacement>(maxFilesInParallel)
    lateRegistrations
      .flatMapMerge(concurrency = maxFilesInParallel) { original ->
        flow {
          if (manifests.checkedLateFile(original)) return@flow
          val result = files.tryStageParquet(original, request.scope, buckets.get(request), attempt)
          emit(original to result)
        }
      }
      .buffer(0)
      .collect { (original, result) ->
        if (result.isFailure) {
          failedFiles++
          return@collect
        }
        val staged = result.getOrThrow()
        if (staged == null) {
          manifests.recordLateNoMatch(original)
          return@collect
        }
        lateMatches += StagedReplacement(original, staged)
        if (lateMatches.size == maxFilesInParallel) {
          publishRegistered(lateMatches)
          lateMatches.clear()
        }
      }
    publishRegistered(lateMatches)
    check(failedFiles == 0) {
      "Deletion still has $failedFiles late-registered file versions to process"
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
