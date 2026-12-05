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

import kotlinx.coroutines.flow.filter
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
        )
      }
      live.publish(request, attempt, plan, context.manifests, context.inventory, session)
      val archives =
        context.inventory
          .filter { it.archived.isNotEmpty() }
          .map { family ->
            RawScrubArchiveFamily(
              family.uri,
              family.live?.let { ScrubObjectVersion(family.uri, it.number) },
              family.pinnedArchivedGenerations,
            )
          }
      val remaining =
        when (scope.archiveAction) {
          PURGE_ARCHIVED_FILES -> {
            val archiveBuckets = buckets()
            session.clearArchivedRawFilesFrom(archives) { version ->
              files.stageArchivedParquet(version, scope, archiveBuckets, attempt)
            }
          }
          DELETE_ARCHIVED_FILES -> session.purgeRetiredVersionsFrom(archives)
          else -> error("Unexpected archived files action")
        }
      check(remaining == 0L) { "Deletion pending: affected raw archives remain recoverable" }
    }
    context.cleanupStaging()
  }
}
