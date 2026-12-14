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

import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionBatchStager.Context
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
    progress: ImpressionDeletionCoordinator.RankCleanupProgress,
  ) {
    val scope = request.scope
    catalog.withScope(request, attempt, onVerified = progress::markRanksCleaned) { session ->
      validate(request, context, session)
      if (!context.manifests.rankCleanupComplete()) {
        check(context.firstUnmappedRankModelLine() == null) {
          "A retained rank map no longer has a scalar user ID mapping"
        }
        // Validate late registrations while new rank snapshots are held.
        validateRegisteredSchemas(files, scope, context.lateRegistrations, maxFilesInParallel)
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
        // A retry can reuse verified rank writes if recording the phase failed.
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
      progress.beginApplying()
      live.publish(
        request,
        attempt,
        plan,
        context.manifests,
        context.lateRegistrations,
        context.stillRegistered,
        session,
      )
      check(attempt.stagingUploads?.isSettled != false) {
        "Deletion pending: finalizer staging writes are not settled"
      }
    }
    context.cleanupStaging()
  }
}
