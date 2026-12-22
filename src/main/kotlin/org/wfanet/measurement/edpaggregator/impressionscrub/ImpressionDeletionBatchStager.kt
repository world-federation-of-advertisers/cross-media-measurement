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

import java.nio.charset.CharacterCodingException
import java.time.Instant
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionPublicationOperationId
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionRankCleanupOperationId
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.BatchResult
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.InvalidInput
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.Plan
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion

/** Validates, plans and stages exact raw generations without acquiring the publication fence. */
class ImpressionDeletionBatchStager(
  private val files: ImpressionScrubFiles,
  private val config: ImpressionDeletionBatchConfiguration,
  private val maxFilesInParallel: Int,
  private val contextFor: (ImpressionDeletion, ImpressionScrubRequest) -> Context,
  private val publisher: Publisher,
) : ImpressionDeletionCoordinator.Batches {
  data class Context(
    val manifests: ImpressionDeletionManifests,
    val inventory: Flow<RegisteredImpressionFile>,
    val eligibleColumns: Set<String>,
    val protectedEventIdColumns: Set<String>,
    val canPurgeRankMaps: Boolean,
    val cleanupStaging: suspend () -> Unit,
    val protectedIdentityColumns: Set<String> = emptySet(),
    val rankKeyColumns: Set<String> = emptySet(),
    val lateRegistrations: Flow<ScrubObjectVersion> = emptyFlow(),
    val stillRegistered: suspend (List<ScrubObjectVersion>) -> Set<ScrubObjectVersion>,
  )

  fun interface Publisher {
    /** Rechecks staged generations under the fence, publishes, then verifies cleanup. */
    suspend fun apply(
      request: ImpressionScrubRequest,
      plan: SealedPlan,
      context: Context,
      attempt: ImpressionScrubAttempt,
      progress: ImpressionDeletionCoordinator.PublicationProgress,
    )

    suspend fun cleanRanks(
      request: ImpressionScrubRequest,
      context: Context,
      buckets: Set<String>,
      attempt: ImpressionScrubAttempt,
      progress: ImpressionDeletionCoordinator.RankCleanupProgress,
    ) {
      error("Rank cleanup is not configured")
    }
  }

  init {
    require(maxFilesInParallel > 0)
  }

  override suspend fun plan(deletion: ImpressionDeletion, attemptNumber: Int): Plan {
    val request = deletion.toRequest()
    val context = contextFor(deletion, request)
    val existing = context.manifests.getPlan()
    val columnError = context.deletionColumnError(request.scope.column)
    if (columnError != null) {
      // A sealed plan may already have staged files. Keep the deletion active for cleanup.
      check(existing == null) { columnError }
      throw InvalidInput(columnError)
    }
    if (existing != null) return existing.dispatch
    if (request.scope.purgeRankMaps) {
      check(deletion.state == ImpressionDeletion.State.RANKS_CLEANED)
    } else {
      validateInput(request, context)
    }
    return context.manifests.seal(attemptNumber, config, context.inventory).dispatch
  }

  private suspend fun validateInput(
    request: ImpressionScrubRequest,
    context: Context,
  ): Set<String> {
    val scope = request.scope
    context.deletionColumnError(scope.column)?.let { throw InvalidInput(it) }
    if (scope.purgeRankMaps && !context.canPurgeRankMaps) {
      throw InvalidInput("The DataProvider has no rank map storage configured")
    }
    if (scope.purgeRankMaps) {
      if (scope.column !in context.rankKeyColumns) {
        val configured = context.rankKeyColumns.sorted().joinToString().ifEmpty { "none" }
        throw InvalidInput(
          "Column '${scope.column}' is not a configured rank key. Rank key columns: $configured"
        )
      }
    }
    // The coordinator can reject invalid input before changing any files.
    return try {
      readIds(request)
    } catch (_: StagedImpressionScrubIdFile.MissingGeneration) {
      throw InvalidInput("The staged ID file generation was not found")
    } catch (_: CharacterCodingException) {
      throw InvalidInput("The input file is not valid UTF-8")
    } catch (e: IllegalArgumentException) {
      throw InvalidInput(e.message ?: "The input file is invalid")
    }
  }

  override suspend fun getPlan(deletion: ImpressionDeletion): Plan =
    contextFor(deletion, deletion.toRequest()).requirePlan().dispatch

  override suspend fun cleanRanks(
    deletion: ImpressionDeletion,
    attemptNumber: Int,
    progress: ImpressionDeletionCoordinator.RankCleanupProgress,
  ) {
    val request = deletion.toRequest(rankCleanup = true)
    val context = contextFor(deletion, request)
    val buckets = validateInput(request, context)
    context.manifests.withRankStagingAttempt(attemptNumber) { uploads ->
      publisher.cleanRanks(
        request,
        context,
        buckets,
        ImpressionScrubAttempt(request, attemptNumber, stagingUploads = uploads),
        progress,
      )
    }
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  override suspend fun stage(
    deletion: ImpressionDeletion,
    plan: Plan,
    index: Int,
    attemptNumber: Int,
  ): BatchResult {
    val request = deletion.toRequest()
    val context = contextFor(deletion, request)
    context.deletionColumnError(request.scope.column)?.let { error(it) }
    val manifests = context.manifests
    val sealed = context.requirePlan(plan)
    val batch = manifests.loadBatch(sealed, index)
    if (manifests.loadReceipt(sealed, batch) == null) {
      manifests.assertPredecessorRecorded(sealed, index)
      val planId = ImpressionDeletionTasks.id(ImpressionDeletionTasks.plan(deletion.name))
      val failedFiles =
        manifests.withStagingAttempt(
          sealed,
          index,
          attemptNumber,
          allowUnsettledResult = { it > 0 },
        ) { uploads ->
          val prior = manifests.loadProgress(sealed, batch, attemptNumber - 1)
          val versions = prior?.failedFiles ?: batch.files.toSet()
          val attempt =
            ImpressionScrubAttempt(
              request,
              attemptNumber,
              ImpressionScrubAttempt.Batch(planId, index),
              uploads,
            )
          val buckets = readIds(request)
          val outcomes =
            versions
              .asFlow()
              .flatMapMerge(concurrency = maxFilesInParallel) { original ->
                flow {
                  emit(original to files.tryStageParquet(original, request.scope, buckets, attempt))
                }
              }
              .toList()
          val failed = outcomes.filter { (_, result) -> result.isFailure }.map { it.first }.toSet()
          val replacements =
            prior?.replacements.orEmpty() +
              outcomes.mapNotNull { (original, result) ->
                result.getOrNull()?.let { StagedReplacement(original, it) }
              }
          if (failed.isNotEmpty()) {
            manifests.recordProgress(sealed, batch, attemptNumber, replacements, failed)
          } else {
            check(uploads.isSettled) { "The batch still has unsettled staging writes" }
            manifests.recordReceipt(sealed, batch, replacements)
          }
          failed.size
        }
      if (failedFiles > 0) return BatchResult(failedFiles = failedFiles)
    }
    val canFinish =
      index.toLong() + plan.maxConcurrentBatches >= plan.batchCount || attemptNumber > 1
    return BatchResult(readyToApply = canFinish && manifests.allStaged(sealed))
  }

  override suspend fun allStaged(deletion: ImpressionDeletion, plan: Plan): Boolean {
    val context = contextFor(deletion, deletion.toRequest())
    return context.manifests.allStaged(context.requirePlan(plan))
  }

  override suspend fun apply(
    deletion: ImpressionDeletion,
    plan: Plan,
    attemptNumber: Int,
    progress: ImpressionDeletionCoordinator.PublicationProgress,
  ) {
    val context = contextFor(deletion, deletion.toRequest())
    val sealed = context.requirePlan(plan)
    // Check and close the batch gates before taking the provider's publication fence.
    // Keep the number of simultaneous Storage operations bounded.
    for (indices in (0 until plan.batchCount).asSequence().chunked(maxFilesInParallel)) {
      coroutineScope {
        indices.map { async { context.manifests.closeBatchStaging(sealed, it) } }.awaitAll()
      }
    }
    context.manifests.withStagingAttempt(sealed, null, attemptNumber) { uploads ->
      val request = deletion.toRequest()
      publisher.apply(
        request,
        sealed,
        context,
        ImpressionScrubAttempt(request, attemptNumber, stagingUploads = uploads),
        progress,
      )
    }
  }

  private fun Context.deletionColumnError(column: String): String? =
    when {
      column !in eligibleColumns || column in protectedEventIdColumns ->
        "The selected Parquet column is not eligible for deletion"
      protectedIdentityColumns.isNotEmpty() ->
        "A labeler identity column is also used for protected impression data"
      else -> null
    }

  private suspend fun Context.requirePlan(plan: Plan? = null): SealedPlan {
    val sealed = checkNotNull(manifests.getPlan()) { "The deletion plan is not sealed" }
    check(plan == null || sealed.dispatch == plan) { "The sealed deletion plan changed" }
    return sealed
  }

  private suspend fun readIds(request: ImpressionScrubRequest): Set<String> =
    ImpressionScrubIdList.read(
      files.readIdFile(request),
      "reference_bucket",
      exactRankKeys = request.scope.purgeRankMaps,
    )

  private fun ImpressionDeletion.toRequest(rankCleanup: Boolean = false): ImpressionScrubRequest {
    check(hasCreateTime()) { "The deletion request has no admission time" }
    val provider = name.substringBefore("/impressionDeletions/")
    val providerId = provider.substringAfterLast('/')
    val deletionId = name.substringAfterLast('/')
    return ImpressionScrubRequest(
      scope =
        ImpressionScrubScope.ReferenceBuckets(
          dataProvider = provider,
          column = referenceBucketColumn,
          purgeRankMaps = purgeRankMaps,
        ),
      idFile = ScrubObjectVersion(inputFile.uri, inputFile.generation),
      inputFormat = inputFile.format,
      publicationOperationId =
        if (rankCleanup) deletionRankCleanupOperationId(providerId, deletionId)
        else deletionPublicationOperationId(providerId, deletionId),
      rawVersionCutoff = Instant.ofEpochSecond(createTime.seconds, createTime.nanos.toLong()),
    )
  }
}
