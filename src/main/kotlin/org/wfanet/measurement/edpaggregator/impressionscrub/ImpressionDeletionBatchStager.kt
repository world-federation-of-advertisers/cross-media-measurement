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
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionPublicationOperationId
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionRankCleanupOperationId
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.InvalidInput
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.Plan
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.SealedPlan
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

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
    val inventory: Flow<ImpressionScrubFileFamily>,
    val eligibleColumns: Set<String>,
    val protectedEventIdColumns: Set<String>,
    val canPreserveArchives: Boolean,
    val canPurgeRankMaps: Boolean,
    val cleanupStaging: suspend () -> Unit,
    val savedRawFingerprintSources: Flow<RawFingerprintSource> = emptyFlow(),
    val protectedIdentityColumns: Set<String> = emptySet(),
    val archiveInventory: ((ScrubObjectVersion) -> Boolean) -> Flow<ImpressionScrubFileFamily> = {
      inventory
    },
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
      plan: SealedPlan,
      context: Context,
      attempt: ImpressionScrubAttempt,
      progress: ImpressionDeletionCoordinator.PublicationProgress,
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
    context.manifests.getPlan()?.let {
      return it.dispatch
    }
    val scope = request.scope
    if (
      scope.column !in context.eligibleColumns || scope.column in context.protectedEventIdColumns
    ) {
      throw InvalidInput("The selected Parquet column is not eligible for deletion")
    }
    if (context.protectedIdentityColumns.isNotEmpty()) {
      throw InvalidInput("A labeler identity column is also used for protected impression data")
    }
    if (scope.archiveAction == PURGE_ARCHIVED_FILES && !context.canPreserveArchives) {
      throw InvalidInput("The DataProvider has no archive storage configured")
    }
    if (scope.purgeRankMaps && !context.canPurgeRankMaps) {
      throw InvalidInput("The DataProvider has no rank map storage configured")
    }
    // A permanent input error may release the reservation only before sealing the plan.
    try {
      readIds(request)
    } catch (_: StagedImpressionScrubIdFile.MissingGeneration) {
      throw InvalidInput("The staged ID file generation was not found")
    } catch (_: CharacterCodingException) {
      throw InvalidInput("The input file is not valid UTF-8")
    } catch (e: IllegalArgumentException) {
      throw InvalidInput(e.message ?: "The input file is invalid")
    }
    return context.manifests
      .seal(
        attemptNumber,
        config,
        context.inventory,
        scope.purgeRankMaps || scope.archiveAction == PURGE_ARCHIVED_FILES,
      )
      .dispatch
  }

  override suspend fun getPlan(deletion: ImpressionDeletion): Plan =
    contextFor(deletion, deletion.toRequest()).requirePlan().dispatch

  @OptIn(ExperimentalCoroutinesApi::class)
  override suspend fun scanForRanks(deletion: ImpressionDeletion, plan: Plan, index: Int): Boolean {
    val request = deletion.toRequest()
    val context = contextFor(deletion, request)
    val manifests = context.manifests
    val sealed = context.requirePlan(plan)
    val batch = manifests.loadBatch(sealed, index)
    if (manifests.loadRankMatches(sealed, batch) == null) {
      manifests.assertPredecessorRankScanned(sealed, index)
      val buckets = readIds(request)
      val matches =
        sources(batch, keepArchives = true)
          .flatMapMerge(concurrency = maxFilesInParallel) { source ->
            flow {
              val version = RawFingerprintSource(source.version, source.archived)
              if (files.hasMatchingBucket(version, request.scope, buckets)) emit(source.version)
            }
          }
          .toList()
      manifests.recordRankMatches(sealed, batch, matches.toSet())
    }
    return index.toLong() + plan.maxConcurrentBatches >= plan.batchCount &&
      manifests.allRankScansComplete(sealed)
  }

  override suspend fun allRankScansComplete(deletion: ImpressionDeletion, plan: Plan): Boolean {
    val context = contextFor(deletion, deletion.toRequest())
    return context.manifests.allRankScansComplete(context.requirePlan(plan))
  }

  override suspend fun cleanRanks(
    deletion: ImpressionDeletion,
    plan: Plan,
    attemptNumber: Int,
    progress: ImpressionDeletionCoordinator.PublicationProgress,
  ) {
    val request = deletion.toRequest(rankCleanup = true)
    val context = contextFor(deletion, request)
    val sealed = context.requirePlan(plan)
    context.manifests.withStagingAttempt(sealed, null, attemptNumber, rankCleanup = true) { uploads
      ->
      publisher.cleanRanks(
        request,
        sealed,
        context,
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
  ): Boolean {
    val request = deletion.toRequest()
    val context = contextFor(deletion, request)
    val manifests = context.manifests
    val sealed = context.requirePlan(plan)
    val batch = manifests.loadBatch(sealed, index)
    if (manifests.loadReceipt(sealed, batch) == null) {
      manifests.assertPredecessorStaged(sealed, index)
      val rankMatches =
        if (deletion.purgeRankMaps) checkNotNull(manifests.loadRankMatches(sealed, batch)) else null
      val planId = ImpressionDeletionTasks.id(ImpressionDeletionTasks.plan(deletion.name))
      val results =
        manifests.withStagingAttempt(sealed, index, attemptNumber) { uploads ->
          val attempt =
            ImpressionScrubAttempt(
              request,
              attemptNumber,
              ImpressionScrubAttempt.Batch(planId, index),
              uploads,
            )
          var inputIds: Set<String>? = null
          sources(batch, keepArchives = request.scope.archiveAction == PURGE_ARCHIVED_FILES)
            .filter { rankMatches == null || it.version in rankMatches }
            .flatMapMerge(concurrency = maxFilesInParallel) { source ->
              val buckets = inputIds ?: readIds(request).also { inputIds = it }
              val original = source.version
              flow<ArchiveStageResult> {
                val staged =
                  try {
                    if (source.archived)
                      files.stageArchivedParquet(original, request.scope, buckets, attempt)
                    else files.stageParquet(original, request.scope, buckets, attempt)
                  } catch (e: CancellationException) {
                    throw e
                  } catch (e: Exception) {
                    if (
                      !source.archived ||
                        source.pinned ||
                        !files.isArchivedParquetUnavailable(original, request.scope)
                    ) {
                      throw e
                    }
                    emit(ArchiveStageResult.Unavailable(original))
                    return@flow
                  }
                if (staged != null) {
                  emit(ArchiveStageResult.Replaced(StagedReplacement(original, staged)))
                }
              }
            }
            .toList()
        }
      manifests.recordReceipt(
        sealed,
        batch,
        results.filterIsInstance<ArchiveStageResult.Replaced>().map { it.replacement },
        results.filterIsInstance<ArchiveStageResult.Unavailable>().mapTo(mutableSetOf()) {
          it.source
        },
      )
    }
    return index.toLong() + plan.maxConcurrentBatches >= plan.batchCount &&
      manifests.allStaged(sealed)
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

  private data class Source(
    val version: ScrubObjectVersion,
    val archived: Boolean,
    val pinned: Boolean = false,
  )

  private sealed interface ArchiveStageResult {
    data class Replaced(val replacement: StagedReplacement) : ArchiveStageResult

    data class Unavailable(val source: ScrubObjectVersion) : ArchiveStageResult
  }

  private fun sources(batch: ImpressionScrubBatch, keepArchives: Boolean) = flow {
    for (family in batch.families) {
      val live = family.live
      if (live != null) emit(Source(ScrubObjectVersion(family.uri, live.number), archived = false))
      if (keepArchives) {
        for (archived in family.archived) {
          if (!archived.isSoftDeleted) {
            emit(
              Source(
                ScrubObjectVersion(family.uri, archived.number),
                archived = true,
                pinned = archived.number in family.pinnedArchivedGenerations,
              )
            )
          }
        }
      }
    }
  }

  private suspend fun Context.requirePlan(plan: Plan? = null): SealedPlan {
    val sealed = checkNotNull(manifests.getPlan()) { "The deletion plan is not sealed" }
    check(plan == null || sealed.dispatch == plan) { "The sealed deletion plan changed" }
    return sealed
  }

  private suspend fun readIds(request: ImpressionScrubRequest): Set<String> =
    ImpressionScrubIdList.read(files.readIdFile(request), "reference_bucket")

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
          archiveAction = archivedFilesAction,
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
