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

import com.google.protobuf.Any
import com.google.protobuf.ByteString
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication.WorkItemExecutionContext

data class RawFingerprintSource(
  val version: ScrubObjectVersion,
  val archived: Boolean,
  val isSoftDeleted: Boolean = false,
)

data class ScrubRankMap(
  val version: ScrubObjectVersion,
  val checksum: ByteString?,
  val encryptedDek: EncryptedDek,
  val modelLine: String,
)

data class StagedRankMap(
  val version: ScrubObjectVersion,
  val checksum: ByteString,
  val destinationUri: String,
)

/** One raw object family whose archived versions may still be recoverable. */
data class RawScrubArchiveFamily(
  val uri: String,
  val live: ScrubObjectVersion?,
  val pinnedGenerations: Set<Long>,
  // A present key with a null value proves that this exact generation had no matches.
  val stagedGenerations: Map<Long, ScrubObjectVersion?> = emptyMap(),
  // The authoritative registrations now point to managed copies.
  val relocatedGenerations: Set<Long> = emptySet(),
) {
  suspend fun replacementFor(
    version: ScrubObjectVersion,
    stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
  ): ScrubObjectVersion? {
    check(version.uri == uri)
    return if (stagedGenerations.containsKey(version.generation)) {
      stagedGenerations[version.generation]
    } else {
      stage(version)
    }
  }
}

/** The authoritative catalog and fencing boundary for a scrub scope. */
interface ImpressionScrubCatalog {
  /** Holds the scope fence until [block] returns or throws. */
  suspend fun withScope(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    block: suspend (Session) -> Unit,
  )

  interface Session {
    /** All raw columns whose original value is needed for event-ID fingerprinting. */
    val eventIdColumns: Set<String>

    /** Active files in this scope, including any successfully published by an earlier attempt. */
    fun activeFiles(): Flow<ScrubObjectVersion>

    /** Raw generations from which retained rank maps could have been built. */
    fun fingerprintSources(): Flow<RawFingerprintSource> =
      activeFiles().map { RawFingerprintSource(it, archived = false) }

    /** All current rank maps belonging to the provider, across models and dates. */
    fun rankMaps(): Flow<ScrubRankMap> = error("Rank-map purge is not configured")

    suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
      error("Rank-map purge is not configured")
    }

    /** Compare-and-set the original generation to a verified replacement. */
    suspend fun publish(original: ScrubObjectVersion, replacement: ScrubObjectVersion)

    /** Applies a batch receipt only if its exact source is still the live generation. */
    suspend fun publishIfCurrent(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
    ): Boolean = error("Batched publication is not configured")

    /** Reports the verified destination before moving its registration. */
    suspend fun publishRelocatedRaw(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
      beforeCommit: (ScrubObjectVersion) -> Unit,
    ): Unit = error("Managed raw publication is not configured")

    suspend fun purgeRetiredRankMaps(): Long = error("Rank-map purge is not configured")

    /** Additional model lines with recoverable rank archives, excluding [liveModelLines]. */
    suspend fun archivedRankModelLines(liveModelLines: Set<String>): Set<String> =
      error("Archive rewriting is not configured")

    suspend fun clearArchivedRankMaps(
      stage: suspend (ScrubRankMap, String) -> StagedRankMap?
    ): Long = error("Archive rewriting is not configured")

    suspend fun clearArchivedRawFiles(
      stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?
    ): Long = error("Archive rewriting is not configured")

    /** Purge retired versions in this scope; return how many are still recoverable. */
    suspend fun purgeRetiredVersions(): Long

    suspend fun purgeRetiredVersionsFrom(families: Flow<RawScrubArchiveFamily>): Long =
      purgeRetiredVersions()

    suspend fun clearArchivedRawFilesFrom(
      families: Flow<RawScrubArchiveFamily>,
      stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
    ): Long = clearArchivedRawFiles(stage)
  }
}

/** Enclave-only access to exact input generations and encrypted staging writes. */
interface ImpressionScrubFiles {
  /**
   * Reads and optionally decrypts the staged request using only this DataProvider's credentials.
   */
  suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray

  /** Returns a verified encrypted replacement, or null when no rows matched. */
  suspend fun stageParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion?

  /** Returns null when the archive has no match or predates the requested column. */
  suspend fun stageArchivedParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion? = stageParquet(original, scope, buckets, attempt)

  /** Whether the exact scoped archive is missing from the readable GCS inventory. */
  suspend fun isArchivedParquetUnavailable(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
  ): Boolean = false

  /** Stages an exact registered generation already scanned and found to contain no matches. */
  suspend fun stageUnchangedRaw(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    attempt: ImpressionScrubAttempt,
  ): ScrubObjectVersion = error("Managed raw publication is not configured")

  /** Checks the deletion column in an exact file generation without writing a replacement. */
  suspend fun hasMatchingBucket(
    original: RawFingerprintSource,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
  ): Boolean = error("Rank-match scans are not configured")

  /** Finds the fingerprints used by rankers without changing the raw impression. */
  suspend fun collectRankFingerprints(
    original: RawFingerprintSource,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
    userIdColumns: Set<String>,
    emit: (column: String, digest: UserIdDigest) -> Unit,
  ) {
    error("Rank-map purge is not configured")
  }

  /** Rewrites a rank map with its remaining assignments and verifies the encrypted replacement. */
  suspend fun stageRankMap(
    original: ScrubRankMap,
    scope: ImpressionScrubScope.ReferenceBuckets,
    fingerprints: Set<UserIdDigest>,
    attempt: ImpressionScrubAttempt,
  ): StagedRankMap? = error("Rank-map purge is not configured")

  /** Stages an archived rank map bound to the logical key where it will be kept. */
  suspend fun stageArchivedRankMap(
    original: ScrubRankMap,
    destinationUri: String,
    scope: ImpressionScrubScope.ReferenceBuckets,
    fingerprints: Set<UserIdDigest>,
    attempt: ImpressionScrubAttempt,
  ): StagedRankMap? = error("Archive rewriting is not configured")
}

/** Runs a scoped, leased impression scrub from a staged ID file. */
class ImpressionScrubApp(
  subscriptionId: String,
  queueSubscriber: QueueSubscriber,
  workItems: WorkItemsCoroutineStub,
  workItemAttempts: WorkItemAttemptsCoroutineStub,
  private val catalog: ImpressionScrubCatalog,
  private val files: ImpressionScrubFiles,
  private val referenceBucketColumnsByProvider: Map<String, Set<String>>,
  private val rankUserIdColumnsByProvider: Map<String, Map<String, String>>,
  private val checkSubmission: suspend (String, ImpressionScrubRequest, Any) -> Unit,
  private val maxFilesInParallel: Int = 1,
) :
  BaseTeeApplication(
    subscriptionId = subscriptionId,
    queueSubscriber = queueSubscriber,
    parser = WorkItem.parser(),
    workItemsStub = workItems,
    workItemAttemptsStub = workItemAttempts,
  ) {

  init {
    require(maxFilesInParallel > 0) { "The file processing limit must be positive" }
  }

  override suspend fun runWork(message: Any): Unit =
    error("Impression deletion requires a reserved WorkItem")

  public override suspend fun runWorkForAttempt(message: Any, context: WorkItemExecutionContext) {
    val request = ImpressionScrubWorkItems.parse(message)
    val scope = request.scope
    require(referenceBucketColumnsByProvider[scope.dataProvider]?.contains(scope.column) == true) {
      "The requested column is not configured as a VID labeler identity column for the DataProvider"
    }
    checkSubmission(context.workItemName, request, message)
    val deletionAttempt = ImpressionScrubAttempt(request, context.attemptNumber)
    val buckets = ImpressionScrubIdList.read(files.readIdFile(request), "reference_bucket")
    catalog.withScope(request, deletionAttempt) { session ->
      require(scope.column !in session.eventIdColumns) {
        "Cannot scrub a column mapped to event_id.id"
      }
      if (scope.purgeRankMaps) {
        session.clearRankAssignments(
          scope,
          buckets,
          deletionAttempt,
          files,
          rankUserIdColumnsByProvider[scope.dataProvider].orEmpty(),
          maxFilesInParallel,
        )
      }
      val stageRaw: suspend (ScrubObjectVersion) -> ScrubObjectVersion? = {
        files.stageParquet(it, scope, buckets, deletionAttempt)
      }
      session.scrubFiles(stageRaw)
      val remainingRawArchives =
        when (scope.archiveAction) {
          PURGE_ARCHIVED_FILES ->
            session.clearArchivedRawFiles {
              files.stageArchivedParquet(it, scope, buckets, deletionAttempt)
            }
          DELETE_ARCHIVED_FILES -> session.purgeRetiredVersions()
          else -> error("Unexpected archived files action")
        }
      check(remainingRawArchives == 0L) {
        "Deletion pending: affected raw archives remain recoverable"
      }
    }
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  private suspend fun ImpressionScrubCatalog.Session.scrubFiles(
    stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?
  ) {
    suspend fun prepare(original: ScrubObjectVersion): ScrubObjectVersion? {
      val replacement = stage(original) ?: return null
      check(original != replacement) { "A scrub replacement must be a new generation" }
      return replacement
    }

    if (maxFilesInParallel == 1) {
      activeFiles().collect { original ->
        prepare(original)?.let { replacement -> publish(original, replacement) }
      }
      return
    }

    activeFiles()
      .flatMapMerge(concurrency = maxFilesInParallel) { original ->
        flow {
          val prepared =
            try {
              Result.success(prepare(original))
            } catch (e: CancellationException) {
              throw e
            } catch (e: Exception) {
              // Report an ordinary stage failure to the journal writer without cancelling a
              // publication already between prepare and commit.
              Result.failure(e)
            }
          emit(original to prepared)
        }
      }
      // A worker can stage one replacement while the sole journal writer publishes another.
      // Backpressure keeps completed stages from accumulating when publication is slower.
      .buffer(0)
      .collect { (original, prepared) ->
        prepared.getOrThrow()?.let { replacement -> publish(original, replacement) }
      }
  }
}

private const val MAX_RANK_FINGERPRINTS = 10_000_000

@OptIn(ExperimentalCoroutinesApi::class)
suspend fun ImpressionScrubCatalog.Session.clearRankAssignments(
  scope: ImpressionScrubScope.ReferenceBuckets,
  buckets: Set<String>,
  attempt: ImpressionScrubAttempt,
  files: ImpressionScrubFiles,
  columnsByModelLine: Map<String, String>,
  maxFilesInParallel: Int,
  rankFingerprintSources: Flow<RawFingerprintSource>? = null,
  onUnreadableRankArchive: suspend () -> Unit = {},
) {
  fun columnFor(modelLine: String): String =
    checkNotNull(columnsByModelLine[modelLine]) {
      "No scalar rank user ID column configured for model line " + modelLine
    }

  val maps = rankMaps().toList()
  val liveModelLines = maps.mapTo(mutableSetOf()) { it.modelLine }
  // Validate every model line needed for live or archived maps before publishing a replacement.
  val modelLines =
    if (scope.archiveAction == PURGE_ARCHIVED_FILES) {
      liveModelLines + archivedRankModelLines(liveModelLines)
    } else {
      liveModelLines
    }
  val columns = modelLines.mapTo(mutableSetOf(), ::columnFor)
  val fingerprintsByColumn = columns.associateWith { mutableSetOf<UserIdDigest>() }
  if (fingerprintsByColumn.isNotEmpty()) {
    var numFingerprints = 0
    (rankFingerprintSources ?: fingerprintSources())
      .flatMapMerge(concurrency = maxFilesInParallel) { source ->
        flow<Unit> {
          if (source.isSoftDeleted) {
            onUnreadableRankArchive()
            error("Cannot identify rank entries: a required raw Parquet generation is unreadable")
          }
          try {
            files.collectRankFingerprints(source, scope, buckets, columns) { column, digest ->
              // Readers emit from their IO contexts. Keep one limit across all columns and files.
              synchronized(fingerprintsByColumn) {
                if (fingerprintsByColumn.getValue(column).add(digest)) {
                  numFingerprints++
                  check(numFingerprints <= MAX_RANK_FINGERPRINTS) {
                    "Too many user IDs in one rank-map purge request; submit a smaller list"
                  }
                }
              }
            }
          } catch (e: CancellationException) {
            throw e
          } catch (e: Exception) {
            if (source.archived && files.isArchivedParquetUnavailable(source.version, scope)) {
              onUnreadableRankArchive()
            }
            throw e
          }
        }
      }
      .collect()
  }
  fun fingerprintsFor(map: ScrubRankMap): Set<UserIdDigest> =
    fingerprintsByColumn.getValue(columnFor(map.modelLine))

  maps
    .asFlow()
    .flatMapMerge(concurrency = maxFilesInParallel) { original ->
      flow {
        val prepared =
          try {
            Result.success(files.stageRankMap(original, scope, fingerprintsFor(original), attempt))
          } catch (e: CancellationException) {
            throw e
          } catch (e: Exception) {
            // Let the collector finish any publication already between prepare and commit.
            Result.failure(e)
          }
        emit(original to prepared)
      }
    }
    .buffer(0)
    .collect { (original, prepared) ->
      prepared.getOrThrow()?.let { replacement -> publishRankMap(original, replacement) }
    }
  // Complete rank cleanup before changing the raw sources used to recover fingerprints on retry.
  val remainingRankArchives =
    when (scope.archiveAction) {
      PURGE_ARCHIVED_FILES ->
        clearArchivedRankMaps { original, destination ->
          files.stageArchivedRankMap(
            original,
            destination,
            scope,
            fingerprintsFor(original),
            attempt,
          )
        }
      DELETE_ARCHIVED_FILES -> purgeRetiredRankMaps()
      else -> error("Unexpected archived files action")
    }
  check(remainingRankArchives == 0L) {
    "Deletion pending: affected rank-map archives remain recoverable"
  }
}
