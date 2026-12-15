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

import com.google.protobuf.ByteString
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek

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

/** The authoritative catalog and fencing boundary for a scrub scope. */
interface ImpressionScrubCatalog {
  /**
   * After [block] and staging cleanup succeed, runs [onVerified] with the fence still held. A
   * successful [onVerified] must release the fence.
   */
  suspend fun withScope(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    onVerified: (suspend () -> Unit)? = null,
    block: suspend (Session) -> Unit,
  )

  interface Session {
    /** All raw columns whose original value is needed for event-ID fingerprinting. */
    val eventIdColumns: Set<String>

    /** Current rank maps for the provider and selected model lines. */
    fun rankMaps(modelLines: Set<String>): Flow<ScrubRankMap> =
      error("Rank-map purge is not configured")

    suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
      error("Rank-map purge is not configured")
    }

    /** Applies a batch receipt only if its exact source is still the live generation. */
    suspend fun publishIfCurrent(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
    ): Boolean = error("Batched publication is not configured")

    /** Reports the verified destination before moving its registration. */
    suspend fun publishRelocatedRaw(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
    ): Unit = error("Managed raw publication is not configured")
  }
}

/** Enclave-only access to exact input generations and encrypted staging writes. */
interface ImpressionScrubFiles {
  class InvalidParquetSchema(message: String, cause: Throwable? = null) :
    IllegalArgumentException(message, cause)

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

  /** Rewrites a rank map with its remaining assignments and verifies the encrypted replacement. */
  suspend fun stageRankMap(
    original: ScrubRankMap,
    scope: ImpressionScrubScope.ReferenceBuckets,
    fingerprints: Set<UserIdDigest>,
    attempt: ImpressionScrubAttempt,
  ): StagedRankMap? = error("Rank-map purge is not configured")
}

private val parquetFailureLogger = Logger.getLogger(ImpressionScrubFiles::class.java.name)
private val parquetFileProcessingFailures =
  Instrumentation.meter
    .counterBuilder("edpa.impression_deletion.parquet_file_processing_failures")
    .setDescription("Failed attempts to process a registered Parquet file version")
    .setUnit("{file}")
    .build()

/** Records per-file failures without canceling other reads or writes in the batch. */
suspend fun ImpressionScrubFiles.tryStageParquet(
  original: ScrubObjectVersion,
  scope: ImpressionScrubScope.ReferenceBuckets,
  buckets: Set<String>,
  attempt: ImpressionScrubAttempt,
): Result<ScrubObjectVersion?> =
  try {
    Result.success(stageParquet(original, scope, buckets, attempt))
  } catch (e: Exception) {
    if (e is CancellationException || e is InterruptedException) throw e
    // Exception messages may include impression data. Log only the location and error type.
    parquetFailureLogger.warning(
      "Unable to process registered impression file ${original.uri}#${original.generation} " +
        "(${e.javaClass.simpleName})"
    )
    parquetFileProcessingFailures.add(1)
    Result.failure(e)
  }

@OptIn(ExperimentalCoroutinesApi::class)
suspend fun ImpressionScrubCatalog.Session.clearRankAssignments(
  scope: ImpressionScrubScope.ReferenceBuckets,
  buckets: Set<String>,
  attempt: ImpressionScrubAttempt,
  files: ImpressionScrubFiles,
  columnsByModelLine: Map<String, String>,
  maxFilesInParallel: Int,
  beforeWriting: suspend () -> Unit = {},
) {
  val modelLines = columnsByModelLine.filterValues { it == scope.column }.keys
  if (modelLines.isEmpty()) return

  val extractor = UserIdDigestExtractor()
  val fingerprints = buckets.mapTo(HashSet()) { extractor.extract(ByteString.copyFromUtf8(it)) }
  val maps = rankMaps(modelLines).toList()
  beforeWriting()
  maps
    .asFlow()
    .flatMapMerge(concurrency = maxFilesInParallel) { original ->
      flow {
        val prepared =
          try {
            Result.success(files.stageRankMap(original, scope, fingerprints, attempt))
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
}
