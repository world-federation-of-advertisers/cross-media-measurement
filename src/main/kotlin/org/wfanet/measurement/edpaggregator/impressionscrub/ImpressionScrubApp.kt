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
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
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
  /** Runs [onVerified] under the fence after [block] and staging cleanup succeed. */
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

  /** Verifies the selected column on an immutable, registered Parquet generation. */
  suspend fun validateParquetSchema(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
  ) {
    error("Parquet schema validation is not configured")
  }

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

@OptIn(ExperimentalCoroutinesApi::class)
suspend fun ImpressionScrubCatalog.Session.clearRankAssignments(
  scope: ImpressionScrubScope.ReferenceBuckets,
  buckets: Set<String>,
  attempt: ImpressionScrubAttempt,
  files: ImpressionScrubFiles,
  columnsByModelLine: Map<String, String>,
  maxFilesInParallel: Int,
) {
  val modelLines = columnsByModelLine.filterValues { it == scope.column }.keys
  if (modelLines.isEmpty()) return

  val extractor = UserIdDigestExtractor()
  val fingerprints = buckets.mapTo(HashSet()) { extractor.extract(ByteString.copyFromUtf8(it)) }
  rankMaps(modelLines)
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
