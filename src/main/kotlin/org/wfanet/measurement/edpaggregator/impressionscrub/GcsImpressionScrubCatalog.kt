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
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.firstOrNull

/**
 * The EDPA metadata portion of impression scrub publication.
 *
 * Implementations acquire a fence for the EDP, drain labeling and availability jobs, and prevent
 * concurrent publishers for the physical namespace. They must retain the fence while a prepared
 * publication needs reconciliation, even if the WorkItem attempt ends. Storage objects and
 * generations returned by the session must be verified against the authorized scope.
 */
interface ImpressionScrubPublicationStore {
  /**
   * If provided, [releaseOnSuccess] takes responsibility for releasing the drained fence after
   * [block] completes. If either fails, still attempt normal release.
   */
  suspend fun withFencedScope(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    releaseOnSuccess: (suspend () -> Unit)? = null,
    block: suspend (Scope) -> Unit,
  )

  data class Publication(
    val original: ScrubObjectVersion,
    val staged: ScrubObjectVersion,
    val rankChecksum: ByteString? = null,
    val destinationUri: String = original.uri,
    val relocatedRaw: Boolean = false,
  )

  interface Scope {
    val eventIdColumns: Set<String>

    fun rankMaps(modelLines: Set<String>): Flow<ScrubRankMap> =
      error("Rank-map purge is not configured")

    /** Prepared publications in this scope that are not committed to the authoritative catalog. */
    fun pendingPublications(): Flow<Publication>

    /** Durably reserves the old and verified staged generations before any physical overwrite. */
    suspend fun prepare(publication: Publication)

    /** Reserves an exact raw publication using the server's generation and fence validation. */
    suspend fun prepareRaw(publication: Publication): Publication

    /**
     * Atomically moves authoritative references to [published] and completes this journal entry.
     * Must compare the original generations and fence owner in the same transaction.
     */
    suspend fun commit(publication: Publication, published: ScrubObjectVersion)
  }
}

/** Publishes scrubbed files through a durable EDPA journal and exact GCS generation operations. */
class GcsImpressionScrubCatalog(
  private val metadata: ImpressionScrubPublicationStore,
  private val versions: GcsImpressionScrubVersions,
  private val stagingPrefixFor: (String) -> String,
) : ImpressionScrubCatalog {
  override suspend fun withScope(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    onVerified: (suspend () -> Unit)?,
    block: suspend (ImpressionScrubCatalog.Session) -> Unit,
  ) {
    val stagingPrefix =
      stagingPrefixFor(request.scope.dataProvider).trimEnd('/') + "/" + attempt.operationId
    metadata.withFencedScope(request, attempt, releaseOnSuccess = onVerified) { scope ->
      val cutoff = request.rawVersionCutoff

      suspend fun publishAndCommit(
        publication: ImpressionScrubPublicationStore.Publication,
        reconcile: Boolean,
      ) {
        val original = publication.original
        val staged = publication.staged
        var current = publication
        val destination =
          if (publication.relocatedRaw) {
            versions.relocateRaw(original, staged, publication.destinationUri, checkNotNull(cutoff))
          } else if (publication.destinationUri != original.uri) {
            val prior =
              if (reconcile)
                versions.reconcileRankReplacement(original, staged, publication.destinationUri)
              else null
            prior ?: versions.publishRankReplacement(original, staged, publication.destinationUri)
          } else {
            try {
              val prior = if (reconcile) versions.reconcile(original, staged) else null
              prior ?: versions.publish(original, staged)
            } catch (failure: Exception) {
              if (
                failure is kotlinx.coroutines.CancellationException ||
                  failure is InterruptedException
              ) {
                throw failure
              }
              if (cutoff == null || !versions.isDisplacedRaw(original, cutoff)) {
                throw failure
              }
              current = scope.prepareRaw(publication.copy(relocatedRaw = true))
              versions.relocateRaw(original, staged, current.destinationUri, cutoff)
            }
          }
        scope.commit(current, destination)
      }

      do {
        var reconciled = false
        scope.pendingPublications().collect { publication ->
          val raw =
            publication.relocatedRaw || publication.destinationUri == publication.original.uri
          if (raw) {
            // The journal pins an exact private staging object; a current plan cannot re-certify
            // an object prepared by an earlier worker.
            check(
              publication.staged.uri
                .substringAfterLast('/')
                .startsWith(ImpressionScrubAttempt.RAW_REPLACEMENT_NAME_PREFIX)
            ) {
              "Pending raw replacement was staged without clearing all configured identities"
            }
          }
          publishAndCommit(publication, reconcile = true)
          reconciled = true
        }
        // The server checks healing pins only once there is no unfinished publication.
      } while (reconciled)

      block(
        object : ImpressionScrubCatalog.Session {
          override val eventIdColumns: Set<String> = scope.eventIdColumns

          override fun rankMaps(modelLines: Set<String>) = scope.rankMaps(modelLines)

          override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
            publish(
              ImpressionScrubPublicationStore.Publication(
                original.version,
                replacement.version,
                replacement.checksum,
                replacement.destinationUri,
              )
            )
          }

          override suspend fun publishIfCurrent(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ): Boolean {
            if (!versions.isCurrent(original)) return false
            publish(
              ImpressionScrubPublicationStore.Publication(original, replacement),
              exactRaw = true,
            )
            return true
          }

          override suspend fun publishRelocatedRaw(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            publish(
              ImpressionScrubPublicationStore.Publication(
                original,
                replacement,
                relocatedRaw = true,
              ),
              exactRaw = true,
            )
          }

          private suspend fun publish(
            publication: ImpressionScrubPublicationStore.Publication,
            exactRaw: Boolean = false,
          ) {
            val prepared =
              if (exactRaw) {
                scope.prepareRaw(publication)
              } else {
                scope.prepare(publication)
                publication
              }
            publishAndCommit(prepared, reconcile = false)
          }
        }
      )

      // A recovered or newly prepared publication must be finalized before erasing
      // the exact staged version it needs. Deletion does not succeed while a staged
      // copy is recoverable, even after registered replacements are published.
      check(scope.pendingPublications().firstOrNull() == null) {
        "Deletion pending: a staged publication needs reconciliation"
      }
      versions.purgeStagedReplacements(stagingPrefix, attempt.number)
    }
  }
}
