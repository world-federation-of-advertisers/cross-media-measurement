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

/**
 * The EDPA metadata portion of impression scrub publication.
 *
 * Implementations acquire a fence for the EDP, drain labeling and availability jobs, and prevent
 * concurrent publishers for the physical namespace. They must retain the fence while a prepared
 * publication needs reconciliation, even if the WorkItem attempt ends. Storage objects and
 * generations returned by the session must be verified against the authorized scope.
 */
interface ImpressionScrubPublicationStore {
  suspend fun withFencedScope(request: ImpressionScrubRequest, block: suspend (Scope) -> Unit)

  data class Publication(
    val original: ScrubObjectVersion,
    val staged: ScrubObjectVersion,
    val rankChecksum: ByteString? = null,
  )

  data class RetainedFile(
    val active: ScrubObjectVersion,
    val separatelyPinnedGenerations: Set<Long>,
  )

  data class RetiredOnlyFile(val uri: String, val separatelyPinnedGenerations: Set<Long>)

  interface Scope {
    val eventIdColumns: Set<String>

    fun activeFiles(): Flow<ScrubObjectVersion>

    fun fingerprintSources(): Flow<ScrubObjectVersion> = activeFiles()

    fun rankMaps(): Flow<ScrubRankMap> = error("Rank-map purge is not configured")

    fun retainedRankMaps(): Flow<ScrubObjectVersion> = error("Rank-map purge is not configured")

    fun retiredRankMaps(): Flow<String> = error("Rank-map purge is not configured")

    /** Prepared publications in this scope that are not committed to the authoritative catalog. */
    fun pendingPublications(): Flow<Publication>

    /** Durably reserves the old and verified staged generations before any physical overwrite. */
    suspend fun prepare(publication: Publication)

    /**
     * Atomically moves authoritative references to [published] and completes this journal entry.
     * Must compare the original generations and fence owner in the same transaction.
     */
    suspend fun commit(publication: Publication, published: ScrubObjectVersion)

    /** All kept object families, whether or not a file matched the current scrub request. */
    fun retainedFiles(): Flow<RetainedFile>

    /** Authorized object families that have archived versions but no live object. */
    fun retiredOnlyFiles(): Flow<RetiredOnlyFile>
  }
}

/** Publishes scrubbed files through a durable EDPA journal and exact GCS generation operations. */
class GcsImpressionScrubCatalog(
  private val metadata: ImpressionScrubPublicationStore,
  private val versions: GcsImpressionScrubVersions,
) : ImpressionScrubCatalog {
  override suspend fun withScope(
    request: ImpressionScrubRequest,
    block: suspend (ImpressionScrubCatalog.Session) -> Unit,
  ) {
    metadata.withFencedScope(request) { scope ->
      scope.pendingPublications().collect { publication ->
        val published =
          versions.reconcile(publication.original, publication.staged)
            ?: versions.publish(publication.original, publication.staged)
        scope.commit(publication, published)
      }

      block(
        object : ImpressionScrubCatalog.Session {
          override val eventIdColumns: Set<String> = scope.eventIdColumns

          override fun activeFiles(): Flow<ScrubObjectVersion> = scope.activeFiles()

          override fun fingerprintSources() = scope.fingerprintSources()

          override fun rankMaps() = scope.rankMaps()

          override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
            publish(
              ImpressionScrubPublicationStore.Publication(
                original.version,
                replacement.version,
                replacement.checksum,
              )
            )
          }

          override suspend fun purgeRetiredRankMaps(): Long {
            var recoverable = 0L
            scope.retainedRankMaps().collect { version ->
              recoverable += versions.purgeRetired(version, emptySet())
            }
            scope.retiredRankMaps().collect { uri ->
              recoverable += versions.purgeRetiredRankMap(uri)
            }
            return recoverable
          }

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            publish(ImpressionScrubPublicationStore.Publication(original, replacement))
          }

          private suspend fun publish(publication: ImpressionScrubPublicationStore.Publication) {
            scope.prepare(publication)
            val published = versions.publish(publication.original, publication.staged)
            scope.commit(publication, published)
          }

          override suspend fun purgeRetiredVersions(): Long {
            var recoverable = 0L
            scope.retainedFiles().collect { file ->
              recoverable += versions.purgeRetired(file.active, file.separatelyPinnedGenerations)
            }
            scope.retiredOnlyFiles().collect { file ->
              recoverable += versions.purgeRetiredOnly(file.uri, file.separatelyPinnedGenerations)
            }
            return recoverable
          }
        }
      )
    }
  }
}
