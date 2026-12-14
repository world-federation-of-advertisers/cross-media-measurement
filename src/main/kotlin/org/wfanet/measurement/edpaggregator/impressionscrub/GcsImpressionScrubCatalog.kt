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
import java.security.MessageDigest
import java.util.Base64
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.fold
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubVersions.Companion.ARCHIVE_ORIGIN
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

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

  data class RetainedFile(
    val active: ScrubObjectVersion,
    val separatelyPinnedGenerations: Set<Long>,
  )

  data class RetiredOnlyFile(val uri: String, val separatelyPinnedGenerations: Set<Long>)

  data class RankArchiveFamily(
    val uri: String,
    val active: Long?,
    val encryptedDek: EncryptedDek,
    val modelLine: String,
  )

  interface Scope {
    val eventIdColumns: Set<String>

    fun activeFiles(): Flow<ScrubObjectVersion>

    fun fingerprintSources(): Flow<RawFingerprintSource> =
      activeFiles().map { RawFingerprintSource(it, archived = false) }

    fun rankMaps(): Flow<ScrubRankMap> = error("Rank-map purge is not configured")

    fun retainedRankMaps(): Flow<ScrubObjectVersion> = error("Rank-map purge is not configured")

    fun retiredRankMaps(): Flow<String> = error("Rank-map purge is not configured")

    fun archivedRankMaps(): Flow<RankArchiveFamily> = error("Rank-map purge is not configured")

    /** Prepared publications in this scope that are not committed to the authoritative catalog. */
    fun pendingPublications(): Flow<Publication>

    /** Durably reserves the old and verified staged generations before any physical overwrite. */
    suspend fun prepare(publication: Publication)

    /** Reserves an exact raw publication using the server's generation and fence validation. */
    suspend fun prepareRaw(publication: Publication): Publication {
      prepare(publication)
      return publication
    }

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
  private val stagingPrefixFor: (String) -> String,
  private val archivePrefixFor: (String) -> String? = { null },
  private val managedRawPrefixFor: (String) -> String? = { null },
  private val maxFilesInParallel: Int = 1,
) : ImpressionScrubCatalog {
  init {
    require(maxFilesInParallel > 0)
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  private suspend fun <T> Flow<T>.countRecoverable(process: suspend (T) -> Long): Long =
    flatMapMerge(concurrency = maxFilesInParallel) { item -> flow { emit(process(item)) } }
      .fold(0L, Math::addExact)

  override suspend fun withScope(
    request: ImpressionScrubRequest,
    attempt: ImpressionScrubAttempt,
    onVerified: (suspend () -> Unit)?,
    block: suspend (ImpressionScrubCatalog.Session) -> Unit,
  ) {
    val stagingPrefix =
      stagingPrefixFor(request.scope.dataProvider).trimEnd('/') + "/" + attempt.operationId
    val archivePrefix = archivePrefixFor(request.scope.dataProvider)
    if (request.scope.archiveAction == PURGE_ARCHIVED_FILES) {
      requireNotNull(archivePrefix) { "This DataProvider has no archive storage configured" }
    }
    metadata.withFencedScope(request, attempt, releaseOnSuccess = onVerified) { scope ->
      val cutoff = request.rawVersionCutoff
      val managedPrefix = managedRawPrefixFor(request.scope.dataProvider)

      suspend fun publishAndCommit(
        publication: ImpressionScrubPublicationStore.Publication,
        reconcile: Boolean,
        beforeCommit: (ScrubObjectVersion) -> Unit = {},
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
              if (
                managedPrefix == null ||
                  cutoff == null ||
                  !versions.isDisplacedRaw(original, cutoff)
              ) {
                throw failure
              }
              current = scope.prepareRaw(publication.copy(relocatedRaw = true))
              versions.relocateRaw(original, staged, current.destinationUri, cutoff)
            }
          }
        beforeCommit(destination)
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

          override fun activeFiles(): Flow<ScrubObjectVersion> = scope.activeFiles()

          override fun fingerprintSources() = scope.fingerprintSources()

          override fun rankMaps() = scope.rankMaps()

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

          override suspend fun purgeRetiredRankMaps(): Long {
            check(scope.pendingPublications().firstOrNull() == null) {
              "Deletion pending: a staged publication needs reconciliation"
            }
            var recoverable = deleteSavedArchives(archivePrefix?.let { "$it/ranks" })
            scope.retainedRankMaps().collect { version ->
              recoverable += versions.purgeRetired(version, emptySet())
            }
            scope.retiredRankMaps().collect { uri ->
              recoverable += versions.purgeRetiredRankMap(uri)
            }
            return recoverable
          }

          override suspend fun archivedRankModelLines(liveModelLines: Set<String>): Set<String> {
            val prefix = "${checkNotNull(archivePrefix)}/ranks"
            val families = scope.archivedRankMaps().toList().associateBy { it.uri }
            val modelLines = liveModelLines.toMutableSet()
            versions.archiveUris(prefix).collect { uri ->
              val archive = versions.currentArchive(uri)
              if (archive != null) {
                modelLines += rankArchiveFamily(families, archive).modelLine
              }
            }
            for (family in families.values) {
              if (
                family.modelLine !in modelLines &&
                  versions.hasRetiredRankVersions(family.uri, family.active)
              ) {
                modelLines += family.modelLine
              }
            }
            return modelLines - liveModelLines
          }

          override suspend fun clearArchivedRankMaps(
            stage: suspend (ScrubRankMap, String) -> StagedRankMap?
          ): Long {
            check(scope.pendingPublications().firstOrNull() == null) {
              "Deletion pending: a staged publication needs reconciliation"
            }
            val prefix = "${checkNotNull(archivePrefix)}/ranks"
            // Read registrations after the active swaps, so each retired original is
            // included.
            val families = scope.archivedRankMaps().toList().associateBy { it.uri }
            var recoverable =
              clearSavedArchives(prefix) { archive ->
                val family = rankArchiveFamily(families, archive)
                val dek = EncryptedDek.parseFrom(decode(archive, ARCHIVE_RANK_DEK))
                val original =
                  ScrubRankMap(
                    archive.version,
                    ByteString.copyFrom(decode(archive, ARCHIVE_RANK_CHECKSUM)),
                    dek,
                    family.modelLine,
                  )
                stage(original, archive.version.uri)?.let {
                  Replacement(it.version, rankMetadata(dek, it.checksum))
                }
              }
            for (family in families.values) {
              recoverable +=
                versions.transformRetired(
                  family.uri,
                  family.active,
                  emptySet(),
                  includeRetiredLive = family.active == null,
                ) { original ->
                  saveArchive(prefix, "rank", original) { destination ->
                    val map = ScrubRankMap(original, null, family.encryptedDek, family.modelLine)
                    stage(map, destination)?.let {
                      Replacement(it.version, rankMetadata(family.encryptedDek, it.checksum))
                    }
                  }
                }
            }
            return recoverable
          }

          override suspend fun clearArchivedRawFiles(
            stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?
          ): Long = clearArchivedRawFilesFrom(legacyRawArchiveFamilies(), stage)

          override suspend fun clearArchivedRawFilesFrom(
            families: Flow<RawScrubArchiveFamily>,
            stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
          ): Long {
            check(scope.pendingPublications().firstOrNull() == null) {
              "Deletion pending: a staged publication needs reconciliation"
            }
            val prefix = "${checkNotNull(archivePrefix)}/raw"
            val recoverable =
              clearSavedArchives(prefix) { archive ->
                stage(archive.version)?.let { Replacement(it) }
              }
            return recoverable +
              families.countRecoverable { family ->
                versions.transformRetired(
                  family.uri,
                  family.live?.generation,
                  family.pinnedGenerations,
                  cutoff = request.rawVersionCutoff,
                ) { original ->
                  if (original.generation in family.relocatedGenerations) {
                    true
                  } else {
                    val replacement = family.replacementFor(original, stage)
                    when {
                      replacement == null -> false
                      // A previous attempt may already have moved the authoritative registration.
                      managedPrefix != null &&
                        original.generation !in family.pinnedGenerations &&
                        versions.hasRelocatedRaw(
                          original,
                          rawRelocationUri(managedPrefix, original),
                        ) -> true
                      else -> saveArchive(prefix, "parquet", original) { Replacement(replacement) }
                    }
                  }
                }
              }
          }

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            publish(ImpressionScrubPublicationStore.Publication(original, replacement))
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
            beforeCommit: (ScrubObjectVersion) -> Unit,
          ) {
            checkNotNull(managedPrefix) { "The provider has no managed raw storage" }
            publish(
              ImpressionScrubPublicationStore.Publication(
                original,
                replacement,
                relocatedRaw = true,
              ),
              exactRaw = true,
              beforeCommit = beforeCommit,
            )
          }

          private suspend fun publish(
            publication: ImpressionScrubPublicationStore.Publication,
            exactRaw: Boolean = false,
            beforeCommit: (ScrubObjectVersion) -> Unit = {},
          ) {
            val prepared =
              if (exactRaw) {
                scope.prepareRaw(publication)
              } else {
                scope.prepare(publication)
                publication
              }
            publishAndCommit(prepared, reconcile = false, beforeCommit = beforeCommit)
          }

          private fun legacyRawArchiveFamilies(): Flow<RawScrubArchiveFamily> = flow {
            scope.retainedFiles().collect { file ->
              emit(
                RawScrubArchiveFamily(
                  file.active.uri,
                  file.active,
                  file.separatelyPinnedGenerations,
                )
              )
            }
            scope.retiredOnlyFiles().collect { file ->
              emit(RawScrubArchiveFamily(file.uri, null, file.separatelyPinnedGenerations))
            }
          }

          override suspend fun purgeRetiredVersions(): Long =
            purgeRetiredVersionsFrom(legacyRawArchiveFamilies())

          override suspend fun purgeRetiredVersionsFrom(
            families: Flow<RawScrubArchiveFamily>
          ): Long {
            check(scope.pendingPublications().firstOrNull() == null) {
              "Deletion pending: a staged publication needs reconciliation"
            }
            // Only the deletion worker writes this private prefix, so these copies stem
            // from earlier requests for this EDP. Later EDP uploads cannot add to it.
            val recoverable = deleteSavedArchives(archivePrefix?.let { "$it/raw" })
            return recoverable +
              families.countRecoverable { family ->
                val active = family.live
                if (active == null) {
                  versions.purgeRetiredOnly(
                    family.uri,
                    family.pinnedGenerations,
                    request.rawVersionCutoff,
                  )
                } else {
                  versions.purgeRetired(active, family.pinnedGenerations, request.rawVersionCutoff)
                }
              }
          }
        }
      )

      // A recovered or newly prepared publication must be finalized before erasing
      // the exact staged version it needs. Deletion does not succeed while a staged
      // copy is recoverable, even if the impression and archive files are complete.
      check(scope.pendingPublications().firstOrNull() == null) {
        "Deletion pending: a staged publication needs reconciliation"
      }
      versions.purgeStagedReplacements(stagingPrefix, attempt.number)
    }
  }

  private data class Replacement(
    val staged: ScrubObjectVersion,
    val metadata: Map<String, String> = emptyMap(),
  )

  private suspend fun clearSavedArchives(
    prefix: String,
    replace: suspend (GcsImpressionScrubVersions.Archive) -> Replacement?,
  ): Long {
    var recoverable = 0L
    versions.archiveUris(prefix).collect { uri ->
      val archive = versions.currentArchive(uri)
      if (archive == null) {
        // A private archive with only noncurrent or soft-deleted versions cannot safely
        // be replaced using the current copy. Report it instead of losing its data.
        recoverable++
      } else {
        val origin = checkNotNull(archive.metadata[ARCHIVE_ORIGIN]) { "Missing archive provenance" }
        val replacement = replace(archive)
        val retained =
          if (replacement == null) archive.version
          else
            versions.writeArchive(
              replacement.staged,
              uri,
              archive.version.generation,
              replacement.metadata + (ARCHIVE_ORIGIN to origin),
            )
        // Previous revisions of this private copy represent the same original snapshot.
        recoverable += versions.purgeRetired(retained, emptySet())
      }
    }
    return recoverable
  }

  private suspend fun deleteSavedArchives(prefix: String?): Long {
    if (prefix == null) return 0L
    var recoverable = 0L
    versions.archiveUris(prefix).collect { uri -> recoverable += versions.purgeRetiredRankMap(uri) }
    return recoverable
  }

  private suspend fun saveArchive(
    prefix: String,
    extension: String,
    original: ScrubObjectVersion,
    replace: suspend (String) -> Replacement?,
  ): Boolean {
    val origin = original.uri + "#" + original.generation
    val key =
      Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(MessageDigest.getInstance("SHA-256").digest(origin.encodeToByteArray()))
    val destination = "$prefix/$key.$extension"
    val replacement = replace(destination) ?: return false
    // The existing private copy was already checked (and rewritten if necessary) for
    // this request. Reuse it after a lost acknowledgement, preserving earlier deletions.
    val existing = versions.currentArchive(destination)
    if (existing == null) {
      versions.writeArchive(
        replacement.staged,
        destination,
        null,
        replacement.metadata + (ARCHIVE_ORIGIN to origin),
      )
    } else {
      check(existing.metadata[ARCHIVE_ORIGIN] == origin) { "Archive provenance does not match" }
    }
    return true
  }

  private fun rankArchiveFamily(
    families: Map<String, ImpressionScrubPublicationStore.RankArchiveFamily>,
    archive: GcsImpressionScrubVersions.Archive,
  ) =
    checkNotNull(families[archive.rankArchiveOriginUri()]) {
      "Cannot find the original registration for a retained rank archive"
    }

  private fun rankMetadata(dek: EncryptedDek, checksum: ByteString): Map<String, String> =
    mapOf(
      ARCHIVE_RANK_DEK to Base64.getEncoder().encodeToString(dek.toByteArray()),
      ARCHIVE_RANK_CHECKSUM to Base64.getEncoder().encodeToString(checksum.toByteArray()),
    )

  private fun decode(archive: GcsImpressionScrubVersions.Archive, key: String): ByteArray =
    Base64.getDecoder()
      .decode(checkNotNull(archive.metadata[key]) { "Missing rank archive metadata" })

  companion object {
    private const val ARCHIVE_RANK_DEK = "edpa-archive-encrypted-dek"
    private const val ARCHIVE_RANK_CHECKSUM = "edpa-archive-checksum"
  }
}

private fun rawRelocationUri(prefix: String, original: ScrubObjectVersion): String {
  val token =
    Base64.getUrlEncoder()
      .withoutPadding()
      .encodeToString(
        MessageDigest.getInstance("SHA-256")
          .digest(("${original.generation}:${original.uri}").encodeToByteArray())
      )
  return "${prefix.trimEnd('/')}/impression-$token.parquet"
}
