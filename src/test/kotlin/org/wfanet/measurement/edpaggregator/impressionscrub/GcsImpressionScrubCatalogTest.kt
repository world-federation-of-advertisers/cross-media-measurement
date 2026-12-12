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

import com.google.api.gax.paging.Page
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.CopyWriter
import com.google.cloud.storage.Storage
import com.google.common.truth.Truth.assertThat
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.eq
import org.mockito.kotlin.inOrder
import org.mockito.kotlin.isNull
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.verifyNoInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.Publication
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RankArchiveFamily
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RetainedFile
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RetiredOnlyFile
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction

class GcsImpressionScrubCatalogTest {
  @Test
  fun `reconciles a prepared publication before a retry scans or purges the scope`() =
    runBlocking<Unit> {
      val old = ScrubObjectVersion("gs://test/raw/object", 11L)
      val staged =
        ScrubObjectVersion("gs://staging/private-stage/all-identities-v1-scrubbed.parquet", 21L)
      val installed = old.copy(generation = 16L)
      val unchanged = ScrubObjectVersion("gs://test/raw/unchanged", 10L)
      val retiredOnly = "gs://test/raw/retired-only"
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/edp",
            "bucket",
            false,
            ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://staging/edp/input", 24L),
          InputFormat.PLAINTEXT,
        )
      val versions: GcsImpressionScrubVersions = mock()
      whenever(versions.publish(old, staged)).thenReturn(installed)
      whenever(versions.reconcile(old, staged)).thenReturn(installed)
      whenever(versions.purgeRetired(installed, emptySet())).thenReturn(0L)
      whenever(versions.purgeRetired(unchanged, setOf(9L))).thenReturn(1L)

      whenever(versions.purgeRetiredOnly(retiredOnly, emptySet())).thenReturn(2L)

      val store = Store(old, unchanged, retiredOnly)
      val prefix = "gs://staging/private-stage"
      val attempt = ImpressionScrubAttempt(request, 1)
      val catalog = GcsImpressionScrubCatalog(store, versions, stagingPrefixFor = { prefix })
      assertThrows(IllegalStateException::class.java) {
        runBlocking { catalog.withScope(request, attempt) { it.publish(old, staged) } }
      }
      assertThat(store.active).isEqualTo(old)
      assertThat(store.prepared).isEqualTo(Publication(old, staged))
      verifyBlocking(versions, never()) {
        purgeStagedReplacements(prefix + "/" + attempt.operationId, 1)
      }

      store.gateBlocked = true
      val pinned =
        assertThrows(IllegalStateException::class.java) {
          runBlocking {
            catalog.withScope(request, attempt) { error("Must recheck before processing files") }
          }
        }
      assertThat(pinned).hasMessageThat().isEqualTo("Still pinned")
      assertThat(store.prepared).isNull()
      store.gateBlocked = false
      catalog.withScope(request, attempt) {
        assertThat(it.activeFiles().single()).isEqualTo(installed)
        assertThat(store.prepared).isNull()
        assertThat(it.purgeRetiredVersions()).isEqualTo(3L)
      }

      verifyBlocking(versions) { purgeStagedReplacements(prefix + "/" + attempt.operationId, 1) }
      verifyBlocking(versions) { publish(old, staged) }
      verifyBlocking(versions) { reconcile(old, staged) }
      verifyBlocking(versions) { purgeRetired(installed, emptySet()) }
      verifyBlocking(versions) { purgeRetired(unchanged, setOf(9L)) }
      verifyBlocking(versions) { purgeRetiredOnly(retiredOnly, emptySet()) }
    }

  @Test
  fun `a current deletion plan cannot resume an older prepared raw replacement`() =
    runBlocking<Unit> {
      val original = ScrubObjectVersion("gs://test/raw/object", 11L)
      val staged = ScrubObjectVersion("gs://staging/private-stage/legacy.parquet", 21L)
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/edp",
            "bucket",
            false,
            ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://staging/edp/input", 24L),
          InputFormat.PLAINTEXT,
        )
      val versions: GcsImpressionScrubVersions = mock()
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val plan = manifests.seal(1, ImpressionDeletionBatchConfiguration(), flowOf())
      val store = Store(original, original, "gs://test/raw/retired")
      val catalog =
        GcsImpressionScrubCatalog(store, versions, stagingPrefixFor = { "gs://staging" })
      val files: ImpressionScrubFiles = mock()
      val finalizer =
        ImpressionDeletionFinalizer(
          catalog,
          files,
          ImpressionDeletionLivePublisher(files, 1),
          emptyMap(),
          1,
        )
      val context =
        ImpressionDeletionBatchStager.Context(
          manifests = manifests,
          inventory = flowOf(),
          stillRegistered = { it.toSet() },
          eligibleColumns = setOf("bucket"),
          protectedEventIdColumns = setOf("event_id"),
          canPurgeRankMaps = false,
          cleanupStaging = { error("Must not clean up an unfinished request") },
        )

      for (pending in
        listOf(
          Publication(original, staged),
          Publication(
            original,
            staged,
            destinationUri = "gs://test/managed/file",
            relocatedRaw = true,
          ),
        )) {
        store.prepared = pending
        val refusal =
          assertFailsWith<IllegalStateException> {
            finalizer.apply(request, plan, context, ImpressionScrubAttempt(request, 2)) {
              error("Must not start applying a deletion while an old replacement is pending")
            }
          }
        assertThat(refusal).hasMessageThat().contains("without clearing all configured identities")
        assertThat(store.prepared).isEqualTo(pending)
        assertThat(store.active).isEqualTo(original)
      }
      verifyNoInteractions(versions)
    }

  @Test
  fun `a saved archive uses the model line from its original rank registration`() =
    runBlocking<Unit> {
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/edp",
            "bucket",
            true,
            ArchivedFilesAction.PURGE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://staging/edp/input", 24L),
          InputFormat.PLAINTEXT,
        )
      val providerArchivePrefix = "gs://test/retained"
      val originalUri = "gs://test/rank/original#snapshot"
      val archiveVersion = ScrubObjectVersion("$providerArchivePrefix/ranks/saved", 23L)
      val archive =
        GcsImpressionScrubVersions.Archive(
          archiveVersion,
          mapOf(
            "edpa-archive-origin" to "$originalUri#16",
            "edpa-archive-encrypted-dek" to "",
            "edpa-archive-checksum" to "",
          ),
        )
      val modelLine = "modelProviders/models/modelSuites/suite/modelLines/second"
      val dek = EncryptedDek.getDefaultInstance()
      val store =
        Store(
          ScrubObjectVersion("gs://test/raw/first", 11L),
          ScrubObjectVersion("gs://test/raw/second", 10L),
          "gs://test/raw/retired",
        )
      val retiredUri = "gs://test/rank/archived-only"
      val expiredUri = "gs://test/rank/no-retained-versions"
      val retiredLine = "modelProviders/models/modelSuites/suite/modelLines/archived"
      val expiredLine = "modelProviders/models/modelSuites/suite/modelLines/expired"
      store.archiveFamilies =
        listOf(
          RankArchiveFamily(originalUri, null, dek, modelLine),
          RankArchiveFamily(retiredUri, null, dek, retiredLine),
          RankArchiveFamily(expiredUri, null, dek, expiredLine),
        )
      val versions: GcsImpressionScrubVersions = mock()
      val archives = flowOf(archiveVersion.uri)
      whenever(versions.archiveUris("$providerArchivePrefix/ranks")).thenReturn(archives)
      whenever(versions.currentArchive(archiveVersion.uri)).thenReturn(archive)
      whenever(versions.purgeRetired(archiveVersion, emptySet())).thenReturn(0L)
      whenever(versions.purgeRetiredRankMap(archiveVersion.uri)).thenReturn(0L)
      whenever(versions.purgeRetiredRankMap(originalUri)).thenReturn(0L)
      whenever(
          versions.transformRetired(
            eq(originalUri),
            isNull(),
            eq(emptySet()),
            eq(true),
            isNull(),
            any(),
          )
        )
        .thenReturn(0L)
      val catalog =
        GcsImpressionScrubCatalog(
          store,
          versions,
          stagingPrefixFor = { "gs://staging/private-stage" },
          archivePrefixFor = { providerArchivePrefix },
        )
      var staged = 0
      catalog.withScope(request, ImpressionScrubAttempt(request, 1)) { session ->
        assertThat(
            session.clearArchivedRankMaps(setOf(modelLine)) { map, destination ->
              assertThat(map.modelLine).isEqualTo(modelLine)
              assertThat(map.version).isEqualTo(archiveVersion)
              assertThat(destination).isEqualTo(archiveVersion.uri)
              staged++
              null
            }
          )
          .isEqualTo(0L)
      }
      assertThat(staged).isEqualTo(1)
      verifyBlocking(versions, never()) {
        transformRetired(eq(retiredUri), isNull(), eq(emptySet()), eq(true), isNull(), any())
      }

      val unrelatedSaved = "$providerArchivePrefix/ranks/unrelated"
      whenever(versions.archiveUris("$providerArchivePrefix/ranks"))
        .thenReturn(flowOf(archiveVersion.uri, unrelatedSaved))
      // The other model's private archive has no live version.
      whenever(versions.noncurrentArchive(unrelatedSaved))
        .thenReturn(archive.copy(metadata = mapOf("edpa-archive-origin" to "$retiredUri#2")))
      catalog.withScope(request, ImpressionScrubAttempt(request, 1)) { session ->
        assertThat(session.purgeRetiredRankMaps(setOf(modelLine))).isEqualTo(0L)
      }
      verifyBlocking(versions) { purgeRetiredRankMap(archiveVersion.uri) }
      verifyBlocking(versions) { purgeRetiredRankMap(originalUri) }
      verifyBlocking(versions, never()) { purgeRetiredRankMap(retiredUri) }
      verifyBlocking(versions, never()) { purgeRetiredRankMap(unrelatedSaved) }

      store.archiveFamilies = emptyList()
      val missing =
        assertThrows(IllegalStateException::class.java) {
          runBlocking {
            catalog.withScope(request, ImpressionScrubAttempt(request, 2)) { session ->
              session.clearArchivedRankMaps(setOf(modelLine)) { _, _ ->
                throw AssertionError("Cannot stage an orphan")
              }
            }
          }
        }
      assertThat(missing).hasMessageThat().contains("original registration")
    }

  @Test
  fun `a staged receipt can only update its exact live generation`() =
    runBlocking<Unit> {
      val original = ScrubObjectVersion("gs://test/raw/file", 11)
      val stale = original.copy(generation = 9)
      val staged = ScrubObjectVersion("gs://staging/batched/verified", 20)
      val installed = original.copy(generation = 12)
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/edp",
            "bucket",
            false,
            ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://staging/edp/input", 21),
          InputFormat.PLAINTEXT,
        )
      val versions: GcsImpressionScrubVersions = mock()
      whenever(versions.isCurrent(original)).thenReturn(true)
      whenever(versions.isCurrent(stale)).thenReturn(false)
      whenever(versions.publish(original, staged)).thenReturn(installed)
      val store = Store(original, original, "gs://test/raw/old", failFirstCommit = false)
      val catalog =
        GcsImpressionScrubCatalog(store, versions, stagingPrefixFor = { "gs://staging" })

      catalog.withScope(request, ImpressionScrubAttempt(request, 1)) { scope ->
        assertThat(scope.publishIfCurrent(stale, staged)).isFalse()
        assertThat(store.prepared).isNull()
        assertThat(scope.publishIfCurrent(original, staged)).isTrue()
      }

      assertThat(store.active).isEqualTo(installed)
      verifyBlocking(versions, never()) { publish(stale, staged) }
    }

  @Test
  fun `copies the matched archive generation before deleting it and leaves the known miss alone`() =
    runBlocking<Unit> {
      val current = ScrubObjectVersion("gs://test/raw/file", 11)
      val staged = ScrubObjectVersion("gs://staging/batched/verified", 20)
      val liveId = BlobId.of("test", "raw/file")
      val matchedId = BlobId.of("test", "raw/file", 10)
      val missedId = BlobId.of("test", "raw/file", 9)
      val stagedId = BlobId.of("staging", "batched/verified", staged.generation)
      val storage: Storage = mock()
      val liveVersionId = BlobId.of("test", "raw/file", current.generation)
      val live = blob(liveVersionId)
      val objectVersions = page(live, blob(matchedId), blob(missedId))
      val emptyListing = page()
      whenever(
          storage.list(
            "test",
            Storage.BlobListOption.prefix("raw/file"),
            Storage.BlobListOption.versions(true),
          )
        )
        .thenReturn(objectVersions)
      whenever(
          storage.list(
            "test",
            Storage.BlobListOption.prefix("raw/file"),
            Storage.BlobListOption.softDeleted(true),
          )
        )
        .thenReturn(emptyListing)
      for (option in
        listOf(Storage.BlobListOption.versions(true), Storage.BlobListOption.softDeleted(true))) {
        whenever(storage.list("test", Storage.BlobListOption.prefix("retained/raw/"), option))
          .thenReturn(emptyListing)
      }
      whenever(storage.get(liveId, Storage.BlobGetOption.generationMatch(current.generation)))
        .thenReturn(live)
      val stagedBlob = blob(stagedId)
      whenever(storage.get(stagedId)).thenReturn(stagedBlob)

      val archivedGeneration = 21L
      val archived = blob(BlobId.of("test", "retained/raw/verified.parquet", archivedGeneration))
      val copy: CopyWriter = mock()
      whenever(copy.result).thenReturn(archived)
      whenever(storage.copy(any<Storage.CopyRequest>())).thenAnswer {
        val target = it.getArgument<Storage.CopyRequest>(0).target
        whenever(archived.name).thenReturn(target.name)
        copy
      }
      val archiveCheck = Storage.BlobGetOption.generationMatch(archivedGeneration)
      whenever(storage.get(any<BlobId>(), eq(archiveCheck))).thenReturn(archived)

      val catalog =
        GcsImpressionScrubCatalog(
          Store(current, current, "gs://test/raw/retired"),
          GcsImpressionScrubVersions(storage),
          stagingPrefixFor = { "gs://staging/private-stage" },
          archivePrefixFor = { "gs://test/retained" },
        )
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/edp",
            "bucket",
            false,
            ArchivedFilesAction.PURGE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://staging/edp/input", 31),
          InputFormat.PLAINTEXT,
        )
      val attempt = ImpressionScrubAttempt(request, 1)
      val stagingPrefix = Storage.BlobListOption.prefix("private-stage/${attempt.operationId}/")
      whenever(storage.list("staging", stagingPrefix, Storage.BlobListOption.versions(true)))
        .thenReturn(emptyListing)
      whenever(storage.list("staging", stagingPrefix, Storage.BlobListOption.softDeleted(true)))
        .thenReturn(emptyListing)

      val family =
        RawScrubArchiveFamily(
          current.uri,
          current,
          emptySet(),
          stagedGenerations = mapOf(10L to staged, 9L to null),
        )

      catalog.withScope(request, attempt) { scope ->
        assertThat(
            scope.clearArchivedRawFilesFrom(flowOf(family)) {
              error("A checked generation must not reopen Parquet: $it")
            }
          )
          .isEqualTo(0L)
      }

      val copies = argumentCaptor<Storage.CopyRequest>()
      verify(storage).copy(copies.capture())
      val archiveCopy = copies.firstValue
      assertThat(archiveCopy.source).isEqualTo(stagedId)
      assertThat(archiveCopy.sourceOptions)
        .contains(Storage.BlobSourceOption.generationMatch(staged.generation))
      assertThat(archiveCopy.target.name).startsWith("retained/raw/")
      assertThat(archiveCopy.target.metadata)
        .containsEntry("edpa-archive-origin", "${current.uri}#10")
      inOrder(storage).apply {
        verify(storage).copy(archiveCopy)
        verify(storage).get(archiveCopy.target.blobId, archiveCheck)
        verify(storage).delete(matchedId, Storage.BlobSourceOption.generationMatch(10L))
      }
      verify(storage, never()).delete(eq(missedId), any<Storage.BlobSourceOption>())
      verify(storage, never()).delete(eq(liveVersionId), any<Storage.BlobSourceOption>())
    }

  private fun page(vararg blobs: Blob): Page<Blob> {
    val page: Page<Blob> = mock()
    whenever(page.iterateAll()).thenReturn(blobs.toList())
    return page
  }

  private fun blob(id: BlobId): Blob {
    val blob: Blob = mock()
    whenever(blob.blobId).thenReturn(id)
    whenever(blob.bucket).thenReturn(id.bucket)
    whenever(blob.name).thenReturn(id.name)
    whenever(blob.generation).thenReturn(id.generation)
    whenever(blob.crc32c).thenReturn("checksum")
    whenever(blob.size).thenReturn(10L)
    return blob
  }

  private class Store(
    var active: ScrubObjectVersion,
    val unchanged: ScrubObjectVersion,
    val retiredOnly: String,
    private var failFirstCommit: Boolean = true,
  ) : ImpressionScrubPublicationStore, ImpressionScrubPublicationStore.Scope {
    var prepared: Publication? = null
    var gateBlocked = false
    var archiveFamilies = emptyList<RankArchiveFamily>()
    override val eventIdColumns: Set<String> = setOf("event_id")

    override suspend fun withFencedScope(
      request: ImpressionScrubRequest,
      attempt: ImpressionScrubAttempt,
      block: suspend (ImpressionScrubPublicationStore.Scope) -> Unit,
    ) = block(this)

    override fun activeFiles() = listOf(active).asFlow()

    override fun archivedRankMaps(modelLines: Set<String>) = archiveFamilies.asFlow()

    override fun pendingPublications() =
      listOfNotNull(prepared)
        .also { check(it.isNotEmpty() || !gateBlocked) { "Still pinned" } }
        .asFlow()

    override suspend fun prepare(publication: Publication) {
      check(prepared == null && publication.original == active)
      prepared = publication
    }

    override suspend fun commit(publication: Publication, published: ScrubObjectVersion) {
      check(publication == prepared)
      if (failFirstCommit) {
        failFirstCommit = false
        error("Catalog commit was unavailable")
      }
      active = published
      prepared = null
    }

    override fun retainedFiles() =
      listOf(RetainedFile(active, emptySet()), RetainedFile(unchanged, setOf(9L))).asFlow()

    override fun retiredOnlyFiles() = listOf(RetiredOnlyFile(retiredOnly, emptySet())).asFlow()
  }
}
