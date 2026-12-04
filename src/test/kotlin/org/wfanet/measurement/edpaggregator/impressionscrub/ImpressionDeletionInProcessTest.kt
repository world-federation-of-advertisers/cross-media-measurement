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

import com.google.common.truth.Truth.assertThat
import java.time.LocalDate
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

class ImpressionDeletionInProcessTest {
  @Test
  fun keepsDeletionActiveThroughFailedCleanupAndResumesExactCutover() =
    runBlocking<Unit> {
      val fixture = Fixture()
      val plan = ImpressionDeletionTasks.plan(NAME)
      val first = ImpressionDeletionTasks.batch(NAME, 0)
      val second = ImpressionDeletionTasks.batch(NAME, 1)
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.coordinator.run(plan, 1)
      assertThat(fixture.tasks).containsExactly(first, second)
      fixture.coordinator.run(second, 1)
      assertThat(fixture.tasks).doesNotContain(apply)
      fixture.coordinator.run(first, 1)
      assertThat(fixture.tasks).contains(apply)
      assertThat(fixture.readDuringStaging).containsExactly(A to 1L, B to 2L)

      // A new upload replaces a staged source before the publisher acquires its fence.
      fixture.live[B] = 3
      val error = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(error).hasMessageThat().contains("affected raw archives remain recoverable")

      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).containsExactly(A to 1L, B to 3L)
      assertThat(fixture.stagingCleaned).isFalse()

      fixture.archivesRecoverable = false
      fixture.coordinator.run(apply, 2)

      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.stagingCleaned).isTrue()
      assertThat(fixture.publications).containsExactly(A to 1L, B to 3L)
      assertThat(fixture.readDuringCutover).containsExactly(B to 3L, A to 101L, B to 103L)
    }

  @Test
  fun preservesArchivedMatchesAndSkipsRereadingKnownResultsUnderFence() =
    runBlocking<Unit> {
      val fixture = Fixture(PURGE_ARCHIVED_FILES)
      fixture.archivesRecoverable = false
      fixture.archived[A] = mutableSetOf(10L, 110L)
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
      // Another archived generation appeared after planning.
      fixture.archived.getValue(A).add(20L)
      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.readDuringStaging).containsExactly(A to 1L, A to 10L, A to 110L, B to 2L)
      assertThat(fixture.readDuringCutover).containsExactly(A to 20L)
      assertThat(fixture.preservedArchives)
        .containsExactly(
          ScrubObjectVersion(A, 1) to ScrubObjectVersion("gs://private/staging/1", 101),
          ScrubObjectVersion(A, 10) to ScrubObjectVersion("gs://private/staging/10", 110),
          ScrubObjectVersion(A, 20) to ScrubObjectVersion("gs://private/staging/20", 120),
          ScrubObjectVersion(B, 2) to ScrubObjectVersion("gs://private/staging/2", 102),
        )
    }

  @Test
  fun `archive that becomes soft-deleted during listing prevents completion until gone`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)

      fixture.movingArchive = true
      val error = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(error).hasMessageThat().contains("affected raw archives remain recoverable")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)

      fixture.movingArchive = false
      fixture.archivesRecoverable = false
      fixture.coordinator.run(apply, 2)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  private class Fixture(private val action: ArchivedFilesAction = DELETE_ARCHIVED_FILES) :
    ImpressionDeletionCoordinator.Requests,
    ImpressionDeletionCoordinator.Tasks,
    ImpressionScrubCatalog,
    ImpressionScrubCatalog.Session,
    ImpressionScrubFiles {
    var current: ImpressionDeletion =
      ImpressionDeletion.newBuilder()
        .setName(NAME)
        .setState(State.PREPARING)
        .setReferenceBucketColumn("bucket")
        .setArchivedFilesAction(action)
        .setInputFile(
          ImpressionDeletion.InputFile.newBuilder()
            .setUri("gs://input/edp/request.csv")
            .setGeneration(42)
            .setFormat(InputFormat.PLAINTEXT)
        )
        .build()
      private set

    val tasks = linkedSetOf<ImpressionDeletionTask>()
    val live = sortedMapOf(A to 1L, B to 2L)
    val archived = mutableMapOf<String, MutableSet<Long>>()
    val preservedArchives = mutableListOf<Pair<ScrubObjectVersion, ScrubObjectVersion>>()
    val readDuringStaging = mutableListOf<Pair<String, Long>>()
    val readDuringCutover = mutableListOf<Pair<String, Long>>()
    val publications = mutableListOf<Pair<String, Long>>()
    var stagingCleaned = false
    var archivesRecoverable = true
    private var fenced = false

    var movingArchive = false

    private val inventory = flow {
      if (fenced && movingArchive) {
        val entries =
          live.map { (uri, generation) ->
            ImpressionDeletionInventory.ListedGeneration(uri, generation, 100)
          }
        val archive = ImpressionDeletionInventory.ListedGeneration(ARCHIVE, 3, 100)
        var archived = false
        ImpressionDeletionInventory(
            objects =
              ImpressionDeletionInventory.Objects { view, _, _ ->
                when (view) {
                  ImpressionDeletionInventory.View.LIVE -> entries.iterator()
                  ImpressionDeletionInventory.View.VERSIONED ->
                    sequence {
                        yieldAll(entries)
                        archived = true
                      }
                      .iterator()
                  ImpressionDeletionInventory.View.SOFT_DELETED ->
                    listOfNotNull(archive.takeIf { archived }).iterator()
                }
              },
            registrations =
              object : ImpressionDeletionInventory.Registrations {
                override fun list(uris: List<String>) =
                  entries
                    .filter { uris.isEmpty() || it.uri in uris }
                    .map {
                      ImpressionDeletionInventory.Registration(it.uri, it.generation, day(it.uri))
                    }
                    .asFlow()
              },
          )
          .list()
          .collect { emit(it) }
        return@flow
      }
      for ((uri, generation) in live.toMap()) {
        emit(
          ImpressionScrubFileFamily(
            uri,
            day(uri),
            Generation(generation, 100),
            archived[uri].orEmpty().map { Generation(it, 100) },
          )
        )
      }
    }
    private val manifests =
      ImpressionDeletionManifests(
        object : ImpressionDeletionManifests.Objects {
          private val contents = mutableMapOf<String, ByteArray>()

          override suspend fun read(key: String): ByteArray? = contents[key]

          override suspend fun create(key: String, value: ByteArray): ByteArray =
            contents.getOrPut(key) { value }
        }
      )
    private val finalizer =
      ImpressionDeletionFinalizer(
        this,
        this,
        ImpressionDeletionLivePublisher(this, 2),
        emptyMap(),
        2,
      )
    private val stager =
      ImpressionDeletionBatchStager(
        this,
        ImpressionDeletionBatchConfiguration(maxConcurrentBatches = 2),
        2,
        contextFor = { _, _ ->
          ImpressionDeletionBatchStager.Context(
            manifests,
            inventory,
            setOf("bucket"),
            setOf("event_id"),
            canPreserveArchives = action == PURGE_ARCHIVED_FILES,
            canPurgeRankMaps = false,
            cleanupStaging = {
              check(!archivesRecoverable)
              stagingCleaned = true
            },
          )
        },
        publisher = finalizer,
      )
    val coordinator = ImpressionDeletionCoordinator(this, this, stager)

    override suspend fun get(name: String): ImpressionDeletion {
      check(name == NAME)
      return current
    }

    override suspend fun advance(current: ImpressionDeletion, state: State): ImpressionDeletion {
      check(current == this.current)
      check(state != State.APPLYING || fenced)
      check(state != State.SUCCEEDED || stagingCleaned)
      this.current = current.toBuilder().setState(state).build()
      return this.current
    }

    override suspend fun ensure(task: ImpressionDeletionTask) {
      tasks += task
    }

    override val eventIdColumns = setOf("event_id")

    override suspend fun withScope(
      request: ImpressionScrubRequest,
      attempt: ImpressionScrubAttempt,
      block: suspend (ImpressionScrubCatalog.Session) -> Unit,
    ) {
      check(!fenced)
      fenced = true
      try {
        block(this)
      } finally {
        fenced = false
      }
    }

    override fun activeFiles(): Flow<ScrubObjectVersion> = emptyFlow()

    override suspend fun publish(original: ScrubObjectVersion, replacement: ScrubObjectVersion) =
      error("Batched publication must check the live generation")

    override suspend fun publishIfCurrent(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
    ): Boolean {
      check(fenced && current.state == State.APPLYING)
      if (live[original.uri] != original.generation) return false
      publications += original.uri to original.generation
      live[original.uri] = replacement.generation
      if (action == PURGE_ARCHIVED_FILES) {
        archived.getOrPut(original.uri) { mutableSetOf() }.add(original.generation)
      }
      return true
    }

    override suspend fun clearArchivedRawFilesFrom(
      families: Flow<RawScrubArchiveFamily>,
      stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
    ): Long {
      check(fenced)
      families.collect { family ->
        for (generation in archived[family.uri].orEmpty()) {
          val version = ScrubObjectVersion(family.uri, generation)
          val replacement = family.replacementFor(version, stage)
          if (replacement != null) preservedArchives += version to replacement
        }
      }
      return if (archivesRecoverable) 1 else 0
    }

    override suspend fun purgeRetiredVersionsFrom(families: Flow<RawScrubArchiveFamily>): Long {
      check(fenced)
      val listed = families.toList()
      return if (movingArchive) listed.count { it.uri == ARCHIVE }.toLong()
      else if (archivesRecoverable) 1 else 0
    }

    override suspend fun purgeRetiredVersions(): Long =
      error("Batched archive deletion must use the streamed inventory")

    override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
      "reference_bucket\nexample\n".encodeToByteArray()

    override suspend fun stageParquet(
      original: ScrubObjectVersion,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
      attempt: ImpressionScrubAttempt,
    ): ScrubObjectVersion? {
      check(buckets == setOf("example"))
      if (fenced) readDuringCutover += original.uri to original.generation
      else readDuringStaging += original.uri to original.generation
      if (original.generation >= 100) return null
      return ScrubObjectVersion(
        "gs://private/staging/" + original.generation,
        100 + original.generation,
      )
    }
  }

  private companion object {
    private const val NAME = "dataProviders/edp/impressionDeletions/deletion"
    private const val A = "gs://raw/impressions/a.parquet"
    private const val B = "gs://raw/impressions/b.parquet"
    private const val ARCHIVE = "gs://raw/impressions/archive.parquet"

    private fun day(uri: String) = LocalDate.of(2026, 1, if (uri == A) 1 else 2)
  }
}
