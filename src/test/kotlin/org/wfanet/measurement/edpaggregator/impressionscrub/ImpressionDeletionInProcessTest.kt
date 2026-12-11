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
import com.google.protobuf.ByteString
import com.google.protobuf.Timestamp
import java.time.LocalDate
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.PURGE_ARCHIVED_FILES

class ImpressionDeletionInProcessTest {
  @Test
  fun mixedImpressionDatesCanStageAndPublishInOneBatch() =
    runBlocking<Unit> {
      val fixture = Fixture(maxFilesPerBatch = 2)
      fixture.archivesRecoverable = false
      val batch = ImpressionDeletionTasks.batch(NAME, 0)
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      assertThat(fixture.tasks).containsExactly(batch)

      fixture.coordinator.run(batch, 1)
      assertThat(fixture.tasks).containsExactly(batch, apply)
      fixture.coordinator.run(apply, 1)

      assertThat(fixture.readDuringStaging).containsExactly(A to 1L, B to 2L)
      assertThat(fixture.publications).containsExactly(A to 1L, B to 2L)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun waitsForEarlierUploadThenVerifiesCleanupBeforeSuccess() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.archivesRecoverable = false
      val uploading = CompletableDeferred<Unit>()
      val storageFinished = CompletableDeferred<Unit>()
      val batch = ImpressionDeletionTasks.batch(NAME, 0)
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.beforeParquetUpload = { attempt ->
        if (attempt.batch?.index == 0 && attempt.number == 1) {
          val acknowledge = checkNotNull(attempt.stagingUploads).begin()
          uploading.complete(Unit)
          withContext(NonCancellable) {
            storageFinished.await()
            fixture.pendingStagingObjects += "replacement-from-older-attempt"
            acknowledge()
          }
          currentCoroutineContext().ensureActive()
        }
      }
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      val old = launch { fixture.coordinator.run(batch, 1) }
      try {
        uploading.await()
        old.cancel()
        fixture.coordinator.run(batch, 2)
        fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
        assertThat(fixture.tasks).contains(apply)
        // Listing the staging prefix would be empty, but storage can still create the object.
        assertThat(fixture.pendingStagingObjects).isEmpty()
        val blocked = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
        assertThat(blocked).hasMessageThat().contains("staging writes")
        assertThat(fixture.current.state).isEqualTo(State.PREPARING)
        assertThat(fixture.stagingCleaned).isFalse()
      } finally {
        storageFinished.complete(Unit)
        old.join()
      }

      assertThat(fixture.pendingStagingObjects).containsExactly("replacement-from-older-attempt")
      fixture.coordinator.run(apply, 2)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.pendingStagingObjects).isEmpty()
    }

  @Test
  fun finalizerRetryDoesNotProceedAfterUnconfirmedWrite() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.archivesRecoverable = false
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
      fixture.live[B] = 3
      fixture.beforeParquetUpload = { attempt ->
        check(attempt.batch == null)
        checkNotNull(attempt.stagingUploads).begin()
        error("Storage did not confirm whether the upload finished")
      }
      assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      val blocked = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 2) }
      assertThat(blocked).hasMessageThat().contains("finalizer writes")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.stagingCleaned).isFalse()
    }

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
  fun rankCleanupReusesMissesAndChecksMatchedAndNewGenerations() =
    runBlocking<Unit> {
      val fixture = Fixture(PURGE_ARCHIVED_FILES, purgeRanks = true)
      fixture.archivesRecoverable = false
      fixture.live[B] = 102
      fixture.archived[A] = mutableSetOf(10L, 110L)
      fixture.scanRanks()
      fixture.live[C] = 3
      fixture.archived.getValue(A).add(20L)

      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      assertThat(fixture.readDuringStaging).isEmpty()
      fixture.stageRaw()
      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.rankLookups)
        .containsExactly(
          RawFingerprintSource(ScrubObjectVersion(A, 1), archived = false),
          RawFingerprintSource(ScrubObjectVersion(A, 10), archived = true),
          RawFingerprintSource(ScrubObjectVersion(A, 20), archived = true),
          RawFingerprintSource(ScrubObjectVersion(C, 3), archived = false),
          SAVED_ARCHIVE,
        )
      assertThat(fixture.rankRemovals).containsExactly(1L, 3L, 4L, 10L, 20L)
    }

  @Test
  fun rankCleanupScansRetiredAndNewLiveGenerationsInDeleteMode() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      fixture.archivesRecoverable = false
      fixture.live[A] = 101
      fixture.live[B] = 102
      fixture.archived[A] = mutableSetOf(10L)
      fixture.scanRanks()
      // The live object now has a matching generation at the same URI as the staged miss.
      fixture.live[B] = 3L
      fixture.archived[B] = mutableSetOf(102L)

      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      assertThat(fixture.readDuringStaging).isEmpty()
      fixture.stageRaw()
      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      assertThat(fixture.readDuringRankScan).containsExactly(A to 101L, A to 10L, B to 102L)
      assertThat(fixture.readDuringStaging).isEmpty()
      assertThat(fixture.rankLookups)
        .containsExactly(
          RawFingerprintSource(ScrubObjectVersion(A, 10), archived = true),
          RawFingerprintSource(ScrubObjectVersion(B, 3), archived = false),
          SAVED_ARCHIVE,
        )
      assertThat(fixture.rankRemovals).containsExactly(3L, 4L, 10L)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun `rank cleanup cannot succeed after an unreadable archive ages out`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.scanRanks()

      fixture.movingArchive = true
      val first = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(first).hasMessageThat().contains("required raw Parquet generation is unreadable")
      assertThat(fixture.publications).isEmpty()
      assertThat(fixture.rankRemovals).isEmpty()

      fixture.movingArchive = false
      fixture.archivesRecoverable = false
      val retry = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 2) }
      assertThat(retry).hasMessageThat().contains("required raw source was unreadable")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).isEmpty()
    }

  @Test
  fun `rank cleanup honors a no-match receipt when the exact archive becomes soft-deleted`() =
    runBlocking<Unit> {
      val fixture = Fixture(action = PURGE_ARCHIVED_FILES, purgeRanks = true)
      fixture.archived[A] = mutableSetOf(111L)
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.scanRanks()
      assertThat(fixture.readDuringRankScan).contains(A to 111L)

      fixture.softDeletedArchives += ScrubObjectVersion(A, 111L)
      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      fixture.stageRaw()
      val first = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(first).hasMessageThat().contains("affected raw archives remain recoverable")
      assertThat(fixture.rankLookups.map { it.version }).doesNotContain(ScrubObjectVersion(A, 111L))
      assertThat(fixture.rankRemovals).isNotEmpty()

      fixture.archived.clear()
      fixture.archivesRecoverable = false
      fixture.coordinator.run(apply, 2)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun `rank retry keeps the required private source even when marking its loss failed`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.scanRanks()
      fixture.unavailableRankArchives += SAVED_ARCHIVE.version
      fixture.failUnreadableMarker = true
      val first = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(first).hasMessageThat().contains("Cannot record unreadable rank source")
      assertThat(fixture.rankRemovals).isEmpty()

      fixture.savedArchive = null
      fixture.archivesRecoverable = false
      fixture.failUnreadableMarker = false
      val retry = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 2) }
      assertThat(retry).hasMessageThat().contains("Required private archive is unavailable")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).isEmpty()
    }

  @Test
  fun `rank cleanup cannot succeed after a soft-deleted private archive ages out`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.scanRanks()

      fixture.savedArchive = SAVED_ARCHIVE.copy(isSoftDeleted = true)
      val first = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(first).hasMessageThat().contains("required raw Parquet generation is unreadable")
      assertThat(fixture.rankLookups.map { it.version }).doesNotContain(SAVED_ARCHIVE.version)
      assertThat(fixture.rankRemovals).isEmpty()

      fixture.savedArchive = null
      fixture.archivesRecoverable = false
      val retry = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 2) }
      assertThat(retry).hasMessageThat().contains("required raw source was unreadable")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).isEmpty()
    }

  @Test
  fun `soft-deleted archive is retained even when recording the unreadable marker fails`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.scanRanks()

      fixture.savedArchive = SAVED_ARCHIVE.copy(isSoftDeleted = true)
      fixture.failUnreadableMarker = true
      val first = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(first).hasMessageThat().contains("Cannot record unreadable rank source")

      fixture.savedArchive = null
      fixture.archivesRecoverable = false
      fixture.failUnreadableMarker = false
      val retry = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 2) }
      assertThat(retry).hasMessageThat().contains("required raw Parquet generation is unreadable")
      assertThat(fixture.rankLookups.map { it.version }).doesNotContain(SAVED_ARCHIVE.version)
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).isEmpty()
    }

  @Test
  fun `verified rank cleanup is not repeated when raw archive cleanup retries`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.archived[A] = mutableSetOf(10L)
      fixture.scanRanks()
      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      fixture.stageRaw()

      val failure = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(failure).hasMessageThat().contains("affected raw archives remain recoverable")
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      val lookups = fixture.rankLookups.toList()
      assertThat(lookups).contains(RawFingerprintSource(ScrubObjectVersion(A, 10), archived = true))

      fixture.failRankCompleteMarkerLookup = true
      fixture.archived.clear()
      fixture.archivesRecoverable = false
      fixture.coordinator.run(apply, 2)
      assertThat(fixture.rankLookups).containsExactlyElementsIn(lookups).inOrder()
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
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

  @Test
  fun keepsNewSameNameUploadAndMovesTheOlderRegisteredImpressions() =
    runBlocking<Unit> {
      for (archiveAction in listOf(PURGE_ARCHIVED_FILES, DELETE_ARCHIVED_FILES)) {
        val fixture = Fixture(archiveAction)
        fixture.archivesRecoverable = false
        fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
        fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
        fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
        fixture.registeredArchives[A] = setOf(1L)
        fixture.archived[A] = mutableSetOf(1L)
        fixture.live[A] = 501L
        fixture.postCutoff.add(A)

        fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

        assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
        assertThat(fixture.live[A]).isEqualTo(501L)
        assertThat(fixture.publications).doesNotContain(A to 501L)
        assertThat(fixture.managedPublications).containsExactly(ScrubObjectVersion(A, 1L))
        assertThat(fixture.archived[A]).isEmpty()
      }
    }

  @Test
  fun keepsRegisteredImpressionsWithNoMatchingBucketWhenDeletingArchives() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.archivesRecoverable = false
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
      fixture.registeredArchives[A] = setOf(110L)
      fixture.archived[A] = mutableSetOf(110L)
      fixture.live[A] = 501L
      fixture.postCutoff.add(A)

      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      val original = ScrubObjectVersion(A, 110L)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.live[A]).isEqualTo(501L)
      assertThat(fixture.copiedUnchanged).containsExactly(original)
      assertThat(fixture.managedPublications).containsExactly(original)
      assertThat(fixture.archived[A]).isEmpty()
    }

  @Test
  fun `a lost raw batch dispatch response resumes at the durable rank checkpoint`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.scanRanks()
      assertThat(fixture.tasks).doesNotContain(ImpressionDeletionTasks.batch(NAME, 0))
      fixture.loseRawBatchDispatch = true

      assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      val lookups = fixture.rankLookups.toList()

      fixture.coordinator.run(cleanRanks, 2)
      assertThat(fixture.tasks).contains(ImpressionDeletionTasks.batch(NAME, 1))
      assertThat(fixture.rankLookups).containsExactlyElementsIn(lookups).inOrder()
    }

  private class Fixture(
    private val action: ArchivedFilesAction = DELETE_ARCHIVED_FILES,
    private val purgeRanks: Boolean = false,
    maxFilesPerBatch: Int = 1,
  ) :
    ImpressionDeletionCoordinator.Requests,
    ImpressionDeletionCoordinator.Tasks,
    ImpressionScrubCatalog,
    ImpressionScrubCatalog.Session,
    ImpressionScrubFiles {
    var current: ImpressionDeletion =
      ImpressionDeletion.newBuilder()
        .setCreateTime(Timestamp.newBuilder().setSeconds(100).build())
        .setName(NAME)
        .setState(State.PREPARING)
        .setReferenceBucketColumn("bucket")
        .setArchivedFilesAction(action)
        .setPurgeRankMaps(purgeRanks)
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
    val registeredArchives = mutableMapOf<String, Set<Long>>()
    val postCutoff = mutableSetOf<String>()
    val managedPublications = mutableListOf<ScrubObjectVersion>()
    val copiedUnchanged = mutableListOf<ScrubObjectVersion>()
    val preservedArchives = mutableListOf<Pair<ScrubObjectVersion, ScrubObjectVersion>>()
    val readDuringRankScan = mutableListOf<Pair<String, Long>>()
    val readDuringStaging = mutableListOf<Pair<String, Long>>()
    val readDuringCutover = mutableListOf<Pair<String, Long>>()
    val publications = mutableListOf<Pair<String, Long>>()
    val rankLookups = mutableListOf<RawFingerprintSource>()
    val rankRemovals = mutableSetOf<Long>()
    var beforeParquetUpload: suspend (ImpressionScrubAttempt) -> Unit = {}
    val pendingStagingObjects = mutableSetOf<String>()
    var stagingCleaned = false
    var archivesRecoverable = true
    private var fenced = false

    var movingArchive = false
    var savedArchive: RawFingerprintSource? = SAVED_ARCHIVE
    val softDeletedArchives = mutableSetOf<ScrubObjectVersion>()
    val unavailableRankArchives = mutableSetOf<ScrubObjectVersion>()
    var failUnreadableMarker = false
    var loseRawBatchDispatch = false
    var failRankCompleteMarkerLookup = false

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
        val active = if (uri in postCutoff) null else Generation(generation, 100)
        val retired =
          archived[uri].orEmpty().map {
            Generation(it, 100, isSoftDeleted = ScrubObjectVersion(uri, it) in softDeletedArchives)
          }
        if (active == null && retired.isEmpty()) continue
        emit(
          ImpressionScrubFileFamily(
            uri,
            day(uri),
            active,
            retired,
            registeredArchives[uri].orEmpty(),
          )
        )
      }
    }
    private val manifestObjects = MemoryImpressionDeletionManifestObjects()
    private val manifests =
      ImpressionDeletionManifests(
        object : ImpressionDeletionManifests.Objects by manifestObjects {
          override suspend fun exists(key: String): Boolean {
            check(!failRankCompleteMarkerLookup || key != "rank-cleanup-complete.pb") {
              "A durable rank checkpoint should not need the storage marker"
            }
            return manifestObjects.exists(key)
          }

          override suspend fun create(key: String, value: ByteArray): ByteArray {
            check(!failUnreadableMarker || key != "unreadable-rank-source.pb") {
              "Cannot record unreadable rank source"
            }
            return manifestObjects.create(key, value)
          }
        }
      )
    private val finalizer =
      ImpressionDeletionFinalizer(
        this,
        this,
        ImpressionDeletionLivePublisher(this, 2),
        mapOf("dataProviders/edp" to mapOf(MODEL_LINE to "event_id")),
        2,
      )
    private val stager =
      ImpressionDeletionBatchStager(
        this,
        ImpressionDeletionBatchConfiguration(
          limits = ImpressionScrubBatchLimits(maxFilesPerBatch = maxFilesPerBatch),
          maxConcurrentBatches = 2,
        ),
        2,
        contextFor = { _, _ ->
          ImpressionDeletionBatchStager.Context(
            manifests,
            inventory,
            setOf("bucket"),
            setOf("event_id"),
            canPreserveArchives = action == PURGE_ARCHIVED_FILES,
            canPurgeRankMaps = purgeRanks,
            cleanupStaging = {
              check(!archivesRecoverable)
              pendingStagingObjects.clear()
              stagingCleaned = true
            },
            savedRawFingerprintSources = flow { savedArchive?.let { emit(it) } },
          )
        },
        publisher = finalizer,
      )
    val coordinator = ImpressionDeletionCoordinator(this, this, stager)

    suspend fun scanRanks() {
      coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      coordinator.run(ImpressionDeletionTasks.rankScan(NAME, 0), 1)
      coordinator.run(ImpressionDeletionTasks.rankScan(NAME, 1), 1)
    }

    suspend fun stageRaw() {
      coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
    }

    override suspend fun get(name: String): ImpressionDeletion {
      check(name == NAME)
      return current
    }

    override suspend fun advance(
      current: ImpressionDeletion,
      state: State,
      workItemAttemptNumber: Int?,
    ): ImpressionDeletion {
      check((workItemAttemptNumber != null) == (state != State.REJECTED))
      check(current == this.current)
      check(state != State.APPLYING || fenced)
      check(state != State.RANKS_CLEANED || !fenced)
      check(state != State.SUCCEEDED || stagingCleaned)
      this.current = current.toBuilder().setState(state).build()
      return this.current
    }

    override suspend fun ensure(task: ImpressionDeletionTask) {
      tasks += task
      if (loseRawBatchDispatch && task == ImpressionDeletionTasks.batch(NAME, 0)) {
        loseRawBatchDispatch = false
        error("Lost raw batch dispatch response")
      }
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
      check(fenced && current.state == if (purgeRanks) State.RANKS_CLEANED else State.APPLYING)
      if (live[original.uri] != original.generation) return false
      publications += original.uri to original.generation
      live[original.uri] = replacement.generation
      if (action == PURGE_ARCHIVED_FILES) {
        archived.getOrPut(original.uri) { mutableSetOf() }.add(original.generation)
      }
      return true
    }

    override suspend fun publishRelocatedRaw(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
      beforeCommit: (ScrubObjectVersion) -> Unit,
    ) {
      check(fenced && original.uri != replacement.uri)
      val pins = registeredArchives.getValue(original.uri)
      check(original.generation in pins)
      beforeCommit(
        ScrubObjectVersion(
          "gs://private/managed/${original.generation}.parquet",
          replacement.generation,
        )
      )
      registeredArchives[original.uri] = pins - original.generation
      managedPublications += original
    }

    override suspend fun stageUnchangedRaw(
      original: ScrubObjectVersion,
      scope: ImpressionScrubScope.ReferenceBuckets,
      attempt: ImpressionScrubAttempt,
    ): ScrubObjectVersion {
      copiedUnchanged += original
      return ScrubObjectVersion("gs://private/unchanged", original.generation)
    }

    override suspend fun clearArchivedRawFilesFrom(
      families: Flow<RawScrubArchiveFamily>,
      stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?,
    ): Long {
      check(fenced)
      families.collect { family ->
        val generations = archived[family.uri] ?: return@collect
        for (generation in generations.toList()) {
          val version = ScrubObjectVersion(family.uri, generation)
          if (version in managedPublications) {
            check(generation !in family.pinnedGenerations)
            if (!archivesRecoverable) generations.remove(generation)
          } else {
            val replacement = family.replacementFor(version, stage)
            if (replacement != null) preservedArchives += version to replacement
          }
        }
      }
      return if (archivesRecoverable) 1 else 0
    }

    override suspend fun purgeRetiredVersionsFrom(families: Flow<RawScrubArchiveFamily>): Long {
      check(fenced)
      var movedArchives = 0L
      families.collect { family ->
        if (family.uri == ARCHIVE) movedArchives++
        if (!movingArchive && !archivesRecoverable) {
          archived[family.uri]?.retainAll(family.pinnedGenerations)
        }
      }
      return if (movingArchive) movedArchives else if (archivesRecoverable) 1 else 0
    }

    override suspend fun purgeRetiredVersions(): Long =
      error("Batched archive deletion must use the streamed inventory")

    override fun fingerprintSources(): Flow<RawFingerprintSource> =
      error("Batch mode must use the sealed inventory to locate candidate files")

    override fun rankMaps(): Flow<ScrubRankMap> =
      flowOf(
        ScrubRankMap(
          ScrubObjectVersion("gs://rank/map", 1),
          ByteString.EMPTY,
          EncryptedDek.getDefaultInstance(),
          MODEL_LINE,
        )
      )

    override suspend fun hasMatchingBucket(
      original: RawFingerprintSource,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
    ): Boolean {
      check(!fenced && current.state == State.PREPARING)
      check(buckets == setOf("example"))
      readDuringRankScan += original.version.uri to original.version.generation
      return original.version.generation < 100
    }

    override suspend fun collectRankFingerprints(
      original: RawFingerprintSource,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
      userIdColumns: Set<String>,
      emit: (String, UserIdDigest) -> Unit,
    ) {
      check(fenced)
      assertThat(buckets).containsExactly("example")
      assertThat(userIdColumns).containsExactly("event_id")
      rankLookups += original
      check(original.version !in unavailableRankArchives) {
        "Required private archive is unavailable"
      }
      if (original.version.generation < 100) {
        emit("event_id", UserIdDigest(original.version.generation, 0))
      }
    }

    override suspend fun isArchivedParquetUnavailable(
      original: ScrubObjectVersion,
      scope: ImpressionScrubScope.ReferenceBuckets,
    ): Boolean = original in unavailableRankArchives

    override suspend fun stageRankMap(
      original: ScrubRankMap,
      scope: ImpressionScrubScope.ReferenceBuckets,
      fingerprints: Set<UserIdDigest>,
      attempt: ImpressionScrubAttempt,
    ): StagedRankMap? {
      check(fenced)
      rankRemovals += fingerprints.map { it.high }
      return null
    }

    override suspend fun archivedRankModelLines(liveModelLines: Set<String>): Set<String> =
      emptySet()

    override suspend fun clearArchivedRankMaps(
      stage: suspend (ScrubRankMap, String) -> StagedRankMap?
    ): Long = 0L

    override suspend fun purgeRetiredRankMaps(): Long = 0L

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
      else {
        check(!purgeRanks || current.state == State.RANKS_CLEANED)
        readDuringStaging += original.uri to original.generation
      }
      if (original.generation >= 100) return null
      beforeParquetUpload(attempt)
      return ScrubObjectVersion(
        "gs://private/staging/" + original.generation,
        100 + original.generation,
      )
    }
  }

  private companion object {
    private const val ARCHIVE = "gs://raw/impressions/archive.parquet"

    private fun day(uri: String) = LocalDate.of(2026, 1, if (uri == A) 1 else 2)

    private const val NAME = "dataProviders/edp/impressionDeletions/deletion"
    private const val A = "gs://raw/impressions/a.parquet"
    private const val B = "gs://raw/impressions/b.parquet"
    private const val C = "gs://raw/impressions/c.parquet"
    private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml"
    private val SAVED_ARCHIVE =
      RawFingerprintSource(ScrubObjectVersion("gs://private/archives/saved.parquet", 4), true)
  }
}
