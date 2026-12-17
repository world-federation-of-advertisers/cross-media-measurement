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
import java.io.IOException
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.InvalidInput
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat

class ImpressionDeletionInProcessTest {
  @Test
  fun `rank lookup retries before making any raw metadata requests`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val rankTask = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.planDeletion()
      assertThat(fixture.tasks).containsExactly(rankTask)
      assertThat(fixture.rankLists).isEqualTo(0)
      assertThat(fixture.rawLists).isEqualTo(0)

      fixture.rankLookupFailure = IOException("Temporary list failure")
      assertFailsWith<IOException> { fixture.coordinator.run(rankTask, 1) }
      assertThat(fixture.current.state).isEqualTo(State.PREPARING)
      assertThat(fixture.tasks).containsExactly(rankTask)
      assertThat(fixture.rawLists).isEqualTo(0)

      fixture.rankLookupFailure = null
      fixture.coordinator.run(rankTask, 2)
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      assertThat(fixture.rankLists).isEqualTo(2)
      assertThat(fixture.rawLists).isEqualTo(1)
      assertThat(fixture.tasks)
        .containsExactly(
          rankTask,
          ImpressionDeletionTasks.batch(NAME, 0),
          ImpressionDeletionTasks.batch(NAME, 1),
        )
    }

  @Test
  fun `a raw file failure lets later batches run and only unfinished versions are retried`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true, maxFilesPerBatch = 2)
      fixture.stagingCleanupFails = false
      fixture.live[C] = 3L
      fixture.live[D] = 4L
      fixture.live[E] = 105L
      fixture.unreadable += ScrubObjectVersion(B, 2L)
      fixture.planDeletion()
      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      val first = ImpressionDeletionTasks.batch(NAME, 0)
      val second = ImpressionDeletionTasks.batch(NAME, 1)
      val third = ImpressionDeletionTasks.batch(NAME, 2)
      val apply = ImpressionDeletionTasks.apply(NAME)

      val failure = assertFailsWith<IllegalStateException> { fixture.coordinator.run(first, 1) }
      assertThat(failure).hasMessageThat().contains("still has 1 file versions")
      assertThat(fixture.tasks).contains(third)
      fixture.coordinator.run(third, 1)
      fixture.coordinator.run(second, 1)
      assertThat(fixture.tasks).doesNotContain(apply)
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)

      fixture.unreadable.clear()
      fixture.coordinator.run(first, 2)
      assertThat(fixture.tasks).contains(apply)
      fixture.coordinator.run(apply, 1)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.rankLists).isEqualTo(1)
      assertThat(fixture.rawLists).isEqualTo(1)
      assertThat(fixture.readDuringStaging)
        .containsExactly(A to 1L, B to 2L, B to 2L, C to 3L, D to 4L, E to 105L)
      assertThat(fixture.publications).containsExactly(A to 1L, B to 2L, C to 3L, D to 4L)
    }

  @Test
  fun `late file failures do not repeat verified matches or misses`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.stagingCleanupFails = false
      fixture.planDeletion()
      fixture.stageRaw()
      fixture.live[C] = 103L
      fixture.live[D] = 4L
      fixture.live[E] = 5L
      fixture.late +=
        listOf(ScrubObjectVersion(C, 103L), ScrubObjectVersion(D, 4L), ScrubObjectVersion(E, 5L))
      fixture.unreadable += ScrubObjectVersion(D, 4L)
      val apply = ImpressionDeletionTasks.apply(NAME)

      val failure = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(failure).hasMessageThat().contains("1 late-registered file versions")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).containsExactly(A to 1L, B to 2L, E to 5L)

      fixture.unreadable.clear()
      fixture.coordinator.run(apply, 2)
      assertThat(fixture.readDuringCutover).containsExactly(C to 103L, D to 4L, D to 4L, E to 5L)
      assertThat(fixture.publications).containsExactly(A to 1L, B to 2L, D to 4L, E to 5L)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun mixedImpressionDatesCanStageAndPublishInOneBatch() =
    runBlocking<Unit> {
      val fixture = Fixture(maxFilesPerBatch = 2)
      fixture.stagingCleanupFails = false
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
      fixture.stagingCleanupFails = false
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
      fixture.stagingCleanupFails = false
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
      fixture.live[B] = 3
      fixture.late += ScrubObjectVersion(B, 3)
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
      fixture.late += ScrubObjectVersion(B, 3)
      val error = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(error).hasMessageThat().contains("Staging cleanup failed")

      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.publications).containsExactly(A to 1L, B to 3L)
      assertThat(fixture.stagingCleaned).isFalse()

      fixture.stagingCleanupFails = false
      fixture.coordinator.run(apply, 2)

      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.stagingCleaned).isTrue()
      assertThat(fixture.publications).containsExactly(A to 1L, B to 3L)
      assertThat(fixture.readDuringCutover).containsExactly(B to 3L)
    }

  @Test
  fun leavesArchivesToTheOperator() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.stagingCleanupFails = false
      fixture.archived[A] = mutableSetOf(10L, 110L)
      fixture.planDeletion()
      fixture.stageRaw()
      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.readDuringStaging).containsExactly(A to 1L, B to 2L)
      assertThat(fixture.readDuringCutover).isEmpty()
      assertThat(fixture.archived[A]).containsExactly(1L, 10L, 110L)
    }

  @Test
  fun verifiedRankCleanupSurvivesFailedCheckpointUpdate() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      fixture.stagingCleanupFails = false
      fixture.planDeletion()

      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.failRankStagingCleanup = true
      val cleanupError =
        assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(cleanupError).hasMessageThat().contains("Rank staging cleanup failed")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      assertThat(fixture.tasks).doesNotContain(ImpressionDeletionTasks.batch(NAME, 0))

      fixture.failRankStagingCleanup = false
      fixture.failRankCheckpoint = true
      val error = assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 2) }
      assertThat(error).hasMessageThat().contains("Rank checkpoint is unavailable")
      assertThat(fixture.current.state).isEqualTo(State.APPLYING)
      val removed = fixture.rankRemovals.toList()
      assertThat(removed).isNotEmpty()

      fixture.failRankCheckpoint = false
      fixture.coordinator.run(cleanRanks, 3)
      fixture.stageRaw()
      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      assertThat(fixture.rankRemovals).containsExactlyElementsIn(removed).inOrder()
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun `rank cleanup runs first even when all raw impressions have already been cleared`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      fixture.stagingCleanupFails = false
      fixture.live[A] = 101L
      fixture.live[B] = 102L
      fixture.planDeletion()
      assertThat(fixture.tasks).containsExactly(ImpressionDeletionTasks.cleanRanks(NAME))
      assertThat(fixture.rawLists).isEqualTo(0)

      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      assertThat(fixture.readDuringStaging).isEmpty()
      assertThat(fixture.readDuringCutover).isEmpty()
      assertThat(fixture.rankRemovals)
        .containsExactly(UserIdDigestExtractor().extract(ByteString.copyFromUtf8("example")))

      fixture.stageRaw()
      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)
      assertThat(fixture.publications).isEmpty()
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun `rank cleanup preserves ranks keyed by another identity column`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val extractor = UserIdDigestExtractor()
      val selected = extractor.extract(ByteString.copyFromUtf8("example"))
      val kept = extractor.extract(ByteString.copyFromUtf8("keep"))
      val original = setOf(selected, kept)
      fixture.rankAssignments[MODEL_LINE] = original
      fixture.rankAssignments[OTHER_MODEL_LINE] = original

      fixture.planDeletion()
      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)

      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      assertThat(fixture.rankPublications).containsExactly(MODEL_LINE)
      assertThat(fixture.rankAssignments.getValue(MODEL_LINE)).containsExactly(kept)
      assertThat(fixture.rankAssignments.getValue(OTHER_MODEL_LINE))
        .containsExactlyElementsIn(original)
    }

  @Test
  fun `rank cleanup rejects a column that no model line uses as a rank key`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true, rankKeyColumn = "other_id")
      fixture.planDeletion()
      val rankTask = ImpressionDeletionTasks.cleanRanks(NAME)
      val error = assertFailsWith<InvalidInput> { fixture.coordinator.run(rankTask, 1) }
      assertThat(error).hasMessageThat().contains("Rank key columns: other_id")
      assertThat(fixture.current.state).isEqualTo(State.REJECTED)
      assertThat(fixture.tasks).containsExactly(rankTask)
      assertThat(fixture.rawLists).isEqualTo(0)
      assertThat(fixture.publications).isEmpty()
      assertThat(fixture.rankRemovals).isEmpty()
    }

  @Test
  fun `a retained rank map with an unknown mapping rejects the request during rank cleanup`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      fixture.unmappedRankModelLine = MODEL_LINE
      fixture.planDeletion()
      val rankTask = ImpressionDeletionTasks.cleanRanks(NAME)
      val error = assertFailsWith<InvalidInput> { fixture.coordinator.run(rankTask, 1) }
      assertThat(error).hasMessageThat().contains(MODEL_LINE)
      assertThat(fixture.current.state).isEqualTo(State.REJECTED)
      assertThat(fixture.tasks).containsExactly(rankTask)
      assertThat(fixture.rawLists).isEqualTo(0)
      assertThat(fixture.publications).isEmpty()
      assertThat(fixture.rankRemovals).isEmpty()
    }

  @Test
  fun `verified rank cleanup is not repeated when staging cleanup retries`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val apply = ImpressionDeletionTasks.apply(NAME)
      fixture.archived[A] = mutableSetOf(10L)
      fixture.planDeletion()
      fixture.coordinator.run(ImpressionDeletionTasks.cleanRanks(NAME), 1)
      fixture.stageRaw()

      val failure = assertFailsWith<IllegalStateException> { fixture.coordinator.run(apply, 1) }
      assertThat(failure).hasMessageThat().contains("Staging cleanup failed")
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      val lookups = fixture.rankRemovals.toList()

      fixture.failRankCompleteMarkerLookup = true
      fixture.archived.clear()
      fixture.stagingCleanupFails = false
      fixture.coordinator.run(apply, 2)
      assertThat(fixture.rankRemovals).containsExactlyElementsIn(lookups).inOrder()
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
    }

  @Test
  fun keepsNewSameNameUploadAndMovesTheOlderRegisteredImpressions() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.stagingCleanupFails = false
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
      assertThat(fixture.archived[A]).containsExactly(1L)
    }

  @Test
  fun keepsOlderRegistrationWithoutMatchesAtItsOriginalGeneration() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.stagingCleanupFails = false
      fixture.coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 0), 1)
      fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
      fixture.registeredArchives[A] = setOf(110L)
      fixture.archived[A] = mutableSetOf(110L)
      fixture.late += ScrubObjectVersion(A, 110L)
      fixture.live[A] = 501L
      fixture.postCutoff.add(A)

      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)

      val original = ScrubObjectVersion(A, 110L)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.live[A]).isEqualTo(501L)
      assertThat(fixture.registeredArchives[A]).containsExactly(original.generation)
      assertThat(fixture.managedPublications).isEmpty()
      assertThat(fixture.archived[A]).containsExactly(original.generation)
    }

  @Test
  fun `a noncurrent registered file is staged in an ordinary parallel batch`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.stagingCleanupFails = false
      fixture.registeredArchives[A] = setOf(1L)
      fixture.archived[A] = mutableSetOf(1L)
      fixture.live[A] = 501L
      fixture.postCutoff.add(A)

      fixture.planDeletion()
      fixture.stageRaw()
      assertThat(fixture.readDuringStaging).containsExactly(A to 1L, B to 2L)

      fixture.coordinator.run(ImpressionDeletionTasks.apply(NAME), 1)
      assertThat(fixture.current.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.readDuringCutover).isEmpty()
      assertThat(fixture.managedPublications).containsExactly(ScrubObjectVersion(A, 1))
      assertThat(fixture.archived[A]).containsExactly(1L)
      assertThat(fixture.live[A]).isEqualTo(501L)
    }

  @Test
  fun `a missing registered generation keeps deletion active`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.registeredArchives[A] = setOf(10L)
      fixture.planDeletion()

      val error =
        assertFailsWith<IllegalStateException> {
          fixture.coordinator.run(ImpressionDeletionTasks.batch(NAME, 1), 1)
        }
      assertThat(error).hasMessageThat().contains("still has 1 file versions to process")
      assertThat(fixture.tasks).doesNotContain(ImpressionDeletionTasks.apply(NAME))
      assertThat(fixture.current.state).isEqualTo(State.PREPARING)
      assertThat(fixture.stagingCleaned).isFalse()
    }

  @Test
  fun `a lost raw batch dispatch response resumes at the durable rank checkpoint`() =
    runBlocking<Unit> {
      val fixture = Fixture(purgeRanks = true)
      val cleanRanks = ImpressionDeletionTasks.cleanRanks(NAME)
      fixture.planDeletion()
      assertThat(fixture.tasks).doesNotContain(ImpressionDeletionTasks.batch(NAME, 0))
      fixture.loseRawBatchDispatch = true

      assertFailsWith<IllegalStateException> { fixture.coordinator.run(cleanRanks, 1) }
      assertThat(fixture.current.state).isEqualTo(State.RANKS_CLEANED)
      val lookups = fixture.rankRemovals.toList()

      fixture.coordinator.run(cleanRanks, 2)
      assertThat(fixture.tasks).contains(ImpressionDeletionTasks.batch(NAME, 1))
      assertThat(fixture.rankRemovals).containsExactlyElementsIn(lookups).inOrder()
    }

  private class Fixture(
    private val purgeRanks: Boolean = false,
    maxFilesPerBatch: Int = 1,
    private val rankKeyColumn: String = "bucket",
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
    val unreadable = mutableSetOf<ScrubObjectVersion>()
    val readDuringStaging = mutableListOf<Pair<String, Long>>()
    val readDuringCutover = mutableListOf<Pair<String, Long>>()
    val publications = mutableListOf<Pair<String, Long>>()
    val rankRemovals = mutableListOf<UserIdDigest>()
    val rankPublications = mutableListOf<String>()
    val rankAssignments =
      mutableMapOf(MODEL_LINE to emptySet<UserIdDigest>(), OTHER_MODEL_LINE to emptySet())
    private val stagedRankAssignments = mutableMapOf<StagedRankMap, Set<UserIdDigest>>()
    var beforeParquetUpload: suspend (ImpressionScrubAttempt) -> Unit = {}
    val pendingStagingObjects = mutableSetOf<String>()
    var stagingCleaned = false
    var failRankCheckpoint = false
    var failRankStagingCleanup = false
    var stagingCleanupFails = true
    private var fenced = false

    var unmappedRankModelLine: String? = null
    var rankLookupFailure: IOException? = null
    var rankLists = 0
      private set

    var rawLists = 0
      private set

    var failRankCompleteMarkerLookup = false
    var loseRawBatchDispatch = false

    val late = mutableListOf<ScrubObjectVersion>()

    private fun isRegistered(version: ScrubObjectVersion): Boolean =
      (version.uri !in postCutoff && live[version.uri] == version.generation) ||
        version.generation in registeredArchives[version.uri].orEmpty()

    private val inventory = flow {
      check(!purgeRanks || current.state == State.RANKS_CLEANED)
      check(!fenced)
      rawLists++
      for ((uri, generation) in live.toMap()) {
        if (uri !in postCutoff)
          emit(RegisteredImpressionFile(ScrubObjectVersion(uri, generation), 100))
        for (older in registeredArchives[uri].orEmpty()) {
          emit(RegisteredImpressionFile(ScrubObjectVersion(uri, older), 100))
        }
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
        }
      )
    private val finalizer =
      ImpressionDeletionFinalizer(
        this,
        this,
        ImpressionDeletionLivePublisher(this, 2, maxPublicationsInParallel = 1),
        mapOf(
          "dataProviders/edp" to mapOf(MODEL_LINE to rankKeyColumn, OTHER_MODEL_LINE to "other_id")
        ),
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
            canPurgeRankMaps = purgeRanks,
            rankKeyColumns = setOf(rankKeyColumn, "other_id"),
            cleanupStaging = {
              check(!stagingCleanupFails) { "Staging cleanup failed" }
              pendingStagingObjects.clear()
              stagingCleaned = true
            },
            lateRegistrations = flow { for (file in late) if (isRegistered(file)) emit(file) },
            stillRegistered = { files -> files.filter(::isRegistered).toSet() },
          )
        },
        publisher = finalizer,
      )
    val coordinator = ImpressionDeletionCoordinator(this, this, stager)

    suspend fun planDeletion() {
      coordinator.run(ImpressionDeletionTasks.plan(NAME), 1)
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
      check(state != State.RANKS_CLEANED || fenced)
      check(!failRankCheckpoint || state != State.RANKS_CLEANED) {
        "Rank checkpoint is unavailable"
      }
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
      onVerified: (suspend () -> Unit)?,
      block: suspend (ImpressionScrubCatalog.Session) -> Unit,
    ) {
      check(!fenced)
      fenced = true
      try {
        block(this)
        check(onVerified == null || !failRankStagingCleanup) { "Rank staging cleanup failed" }
        onVerified?.invoke()
      } finally {
        fenced = false
      }
    }

    override suspend fun publishIfCurrent(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
    ): Boolean {
      check(fenced && current.state == if (purgeRanks) State.RANKS_CLEANED else State.APPLYING)
      if (live[original.uri] != original.generation) return false
      publications += original.uri to original.generation
      live[original.uri] = replacement.generation
      archived.getOrPut(original.uri) { mutableSetOf() }.add(original.generation)
      return true
    }

    override suspend fun publishRelocatedRaw(
      original: ScrubObjectVersion,
      replacement: ScrubObjectVersion,
    ) {
      check(fenced && original.uri != replacement.uri)
      val pins = registeredArchives.getValue(original.uri)
      check(original.generation in pins)
      registeredArchives[original.uri] = pins - original.generation
      managedPublications += original
    }

    override fun rankMaps(modelLines: Set<String>): Flow<ScrubRankMap> = flow {
      check(purgeRanks) { "Raw-only deletions must not list rank metadata" }
      rankLists++
      rankLookupFailure?.let { throw it }
      unmappedRankModelLine?.let { throw InvalidInput("Missing model line mapping: $it") }
      for (modelLine in rankAssignments.keys.intersect(modelLines)) {
        emit(
          ScrubRankMap(
            ScrubObjectVersion("gs://rank/${modelLine.substringAfterLast('/')}", 1),
            ByteString.EMPTY,
            EncryptedDek.getDefaultInstance(),
            modelLine,
          )
        )
      }
    }

    override suspend fun stageRankMap(
      original: ScrubRankMap,
      scope: ImpressionScrubScope.ReferenceBuckets,
      fingerprints: Set<UserIdDigest>,
      attempt: ImpressionScrubAttempt,
    ): StagedRankMap? {
      check(fenced)
      rankRemovals += fingerprints
      val entries = rankAssignments.getValue(original.modelLine)
      val retained = entries - fingerprints
      if (retained == entries) return null
      val replacement =
        StagedRankMap(
          ScrubObjectVersion("${original.version.uri}-staged", 2),
          ByteString.EMPTY,
          "${original.version.uri}-cleaned",
        )
      stagedRankAssignments[replacement] = retained
      return replacement
    }

    override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
      check(fenced)
      rankAssignments[original.modelLine] = checkNotNull(stagedRankAssignments.remove(replacement))
      rankPublications += original.modelLine
    }

    override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
      "reference_bucket\nexample\n".encodeToByteArray()

    override suspend fun stageParquet(
      original: ScrubObjectVersion,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
      attempt: ImpressionScrubAttempt,
    ): ScrubObjectVersion? {
      check(buckets == setOf("example"))
      check(
        live[original.uri] == original.generation ||
          original.generation in archived[original.uri].orEmpty()
      ) {
        "A registered generation is missing"
      }
      if (fenced) readDuringCutover += original.uri to original.generation
      else {
        check(!purgeRanks || current.state == State.RANKS_CLEANED)
        readDuringStaging += original.uri to original.generation
      }
      if (original in unreadable) {
        throw ImpressionScrubFiles.InvalidParquetSchema("Signed 32-bit deletion key")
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

    private const val NAME = "dataProviders/edp/impressionDeletions/deletion"
    private const val A = "gs://raw/impressions/a.parquet"
    private const val B = "gs://raw/impressions/b.parquet"
    private const val C = "gs://raw/impressions/c.parquet"
    private const val D = "gs://raw/impressions/d.parquet"
    private const val E = "gs://raw/impressions/e.parquet"
    private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml"
    private const val OTHER_MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/other"
  }
}
