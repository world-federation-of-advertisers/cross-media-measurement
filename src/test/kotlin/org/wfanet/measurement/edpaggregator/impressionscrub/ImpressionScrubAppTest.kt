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
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.Message
import com.google.protobuf.Parser
import com.google.protobuf.Timestamp
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.MethodDescriptor
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel as CoroutineChannel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.junit.Assert.assertThrows
import org.junit.Test
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication.WorkItemExecutionContext

class ImpressionScrubAppTest {
  @Test
  fun `stages only the configured number of files and publishes them one at a time`() =
    runBlocking<Unit> {
      val originals = (1..3).map { index -> ScrubObjectVersion("gs://test/raw/$index", 9) }
      val stageStarted = CoroutineChannel<ScrubObjectVersion>(CoroutineChannel.UNLIMITED)
      val releaseStage = CompletableDeferred<Unit>()
      val publishStarted = CoroutineChannel<ScrubObjectVersion>(CoroutineChannel.UNLIMITED)
      val releasePublication = CoroutineChannel<Unit>()
      val fake =
        object : FakeStorage() {
          private var publishing = false

          override fun activeFiles(): Flow<ScrubObjectVersion> = originals.asFlow()

          override suspend fun stageParquet(
            original: ScrubObjectVersion,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            attempt: ImpressionScrubAttempt,
          ): ScrubObjectVersion {
            stageStarted.send(original)
            releaseStage.await()
            return original.copy(generation = 10)
          }

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            check(!publishing) { "Two publications overlapped" }
            publishing = true
            try {
              assertThat(replacement).isEqualTo(original.copy(generation = 10))
              publishStarted.send(original)
              releasePublication.receive()
            } finally {
              publishing = false
            }
          }
        }
      fake.csv = "reference_bucket\n001\n"

      withTimeout(10_000) {
        val work = launch {
          app(fake, maxFilesInParallel = 2).execute(request("bucket", InputFormat.PLAINTEXT))
        }
        assertThat(listOf(stageStarted.receive(), stageStarted.receive()))
          .containsExactlyElementsIn(originals.take(2))
        assertThat(stageStarted.tryReceive().isFailure).isTrue()

        releaseStage.complete(Unit)
        val published = mutableListOf(publishStarted.receive())
        assertThat(stageStarted.receive()).isEqualTo(originals.last())
        assertThat(publishStarted.tryReceive().isFailure).isTrue()
        repeat(originals.size - 1) {
          releasePublication.send(Unit)
          published += publishStarted.receive()
        }
        releasePublication.send(Unit)
        work.join()

        assertThat(published).containsExactlyElementsIn(originals)
      }
    }

  @Test
  fun `a staging failure lets a different file finish publishing before failing the work`() =
    runBlocking<Unit> {
      val first = ScrubObjectVersion("gs://test/raw/first", 9)
      val second = ScrubObjectVersion("gs://test/raw/second", 9)
      val publishStarted = CompletableDeferred<Unit>()
      val stageFailed = CompletableDeferred<Unit>()
      val releasePublication = CompletableDeferred<Unit>()
      val failure = IllegalStateException("second file could not be staged")
      val published = mutableListOf<ScrubObjectVersion>()
      val fake =
        object : FakeStorage() {
          override fun activeFiles(): Flow<ScrubObjectVersion> = listOf(first, second).asFlow()

          override suspend fun stageParquet(
            original: ScrubObjectVersion,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            attempt: ImpressionScrubAttempt,
          ): ScrubObjectVersion {
            if (original == second) {
              publishStarted.await()
              stageFailed.complete(Unit)
              throw failure
            }
            return original.copy(generation = 10)
          }

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            publishStarted.complete(Unit)
            releasePublication.await()
            published += original
          }
        }
      fake.csv = "reference_bucket\n001\n"

      withTimeout(10_000) {
        val work = async {
          runCatching {
            app(fake, maxFilesInParallel = 2).execute(request("bucket", InputFormat.PLAINTEXT))
          }
        }
        stageFailed.await()
        releasePublication.complete(Unit)
        val thrown = work.await().exceptionOrNull()
        assertThat(thrown).isInstanceOf(IllegalStateException::class.java)
        assertThat(thrown).hasMessageThat().contains("could not be staged")
        assertThat(published).containsExactly(first)
      }
    }

  @Test
  fun `a limit of one publishes the first file before staging the second`() =
    runBlocking<Unit> {
      val originals = (1..2).map { ScrubObjectVersion("gs://test/raw/$it", 9) }
      val actions = mutableListOf<Pair<String, ScrubObjectVersion>>()
      val fake =
        object : FakeStorage() {
          override fun activeFiles(): Flow<ScrubObjectVersion> = originals.asFlow()

          override suspend fun stageParquet(
            original: ScrubObjectVersion,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            attempt: ImpressionScrubAttempt,
          ): ScrubObjectVersion {
            actions += "stage" to original
            return original.copy(generation = 10)
          }

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            yield()
            actions += "publish" to original
          }
        }
      fake.csv = "reference_bucket\n001\n"

      app(fake, maxFilesInParallel = 1).execute(request("bucket", InputFormat.PLAINTEXT))

      assertThat(actions)
        .containsExactlyElementsIn(originals.flatMap { listOf("stage" to it, "publish" to it) })
        .inOrder()
    }

  @Test
  fun `bucket work reads the staged generation and clears raw archives without opening rank maps`() =
    runBlocking {
      val fake = FakeStorage()
      fake.csv = "reference_bucket\r\n001\r\n\"a,b\"\r\n001\r\n"
      app(fake)
        .execute(
          request(
            "bucket",
            InputFormat.PLAINTEXT,
            archive = ArchivedFilesAction.PURGE_ARCHIVED_FILES,
          )
        )

      assertThat(fake.reads.single().idFile).isEqualTo(idFile)
      assertThat(fake.reads.single().inputFormat).isEqualTo(InputFormat.PLAINTEXT)
      val expected = setOf("001", "a,b")
      assertThat(fake.parquet).containsExactly(expected, expected)
      assertThat(fake.catalogOperations)
        .containsExactly("open", "list", "publish", "raw-clear-archives")
        .inOrder()
    }

  @Test
  fun `opt-in finds historical fingerprints and finishes rank cleanup before raw publication`() =
    runBlocking {
      val fake = FakeStorage()
      fake.csv = "reference_bucket\n001\n"
      app(fake)
        .execute(
          request(
            "bucket",
            InputFormat.EDP_KMS,
            purgeRanks = true,
            archive = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          )
        )

      assertThat(fake.reads.single().scope)
        .isEqualTo(
          ImpressionScrubScope.ReferenceBuckets(
            PROVIDER,
            "bucket",
            true,
            ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          )
        )
      assertThat(fake.reads.single().inputFormat).isEqualTo(InputFormat.EDP_KMS)
      assertThat(fake.catalogOperations)
        .containsExactly(
          "open",
          "rank-list",
          "fingerprint",
          "rank-publish",
          "rank-purge",
          "list",
          "publish",
          "purge",
        )
        .inOrder()
    }

  @Test
  fun `current and archived rank maps only receive matches from their own model line`() =
    runBlocking {
      val fake = FakeStorage(listOf(rank, alternateRank))
      fake.csv = "reference_bucket\n001\n"
      val columns = mapOf(rank.modelLine to "event_id", alternateRank.modelLine to "event_id_alt")

      app(fake, rankUserIdColumns = columns)
        .execute(
          request(
            "bucket",
            InputFormat.PLAINTEXT,
            purgeRanks = true,
            archive = ArchivedFilesAction.PURGE_ARCHIVED_FILES,
          )
        )

      val expected =
        mapOf(
          rank.modelLine to setOf(UserIdDigest(8, 0), UserIdDigest(9, 0)),
          alternateRank.modelLine to setOf(UserIdDigest(9, 0), UserIdDigest(10, 0)),
        )
      assertThat(fake.liveRankFingerprints).isEqualTo(expected)
      assertThat(fake.archivedRankFingerprints).isEqualTo(expected)
      assertThat(fake.fingerprintScans).isEqualTo(2)
    }

  @Test
  fun `archive purge reads event IDs for archive-only maps and skips unused model lines`() =
    runBlocking {
      val fake = FakeStorage(listOf(rank), archivedRanks = listOf(alternateRank))
      fake.csv = "reference_bucket\n001\n"
      val columns =
        mapOf(
          rank.modelLine to "event_id",
          alternateRank.modelLine to "event_id_alt",
          "modelProviders/models/modelSuites/suite/modelLines/unused" to "not_in_raw_schema",
        )
      app(fake, rankUserIdColumns = columns)
        .execute(
          request(
            "bucket",
            InputFormat.PLAINTEXT,
            purgeRanks = true,
            archive = ArchivedFilesAction.PURGE_ARCHIVED_FILES,
          )
        )
      assertThat(fake.liveRankFingerprints)
        .containsExactly(rank.modelLine, setOf(UserIdDigest(8, 0), UserIdDigest(9, 0)))
      assertThat(fake.archivedRankFingerprints)
        .containsExactly(alternateRank.modelLine, setOf(UserIdDigest(9, 0), UserIdDigest(10, 0)))
      assertThat(fake.fingerprintScans).isEqualTo(2)
    }

  @Test
  fun `an unknown current model line stops the request before changing files`() {
    val fake = FakeStorage(listOf(rank, alternateRank))
    fake.csv = "reference_bucket\n001\n"

    val failure =
      assertThrows(IllegalStateException::class.java) {
        runBlocking {
          app(fake).execute(request("bucket", InputFormat.PLAINTEXT, purgeRanks = true))
        }
      }

    assertThat(failure).hasMessageThat().contains(alternateRank.modelLine)
    assertThat(fake.catalogOperations).containsExactly("open", "rank-list").inOrder()
    assertThat(fake.liveRankFingerprints).isEmpty()
    assertThat(fake.parquet).isEmpty()
  }

  @Test
  fun `recoverable rank generations prevent clearing bucket values needed for retry`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    fake.rankRecoverable = 1L
    assertThrows(IllegalStateException::class.java) {
      runBlocking {
        app(fake)
          .execute(
            request(
              "bucket",
              InputFormat.PLAINTEXT,
              purgeRanks = true,
              archive = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
            )
          )
      }
    }
    assertThat(fake.catalogOperations)
      .containsExactly("open", "rank-list", "fingerprint", "rank-publish", "rank-purge")
      .inOrder()
    assertThat(fake.parquet).isEmpty()
  }

  @Test
  fun `attempts with no new matches still sweep retired versions`() = runBlocking {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    fake.replacement = null
    app(fake)
      .execute(
        request(
          "bucket",
          InputFormat.PLAINTEXT,
          archive = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
        )
      )

    assertThat(fake.catalogOperations).containsExactly("open", "list", "purge").inOrder()
  }

  @Test
  fun `a column used only by another DataProvider is rejected before reading the request`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    val worker =
      app(
        fake,
        referenceBucketColumns =
          mapOf(PROVIDER to setOf("bucket"), "dataProviders/other" to setOf("campaign")),
        checkSubmission = { _, _, _ -> error("Invalid requests must not check the reservation") },
      )
    val failure =
      assertThrows(IllegalArgumentException::class.java) {
        runBlocking { worker.execute(request("campaign", InputFormat.PLAINTEXT)) }
      }
    assertThat(failure).hasMessageThat().contains("VID labeler identity column")
    assertThat(fake.reads).isEmpty()
    assertThat(fake.catalogOperations).isEmpty()
  }

  @Test
  fun `protected event ID column is rejected before reading impressions`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    assertThrows(IllegalArgumentException::class.java) {
      runBlocking {
        app(fake, referenceBucketColumns = mapOf(PROVIDER to setOf("event_id")))
          .execute(request("event_id", InputFormat.PLAINTEXT))
      }
    }
    assertThat(fake.catalogOperations).containsExactly("open")
    assertThat(fake.parquet).isEmpty()
  }

  @Test
  fun `malformed reference bucket CSV do not reach catalog or error messages`() {
    for (value in listOf("private,value", "\"unclosed-private-value", "private\"value")) {
      val fake = FakeStorage()
      fake.csv = "reference_bucket\n" + value
      val error =
        assertThrows(IllegalArgumentException::class.java) {
          runBlocking {
            app(fake).execute(request("bucket", InputFormat.PLAINTEXT), attemptNumber = 2)
          }
        }
      assertThat(error.message).doesNotContain(value)
      assertThat(fake.catalogOperations).isEmpty()
    }
  }

  @Test
  fun `VID files are rejected without opening the catalog`() {
    val fake = FakeStorage()
    fake.csv = "vid\n42\n"
    assertThrows(IllegalArgumentException::class.java) {
      runBlocking { app(fake).execute(request("bucket", InputFormat.PLAINTEXT)) }
    }
    assertThat(fake.catalogOperations).isEmpty()
  }

  @Test
  fun `a recoverable retired version prevents successful completion`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    fake.recoverable = 1L
    val error =
      assertThrows(IllegalStateException::class.java) {
        runBlocking {
          app(fake)
            .execute(
              request(
                "bucket",
                InputFormat.PLAINTEXT,
                archive = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
              )
            )
        }
      }
    assertThat(error).hasMessageThat().contains("Deletion pending")
    assertThat(fake.catalogOperations).containsExactly("open", "list", "publish", "purge").inOrder()
  }

  @Test
  fun `a failed publication cannot trigger the purge`() {
    val fake = FakeStorage()
    fake.csv = "reference_bucket\n001\n"
    fake.failPublish = true
    assertThrows(IllegalStateException::class.java) {
      runBlocking {
        app(fake)
          .execute(
            request(
              "bucket",
              InputFormat.PLAINTEXT,
              archive = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
            )
          )
      }
    }
    assertThat(fake.catalogOperations).containsExactly("open", "list", "publish").inOrder()
  }

  @Test
  fun `rank purge overlaps lookups and staging but serializes map publications`() =
    runBlocking<Unit> {
      val sources =
        listOf(
          RawFingerprintSource(source, false),
          RawFingerprintSource(source.copy(generation = 8), true),
          RawFingerprintSource(source.copy(generation = 7), true),
        )
      val ranks =
        listOf(
          rank,
          alternateRank,
          rank.copy(version = ScrubObjectVersion("gs://test/third-rank", 3)),
        )
      val scanStarted = CoroutineChannel<RawFingerprintSource>(CoroutineChannel.UNLIMITED)
      val stageStarted = CoroutineChannel<ScrubRankMap>(CoroutineChannel.UNLIMITED)
      val publishStarted = CoroutineChannel<ScrubRankMap>(CoroutineChannel.UNLIMITED)
      val releaseScan = CoroutineChannel<Unit>()
      val releaseStage = CompletableDeferred<Unit>()
      val releasePublication = CoroutineChannel<Unit>()
      val fake =
        object : FakeStorage(ranks) {
          override fun fingerprintSources(): Flow<RawFingerprintSource> = sources.asFlow()

          override suspend fun collectRankFingerprints(
            original: RawFingerprintSource,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            userIdColumns: Set<String>,
            emit: (String, UserIdDigest) -> Unit,
          ) {
            scanStarted.send(original)
            releaseScan.receive()
            super.collectRankFingerprints(original, scope, buckets, userIdColumns, emit)
          }

          override suspend fun stageRankMap(
            original: ScrubRankMap,
            scope: ImpressionScrubScope.ReferenceBuckets,
            fingerprints: Set<UserIdDigest>,
            attempt: ImpressionScrubAttempt,
          ): StagedRankMap {
            assertThat(fingerprints)
              .containsExactly(UserIdDigest(7, 0), UserIdDigest(8, 0), UserIdDigest(9, 0))
            stageStarted.send(original)
            releaseStage.await()
            return super.stageRankMap(original, scope, fingerprints, attempt)
          }

          override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
            publishStarted.send(original)
            releasePublication.receive()
            super.publishRankMap(original, replacement)
          }
        }
      fake.csv = "reference_bucket\n001\n"

      withTimeout(10_000) {
        val work = launch {
          app(
              fake,
              rankUserIdColumns = ranks.associate { it.modelLine to "event_id" },
              maxFilesInParallel = 2,
            )
            .execute(request("bucket", InputFormat.PLAINTEXT, purgeRanks = true))
        }

        assertThat(listOf(scanStarted.receive(), scanStarted.receive()))
          .containsExactlyElementsIn(sources.take(2))
        yield()
        assertThat(scanStarted.tryReceive().isFailure).isTrue()
        releaseScan.send(Unit)
        assertThat(scanStarted.receive()).isEqualTo(sources.last())
        repeat(2) { releaseScan.send(Unit) }

        assertThat(listOf(stageStarted.receive(), stageStarted.receive()))
          .containsExactlyElementsIn(ranks.take(2))
        yield()
        assertThat(stageStarted.tryReceive().isFailure).isTrue()
        releaseStage.complete(Unit)

        val published = mutableListOf(publishStarted.receive())
        assertThat(stageStarted.receive()).isEqualTo(ranks.last())
        assertThat(publishStarted.tryReceive().isFailure).isTrue()
        repeat(ranks.size - 1) {
          releasePublication.send(Unit)
          published += publishStarted.receive()
        }
        releasePublication.send(Unit)
        work.join()
        assertThat(published).containsExactlyElementsIn(ranks)
      }
    }

  @Test
  fun `rank purge at a limit of one waits for publication before staging another map`() =
    runBlocking {
      val second = alternateRank.copy(modelLine = rank.modelLine)
      val staged = CoroutineChannel<ScrubRankMap>(CoroutineChannel.UNLIMITED)
      val firstPublicationStarted = CompletableDeferred<Unit>()
      val releaseFirstPublication = CompletableDeferred<Unit>()
      val fake =
        object : FakeStorage(listOf(rank, second)) {
          override suspend fun stageRankMap(
            original: ScrubRankMap,
            scope: ImpressionScrubScope.ReferenceBuckets,
            fingerprints: Set<UserIdDigest>,
            attempt: ImpressionScrubAttempt,
          ): StagedRankMap {
            staged.send(original)
            return super.stageRankMap(original, scope, fingerprints, attempt)
          }

          override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
            if (original == rank) {
              firstPublicationStarted.complete(Unit)
              releaseFirstPublication.await()
            }
            super.publishRankMap(original, replacement)
          }
        }
      fake.csv = "reference_bucket\n001\n"

      withTimeout(10_000) {
        val work = launch {
          app(fake, maxFilesInParallel = 1)
            .execute(request("bucket", InputFormat.PLAINTEXT, purgeRanks = true))
        }
        firstPublicationStarted.await()
        assertThat(staged.receive()).isEqualTo(rank)
        yield()
        assertThat(staged.tryReceive().isFailure).isTrue()

        releaseFirstPublication.complete(Unit)
        assertThat(staged.receive()).isEqualTo(second)
        work.join()
      }
    }

  @Test
  fun `a rank staging failure lets another map finish publishing before failing the work`() =
    runBlocking<Unit> {
      val second = alternateRank.copy(modelLine = rank.modelLine)
      val publicationPrepared = CompletableDeferred<Unit>()
      val stageFailed = CompletableDeferred<Unit>()
      val commitPublication = CompletableDeferred<Unit>()
      val failure = IllegalStateException("second rank map could not be staged")
      val published = mutableListOf<ScrubRankMap>()
      val fake =
        object : FakeStorage(listOf(rank, second)) {
          override suspend fun stageRankMap(
            original: ScrubRankMap,
            scope: ImpressionScrubScope.ReferenceBuckets,
            fingerprints: Set<UserIdDigest>,
            attempt: ImpressionScrubAttempt,
          ): StagedRankMap {
            if (original == second) {
              publicationPrepared.await()
              stageFailed.complete(Unit)
              throw failure
            }
            return super.stageRankMap(original, scope, fingerprints, attempt)
          }

          override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
            publicationPrepared.complete(Unit)
            commitPublication.await()
            super.publishRankMap(original, replacement)
            published += original
          }
        }
      fake.csv = "reference_bucket\n001\n"

      withTimeout(10_000) {
        val work = async {
          runCatching {
            app(fake, maxFilesInParallel = 2)
              .execute(request("bucket", InputFormat.PLAINTEXT, purgeRanks = true))
          }
        }
        stageFailed.await()
        commitPublication.complete(Unit)

        val thrown = work.await().exceptionOrNull()
        assertThat(thrown).isInstanceOf(IllegalStateException::class.java)
        assertThat(thrown).hasMessageThat().contains("rank map could not be staged")
        assertThat(published).containsExactly(rank)
      }
    }

  @Test
  fun `archive purge clears identifiers from both retained data types without deleting whole archives`() =
    runBlocking {
      val fake = FakeStorage().apply { csv = "reference_bucket\n001\n" }
      app(fake)
        .execute(
          request(
            "bucket",
            InputFormat.PLAINTEXT,
            purgeRanks = true,
            archive = ArchivedFilesAction.PURGE_ARCHIVED_FILES,
          )
        )
      assertThat(fake.catalogOperations)
        .containsExactly(
          "open",
          "rank-list",
          "fingerprint",
          "rank-publish",
          "rank-clear-archives",
          "list",
          "publish",
          "raw-clear-archives",
        )
        .inOrder()
    }

  @Test
  fun `unknown archive action fails before creating work`() {
    assertThrows(IllegalArgumentException::class.java) {
      request(
        "bucket",
        InputFormat.PLAINTEXT,
        archive = ArchivedFilesAction.ARCHIVED_FILES_ACTION_UNSPECIFIED,
      )
    }
  }

  @Test
  fun `legacy work items cannot delete archives without an explicit choice`() {
    val current =
      request("bucket", InputFormat.PLAINTEXT)
        .workItemParams
        .unpack(WorkItem.WorkItemParams::class.java)
    val legacy =
      current
        .toBuilder()
        .setAppParams(
          Any.pack(current.appParams.unpack(ImpressionScrubRequestParams::class.java).target)
        )
        .build()
    val fake = FakeStorage()
    assertThrows(IllegalArgumentException::class.java) {
      runBlocking {
        val item = request("bucket", InputFormat.PLAINTEXT)
        app(fake).execute(item.toBuilder().setWorkItemParams(Any.pack(legacy)).build())
      }
    }
    assertThat(fake.reads).isEmpty()
    assertThat(fake.catalogOperations).isEmpty()
  }

  @Test
  fun `unreserved requests cannot open input or impression storage`() {
    val fake = FakeStorage()
    val item = request("bucket", InputFormat.PLAINTEXT)
    val app =
      app(fake) { name, _, payload ->
        assertThat(name).isEqualTo(item.name)
        assertThat(payload).isEqualTo(item.workItemParams)
        error("No active reservation")
      }
    assertThrows(IllegalStateException::class.java) { runBlocking { app.execute(item) } }
    assertThrows(IllegalStateException::class.java) {
      runBlocking { app.runWork(item.workItemParams) }
    }
    assertThat(fake.reads).isEmpty()
    assertThat(fake.catalogOperations).isEmpty()
  }

  private suspend fun ImpressionScrubApp.execute(item: WorkItem, attemptNumber: Int = 1) =
    runWorkForAttempt(
      item.workItemParams,
      WorkItemExecutionContext(item.name, item.queue, attemptNumber),
    )

  private open class FakeStorage(
    private val ranks: List<ScrubRankMap> = listOf(rank),
    private val archivedRanks: List<ScrubRankMap> = ranks,
  ) : ImpressionScrubCatalog, ImpressionScrubCatalog.Session, ImpressionScrubFiles {
    override val eventIdColumns = setOf("event_id")
    val catalogOperations = mutableListOf<String>()
    val reads = mutableListOf<ImpressionScrubRequest>()
    val parquet = mutableListOf<Set<String>>()
    val liveRankFingerprints = mutableMapOf<String, Set<UserIdDigest>>()
    val archivedRankFingerprints = mutableMapOf<String, Set<UserIdDigest>>()
    var fingerprintScans = 0
    var csv = ""
    var replacement: ScrubObjectVersion? = ScrubObjectVersion("gs://test/staged-impressions", 10)
    var recoverable = 0L
    var rankRecoverable = 0L
    var failPublish = false

    override suspend fun withScope(
      request: ImpressionScrubRequest,
      attempt: ImpressionScrubAttempt,
      onVerified: (suspend () -> Unit)?,
      block: suspend (ImpressionScrubCatalog.Session) -> Unit,
    ) {
      catalogOperations += "open"
      block(this)
      onVerified?.invoke()
    }

    override fun activeFiles(): Flow<ScrubObjectVersion> {
      catalogOperations += "list"
      return listOf(source).asFlow()
    }

    override suspend fun publish(original: ScrubObjectVersion, replacement: ScrubObjectVersion) {
      catalogOperations += "publish"
      assertThat(original).isEqualTo(source)
      assertThat(replacement).isEqualTo(this.replacement)
      check(!failPublish)
    }

    override suspend fun purgeRetiredVersions(): Long {
      catalogOperations += "purge"
      return recoverable
    }

    override suspend fun clearArchivedRawFiles(
      stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?
    ): Long {
      catalogOperations += "raw-clear-archives"
      checkNotNull(stage(source.copy(generation = 8)))
      return recoverable
    }

    override suspend fun archivedRankModelLines(liveModelLines: Set<String>) =
      archivedRanks.mapTo(mutableSetOf()) { it.modelLine } - liveModelLines

    override suspend fun clearArchivedRankMaps(
      stage: suspend (ScrubRankMap, String) -> StagedRankMap?
    ): Long {
      catalogOperations += "rank-clear-archives"
      for (original in archivedRanks) checkNotNull(stage(original, "gs://test/archive/rank"))
      return rankRecoverable
    }

    override suspend fun stageArchivedRankMap(
      original: ScrubRankMap,
      destinationUri: String,
      scope: ImpressionScrubScope.ReferenceBuckets,
      fingerprints: Set<UserIdDigest>,
      attempt: ImpressionScrubAttempt,
    ): StagedRankMap {
      assertThat(destinationUri).isEqualTo("gs://test/archive/rank")
      archivedRankFingerprints[original.modelLine] = fingerprints
      return stagedRank
    }

    override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray {
      reads += request
      return csv.toByteArray()
    }

    override suspend fun stageParquet(
      original: ScrubObjectVersion,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
      attempt: ImpressionScrubAttempt,
    ): ScrubObjectVersion? {
      assertThat(original).isAnyOf(source, source.copy(generation = 8))
      assertThat(scope.column).isEqualTo("bucket")
      parquet += buckets
      return replacement
    }

    override fun fingerprintSources(): Flow<RawFingerprintSource> {
      catalogOperations += "fingerprint"
      return listOf(
          RawFingerprintSource(source.copy(generation = 8), true),
          RawFingerprintSource(source, false),
        )
        .asFlow()
    }

    override suspend fun collectRankFingerprints(
      original: RawFingerprintSource,
      scope: ImpressionScrubScope.ReferenceBuckets,
      buckets: Set<String>,
      userIdColumns: Set<String>,
      emit: (String, UserIdDigest) -> Unit,
    ) {
      assertThat(buckets).containsExactly("001")
      fingerprintScans++
      for (column in userIdColumns) {
        val offset =
          when (column) {
            "event_id" -> 0L
            "event_id_alt" -> 1L
            else -> error("Unexpected event ID column")
          }
        emit(column, UserIdDigest(original.version.generation + offset, 0))
      }
    }

    override fun rankMaps(): Flow<ScrubRankMap> {
      catalogOperations += "rank-list"
      return ranks.asFlow()
    }

    override suspend fun stageRankMap(
      original: ScrubRankMap,
      scope: ImpressionScrubScope.ReferenceBuckets,
      fingerprints: Set<UserIdDigest>,
      attempt: ImpressionScrubAttempt,
    ): StagedRankMap {
      liveRankFingerprints[original.modelLine] = fingerprints
      return stagedRank
    }

    override suspend fun publishRankMap(original: ScrubRankMap, replacement: StagedRankMap) {
      catalogOperations += "rank-publish"
      assertThat(original).isIn(ranks)
      assertThat(replacement).isEqualTo(stagedRank)
    }

    override suspend fun purgeRetiredRankMaps(): Long {
      catalogOperations += "rank-purge"
      return rankRecoverable
    }
  }

  companion object {
    private const val PROVIDER = "dataProviders/edp"
    private val idFile = ScrubObjectVersion("gs://test/manifest", 42)
    private val source = ScrubObjectVersion("gs://test/impressions", 9)
    private val rank =
      ScrubRankMap(
        ScrubObjectVersion("gs://test/rank", 1),
        ByteString.EMPTY,
        EncryptedDek.getDefaultInstance(),
        "modelProviders/models/modelSuites/suite/modelLines/first",
      )
    private val alternateRank =
      rank.copy(
        version = ScrubObjectVersion("gs://test/rank-alt", 2),
        modelLine = "modelProviders/models/modelSuites/suite/modelLines/second",
      )
    private val stagedRank =
      StagedRankMap(
        ScrubObjectVersion("gs://test/staged-rank", 2),
        ByteString.copyFromUtf8("checksum"),
        "gs://test/scrubbed-rank",
      )
    private val queue =
      object : QueueSubscriber {
        override fun <T : Message> subscribe(
          subscriptionId: String,
          parser: Parser<T>,
        ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> = error("Tests submit work directly")

        override fun close() {}
      }
    private val channel =
      object : Channel() {
        override fun authority(): String = "test"

        override fun <ReqT, RespT> newCall(
          descriptor: MethodDescriptor<ReqT, RespT>,
          options: CallOptions,
        ): ClientCall<ReqT, RespT> = error("Tests submit work directly")
      }

    private fun request(
      column: String,
      format: InputFormat,
      purgeRanks: Boolean = false,
      archive: ArchivedFilesAction = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
    ) =
      ImpressionScrubWorkItems.createRequest(
          "test-work",
          impressionScrubParams {
            dataProvider = PROVIDER
            inputFormat = format
            referenceBucketColumn = column
            purgeRankMaps = purgeRanks
          },
          idFile,
          Timestamp.newBuilder().setSeconds(1).build(),
          archive,
        )
        .workItem
        .toBuilder()
        .setName("workItems/test-work")
        .build()

    private fun app(
      storage: FakeStorage,
      referenceBucketColumns: Map<String, Set<String>> = mapOf(PROVIDER to setOf("bucket")),
      rankUserIdColumns: Map<String, String> = mapOf(rank.modelLine to "event_id"),
      maxFilesInParallel: Int = 1,
      checkSubmission: suspend (String, ImpressionScrubRequest, Any) -> Unit = { _, _, _ -> },
    ) =
      ImpressionScrubApp(
        "test-sub",
        queue,
        WorkItemsCoroutineStub(channel),
        WorkItemAttemptsCoroutineStub(channel),
        storage,
        storage,
        referenceBucketColumnsByProvider = referenceBucketColumns,
        rankUserIdColumnsByProvider = mapOf(PROVIDER to rankUserIdColumns),
        checkSubmission = checkSubmission,
        maxFilesInParallel = maxFilesInParallel,
      )
  }
}
