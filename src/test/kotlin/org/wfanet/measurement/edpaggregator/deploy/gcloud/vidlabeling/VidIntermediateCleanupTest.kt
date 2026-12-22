// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.common.truth.Truth.assertThat
import java.time.Duration
import java.time.Instant
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.rawimpressions.SubpoolFingerprintsStore

class VidIntermediateCleanupTest {
  private val old = NOW.minus(Duration.ofDays(8))

  @Test
  fun phase0SurvivesRetryAndTheInterruptedHandoffIsEventuallyReaped() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val shard = IntermediateGeneration("upload/u1/modelLine/ml1/shard/0/subpoolOffset/7", 1, old)
      val merge = IntermediateGeneration("upload/u1/modelLine/ml1/merged/subpoolOffset/7", 2, old)
      val currentRank =
        IntermediateGeneration(
          "upload/u1/modelLine/ml1/snapshot/subpoolOffset/7/attempt/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
          3,
          old,
        )
      store.pages[one to ""] = IntermediatePage(listOf(shard, merge, currentRank), "")
      var completed = false
      fun sweep() =
        VidIntermediateCleanup(
          store,
          policy,
          { _, group -> group.filter { completed }.map { it.generation }.toSet() },
          clock = { NOW },
        )
      sweep().reconcile(listOf(one))
      assertThat(store.deletes).isEmpty()
      completed = true
      sweep().reconcile(listOf(one))
      sweep().reconcile(listOf(one))
      assertThat(store.deletes).containsExactly(shard, merge)
    }

  @Test
  fun scheduledPartitionsCoverTheKeysWrittenByPhase0() =
    runBlocking<Unit> {
      val bucket = "data"
      val root = "gs://$bucket"
      val upload = "dataProviders/p/rawImpressionUploads/u1"
      val modelLine = "modelProviders/mp/modelSuites/ms/modelLines/ml1"
      val shard =
        IntermediateGeneration(
          SubpoolFingerprintsStore.shardSubpoolKey(root, upload, modelLine, 0, 7),
          1,
          old,
        )
      val merged =
        IntermediateGeneration(
          SubpoolFingerprintsStore.mergedSubpoolKey(root, upload, modelLine, 7),
          2,
          old,
        )
      val partitions = VidIntermediateCleanup.partitions(bucket)
      val partition = partitions.single { shard.name >= it.start && shard.name < it.end }
      val store = MemoryStore()
      store.pages[partition to ""] = IntermediatePage(listOf(shard, merged), "")
      val proved = mutableListOf<VidIntermediateOwner>()
      VidIntermediateCleanup(
          store,
          policy.copy(maxPages = 100),
          { _, group ->
            proved += group.map { it.owner }
            group.map { it.generation }.toSet()
          },
          clock = { NOW },
        )
        .reconcile(partitions)
      assertThat(proved.map { it.kind })
        .containsExactly(VidIntermediateOwner.Kind.SHARD, VidIntermediateOwner.Kind.MERGED)
      assertThat(proved.map { it.uploadId to it.modelLineId })
        .containsExactly("u1" to "ml1", "u1" to "ml1")
      assertThat(store.deletes).containsExactly(shard, merged)
    }

  @Test
  fun restartResumesEachPartitionAndDoesNotLoseACompletedPage() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val shard = IntermediateGeneration("upload/u1/modelLine/ml1/shard/0/subpoolOffset/7", 1, old)
      store.pages[one to ""] = IntermediatePage(listOf(shard), "next")
      store.pages[one to "next"] = IntermediatePage(emptyList(), "tail")
      store.failed = two
      val first =
        VidIntermediateCleanup(
          store,
          policy,
          { _, group -> group.map { it.generation }.toSet() },
          clock = { NOW },
        )
      first.reconcile(listOf(one, two))
      store.failed = null
      val restarted =
        VidIntermediateCleanup(
          store,
          policy,
          { _, group -> group.map { it.generation }.toSet() },
          clock = { NOW },
        )
      restarted.reconcile(listOf(one, two))
      assertThat(store.requests)
        .containsExactly(one to "", two to "", one to "next", two to "")
        .inOrder()
      assertThat(store.deletes).containsExactly(shard)
    }

  @Test
  fun reportOnlyNeverDeletesAndGraceDefersNewGenerations() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val oldShard =
        IntermediateGeneration("upload/u1/modelLine/ml1/shard/0/subpoolOffset/7", 1, old)
      val youngShard = oldShard.copy(generation = 2, createdAt = NOW)
      store.pages[one to ""] = IntermediatePage(listOf(oldShard, youngShard), "")
      val checked = mutableListOf<IntermediateGeneration>()
      VidIntermediateCleanup(
          store,
          policy.copy(delete = false),
          { _, group -> group.map { it.generation }.also { checked += it }.toSet() },
          clock = { NOW },
        )
        .reconcile(listOf(one))
      assertThat(checked).containsExactly(oldShard)
      assertThat(store.deletes).isEmpty()
    }

  @Test
  fun interruptedPageResumesAtTheNextObjectInTheBucketRoot() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val first = IntermediateGeneration("/upload/u1/modelLine/ml1/shard/0/subpoolOffset/7", 1, old)
      val second = first.copy(name = "/upload/u2/modelLine/ml1/merged/subpoolOffset/7")
      val partition =
        VidIntermediateCleanup.partitions("data", root = "/").single {
          first.name >= it.start && first.name < it.end
        }
      store.pages[partition to ""] = IntermediatePage(listOf(first, second), "next")
      var tick = 0L
      val checked = mutableListOf<IntermediateGeneration>()
      fun reconciler() =
        VidIntermediateCleanup(
          store,
          policy,
          { _, group -> group.map { it.generation }.also { checked += it }.toSet() },
          clock = { NOW },
          monotonicTime = { tick },
        )
      store.afterDelete = { tick += Duration.ofMinutes(1).toNanos() }
      reconciler().reconcile(listOf(partition))
      assertThat(checked).containsExactly(first)
      reconciler().reconcile(listOf(partition))
      assertThat(checked).containsExactly(first, second).inOrder()
      assertThat(store.deletes).containsExactly(first, second)
    }

  @Test
  fun failedObjectDoesNotPreventLaterCleanupAndIsRetriedOnTheNextPass() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val first = IntermediateGeneration("upload/u1/modelLine/ml1/shard/0/subpoolOffset/7", 1, old)
      val second = first.copy(name = "upload/u2/modelLine/ml1/merged/subpoolOffset/7")
      store.pages[one to ""] = IntermediatePage(listOf(first, second), "")
      var fail = true
      val reconciler =
        VidIntermediateCleanup(
          store,
          policy,
          { _, group ->
            if (fail && group.first().generation == first) error("metadata not available")
            group.map { it.generation }.toSet()
          },
          clock = { NOW },
        )
      reconciler.reconcile(listOf(one))
      assertThat(store.deletes).containsExactly(second)
      fail = false
      reconciler.reconcile(listOf(one))
      assertThat(store.deletes).containsExactly(first, second)
    }

  @Test
  fun rankPagesAdvancePastUnfencedAttemptsWithoutListingTheBucket() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val rank = RankCleanupPartition("dataProviders/dp", "a", setOf("gs://a/ranks"))
      val first = IntermediateGeneration("ranks/upload/u/snapshot/opaque-a", 1, old)
      val dayOnly = IntermediateGeneration("ranks/upload/u/dayOnly/opaque-a", 2, old)
      store.heads[first.name] = first
      store.heads[dayOnly.name] = dayOnly
      val pageTokens = mutableListOf<String>()
      suspend fun sweep(delete: Boolean) {
        VidIntermediateCleanup(
            store,
            policy.copy(delete = delete),
            { _, _ -> emptySet() },
            clock = { NOW },
          )
          .reconcile(emptyList(), listOf(rank)) { _, token, _ ->
            pageTokens += token
            when (token) {
              "" ->
                RankCleanupPage(
                  listOf(
                    RankCleanupAttempt(
                      "unfenced",
                      "gs://a/ranks/upload/unfenced/snapshot/opaque",
                      "gs://a/ranks/upload/unfenced/dayOnly/opaque",
                      cleanupReady = false,
                    ),
                    RankCleanupAttempt(
                      "first",
                      "gs://a/${first.name}",
                      "gs://a/${dayOnly.name}",
                      cleanupReady = true,
                    ),
                  ),
                  "second",
                )
              else ->
                RankCleanupPage(
                  listOf(
                    RankCleanupAttempt(
                      "foreign",
                      "gs://a/ranks-unowned/upload/foreign",
                      "gs://a/ranks-unowned/upload/another",
                      cleanupReady = true,
                    )
                  ),
                  "",
                )
            }
          }
      }
      sweep(false)
      assertThat(store.lookups).containsExactly(first.name, dayOnly.name)
      assertThat(store.deletes).isEmpty()
      sweep(true)
      assertThat(store.lookups).containsExactly(first.name, dayOnly.name)
      sweep(true)
      assertThat(pageTokens).containsExactly("", "second", "").inOrder()
      assertThat(store.deletes).containsExactly(first, dayOnly)
      assertThat(store.requests).isEmpty()
    }

  @Test
  fun invalidRankCheckpointIsClearedSoNextInvocationStartsOver() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val rank = RankCleanupPartition("dataProviders/dp", "a", setOf("gs://a"))
      val objectMetadata = IntermediateGeneration("upload/u/snapshot/opaque", 1, old)
      store.heads[objectMetadata.name] = objectMetadata
      val requests = mutableListOf<String>()
      var issueInvalidToken = true

      suspend fun sweep() {
        VidIntermediateCleanup(store, policy, { _, _ -> emptySet() }, clock = { NOW }).reconcile(
          emptyList(),
          listOf(rank),
        ) { _, token, _ ->
          requests += token
          when {
            token.isNotEmpty() -> throw InvalidIntermediateCursor()
            issueInvalidToken -> RankCleanupPage(emptyList(), "invalid")
            else ->
              RankCleanupPage(
                listOf(
                  RankCleanupAttempt(
                    "one",
                    "gs://a/${objectMetadata.name}",
                    "gs://a/upload/u/dayOnly/opaque",
                    cleanupReady = true,
                  )
                ),
                "",
              )
          }
        }
      }

      sweep()
      issueInvalidToken = false
      sweep()
      assertThat(store.deletes).isEmpty()
      sweep()
      assertThat(requests).containsExactly("", "invalid", "").inOrder()
      assertThat(store.deletes).containsExactly(objectMetadata)
    }

  @Test
  fun rankAcknowledgmentWaitsForFenceAndBothExactKeysAndNeverWritesInReportMode() =
    runBlocking<Unit> {
      val store = MemoryStore()
      val partition = RankCleanupPartition("dataProviders/dp", "a", setOf("gs://a"))
      val snapshot = IntermediateGeneration("upload/u/snapshot/attempt", 1, old)
      val day = IntermediateGeneration("upload/u/dayOnly/attempt", 2, old)
      val attempt =
        RankCleanupAttempt(
          "attempt",
          "gs://a/${snapshot.name}",
          "gs://a/${day.name}",
          cleanupReady = false,
        )
      val cleaned = mutableListOf<String>()
      var ready = false
      suspend fun sweep(delete: Boolean, storage: VidIntermediateCleanupStore = store) {
        VidIntermediateCleanup(
            storage,
            policy.copy(delete = delete),
            { _, _ -> emptySet() },
            // A fast monitor clock is not authoritatively past the upload fence.
            clock = { NOW.plusSeconds(60) },
          )
          .reconcile(
            emptyList(),
            listOf(partition),
            markRankCleaned = { _, name -> cleaned += name },
          ) { _, _, _ ->
            RankCleanupPage(listOf(attempt.copy(cleanupReady = ready)), "")
          }
      }
      store.heads[day.name] = day
      sweep(delete = true)
      assertThat(store.deletes).isEmpty()
      sweep(delete = false)
      assertThat(store.lookups).isEmpty()
      assertThat(cleaned).isEmpty()

      ready = true
      sweep(delete = false)
      assertThat(store.lookups).containsExactly(snapshot.name, day.name)
      assertThat(cleaned).isEmpty()
      assertThat(store.deletes).isEmpty()
      val replacement = day.copy(generation = 3)
      val guarded =
        object : VidIntermediateCleanupStore by store {
          override fun delete(bucket: String, candidate: IntermediateGeneration): Boolean {
            store.delete(bucket, candidate)
            store.heads[day.name] = replacement
            return true
          }
        }
      sweep(delete = true, storage = guarded)
      assertThat(cleaned).isEmpty()
      assertThat(store.deletes).containsExactly(day)
      assertThat(store.heads[day.name]).isEqualTo(replacement)
      store.heads.clear()
      sweep(delete = true)
      assertThat(cleaned).containsExactly(attempt.name)
    }

  private class MemoryStore : VidIntermediateCleanupStore {
    val cursors = mutableMapOf<String, IntermediateCursor>()
    val pages = mutableMapOf<Pair<IntermediatePartition, String>, IntermediatePage>()
    val heads = mutableMapOf<String, IntermediateGeneration>()
    val lookups = mutableListOf<String>()
    val requests = mutableListOf<Pair<IntermediatePartition, String>>()
    val deletes = mutableSetOf<IntermediateGeneration>()
    var failed: IntermediatePartition? = null
    var afterDelete: () -> Unit = {}

    override fun findGeneration(bucket: String, key: String): IntermediateGeneration? {
      lookups += key
      return heads[key]
    }

    override fun loadCursor(id: String) = cursors[id] ?: IntermediateCursor("")

    override fun saveCursor(id: String, old: IntermediateCursor, token: String) {
      check(loadCursor(id) == old)
      cursors[id] = IntermediateCursor(token, (old.generation ?: 0) + 1)
    }

    override fun list(
      partition: IntermediatePartition,
      token: String,
      pageSize: Int,
    ): IntermediatePage {
      requests += partition to token
      check(partition != failed)
      return pages[partition to token] ?: IntermediatePage(emptyList(), "")
    }

    override fun deleteBatch(
      bucket: String,
      candidates: List<IntermediateGeneration>,
    ): Map<IntermediateGeneration, Boolean> = candidates.associateWith { delete(bucket, it) }

    override fun delete(bucket: String, candidate: IntermediateGeneration): Boolean =
      deletes.add(candidate).also { afterDelete() }
  }

  companion object {
    private val NOW = Instant.parse("2026-12-11T09:00:00Z")
    private val one = IntermediatePartition("a", "", "upload/", "upload0")
    private val two = one.copy(bucket = "b")
    private val policy =
      VidIntermediateCleanupPolicy(Duration.ofDays(7), 5, 2, Duration.ofMinutes(1), true)
  }
}
