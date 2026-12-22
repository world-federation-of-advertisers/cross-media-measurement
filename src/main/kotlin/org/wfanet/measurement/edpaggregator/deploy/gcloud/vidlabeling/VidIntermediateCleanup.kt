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

import io.opentelemetry.api.common.Attributes
import java.time.Duration
import java.time.Instant
import java.util.Base64
import java.util.concurrent.ThreadLocalRandom
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import org.wfanet.measurement.common.Instrumentation

data class IntermediatePartition(
  val bucket: String,
  val prefix: String,
  val start: String,
  val end: String,
)

data class IntermediateGeneration(val name: String, val generation: Long, val createdAt: Instant)

data class IntermediatePage(val objects: List<IntermediateGeneration>, val nextToken: String)

data class IntermediateCursor(val token: String, val generation: Long? = null)

data class RankCleanupPartition(
  val dataProvider: String,
  val bucket: String,
  val storageRoots: Set<String>,
) {
  init {
    require(bucket.isNotEmpty() && storageRoots.isNotEmpty())
    require(storageRoots.all { it == "gs://$bucket" || it.startsWith("gs://$bucket/") })
  }

  fun objectKey(uri: String): String? {
    if (storageRoots.none { uri.startsWith(it.trimEnd('/') + "/upload/") }) return null
    return uri.removePrefix("gs://$bucket/").takeIf { key ->
      key.split('/').none { it.isEmpty() || it == "." || it == ".." }
    }
  }
}

data class RankCleanupAttempt(
  val name: String,
  val snapshotUri: String,
  val dayOnlyUri: String,
  val cleanupReady: Boolean,
)

data class RankCleanupPage(val attempts: List<RankCleanupAttempt>, val nextToken: String)

interface VidIntermediateCleanupStore {
  fun findGeneration(bucket: String, key: String): IntermediateGeneration?

  fun loadCursor(id: String): IntermediateCursor

  fun saveCursor(id: String, old: IntermediateCursor, token: String)

  fun list(partition: IntermediatePartition, token: String, pageSize: Int): IntermediatePage

  fun delete(bucket: String, candidate: IntermediateGeneration): Boolean

  /** Submit the exact generations together. Missing results represent failed deletes. */
  fun deleteBatch(
    bucket: String,
    candidates: List<IntermediateGeneration>,
  ): Map<IntermediateGeneration, Boolean>
}

class InvalidIntermediateCursor : RuntimeException()

data class VidIntermediateOwner(
  val uploadId: String,
  val modelLineId: String,
  val kind: Kind,
  val runDigest: String?,
) {
  enum class Kind {
    SHARD,
    MERGED,
  }
}

data class VidIntermediateCleanupPolicy(
  val grace: Duration,
  val pageSize: Int,
  val maxPages: Int,
  val duration: Duration,
  val delete: Boolean,
) {
  init {
    require(grace > Duration.ZERO)
    require(pageSize in 1..1000)
    require(maxPages in 1..100)
    require(duration > Duration.ZERO && duration <= Duration.ofMinutes(5))
  }
}

/** Owns a bounded scan and calls the authoritative proof immediately before the exact delete. */
class VidIntermediateCleanup(
  private val store: VidIntermediateCleanupStore,
  private val policy: VidIntermediateCleanupPolicy,
  private val authorize: suspend (String, List<Candidate>) -> Set<IntermediateGeneration>,
  private val clock: () -> Instant = Instant::now,
  private val monotonicTime: () -> Long = System::nanoTime,
) {
  data class Candidate(val generation: IntermediateGeneration, val owner: VidIntermediateOwner)

  suspend fun reconcile(
    partitions: List<IntermediatePartition>,
    rankPartitions: List<RankCleanupPartition> = emptyList(),
    markRankCleaned: suspend (RankCleanupPartition, String) -> Unit = { _, _ ->
      error("Rank publication cleanup acknowledgment is not configured")
    },
    listExpiredRanks: suspend (RankCleanupPartition, String, Int) -> RankCleanupPage = { _, _, _ ->
      error("Rank publication attempt lookup is not configured")
    },
  ) {
    val ordered =
      buildList<suspend (Long) -> Unit> {
        for (rank in
          rankPartitions.distinct().sortedWith(compareBy({ it.dataProvider }, { it.bucket }))) {
          add { deadline -> visitRanks(rank, deadline, listExpiredRanks, markRankCleaned) }
        }
        for (partition in
          partitions.distinct().sortedWith(compareBy({ it.bucket }, { it.prefix }, { it.start }))) {
          add { deadline -> visit(partition, deadline) }
        }
      }
    if (ordered.isEmpty()) return
    val deadline = monotonicTime() + policy.duration.toNanos()
    val rotation =
      try {
        store.loadCursor("publication-rotation")
      } catch (e: CancellationException) {
        throw e
      } catch (_: Exception) {
        record("scan", "rotation_failed")
        null
      }
    val first =
      if (rotation == null) {
        ThreadLocalRandom.current().nextInt(ordered.size)
      } else Math.floorMod(rotation.token.toIntOrNull() ?: 0, ordered.size)
    var visited = 0
    for (offset in 0 until minOf(ordered.size, policy.maxPages)) {
      if (monotonicTime() - deadline >= 0) break
      try {
        ordered[(first + offset) % ordered.size](deadline)
      } catch (e: CancellationException) {
        throw e
      } catch (_: Exception) {
        // Storage and RPC errors may include object names or request payloads.
        record("scan", "partition_failed")
      }
      visited++
    }
    if (rotation != null && visited > 0) {
      try {
        store.saveCursor(
          "publication-rotation",
          rotation,
          ((first + visited) % ordered.size).toString(),
        )
      } catch (e: CancellationException) {
        throw e
      } catch (_: Exception) {
        record("scan", "rotation_failed")
      }
    }
  }

  private suspend fun visitRanks(
    partition: RankCleanupPartition,
    deadline: Long,
    listExpiredRanks: suspend (RankCleanupPartition, String, Int) -> RankCleanupPage,
    markRankCleaned: suspend (RankCleanupPartition, String) -> Unit,
  ) {
    val id =
      listOf("rank-publications", partition.dataProvider, partition.bucket).joinToString("\u0000")
    val cursor = store.loadCursor(id)
    val resume = Resume.decode(cursor.token)
    val size = minOf(policy.pageSize, 25)
    val page =
      try {
        listExpiredRanks(partition, resume.pageToken, size)
      } catch (e: InvalidIntermediateCursor) {
        store.saveCursor(id, cursor, "")
        record("rank", "cursor_reset")
        return
      }
    check(page.attempts.size <= size)
    val start = page.attempts.indexOfFirst { it.name == resume.name }.coerceAtLeast(0)
    for (attempt in page.attempts.drop(start)) {
      if (monotonicTime() - deadline >= 0) {
        store.saveCursor(id, cursor, Resume(resume.pageToken, attempt.name, null).encode())
        return
      }
      // The service's clock must confirm the fence before either object is inspected.
      if (!attempt.cleanupReady) {
        record("rank", "protected")
        continue
      }
      var bothClear = true
      for (uri in listOf(attempt.snapshotUri, attempt.dayOnlyUri)) {
        if (monotonicTime() - deadline >= 0) {
          store.saveCursor(id, cursor, Resume(resume.pageToken, attempt.name, null).encode())
          return
        }
        val key = partition.objectKey(uri)
        if (key == null) {
          bothClear = false
          record("rank", "protected")
          continue
        }
        try {
          val generation = store.findGeneration(partition.bucket, key)
          if (generation == null) {
            record("rank", "already_absent")
          } else if (generation.createdAt.plus(policy.grace).isAfter(clock())) {
            bothClear = false
            record("rank", "grace")
          } else if (!policy.delete) {
            bothClear = false
            record("rank", "eligible")
          } else {
            val deleted = store.delete(partition.bucket, generation)
            record("rank", if (deleted) "deleted" else "generation_changed")
            // Deleting a generation does not prove that the exact key has no other versions.
            if (
              monotonicTime() - deadline >= 0 || store.findGeneration(partition.bucket, key) != null
            )
              bothClear = false
          }
        } catch (e: CancellationException) {
          throw e
        } catch (_: Exception) {
          bothClear = false
          record("rank", "object_failed")
        }
      }
      if (policy.delete && bothClear && monotonicTime() - deadline < 0) {
        try {
          markRankCleaned(partition, attempt.name)
          record("rank", "cleaned")
        } catch (e: CancellationException) {
          throw e
        } catch (_: Exception) {
          record("rank", "acknowledgment_failed")
        }
      }
    }
    // An empty next token wraps around. Unacknowledged attempts are revisited.
    store.saveCursor(id, cursor, page.nextToken)
    record("rank", "page_completed")
  }

  private suspend fun visit(partition: IntermediatePartition, deadline: Long) {
    val id =
      listOf(partition.bucket, partition.prefix, partition.start, partition.end)
        .joinToString("\u0000")
    val cursor = store.loadCursor(id)
    val resume = Resume.decode(cursor.token)
    val page =
      try {
        store.list(partition, resume.pageToken, policy.pageSize)
      } catch (e: InvalidIntermediateCursor) {
        store.saveCursor(id, cursor, "")
        record("scan", "cursor_reset")
        return
      }
    check(page.objects.size <= policy.pageSize)
    // Resume at the first unprocessed object after a deadline. If another run changed the
    // page, replay it; a GCS token and generation preconditions make that safe.
    val startAt =
      page.objects
        .indexOfFirst { it.name == resume.name && it.generation == resume.generation }
        .coerceAtLeast(0)
    val candidates =
      page.objects.drop(startAt).mapNotNull { generation ->
        val owner =
          generation.name
            .takeIf { it.startsWith(partition.prefix) }
            ?.removePrefix(partition.prefix)
            ?.let(::parseOwner) ?: return@mapNotNull null
        if (generation.createdAt.plus(policy.grace).isAfter(clock())) {
          record(owner.kind.name.lowercase(), "grace")
          return@mapNotNull null
        }
        Candidate(generation, owner)
      }
    fun saveResume(candidate: Candidate) {
      val generation = candidate.generation
      store.saveCursor(
        id,
        cursor,
        Resume(resume.pageToken, generation.name, generation.generation).encode(),
      )
    }
    var first = 0
    while (first < candidates.size) {
      val owner = candidates[first].owner
      // GCS orders each page by name, so one upload/model-line prefix is contiguous.
      var end = first + 1
      while (end < candidates.size && end - first < MAX_GROUP_SIZE) {
        val next = candidates[end].owner
        if (next.uploadId != owner.uploadId || next.modelLineId != owner.modelLineId) break
        end++
      }
      if (monotonicTime() - deadline >= 0) {
        saveResume(candidates[first])
        return
      }
      val group = candidates.subList(first, end)
      val eligible =
        try {
          authorize(partition.bucket, group)
        } catch (e: CancellationException) {
          throw e
        } catch (_: Exception) {
          // A failed proof never authorizes deletion. Revisit on the next full traversal.
          group.forEach { record(it.owner.kind.name.lowercase(), "object_failed") }
          first = end
          continue
        }
      if (policy.delete && eligible.isNotEmpty()) {
        if (monotonicTime() - deadline >= 0) {
          saveResume(group.first())
          return
        }
        // Submit the whole Phase-0 group directly after its fresh healing read. A slow
        // individual delete must not delay dispatch of another object on the same proof.
        val results =
          try {
            store.deleteBatch(
              partition.bucket,
              group.map { it.generation }.filter { it in eligible },
            )
          } catch (e: CancellationException) {
            throw e
          } catch (_: Exception) {
            emptyMap()
          }
        for (candidate in group) {
          val outcome =
            when {
              candidate.generation !in eligible -> "protected"
              results[candidate.generation] == true -> "deleted"
              results[candidate.generation] == false -> "already_absent"
              else -> "object_failed"
            }
          record(candidate.owner.kind.name.lowercase(), outcome)
        }
        first = end
        continue
      }
      for (candidate in group) {
        if (monotonicTime() - deadline >= 0) {
          saveResume(candidate)
          return
        }
        record(
          candidate.owner.kind.name.lowercase(),
          if (candidate.generation in eligible) "eligible" else "protected",
        )
      }
      first = end
    }
    store.saveCursor(id, cursor, page.nextToken)
    record("scan", "page_completed")
  }

  private data class Resume(val pageToken: String, val name: String?, val generation: Long?) {
    fun encode(): String {
      val encodedName =
        Base64.getUrlEncoder().encodeToString(checkNotNull(name).toByteArray(Charsets.UTF_8))
      return "resume:$generation:$encodedName:$pageToken"
    }

    companion object {

      fun decode(value: String): Resume {
        if (!value.startsWith("resume:")) return Resume(value, null, null)
        val parts = value.split(':', limit = 4)
        if (parts.size != 4) return Resume("", null, null)
        val name =
          try {
            Base64.getUrlDecoder().decode(parts[2]).toString(Charsets.UTF_8)
          } catch (_: IllegalArgumentException) {
            return Resume("", null, null)
          }
        return Resume(parts[3], name, parts[1].toLongOrNull())
      }
    }
  }

  companion object {
    private const val MAX_GROUP_SIZE = 64
    private val meter = Instrumentation.openTelemetry.getMeter("edpa.vid_intermediate_cleanup")
    private val outcomes = meter.counterBuilder("edpa.vid_intermediate_cleanup.outcomes").build()
    private val logger = Logger.getLogger(VidIntermediateCleanup::class.java.name)
    private const val ID = "[A-Za-z0-9._-]+"
    private val shard =
      Regex(
        "upload/($ID)/modelLine/($ID)/shard/[0-9]+/subpoolOffset/-?[0-9]+(?:/attempt/[a-f0-9]{64})?"
      )
    private val merged =
      Regex(
        "upload/($ID)/modelLine/($ID)/(?:merged|merged-complete/([a-f0-9]{64}))/subpoolOffset/-?[0-9]+"
      )

    private fun parseOwner(relativeKey: String): VidIntermediateOwner? {
      shard.matchEntire(relativeKey)?.let {
        return VidIntermediateOwner(
          it.groupValues[1],
          it.groupValues[2],
          VidIntermediateOwner.Kind.SHARD,
          null,
        )
      }
      merged.matchEntire(relativeKey)?.let {
        return VidIntermediateOwner(
          it.groupValues[1],
          it.groupValues[2],
          VidIntermediateOwner.Kind.MERGED,
          it.groups[3]?.value,
        )
      }
      return null
    }

    private fun record(kind: String, outcome: String) {
      outcomes.add(1L, Attributes.builder().put("kind", kind).put("outcome", outcome).build())
      if (
        outcome == "partition_failed" || outcome == "cursor_reset" || outcome == "rotation_failed"
      ) {
        logger.warning("VID intermediate cleanup: $outcome")
      }
    }

    /** Covers the bucket-root and URI-shaped names written by Phase 0. */
    fun partitions(bucket: String): List<IntermediatePartition> =
      listOf("", "/", "gs://$bucket").flatMap { root -> partitions(bucket, root) }

    /** Exact lexical coverage, including older upload IDs outside the generated UUID layout. */
    fun partitions(bucket: String, root: String): List<IntermediatePartition> {
      val prefix = if (root.isEmpty()) "" else root.trimEnd('/') + "/"
      val start = prefix + "upload/"
      val boundaries =
        listOf(start) +
          "0123456789abcdef".map { start + "rawImpressionUpload-" + it } +
          listOf(prefix + "upload0")
      return boundaries.zipWithNext { lo, hi -> IntermediatePartition(bucket, prefix, lo, hi) }
    }
  }
}
