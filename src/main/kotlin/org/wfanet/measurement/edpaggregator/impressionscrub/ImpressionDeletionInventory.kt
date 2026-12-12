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

import io.opentelemetry.api.metrics.Meter
import java.time.Instant
import java.time.LocalDate
import java.util.Arrays
import java.util.logging.Logger
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.produceIn
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation

/** Joins paged object listings with raw impression registrations using bounded memory. */
class ImpressionDeletionInventory(
  private val objects: Objects,
  private val registrations: Registrations,
  meter: Meter = Instrumentation.meter,
) {
  private val unregisteredLiveFiles by lazy {
    meter
      .counterBuilder("edpa.impression_deletion.unregistered_live_raw_files")
      .setDescription(
        "Live raw files with no Metadata Storage registration observed during deletion inventory"
      )
      .setUnit("{file}")
      .build()
  }

  private val unregisteredArchiveOnlyFiles by lazy {
    meter
      .counterBuilder("edpa.impression_deletion.unregistered_archive_only_raw_files")
      .setDescription(
        "Archive-only raw files with no Metadata Storage registration observed during deletion inventory"
      )
      .setUnit("{file}")
      .build()
  }

  enum class View {
    LIVE,
    VERSIONED,
    SOFT_DELETED,
  }

  fun interface Objects {
    /** Lists generations in name order, from [startUri] inclusive to [endUri] exclusive. */
    fun list(view: View, startUri: String?, endUri: String?): Iterator<ListedGeneration>
  }

  interface Registrations {
    fun list(uris: List<String> = emptyList()): Flow<Registration>
  }

  data class ListedGeneration(
    val uri: String,
    val generation: Long,
    val sizeBytes: Long,
    val createdAt: Instant? = null,
  )

  data class Registration(
    val uri: String,
    val generation: Long,
    val eventDate: LocalDate,
    val registeredAt: Instant? = null,
    val sourceCreatedAt: Instant? = null,
  )

  private data class PendingFamily(
    val uri: String,
    val actualLive: ListedGeneration?,
    val archivedInScope: List<Generation>,
    val newerArchiveGenerations: Set<Long>,
  )

  private data class ListedFamily(
    val uri: String,
    val live: List<ListedGeneration>,
    val versioned: List<ListedGeneration>,
    val softDeleted: List<ListedGeneration>,
  )

  /**
   * Collect to completion before making the result visible to any workers. The final registration
   * scan catches dangling registrations, including URIs outside the configured storage namespace.
   * The caller must repeat the comparison under its publication fence before changing files.
   */
  fun list(
    cutoff: Instant? = null,
    alreadyMatched: (ScrubObjectVersion) -> Boolean = { false },
  ): Flow<ImpressionScrubFileFamily> = flow {
    fun newer(time: Instant?) = cutoff != null && time?.isAfter(cutoff) == true
    val pending = ArrayList<PendingFamily>(LOOKUP_SIZE)
    var matched = 0L
    var archiveOnlyWithoutRegistration = 0L

    suspend fun flush() {
      val dates = mutableMapOf<String, LocalDate>()
      val pins = mutableMapOf<String, MutableSet<Long>>()
      val families = pending.associateBy { it.uri }
      // An older registered generation still counts as a registration for this name.
      val unregisteredUris = families.keys.toMutableSet()
      registrations.list(families.keys.toList()).collect { entry ->
        val family = checkNotNull(families[entry.uri]) { "Unexpected impression registration" }
        unregisteredUris.remove(entry.uri)
        val live = family.actualLive
        val archived = family.archivedInScope.firstOrNull { it.number == entry.generation }
        when {
          live != null && live.generation == entry.generation -> {
            if (!newer(live.createdAt)) {
              val previous = dates.putIfAbsent(entry.uri, entry.eventDate)
              check(previous == null || previous == entry.eventDate) {
                "Registrations for the same generation disagree on the event date"
              }
            }
          }
          archived != null -> {
            check(!archived.isSoftDeleted) { "A registered impression generation is soft-deleted" }
            pins.getOrPut(entry.uri) { mutableSetOf() }.add(entry.generation)
          }
          entry.generation in family.newerArchiveGenerations -> Unit
          // A clean upload can register or change while the lists are being read.
          // Only use its registration timestamp when GCS did not list the exact generation.
          newer(entry.sourceCreatedAt) -> return@collect
          else -> error("A registered impression generation is missing")
        }
        if (
          !newer(entry.registeredAt) &&
            !alreadyMatched(ScrubObjectVersion(entry.uri, entry.generation))
        ) {
          matched++
        }
      }
      var liveWithoutRegistration = 0L
      for (uri in unregisteredUris) {
        val family = families.getValue(uri)
        val live = family.actualLive?.takeUnless { newer(it.createdAt) }
        if (live == null) {
          if (family.archivedInScope.isEmpty()) continue
          archiveOnlyWithoutRegistration++
          for (archive in family.archivedInScope) {
            logger.info {
              "Unregistered archive-only raw file: uri=$uri generation=${archive.number} " +
                "soft_deleted=${archive.isSoftDeleted}"
            }
          }
        } else {
          liveWithoutRegistration++
          logger.warning { "Unregistered live raw file: uri=$uri generation=${live.generation}" }
        }
      }
      if (liveWithoutRegistration > 0) {
        unregisteredLiveFiles.add(liveWithoutRegistration)
        logger.warning(
          "Deletion inventory found $liveWithoutRegistration live raw files with no Metadata Storage registration"
        )
      }
      for (family in pending) {
        val inScopeLive = family.actualLive?.takeUnless { newer(it.createdAt) }?.toGeneration()
        if (inScopeLive == null && family.archivedInScope.isEmpty()) continue
        val eventDate = dates[family.uri]
        check(inScopeLive == null || eventDate != null) {
          "A live impression is not registered at its current generation"
        }
        emit(
          ImpressionScrubFileFamily(
            family.uri,
            eventDate,
            inScopeLive,
            family.archivedInScope,
            pins[family.uri].orEmpty(),
          )
        )
      }
      pending.clear()
    }

    try {
      listGenerationFamilies().collect { family ->
        val uri = family.uri
        val liveEntries = family.live
        check(liveEntries.size <= 1) { "Multiple live generations for one object" }
        val active = liveEntries.firstOrNull()
        val regular = family.versioned
        check(
          active == null ||
            newer(active.createdAt) ||
            regular.any { it.generation == active.generation }
        ) {
          "The live impression changed during listing"
        }
        val archives = regular.filter { it.generation != active?.generation }
        val (newerArchives, inScopeArchives) = archives.partition { newer(it.createdAt) }
        val (newerSoftDeleted, inScopeSoftDeleted) =
          family.softDeleted.partition { newer(it.createdAt) }
        val archived =
          inScopeArchives.map { it.toGeneration() } +
            inScopeSoftDeleted.map { it.toGeneration(isSoftDeleted = true) }
        pending +=
          PendingFamily(
            uri,
            active,
            archived.sortedBy { it.number },
            (newerArchives + newerSoftDeleted).mapTo(mutableSetOf()) { it.generation },
          )
        if (pending.size == LOOKUP_SIZE) flush()
      }
      if (pending.isNotEmpty()) flush()

      var total = 0L
      // New, unrelated registrations can appear while the worker lists Cloud Storage.
      // Reconcile only the stable registration population from admission time.
      registrations.list().collect { if (!newer(it.registeredAt)) total++ }
      check(matched == total) {
        "Some raw impression registrations have no matching storage object"
      }
    } finally {
      if (archiveOnlyWithoutRegistration > 0) {
        unregisteredArchiveOnlyFiles.add(archiveOnlyWithoutRegistration)
        logger.info(
          "Deletion inventory found $archiveOnlyWithoutRegistration archive-only raw files with no Metadata Storage registration"
        )
      }
    }
  }

  private fun listGenerationFamilies(): Flow<ListedFamily> = flow {
    val live = Cursor(objects.list(View.LIVE, null, null))
    val versioned = Cursor(objects.list(View.VERSIONED, null, null))
    var startUri: String? = null
    do {
      val versionedRange = ArrayDeque<List<ListedGeneration>>()
      while (versionedRange.size < VERSIONED_RANGE_SIZE) {
        currentCoroutineContext().ensureActive()
        val uri = versioned.uri ?: break
        versionedRange.addLast(versioned.consume(uri))
      }
      val endUri = versioned.uri
      // Read the whole versioned range first. A generation removed by lifecycle management
      // during this scan is either seen there or in the subsequent soft-deleted listing.
      val softDeleted = Cursor(objects.list(View.SOFT_DELETED, startUri, endUri))
      while (true) {
        currentCoroutineContext().ensureActive()
        val versionedUri = versionedRange.firstOrNull()?.first()?.uri
        val liveUri = live.uri?.takeIf { endUri == null || compareUri(it, endUri) < 0 }
        val uri =
          listOfNotNull(liveUri, versionedUri, softDeleted.uri).minWithOrNull(::compareUri) ?: break
        check(startUri == null || compareUri(uri, startUri) >= 0) { "Object preceding range" }
        check(endUri == null || compareUri(uri, endUri) < 0) { "Object beyond range" }

        val soft = softDeleted.consume(uri)
        val regular = if (uri == versionedUri) versionedRange.removeFirst() else emptyList()
        // Lifecycle can move a generation after the versioned listing saw it. Its newer storage
        // state is the soft-deleted one.
        val softGenerations = soft.mapTo(mutableSetOf()) { it.generation }
        emit(
          ListedFamily(
            uri,
            live.consume(uri),
            regular.filterNot { it.generation in softGenerations },
            soft,
          )
        )
      }
      startUri = endUri
    } while (startUri != null)
  }

  private class Cursor(private val entries: Iterator<ListedGeneration>) {
    private var entry: ListedGeneration? = advance(null)
    val uri: String?
      get() = entry?.uri

    fun consume(uri: String): List<ListedGeneration> = buildList {
      while (entry?.uri == uri) {
        add(checkNotNull(entry))
        entry = advance(uri)
      }
    }

    private fun advance(previous: String?): ListedGeneration? {
      if (!entries.hasNext()) return null
      val next = entries.next()
      check(previous == null || compareUri(previous, next.uri) <= 0) {
        "Raw object listing is out of name order"
      }
      return next
    }
  }

  companion object {
    private const val LOOKUP_SIZE = 500
    private const val VERSIONED_RANGE_SIZE = 1_000
    private val logger = Logger.getLogger(ImpressionDeletionInventory::class.java.name)

    private fun ListedGeneration.toGeneration(isSoftDeleted: Boolean = false) =
      Generation(generation, sizeBytes, isSoftDeleted)

    internal fun compareUri(left: String, right: String): Int =
      if (left === right) 0
      else Arrays.compareUnsigned(left.encodeToByteArray(), right.encodeToByteArray())
  }
}

/** A generation added or promoted to live after the plan was staged. */
data class UnstagedImpressionGeneration(
  val original: ScrubObjectVersion,
  val archived: Boolean,
  val softDeleted: Boolean,
)

/**
 * Compares two ordered inventories in bounded memory. Entries that disappeared are not emitted;
 * publishing an earlier staged replacement still needs an exact destination-generation check.
 *
 * A previously archived generation promoted to live must be validated under the stricter live
 * Parquet schema. A previously live generation that later became noncurrent can use the same
 * sanitized replacement.
 */
fun Flow<ImpressionScrubFileFamily>.unstagedImpressionGenerations(
  current: Flow<ImpressionScrubFileFamily>
): Flow<UnstagedImpressionGeneration> = flow {
  joinDeletionInventory(this@unstagedImpressionGenerations, current) { it.uri }
    .collect { (before, now) ->
      val live = now.live
      val stagedLive = before?.live
      // A sealed inventory may omit the sizes used for planning.
      if (live != null && live.number != stagedLive?.number) {
        emit(UnstagedImpressionGeneration(ScrubObjectVersion(now.uri, live.number), false, false))
      }
      val stagedArchives = before?.archived.orEmpty().associateBy { it.number }
      for (archived in now.archived) {
        val staged =
          stagedArchives[archived.number] ?: stagedLive?.takeIf { it.number == archived.number }
        if (staged?.isSoftDeleted != archived.isSoftDeleted) {
          emit(
            UnstagedImpressionGeneration(
              ScrubObjectVersion(now.uri, archived.number),
              true,
              archived.isSoftDeleted,
            )
          )
        }
      }
    }
}

/** Joins a previously recorded value, if any, to each current family in object name order. */
@OptIn(ExperimentalCoroutinesApi::class)
fun <T : Any> joinDeletionInventory(
  baseline: Flow<T>,
  current: Flow<ImpressionScrubFileFamily>,
  onMissing: suspend (T) -> Unit = {},
  uri: (T) -> String,
): Flow<Pair<T?, ImpressionScrubFileFamily>> = flow {
  coroutineScope {
    val prior = FileFamilyCursor(baseline.buffer(0).produceIn(this), uri)
    val fresh = FileFamilyCursor(current.buffer(0).produceIn(this)) { it.uri }
    var before = prior.next()
    var now = fresh.next()
    while (now != null) {
      while (before != null && ImpressionDeletionInventory.compareUri(uri(before), now.uri) < 0) {
        onMissing(before)
        before = prior.next()
      }
      val matched = if (before != null && uri(before) == now.uri) before else null
      emit(matched to now)
      if (matched != null) before = prior.next()
      now = fresh.next()
    }
    while (before != null) {
      onMissing(before)
      before = prior.next()
    }
  }
}

private class FileFamilyCursor<T : Any>(
  private val channel: ReceiveChannel<T>,
  private val uri: (T) -> String,
) {
  private var last: String? = null

  suspend fun next(): T? {
    val received = channel.receiveCatching()
    received.exceptionOrNull()?.let { throw it }
    val entry = received.getOrNull() ?: return null
    val previous = last
    val name = uri(entry)
    check(previous == null || ImpressionDeletionInventory.compareUri(previous, name) < 0) {
      "The deletion inventory must be strictly ordered by object name"
    }
    last = name
    return entry
  }
}
