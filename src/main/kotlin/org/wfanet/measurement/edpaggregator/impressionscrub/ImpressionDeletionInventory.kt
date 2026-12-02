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

import java.time.LocalDate
import java.util.Arrays
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation

/** Joins paged object listings with raw impression registrations using bounded memory. */
class ImpressionDeletionInventory(
  private val objects: Objects,
  private val registrations: Registrations,
) {
  enum class View {
    LIVE,
    VERSIONED,
    SOFT_DELETED,
  }

  /** Each view must be ordered by object URI in Cloud Storage name order. */
  fun interface Objects {
    fun list(view: View): Iterator<ListedGeneration>
  }

  interface Registrations {
    fun list(uris: List<String> = emptyList()): Flow<Registration>
  }

  data class ListedGeneration(val uri: String, val generation: Long, val sizeBytes: Long)

  data class Registration(val uri: String, val generation: Long, val eventDate: LocalDate)

  /**
   * Collect to completion before making the result visible to any workers. The final registration
   * scan catches dangling registrations, including URIs outside the configured storage namespace.
   * The caller must repeat the comparison under its publication fence before changing files.
   */
  fun list(): Flow<ImpressionScrubFileFamily> = flow {
    val live = Cursor(objects.list(View.LIVE))
    val versioned = Cursor(objects.list(View.VERSIONED))
    val softDeleted = Cursor(objects.list(View.SOFT_DELETED))
    val pending = ArrayList<ImpressionScrubFileFamily>(LOOKUP_SIZE)
    var matched = 0L

    suspend fun flush() {
      val dates = mutableMapOf<String, LocalDate>()
      val families = pending.associateBy { it.uri }
      registrations.list(families.keys.toList()).collect { entry ->
        val family = checkNotNull(families[entry.uri]) { "Unexpected impression registration" }
        checkNotNull(family.live) { "Registered impression has no live generation" }
        check(
          family.live.number == entry.generation ||
            family.archived.any { it.number == entry.generation && !it.isSoftDeleted }
        ) {
          "A registered impression generation is missing"
        }
        if (family.live.number == entry.generation) {
          val previous = dates.putIfAbsent(entry.uri, entry.eventDate)
          check(previous == null || previous == entry.eventDate) {
            "Registrations for the same generation disagree on the event date"
          }
        }
        matched++
      }
      for (family in pending) {
        val eventDate = dates[family.uri]
        check(family.live == null || eventDate != null) {
          "A live impression is not registered at its current generation"
        }
        emit(family.copy(eventDate = eventDate))
      }
      pending.clear()
    }

    while (true) {
      currentCoroutineContext().ensureActive()
      val uri =
        listOfNotNull(live.uri, versioned.uri, softDeleted.uri).minWithOrNull(::compareUri) ?: break
      val liveEntries = live.consume(uri)
      check(liveEntries.size <= 1) { "Multiple live generations for one object" }
      val active = liveEntries.firstOrNull()?.toGeneration()
      val regular = versioned.consume(uri).map { it.toGeneration() }
      check(active == null || active in regular) { "The live impression changed during listing" }
      val archived =
        regular.filter { it.number != active?.number } +
          softDeleted.consume(uri).map { it.toGeneration(isSoftDeleted = true) }
      pending += ImpressionScrubFileFamily(uri, null, active, archived.sortedBy { it.number })
      if (pending.size == LOOKUP_SIZE) flush()
    }
    if (pending.isNotEmpty()) flush()

    var total = 0L
    registrations.list().collect { total++ }
    check(matched == total) { "Some raw impression registrations have no matching storage object" }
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

    private fun ListedGeneration.toGeneration(isSoftDeleted: Boolean = false) =
      Generation(generation, sizeBytes, isSoftDeleted)

    private fun compareUri(left: String, right: String): Int =
      if (left === right) 0
      else Arrays.compareUnsigned(left.encodeToByteArray(), right.encodeToByteArray())
  }
}
