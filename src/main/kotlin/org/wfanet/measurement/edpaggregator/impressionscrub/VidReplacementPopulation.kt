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

import java.security.SecureRandom
import kotlin.random.Random
import kotlin.random.asKotlinRandom
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.PopulationSpecValidator

/** The exact subpopulations for one model line, as defined by its labeling PopulationSpec. */
class VidReplacementPopulation(
  populationSpec: PopulationSpec,
  private val random: Random = SecureRandom().asKotlinRandom(),
) {
  init {
    PopulationSpecValidator.validateVidRangesList(populationSpec).getOrThrow()
  }

  private data class PopulationRange(val vids: LongRange, val subpopulationIndex: Int)

  private val rangesBySubpopulation =
    populationSpec.subpopulationsList.map { subpopulation ->
      subpopulation.vidRangesList.map { it.startVid..it.endVidInclusive }.sortedBy { it.first }
    }
  private val rangesByVid =
    rangesBySubpopulation
      .flatMapIndexed { index, ranges -> ranges.map { PopulationRange(it, index) } }
      .sortedBy { it.vids.first }

  init {
    require(rangesByVid.isNotEmpty()) { "The scrub model line PopulationSpec has no VID ranges" }
  }

  /** Prepares to sample with replacement, excluding every VID in this request. */
  fun excluding(vids: Set<Long>): Replacements {
    val deletions = vids.toSet()
    val deletedBySubpopulation = mutableMapOf<Int, MutableList<Long>>()
    for (vid in deletions) {
      val index = subpopulationIndex(vid) ?: continue
      deletedBySubpopulation.getOrPut(index) { mutableListOf() }.add(vid)
    }
    val eligible =
      deletedBySubpopulation.mapValues { (index, deleted) ->
        deleted.sort()
        EligibleVids(rangesBySubpopulation[index], deleted.iterator())
      }
    return Replacements(deletions) { vid ->
      val index =
        checkNotNull(subpopulationIndex(vid)) {
          "A matching VID is outside the scrub model line PopulationSpec"
        }
      eligible.getValue(index).sample(random)
    }
  }

  private fun subpopulationIndex(vid: Long): Int? {
    val index =
      rangesByVid.binarySearch {
        when {
          vid < it.vids.first -> 1
          vid > it.vids.last -> -1
          else -> 0
        }
      }
    return rangesByVid.getOrNull(index)?.subpopulationIndex
  }

  class Replacements
  internal constructor(private val deleted: Set<Long>, private val sample: (Long) -> Long?) {
    operator fun contains(vid: Long): Boolean = vid in deleted

    /** Samples separately for each matching record; null means this subpopulation is exhausted. */
    fun forMatch(vid: Long): Long? {
      require(vid in deleted)
      return sample(vid)
    }
  }

  /** Packs the available VID intervals into contiguous ordinal space without enumerating VIDs. */
  private class EligibleVids(ranges: List<LongRange>, deleted: Iterator<Long>) {
    private data class Span(val firstVid: Long, val firstOffset: Long)

    private val spans: List<Span>
    private val count: Long

    init {
      var size = 0L
      spans = buildList {
        var nextDeleted = if (deleted.hasNext()) deleted.next() else null
        for (range in ranges) {
          var first = range.first
          var hasTail = true
          while (nextDeleted != null && nextDeleted <= range.last) {
            val vid = nextDeleted
            if (vid > first) {
              add(Span(first, size))
              size += vid - first
            }
            nextDeleted = if (deleted.hasNext()) deleted.next() else null
            if (vid == range.last) {
              hasTail = false
              break
            }
            first = vid + 1
          }
          if (hasTail) {
            add(Span(first, size))
            size += range.last - first + 1
          }
        }
      }
      count = size
    }

    fun sample(random: Random): Long? {
      if (count == 0L) return null
      val offset = random.nextLong(count)
      val found = spans.binarySearch { it.firstOffset.compareTo(offset) }
      val span = spans[if (found >= 0) found else -found - 2]
      return span.firstVid + (offset - span.firstOffset)
    }
  }
}
