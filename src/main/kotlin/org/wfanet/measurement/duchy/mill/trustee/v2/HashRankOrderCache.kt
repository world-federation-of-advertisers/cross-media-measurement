/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.duchy.mill.trustee.v2

import com.google.protobuf.ByteString
import java.security.MessageDigest
import org.wfanet.measurement.internal.duchy.PopulationSpec

/**
 * A least-recently-used cache of the [HashRankOrder] of each [PopulationSpec], bounded by the total
 * number of VIDs of the cached orders.
 *
 * Each order holds one byte per VID of its [PopulationSpec] for at most 256 subpopulations, so
 * [maxVidCount] bounds the memory the cache keeps between computations to about one byte per VID.
 * The least recently used orders are evicted to make room for a new one, and an order of more than
 * [maxVidCount] VIDs is built without being cached. An order is built at most once while cached,
 * outside the cache's lock, so that a build does not block lookups of other orders.
 *
 * @param maxVidCount the most VIDs, summed over the cached orders, that the cache keeps
 */
class HashRankOrderCache(private val maxVidCount: Long) {
  init {
    require(maxVidCount >= 1L) { "maxVidCount must be at least 1, got $maxVidCount" }
  }

  /** A cached order and the number of VIDs it holds. */
  private class Entry(val vidCount: Long, val order: Lazy<HashRankOrder>)

  /** The cached orders by [PopulationSpec] fingerprint, least recently used first. */
  private val entries = LinkedHashMap<ByteString, Entry>(INITIAL_CAPACITY, LOAD_FACTOR, true)

  /** The sum of [Entry.vidCount] over [entries]. Guarded by [entries]. */
  private var cachedVidCount = 0L

  /**
   * Returns the [HashRankOrder] of [populationSpec], building it if it is not cached.
   *
   * @throws IllegalArgumentException if [populationSpec] has overlapping, empty or out-of-range VID
   *   ranges
   */
  fun get(populationSpec: PopulationSpec): HashRankOrder {
    // TODO(world-federation-of-advertisers/cross-media-measurement#5363): Track in-progress builds
    //  apart from cached entries, so that eviction or a population over `maxVidCount` cannot start
    //  the same build more than once.
    val vidCount: Long = vidCountOf(populationSpec)
    if (vidCount > maxVidCount) {
      return HashRankOrder.build(populationSpec)
    }
    val key: ByteString = fingerprint(populationSpec)
    val order: Lazy<HashRankOrder> =
      synchronized(entries) {
        val cached: Entry? = entries[key]
        if (cached != null) {
          cached.order
        } else {
          val evictions = entries.values.iterator()
          while (cachedVidCount + vidCount > maxVidCount && evictions.hasNext()) {
            cachedVidCount -= evictions.next().vidCount
            evictions.remove()
          }
          val entry = Entry(vidCount, lazy { HashRankOrder.build(populationSpec) })
          entries[key] = entry
          cachedVidCount += vidCount
          entry.order
        }
      }
    return order.value
  }

  companion object {
    private const val FINGERPRINT_ALGORITHM = "SHA-256"
    private const val INITIAL_CAPACITY = 16
    private const val LOAD_FACTOR = 0.75f

    private fun fingerprint(populationSpec: PopulationSpec): ByteString =
      ByteString.copyFrom(
        MessageDigest.getInstance(FINGERPRINT_ALGORITHM).digest(populationSpec.toByteArray())
      )

    /**
     * Returns the number of VIDs in the ranges of [populationSpec], which [HashRankOrder.build]
     * validates.
     */
    private fun vidCountOf(populationSpec: PopulationSpec): Long =
      populationSpec.subpopulationsList.sumOf { subpopulation ->
        subpopulation.vidRangesList.sumOf { range ->
          (range.endVidInclusive - range.startVid + 1L).coerceAtLeast(0L)
        }
      }
  }
}
