/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import java.util.BitSet
import java.util.concurrent.atomic.AtomicLong
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.FrequencyVectorSampling.IndexRanges

/**
 * Thread-safe, memory-efficient frequency vector using striped byte arrays.
 *
 * This implementation:
 * - Uses byte arrays for memory efficiency (max count 127 per VID)
 * - Implements lock striping for high-concurrency performance
 * - Provides O(1) increment operations
 * - Supports concurrent access from multiple threads
 * - Tracks total uncapped impressions for direct measurement fulfillment
 *
 * @param size Number of entries to allocate
 */
class StripedByteFrequencyVector
private constructor(
  val size: Int,
  val stripeCount: Int,
  private val clippedBySample: Map<IndexRanges, AtomicLong>,
) {
  constructor(
    size: Int,
    stripeCount: Int = DEFAULT_STRIPE_COUNT,
  ) : this(size, stripeCount, emptyMap())

  companion object {
    private const val DEFAULT_STRIPE_COUNT = 1024
    private const val MAX_VALUE = Byte.MAX_VALUE.toInt()

    /** Creates a vector with one byte-overflow counter per distinct sample. */
    fun trackingClippedImpressions(
      size: Int,
      samples: Collection<IndexRanges>,
    ): StripedByteFrequencyVector =
      StripedByteFrequencyVector(size, DEFAULT_STRIPE_COUNT, samples.associateWith { AtomicLong() })
  }

  // same as ceil(size / stripeCount) to avoid losing the last stripe
  // when size is not divisible by stripeCount
  private val stripeSize = (size + stripeCount - 1) / stripeCount
  private val data = ByteArray(size)
  private val locks = Array(stripeCount) { Any() }
  // Lazy per-stripe bit sets distinguish VIDs that lost impressions from VIDs with exactly 127.
  // Each bit set is protected by the same lock as its frequency data.
  private val clippedVidsByStripe =
    arrayOfNulls<BitSet>(if (clippedBySample.isEmpty()) 0 else stripeCount)

  /** Counter for total impressions without any capping, used for uncapped direct measurements. */
  private val totalUncappedImpressions = AtomicLong(0L)

  private fun getStripe(index: Int) = index / stripeSize

  /**
   * Increments the frequency count for a given VID index.
   *
   * Also increments the total uncapped impressions counter.
   *
   * @param index The index to increment
   */
  fun increment(index: Int) {
    require(index in 0 until size) { "Index must be in range [0, ${size - 1}]" }
    totalUncappedImpressions.incrementAndGet()
    val stripe = getStripe(index)
    synchronized(locks[stripe]) {
      val current = data[index].toInt()
      if (current < MAX_VALUE) {
        data[index] = (current + 1).toByte()
      } else if (clippedBySample.isNotEmpty()) {
        recordClippedImpressions(index, stripe, 1L)
      }
    }
  }

  fun getByteArray(): ByteArray {
    synchronized(locks) {
      return data.clone()
    }
  }

  /** Returns the total count of impressions without any frequency capping applied. */
  fun getTotalUncappedImpressions(): Long {
    return totalUncappedImpressions.get()
  }

  /** The impressions discarded by byte saturation and the distinct VIDs they came from. */
  data class ClippingStats(val impressions: Long, val vids: Int)

  /** Returns the clipping totals for a tracked sample after event processing has completed. */
  fun clippingStats(primaryRange: IntRange, wrappedRange: IntRange): ClippingStats? {
    val impressions = clippedBySample[IndexRanges(primaryRange, wrappedRange)]?.get() ?: return null
    if (impressions == 0L) return ClippingStats(0, 0)
    val overlap =
      maxOf(primaryRange.first, wrappedRange.first)..minOf(primaryRange.last, wrappedRange.last)
    val vids =
      countClippedVids(primaryRange) - countClippedVids(overlap) + countClippedVids(wrappedRange)
    return ClippingStats(impressions, vids)
  }

  private fun countClippedVids(range: IntRange): Int {
    val start = maxOf(0, range.first)
    val end = minOf(size - 1, range.last)
    if (start > end) return 0
    var count = 0
    for (stripe in getStripe(start)..getStripe(end)) {
      val stripeStart = stripe * stripeSize
      val firstBit = maxOf(0, start - stripeStart)
      val lastBit = minOf(stripeSize - 1, end - stripeStart)
      synchronized(locks[stripe]) {
        val bits = clippedVidsByStripe[stripe] ?: return@synchronized
        var bit = bits.nextSetBit(firstBit)
        while (bit >= 0 && bit <= lastBit) {
          count++
          bit = bits.nextSetBit(bit + 1)
        }
      }
    }
    return count
  }

  private fun mutableClippedVids(stripe: Int): BitSet =
    clippedVidsByStripe[stripe] ?: BitSet().also { clippedVidsByStripe[stripe] = it }

  private fun recordClippedImpressions(index: Int, stripe: Int, count: Long) {
    var tracked = false
    for ((sample, counter) in clippedBySample) {
      if (index in sample.primaryRange || index in sample.wrappedRange) {
        counter.addAndGet(count)
        tracked = true
      }
    }
    if (tracked) mutableClippedVids(stripe).set(index - stripe * stripeSize)
  }

  /**
   * Thread-safe merge of another StripedByteFrequencyVector into this one.
   *
   * This method safely combines two frequency vectors by adding their counts per index, with
   * saturation at the maximum value. It uses lock striping to maintain thread safety while
   * providing good concurrent performance. Also merges the total uncapped impressions counter.
   *
   * Note: While individual AtomicLong operations are atomic, the merge operation as a whole is not
   * atomic with respect to concurrent increments. However, this is acceptable since merges are
   * typically performed at aggregation boundaries after concurrent processing has completed.
   *
   * @param other The other frequency vector to merge into this one
   * @return This frequency vector after merging
   * @throws IllegalArgumentException if sizes differ or the other vector lacks a tracked sample
   */
  fun merge(other: StripedByteFrequencyVector): StripedByteFrequencyVector {
    require(size == other.size) {
      "Cannot merge frequency vectors of different sizes: $size != ${other.size}"
    }
    require(other.clippedBySample.keys.containsAll(clippedBySample.keys)) {
      "Cannot merge untracked clipping into a tracked sample"
    }
    for ((sample, counter) in clippedBySample) {
      counter.addAndGet(other.clippedBySample.getValue(sample).get())
    }

    // Merge uncapped impressions counter
    totalUncappedImpressions.addAndGet(other.totalUncappedImpressions.get())

    // Process each stripe with appropriate locking
    for (stripe in 0 until stripeCount) {
      synchronized(locks[stripe]) {
        if (clippedBySample.isNotEmpty()) {
          // Both tracking vectors use the default stripe layout.
          other.clippedVidsByStripe[stripe]?.let { mutableClippedVids(stripe).or(it) }
        }
        val start = stripe * stripeSize
        val end = minOf(start + stripeSize, size)
        for (i in start until end) {
          val sum = data[i].toInt() + other.data[i].toInt()
          data[i] = minOf(sum, MAX_VALUE).toByte()
          if (sum > MAX_VALUE && clippedBySample.isNotEmpty()) {
            recordClippedImpressions(i, stripe, (sum - MAX_VALUE).toLong())
          }
        }
      }
    }

    return this
  }
}
