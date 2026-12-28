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

import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import it.unimi.dsi.fastutil.Arrays as FastUtilArrays
import it.unimi.dsi.fastutil.Swapper
import it.unimi.dsi.fastutil.ints.IntComparator
import org.wfanet.measurement.computation.SampledIndexRanges
import org.wfanet.measurement.computation.VidHashing
import org.wfanet.measurement.internal.duchy.PopulationSpec

/**
 * A [SubpopulationIndex] over frequency vectors indexed by VID hash rank.
 *
 * A VID's global index is the rank of [VidHashing.hash] among every VID in the [PopulationSpec],
 * and position `p` of a vector over the sampling interval starting at global index `s` holds global
 * index `(s + p) mod populationSize`.
 *
 * @property vectorSize the length of every frequency vector over the sampling interval
 */
class HashRankSubpopulationIndex
private constructor(
  private val order: HashRankOrder,
  private val globalStartIndex: Int,
  override val vectorSize: Int,
  override val samplingWidth: Double,
  private val attributes: SubpopulationAttributes,
) : SubpopulationIndex {
  override val subpopulationCount: Int
    get() = attributes.subpopulationCount

  /**
   * Returns the subpopulation of the VID at frequency vector [position].
   *
   * @throws IllegalArgumentException if [position] is not in `0 until vectorSize`
   */
  override fun subpopulationOf(position: Int): Int {
    require(position in 0 until vectorSize) { "Position $position is outside the vector" }
    val globalIndex = ((globalStartIndex.toLong() + position) % order.populationSize).toInt()
    return order.subpopulationAt(globalIndex)
  }

  /**
   * Returns the enum symbol of the attribute at [path] for [subpopulation], or `null` if that
   * subpopulation does not set it.
   *
   * @param path `<event template name>.<field name>`, e.g. `person.age_group`
   */
  override fun attributeValue(subpopulation: Int, path: String): String? =
    attributes.attributeValue(subpopulation, path)

  override fun attributeSymbols(path: String): Set<String>? = attributes.attributeSymbols(path)

  override fun populationSize(subpopulation: Int): Long = order.subpopulationSizes[subpopulation]

  companion object {
    /**
     * Builds the index for [populationSpec] over the VID sampling interval of [samplingStart] and
     * [samplingWidth].
     *
     * @param attributes the attributes of the subpopulations of [populationSpec]
     * @throws IllegalArgumentException if [populationSpec] has a subpopulation with no VID ranges,
     *   has overlapping, empty or out-of-range VID ranges, or does not match [attributes], or the
     *   sampling interval is invalid
     */
    fun build(
      populationSpec: PopulationSpec,
      attributes: SubpopulationAttributes,
      samplingStart: Float,
      samplingWidth: Float,
    ): HashRankSubpopulationIndex =
      build(HashRankOrder.build(populationSpec), attributes, samplingStart, samplingWidth)

    /**
     * Builds the index for the PopulationSpec of [order] over the VID sampling interval of
     * [samplingStart] and [samplingWidth].
     *
     * @param attributes the attributes of the subpopulations of the PopulationSpec of [order]
     * @throws IllegalArgumentException if [order] does not match [attributes], or the sampling
     *   interval is invalid
     */
    fun build(
      order: HashRankOrder,
      attributes: SubpopulationAttributes,
      samplingStart: Float,
      samplingWidth: Float,
    ): HashRankSubpopulationIndex {
      require(order.subpopulationSizes.size == attributes.subpopulationCount) {
        "PopulationSpec has ${order.subpopulationSizes.size} subpopulations, attributes " +
          "have ${attributes.subpopulationCount}"
      }
      // The same ranges the DataProviders build their vectors over.
      val ranges = SampledIndexRanges.of(order.populationSize, samplingStart, samplingWidth)
      return HashRankSubpopulationIndex(
        order,
        ranges.primaryRange.first,
        ranges.size,
        // The width as configured, rather than the binary value of the float nearest it, so that a
        // 10% sample scales a count of 10 to exactly 100.
        samplingWidth.toString().toDouble(),
        attributes,
      )
    }
  }
}

/**
 * The subpopulation of every VID of a PopulationSpec in VID hash rank order, which depends only on
 * the PopulationSpec, so that it can be built once and shared across computations.
 *
 * Holds one byte per VID when the PopulationSpec has at most 256 subpopulations, and four
 * otherwise.
 *
 * @property subpopulationSizes the number of VIDs in each subpopulation
 */
class HashRankOrder
private constructor(
  private val subpopulations: SubpopulationTable,
  internal val subpopulationSizes: LongArray,
) {
  /** The number of VIDs of the PopulationSpec. */
  internal val populationSize: Int
    get() = subpopulations.size

  /** Returns the subpopulation of the VID at [globalIndex]. */
  internal fun subpopulationAt(globalIndex: Int): Int = subpopulations[globalIndex]

  /** The subpopulation at each global index. */
  private sealed interface SubpopulationTable {
    val size: Int

    operator fun get(index: Int): Int

    operator fun set(index: Int, subpopulation: Int)
  }

  private class ByteSubpopulationTable(override val size: Int) : SubpopulationTable {
    private val values = ByteArray(size)

    override fun get(index: Int): Int = values[index].toInt() and 0xFF

    override fun set(index: Int, subpopulation: Int) {
      values[index] = subpopulation.toByte()
    }
  }

  private class IntSubpopulationTable(override val size: Int) : SubpopulationTable {
    private val values = IntArray(size)

    override fun get(index: Int): Int = values[index]

    override fun set(index: Int, subpopulation: Int) {
      values[index] = subpopulation
    }
  }

  /** A VID range and the subpopulation it belongs to. */
  private data class SubpopulationRange(val first: Long, val last: Long, val subpopulation: Int)

  /**
   * Hashes the VIDs of [ranges] in blocks, each hashed by up to [parallelism] threads.
   *
   * @param ranges VID ranges sorted by first VID
   */
  private class BlockHasher(
    private val ranges: List<SubpopulationRange>,
    private val hashFunction: (Long, ByteString) -> Long,
    private val parallelism: Int,
  ) {
    val vids = IntArray(BLOCK_SIZE)
    val subpopulations = IntArray(BLOCK_SIZE)
    val hashes = LongArray(BLOCK_SIZE)

    /** Calls [action] with every VID in VID order, its subpopulation and its hash. */
    inline fun forEachVid(action: (vid: Int, subpopulation: Int, hash: Long) -> Unit) {
      var size = 0
      for (range in ranges) {
        for (vid in range.first..range.last) {
          vids[size] = vid.toInt()
          subpopulations[size] = range.subpopulation
          size++
          if (size == BLOCK_SIZE) {
            hashBlock(size)
            for (i in 0 until size) {
              action(vids[i], subpopulations[i], hashes[i])
            }
            size = 0
          }
        }
      }
      hashBlock(size)
      for (i in 0 until size) {
        action(vids[i], subpopulations[i], hashes[i])
      }
    }

    /** Sets the first [size] of [hashes] to the hashes of the same positions of [vids]. */
    fun hashBlock(size: Int) {
      val threads: Int = minOf(parallelism, (size + MIN_VIDS_PER_THREAD - 1) / MIN_VIDS_PER_THREAD)
      if (threads <= 1) {
        for (i in 0 until size) {
          hashes[i] = hashFunction(vids[i].toLong(), VidHashing.SALT)
        }
        return
      }
      val partitionSize: Int = (size + threads - 1) / threads
      (0 until size step partitionSize).toList().parallelStream().forEach { start ->
        for (i in start until minOf(start + partitionSize, size)) {
          hashes[i] = hashFunction(vids[i].toLong(), VidHashing.SALT)
        }
      }
    }

    companion object {
      /** The number of VIDs hashed at once, 16 MiB of buffers. */
      private const val BLOCK_SIZE = 1 shl 20
      private const val MIN_VIDS_PER_THREAD = 1 shl 16
    }
  }

  companion object {
    /** The number of leading hash bits that pick a VID's bucket. */
    private const val BUCKET_BITS = 16
    private const val BUCKET_COUNT = 1 shl BUCKET_BITS

    /**
     * The most VIDs ranked at once, about 540 MB at 16 bytes per VID. Ranking a PopulationSpec of
     * `n` VIDs hashes every VID `1 + ceil(n / MAX_GROUP_VID_COUNT)` times.
     */
    private const val MAX_GROUP_VID_COUNT = 1 shl 25

    /**
     * Builds the order of [populationSpec].
     *
     * @throws IllegalArgumentException if [populationSpec] has overlapping, empty or out-of-range
     *   VID ranges
     */
    fun build(populationSpec: PopulationSpec): HashRankOrder =
      build(populationSpec, VidHashing::hash, MAX_GROUP_VID_COUNT)

    /**
     * Builds the order of [populationSpec] under [hashFunction], ranking at most
     * [maxGroupVidCount] VIDs at once unless one hash bucket holds more.
     *
     * Only tests pass another hash function than [VidHashing.hash] or another group size.
     */
    // TODO(world-federation-of-advertisers/cross-media-measurement#5364): Share one rank builder
    //  with the EDP Aggregator, which must produce exactly the same order.
    @VisibleForTesting
    fun build(
      populationSpec: PopulationSpec,
      hashFunction: (Long, ByteString) -> Long,
      maxGroupVidCount: Int,
    ): HashRankOrder {
      require(maxGroupVidCount >= 1) { "maxGroupVidCount must be at least 1" }
      val ranges: List<SubpopulationRange> = sortedRanges(populationSpec)
      val populationSizeLong: Long = ranges.sumOf { it.last - it.first + 1 }
      require(populationSizeLong in 1 until Int.MAX_VALUE) {
        "Population size $populationSizeLong is not in 1 until ${Int.MAX_VALUE}"
      }
      val populationSize = populationSizeLong.toInt()
      val subpopulations: SubpopulationTable =
        if (populationSpec.subpopulationsCount <= 256) {
          ByteSubpopulationTable(populationSize)
        } else {
          IntSubpopulationTable(populationSize)
        }

      // Ranks VIDs by (hash, VID) without holding every hash at once. Buckets of the leading hash
      // bits are in rank order, so counting VIDs per bucket gives each bucket's first global
      // index, and each group of buckets is then ranked on its own.
      val hasher = BlockHasher(ranges, hashFunction, Runtime.getRuntime().availableProcessors())
      val bucketStarts = IntArray(BUCKET_COUNT + 1)
      hasher.forEachVid { _, _, hash -> bucketStarts[bucketOf(hash) + 1]++ }
      for (bucket in 1..BUCKET_COUNT) {
        bucketStarts[bucket] += bucketStarts[bucket - 1]
      }

      var groupFirst = 0
      while (groupFirst < BUCKET_COUNT) {
        var groupEnd = groupFirst + 1
        while (
          groupEnd < BUCKET_COUNT &&
            bucketStarts[groupEnd + 1] - bucketStarts[groupFirst] <= maxGroupVidCount
        ) {
          groupEnd++
        }
        rankGroup(hasher, bucketStarts, groupFirst, groupEnd, subpopulations)
        groupFirst = groupEnd
      }

      val subpopulationSizes = LongArray(populationSpec.subpopulationsCount)
      for (range in ranges) {
        subpopulationSizes[range.subpopulation] += range.last - range.first + 1
      }
      return HashRankOrder(subpopulations, subpopulationSizes)
    }

    /**
     * Writes the subpopulation of every VID in the buckets from [groupFirst] until [groupEnd] to
     * its global index in [subpopulations].
     */
    private fun rankGroup(
      hasher: BlockHasher,
      bucketStarts: IntArray,
      groupFirst: Int,
      groupEnd: Int,
      subpopulations: SubpopulationTable,
    ) {
      val base: Int = bucketStarts[groupFirst]
      val size: Int = bucketStarts[groupEnd] - base
      if (size == 0) {
        return
      }
      val hashes = LongArray(size)
      val groupSubpopulations = IntArray(size)
      val vids = IntArray(size)
      val next = IntArray(groupEnd - groupFirst) { bucketStarts[groupFirst + it] - base }
      hasher.forEachVid { vid, subpopulation, hash ->
        val bucket: Int = bucketOf(hash)
        if (bucket in groupFirst until groupEnd) {
          val position: Int = next[bucket - groupFirst]++
          hashes[position] = hash
          vids[position] = vid
          groupSubpopulations[position] = subpopulation
        }
      }

      val comparator = IntComparator { a, b ->
        val byHash = hashes[a].compareTo(hashes[b])
        if (byHash != 0) byHash else vids[a].compareTo(vids[b])
      }
      val swapper = Swapper { a, b ->
        hashes[a] = hashes[b].also { hashes[b] = hashes[a] }
        vids[a] = vids[b].also { vids[b] = vids[a] }
        groupSubpopulations[a] =
          groupSubpopulations[b].also { groupSubpopulations[b] = groupSubpopulations[a] }
      }
      for (bucket in groupFirst until groupEnd) {
        val from: Int = bucketStarts[bucket] - base
        val to: Int = bucketStarts[bucket + 1] - base
        if (to - from > 1) {
          FastUtilArrays.quickSort(from, to, comparator, swapper)
        }
      }
      for (position in 0 until size) {
        subpopulations[base + position] = groupSubpopulations[position]
      }
    }

    /** Returns the bucket of [hash], so that buckets are in signed hash order. */
    private fun bucketOf(hash: Long): Int =
      ((hash xor Long.MIN_VALUE) ushr (64 - BUCKET_BITS)).toInt()

    /**
     * Returns the VID ranges of [populationSpec] sorted by first VID.
     *
     * @throws IllegalArgumentException if any range is empty, negative, beyond [Int.MAX_VALUE] or
     *   overlaps another
     */
    private fun sortedRanges(populationSpec: PopulationSpec): List<SubpopulationRange> {
      for ((index, subpopulation) in populationSpec.subpopulationsList.withIndex()) {
        require(subpopulation.vidRangesCount > 0) { "Subpopulation $index has no VID ranges" }
      }
      val ranges =
        populationSpec.subpopulationsList
          .flatMapIndexed { subpopulation, it ->
            it.vidRangesList.map { range ->
              SubpopulationRange(range.startVid, range.endVidInclusive, subpopulation)
            }
          }
          .sortedBy { it.first }
      for ((index, range) in ranges.withIndex()) {
        require(range.first in 0..range.last && range.last < Int.MAX_VALUE) {
          "Invalid VID range ${range.first}..${range.last}"
        }
        require(index == 0 || range.first > ranges[index - 1].last) {
          "VID range ${range.first}..${range.last} overlaps another"
        }
      }
      return ranges
    }
  }
}
