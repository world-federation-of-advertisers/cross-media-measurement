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

import java.nio.ByteBuffer
import java.security.MessageDigest
import org.wfanet.measurement.internal.duchy.Query
import org.wfanet.measurement.internal.duchy.VectorSet
import org.wfanet.measurement.internal.duchy.VidFilter

/**
 * Evaluates TrusTEE v2 [Query]s over base frequency vectors, without noise or suppression.
 *
 * Each [Query] reads as `SELECT reach, frequency, impressions FROM summands WHERE vid_filter GROUP
 * BY grouping_paths`. The vectors are walked in position order in aligned chunks passed to [add],
 * and [cells] returns one [Cell] per query per grouping combination that the subpopulations
 * produce, including combinations no VID reached.
 *
 * An evaluator built by [corrective] evaluates only the cells it is given, reading the vectors of
 * each cell's failed `DataProvider`s as zero.
 *
 * @param queries the queries to evaluate
 * @param dataProviders the resource name of the `DataProvider` that fulfilled each base vector,
 *   indexed by vector index
 * @param subpopulations the subpopulation of each position and its attribute values
 * @param failedDataProviders for a corrective pass, the `DataProvider`s whose vectors read as zero
 *   in each cell to evaluate; `null` for a first pass over every cell
 */
class QueryEvaluator
private constructor(
  queries: List<Query>,
  private val dataProviders: List<String>,
  private val subpopulations: SubpopulationIndex,
  failedDataProviders: Map<CellKey, Set<String>>?,
) {
  /** Creates an evaluator for the first pass, which evaluates every cell of [queries]. */
  constructor(
    queries: List<Query>,
    dataProviders: List<String>,
    subpopulations: SubpopulationIndex,
  ) : this(queries, dataProviders, subpopulations, null)

  private val vectorCount: Int = dataProviders.size
  private val compiledQueries: List<CompiledQuery>
  private val vectorTotals = LongArray(vectorCount)

  init {
    require(queries.map { it.id }.toSet().size == queries.size) { "Query ids must be distinct" }
    compiledQueries = queries.map { CompiledQuery(it, failedDataProviders) }
    if (failedDataProviders != null) {
      val knownCells: Set<CellKey> = compiledQueries.flatMap { it.cellKeys }.toSet()
      for (key in failedDataProviders.keys) {
        require(key in knownCells) { "Cell $key is not a cell of any query" }
      }
    }
  }

  /**
   * Adds the positions in [chunk] to every evaluated cell.
   *
   * @throws IllegalArgumentException if [chunk] does not hold one aligned array per base vector
   */
  fun add(chunk: VectorChunk) {
    require(chunk.counts.size == vectorCount) {
      "Chunk has ${chunk.counts.size} vectors, expected $vectorCount"
    }
    val length = chunk.counts.firstOrNull()?.size ?: 0
    require(chunk.counts.all { it.size == length }) { "Chunk vectors must have the same length" }
    for ((vector, counts) in chunk.counts.withIndex()) {
      var total = 0L
      for (count in counts) {
        total += count
      }
      vectorTotals[vector] += total
    }
    for (offset in 0 until length) {
      val position = chunk.startPosition + offset
      val subpopulation = subpopulations.subpopulationOf(position)
      for (query in compiledQueries) {
        query.add(chunk.counts, offset, position, subpopulation)
      }
    }
  }

  /** Returns the evaluated cells so far, in query order, then grouping-combination order. */
  fun cells(): List<Cell> = compiledQueries.flatMap { it.cells() }

  /** Returns the sum of each base vector's counts over the positions added so far. */
  fun vectorTotals(): LongArray = vectorTotals.copyOf()

  /**
   * Returns, for each query by id, the histogram over every position added so far of the summed
   * count of its summands, ignoring its VID filter, grouping and any zeroed vectors. Bin `k - 1`
   * counts the positions with sum `k`, the last bin folding in higher sums.
   */
  fun populationHistograms(): Map<String, LongArray> =
    compiledQueries.associate { it.queryId to it.populationHistogram.copyOf() }

  /** A [Query] with its per-subpopulation filter and grouping resolved. */
  private inner class CompiledQuery(
    private val query: Query,
    failedDataProviders: Map<CellKey, Set<String>>?,
  ) {
    private val summands: IntArray = query.summands.toIndexes()
    /** The `DataProvider`s with a vector among [summands], in order of first appearance. */
    private val summandDataProviders: List<String> = summands.map { dataProviders[it] }.distinct()
    /** For each summand, the index of its `DataProvider` in [summandDataProviders]. */
    private val summandDataProviderIndexes: IntArray =
      IntArray(summands.size) { summandDataProviders.indexOf(dataProviders[summands[it]]) }
    /** For each of [summandDataProviders], the indexes into [summands] of its vectors. */
    private val summandsOfDataProvider: Array<IntArray> =
      Array(summandDataProviders.size) { dataProvider ->
        summands.indices.filter { summandDataProviderIndexes[it] == dataProvider }.toIntArray()
      }
    private val reachClauses: List<CompiledReachClause> =
      query.vidFilter.reachClausesList.map { CompiledReachClause(it) }
    private val maxFrequency: Int = query.maxFrequency
    val queryId: String = query.id
    /** See [populationHistograms]. */
    val populationHistogram = LongArray(MAX_HISTOGRAM_FREQUENCY)

    /** Whether each subpopulation passes [VidFilter.getAttributesMap]. */
    private val passesAttributes: BooleanArray
    /** The grouping combination of each subpopulation, as an index into [groups]. */
    private val groupOfSubpopulation: IntArray
    private val groups: List<List<String?>>
    /** The number of VIDs in each group that pass [VidFilter.getAttributesMap]. */
    private val populationSizes: LongArray
    /** Whether each group is evaluated in this pass. */
    private val evaluated: BooleanArray
    /** For each group, the vectors read as zero in it, or `null` if none are. */
    private val zeroedVectors: Array<BooleanArray?>
    private val accumulators: Array<CellAccumulator>
    /** Scratch buffer for folding a position and its summand counts into a fingerprint. */
    private val fingerprintBuffer: ByteBuffer =
      ByteBuffer.allocate(Int.SIZE_BYTES * (1 + summands.size))
    /** The count of each summand at the position being added, read once per position. */
    private val summandCounts = IntArray(summands.size)
    /** The position at which each summand `DataProvider` was last counted toward its slice. */
    private val slicePositions = IntArray(summandDataProviders.size) { -1 }

    val cellKeys: List<CellKey>
      get() = groups.map { CellKey(query.id, it) }

    init {
      require(summands.isNotEmpty()) { "Query ${query.id} has no summands" }
      require(maxFrequency >= 1) { "Query ${query.id} has max_frequency $maxFrequency" }
      val attributeFilter: Map<String, String> =
        query.vidFilter.attributesMap.mapValues { (path, value) ->
          require(value.hasEnumValue()) { "Query ${query.id} attribute $path has no value" }
          value.enumValue
        }
      val subpopulationCount = subpopulations.subpopulationCount
      passesAttributes =
        BooleanArray(subpopulationCount) { subpopulation ->
          attributeFilter.all { (path, symbol) ->
            subpopulations.attributeValue(subpopulation, path) == symbol
          }
        }
      val groupIndexes = mutableMapOf<List<String?>, Int>()
      groupOfSubpopulation =
        IntArray(subpopulationCount) { subpopulation ->
          val combination =
            query.groupingPathsList.map { path ->
              subpopulations.attributeValue(subpopulation, path)
            }
          groupIndexes.getOrPut(combination) { groupIndexes.size }
        }
      groups = groupIndexes.entries.sortedBy { it.value }.map { it.key }
      populationSizes = LongArray(groups.size)
      for (subpopulation in 0 until subpopulationCount) {
        if (passesAttributes[subpopulation]) {
          populationSizes[groupOfSubpopulation[subpopulation]] +=
            subpopulations.populationSize(subpopulation)
        }
      }
      evaluated =
        BooleanArray(groups.size) { group ->
          failedDataProviders == null || CellKey(query.id, groups[group]) in failedDataProviders
        }
      zeroedVectors =
        Array(groups.size) { group ->
          val failed: Set<String> =
            failedDataProviders?.get(CellKey(query.id, groups[group])) ?: emptySet()
          if (failed.isEmpty()) null else BooleanArray(vectorCount) { dataProviders[it] in failed }
        }
      accumulators = Array(groups.size) { CellAccumulator(summandDataProviders.size) }
    }

    fun add(counts: List<IntArray>, offset: Int, position: Int, subpopulation: Int) {
      var populationFrequency = 0L
      for (vector in summands) {
        populationFrequency += counts[vector][offset]
      }
      if (populationFrequency > 0L) {
        populationHistogram[
          (minOf(populationFrequency, MAX_HISTOGRAM_FREQUENCY.toLong()) - 1).toInt()]++
      }

      if (!passesAttributes[subpopulation]) return
      val group = groupOfSubpopulation[subpopulation]
      if (!evaluated[group]) return
      val zeroed: BooleanArray? = zeroedVectors[group]
      if (reachClauses.isNotEmpty() && reachClauses.none { it.holds(counts, offset, zeroed) }) {
        return
      }
      var frequency = 0L
      for (index in summands.indices) {
        val count: Int = countAt(counts, summands[index], offset, zeroed)
        summandCounts[index] = count
        frequency += count
      }
      if (frequency == 0L) return
      val accumulator = accumulators[group]
      accumulator.addFrequency(frequency)

      fingerprintBuffer.clear()
      fingerprintBuffer.putInt(position)
      for (count in summandCounts) {
        fingerprintBuffer.putInt(count)
      }
      accumulator.fingerprint.update(fingerprintBuffer.array(), 0, fingerprintBuffer.position())

      // A VID counts once toward each DataProvider's slice, however many of that DataProvider's
      // vectors reached it. The slice's own fingerprint covers only that DataProvider's counts, so
      // that one DataProvider's vectors do not change another's slice test.
      for (index in summands.indices) {
        if (summandCounts[index] == 0) continue
        val dataProvider: Int = summandDataProviderIndexes[index]
        if (slicePositions[dataProvider] == position) continue
        slicePositions[dataProvider] = position
        accumulator.sliceReach[dataProvider]++
        fingerprintBuffer.clear()
        fingerprintBuffer.putInt(position)
        for (summandIndex in summandsOfDataProvider[dataProvider]) {
          fingerprintBuffer.putInt(summandCounts[summandIndex])
        }
        accumulator.sliceFingerprints[dataProvider].update(
          fingerprintBuffer.array(),
          0,
          fingerprintBuffer.position(),
        )
      }
    }

    fun cells(): List<Cell> =
      groups.indices
        .filter { evaluated[it] }
        .map { group ->
          val accumulator = accumulators[group]
          Cell(
            queryId = query.id,
            groupingPaths = query.groupingPathsList,
            attributeValues = groups[group],
            histogram = accumulator.histogram.copyOf(),
            maxFrequency = maxFrequency,
            impressions = accumulator.impressions,
            populationSize = populationSizes[group],
            sliceReach =
              summandDataProviders.indices
                .filter { accumulator.sliceReach[it] > 0L }
                .associate { summandDataProviders[it] to accumulator.sliceReach[it] },
            summandDataProviders = summandDataProviders.toSet(),
            fingerprint = digestOf(accumulator.fingerprint),
            sliceFingerprints =
              summandDataProviders.indices.associate {
                summandDataProviders[it] to digestOf(accumulator.sliceFingerprints[it])
              },
          )
        }
  }

  /** A [VidFilter.ReachClause] over vector indexes. */
  private inner class CompiledReachClause(clause: VidFilter.ReachClause) {
    private val reachedSets: List<IntArray> = clause.reachedSetsList.map { it.toIndexes() }
    private val unreachedSet: IntArray = clause.unreachedSet.toIndexes()

    fun holds(counts: List<IntArray>, offset: Int, zeroed: BooleanArray?): Boolean =
      reachedSets.all { set -> set.any { countAt(counts, it, offset, zeroed) > 0 } } &&
        unreachedSet.none { countAt(counts, it, offset, zeroed) > 0 }
  }

  /** Returns the count of [vector] at [offset], or zero if [zeroed] marks the vector. */
  private fun countAt(
    counts: List<IntArray>,
    vector: Int,
    offset: Int,
    zeroed: BooleanArray?,
  ): Int = if (zeroed != null && zeroed[vector]) 0 else counts[vector][offset]

  private fun VectorSet.toIndexes(): IntArray {
    val indexes = baseVectorsList.toIntArray()
    require(indexes.toSet().size == indexes.size) { "VectorSet $baseVectorsList repeats a vector" }
    for (index in indexes) {
      require(index in 0 until vectorCount) { "VectorSet names vector $index, which is not held" }
    }
    return indexes
  }

  /** Per-cell running totals. */
  private class CellAccumulator(dataProviderCount: Int) {
    /** See [Cell.histogram]. */
    val histogram = LongArray(MAX_HISTOGRAM_FREQUENCY)
    var impressions = 0L
      private set

    /** The slice reach of each summand `DataProvider`, by its index. */
    val sliceReach = LongArray(dataProviderCount)

    /** Running SHA-256 over each reached VID's position and summand counts, in position order. */
    val fingerprint: MessageDigest = MessageDigest.getInstance(FINGERPRINT_ALGORITHM)

    /**
     * Running SHA-256 of each summand `DataProvider`'s slice, by its index, over the position and
     * that `DataProvider`'s summand counts of each VID in the slice, in position order.
     */
    val sliceFingerprints: Array<MessageDigest> =
      Array(dataProviderCount) { MessageDigest.getInstance(FINGERPRINT_ALGORITHM) }

    /** Adds a VID reached [frequency] times. */
    fun addFrequency(frequency: Long) {
      histogram[(minOf(frequency, histogram.size.toLong()) - 1).toInt()]++
      impressions += frequency
    }
  }

  /**
   * One aligned chunk of every base vector.
   *
   * @property startPosition the frequency vector position of element 0 of each array
   * @property counts the counts, one array per base vector, indexed by vector index
   */
  class VectorChunk(val startPosition: Int, val counts: List<IntArray>)

  /**
   * Identifies a cell: a query and one of its grouping combinations.
   *
   * @property attributeValues the enum symbol of each grouping path, or `null` where unset
   */
  data class CellKey(val queryId: String, val attributeValues: List<String?>)

  /**
   * The unnoised figures for one query and grouping combination.
   *
   * @property attributeValues the enum symbol of each of [groupingPaths] for this cell, or `null`
   *   where the subpopulation does not set it
   * @property histogram bin `k - 1` counts VIDs reached `k` times, the last bin folding in higher
   *   frequencies; reach is its sum. The query's [frequencyHistogram] and the impression clip both
   *   read it.
   * @property maxFrequency the query's `max_frequency`, the number of bins of [frequencyHistogram]
   * @property impressions the sum of the summed counts over reached VIDs, uncapped
   * @property populationSize the number of VIDs in this cell's subpopulations that pass the query's
   *   attribute filter, across the whole population
   * @property sliceReach the VIDs in this cell reached by each `DataProvider`'s summand vectors
   * @property summandDataProviders the `DataProvider`s with a vector among the query's summands,
   *   whose slices the suppression test covers
   * @property fingerprint SHA-256 over each reached VID's position and summand counts, in position
   *   order, which seeds the cell's noise
   * @property sliceFingerprints for each of [summandDataProviders], SHA-256 over the position and
   *   that `DataProvider`'s summand counts of each VID in its slice, in position order, which seeds
   *   the noise of its slice test
   */
  class Cell(
    val queryId: String,
    val groupingPaths: List<String>,
    val attributeValues: List<String?>,
    val histogram: LongArray,
    val maxFrequency: Int,
    val impressions: Long,
    val populationSize: Long,
    val sliceReach: Map<String, Long>,
    val summandDataProviders: Set<String>,
    val fingerprint: ByteArray,
    val sliceFingerprints: Map<String, ByteArray>,
  ) {
    val reach: Long
      get() = histogram.sum()

    /**
     * Returns the in-sample excess above a per-VID [cap], including any overflow of the last
     * histogram bucket. For caps within the histogram, every count folded into the last bucket
     * makes the same capped contribution.
     */
    fun impressionsClippedAt(cap: Int): Long {
      require(cap in 1..histogram.size)
      return impressions - histogram.indices.sumOf { i -> histogram[i] * minOf(i + 1, cap) }
    }

    /** [histogram] folded down to [maxFrequency] bins, the last folding in higher frequencies. */
    val frequencyHistogram: LongArray by lazy {
      LongArray(maxFrequency).also { folded ->
        for ((index, count) in histogram.withIndex()) {
          folded[minOf(index, maxFrequency - 1)] += count
        }
      }
    }

    val key: CellKey
      get() = CellKey(queryId, attributeValues)
  }

  companion object {
    /**
     * The number of bins of [Cell.histogram]. A base vector saturates each VID's count at
     * [Byte.MAX_VALUE], so a clip above it bounds nothing.
     */
    const val MAX_HISTOGRAM_FREQUENCY: Int = Byte.MAX_VALUE.toInt()

    private const val FINGERPRINT_ALGORITHM = "SHA-256"

    /** Returns the digest of [running] so far, leaving it unchanged. */
    private fun digestOf(running: MessageDigest): ByteArray =
      (running.clone() as MessageDigest).digest()

    /**
     * Creates an evaluator for the corrective pass, which evaluates only the cells in
     * [failedDataProviders] and reads the vectors of each cell's failed `DataProvider`s as zero, in
     * its summands and reach clauses alike.
     *
     * @throws IllegalArgumentException if a key of [failedDataProviders] is not a cell of [queries]
     */
    fun corrective(
      queries: List<Query>,
      dataProviders: List<String>,
      subpopulations: SubpopulationIndex,
      failedDataProviders: Map<CellKey, Set<String>>,
    ): QueryEvaluator = QueryEvaluator(queries, dataProviders, subpopulations, failedDataProviders)
  }
}
