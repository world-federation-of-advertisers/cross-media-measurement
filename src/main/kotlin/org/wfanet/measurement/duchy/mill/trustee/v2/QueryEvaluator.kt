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
import com.google.protobuf.CodedOutputStream
import java.nio.ByteBuffer
import java.security.MessageDigest
import org.wfanet.measurement.internal.duchy.Query
import org.wfanet.measurement.internal.duchy.VectorSet
import org.wfanet.measurement.internal.duchy.VidFilter
import org.wfanet.measurement.internal.duchy.copy

/**
 * Evaluates TrusTEE v2 [Query]s over base frequency vectors, without noise or suppression.
 *
 * Each [Query] reads as `SELECT reach, frequency, impressions FROM summands WHERE vid_filter GROUP
 * BY grouping_paths`. The vectors are walked in position order in aligned chunks passed to [add],
 * and [cells] then returns one [Cell] per query per grouping combination that the subpopulations
 * produce, including combinations no VID reached. An evaluator returns its cells once.
 *
 * An evaluator built by [corrective] evaluates only the cells it is given, reading the vectors of
 * each cell's failed `DataProvider`s as zero and leaving those `DataProvider`s out of the cell's
 * slices.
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
  /** Whether [cells] has returned the cells, ending the evaluation. */
  private var finished = false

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
   * @throws IllegalArgumentException if [chunk] does not hold one aligned array per base vector, or
   *   holds a negative count
   * @throws IllegalStateException if [cells] has already been called
   */
  fun add(chunk: VectorChunk) {
    check(!finished) { "The cells have already been returned" }
    require(chunk.counts.size == vectorCount) {
      "Chunk has ${chunk.counts.size} vectors, expected $vectorCount"
    }
    val length = chunk.counts.firstOrNull()?.size ?: 0
    require(chunk.counts.all { it.size == length }) { "Chunk vectors must have the same length" }
    for ((vector, counts) in chunk.counts.withIndex()) {
      for (count in counts) {
        // A negative byte is not a count, since counts saturate at MAX_VECTOR_COUNT. The count
        // itself is data, so it is left out of the message.
        require(count >= 0) { "Base vector $vector has a count outside 0..$MAX_VECTOR_COUNT" }
      }
    }
    for (offset in 0 until length) {
      val position = chunk.startPosition + offset
      val subpopulation = subpopulations.subpopulationOf(position)
      for (query in compiledQueries) {
        query.add(chunk.counts, offset, position, subpopulation)
      }
    }
  }

  /**
   * Returns the evaluated cells, in query order, then grouping-combination order, and ends the
   * evaluation. Each cell takes over its running totals rather than copying them.
   *
   * @throws IllegalStateException if [cells] has already been called
   */
  fun cells(): List<Cell> {
    check(!finished) { "The cells have already been returned" }
    finished = true
    return compiledQueries.flatMap { it.cells() }
  }

  /** A [Query] with its per-subpopulation filter and grouping resolved. */
  private inner class CompiledQuery(
    private val query: Query,
    private val failedDataProviders: Map<CellKey, Set<String>>?,
  ) {
    private val summands: IntArray = query.summands.toIndexes()
    private val reachClauses: List<CompiledReachClause> =
      query.vidFilter.reachClausesList.map { CompiledReachClause(it) }
    /** Every vector the query reads: its summands, then its reach clause vectors. */
    private val queryVectors: List<Int> =
      (summands.toList() +
          query.vidFilter.reachClausesList.flatMap { clause ->
            clause.reachedSetsList.flatMap { it.baseVectorsList } +
              clause.unreachedSet.baseVectorsList
          })
        .distinct()
    /** The vectors of the reach clauses' unreached sets. */
    private val unreachedVectors: Set<Int> =
      query.vidFilter.reachClausesList.flatMap { it.unreachedSet.baseVectorsList }.toSet()
    /**
     * The `DataProvider`s with a vector among [queryVectors], in order of first appearance, each of
     * which can add VIDs to a cell or remove them from it.
     */
    private val queryDataProviders: List<String> = queryVectors.map { dataProviders[it] }.distinct()
    /** For each of [queryDataProviders], its vectors among [queryVectors], in that order. */
    private val vectorsOfDataProvider: Array<IntArray> =
      Array(queryDataProviders.size) { dataProvider ->
        queryVectors.filter { dataProviders[it] == queryDataProviders[dataProvider] }.toIntArray()
      }
    /** For each of [queryDataProviders], its vectors among [unreachedVectors]. */
    private val unreachedVectorsOfDataProvider: Array<IntArray> =
      Array(queryDataProviders.size) { dataProvider ->
        vectorsOfDataProvider[dataProvider].filter { it in unreachedVectors }.toIntArray()
      }
    private val maxFrequency: Int = query.maxFrequency
    private val canonicalQuery: ByteString = canonicalQueryOf(query)
    val queryId: String = query.id

    /** Whether each subpopulation passes [VidFilter.getAttributesMap]. */
    private val passesAttributes: BooleanArray
    /** The grouping combination of each subpopulation, as an index into [groups]. */
    private val groupOfSubpopulation: IntArray
    private val groups: List<List<String?>>
    /** The number of VIDs in each group that pass [VidFilter.getAttributesMap]. */
    private val populationSizes: LongArray
    /** For each group, the vectors read as zero in it, or `null` if none are. */
    private val zeroedVectors: Array<BooleanArray?>
    /** For each group, its running totals, or `null` if it is not evaluated in this pass. */
    private val accumulators: Array<CellAccumulator?>
    /** Scratch buffer for folding a position and its vector counts into a fingerprint. */
    private val fingerprintBuffer: ByteBuffer =
      ByteBuffer.allocate(
        Int.SIZE_BYTES *
          (1 + maxOf(summands.size, vectorsOfDataProvider.maxOfOrNull { it.size } ?: 0))
      )
    /** The count of each summand at the position being added, read once per position. */
    private val summandCounts = IntArray(summands.size)

    val cellKeys: List<CellKey>
      get() = groups.map { CellKey(query.id, it) }

    init {
      require(summands.isNotEmpty()) { "Query ${query.id} has no summands" }
      require(maxFrequency in 1..MAX_VECTOR_COUNT) {
        "Query ${query.id} has max_frequency $maxFrequency, outside 1..$MAX_VECTOR_COUNT"
      }
      val attributeFilter: Map<String, String> =
        query.vidFilter.attributesMap.mapValues { (path, value) ->
          require(value.hasEnumValue()) { "Query ${query.id} attribute $path has no value" }
          val symbols: Set<String> = requireAttribute(path)
          require(value.enumValue in symbols) {
            "Query ${query.id} filters $path on ${value.enumValue}, which is not one of its values"
          }
          value.enumValue
        }
      require(query.groupingPathsList.toSet().size == query.groupingPathsCount) {
        "Query ${query.id} repeats a grouping path"
      }
      for (path in query.groupingPathsList) {
        requireAttribute(path)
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
      zeroedVectors =
        Array(groups.size) { group ->
          val failed: Set<String> =
            failedDataProviders?.get(CellKey(query.id, groups[group])) ?: emptySet()
          if (failed.isEmpty()) null else BooleanArray(vectorCount) { dataProviders[it] in failed }
        }
      accumulators =
        Array(groups.size) { group ->
          if (
            failedDataProviders == null || CellKey(query.id, groups[group]) in failedDataProviders
          ) {
            CellAccumulator(queryDataProviders.size, MAX_VECTOR_COUNT)
          } else {
            null
          }
        }
    }

    /**
     * Returns the symbols of the attribute at [path].
     *
     * @throws IllegalArgumentException if [path] is not an enum population attribute
     */
    private fun requireAttribute(path: String): Set<String> =
      requireNotNull(subpopulations.attributeSymbols(path)) {
        "Query ${query.id} names $path, which is not an enum population attribute"
      }

    fun add(counts: List<ByteArray>, offset: Int, position: Int, subpopulation: Int) {
      if (!passesAttributes[subpopulation]) return
      val group = groupOfSubpopulation[subpopulation]
      val accumulator: CellAccumulator = accumulators[group] ?: return
      val zeroed: BooleanArray? = zeroedVectors[group]
      var frequency = 0L
      for (index in summands.indices) {
        val count: Int = countAt(counts, summands[index], offset, zeroed)
        summandCounts[index] = count
        frequency += count
      }
      // A VID no summand reached is in no cell, whatever the VID filter says.
      if (frequency == 0L) return
      val inCell: Boolean =
        reachClauses.isEmpty() || reachClauses.any { it.holds(counts, offset, zeroed) }

      if (inCell) {
        accumulator.addFrequency(frequency)
        fingerprintBuffer.clear()
        fingerprintBuffer.putInt(position)
        for (count in summandCounts) {
          fingerprintBuffer.putInt(count)
        }
        accumulator.fingerprint.update(fingerprintBuffer.array(), 0, fingerprintBuffer.position())
      }

      // A DataProvider's slice holds the VIDs in the cell that any of its vectors reached, and the
      // VIDs the cell left out that its unreached-set vectors reached. A VID counts once toward a
      // slice, however many of the DataProvider's vectors reached it. The slice's own fingerprint
      // covers only that DataProvider's counts, so that one DataProvider's vectors do not change
      // another's slice test.
      for (dataProvider in queryDataProviders.indices) {
        val sliceVectors: IntArray =
          if (inCell) {
            vectorsOfDataProvider[dataProvider]
          } else {
            unreachedVectorsOfDataProvider[dataProvider]
          }
        if (sliceVectors.none { countAt(counts, it, offset, zeroed) > 0 }) continue
        accumulator.sliceReach[dataProvider]++
        fingerprintBuffer.clear()
        fingerprintBuffer.putInt(position)
        for (vector in vectorsOfDataProvider[dataProvider]) {
          fingerprintBuffer.putInt(countAt(counts, vector, offset, zeroed))
        }
        accumulator.sliceFingerprints[dataProvider].update(
          fingerprintBuffer.array(),
          0,
          fingerprintBuffer.position(),
        )
      }
    }

    fun cells(): List<Cell> =
      groups.indices.mapNotNull { group ->
        val accumulator: CellAccumulator = accumulators[group] ?: return@mapNotNull null
        val failed: Set<String> =
          failedDataProviders?.get(CellKey(query.id, groups[group])) ?: emptySet()
        val sliced: List<Int> =
          queryDataProviders.indices.filter { queryDataProviders[it] !in failed }
        Cell(
          queryId = query.id,
          canonicalQuery = canonicalQuery,
          groupingPaths = query.groupingPathsList,
          attributeValues = groups[group],
          histogram = accumulator.histogram,
          maxFrequency = maxFrequency,
          impressions = accumulator.impressions,
          populationSize = populationSizes[group],
          sliceReach =
            sliced
              .filter { accumulator.sliceReach[it] > 0L }
              .associate { queryDataProviders[it] to accumulator.sliceReach[it] },
          dataProviders = sliced.map { queryDataProviders[it] }.toSet(),
          fingerprint = accumulator.fingerprint.digest(),
          sliceFingerprints =
            sliced.associate {
              queryDataProviders[it] to accumulator.sliceFingerprints[it].digest()
            },
        )
      }
  }

  /** A [VidFilter.ReachClause] over vector indexes. */
  private inner class CompiledReachClause(clause: VidFilter.ReachClause) {
    private val reachedSets: List<IntArray> = clause.reachedSetsList.map { it.toIndexes() }
    private val unreachedSet: IntArray = clause.unreachedSet.toIndexes()

    fun holds(counts: List<ByteArray>, offset: Int, zeroed: BooleanArray?): Boolean =
      reachedSets.all { set -> set.any { countAt(counts, it, offset, zeroed) > 0 } } &&
        unreachedSet.none { countAt(counts, it, offset, zeroed) > 0 }
  }

  /** Returns the count of [vector] at [offset], or zero if [zeroed] marks the vector. */
  private fun countAt(
    counts: List<ByteArray>,
    vector: Int,
    offset: Int,
    zeroed: BooleanArray?,
  ): Int = if (zeroed != null && zeroed[vector]) 0 else counts[vector][offset].toInt()

  private fun VectorSet.toIndexes(): IntArray {
    val indexes = baseVectorsList.toIntArray()
    require(indexes.toSet().size == indexes.size) { "VectorSet $baseVectorsList repeats a vector" }
    for (index in indexes) {
      require(index in 0 until vectorCount) { "VectorSet names vector $index, which is not held" }
    }
    return indexes
  }

  /** Per-cell running totals. */
  private class CellAccumulator(dataProviderCount: Int, histogramSize: Int) {
    /** See [Cell.histogram]. */
    val histogram = LongArray(histogramSize)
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
   * @property counts the counts, one array per base vector, indexed by vector index, each count in
   *   `0..`[MAX_VECTOR_COUNT]
   */
  class VectorChunk(val startPosition: Int, val counts: List<ByteArray>)

  /**
   * Identifies a cell: a query and one of its grouping combinations.
   *
   * @property attributeValues the enum symbol of each grouping path, or `null` where unset
   */
  data class CellKey(val queryId: String, val attributeValues: List<String?>)

  /**
   * The unnoised figures for one query and grouping combination.
   *
   * @property canonicalQuery the query without its id, serialized deterministically, which names
   *   the same query alike across runs
   * @property attributeValues the enum symbol of each of [groupingPaths] for this cell, or `null`
   *   where the subpopulation does not set it
   * @property histogram bin `k - 1` counts VIDs reached `k` times, the last bin folding in higher
   *   frequencies; reach is its sum. It has [MAX_VECTOR_COUNT] bins, the most a query's
   *   `max_frequency` can be, so summed counts above [MAX_VECTOR_COUNT] fold into the last bin. The
   *   query's [frequencyHistogram] and the impression clip both read it.
   * @property maxFrequency the query's `max_frequency`, the number of bins of [frequencyHistogram]
   * @property impressions the sum of the summed counts over reached VIDs, uncapped
   * @property populationSize the number of VIDs in this cell's subpopulations that pass the query's
   *   attribute filter, across the whole population
   * @property sliceReach the size of each `DataProvider`'s slice: the VIDs in this cell that its
   *   vectors reached, together with the VIDs that its unreached-set vectors left out of this cell
   *   among those the summands reached
   * @property dataProviders the `DataProvider`s with a vector among the query's summands or VID
   *   filter, any of which can add VIDs to this cell or remove them from it, whose slices the
   *   suppression test covers. A corrective pass leaves out the `DataProvider`s it reads as zero.
   * @property fingerprint SHA-256 over each reached VID's position and summand counts, in position
   *   order, which seeds the cell's noise
   * @property sliceFingerprints for each of [dataProviders], SHA-256 over the position and that
   *   `DataProvider`'s counts in the query's vectors of each VID in its slice, in position order,
   *   which seeds the noise of its slice test
   */
  class Cell(
    val queryId: String,
    val canonicalQuery: ByteString,
    val groupingPaths: List<String>,
    val attributeValues: List<String?>,
    val histogram: LongArray,
    val maxFrequency: Int,
    val impressions: Long,
    val populationSize: Long,
    val sliceReach: Map<String, Long>,
    val dataProviders: Set<String>,
    val fingerprint: ByteArray,
    val sliceFingerprints: Map<String, ByteArray>,
  ) {
    val reach: Long
      get() = histogram.sum()

    /** [histogram] folded down to [maxFrequency] bins, the last folding in higher frequencies. */
    val frequencyHistogram: LongArray by lazy { foldedHistogram(maxFrequency) }

    /** Returns [histogram] folded down to [bins] bins, the last folding in higher frequencies. */
    fun foldedHistogram(bins: Int): LongArray =
      LongArray(bins).also { folded ->
        for ((index, count) in histogram.withIndex()) {
          folded[minOf(index, bins - 1)] += count
        }
      }

    val key: CellKey
      get() = CellKey(queryId, attributeValues)
  }

  companion object {
    /**
     * The largest count a base vector holds at a position, as each saturates at [Byte.MAX_VALUE].
     * It is also the largest per-VID impression clip, since a clip above it bounds nothing.
     */
    const val MAX_VECTOR_COUNT: Int = Byte.MAX_VALUE.toInt()

    private const val FINGERPRINT_ALGORITHM = "SHA-256"

    /** Returns [query] without its id, serialized deterministically. */
    private fun canonicalQueryOf(query: Query): ByteString {
      val output: ByteString.Output = ByteString.newOutput()
      val coded: CodedOutputStream = CodedOutputStream.newInstance(output)
      // The VID filter's attributes are a map, whose default serialization order is unspecified.
      coded.useDeterministicSerialization()
      query.copy { clearId() }.writeTo(coded)
      coded.flush()
      return output.toByteString()
    }

    /**
     * Creates an evaluator for a corrective pass, which evaluates only the cells in
     * [failedDataProviders] and reads the vectors of each cell's failed `DataProvider`s as zero, in
     * its summands and reach clauses alike. The cells leave the failed `DataProvider`s out of
     * [Cell.dataProviders], so that a slice test of them covers only the remaining ones.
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
