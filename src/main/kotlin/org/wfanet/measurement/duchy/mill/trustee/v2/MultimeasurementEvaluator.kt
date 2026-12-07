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

import org.wfanet.measurement.api.v2alpha.Measurement.Result.MultimeasurementResult
import org.wfanet.measurement.api.v2alpha.Measurement.Result.MultimeasurementResult.QueryResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.multimeasurementResult
import org.wfanet.measurement.api.v2alpha.TrusTeeV2Methodology
import org.wfanet.measurement.internal.duchy.Query
import org.wfanet.measurement.internal.duchy.VidFilter

/**
 * Evaluates every [Query] of a TrusTEE v2 multimeasurement over its base vectors and returns the
 * released [MultimeasurementResult].
 *
 * The first pass evaluates every cell. Each cell's `DataProvider` slices then take the slice test
 * of [SliceSuppression]; the cells that lost some slices are rebuilt in a corrective pass without
 * the failed `DataProvider`s. Removing a `DataProvider` can shrink the slices of the others, so
 * each rebuilt cell takes the slice test again, and corrective passes repeat until no cell loses
 * another `DataProvider`. Every cell that is not suppressed is noised and thresholded by
 * [CellReleaser].
 *
 * A total query, one with no grouping and a VID filter that every VID passes, whose summands all
 * carry a reported impression count takes the sum of those counts as its impressions, with the sum
 * of their variances. A VID filter with no attributes passes every VID if it has no reach clauses
 * or an empty one. Its cell is thresholded against that sum, which it keeps even when the slice
 * test removes a `DataProvider`'s vectors from the cell. Every other cell's impressions come from
 * the vectors.
 *
 * @param queries the queries of the multimeasurement
 * @param dataProviders the `DataProvider` that fulfilled each base vector, indexed by vector index
 * @param reportedImpressions the impression count the `DataProvider` reported with each base
 *   vector, indexed by vector index, or `null` where it reported none
 * @param subpopulations the subpopulation of each vector position and its attribute values, over
 *   the VID sampling interval the vectors cover
 * @param privacyParams the noise mechanism and thresholds of the Mill
 * @throws IllegalArgumentException if [queries] is empty
 */
class MultimeasurementEvaluator(
  private val queries: List<Query>,
  private val dataProviders: List<String>,
  private val reportedImpressions: List<ReportedImpressions?>,
  private val subpopulations: SubpopulationIndex,
  private val privacyParams: CellPrivacyParams,
) {
  init {
    require(queries.isNotEmpty()) { "A multimeasurement has at least one query" }
    require(reportedImpressions.size == dataProviders.size) {
      "Expected ${dataProviders.size} reported impression counts, got ${reportedImpressions.size}"
    }
  }

  private val noise = CellNoise(privacyParams)
  private val sliceSuppression =
    SliceSuppression(privacyParams.resultMinimumThresholds, noise, subpopulations.samplingWidth)
  private val releaser =
    CellReleaser(privacyParams.resultMinimumThresholds, noise, subpopulations.samplingWidth)

  /**
   * A replayable source of the base vectors, read once per evaluation pass, so that the vectors
   * need not be held whole.
   */
  fun interface VectorSource {
    /**
     * Returns the vectors in aligned chunks in position order, each holding one array per base
     * vector, indexed by vector index.
     */
    fun chunks(): Sequence<QueryEvaluator.VectorChunk>
  }

  /**
   * Evaluates the queries over [vectors], the base vectors indexed by vector index, each holding
   * one unsigned count per position.
   *
   * @throws IllegalArgumentException if [vectors] does not hold one vector per `DataProvider`
   *   entry, each of the vector size of [subpopulations]
   */
  fun evaluate(vectors: List<ByteArray>): MultimeasurementResult {
    require(vectors.size == dataProviders.size) {
      "Expected ${dataProviders.size} vectors, got ${vectors.size}"
    }
    val vectorSize: Int = subpopulations.vectorSize
    require(vectors.all { it.size == vectorSize }) {
      "Base vectors must each have $vectorSize positions"
    }
    return evaluate { inMemoryChunks(vectors, vectorSize) }
  }

  /**
   * Evaluates the queries over the base vectors of [vectors].
   *
   * @throws IllegalArgumentException if a chunk does not hold one aligned array per base vector, or
   *   the chunks do not cover the positions of [subpopulations] in order
   */
  fun evaluate(vectors: VectorSource): MultimeasurementResult {
    // TODO(world-federation-of-advertisers/cross-media-measurement#4532): Before the first pass,
    //  remove the slices of a DataProvider whose reported impression count is below min_users, as
    //  docs/trustee/v2-mill-evaluation.md describes. The slice test reaches the same verdicts, so
    //  this only saves work.
    val firstPass = QueryEvaluator(queries, dataProviders, subpopulations)
    addAll(firstPass, vectors)
    val firstPassCells: List<QueryEvaluator.Cell> = firstPass.cells()
    val cellKeys: List<QueryEvaluator.CellKey> = firstPassCells.map { it.key }
    val reportedTotals: Map<String, ReportedImpressions> = buildMap {
      for (query in queries) {
        val total: ReportedImpressions? = reportedTotal(query)
        if (total != null) put(query.id, total)
      }
    }

    val releasedCells = mutableMapOf<QueryEvaluator.CellKey, QueryResult.Cell>()
    var corrections: Map<QueryEvaluator.CellKey, Set<String>> =
      judge(firstPassCells, emptyMap(), reportedTotals, releasedCells)
    // Each corrective pass removes at least one more DataProvider from every cell it rebuilds, so
    // there are at most as many passes as DataProviders.
    while (corrections.isNotEmpty()) {
      val correctivePass =
        QueryEvaluator.corrective(queries, dataProviders, subpopulations, corrections)
      addAll(correctivePass, vectors)
      corrections = judge(correctivePass.cells(), corrections, reportedTotals, releasedCells)
    }

    val cellKeysByQuery: Map<String, List<QueryEvaluator.CellKey>> = cellKeys.groupBy { it.queryId }
    return multimeasurementResult {
      for (query in queries) {
        val released: List<QueryResult.Cell> =
          cellKeysByQuery[query.id].orEmpty().map { releasedCells.getValue(it) }
        queryResults +=
          MultimeasurementResultKt.queryResult {
            queryId = query.id
            groupingPaths += query.groupingPathsList
            maxFrequency = query.maxFrequency
            cells += released
            reachNoiseMechanism = noise.publicNoiseMechanism
            frequencyNoiseMechanism = noise.publicNoiseMechanism
            trusTeeV2 = TrusTeeV2Methodology.getDefaultInstance()
          }
      }
    }
  }

  /**
   * Releases or suppresses into [released] each of [cells] whose slices all pass or all fail, and
   * returns the others to rebuild, each with every `DataProvider` that has failed its slice test.
   *
   * @param failed for each of [cells] rebuilt by a corrective pass, the `DataProvider`s it was
   *   rebuilt without
   * @param reportedTotals the reported impressions of each total query that has them, by query id
   */
  private fun judge(
    cells: List<QueryEvaluator.Cell>,
    failed: Map<QueryEvaluator.CellKey, Set<String>>,
    reportedTotals: Map<String, ReportedImpressions>,
    released: MutableMap<QueryEvaluator.CellKey, QueryResult.Cell>,
  ): Map<QueryEvaluator.CellKey, Set<String>> = buildMap {
    for (cell in cells) {
      when (val verdict: SliceSuppression.Verdict = sliceSuppression.verdict(cell)) {
        SliceSuppression.Verdict.Release ->
          released[cell.key] = releaser.release(cell, reportedTotals[cell.queryId])
        SliceSuppression.Verdict.Suppress -> released[cell.key] = releaser.suppressed(cell)
        is SliceSuppression.Verdict.Correct ->
          put(cell.key, failed[cell.key].orEmpty() + verdict.failedDataProviders)
      }
    }
  }

  /**
   * Returns the sum of the reported impression counts of [query]'s summands if [query] is a total
   * query and every summand carries a count, or `null` otherwise.
   */
  private fun reportedTotal(query: Query): ReportedImpressions? {
    if (query.groupingPathsCount > 0 || !query.vidFilter.passesEveryVid()) {
      return null
    }
    val counts: List<ReportedImpressions> =
      query.summands.baseVectorsList.map { reportedImpressions[it] ?: return null }
    return ReportedImpressions(
      value = counts.sumOf { it.value },
      variance = counts.sumOf { it.variance },
    )
  }

  /** Returns whether every VID passes this filter. */
  private fun VidFilter.passesEveryVid(): Boolean =
    attributesCount == 0 &&
      (reachClausesCount == 0 ||
        reachClausesList.any { it.reachedSetsCount == 0 && it.unreachedSet.baseVectorsCount == 0 })

  /**
   * Adds the chunks of [vectors] to [evaluator].
   *
   * @throws IllegalArgumentException if the chunks do not cover the positions of [subpopulations]
   *   in order
   */
  private fun addAll(evaluator: QueryEvaluator, vectors: VectorSource) {
    var nextPosition = 0
    for (chunk in vectors.chunks()) {
      require(chunk.startPosition == nextPosition) {
        "Chunk starts at position ${chunk.startPosition}, expected $nextPosition"
      }
      evaluator.add(chunk)
      nextPosition += chunk.counts.firstOrNull()?.size ?: 0
    }
    require(nextPosition == subpopulations.vectorSize) {
      "Base vectors hold $nextPosition positions, expected ${subpopulations.vectorSize}"
    }
  }

  /** Returns [vectors] in aligned chunks of at most [CHUNK_SIZE] positions. */
  private fun inMemoryChunks(
    vectors: List<ByteArray>,
    vectorSize: Int,
  ): Sequence<QueryEvaluator.VectorChunk> =
    (0 until vectorSize step CHUNK_SIZE).asSequence().map { start ->
      val length = minOf(CHUNK_SIZE, vectorSize - start)
      QueryEvaluator.VectorChunk(
        start,
        vectors.map { vector -> vector.copyOfRange(start, start + length) },
      )
    }

  /**
   * An impression count a `DataProvider` reported with a base vector.
   *
   * @property value the count, at least zero
   * @property variance the variance of [value], zero for an exact count
   */
  data class ReportedImpressions(val value: Long, val variance: Double) {
    init {
      require(value >= 0L) { "Reported impressions must be non-negative, got $value" }
      require(variance >= 0.0) { "Reported impression variance must be non-negative" }
    }
  }

  companion object {
    /** Number of positions evaluated at a time. */
    private const val CHUNK_SIZE = 64 * 1024
  }
}
