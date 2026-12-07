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

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.Measurement.Result.MultimeasurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultimeasurementResultKt.QueryResultKt
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.multimeasurementResult
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.TrusTeeV2Methodology
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.populationAttributeValue
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.internal.duchy.NoiseMechanism
import org.wfanet.measurement.internal.duchy.Query
import org.wfanet.measurement.internal.duchy.VidFilterKt
import org.wfanet.measurement.internal.duchy.copy
import org.wfanet.measurement.internal.duchy.query
import org.wfanet.measurement.internal.duchy.vectorSet
import org.wfanet.measurement.internal.duchy.vidFilter

@RunWith(JUnit4::class)
class MultimeasurementEvaluatorTest {
  @Test
  fun `evaluate returns exact cells for every group without noise or thresholds`() {
    val query = testQuery(groupingPaths = listOf(AGE_GROUP_PATH))

    val result = evaluate(query, NO_NOISE)

    // Even positions sum to 1, 4, 3; odd ones to 1, 2, 0.
    assertThat(result)
      .isEqualTo(
        multimeasurementResult {
          queryResults +=
            MultimeasurementResultKt.queryResult {
              queryId = QUERY_ID
              groupingPaths += AGE_GROUP_PATH
              maxFrequency = 3
              cells +=
                exactCell(YOUNG, YOUNG_POPULATION_SIZE, bins = listOf(1L, 0L, 2L), impressions = 8L)
              cells +=
                exactCell(OLD, OLD_POPULATION_SIZE, bins = listOf(1L, 1L, 0L), impressions = 3L)
              reachNoiseMechanism = ProtocolConfig.NoiseMechanism.NONE
              frequencyNoiseMechanism = ProtocolConfig.NoiseMechanism.NONE
              trusTeeV2 = TrusTeeV2Methodology.getDefaultInstance()
            }
        }
      )
  }

  @Test
  fun `evaluate releases the reported impressions of a total query`() {
    // The vectors hold 11 impressions; the DataProviders reported 22.
    val queryResult =
      evaluate(
          testQuery(groupingPaths = listOf()),
          NO_NOISE,
          reportedImpressions =
            listOf(
              exactCount(10L),
              noisedCount(4L, variance = 2.0),
              noisedCount(8L, variance = 3.0),
            ),
        )
        .queryResultsList
        .single()

    val cell = queryResult.cellsList.single()
    assertThat(cell.impressions).isEqualTo(22L)
    assertThat(cell.impressionVariance).isEqualTo(5.0)
    assertThat(cell.reach).isEqualTo(5L)
    assertThat(queryResult.reachNoiseMechanism).isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
    // A total may mix exact and noised counts, so no single mechanism describes its impressions.
    assertThat(queryResult.impressionNoiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.NOISE_MECHANISM_UNSPECIFIED)
  }

  @Test
  fun `evaluate releases a total of exact counts with zero variance`() {
    val queryResult =
      evaluate(
          testQuery(groupingPaths = listOf()),
          NO_NOISE,
          reportedImpressions = listOf(exactCount(10L), exactCount(4L), exactCount(8L)),
        )
        .queryResultsList
        .single()

    assertThat(queryResult.cellsList.single().impressions).isEqualTo(22L)
    assertThat(queryResult.cellsList.single().impressionVariance).isEqualTo(0.0)
  }

  @Test
  fun `evaluate keeps the counted impressions of a total query missing a reported count`() {
    val cell =
      evaluate(
          testQuery(groupingPaths = listOf()),
          NO_NOISE,
          reportedImpressions = listOf(null, exactCount(4L), exactCount(8L)),
        )
        .queryResultsList
        .single()
        .cellsList
        .single()

    assertThat(cell.impressions).isEqualTo(11L)
  }

  @Test
  fun `evaluate keeps the counted impressions of a grouped query`() {
    val result =
      evaluate(
        testQuery(groupingPaths = listOf(AGE_GROUP_PATH)),
        NO_NOISE,
        reportedImpressions = listOf(exactCount(10L), exactCount(4L), exactCount(8L)),
      )

    assertThat(result.queryResultsList.single().cellsList.map { it.impressions })
      .containsExactly(8L, 3L)
      .inOrder()
  }

  @Test
  fun `evaluate keeps the counted impressions of a filtered query`() {
    // Reach of vector 2 only: positions 2 and 3 hold 4 and 2 impressions.
    val query =
      testQuery(groupingPaths = listOf()).copy {
        vidFilter = vidFilter {
          reachClauses += VidFilterKt.reachClause { reachedSets += vectorSet { baseVectors += 2 } }
        }
      }

    val cell =
      evaluate(
          query,
          NO_NOISE,
          reportedImpressions = listOf(exactCount(10L), exactCount(4L), exactCount(8L)),
        )
        .queryResultsList
        .single()
        .cellsList
        .single()

    assertThat(cell.impressions).isEqualTo(6L)
  }

  @Test
  fun `evaluate releases the reported impressions of a total query with an empty reach clause`() {
    val reportedImpressions = listOf(exactCount(10L), exactCount(4L), exactCount(8L))
    val unfiltered = testQuery(groupingPaths = listOf())
    // An empty reach clause holds for every VID, like no reach filter at all.
    val emptyClause =
      unfiltered.copy { vidFilter = vidFilter { reachClauses += VidFilterKt.reachClause {} } }

    val unfilteredCell =
      evaluate(unfiltered, NO_NOISE, reportedImpressions)
        .queryResultsList
        .single()
        .cellsList
        .single()
    val emptyClauseCell =
      evaluate(emptyClause, NO_NOISE, reportedImpressions)
        .queryResultsList
        .single()
        .cellsList
        .single()

    assertThat(emptyClauseCell.impressions).isEqualTo(22L)
    assertThat(emptyClauseCell).isEqualTo(unfilteredCell)
  }

  @Test
  fun `constructor throws when there are no queries`() {
    assertFailsWith<IllegalArgumentException> {
      MultimeasurementEvaluator(
        listOf(),
        DATA_PROVIDERS,
        NO_REPORTED_IMPRESSIONS,
        ParitySubpopulationIndex,
        NO_NOISE,
      )
    }
  }

  @Test
  fun `evaluate throws when the vectors are shorter than the subpopulation index`() {
    val evaluator =
      MultimeasurementEvaluator(
        listOf(testQuery(groupingPaths = listOf())),
        DATA_PROVIDERS,
        NO_REPORTED_IMPRESSIONS,
        ParitySubpopulationIndex,
        NO_NOISE,
      )

    assertFailsWith<IllegalArgumentException> {
      evaluator.evaluate(VECTORS.map { it.copyOf(ParitySubpopulationIndex.vectorSize - 2) })
    }
  }

  @Test
  fun `evaluate throws when the vector chunks do not cover every position`() {
    val evaluator =
      MultimeasurementEvaluator(
        listOf(testQuery(groupingPaths = listOf())),
        DATA_PROVIDERS,
        NO_REPORTED_IMPRESSIONS,
        ParitySubpopulationIndex,
        NO_NOISE,
      )
    val shortChunk =
      QueryEvaluator.VectorChunk(
        startPosition = 0,
        counts = VECTORS.map { it.copyOf(ParitySubpopulationIndex.vectorSize - 2) },
      )

    assertFailsWith<IllegalArgumentException> {
      evaluator.evaluate(MultimeasurementEvaluator.VectorSource { sequenceOf(shortChunk) })
    }
  }

  @Test
  fun `evaluate thresholds a total query on its reported impressions`() {
    // The vectors reach 5 VIDs with 11 impressions, below min_impressions; the reported 22 clear
    // it.
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 1, minImpressions = 20),
      )

    val cell =
      evaluate(
          testQuery(groupingPaths = listOf()),
          params,
          reportedImpressions = listOf(exactCount(10L), exactCount(4L), exactCount(8L)),
        )
        .queryResultsList
        .single()
        .cellsList
        .single()

    assertThat(cell.suppressed).isFalse()
    assertThat(cell.impressions).isEqualTo(22L)
  }

  @Test
  fun `evaluate suppresses a total query whose reported impressions are below min_impressions`() {
    // The vectors hold 11 impressions, which clear min_impressions; the reported 3 do not.
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 1, minImpressions = 10),
      )

    val cell =
      evaluate(
          testQuery(groupingPaths = listOf()),
          params,
          reportedImpressions = listOf(exactCount(1L), exactCount(1L), exactCount(1L)),
        )
        .queryResultsList
        .single()
        .cellsList
        .single()

    assertThat(cell.suppressed).isTrue()
    assertThat(cell.impressions).isEqualTo(0L)
  }

  @Test
  fun `evaluate keeps the reported impressions of a total query rebuilt without a DataProvider`() {
    // DATA_PROVIDER_A reaches 4 VIDs and DATA_PROVIDER_B 2, so only B's slice fails.
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 3, minImpressions = 1),
      )

    val cell =
      evaluate(
          testQuery(groupingPaths = listOf()),
          params,
          reportedImpressions = listOf(exactCount(10L), exactCount(4L), exactCount(8L)),
        )
        .queryResultsList
        .single()
        .cellsList
        .single()

    assertThat(cell.suppressed).isFalse()
    assertThat(cell.reach).isEqualTo(4L)
    assertThat(cell.impressions).isEqualTo(22L)
  }

  @Test
  fun `evaluate throws when the reported impressions do not match the vectors`() {
    assertFailsWith<IllegalArgumentException> {
      evaluate(
        testQuery(groupingPaths = listOf()),
        NO_NOISE,
        reportedImpressions = listOf(exactCount(1L)),
      )
    }
  }

  @Test
  fun `evaluate rebuilds a cell without the DataProvider whose slice failed`() {
    // DATA_PROVIDER_A reaches 4 VIDs and DATA_PROVIDER_B 2, so only B's slice fails.
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 3, minImpressions = 1),
      )

    val cell = evaluateSingleCell(params)

    // Without vector 2 the counts are 1, 1, 3, 0, 3, 0. Bin 3 holds 2 and bin 2 then 2, both below
    // min_users, so they fold into bin 1.
    assertThat(cell.reach).isEqualTo(4L)
    assertThat(cell.impressions).isEqualTo(8L)
    assertThat(cell.frequencyBinsList).containsExactly(4L, 0L, 0L).inOrder()
    assertThat(cell.suppressed).isFalse()
  }

  @Test
  fun `evaluate rebuilds a cell without an unreached-set DataProvider whose slice failed`() {
    // DATA_PROVIDER_B only filters, leaving position 2 out of DATA_PROVIDER_A's positions 0, 1, 2
    // and 4. Its slice of 1 VID fails while DATA_PROVIDER_A's of 3 passes.
    val query =
      testQuery(groupingPaths = listOf()).copy {
        summands = vectorSet { baseVectors += listOf(0, 1) }
        vidFilter = vidFilter {
          reachClauses += VidFilterKt.reachClause { unreachedSet = vectorSet { baseVectors += 2 } }
        }
      }
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 2, minImpressions = 1),
      )

    val cell = evaluate(query, params).queryResultsList.single().cellsList.single()

    // Without vector 2 no VID is left out: counts 1, 1, 3 and 3.
    assertThat(cell.suppressed).isFalse()
    assertThat(cell.reach).isEqualTo(4L)
    assertThat(cell.impressions).isEqualTo(8L)
  }

  @Test
  fun `evaluate removes a DataProvider whose slice fails only after another is removed`() {
    // Summands A and C; the cell keeps the VIDs that B or C reached. A's slice is positions 0, 1
    // and 2, B's 0 and 1, C's 2 to 5. Without B, A's slice shrinks to position 2.
    val query = query {
      id = QUERY_ID
      summands = vectorSet { baseVectors += listOf(0, 2) }
      vidFilter = vidFilter {
        reachClauses += VidFilterKt.reachClause { reachedSets += vectorSet { baseVectors += 1 } }
        reachClauses += VidFilterKt.reachClause { reachedSets += vectorSet { baseVectors += 2 } }
      }
      maxFrequency = 3
    }
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 3, minImpressions = 1),
      )

    val cell =
      MultimeasurementEvaluator(
          listOf(query),
          listOf(DATA_PROVIDER_A, DATA_PROVIDER_B, DATA_PROVIDER_C),
          listOf(null, null, null),
          SingleSubpopulationIndex(vectorSize = 6),
          params,
        )
        .evaluate(
          listOf(
            byteArrayOf(1, 1, 1, 0, 0, 0),
            byteArrayOf(1, 1, 0, 0, 0, 0),
            byteArrayOf(0, 0, 1, 1, 1, 1),
          )
        )
        .queryResultsList
        .single()
        .cellsList
        .single()

    // Only C's counts remain: 1 at each of positions 2 to 5.
    assertThat(cell.suppressed).isFalse()
    assertThat(cell.reach).isEqualTo(4L)
    assertThat(cell.impressions).isEqualTo(4L)
  }

  @Test
  fun `evaluate suppresses a cell whose slices all fail`() {
    val params =
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 5, minImpressions = 1),
      )

    val cell = evaluateSingleCell(params)

    assertThat(cell.suppressed).isTrue()
    assertThat(cell.reach).isEqualTo(0L)
  }

  @Test
  fun `evaluate is deterministic under truncated Laplace noise`() {
    val params =
      CellPrivacyParams(
        NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        ResultMinimumThresholds(minUsers = 1, minImpressions = 1),
      )
    val query = testQuery(groupingPaths = listOf(AGE_GROUP_PATH))

    assertThat(evaluate(query, params)).isEqualTo(evaluate(query, params))
    assertThat(evaluate(query, params).queryResultsList.single().reachNoiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
  }

  @Test
  fun `evaluate noises identical queries with different ids alike`() {
    val params =
      CellPrivacyParams(
        NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        ResultMinimumThresholds(minUsers = 1, minImpressions = 1),
      )
    val query = testQuery(groupingPaths = listOf(AGE_GROUP_PATH))

    val result = evaluate(query, params).queryResultsList.single()
    val renamedResult = evaluate(query.copy { id = "renamed" }, params).queryResultsList.single()

    assertThat(renamedResult).isEqualTo(result.copy { queryId = "renamed" })
  }

  @Test
  fun `evaluate throws when a vector is missing`() {
    val evaluator =
      MultimeasurementEvaluator(
        listOf(testQuery(groupingPaths = listOf())),
        DATA_PROVIDERS,
        NO_REPORTED_IMPRESSIONS,
        ParitySubpopulationIndex,
        NO_NOISE,
      )

    assertFailsWith<IllegalArgumentException> { evaluator.evaluate(VECTORS.take(2)) }
  }

  @Test
  fun `evaluate releases a cell independent of the vectors of a DataProvider whose slice failed`() {
    // DATA_PROVIDER_A reaches every position, far above min_users; DATA_PROVIDER_B reaches two,
    // far below it, so only B's slice fails under any noise draw.
    val params =
      CellPrivacyParams(
        NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        ResultMinimumThresholds(minUsers = 100, minImpressions = 1),
      )
    val vectorA = ByteArray(LARGE_VECTOR_SIZE) { 1 }
    val vectorB = ByteArray(LARGE_VECTOR_SIZE).also { it[0] = 1 }
    val otherVectorB = ByteArray(LARGE_VECTOR_SIZE).also { it[3] = 2 }

    val result = evaluateTwoDataProviders(params, vectorA, vectorB)
    val resultWithOtherB = evaluateTwoDataProviders(params, vectorA, otherVectorB)

    assertThat(result.queryResultsList.single().cellsList.single().suppressed).isFalse()
    assertThat(resultWithOtherB.toByteString()).isEqualTo(result.toByteString())
  }

  @Test
  fun `corrective pass suppresses an intersection whose DataProvider failed`() {
    // Reach of A AND B: with B read as zero, no VID is in the intersection.
    val intersection = query {
      id = QUERY_ID
      summands = vectorSet { baseVectors += listOf(0, 1, 2) }
      vidFilter = vidFilter {
        reachClauses +=
          VidFilterKt.reachClause {
            reachedSets += vectorSet { baseVectors += listOf(0, 1) }
            reachedSets += vectorSet { baseVectors += 2 }
          }
      }
      maxFrequency = 3
    }
    val correctivePass =
      QueryEvaluator.corrective(
        listOf(intersection),
        DATA_PROVIDERS,
        SingleSubpopulationIndex(VECTORS.first().size),
        mapOf(QueryEvaluator.CellKey(QUERY_ID, emptyList()) to setOf(DATA_PROVIDER_B)),
      )
    for (chunk in chunksOf(VECTORS)) {
      correctivePass.add(chunk)
    }
    val cell: QueryEvaluator.Cell = correctivePass.cells().single()
    val thresholds = ResultMinimumThresholds(minUsers = 1, minImpressions = 1)
    val releaser =
      CellReleaser(
        thresholds,
        CellNoise(CellPrivacyParams(NoiseMechanism.NONE, thresholds)),
        FULL_SAMPLING_WIDTH,
      )

    assertThat(cell.reach).isEqualTo(0L)
    assertThat(releaser.release(cell, reportedImpressions = null).suppressed).isTrue()
  }

  @Test
  fun `evaluate throws for a query with no summands`() {
    val query = testQuery(groupingPaths = listOf()).copy { clearSummands() }

    assertFailsWith<IllegalArgumentException> { evaluate(query, NO_NOISE) }
  }

  /** Every position falls in the one subpopulation, which has no attributes. */
  private class SingleSubpopulationIndex(override val vectorSize: Int) : SubpopulationIndex {
    override val subpopulationCount: Int = 1
    override val samplingWidth: Double = FULL_SAMPLING_WIDTH

    override fun subpopulationOf(position: Int): Int = 0

    override fun attributeValue(subpopulation: Int, path: String): String? = null

    override fun attributeSymbols(path: String): Set<String>? = null

    override fun populationSize(subpopulation: Int): Long = vectorSize.toLong()
  }

  /** Even positions fall in subpopulation 0 ([YOUNG]), odd ones in subpopulation 1 ([OLD]). */
  private object ParitySubpopulationIndex : SubpopulationIndex {
    override val subpopulationCount: Int = 2
    override val vectorSize: Int = VECTORS.first().size
    override val samplingWidth: Double = FULL_SAMPLING_WIDTH

    override fun subpopulationOf(position: Int): Int = position % 2

    override fun attributeValue(subpopulation: Int, path: String): String? =
      if (path == AGE_GROUP_PATH) listOf(YOUNG, OLD)[subpopulation] else null

    override fun attributeSymbols(path: String): Set<String>? =
      if (path == AGE_GROUP_PATH) setOf(YOUNG, OLD) else null

    override fun populationSize(subpopulation: Int): Long =
      listOf(YOUNG_POPULATION_SIZE, OLD_POPULATION_SIZE)[subpopulation]
  }

  companion object {
    private const val QUERY_ID = "query"
    private const val FULL_SAMPLING_WIDTH = 1.0
    private const val AGE_GROUP_PATH = "person.age_group"
    private const val YOUNG = "YEARS_18_TO_34"
    private const val OLD = "YEARS_35_TO_54"
    private const val YOUNG_POPULATION_SIZE = 100L
    private const val OLD_POPULATION_SIZE = 200L
    private const val DATA_PROVIDER_A = "dataProviders/a"
    private const val DATA_PROVIDER_B = "dataProviders/b"
    private const val DATA_PROVIDER_C = "dataProviders/c"
    private val NO_NOISE = CellPrivacyParams(NoiseMechanism.NONE, resultMinimumThresholds = null)

    /** Base vectors 0 and 1 come from [DATA_PROVIDER_A], vector 2 from [DATA_PROVIDER_B]. */
    private val DATA_PROVIDERS = listOf(DATA_PROVIDER_A, DATA_PROVIDER_A, DATA_PROVIDER_B)
    private val NO_REPORTED_IMPRESSIONS: List<MultimeasurementEvaluator.ReportedImpressions?> =
      listOf(null, null, null)

    private fun exactCount(value: Long) =
      MultimeasurementEvaluator.ReportedImpressions(value, variance = 0.0)

    private fun noisedCount(value: Long, variance: Double) =
      MultimeasurementEvaluator.ReportedImpressions(value, variance)

    private val VECTORS: List<ByteArray> =
      listOf(
        byteArrayOf(1, 0, 2, 0, 3, 0),
        byteArrayOf(0, 1, 1, 0, 0, 0),
        byteArrayOf(0, 0, 1, 2, 0, 0),
      )

    private fun testQuery(groupingPaths: List<String>): Query = query {
      id = QUERY_ID
      summands = vectorSet { baseVectors += listOf(0, 1, 2) }
      this.groupingPaths += groupingPaths
      maxFrequency = 3
    }

    private fun evaluate(
      query: Query,
      params: CellPrivacyParams,
      reportedImpressions: List<MultimeasurementEvaluator.ReportedImpressions?> =
        NO_REPORTED_IMPRESSIONS,
    ): MultimeasurementResult =
      MultimeasurementEvaluator(
          listOf(query),
          DATA_PROVIDERS,
          reportedImpressions,
          ParitySubpopulationIndex,
          params,
        )
        .evaluate(VECTORS)

    private const val LARGE_VECTOR_SIZE = 1000

    /** Evaluates one cell over vector 0 of [DATA_PROVIDER_A] and vector 1 of [DATA_PROVIDER_B]. */
    private fun evaluateTwoDataProviders(
      params: CellPrivacyParams,
      vectorA: ByteArray,
      vectorB: ByteArray,
    ): MultimeasurementResult =
      MultimeasurementEvaluator(
          listOf(
            query {
              id = QUERY_ID
              summands = vectorSet { baseVectors += listOf(0, 1) }
              maxFrequency = 3
            }
          ),
          listOf(DATA_PROVIDER_A, DATA_PROVIDER_B),
          listOf(null, null),
          SingleSubpopulationIndex(LARGE_VECTOR_SIZE),
          params,
        )
        .evaluate(listOf(vectorA, vectorB))

    /** Returns [vectors] as a single chunk starting at position 0. */
    private fun chunksOf(vectors: List<ByteArray>): List<QueryEvaluator.VectorChunk> =
      listOf(QueryEvaluator.VectorChunk(0, vectors))

    private fun evaluateSingleCell(
      params: CellPrivacyParams
    ): MultimeasurementResult.QueryResult.Cell {
      val result = evaluate(testQuery(groupingPaths = listOf()), params)
      return result.queryResultsList.single().cellsList.single()
    }

    private fun exactCell(
      ageGroup: String,
      populationSize: Long,
      bins: List<Long>,
      impressions: Long,
    ) =
      QueryResultKt.cell {
        attributeValues += populationAttributeValue { enumValue = ageGroup }
        this.populationSize = populationSize
        reach = bins.sum()
        reachVariance = 0.0
        this.impressions = impressions
        impressionVariance = 0.0
        frequencyBins += bins
        frequencyBinVariance += List(bins.size) { 0.0 }
      }
  }
}
