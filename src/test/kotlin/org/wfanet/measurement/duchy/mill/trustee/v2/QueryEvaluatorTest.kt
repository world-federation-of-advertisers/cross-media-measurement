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
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceResultNoiser
import org.wfanet.measurement.internal.duchy.Query
import org.wfanet.measurement.internal.duchy.VidFilter
import org.wfanet.measurement.internal.duchy.VidFilterKt
import org.wfanet.measurement.internal.duchy.copy
import org.wfanet.measurement.internal.duchy.populationAttributeValue
import org.wfanet.measurement.internal.duchy.query
import org.wfanet.measurement.internal.duchy.vectorSet
import org.wfanet.measurement.internal.duchy.vidFilter

@RunWith(JUnit4::class)
class QueryEvaluatorTest {
  @Test
  fun `cells sums summands and folds frequencies above max_frequency`() {
    val cells = evaluate(testQuery(summands = listOf(0, 1, 2), maxFrequency = 3))

    // Summed counts by position: 1, 1, 4, 2, 3, 0.
    assertThat(cells)
      .containsExactly(
        CellView(
          queryId = QUERY_ID,
          attributeValues = listOf(),
          frequencyHistogram = listOf(2L, 1L, 2L),
          impressions = 11L,
          sliceReach = mapOf(DATA_PROVIDER_A to 4L, DATA_PROVIDER_B to 2L),
        )
      )
  }

  @Test
  fun `cells counts a VID once per DataProvider in slice reach`() {
    // Position 2 is reached by vectors 0 and 1, both from DATA_PROVIDER_A.
    val cells = evaluate(testQuery(summands = listOf(0, 1), maxFrequency = 1))

    assertThat(cells.single().sliceReach).containsExactly(DATA_PROVIDER_A, 4L)
  }

  @Test
  fun `cells keeps only VIDs in the reach clause region`() {
    val filter = vidFilter {
      reachClauses +=
        VidFilterKt.reachClause {
          reachedSets += vectorSet { baseVectors += 0 }
          unreachedSet = vectorSet { baseVectors += 2 }
        }
    }

    val cells = evaluate(testQuery(summands = listOf(0, 1, 2), maxFrequency = 5, filter = filter))

    // Positions 0 and 4.
    assertThat(cells.single().frequencyHistogram).containsExactly(1L, 0L, 1L, 0L, 0L).inOrder()
    assertThat(cells.single().impressions).isEqualTo(4L)
  }

  @Test
  fun `cells keeps VIDs satisfying any reach clause`() {
    val filter = vidFilter {
      reachClauses +=
        VidFilterKt.reachClause {
          reachedSets += vectorSet { baseVectors += 0 }
          unreachedSet = vectorSet { baseVectors += 2 }
        }
      reachClauses += VidFilterKt.reachClause { reachedSets += vectorSet { baseVectors += 2 } }
    }

    val cells = evaluate(testQuery(summands = listOf(0, 1, 2), maxFrequency = 5, filter = filter))

    // Positions 0, 2, 3 and 4.
    assertThat(cells.single().frequencyHistogram).containsExactly(1L, 1L, 1L, 1L, 0L).inOrder()
    assertThat(cells.single().impressions).isEqualTo(10L)
  }

  @Test
  fun `cells requires a VID to be reached in every reached set of a clause`() {
    val filter = vidFilter {
      reachClauses +=
        VidFilterKt.reachClause {
          reachedSets += vectorSet { baseVectors += 0 }
          reachedSets += vectorSet { baseVectors += 1 }
        }
    }

    val cells = evaluate(testQuery(summands = listOf(0), maxFrequency = 3, filter = filter))

    // Position 2 only.
    assertThat(cells.single().frequencyHistogram).containsExactly(0L, 1L, 0L).inOrder()
  }

  @Test
  fun `cells keeps only VIDs in subpopulations matching the attribute filter`() {
    val filter = vidFilter {
      attributes.put(AGE_GROUP_PATH, populationAttributeValue { enumValue = YOUNG })
    }

    val cells = evaluate(testQuery(summands = listOf(0, 1, 2), maxFrequency = 2, filter = filter))

    // Even positions: 1, 4, 3.
    assertThat(cells.single().frequencyHistogram).containsExactly(1L, 2L).inOrder()
    assertThat(cells.single().impressions).isEqualTo(8L)
  }

  @Test
  fun `cells keep every frequency up to the histogram size and fold it to max_frequency`() {
    val cell: QueryEvaluator.Cell =
      evaluateCells(VECTORS, testQuery(summands = listOf(0, 1, 2), maxFrequency = 2)).single()

    assertThat(cell.histogram.size).isEqualTo(QueryEvaluator.MAX_VECTOR_COUNT)
    assertThat(cell.histogram.sum()).isEqualTo(cell.reach)
    assertThat(cell.frequencyHistogram.toList())
      .containsExactly(cell.histogram[0], cell.histogram.drop(1).sum())
      .inOrder()
    assertThat(cell.impressions)
      .isEqualTo(cell.histogram.withIndex().sumOf { (index, count) -> (index + 1) * count })
  }

  @Test
  fun `cells carry the population of their subpopulations`() {
    val cells =
      evaluateCells(
        VECTORS,
        testQuery(summands = listOf(0), maxFrequency = 2, groupingPaths = listOf(AGE_GROUP_PATH)),
      )

    assertThat(cells.associate { it.attributeValues to it.populationSize })
      .containsExactly(listOf(YOUNG), YOUNG_POPULATION_SIZE, listOf(OLD), OLD_POPULATION_SIZE)
  }

  @Test
  fun `cells carry the population of only the subpopulations matching the attribute filter`() {
    val filter = vidFilter {
      attributes.put(AGE_GROUP_PATH, populationAttributeValue { enumValue = OLD })
    }

    val cells =
      evaluateCells(VECTORS, testQuery(summands = listOf(0), maxFrequency = 2, filter = filter))

    assertThat(cells.single().populationSize).isEqualTo(OLD_POPULATION_SIZE)
  }

  @Test
  fun `cells returns one cell per grouping combination`() {
    val cells =
      evaluate(
        testQuery(
          summands = listOf(0, 1, 2),
          maxFrequency = 2,
          groupingPaths = listOf(AGE_GROUP_PATH),
        )
      )

    assertThat(cells)
      .containsExactly(
        CellView(
          queryId = QUERY_ID,
          attributeValues = listOf(YOUNG),
          frequencyHistogram = listOf(1L, 2L),
          impressions = 8L,
          sliceReach = mapOf(DATA_PROVIDER_A to 3L, DATA_PROVIDER_B to 1L),
        ),
        CellView(
          queryId = QUERY_ID,
          attributeValues = listOf(OLD),
          frequencyHistogram = listOf(1L, 1L),
          impressions = 3L,
          sliceReach = mapOf(DATA_PROVIDER_A to 1L, DATA_PROVIDER_B to 1L),
        ),
      )
      .inOrder()
  }

  @Test
  fun `cells returns an empty cell for a grouping combination no VID reached`() {
    // Vector 0 only reaches even positions.
    val cells =
      evaluate(
        testQuery(summands = listOf(0), maxFrequency = 1, groupingPaths = listOf(AGE_GROUP_PATH))
      )

    assertThat(cells.map { it.attributeValues })
      .containsExactly(listOf(YOUNG), listOf(OLD))
      .inOrder()
    assertThat(cells.last().frequencyHistogram).containsExactly(0L)
    assertThat(cells.last().impressions).isEqualTo(0L)
    assertThat(cells.last().sliceReach).isEmpty()
  }

  @Test
  fun `cells reports the DataProviders of the summand vectors`() {
    val evaluator =
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0, 2), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )

    assertThat(evaluator.cells().single().dataProviders)
      .containsExactly(DATA_PROVIDER_A, DATA_PROVIDER_B)
  }

  @Test
  fun `cells counts the cell's VIDs toward the slice of a reached-set DataProvider`() {
    // DATA_PROVIDER_B only filters: the cell holds the VIDs of vector 0 that vector 2 reached.
    val filter = vidFilter {
      reachClauses += VidFilterKt.reachClause { reachedSets += vectorSet { baseVectors += 2 } }
    }

    val cell: QueryEvaluator.Cell =
      evaluateCells(VECTORS, testQuery(summands = listOf(0), maxFrequency = 3, filter = filter))
        .single()

    // Position 2 only.
    assertThat(cell.reach).isEqualTo(1L)
    assertThat(cell.dataProviders).containsExactly(DATA_PROVIDER_A, DATA_PROVIDER_B)
    assertThat(cell.sliceReach).containsExactly(DATA_PROVIDER_A, 1L, DATA_PROVIDER_B, 1L)
  }

  @Test
  fun `cells counts the VIDs an unreached-set DataProvider leaves out toward its slice`() {
    // DATA_PROVIDER_B only filters: it removes position 2 from the VIDs of vector 0.
    val filter = vidFilter {
      reachClauses += VidFilterKt.reachClause { unreachedSet = vectorSet { baseVectors += 2 } }
    }

    val cell: QueryEvaluator.Cell =
      evaluateCells(VECTORS, testQuery(summands = listOf(0), maxFrequency = 3, filter = filter))
        .single()

    // Positions 0 and 4 are in the cell; position 2 is left out by vector 2.
    assertThat(cell.reach).isEqualTo(2L)
    assertThat(cell.dataProviders).containsExactly(DATA_PROVIDER_A, DATA_PROVIDER_B)
    assertThat(cell.sliceReach).containsExactly(DATA_PROVIDER_A, 2L, DATA_PROVIDER_B, 1L)
  }

  @Test
  fun `fingerprint is the TrusTEE fingerprint of the cell's combined frequency vector`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)

    assertThat(evaluateCells(VECTORS, query).single().fingerprint)
      .isEqualTo(
        DeterministicTruncatedLaplaceResultNoiser.fingerprint(
          intArrayOf(1, 1, 4, 2, 3, 0),
          contributionCount = 3,
        )
      )
  }

  @Test
  fun `fingerprint reads VIDs outside the cell as zero`() {
    val query =
      testQuery(
        summands = listOf(0, 1, 2),
        maxFrequency = 3,
        groupingPaths = listOf(AGE_GROUP_PATH),
      )

    val cells: Map<List<String?>, QueryEvaluator.Cell> =
      evaluateCells(VECTORS, query).associateBy { it.attributeValues }

    assertThat(cells.getValue(listOf(YOUNG)).fingerprint)
      .isEqualTo(
        DeterministicTruncatedLaplaceResultNoiser.fingerprint(
          intArrayOf(1, 0, 4, 0, 3, 0),
          contributionCount = 3,
        )
      )
    assertThat(cells.getValue(listOf(OLD)).fingerprint)
      .isEqualTo(
        DeterministicTruncatedLaplaceResultNoiser.fingerprint(
          intArrayOf(0, 1, 0, 2, 0, 0),
          contributionCount = 3,
        )
      )
  }

  @Test
  fun `fingerprint ignores the query id, summand order and max_frequency`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)
    val fingerprint: ByteArray = evaluateCells(VECTORS, query).single().fingerprint

    assertThat(evaluateCells(VECTORS, query.copy { id = "renamed" }).single().fingerprint)
      .isEqualTo(fingerprint)
    assertThat(
        evaluateCells(VECTORS, testQuery(summands = listOf(2, 0, 1), maxFrequency = 3))
          .single()
          .fingerprint
      )
      .isEqualTo(fingerprint)
    assertThat(evaluateCells(VECTORS, query.copy { maxFrequency = 1 }).single().fingerprint)
      .isEqualTo(fingerprint)
  }

  @Test
  fun `slice fingerprints are TrusTEE fingerprints of each DataProvider's counts in its slice`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)

    val cell: QueryEvaluator.Cell = evaluateCells(VECTORS, query).single()

    assertThat(cell.sliceFingerprints.getValue(DATA_PROVIDER_A))
      .isEqualTo(
        DeterministicTruncatedLaplaceResultNoiser.fingerprint(
          intArrayOf(1, 1, 3, 0, 3, 0),
          contributionCount = 2,
        )
      )
    assertThat(cell.sliceFingerprints.getValue(DATA_PROVIDER_B))
      .isEqualTo(
        DeterministicTruncatedLaplaceResultNoiser.fingerprint(
          intArrayOf(0, 0, 1, 2, 0, 0),
          contributionCount = 1,
        )
      )
  }

  @Test
  fun `fingerprint changes when a summand count changes`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)
    val changed = VECTORS.map { it.copyOf() }
    changed[2][3] = 1

    assertThat(evaluateCells(VECTORS, query).single().fingerprint)
      .isNotEqualTo(evaluateCells(changed, query).single().fingerprint)
  }

  @Test
  fun `fingerprint ignores counts of vectors outside the summands`() {
    val query = testQuery(summands = listOf(0, 1), maxFrequency = 3)
    val changed = VECTORS.map { it.copyOf() }
    changed[2][3] = 1

    assertThat(evaluateCells(VECTORS, query).single().fingerprint)
      .isEqualTo(evaluateCells(changed, query).single().fingerprint)
  }

  @Test
  fun `corrective pass reads failed DataProviders' summand vectors as zero`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)

    val cells = evaluateCorrective(query, mapOf(cellKey() to setOf(DATA_PROVIDER_B)))

    // Summed counts without vector 2 by position: 1, 1, 3, 0, 3, 0.
    assertThat(cells)
      .containsExactly(
        CellView(
          queryId = QUERY_ID,
          attributeValues = listOf(),
          frequencyHistogram = listOf(2L, 0L, 2L),
          impressions = 8L,
          sliceReach = mapOf(DATA_PROVIDER_A to 4L),
        )
      )
  }

  @Test
  fun `corrective pass reads failed DataProviders' reach clause vectors as zero`() {
    val filter = vidFilter {
      reachClauses += VidFilterKt.reachClause { reachedSets += vectorSet { baseVectors += 2 } }
    }
    val query = testQuery(summands = listOf(0, 1), maxFrequency = 3, filter = filter)

    val cells = evaluateCorrective(query, mapOf(cellKey() to setOf(DATA_PROVIDER_B)))

    assertThat(cells.single().frequencyHistogram).containsExactly(0L, 0L, 0L).inOrder()
  }

  @Test
  fun `corrective pass evaluates only the given cells`() {
    val query =
      testQuery(
        summands = listOf(0, 1, 2),
        maxFrequency = 3,
        groupingPaths = listOf(AGE_GROUP_PATH),
      )

    val cells = evaluateCorrective(query, mapOf(cellKey(YOUNG) to setOf(DATA_PROVIDER_B)))

    // Even positions without vector 2: 1, 3, 3.
    assertThat(cells)
      .containsExactly(
        CellView(
          queryId = QUERY_ID,
          attributeValues = listOf(YOUNG),
          frequencyHistogram = listOf(1L, 0L, 2L),
          impressions = 7L,
          sliceReach = mapOf(DATA_PROVIDER_A to 3L),
        )
      )
  }

  @Test
  fun `corrective fingerprint combines only the vectors of DataProviders that did not fail`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)
    val evaluator =
      QueryEvaluator.corrective(
        listOf(query),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
        mapOf(cellKey() to setOf(DATA_PROVIDER_B)),
      )
    evaluator.add(QueryEvaluator.VectorChunk(0, VECTORS))

    assertThat(evaluator.cells().single().fingerprint)
      .isEqualTo(
        DeterministicTruncatedLaplaceResultNoiser.fingerprint(
          intArrayOf(1, 1, 3, 0, 3, 0),
          contributionCount = 2,
        )
      )
  }

  @Test
  fun `corrective pass leaves failed DataProviders out of the cell's DataProviders`() {
    val evaluator =
      QueryEvaluator.corrective(
        listOf(testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
        mapOf(cellKey() to setOf(DATA_PROVIDER_B)),
      )
    evaluator.add(QueryEvaluator.VectorChunk(0, VECTORS))

    val cell: QueryEvaluator.Cell = evaluator.cells().single()

    assertThat(cell.dataProviders).containsExactly(DATA_PROVIDER_A)
    assertThat(cell.sliceFingerprints.keys).containsExactly(DATA_PROVIDER_A)
  }

  @Test
  fun `corrective throws for a cell that is not a cell of any query`() {
    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator.corrective(
        listOf(testQuery(summands = listOf(0), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
        mapOf(cellKey(YOUNG) to setOf(DATA_PROVIDER_B)),
      )
    }
  }

  @Test
  fun `cells reports null for a grouping path no subpopulation sets`() {
    val cells =
      evaluate(
        testQuery(summands = listOf(0), maxFrequency = 1, groupingPaths = listOf(UNSET_PATH))
      )

    assertThat(cells.single().attributeValues).isEqualTo(listOf(null))
  }

  @Test
  fun `constructor throws for a grouping path that is not a population attribute`() {
    val query =
      testQuery(summands = listOf(0), maxFrequency = 1, groupingPaths = listOf(UNKNOWN_PATH))

    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(listOf(query), DATA_PROVIDERS, ParitySubpopulationIndex)
    }
  }

  @Test
  fun `constructor throws for a repeated grouping path`() {
    val query =
      testQuery(
        summands = listOf(0),
        maxFrequency = 1,
        groupingPaths = listOf(AGE_GROUP_PATH, AGE_GROUP_PATH),
      )

    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(listOf(query), DATA_PROVIDERS, ParitySubpopulationIndex)
    }
  }

  @Test
  fun `constructor throws for an attribute filter on a field that is not a population attribute`() {
    val filter = vidFilter {
      attributes.put(UNKNOWN_PATH, populationAttributeValue { enumValue = FEMALE })
    }
    val query = testQuery(summands = listOf(0), maxFrequency = 1, filter = filter)

    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(listOf(query), DATA_PROVIDERS, ParitySubpopulationIndex)
    }
  }

  @Test
  fun `constructor throws for an attribute filter value that is not a value of the field`() {
    val filter = vidFilter {
      attributes.put(UNSET_PATH, populationAttributeValue { enumValue = "FEMLAE" })
    }
    val query = testQuery(summands = listOf(0), maxFrequency = 1, filter = filter)

    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(listOf(query), DATA_PROVIDERS, ParitySubpopulationIndex)
    }
  }

  @Test
  fun `cells returns cells in query order`() {
    val first = testQuery(summands = listOf(2), maxFrequency = 1).copy { id = "first" }
    val second = testQuery(summands = listOf(0), maxFrequency = 1).copy { id = "second" }

    val cells = evaluate(second, first)

    assertThat(cells.map { it.queryId }).containsExactly("second", "first").inOrder()
  }

  @Test
  fun `cells is the same however the vectors are chunked`() {
    val query = testQuery(summands = listOf(0, 1, 2), maxFrequency = 3)
    val evaluator = QueryEvaluator(listOf(query), DATA_PROVIDERS, ParitySubpopulationIndex)

    for (start in VECTORS[0].indices) {
      evaluator.add(
        QueryEvaluator.VectorChunk(start, VECTORS.map { it.copyOfRange(start, start + 1) })
      )
    }

    val cells: List<QueryEvaluator.Cell> = evaluator.cells()
    assertThat(cells.map { CellView(it) }).isEqualTo(evaluate(query))
    assertThat(cells.single().fingerprint)
      .isEqualTo(evaluateCells(VECTORS, query).single().fingerprint)
  }

  @Test
  fun `constructor throws when a query names a vector that is not held`() {
    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0, 3), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )
    }
  }

  @Test
  fun `constructor throws when a vector set repeats a vector`() {
    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0, 0), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )
    }
  }

  @Test
  fun `constructor throws when max_frequency is not positive`() {
    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0), maxFrequency = 0)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )
    }
  }

  @Test
  fun `constructor throws when query ids repeat`() {
    val query = testQuery(summands = listOf(0), maxFrequency = 1)

    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(listOf(query, query), DATA_PROVIDERS, ParitySubpopulationIndex)
    }
  }

  @Test
  fun `add throws when the chunk does not hold every vector`() {
    val evaluator =
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )

    assertFailsWith<IllegalArgumentException> {
      evaluator.add(QueryEvaluator.VectorChunk(0, VECTORS.take(2)))
    }
  }

  @Test
  fun `cells throws when the cells were already returned`() {
    val evaluator =
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )
    evaluator.cells()

    assertFailsWith<IllegalStateException> { evaluator.cells() }
  }

  @Test
  fun `add throws when the cells were already returned`() {
    val evaluator =
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0), maxFrequency = 1)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )
    evaluator.cells()

    assertFailsWith<IllegalStateException> { evaluator.add(QueryEvaluator.VectorChunk(0, VECTORS)) }
  }

  @Test
  fun `add accepts counts from 0 to 127`() {
    val cell: QueryEvaluator.Cell =
      evaluateCells(
          listOf(byteArrayOf(0, 127, 0, 0, 0, 0), ByteArray(VECTOR_SIZE), ByteArray(VECTOR_SIZE)),
          testQuery(summands = listOf(0), maxFrequency = 127),
        )
        .single()

    assertThat(cell.reach).isEqualTo(1L)
    assertThat(cell.frequencyHistogram.last()).isEqualTo(1L)
  }

  @Test
  fun `add throws for a negative count`() {
    // A signed byte of -1 or -128 is not a count of 255 or 128.
    for (negative in listOf<Byte>(-1, -128)) {
      assertFailsWith<IllegalArgumentException> {
        evaluateCells(
          listOf(
            byteArrayOf(0, negative, 0, 0, 0, 0),
            ByteArray(VECTOR_SIZE),
            ByteArray(VECTOR_SIZE),
          ),
          testQuery(summands = listOf(0), maxFrequency = 1),
        )
      }
    }
  }

  @Test
  fun `constructor throws when max_frequency is above 127`() {
    assertFailsWith<IllegalArgumentException> {
      QueryEvaluator(
        listOf(testQuery(summands = listOf(0), maxFrequency = 128)),
        DATA_PROVIDERS,
        ParitySubpopulationIndex,
      )
    }
  }

  @Test
  fun `cells fold summed frequencies above 127 into the last bin`() {
    // Position 1 sums 127 + 100 = 227, position 3 sums 127 + 127 + 127 = 381.
    val cell: QueryEvaluator.Cell =
      evaluateCells(
          listOf(
            byteArrayOf(0, 127, 0, 127, 0, 0),
            byteArrayOf(0, 100, 0, 127, 0, 0),
            byteArrayOf(0, 0, 0, 127, 0, 0),
          ),
          testQuery(summands = listOf(0, 1, 2), maxFrequency = 127),
        )
        .single()

    assertThat(cell.histogram.size).isEqualTo(127)
    assertThat(cell.frequencyHistogram[126]).isEqualTo(2L)
    assertThat(cell.frequencyHistogram.sum()).isEqualTo(2L)
    assertThat(cell.impressions).isEqualTo(227L + 381L)
  }

  /** A [QueryEvaluator.Cell] with value equality. */
  private data class CellView(
    val queryId: String,
    val attributeValues: List<String?>,
    val frequencyHistogram: List<Long>,
    val impressions: Long,
    val sliceReach: Map<String, Long>,
  ) {
    constructor(
      cell: QueryEvaluator.Cell
    ) : this(
      cell.queryId,
      cell.attributeValues,
      cell.frequencyHistogram.toList(),
      cell.impressions,
      cell.sliceReach,
    )
  }

  /** Even positions fall in subpopulation 0 ([YOUNG]), odd ones in subpopulation 1 ([OLD]). */
  private object ParitySubpopulationIndex : SubpopulationIndex {
    override val subpopulationCount: Int = 2
    override val vectorSize: Int = VECTOR_SIZE
    override val samplingWidth: Double = 1.0

    override fun subpopulationOf(position: Int): Int = position % 2

    override fun attributeValue(subpopulation: Int, path: String): String? =
      if (path == AGE_GROUP_PATH) listOf(YOUNG, OLD)[subpopulation] else null

    override fun attributeSymbols(path: String): Set<String>? =
      when (path) {
        AGE_GROUP_PATH -> setOf(YOUNG, OLD)
        UNSET_PATH -> setOf(FEMALE, MALE)
        else -> null
      }

    override fun populationSize(subpopulation: Int): Long =
      listOf(YOUNG_POPULATION_SIZE, OLD_POPULATION_SIZE)[subpopulation]
  }

  companion object {
    private const val QUERY_ID = "query"
    private const val AGE_GROUP_PATH = "person.age_group"
    private const val UNSET_PATH = "person.gender"
    private const val FEMALE = "FEMALE"
    private const val MALE = "MALE"
    private const val UNKNOWN_PATH = "person.gendr"
    private const val YOUNG = "YEARS_18_TO_34"
    private const val OLD = "YEARS_35_TO_54"
    private const val YOUNG_POPULATION_SIZE = 100L
    private const val OLD_POPULATION_SIZE = 200L
    private const val DATA_PROVIDER_A = "dataProviders/a"
    private const val DATA_PROVIDER_B = "dataProviders/b"

    /** Base vectors 0 and 1 come from [DATA_PROVIDER_A], vector 2 from [DATA_PROVIDER_B]. */
    private val DATA_PROVIDERS = listOf(DATA_PROVIDER_A, DATA_PROVIDER_A, DATA_PROVIDER_B)
    private const val VECTOR_SIZE = 6
    private val VECTORS: List<ByteArray> =
      listOf(
        byteArrayOf(1, 0, 2, 0, 3, 0),
        byteArrayOf(0, 1, 1, 0, 0, 0),
        byteArrayOf(0, 0, 1, 2, 0, 0),
      )

    private fun testQuery(
      summands: List<Int>,
      maxFrequency: Int,
      filter: VidFilter? = null,
      groupingPaths: List<String> = listOf(),
    ): Query {
      val summandSet = vectorSet { baseVectors += summands }
      return query {
        id = QUERY_ID
        this.summands = summandSet
        if (filter != null) vidFilter = filter
        this.groupingPaths += groupingPaths
        this.maxFrequency = maxFrequency
      }
    }

    private fun evaluate(vararg queries: Query): List<CellView> =
      evaluateCells(VECTORS, *queries).map { CellView(it) }

    private fun evaluateCells(
      vectors: List<ByteArray>,
      vararg queries: Query,
    ): List<QueryEvaluator.Cell> {
      val evaluator = QueryEvaluator(queries.toList(), DATA_PROVIDERS, ParitySubpopulationIndex)
      evaluator.add(QueryEvaluator.VectorChunk(0, vectors))
      return evaluator.cells()
    }

    private fun evaluateCorrective(
      query: Query,
      failedDataProviders: Map<QueryEvaluator.CellKey, Set<String>>,
    ): List<CellView> {
      val evaluator =
        QueryEvaluator.corrective(
          listOf(query),
          DATA_PROVIDERS,
          ParitySubpopulationIndex,
          failedDataProviders,
        )
      evaluator.add(QueryEvaluator.VectorChunk(0, VECTORS))
      return evaluator.cells().map { CellView(it) }
    }

    private fun cellKey(vararg attributeValues: String?) =
      QueryEvaluator.CellKey(QUERY_ID, attributeValues.toList())
  }
}
