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
import org.wfanet.measurement.api.v2alpha.MeasurementKt.ResultKt.MultiMeasurementResultKt.QueryResultKt
import org.wfanet.measurement.api.v2alpha.PopulationAttributeValue
import org.wfanet.measurement.api.v2alpha.populationAttributeValue
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.internal.duchy.NoiseMechanism
import org.wfanet.measurement.measurementconsumer.stats.FrequencyVectorBasedVariance

@RunWith(JUnit4::class)
class CellReleaserTest {
  @Test
  fun `release returns exact figures without noise or thresholds`() {
    val releaser =
      CellReleaser(
        resultMinimumThresholds = null,
        noise = noise(NO_NOISE),
        vidSamplingIntervalWidth = FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        reportedImpressions = null,
      )

    assertThat(released)
      .isEqualTo(
        QueryResultKt.cell {
          attributeValues += populationAttributeValue { enumValue = YOUNG }
          attributeValues += PopulationAttributeValue.getDefaultInstance()
          reach = 6L
          reachVariance = 0.0
          impressions = 13L
          impressionVariance = 0.0
          frequencyBins += listOf(3L, 1L, 2L)
          frequencyBinVariance += listOf(0.0, 0.0, 0.0)
          populationSize = POPULATION_SIZE
        }
      )
  }

  @Test
  fun `release suppresses a cell whose reach is below min_users`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 7, minImpressions = 1),
        noise(NO_NOISE),
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        reportedImpressions = null,
      )

    assertThat(released).isEqualTo(suppressedCell(binCount = 3))
  }

  @Test
  fun `release compares scaled reach against min_users`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 7, minImpressions = 1),
        noise(NO_NOISE),
        vidSamplingIntervalWidth = 0.5,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        reportedImpressions = null,
      )

    // The in-sample reach of 6 is below min_users, but its scaled 12 is not.
    assertThat(released.suppressed).isFalse()
    assertThat(released.reach).isEqualTo(12L)
  }

  @Test
  fun `release scales 10 users at a 10 percent sample to meet min_users of 100`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 100, minImpressions = 1),
        noise(NO_NOISE),
        // A configured 10% sample, which the index reports exactly.
        vidSamplingIntervalWidth = 0.1,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(testCell(longArrayOf(10L), impressions = 10L), reportedImpressions = null)

    assertThat(released.suppressed).isFalse()
    assertThat(released.reach).isEqualTo(100L)
  }

  @Test
  fun `release scales figures counted from the vectors by the sampling width`() {
    val releaser =
      CellReleaser(
        resultMinimumThresholds = null,
        noise = noise(NO_NOISE),
        vidSamplingIntervalWidth = 0.5,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        reportedImpressions = null,
      )

    // At width 0.5 a count c of the 1,000 VIDs has sampling variance c (1000 - c) / 999.
    assertThat(released)
      .isEqualTo(
        QueryResultKt.cell {
          attributeValues += populationAttributeValue { enumValue = YOUNG }
          attributeValues += PopulationAttributeValue.getDefaultInstance()
          reach = 12L
          reachVariance = 12.0 * 988 / 999
          impressions = 26L
          // The largest count in the cell, 3, bounds each VID's impressions.
          impressionVariance = 3.0 * 26
          frequencyBins += listOf(6L, 2L, 4L)
          frequencyBinVariance += listOf(6.0 * 994 / 999, 2.0 * 998 / 999, 4.0 * 996 / 999)
          populationSize = POPULATION_SIZE
        }
      )
  }

  @Test
  fun `release adds the sampling variance to the scaled noise variance`() {
    val cell = testCell(longArrayOf(30L, 10L, 20L), impressions = 130L)
    val full =
      CellReleaser(null, noise(TRUNCATED_LAPLACE), FULL_SAMPLING_WIDTH, POPULATION_SIZE)
        .release(cell, reportedImpressions = null)

    val half =
      CellReleaser(null, noise(TRUNCATED_LAPLACE), vidSamplingIntervalWidth = 0.5, POPULATION_SIZE)
        .release(cell, reportedImpressions = null)

    assertThat(half.reach).isEqualTo(full.reach * 2)
    assertThat(half.reachVariance)
      .isWithin(TOLERANCE)
      .of(full.reachVariance * 4 + halfWidthSamplingVariance(half.reach))
    assertThat(half.frequencyBinsList).isEqualTo(full.frequencyBinsList.map { it * 2 })
    for ((index, variance) in half.frequencyBinVarianceList.withIndex()) {
      assertThat(variance)
        .isWithin(TOLERANCE)
        .of(
          full.frequencyBinVarianceList[index] * 4 +
            halfWidthSamplingVariance(half.frequencyBinsList[index])
        )
    }
    assertThat(half.impressions).isEqualTo(full.impressions * 2)
    val clip: Int = checkNotNull(noise(TRUNCATED_LAPLACE).impressions(cell).clip)
    assertThat(half.impressionVariance)
      .isWithin(TOLERANCE)
      .of(full.impressionVariance * 4 + clip.toDouble() * half.impressions)
  }

  @Test
  fun `release computes the reach variance as the measurement consumer does`() {
    val cell = testCell(longArrayOf(30L, 10L, 20L), impressions = 130L)
    val noise = noise(TRUNCATED_LAPLACE)

    val released =
      CellReleaser(null, noise, vidSamplingIntervalWidth = 0.5, POPULATION_SIZE)
        .release(cell, reportedImpressions = null)

    assertThat(released.reachVariance)
      .isWithin(TOLERANCE)
      .of(
        FrequencyVectorBasedVariance.reachVariance(
          // Half of the population's VIDs are in the sampling interval.
          frequencyVectorSize = POPULATION_SIZE / 2,
          vidSamplingIntervalWidth = 0.5,
          reach = released.reach,
          reachNoiseVariance = noise.unitVariance,
        )
      )
  }

  @Test
  fun `release computes sampling variance against the whole population`() {
    // The cell's group holds a fifth of the population.
    val cell =
      testCell(longArrayOf(30L, 10L, 20L), impressions = 130L, populationSize = POPULATION_SIZE / 5)
    val noise = noise(TRUNCATED_LAPLACE)

    val released =
      CellReleaser(null, noise, vidSamplingIntervalWidth = 0.5, populationSize = POPULATION_SIZE)
        .release(cell, reportedImpressions = null)

    assertThat(released.populationSize).isEqualTo(POPULATION_SIZE / 5)
    assertThat(released.reachVariance)
      .isWithin(TOLERANCE)
      .of(noise.unitVariance * 4 + halfWidthSamplingVariance(released.reach))
    for ((index, variance) in released.frequencyBinVarianceList.withIndex()) {
      assertThat(variance)
        .isWithin(TOLERANCE)
        .of(noise.unitVariance * 4 + halfWidthSamplingVariance(released.frequencyBinsList[index]))
    }
  }

  @Test
  fun `release keeps the noise variance alone at full sampling width`() {
    val cell = testCell(longArrayOf(30L, 10L, 20L), impressions = 130L)
    val noise = noise(TRUNCATED_LAPLACE)

    val released =
      CellReleaser(null, noise, FULL_SAMPLING_WIDTH, POPULATION_SIZE)
        .release(cell, reportedImpressions = null)

    assertThat(released.reachVariance).isEqualTo(noise.unitVariance)
    assertThat(released.frequencyBinVarianceList)
      .containsExactly(noise.unitVariance, noise.unitVariance, noise.unitVariance)
    assertThat(released.impressionVariance).isEqualTo(noise.impressions(cell).variance)
  }

  @Test
  fun `release keeps reported impressions unscaled`() {
    val releaser =
      CellReleaser(
        resultMinimumThresholds = null,
        noise = noise(NO_NOISE),
        vidSamplingIntervalWidth = 0.5,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        MultimeasurementEvaluator.ReportedImpressions(value = 20L, variance = 4.0),
      )

    assertThat(released.reach).isEqualTo(12L)
    assertThat(released.impressions).isEqualTo(20L)
    assertThat(released.impressionVariance).isEqualTo(4.0)
  }

  @Test
  fun `release thresholds reported impressions without scaling them`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 1, minImpressions = 30),
        noise(NO_NOISE),
        vidSamplingIntervalWidth = 0.5,
        populationSize = POPULATION_SIZE,
      )

    // The reported 20 cover the whole population, so they stay below min_impressions.
    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        MultimeasurementEvaluator.ReportedImpressions(value = 20L, variance = 0.0),
      )

    assertThat(released).isEqualTo(suppressedCell(binCount = 3))
  }

  @Test
  fun `constructor throws for a sampling width outside the unit interval`() {
    assertFailsWith<IllegalArgumentException> {
      CellReleaser(null, noise(NO_NOISE), vidSamplingIntervalWidth = 0.0, POPULATION_SIZE)
    }
    assertFailsWith<IllegalArgumentException> {
      CellReleaser(null, noise(NO_NOISE), vidSamplingIntervalWidth = 1.5, POPULATION_SIZE)
    }
  }

  @Test
  fun `release suppresses a cell whose impressions are below min_impressions`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 1, minImpressions = 14),
        noise(NO_NOISE),
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        reportedImpressions = null,
      )

    assertThat(released).isEqualTo(suppressedCell(binCount = 3))
  }

  @Test
  fun `release thresholds the reported impressions instead of the counted ones`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 1, minImpressions = 14),
        noise(NO_NOISE),
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    // The cell counts 13 impressions, below min_impressions; the reported 20 clear it.
    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        MultimeasurementEvaluator.ReportedImpressions(value = 20L, variance = 4.0),
      )

    assertThat(released.suppressed).isFalse()
    assertThat(released.impressions).isEqualTo(20L)
    assertThat(released.impressionVariance).isEqualTo(4.0)
    assertThat(released.reach).isEqualTo(6L)
  }

  @Test
  fun `release suppresses a cell whose reported impressions are below min_impressions`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 1, minImpressions = 10),
        noise(NO_NOISE),
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    // The cell counts 13 impressions, which clear min_impressions; the reported 5 do not.
    val released =
      releaser.release(
        testCell(longArrayOf(3L, 1L, 2L), impressions = 13L),
        MultimeasurementEvaluator.ReportedImpressions(value = 5L, variance = 0.0),
      )

    assertThat(released).isEqualTo(suppressedCell(binCount = 3))
  }

  @Test
  fun `release folds failing bins down from the top`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 2, minImpressions = 1),
        noise(NO_NOISE),
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(5L, 1L, 1L), impressions = 10L),
        reportedImpressions = null,
      )

    // Bin 3 fails and folds into bin 2, which then holds 2 and passes.
    assertThat(released.frequencyBinsList).containsExactly(5L, 2L, 0L).inOrder()
    assertThat(released.reach).isEqualTo(7L)
    assertThat(released.suppressed).isFalse()
  }

  @Test
  fun `release folds by frequency times count against min_impressions`() {
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 1, minImpressions = 7),
        noise(NO_NOISE),
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    val released =
      releaser.release(
        testCell(longArrayOf(9L, 3L, 2L), impressions = 21L),
        reportedImpressions = null,
      )

    // Bin 3 holds 3 * 2 = 6 impressions and folds into bin 2, which then holds 2 * 5 = 10.
    assertThat(released.frequencyBinsList).containsExactly(9L, 5L, 0L).inOrder()
  }

  @Test
  fun `release carries a folded bin's variance into the lower bin`() {
    val noise = noise(TRUNCATED_LAPLACE)
    val releaser =
      CellReleaser(
        ResultMinimumThresholds(minUsers = 50, minImpressions = 1),
        noise,
        FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    // The top bin stays below 50 and the others above it whatever the bounded draws are.
    val cell = testCell(longArrayOf(1_000L, 1_000L, 1L), impressions = 3_003L)
    val released = releaser.release(cell, reportedImpressions = null)

    assertThat(released.frequencyBinsList.last()).isEqualTo(0L)
    assertThat(released.frequencyBinVarianceList)
      .containsExactly(noise.unitVariance, 2 * noise.unitVariance, 0.0)
      .inOrder()
    assertThat(released.reachVariance).isEqualTo(noise.unitVariance)
    assertThat(released.impressionVariance).isEqualTo(noise.impressions(cell).variance)
  }

  @Test
  fun `release is deterministic under truncated Laplace noise`() {
    val cell = testCell(longArrayOf(100L, 50L, 25L), impressions = 275L)

    val first =
      CellReleaser(null, noise(TRUNCATED_LAPLACE), FULL_SAMPLING_WIDTH, POPULATION_SIZE)
        .release(cell, reportedImpressions = null)
    val second =
      CellReleaser(null, noise(TRUNCATED_LAPLACE), FULL_SAMPLING_WIDTH, POPULATION_SIZE)
        .release(cell, reportedImpressions = null)

    assertThat(first).isEqualTo(second)
  }

  @Test
  fun `suppressed returns zero metrics and sets suppressed`() {
    val releaser =
      CellReleaser(
        resultMinimumThresholds = null,
        noise = noise(NO_NOISE),
        vidSamplingIntervalWidth = FULL_SAMPLING_WIDTH,
        populationSize = POPULATION_SIZE,
      )

    val suppressed = releaser.suppressed(testCell(longArrayOf(3L, 1L), impressions = 5L))

    assertThat(suppressed).isEqualTo(suppressedCell(binCount = 2))
    assertThat(suppressed.hasReachVariance()).isFalse()
  }

  companion object {
    private const val YOUNG = "YEARS_18_TO_34"
    private const val FULL_SAMPLING_WIDTH = 1.0
    private const val POPULATION_SIZE = 1000L
    private const val TOLERANCE = 1e-9
    private val NO_NOISE = CellPrivacyParams(NoiseMechanism.NONE, resultMinimumThresholds = null)
    private val TRUNCATED_LAPLACE =
      CellPrivacyParams(
        NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        ResultMinimumThresholds(minUsers = 1, minImpressions = 1),
      )

    private fun noise(params: CellPrivacyParams) = CellNoise(params)

    /**
     * The sampling variance of a released count of [POPULATION_SIZE] VIDs at width 0.5, scaled up:
     * 0.5 * 0.5 * count * (N - count) / (N - 1) / 0.5^2.
     */
    private fun halfWidthSamplingVariance(count: Long): Double =
      count.toDouble() * (POPULATION_SIZE - count) / (POPULATION_SIZE - 1)

    private fun testCell(
      histogram: LongArray,
      impressions: Long,
      populationSize: Long = POPULATION_SIZE,
    ) =
      QueryEvaluator.Cell(
        queryId = "query",
        groupingPaths = listOf("person.age_group", "person.gender"),
        attributeValues = listOf(YOUNG, null),
        histogram = histogram,
        maxFrequency = histogram.size,
        impressions = impressions,
        populationSize = populationSize,
        sliceReach = mapOf(),
        dataProviders = setOf(),
        fingerprint = byteArrayOf(0),
      )

    private fun suppressedCell(binCount: Int) =
      QueryResultKt.cell {
        attributeValues += populationAttributeValue { enumValue = YOUNG }
        attributeValues += PopulationAttributeValue.getDefaultInstance()
        reach = 0L
        impressions = 0L
        frequencyBins += List(binCount) { 0L }
        suppressed = true
        populationSize = POPULATION_SIZE
      }
  }
}
