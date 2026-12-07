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
import com.google.protobuf.ByteString
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.computation.ResultNoiser
import org.wfanet.measurement.internal.duchy.NoiseMechanism

@RunWith(JUnit4::class)
class CellNoiseTest {
  @Test
  fun `cellNoiser releases exact figures under no noise`() {
    val noiser = CellNoise(NO_NOISE).cellNoiser(testCell())

    assertThat(noiser.noiseReach(5L)).isEqualTo(5L)
    assertThat(noiser.noiseFrequencyBucket(0, 3L)).isEqualTo(3L)
  }

  @Test
  fun `impressions are exact and uncapped with zero variance under no noise`() {
    val noise = CellNoise(NO_NOISE)

    assertThat(noise.unitVariance).isEqualTo(0.0)
    assertThat(noise.impressions(testCell(histogram = longArrayOf(0L, 0L, 1L), impressions = 200L)))
      .isEqualTo(CellNoise.Impressions(value = 200L, variance = 0.0, clip = null))
  }

  @Test
  fun `publicNoiseMechanism reports the configured mechanism`() {
    assertThat(CellNoise(NO_NOISE).publicNoiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.NONE)
    assertThat(CellNoise(TRUNCATED_LAPLACE).publicNoiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
  }

  @Test
  fun `truncated Laplace variances are positive and below the untruncated variance`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    // The untruncated variance of a unit-sensitivity draw at epsilon 1 is 2.
    assertThat(noise.unitVariance).isGreaterThan(0.0)
    assertThat(noise.unitVariance).isLessThan(2.0)
  }

  @Test
  fun `impressions under noise are deterministic with a positive variance`() {
    val cell = testCell(histogram = heavyHistogram(), impressions = HEAVY_IMPRESSIONS)
    val first = CellNoise(TRUNCATED_LAPLACE).impressions(cell)
    val second = CellNoise(TRUNCATED_LAPLACE).impressions(cell)

    assertThat(first).isEqualTo(second)
    assertThat(first.variance).isGreaterThan(0.0)
    assertThat(first.value).isAtLeast(0L)
  }

  @Test
  fun `impressions under noise depend on the canonical query`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)
    val cell = testCell(histogram = heavyHistogram(), impressions = HEAVY_IMPRESSIONS)
    val otherQueryCell =
      testCell(
        canonicalQuery = OTHER_CANONICAL_QUERY,
        histogram = heavyHistogram(),
        impressions = HEAVY_IMPRESSIONS,
      )

    assertThat(noise.impressions(cell)).isNotEqualTo(noise.impressions(otherQueryCell))
  }

  @Test
  fun `cellNoiser draws are deterministic`() {
    val first = CellNoise(TRUNCATED_LAPLACE).cellNoiser(testCell())
    val second = CellNoise(TRUNCATED_LAPLACE).cellNoiser(testCell())

    assertThat(draws(first)).isEqualTo(draws(second))
  }

  @Test
  fun `cellNoiser draws do not depend on the query id`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    assertThat(draws(noise.cellNoiser(testCell(queryId = "other"))))
      .isEqualTo(draws(noise.cellNoiser(testCell())))
  }

  @Test
  fun `cellNoiser draws depend on the canonical query`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    assertThat(draws(noise.cellNoiser(testCell())))
      .isNotEqualTo(draws(noise.cellNoiser(testCell(canonicalQuery = OTHER_CANONICAL_QUERY))))
  }

  @Test
  fun `cellNoiser draws depend on the grouping values`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    assertThat(draws(noise.cellNoiser(testCell(attributeValues = listOf("A")))))
      .isNotEqualTo(draws(noise.cellNoiser(testCell(attributeValues = listOf("B")))))
  }

  @Test
  fun `cellNoiser tells an unset grouping value from an empty one`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    assertThat(draws(noise.cellNoiser(testCell(attributeValues = listOf(null)))))
      .isNotEqualTo(draws(noise.cellNoiser(testCell(attributeValues = listOf("")))))
  }

  @Test
  fun `cellNoiser draws depend on the fingerprint`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    assertThat(draws(noise.cellNoiser(testCell(fingerprint = byteArrayOf(1)))))
      .isNotEqualTo(draws(noise.cellNoiser(testCell(fingerprint = byteArrayOf(2)))))
  }

  @Test
  fun `sliceNoiser draws differ by DataProvider and from the cell draws`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)
    val cell = testCell()

    assertThat(draws(noise.sliceNoiser(cell, DATA_PROVIDER_A)))
      .isNotEqualTo(draws(noise.sliceNoiser(cell, DATA_PROVIDER_B)))
    assertThat(draws(noise.sliceNoiser(cell, DATA_PROVIDER_A)))
      .isNotEqualTo(draws(noise.cellNoiser(cell)))
  }

  @Test
  fun `sliceNoiser draws depend on the slice fingerprint and not the cell fingerprint`() {
    val noise = CellNoise(TRUNCATED_LAPLACE)

    assertThat(draws(noise.sliceNoiser(testCell(fingerprint = byteArrayOf(1)), DATA_PROVIDER_A)))
      .isEqualTo(draws(noise.sliceNoiser(testCell(fingerprint = byteArrayOf(2)), DATA_PROVIDER_A)))
    assertThat(
        draws(noise.sliceNoiser(testCell(sliceFingerprintA = byteArrayOf(1)), DATA_PROVIDER_A))
      )
      .isNotEqualTo(
        draws(noise.sliceNoiser(testCell(sliceFingerprintA = byteArrayOf(2)), DATA_PROVIDER_A))
      )
  }

  @Test
  fun `CellPrivacyParams throws for an unsupported noise mechanism`() {
    assertFailsWith<IllegalArgumentException> {
      CellPrivacyParams(NoiseMechanism.CONTINUOUS_GAUSSIAN, resultMinimumThresholds = null)
    }
  }

  @Test
  fun `CellPrivacyParams throws for an impression cap outside 1 to 127`() {
    for (cap in listOf(0, Byte.MAX_VALUE + 1)) {
      assertFailsWith<IllegalArgumentException> {
        CellPrivacyParams(
          NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
          ResultMinimumThresholds(minUsers = 1, minImpressions = 1, reachMaxFrequencyPerUser = cap),
        )
      }
    }
  }

  @Test
  fun `CellPrivacyParams throws for a non-positive threshold`() {
    assertFailsWith<IllegalArgumentException> {
      CellPrivacyParams(
        NoiseMechanism.NONE,
        ResultMinimumThresholds(minUsers = 0, minImpressions = 1),
      )
    }
  }

  @Test
  fun `CellPrivacyParams throws for truncated Laplace noise without thresholds`() {
    assertFailsWith<IllegalArgumentException> {
      CellPrivacyParams(
        NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        resultMinimumThresholds = null,
      )
    }
  }

  @Test
  fun `compiled-in TrusTEE v2 params noise every cell with truncated Laplace`() {
    val noise = CellNoise(TrusTeeV2PrivacyParams.CELL_PRIVACY_PARAMS)

    assertThat(noise.publicNoiseMechanism)
      .isEqualTo(ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE)
    assertThat(TrusTeeV2PrivacyParams.CELL_PRIVACY_PARAMS.resultMinimumThresholds)
      .isEqualTo(
        ResultMinimumThresholds(
          minUsers = TrusTeeV2PrivacyParams.MIN_USERS,
          minImpressions = TrusTeeV2PrivacyParams.MIN_IMPRESSIONS,
        )
      )
  }

  companion object {
    private val CANONICAL_QUERY: ByteString = ByteString.copyFromUtf8("query")
    private val OTHER_CANONICAL_QUERY: ByteString = ByteString.copyFromUtf8("other query")
    private const val DATA_PROVIDER_A = "a"
    private const val DATA_PROVIDER_B = "b"
    private val NO_NOISE = CellPrivacyParams(NoiseMechanism.NONE, resultMinimumThresholds = null)
    private val TRUNCATED_LAPLACE =
      CellPrivacyParams(
        NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        ResultMinimumThresholds(minUsers = 1, minImpressions = 1),
      )

    /**
     * Returns many draws of [noiser], so that two differently seeded noisers are all but certain to
     * differ even though each draw rounds into a small range.
     */
    private fun draws(noiser: ResultNoiser): List<Long> =
      List(DRAW_COUNT) { noiser.noiseFrequencyBucket(it, 1_000L) } + noiser.noiseReach(1_000L)

    private const val DRAW_COUNT = 32

    /** 1,000 VIDs at each frequency from 1 to 5. */
    private fun heavyHistogram(): LongArray =
      LongArray(QueryEvaluator.MAX_VECTOR_COUNT) { if (it < 5) 1_000L else 0L }

    private const val HEAVY_IMPRESSIONS = 15_000L

    private fun testCell(
      queryId: String = "query",
      canonicalQuery: ByteString = CANONICAL_QUERY,
      attributeValues: List<String?> = listOf("A"),
      fingerprint: ByteArray = byteArrayOf(0),
      sliceFingerprintA: ByteArray = byteArrayOf(0),
      histogram: LongArray = longArrayOf(1L),
      impressions: Long = 1L,
    ) =
      QueryEvaluator.Cell(
        queryId = queryId,
        canonicalQuery = canonicalQuery,
        groupingPaths = listOf("person.age_group"),
        attributeValues = attributeValues,
        histogram = histogram,
        maxFrequency = histogram.size,
        impressions = impressions,
        populationSize = 1L,
        sliceReach = mapOf(),
        dataProviders = setOf(DATA_PROVIDER_A, DATA_PROVIDER_B),
        fingerprint = fingerprint,
        sliceFingerprints =
          mapOf(DATA_PROVIDER_A to sliceFingerprintA, DATA_PROVIDER_B to byteArrayOf(0)),
      )
  }
}
