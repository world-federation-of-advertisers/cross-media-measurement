/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.testing

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.Truth.assertWithMessage
import com.google.type.DayOfWeek
import java.time.LocalDate
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import kotlin.math.ceil
import kotlin.math.roundToLong
import kotlin.math.sqrt
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceParams
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.DimensionSpecKt
import org.wfanet.measurement.reporting.v2alpha.ResultGroup
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

/** Cross-publisher, qualification and weekly checks for the three-aggregator fixture. */
internal class MultiEdpEntityKeyReportChecks(
  private val scenario: EntityKeyReportTestScenario,
  private val demographicCells: Set<String>,
  includeFrequencyBreakdowns: Boolean = false,
  /** Whether the report's values are released without noise correction. */
  private val uncorrected: Boolean = false,
  private val useTrusTeeUniqueReachBounds: Boolean = true,
) {
  private data class Group(
    val title: String,
    val weekly: Boolean,
    val demographics: Boolean,
    val frequency: Boolean = !weekly,
    val components: Boolean = weekly,
    val cumulativeUnique: Boolean = false,
  ) {
    val componentFrequency: Boolean
      get() = frequency && !cumulativeUnique
  }

  private val groups =
    listOf(
      Group(
        "Total reach, frequency and impressions",
        weekly = false,
        demographics = false,
        components = true,
        cumulativeUnique = true,
      ),
      Group(
        "Weekly publisher unique reach and cumulative union reach by age and gender",
        true,
        true,
      ),
    ) +
      if (includeFrequencyBreakdowns) {
        listOf(
          Group(
            "Total reach, frequency and impressions by age and gender",
            weekly = false,
            demographics = true,
            components = true,
          ),
          Group(
            "Weekly reach, frequency and impressions by age and gender",
            weekly = true,
            demographics = true,
            frequency = true,
          ),
        )
      } else emptyList()
  val qualificationFilters =
    listOf("ami", "mrc").map {
      reportingImpressionQualificationFilter {
        impressionQualificationFilter = "impressionQualificationFilters/" + it
      }
    }
  val resultGroupSpecs =
    groups.map { group ->
      resultGroupSpec {
        title = group.title
        reportingUnit = reportingUnit { components += scenario.dataProviders.map { it.name } }
        metricFrequency = metricFrequencySpec {
          if (group.weekly) weekly = DayOfWeek.MONDAY else total = true
        }
        dimensionSpec = dimensionSpec {
          if (group.demographics)
            grouping = DimensionSpecKt.grouping { eventTemplateFields += listOf(GENDER, AGE) }
        }
        resultGroupMetricSpec = resultGroupMetricSpec {
          reportingUnit =
            ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
              if (group.weekly && group.frequency) {
                // Frequency is supported per week, without cumulative weekly frequency.
                nonCumulative = frequencySpec()
              } else {
                cumulative = if (group.frequency) frequencySpec() else reachSpec()
              }
            }
          if (group.components) {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                if (group.weekly) {
                  nonCumulative = if (group.frequency) frequencySpec() else reachSpec()
                  if (!group.frequency) {
                    // Component reach is required by the current unique-reach renderer.
                    nonCumulativeUnique =
                      ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                  }
                } else {
                  cumulative = if (group.componentFrequency) frequencySpec() else reachSpec()
                  if (group.cumulativeUnique) {
                    cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                  }
                }
              }
          }
        }
      }
    }

  /** Values that failed a check, so that one run reports every one of them. */
  private class Mismatches {
    private val messages = mutableListOf<String>()

    fun collect(subject: String, verification: () -> Unit) {
      try {
        verification()
      } catch (e: AssertionError) {
        messages += "$subject: ${e.message}"
      }
    }

    fun throwIfAny() {
      if (messages.isNotEmpty()) {
        throw AssertionError("${messages.size} mismatches:\n" + messages.joinToString("\n"))
      }
    }
  }

  /** The VID sampling interval width of the report being verified. */
  private var samplingWidth: Double = FULL_SAMPLING_WIDTH

  /**
   * Verifies the shape and values of [report].
   *
   * @param samplingWidth the VID sampling interval width [report] was computed at. Uncorrected
   *   values sampled below full width are scaled up, so their noise is too, and sums over them
   *   differ from unsampled counts by sampling error as well.
   * @throws AssertionError on the first wrong label or missing row, or with every wrong value
   */
  fun verify(report: BasicReport, samplingWidth: Double = FULL_SAMPLING_WIDTH) {
    require(samplingWidth > 0.0 && samplingWidth <= FULL_SAMPLING_WIDTH) {
      "Sampling width must be in (0, 1], got $samplingWidth"
    }
    this.samplingWidth = samplingWidth
    val mismatches = Mismatches()
    assertThat(demographicCells).hasSize(6)
    assertThat(report.resultGroupsList.map { it.title })
      .containsExactlyElementsIn(groups.map { it.title })
    for (group in groups) {
      val results = report.resultGroupsList.single { it.title == group.title }.resultsList
      assertThat(results.map { it.metadata.filter.impressionQualificationFilter }.toSet())
        .containsExactlyElementsIn(qualificationFilters.map { it.impressionQualificationFilter })
      for (mrc in listOf(false, true)) {
        val qualified =
          results.filter { it.metadata.filter.impressionQualificationFilter == filter(mrc) }
        val ends =
          if (group.weekly) scenario.weeklyPeriods.map { it.second } else listOf(scenario.reportEnd)
        assertThat(qualified.map { it.metadata.metricEndTime }.toSet())
          .containsExactlyElementsIn(ends.map { timestamp(it) })
        for (end in ends) {
          val start =
            if (group.weekly) scenario.weeklyPeriods.single { it.second == end }.first
            else scenario.reportStart
          val rows = qualified.filter { it.metadata.metricEndTime == timestamp(end) }
          assertThat(rows.map { cell(it) })
            .containsExactlyElementsIn(if (group.demographics) demographicCells else setOf(""))
          for (row in rows) {
            val metadata = row.metadata
            if (!group.weekly || !group.frequency)
              assertThat(metadata.cumulativeMetricStartTime)
                .isEqualTo(timestamp(scenario.reportStart))
            if (group.weekly) {
              assertThat(metadata.metricFrequency.weekly).isEqualTo(DayOfWeek.MONDAY)
              assertThat(metadata.nonCumulativeMetricStartTime).isEqualTo(timestamp(start))
            } else assertThat(metadata.metricFrequency.total).isTrue()
            if (group.components)
              assertThat(row.metricSet.componentsList.map { it.key })
                .containsExactlyElementsIn(scenario.dataProviders.map { it.name })
          }
          val cumulativeDays = ChronoUnit.DAYS.between(scenario.reportStart, end).toInt()
          val days = ChronoUnit.DAYS.between(start, end).toInt()
          val window = "${group.title}, ${filter(mrc)}, $start to $end"
          verifyBasic(
            mismatches,
            "$window, all publishers",
            rows.map {
              val unit = it.metricSet.reportingUnit
              if (group.weekly && group.frequency) unit.nonCumulative else unit.cumulative
            },
            scenario.expectedMetrics(
              if (group.weekly && group.frequency) days else cumulativeDays,
              mrc,
            ),
            group.frequency,
            group.weekly,
            group.demographics,
            impressionProviders = scenario.dataProviders.size,
          )
          if (group.components) {
            for (provider in scenario.dataProviders) {
              val components =
                rows.map {
                  it.metricSet.componentsList
                    .single { component -> component.key == provider.name }
                    .value
                }
              // A zero reach can be legitimate after privacy noise; an absent metric cannot.
              for (component in components) {
                assertThat(
                    if (group.weekly) component.hasNonCumulative() else component.hasCumulative()
                  )
                  .isTrue()
              }
              verifyBasic(
                mismatches,
                "$window, ${provider.name}",
                components.map { if (group.weekly) it.nonCumulative else it.cumulative },
                scenario.expectedMetrics(days, mrc, providerCount = 1),
                group.componentFrequency,
                group.weekly,
                group.demographics,
              )
              if (group.cumulativeUnique) {
                val component = components.single()
                assertThat(component.hasCumulativeUnique()).isTrue()
                val expectedUniqueReach = scenario.expectedUniqueReach(days, mrc)
                // Across the two TrusTEE suites, 1e-6 / (2 suites × 3 publishers × 2 filters ×
                // 2 tails) gives 5.36 standard deviations per tail. The configured reach and
                // frequency union (1.667% sample, epsilon .033) and reach-only complement
                // (1% sample, epsilon .041), both with delta 1e-12, give a combined noise
                // standard deviation of about 18,260 viewers. Adding 5.36 times that to the
                // largest fixed-sample offsets (30,900 AMI and 28,600 MRC) gives about 11.4%
                // of 1,125,000 for AMI and 22.5% of 562,500 for MRC before correction.
                // Round up to leave room for Reporting's correction; keep 25% in other modes.
                val tolerancePercent = if (useTrusTeeUniqueReachBounds && !mrc) 15 else 25
                val margin = expectedUniqueReach * tolerancePercent / 100
                val uniqueReach =
                  assertWithMessage("90-day unique reach for ${provider.name}, ${filter(mrc)}")
                    .that(component.cumulativeUnique.reach)
                uniqueReach.isAtLeast(expectedUniqueReach - margin)
                uniqueReach.isAtMost(expectedUniqueReach + margin)
              } else if (group.weekly && !group.frequency) {
                for (component in components) {
                  assertThat(component.hasNonCumulativeUnique()).isTrue()
                  assertThat(component.nonCumulativeUnique.reach).isAtLeast(0L)
                }
                mismatches.collect("$window, ${provider.name} unique reach") {
                  close(
                    components.sumOf { it.nonCumulativeUnique.reach },
                    scenario.expectedUniqueReach(days, mrc),
                    true,
                    true,
                  )
                }
              }
            }
          }
        }
        mismatches.collect("${group.title}, ${filter(mrc)}, full period") {
          verifyFullPeriod(group, qualified, mrc)
        }
      }
    }
    mismatches.throwIfAny()
  }

  /** Checks the weekly [rows] of one [group] and qualification filter over the whole period. */
  private fun verifyFullPeriod(group: Group, rows: List<ResultGroup.Result>, mrc: Boolean) {
    if (group.weekly && group.frequency) {
      // Sum reach to detect missing weeks. Impression noise can push corrected weekly
      // histogram tails upward; check their magnitudes per cohort below, alongside
      // the directly measured full-period histograms and per-week shape checks.
      verifyTotals(
        rows.map { it.metricSet.reportingUnit.nonCumulative },
        scenario.expectedMetrics(scenario.dates.size, mrc),
        frequency = false,
        weekly = true,
        demographics = true,
      )
      for (provider in scenario.dataProviders) {
        verifyTotals(
          rows.map {
            it.metricSet.componentsList.single { it.key == provider.name }.value.nonCumulative
          },
          scenario.expectedMetrics(scenario.dates.size, mrc, providerCount = 1),
          frequency = false,
          weekly = true,
          demographics = true,
        )
      }
      // A missing one of six cohorts can fit the aggregate tolerance. Check each
      // label over all disjoint weeks, retaining the privacy-noise floor.
      for (demographicCell in demographicCells) {
        val cohortRows = rows.filter { cell(it) == demographicCell }
        fun perCell(expected: EntityKeyReportTestScenario.ExpectedMetrics) =
          expected.copy(
            reach = expected.reach / demographicCells.size,
            impressions = expected.impressions / demographicCells.size,
            kPlusReach = expected.kPlusReach.map { it / demographicCells.size },
          )
        verifyWeeklyCohortTotals(
          cohortRows.map { it.metricSet.reportingUnit.nonCumulative },
          perCell(scenario.expectedMetrics(scenario.dates.size, mrc)),
        )
        for (provider in scenario.dataProviders) verifyWeeklyCohortTotals(
          cohortRows.map {
            it.metricSet.componentsList.single { it.key == provider.name }.value.nonCumulative
          },
          perCell(scenario.expectedMetrics(scenario.dates.size, mrc, providerCount = 1)),
        )
      }
    } else if (group.weekly) {
      // This fixture distributes the audience equally across the six demographic cells.
      // The final cumulative window has enough AMI and MRC signal to check every label.
      val fullPeriodRows =
        rows.filter { it.metadata.metricEndTime == timestamp(scenario.reportEnd) }
      val expectedCellReach =
        scenario.expectedMetrics(scenario.dates.size, mrc).reach / demographicCells.size
      verifyDemographicReach(fullPeriodRows, demographicCells.associateWith { expectedCellReach })
      // Summing weekly demographic unique reaches accumulates privacy noise.
      // Check full-period unique reach in the ungrouped total and keep checking
      // every weekly cohort for a publisher signal here.
      for (provider in scenario.dataProviders) {
        val publisherValues =
          rows.map {
            it.metricSet.componentsList.single { component -> component.key == provider.name }.value
          }
        // Clamping can bias the sum of ordinary reach upward, so only the
        // per-week checks cap it.
        val expectedReach =
          scenario.expectedMetrics(scenario.dates.size, mrc, providerCount = 1).reach
        assertThat(publisherValues.sumOf { it.nonCumulative.reach })
          .isAtLeast(
            maxOf(0L, expectedReach - tolerance(expectedReach, weekly = false, demographics = true))
          )
        for (demographicCell in demographicCells) {
          val values =
            rows
              .filter { cell(it) == demographicCell }
              .map {
                it.metricSet.componentsList
                  .single { component -> component.key == provider.name }
                  .value
              }
          if (
            scenario.expectedMetrics(scenario.dates.size, mrc, providerCount = 1).reach /
              demographicCells.size > 0L
          ) {
            assertThat(values.sumOf { it.nonCumulative.reach }).isGreaterThan(0L)
          }
          if (scenario.expectedUniqueReach(scenario.dates.size, mrc) / demographicCells.size > 0L) {
            assertThat(values.sumOf { it.nonCumulativeUnique.reach }).isGreaterThan(0L)
          }
        }
      }
    }
  }

  /** Checks labels against known audiences; the local unequal fixture also detects label swaps. */
  fun verifyDemographicReach(
    rows: List<ResultGroup.Result>,
    expectedReachByCell: Map<String, Long>,
  ) {
    assertThat(rows.map { cell(it) }).containsExactlyElementsIn(expectedReachByCell.keys)
    for (row in rows) {
      close(
        row.metricSet.reportingUnit.cumulative.reach,
        expectedReachByCell.getValue(cell(row)),
        weekly = true,
        demographics = true,
      )
    }
  }

  private fun verifyBasic(
    mismatches: Mismatches,
    subject: String,
    metrics: List<ResultGroup.MetricSet.BasicMetricSet>,
    expected: EntityKeyReportTestScenario.ExpectedMetrics,
    frequency: Boolean,
    weekly: Boolean,
    demographics: Boolean,
    impressionProviders: Int = 1,
  ) {
    for ((index, metric) in metrics.withIndex()) {
      mismatches.collect("$subject, row $index") {
        assertThat(metric.reach).isAtLeast(0L)
        // Small weekly demographic cells may legitimately be clamped to zero by DP noise.
        // Ninety-day cells have enough signal to require positive results.
        if (!weekly) assertThat(metric.reach).isGreaterThan(0L)
        if (frequency) {
          assertThat(metric.kPlusReachList).hasSize(EntityKeyReportTestScenario.MAX_FREQUENCY)
          assertThat(metric.impressions).isAtLeast(0L)
          assertThat(metric.averageFrequency.isFinite()).isTrue()
          assertThat(metric.averageFrequency).isAtLeast(0.0f)
          // Average frequency is the ratio of two corrected, independently noised values.
          // A per-cohort comparison with the unnoised ratio can fail even when both
          // inputs pass their noise-aware checks. Verify the reported ratio exactly up
          // to float rounding; the aggregate reach/impression checks below still compare
          // with the known fixture and detect missing cohorts, weeks, or publishers.
          val expectedAverage =
            if (metric.reach > 0L) (metric.impressions.toDouble() / metric.reach).toFloat()
            else 0.0f
          assertThat(metric.averageFrequency).isWithin(0.00001f).of(expectedAverage)
          for (value in metric.kPlusReachList) assertThat(value).isAtLeast(0L)
          assertThat(metric.kPlusReachList.first()).isEqualTo(metric.reach)
          for ((index, pair) in metric.kPlusReachList.zipWithNext().withIndex()) {
            val (lower, higher) = pair
            // Uncorrected 1+ reach is the noisy reach, while 2+ reach sums noisy frequency bins.
            val allowance = if (uncorrected && index == 0) twoPlusReachAllowance() else 0L
            assertThat(higher).isAtMost(lower + allowance)
          }
          // Each k-plus count contributes one impression per reached person. Integer
          // conversion of corrected values can lose at most one per histogram entry.
          val impressionsMargin =
            if (uncorrected) uncorrectedImpressionsMargin(metric.kPlusReachList.sum())
            else EntityKeyReportTestScenario.MAX_FREQUENCY.toLong()
          assertThat(metric.impressions)
            .isAtLeast(maxOf(0L, metric.kPlusReachList.sum() - impressionsMargin))
        }
      }
    }
    mismatches.collect("$subject, total") {
      verifyTotals(metrics, expected, frequency, weekly, demographics, impressionProviders)
    }
  }

  private fun verifyWeeklyCohortTotals(
    metrics: List<ResultGroup.MetricSet.BasicMetricSet>,
    expected: EntityKeyReportTestScenario.ExpectedMetrics,
  ) {
    verifyTotals(metrics, expected, frequency = true, weekly = true, demographics = true)
    // Individual noisy weeks can be zero; this populated 90-day cohort must not disappear.
    // Keep the magnitude bounds, but reject all-zero totals even below the noise floor.
    if (expected.reach > 0L) assertThat(metrics.sumOf { it.reach }).isGreaterThan(0L)
    for (index in expected.kPlusReach.indices) {
      if (expected.kPlusReach[index] > 0L) {
        assertThat(metrics.sumOf { it.kPlusReachList[index] }).isGreaterThan(0L)
      }
    }
  }

  private fun verifyTotals(
    metrics: List<ResultGroup.MetricSet.BasicMetricSet>,
    expected: EntityKeyReportTestScenario.ExpectedMetrics,
    frequency: Boolean,
    weekly: Boolean,
    demographics: Boolean,
    impressionProviders: Int = 1,
  ) {
    close(metrics.sumOf { it.reach }, expected.reach, weekly, demographics)
    if (frequency) {
      // Small weekly cohorts have low signal relative to impression-count DP noise.
      // Correction can bias their sum upward; it is not a new measurement of the
      // whole period. Check each histogram and reported ratio above, and retain
      // fixture-value impression checks for directly measured full-period results.
      if (!weekly || !demographics) {
        val independentEstimates = metrics.size * impressionProviders
        close(
          metrics.sumOf { it.impressions },
          expected.impressions,
          weekly,
          demographics,
          minimumTolerance =
            ceil(IMPRESSION_FIVE_SIGMA * sqrt(independentEstimates.toDouble())).toLong(),
        )
      }
      for (metric in metrics) {
        assertThat(metric.kPlusReachList).hasSize(expected.kPlusReach.size)
      }
      for (i in expected.kPlusReach.indices) close(
        metrics.sumOf { it.kPlusReachList[i] },
        expected.kPlusReach[i],
        weekly,
        demographics,
      )
    }
  }

  /**
   * The most that uncorrected 2+ reach can exceed the noisy reach. Below full width, the noise is
   * scaled up with the counts, and each count's scaling rounds down by up to one.
   */
  private fun twoPlusReachAllowance(): Long =
    if (samplingWidth == FULL_SAMPLING_WIDTH) TWO_PLUS_REACH_NOISE
    else ceil(TWO_PLUS_REACH_NOISE / samplingWidth).toLong() + 1

  /**
   * How far the sum of uncorrected k+ reach, [kPlusReachSum], may exceed the impressions. Below
   * full width the k+ counts are scaled up from a sample while the DataProviders count the
   * impressions of everyone, so the margin adds five standard deviations of the sampling error of
   * the sum, a sum over people of at most [EntityKeyReportTestScenario.MAX_FREQUENCY] each.
   */
  private fun uncorrectedImpressionsMargin(kPlusReachSum: Long): Long {
    if (samplingWidth == FULL_SAMPLING_WIDTH) return UNCORRECTED_IMPRESSIONS_NOISE
    val samplingVariance: Double =
      (1.0 - samplingWidth) / samplingWidth *
        EntityKeyReportTestScenario.MAX_FREQUENCY *
        kPlusReachSum.coerceAtLeast(0L)
    return ceil(UNCORRECTED_IMPRESSIONS_NOISE / samplingWidth).toLong() +
      EntityKeyReportTestScenario.MAX_FREQUENCY +
      ceil(5 * sqrt(samplingVariance)).toLong()
  }

  private fun close(
    actual: Long,
    expected: Long,
    weekly: Boolean,
    demographics: Boolean,
    minimumTolerance: Long = 0L,
  ) {
    val tolerance = tolerance(expected, weekly, demographics, minimumTolerance)
    assertThat(actual).isAtLeast(maxOf(0L, expected - tolerance))
    assertThat(actual).isAtMost(expected + tolerance)
  }

  private fun tolerance(
    expected: Long,
    weekly: Boolean,
    demographics: Boolean,
    minimumTolerance: Long = 0L,
  ): Long {
    // Partial weeks have less signal than totals. Absolute margins allow configured DP
    // noise (including six independently noised demographic cells); tight total checks
    // still detect a missing publisher, cohort, or qualification filter.
    val relative = if (demographics) 0.25 else 0.15
    val floor =
      when {
        weekly -> if (demographics) 250_000L else 100_000L
        expected == 0L -> if (demographics) 250_000L else 100_000L
        else -> 0L
      }
    return maxOf((expected * relative).toLong(), floor, minimumTolerance)
  }

  private fun cell(result: ResultGroup.Result): String {
    val fields = result.metadata.dimensionSpecSummary.groupingsList.associateBy { it.path }
    if (fields.isEmpty()) return ""
    assertThat(fields.keys).containsExactly(GENDER, AGE)
    return fields.getValue(GENDER).value.enumValue + "/" + fields.getValue(AGE).value.enumValue
  }

  private fun filter(mrc: Boolean) = "impressionQualificationFilters/" + if (mrc) "mrc" else "ami"

  private fun timestamp(value: LocalDate) =
    value.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()

  private fun reachSpec() = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }

  private fun frequencySpec() =
    ResultGroupMetricSpecKt.basicMetricSetSpec {
      reach = true
      kPlusReach = EntityKeyReportTestScenario.MAX_FREQUENCY
      impressions = true
      averageFrequency = true
    }

  companion object {
    // Test defaults (epsilon .011, delta 1e-12, cap 60, sampling width .2067)
    // bound impression-count SD by 200k per provider; independent variances add.
    private const val IMPRESSION_FIVE_SIGMA = 1_000_000.0

    /** The most that noise moves one uncorrected reach or frequency bin. */
    private val COUNT_NOISE: Long =
      DeterministicTruncatedLaplaceParams.truncationBound(sensitivity = 1.0).roundToLong()

    /**
     * The most that uncorrected 2+ reach, a sum of every frequency bin but the first, can exceed
     * the noisy reach.
     */
    private val TWO_PLUS_REACH_NOISE: Long = COUNT_NOISE * EntityKeyReportTestScenario.MAX_FREQUENCY

    /**
     * Noise of the k+ reach sum, which counts bin `k` `k` times, plus five standard deviations of
     * the impressions: 2.575 per unit of clip under the same privacy parameters, at the fixture's
     * highest frequency of 6.
     */
    private val UNCORRECTED_IMPRESSIONS_NOISE: Long =
      COUNT_NOISE * (1..EntityKeyReportTestScenario.MAX_FREQUENCY).sum() +
        ceil(5 * 2.575 * 6).toLong()

    /** The width of a VID sampling interval that covers the whole population. */
    const val FULL_SAMPLING_WIDTH = 1.0

    private const val GENDER = "common.gender"
    private const val AGE = "common.age_group"
  }
}
