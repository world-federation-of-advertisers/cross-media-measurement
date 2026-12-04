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
import com.google.type.DayOfWeek
import java.time.LocalDate
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import org.wfanet.measurement.common.toProtoTime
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
) {
  private data class Group(val title: String, val weekly: Boolean, val demographics: Boolean)

  private val groups =
    listOf(
      Group("Total reach, frequency and impressions", false, false),
      Group(
        "Weekly publisher unique reach and cumulative union reach by age and gender",
        true,
        true,
      ),
    )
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
              cumulative = if (group.weekly) reachSpec() else frequencySpec()
            }
          if (group.weekly) {
            // Weekly stacked incremental reach is unsupported. The existing API returns
            // publisher-specific weekly unique reach alongside cumulative union reach.
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                // The current renderer needs component reach to emit component unique reach.
                nonCumulative = reachSpec()
                nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

  fun verify(report: BasicReport) {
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
            assertThat(metadata.cumulativeMetricStartTime)
              .isEqualTo(timestamp(scenario.reportStart))
            if (group.weekly) {
              assertThat(metadata.metricFrequency.weekly).isEqualTo(DayOfWeek.MONDAY)
              assertThat(metadata.nonCumulativeMetricStartTime).isEqualTo(timestamp(start))
              assertThat(row.metricSet.componentsList.map { it.key })
                .containsExactlyElementsIn(scenario.dataProviders.map { it.name })
            } else assertThat(metadata.metricFrequency.total).isTrue()
          }
          val cumulativeDays = ChronoUnit.DAYS.between(scenario.reportStart, end).toInt()
          verifyBasic(
            rows.map { it.metricSet.reportingUnit.cumulative },
            scenario.expectedMetrics(cumulativeDays, mrc),
            !group.weekly,
            group.weekly,
            group.demographics,
          )
          if (group.weekly) {
            val days = ChronoUnit.DAYS.between(start, end).toInt()
            for (provider in scenario.dataProviders) {
              val components =
                rows.map {
                  it.metricSet.componentsList
                    .single { component -> component.key == provider.name }
                    .value
                }
              // A zero reach can be legitimate after privacy noise; an absent metric cannot.
              for (component in components) assertThat(component.hasNonCumulative()).isTrue()
              verifyBasic(
                components.map { it.nonCumulative },
                scenario.expectedMetrics(days, mrc, providerCount = 1),
                false,
                true,
                true,
              )
              val values = components.map { it.nonCumulativeUnique.reach }
              for (value in values) assertThat(value).isAtLeast(0L)
              close(values.sum(), scenario.expectedUniqueReach(days, mrc), true, true)
            }
          }
        }
        if (group.weekly) {
          // This fixture distributes the audience equally across the six demographic cells.
          // The final cumulative window has enough AMI and MRC signal to check every label.
          val fullPeriodRows =
            qualified.filter { it.metadata.metricEndTime == timestamp(scenario.reportEnd) }
          val expectedCellReach =
            scenario.expectedMetrics(scenario.dates.size, mrc).reach / demographicCells.size
          verifyDemographicReach(
            fullPeriodRows,
            demographicCells.associateWith { expectedCellReach },
          )
          // Every synthetic day uses new people, so summing weekly publisher uniques gives
          // its full-period unique reach. This tighter total also checks low-signal weeks.
          for (provider in scenario.dataProviders) {
            // Per-week noise allowances exceed a small publisher's signal. The full-period
            // sum detects missing ordinary reach without requiring every noisy cell to be positive.
            close(
              qualified.sumOf {
                it.metricSet.componentsList
                  .single { component -> component.key == provider.name }
                  .value
                  .nonCumulative
                  .reach
              },
              scenario.expectedMetrics(scenario.dates.size, mrc, providerCount = 1).reach,
              false,
              true,
            )
            close(
              qualified.sumOf {
                it.metricSet.componentsList
                  .single { component -> component.key == provider.name }
                  .value
                  .nonCumulativeUnique
                  .reach
              },
              scenario.expectedUniqueReach(scenario.dates.size, mrc),
              false,
              true,
            )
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
    metrics: List<ResultGroup.MetricSet.BasicMetricSet>,
    expected: EntityKeyReportTestScenario.ExpectedMetrics,
    frequency: Boolean,
    weekly: Boolean,
    demographics: Boolean,
  ) {
    close(metrics.sumOf { it.reach }, expected.reach, weekly, demographics)
    for (metric in metrics) {
      assertThat(metric.reach).isAtLeast(0L)
      // Small weekly demographic cells may legitimately be clamped to zero by DP noise.
      // Ninety-day cells have enough signal to require positive results.
      if (!weekly) assertThat(metric.reach).isGreaterThan(0L)
      if (frequency) {
        assertThat(metric.kPlusReachList).hasSize(EntityKeyReportTestScenario.MAX_FREQUENCY)
        assertThat(metric.impressions).isAtLeast(0L)
        assertThat(metric.averageFrequency.isFinite()).isTrue()
        assertThat(metric.averageFrequency).isAtLeast(0.0f)
        for (value in metric.kPlusReachList) assertThat(value).isAtLeast(0L)
      }
    }
    if (frequency) {
      close(metrics.sumOf { it.impressions }, expected.impressions, weekly, demographics)
      for (i in expected.kPlusReach.indices) {
        close(metrics.sumOf { it.kPlusReachList[i] }, expected.kPlusReach[i], weekly, demographics)
      }
      if (!weekly && !demographics)
        assertThat(metrics.single().averageFrequency).isWithin(0.5f).of(expected.averageFrequency)
    }
  }

  private fun close(actual: Long, expected: Long, weekly: Boolean, demographics: Boolean) {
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
    val tolerance = maxOf((expected * relative).toLong(), floor)
    assertThat(actual).isAtLeast(maxOf(0L, expected - tolerance))
    assertThat(actual).isAtMost(expected + tolerance)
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
    private const val GENDER = "common.gender"
    private const val AGE = "common.age_group"
  }
}
