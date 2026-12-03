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
import com.google.protobuf.Timestamp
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
  private data class Group(
    val title: String,
    val weekly: Boolean,
    val demographics: Boolean,
    val reachOnly: Boolean = false,
  )

  private val groups =
    listOf(
      Group("Total reach, frequency and impressions", false, false),
      Group("Total reach by age and gender", false, true, true),
      Group("Total reach, frequency and impressions by age and gender", false, true),
      Group("Weekly reach, frequency and impressions", true, false),
      Group("Weekly reach, frequency and impressions by age and gender", true, true),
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
              if (group.weekly) {
                // Cumulative weekly R&F is unsupported. Request the weekly distribution and
                // cumulative reach separately; stacked incremental reach is total-only.
                nonCumulative = frequencySpec()
                cumulative = reachSpec()
              } else {
                cumulative = if (group.reachOnly) reachSpec() else frequencySpec()
                stackedIncrementalReach = true
              }
            }
          component =
            ResultGroupMetricSpecKt.componentMetricSetSpec {
              if (group.weekly) {
                nonCumulative = frequencySpec()
                nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                cumulative = reachSpec()
              } else cumulative = if (group.reachOnly) reachSpec() else frequencySpec()
              cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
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
        assertThat(qualified.map { date(it.metadata.metricEndTime) }.toSet())
          .containsExactlyElementsIn(ends)
        for (end in ends) {
          val start =
            if (group.weekly) scenario.weeklyPeriods.single { it.second == end }.first
            else scenario.reportStart
          val rows = qualified.filter { date(it.metadata.metricEndTime) == end }
          assertThat(rows.map { cell(it) })
            .containsExactlyElementsIn(if (group.demographics) demographicCells else setOf(""))
          for (row in rows) {
            val metadata = row.metadata
            assertThat(metadata.cumulativeMetricStartTime)
              .isEqualTo(timestamp(scenario.reportStart))
            if (group.weekly) {
              assertThat(metadata.metricFrequency.weekly).isEqualTo(DayOfWeek.MONDAY)
              assertThat(metadata.nonCumulativeMetricStartTime).isEqualTo(timestamp(start))
            } else assertThat(metadata.metricFrequency.total).isTrue()
            assertThat(row.metricSet.componentsList.map { it.key })
              .containsExactlyElementsIn(scenario.dataProviders.map { it.name })
          }
          val days = ChronoUnit.DAYS.between(start, end).toInt()
          val cumulativeDays = ChronoUnit.DAYS.between(scenario.reportStart, end).toInt()
          verifyBasic(
            rows.map {
              if (group.weekly) it.metricSet.reportingUnit.nonCumulative
              else it.metricSet.reportingUnit.cumulative
            },
            scenario.expectedMetrics(days, mrc),
            !group.reachOnly,
            group.weekly,
            group.demographics,
          )
          if (group.weekly)
            verifyBasic(
              rows.map { it.metricSet.reportingUnit.cumulative },
              scenario.expectedMetrics(cumulativeDays, mrc),
              false,
              true,
              group.demographics,
            )
          for (provider in scenario.dataProviders) {
            val components =
              rows.map { it.metricSet.componentsList.single { it.key == provider.name }.value }
            verifyBasic(
              components.map { if (group.weekly) it.nonCumulative else it.cumulative },
              scenario.expectedMetrics(days, mrc, providerCount = 1),
              !group.reachOnly,
              group.weekly,
              group.demographics,
            )
            close(
              components.sumOf {
                if (group.weekly) it.nonCumulativeUnique.reach else it.cumulativeUnique.reach
              },
              scenario.expectedUniqueReach(days, mrc),
              group.weekly,
              group.demographics,
            )
            if (group.weekly) {
              verifyBasic(
                components.map { it.cumulative },
                scenario.expectedMetrics(cumulativeDays, mrc, providerCount = 1),
                false,
                true,
                group.demographics,
              )
              close(
                components.sumOf { it.cumulativeUnique.reach },
                scenario.expectedUniqueReach(cumulativeDays, mrc),
                true,
                group.demographics,
              )
            }
          }
          if (!group.weekly) {
            val expected = scenario.expectedStackedIncrementalReach(days, mrc)
            for (row in rows) assertThat(row.metricSet.reportingUnit.stackedIncrementalReachList)
              .hasSize(3)
            for (i in expected.indices) close(
              rows.sumOf { it.metricSet.reportingUnit.stackedIncrementalReachList[i] },
              expected[i],
              false,
              group.demographics,
            )
          }
        }
      }
      // Every synthetic day reaches new people. Weekly reach and impressions should
      // sum to the total, unlike a fixture which recycles one day's audience.
      if (group.weekly)
        for (mrc in listOf(false, true)) {
          val rows =
            results.filter { it.metadata.filter.impressionQualificationFilter == filter(mrc) }
          val expected = scenario.expectedMetrics(scenario.dates.size, mrc)
          close(
            rows.sumOf { it.metricSet.reportingUnit.nonCumulative.reach },
            expected.reach,
            false,
            group.demographics,
          )
          close(
            rows.sumOf { it.metricSet.reportingUnit.nonCumulative.impressions },
            expected.impressions,
            false,
            group.demographics,
          )
        }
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
      close(
        metrics.sumOf { it.impressions },
        expected.impressions,
        weekly,
        demographics,
        impressions = true,
      )
      for (i in expected.kPlusReach.indices) {
        close(metrics.sumOf { it.kPlusReachList[i] }, expected.kPlusReach[i], weekly, demographics)
      }
      if (!weekly && !demographics)
        assertThat(metrics.single().averageFrequency).isWithin(0.5f).of(expected.averageFrequency)
    }
  }

  private fun close(
    actual: Long,
    expected: Long,
    weekly: Boolean,
    demographics: Boolean,
    impressions: Boolean = false,
  ) {
    // Partial weeks have less signal than totals. Absolute margins allow configured DP
    // noise (including six independently noised demographic cells); tight total checks
    // still detect a missing publisher, cohort, or qualification filter. Weekly impression
    // counts have a larger contribution bound than reach and need more margin.
    val relative = if (demographics) 0.25 else 0.15
    val floor =
      when {
        weekly && impressions -> if (demographics) 1_000_000L else 400_000L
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

  private fun date(value: Timestamp): LocalDate =
    java.time.Instant.ofEpochSecond(value.seconds, value.nanos.toLong())
      .atZone(ZoneOffset.UTC)
      .toLocalDate()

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
