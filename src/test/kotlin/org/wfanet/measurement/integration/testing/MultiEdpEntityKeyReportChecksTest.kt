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
import kotlin.test.assertFailsWith
import org.junit.Test
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.EventTemplateFieldKt
import org.wfanet.measurement.reporting.v2alpha.ResultGroup
import org.wfanet.measurement.reporting.v2alpha.ResultGroupKt
import org.wfanet.measurement.reporting.v2alpha.ResultGroupSpec
import org.wfanet.measurement.reporting.v2alpha.basicReport
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.eventTemplateField
import org.wfanet.measurement.reporting.v2alpha.resultGroup

class MultiEdpEntityKeyReportChecksTest {
  private val scenario =
    EntityKeyReportTestScenario(
      listOf("one", "two", "three").map {
        EntityKeyReportTestScenario.DataProvider("dataProviders/" + it, it, "gcp-kms://test")
      },
      campaignsPerProvider = 25,
      fixtureName = "test",
    )
  private val cells =
    listOf("MALE", "FEMALE")
      .flatMap { gender ->
        listOf("YEARS_18_TO_34", "YEARS_35_TO_54", "YEARS_55_PLUS").map { age ->
          gender + "/" + age
        }
      }
      .toSet()
  private val checks =
    MultiEdpEntityKeyReportChecks(scenario, cells, includeFrequencyBreakdowns = true)
  private val uncorrectedChecks =
    MultiEdpEntityKeyReportChecks(
      scenario,
      cells,
      includeFrequencyBreakdowns = true,
      uncorrected = true,
    )

  @Test
  fun `frequency breakdown requests cover all publishers and supported weekly aggregation`() {
    val specs = checks.resultGroupSpecs
    assertThat(specs).hasSize(4)
    assertThat(checks.qualificationFilters.map { it.impressionQualificationFilter })
      .containsExactly("impressionQualificationFilters/ami", "impressionQualificationFilters/mrc")
    val weekly = specs.single { it.title.startsWith("Weekly reach, frequency") }
    assertThat(weekly.metricFrequency.weekly).isEqualTo(DayOfWeek.MONDAY)
    assertThat(weekly.dimensionSpec.grouping.eventTemplateFieldsList)
      .containsExactly("common.gender", "common.age_group")
    assertThat(weekly.reportingUnit.componentsList)
      .containsExactlyElementsIn(scenario.dataProviders.map { it.name })
    assertThat(weekly.resultGroupMetricSpec.reportingUnit.hasCumulative()).isFalse()
    for (metric in
      listOf(
        weekly.resultGroupMetricSpec.reportingUnit.nonCumulative,
        weekly.resultGroupMetricSpec.component.nonCumulative,
      )) {
      assertThat(metric.reach).isTrue()
      assertThat(metric.kPlusReach).isEqualTo(5)
      assertThat(metric.impressions).isTrue()
      assertThat(metric.averageFrequency).isTrue()
    }
    val ungroupedTotal =
      specs.single { it.metricFrequency.total && !it.dimensionSpec.hasGrouping() }
    val component = ungroupedTotal.resultGroupMetricSpec.component
    assertThat(component.cumulative.reach).isTrue()
    assertThat(component.cumulativeUnique.reach).isTrue()
    assertThat(component.cumulative.kPlusReach).isEqualTo(0)
    assertThat(component.hasNonCumulativeUnique()).isFalse()
    assertThat(ungroupedTotal.resultGroupMetricSpec.reportingUnit.cumulative.kPlusReach)
      .isEqualTo(5)
    val total = specs.single { it.title.startsWith("Total") && it.dimensionSpec.hasGrouping() }
    assertThat(total.metricFrequency.total).isTrue()
    assertThat(total.resultGroupMetricSpec.reportingUnit.cumulative.kPlusReach).isEqualTo(5)
    assertThat(total.resultGroupMetricSpec.component.cumulative.kPlusReach).isEqualTo(5)
  }

  @Test
  fun `baseline coverage remains unchanged`() {
    val baseline = MultiEdpEntityKeyReportChecks(scenario, cells)
    assertThat(baseline.resultGroupSpecs).hasSize(2)
    baseline.verify(report(baseline.resultGroupSpecs))
  }

  @Test
  fun `complete synthetic report passes all checks`() {
    val report = report(checks.resultGroupSpecs)
    assertThat(report.resultGroupsList.sumOf { it.resultsCount }).isEqualTo(350)
    checks.verify(report)
  }

  @Test
  fun `1+ reach differing from reach fails for uncorrected reports`() {
    assertFailsWith<AssertionError> { uncorrectedChecks.verify(offsetOnePlusReach(-2L)) }
  }

  @Test
  fun `1+ reach differing from reach fails for corrected reports`() {
    assertFailsWith<AssertionError> { checks.verify(offsetOnePlusReach(-2L)) }
  }

  @Test
  fun `2+ reach above 1+ reach by noise passes only for uncorrected reports`() {
    val noisy = raiseTwoPlusReach(1L)
    uncorrectedChecks.verify(noisy)
    assertFailsWith<AssertionError> { checks.verify(noisy) }
  }

  @Test
  fun `2+ reach above 1+ reach by the most noise passes for uncorrected reports`() {
    uncorrectedChecks.verify(raiseTwoPlusReach(35L))
  }

  @Test
  fun `2+ reach above 1+ reach by more than noise fails for uncorrected reports`() {
    assertFailsWith<AssertionError> { uncorrectedChecks.verify(raiseTwoPlusReach(36L)) }
  }

  @Test
  fun `2+ reach above 1+ reach by the most scaled noise passes at a tenth of the population`() {
    // The noise of 35 scaled by 1 / 0.1, plus 1 for rounding each scaled count down.
    uncorrectedChecks.verify(raiseTwoPlusReach(351L), samplingWidth = 0.1)
    assertFailsWith<AssertionError> { uncorrectedChecks.verify(raiseTwoPlusReach(351L)) }
  }

  @Test
  fun `2+ reach above 1+ reach by more than scaled noise fails at a tenth of the population`() {
    assertFailsWith<AssertionError> {
      uncorrectedChecks.verify(raiseTwoPlusReach(352L), samplingWidth = 0.1)
    }
  }

  @Test
  fun `verify throws for a sampling width outside the unit interval`() {
    val report = report(checks.resultGroupSpecs)
    assertFailsWith<IllegalArgumentException> { checks.verify(report, samplingWidth = 0.0) }
    assertFailsWith<IllegalArgumentException> { checks.verify(report, samplingWidth = 1.5) }
  }

  @Test
  fun `every mismatched row is reported`() {
    val error =
      assertFailsWith<AssertionError> { uncorrectedChecks.verify(offsetOnePlusReach(-2L)) }
    // The ungrouped total has one reporting unit row per qualification filter.
    assertThat(error).hasMessageThat().contains("2 mismatches")
    assertThat(error).hasMessageThat().contains("impressionQualificationFilters/ami")
    assertThat(error).hasMessageThat().contains("impressionQualificationFilters/mrc")
  }

  /** Returns a report whose ungrouped totals have a 2+ reach [excess] above their 1+ reach. */
  private fun raiseTwoPlusReach(excess: Long): BasicReport = changeUngroupedTotals { cumulative ->
    cumulative.copy {
      val original = kPlusReach.toList()
      kPlusReach[1] = original.first() + excess
      impressions = maxOf(impressions, kPlusReach.sum())
      averageFrequency = (impressions.toDouble() / reach).toFloat()
    }
  }

  /** Returns a report whose ungrouped totals have [offset] added to their 1+ reach. */
  private fun offsetOnePlusReach(offset: Long): BasicReport = changeUngroupedTotals { cumulative ->
    cumulative.copy {
      val original = kPlusReach.toList()
      kPlusReach.clear()
      kPlusReach += original.first() + offset
      kPlusReach += original.drop(1).map { minOf(it, original.first() + offset) }
    }
  }

  /** Returns a report whose ungrouped total reporting unit metrics are changed by [change]. */
  private fun changeUngroupedTotals(
    change: (ResultGroup.MetricSet.BasicMetricSet) -> ResultGroup.MetricSet.BasicMetricSet
  ): BasicReport =
    changeRows(report(checks.resultGroupSpecs), "Total reach, frequency and impressions") { row ->
      if (row.metadata.dimensionSpecSummary.groupingsCount > 0) row
      else
        row.copy {
          metricSet =
            row.metricSet.copy {
              reportingUnit =
                row.metricSet.reportingUnit.copy {
                  cumulative = change(row.metricSet.reportingUnit.cumulative)
                }
            }
        }
    }

  @Test
  fun `missing weekly frequency distribution fails`() {
    val report =
      changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
        row.copy {
          metricSet =
            row.metricSet.copy {
              reportingUnit =
                row.metricSet.reportingUnit.copy {
                  nonCumulative =
                    row.metricSet.reportingUnit.nonCumulative.copy { kPlusReach.clear() }
                }
            }
        }
      }
    assertFailsWith<AssertionError> { checks.verify(report) }
  }

  @Test
  fun `missing MRC frequency results fail full-period checks`() {
    // Each MRC week’s reach fits the noise floor; the full-period sum detects the omission.
    val report =
      changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
        if (row.metadata.filter.impressionQualificationFilter.endsWith("/mrc")) {
          row.copy {
            metricSet =
              row.metricSet.copy {
                reportingUnit =
                  row.metricSet.reportingUnit.copy {
                    nonCumulative =
                      row.metricSet.reportingUnit.nonCumulative.copy {
                        reach = 0
                        impressions = 0
                        averageFrequency = 0.0f
                        kPlusReach.clear()
                        kPlusReach += List(5) { 0L }
                      }
                  }
              }
          }
        } else row
      }
    assertFailsWith<AssertionError> { checks.verify(report) }
  }

  @Test
  fun `missing one MRC weekly frequency cohort fails despite valid aggregate`() {
    val original = report(checks.resultGroupSpecs)
    val missingLabel =
      original.resultGroupsList
        .single { it.title.startsWith("Weekly reach, frequency") }
        .resultsList
        .first()
        .metadata
        .dimensionSpecSummary
    val changed =
      changeWeeklyFrequency(original) { row ->
        if (
          row.metadata.filter.impressionQualificationFilter.endsWith("/mrc") &&
            row.metadata.dimensionSpecSummary == missingLabel
        ) {
          row.copy {
            metricSet =
              row.metricSet.copy {
                reportingUnit =
                  row.metricSet.reportingUnit.copy {
                    nonCumulative =
                      row.metricSet.reportingUnit.nonCumulative.copy {
                        reach = 0
                        impressions = 0
                        averageFrequency = 0.0f
                        kPlusReach.clear()
                        kPlusReach += List(5) { 0L }
                      }
                  }
              }
          }
        } else row
      }
    assertFailsWith<AssertionError> { checks.verify(changed) }
  }

  @Test
  fun `missing one publisher MRC weekly cohort fails despite the noise floor`() {
    assertFailsWith<AssertionError> { checks.verify(zeroPublisherMrcCohort(allWeeks = true)) }
  }

  @Test
  fun `one noisy zero publisher MRC week is allowed`() {
    checks.verify(zeroPublisherMrcCohort(allWeeks = false))
  }

  private fun zeroPublisherMrcCohort(allWeeks: Boolean): BasicReport {
    val original = report(checks.resultGroupSpecs)
    val missingLabel =
      original.resultGroupsList
        .single { it.title.startsWith("Weekly reach, frequency") }
        .resultsList
        .first()
        .metadata
        .dimensionSpecSummary
    var changed = false
    return changeWeeklyFrequency(original) { row ->
      if (
        row.metadata.filter.impressionQualificationFilter.endsWith("/mrc") &&
          row.metadata.dimensionSpecSummary == missingLabel &&
          (allWeeks || !changed)
      ) {
        changed = true
        row.copy {
          metricSet =
            row.metricSet.copy {
              components.clear()
              components +=
                row.metricSet.componentsList.map { component ->
                  if (component.key != scenario.dataProviders.first().name) component
                  else
                    component.copy {
                      value =
                        component.value.copy {
                          nonCumulative =
                            component.value.nonCumulative.copy {
                              reach = 0
                              impressions = 0
                              averageFrequency = 0.0f
                              kPlusReach.clear()
                              kPlusReach += List(5) { 0L }
                            }
                        }
                    }
                }
            }
        }
      } else row
    }
  }

  @Test
  fun `missing partial week fails`() {
    val original = report(checks.resultGroupSpecs)
    val report =
      original.copy {
        resultGroups.clear()
        resultGroups +=
          original.resultGroupsList.map { group ->
            if (group.title.startsWith("Weekly reach, frequency")) {
              group.copy {
                results.clear()
                results +=
                  group.resultsList.filter {
                    it.metadata.metricEndTime != time(scenario.weeklyPeriods.first().second)
                  }
              }
            } else group
          }
      }
    assertFailsWith<AssertionError> { checks.verify(report) }
  }

  @Test
  fun `noisy demographic ratio passes when aggregate signal and reported ratio agree`() {
    val original = report(checks.resultGroupSpecs)
    val group =
      original.resultGroupsList.single {
        it.title.startsWith("Total") &&
          it.resultsList.first().metadata.dimensionSpecSummary.groupingsCount > 0
      }
    val row = group.resultsList.first()
    val component = row.metricSet.componentsList.first()
    val metric = component.value.cumulative
    val reach = metric.reach * 3 / 4
    val noisy =
      metric.copy {
        this.reach = reach
        averageFrequency = (impressions.toDouble() / reach).toFloat()
        kPlusReach.clear()
        kPlusReach += listOf(reach, reach, impressions - 2 * reach, 0L, 0L)
      }
    assertThat(noisy.averageFrequency).isGreaterThan(2.5f)
    val changedRow =
      row.copy {
        metricSet =
          row.metricSet.copy {
            components.clear()
            components += component.copy { value = component.value.copy { cumulative = noisy } }
            components += row.metricSet.componentsList.drop(1)
          }
      }
    checks.verify(
      original.copy {
        resultGroups.clear()
        resultGroups +=
          original.resultGroupsList.map {
            if (it == group)
              it.copy {
                results.clear()
                results += changedRow
                results += group.resultsList.drop(1)
              }
            else it
          }
      }
    )
  }

  @Test
  fun `ungrouped reporting unit impression noise accounts for all publishers`() {
    checks.verify(offsetTotalImpressions(1_500_000L, reportingUnit = true, demographics = false))
  }

  @Test
  fun `ungrouped reporting unit impressions outside the noise allowance fail`() {
    assertFailsWith<AssertionError> {
      checks.verify(offsetTotalImpressions(1_800_000L, reportingUnit = true, demographics = false))
    }
  }

  @Test
  fun `total demographic impressions allow independent privacy noise`() {
    checks.verify(offsetTotalImpressions(105_000L, reportingUnit = false, demographics = true))
  }

  @Test
  fun `reporting unit impression noise accounts for all publishers`() {
    checks.verify(offsetTotalImpressions(450_000L, reportingUnit = true, demographics = true))
  }

  @Test
  fun `total demographic impressions outside the noise allowance fail`() {
    assertFailsWith<AssertionError> {
      checks.verify(offsetTotalImpressions(600_000L, reportingUnit = false, demographics = true))
    }
  }

  @Test
  fun `missing total demographic impressions fail with a matching zero ratio`() {
    val perCell =
      scenario.expectedMetrics(scenario.dates.size, mrc = true, providerCount = 1).impressions /
        cells.size
    assertFailsWith<AssertionError> {
      checks.verify(offsetTotalImpressions(-perCell, reportingUnit = false, demographics = true))
    }
  }

  private fun offsetTotalImpressions(
    offset: Long,
    reportingUnit: Boolean,
    demographics: Boolean,
  ): BasicReport {
    fun corrected(metric: ResultGroup.MetricSet.BasicMetricSet) =
      metric.copy {
        impressions += offset
        averageFrequency = (impressions.toDouble() / reach).toFloat()
      }

    return changeRows(report(checks.resultGroupSpecs), "Total reach, frequency and impressions") {
      row ->
      if (
        !row.metadata.filter.impressionQualificationFilter.endsWith("/mrc") ||
          (row.metadata.dimensionSpecSummary.groupingsCount > 0) != demographics
      )
        row
      else
        row.copy {
          metricSet =
            row.metricSet.copy {
              if (reportingUnit) {
                this.reportingUnit =
                  row.metricSet.reportingUnit.copy {
                    cumulative = corrected(row.metricSet.reportingUnit.cumulative)
                  }
              } else {
                components.clear()
                components +=
                  row.metricSet.componentsList.map { component ->
                    if (component.key != scenario.dataProviders.first().name) component
                    else
                      component.copy {
                        value =
                          component.value.copy {
                            cumulative = corrected(component.value.cumulative)
                          }
                      }
                  }
              }
            }
        }
    }
  }

  @Test
  fun `corrected weekly histogram tails retain the cohort noise allowance`() {
    checks.verify(offsetWeeklyHistogramTails(6_000L))
  }

  @Test
  fun `weekly histogram tails outside the cohort allowance fail`() {
    assertFailsWith<AssertionError> { checks.verify(offsetWeeklyHistogramTails(40_000L)) }
  }

  @Test
  fun `missing positive weekly histogram tails fail with valid reach`() {
    val changed =
      changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
        row.copy {
          metricSet =
            row.metricSet.copy {
              reportingUnit =
                row.metricSet.reportingUnit.copy {
                  nonCumulative =
                    row.metricSet.reportingUnit.nonCumulative.copy {
                      val original = kPlusReach.toList()
                      kPlusReach.clear()
                      kPlusReach +=
                        original.mapIndexed { index, value -> if (index < 2) value else 0L }
                    }
                }
            }
        }
      }
    assertFailsWith<AssertionError> { checks.verify(changed) }
  }

  @Test
  fun `directly measured total histogram tails retain magnitude checks`() {
    val changed =
      changeRows(report(checks.resultGroupSpecs), "Total reach, frequency and impressions") { row ->
        if (row.metadata.dimensionSpecSummary.groupingsCount > 0) row
        else
          row.copy {
            metricSet =
              row.metricSet.copy {
                reportingUnit =
                  row.metricSet.reportingUnit.copy {
                    cumulative =
                      offsetHistogramTail(row.metricSet.reportingUnit.cumulative, 600_000L)
                  }
              }
          }
      }
    assertFailsWith<AssertionError> { checks.verify(changed) }
  }

  private fun offsetWeeklyHistogramTails(offset: Long): BasicReport =
    changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
      row.copy {
        metricSet =
          row.metricSet.copy {
            reportingUnit =
              row.metricSet.reportingUnit.copy {
                nonCumulative =
                  offsetHistogramTail(row.metricSet.reportingUnit.nonCumulative, offset)
              }
            components.clear()
            components +=
              row.metricSet.componentsList.map { component ->
                component.copy {
                  value =
                    component.value.copy {
                      nonCumulative = offsetHistogramTail(component.value.nonCumulative, offset)
                    }
                }
              }
          }
      }
    }

  private fun offsetHistogramTail(
    metric: ResultGroup.MetricSet.BasicMetricSet,
    offset: Long,
  ): ResultGroup.MetricSet.BasicMetricSet =
    metric.copy {
      kPlusReach.clear()
      kPlusReach +=
        metric.kPlusReachList.mapIndexed { index, value ->
          if (index < 2) value else minOf(metric.reach, value + offset)
        }
      impressions = maxOf(impressions, kPlusReach.sum())
      averageFrequency = (impressions.toDouble() / reach).toFloat()
    }

  @Test
  fun `incorrect weekly average frequency fails even with correct counts`() {
    val changed =
      changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
        row.copy {
          metricSet =
            row.metricSet.copy {
              reportingUnit =
                row.metricSet.reportingUnit.copy {
                  nonCumulative =
                    row.metricSet.reportingUnit.nonCumulative.copy { averageFrequency += 0.02f }
                }
            }
        }
      }
    assertFailsWith<AssertionError> { checks.verify(changed) }
  }

  @Test
  fun `noisy weekly impressions preserve histogram and ratio checks`() {
    val changed =
      changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
        row.copy {
          metricSet =
            row.metricSet.copy {
              reportingUnit =
                row.metricSet.reportingUnit.copy {
                  nonCumulative =
                    row.metricSet.reportingUnit.nonCumulative.copy {
                      impressions *= 2
                      averageFrequency = (impressions.toDouble() / reach).toFloat()
                    }
                }
            }
        }
      }
    checks.verify(changed)
  }

  @Test
  fun `missing weekly impressions fail even with a matching zero ratio`() {
    val changed =
      changeWeeklyFrequency(report(checks.resultGroupSpecs)) { row ->
        row.copy {
          metricSet =
            row.metricSet.copy {
              reportingUnit =
                row.metricSet.reportingUnit.copy {
                  nonCumulative =
                    row.metricSet.reportingUnit.nonCumulative.copy {
                      impressions = 0
                      averageFrequency = 0.0f
                    }
                }
            }
        }
      }
    assertFailsWith<AssertionError> { checks.verify(changed) }
  }

  @Test
  fun `low weekly unique sum passes when 90-day unique reach is correct`() {
    checks.verify(scaledWeeklyUniques(7, mrc = false))
  }

  @Test
  fun `missing weekly unique totals fail even with complete reach results`() {
    assertFailsWith<AssertionError> { checks.verify(scaledWeeklyUniques(0)) }
  }

  @Test
  fun `positive weekly unique correction bias retains per-week magnitude checks`() {
    checks.verify(scaledWeeklyUniques(13, mrc = false))
  }

  @Test
  fun `weekly unique values outside the per-week allowance fail`() {
    assertFailsWith<AssertionError> { checks.verify(scaledWeeklyUniques(100)) }
  }

  @Test
  fun `tiny positive ordinary reach across one publisher fails with unique reach intact`() {
    for (mrc in listOf(false, true)) {
      assertFailsWith<AssertionError> { checks.verify(tinyWeeklyPublisherReach(mrc)) }
    }
  }

  @Test
  fun `90-day unique reach accepts the AMI and MRC limits`() {
    for ((mrc, reach) in
      listOf(false to 956_250L, false to 1_293_750L, true to 421_875L, true to 703_125L)) {
      checks.verify(withTotalUniqueReach(mrc, reach))
    }
  }

  @Test
  fun `90-day unique reach rejects values outside the calibrated limits`() {
    for ((mrc, reach) in
      listOf(
        false to 950_000L,
        false to 956_249L,
        false to 1_293_751L,
        true to 421_874L,
        true to 703_126L,
      )) {
      assertFailsWith<AssertionError>("MRC: $mrc, unique reach: $reach") {
        checks.verify(withTotalUniqueReach(mrc, reach))
      }
    }
  }

  @Test
  fun `uncalibrated suites keep the previous AMI allowance`() {
    val uncalibratedChecks =
      MultiEdpEntityKeyReportChecks(
        scenario,
        cells,
        includeFrequencyBreakdowns = true,
        useTrusTeeUniqueReachBounds = false,
      )
    uncalibratedChecks.verify(withTotalUniqueReach(mrc = false, reach = 950_000L))
  }

  private fun withTotalUniqueReach(mrc: Boolean, reach: Long): BasicReport =
    changeTotalPublisherUnique(scenario.dataProviders.first().name, mrc) { metrics ->
      metrics.copy { cumulativeUnique = cumulativeUnique.copy { this.reach = reach } }
    }

  @Test
  fun `tiny positive 90-day unique reach fails with ordinary and weekly reach intact`() {
    for (provider in scenario.dataProviders) {
      for (mrc in listOf(false, true)) {
        val report =
          changeTotalPublisherUnique(provider.name, mrc) { metrics ->
            metrics.copy { cumulativeUnique = cumulativeUnique.copy { reach = 1L } }
          }
        assertFailsWith<AssertionError>("Publisher ${provider.name}, MRC: $mrc") {
          checks.verify(report)
        }
      }
    }
  }

  @Test
  fun `missing 90-day unique reach fails with ordinary and weekly reach intact`() {
    for (provider in scenario.dataProviders) {
      for (mrc in listOf(false, true)) {
        val report =
          changeTotalPublisherUnique(provider.name, mrc) { it.copy { clearCumulativeUnique() } }
        assertFailsWith<AssertionError>("Publisher ${provider.name}, MRC: $mrc") {
          checks.verify(report)
        }
      }
    }
  }

  private fun tinyWeeklyPublisherReach(mrc: Boolean): BasicReport =
    changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
      if (row.metadata.filter.impressionQualificationFilter.endsWith(if (mrc) "/mrc" else "/ami")) {
        changePublisher(row, scenario.dataProviders.first().name) { metrics ->
          metrics.copy { nonCumulative = nonCumulative.copy { reach = 1L } }
        }
      } else row
    }

  private fun changeTotalPublisherUnique(
    providerName: String,
    mrc: Boolean,
    change: (ResultGroup.MetricSet.ComponentMetricSet) -> ResultGroup.MetricSet.ComponentMetricSet,
  ): BasicReport =
    changeRows(report(checks.resultGroupSpecs), "Total reach, frequency and impressions") { row ->
      if (
        row.metadata.dimensionSpecSummary.groupingsCount == 0 &&
          row.metadata.filter.impressionQualificationFilter.endsWith(if (mrc) "/mrc" else "/ami")
      ) {
        changePublisher(row, providerName, change)
      } else row
    }

  private fun changePublisher(
    row: ResultGroup.Result,
    providerName: String,
    change: (ResultGroup.MetricSet.ComponentMetricSet) -> ResultGroup.MetricSet.ComponentMetricSet,
  ): ResultGroup.Result =
    row.copy {
      metricSet =
        row.metricSet.copy {
          components.clear()
          components +=
            row.metricSet.componentsList.map { component ->
              if (component.key == providerName) {
                component.copy { value = change(component.value) }
              } else component
            }
        }
    }

  @Test
  fun `missing one publisher unique cohort fails with other cohorts intact`() {
    assertFailsWith<AssertionError> {
      checks.verify(zeroWeeklyPublisherCohort(allWeeks = true, ordinary = false))
    }
  }

  @Test
  fun `missing one publisher ordinary reach cohort fails with other cohorts intact`() {
    assertFailsWith<AssertionError> {
      checks.verify(zeroWeeklyPublisherCohort(allWeeks = true, ordinary = true))
    }
  }

  @Test
  fun `one noisy zero unique week retains the full-period cohort signal`() {
    checks.verify(zeroWeeklyPublisherCohort(allWeeks = false, ordinary = false))
  }

  @Test
  fun `missing weekly unique metric fails while other values remain intact`() {
    var removed = false
    val changed =
      changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
        if (removed) row
        else {
          removed = true
          row.copy {
            metricSet =
              row.metricSet.copy {
                components.clear()
                components +=
                  row.metricSet.componentsList.map { component ->
                    if (component.key != scenario.dataProviders.first().name) component
                    else
                      component.copy { value = component.value.copy { clearNonCumulativeUnique() } }
                  }
              }
          }
        }
      }
    assertFailsWith<AssertionError> { checks.verify(changed) }
  }

  private fun zeroWeeklyPublisherCohort(allWeeks: Boolean, ordinary: Boolean): BasicReport {
    val original = report(checks.resultGroupSpecs)
    val label =
      original.resultGroupsList
        .single { it.title.startsWith("Weekly publisher unique") }
        .resultsList
        .first()
        .metadata
        .dimensionSpecSummary
    var changed = false
    return changeRows(original, "Weekly publisher unique") { row ->
      if (
        row.metadata.filter.impressionQualificationFilter.endsWith("/mrc") &&
          row.metadata.dimensionSpecSummary == label &&
          (allWeeks || !changed)
      ) {
        changed = true
        row.copy {
          metricSet =
            row.metricSet.copy {
              components.clear()
              components +=
                row.metricSet.componentsList.map { component ->
                  if (component.key != scenario.dataProviders.first().name) component
                  else
                    component.copy {
                      value =
                        component.value.copy {
                          if (ordinary) {
                            nonCumulative = component.value.nonCumulative.copy { reach = 0L }
                          }
                          if (!ordinary) {
                            nonCumulativeUnique =
                              component.value.nonCumulativeUnique.copy { reach = 0L }
                          }
                        }
                    }
                }
            }
        }
      } else row
    }
  }

  private fun scaledWeeklyUniques(numerator: Int, mrc: Boolean = true): BasicReport =
    changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
      if (row.metadata.filter.impressionQualificationFilter.endsWith(if (mrc) "/mrc" else "/ami")) {
        row.copy {
          metricSet =
            row.metricSet.copy {
              components.clear()
              components +=
                row.metricSet.componentsList.map { component ->
                  component.copy {
                    value =
                      component.value.copy {
                        nonCumulativeUnique =
                          component.value.nonCumulativeUnique.copy {
                            reach = reach * numerator / 10
                          }
                      }
                  }
                }
            }
        }
      } else row
    }

  private fun changeWeeklyFrequency(
    original: BasicReport,
    transform: (ResultGroup.Result) -> ResultGroup.Result,
  ): BasicReport = changeRows(original, "Weekly reach, frequency", transform)

  private fun changeRows(
    original: BasicReport,
    titlePrefix: String,
    transform: (ResultGroup.Result) -> ResultGroup.Result,
  ): BasicReport =
    original.copy {
      resultGroups.clear()
      resultGroups +=
        original.resultGroupsList.map { group ->
          if (group.title.startsWith(titlePrefix)) {
            group.copy {
              results.clear()
              results += group.resultsList.map(transform)
            }
          } else group
        }
    }

  private fun report(specs: List<ResultGroupSpec>): BasicReport = basicReport {
    state = BasicReport.State.SUCCEEDED
    resultGroups +=
      specs.map { spec ->
        val weekly = spec.metricFrequency.weekly == DayOfWeek.MONDAY
        val grouped = spec.dimensionSpec.hasGrouping()
        val selectedCells = if (grouped) cells else setOf("")
        val divisor = selectedCells.size
        val periods =
          if (weekly) scenario.weeklyPeriods else listOf(scenario.reportStart to scenario.reportEnd)
        resultGroup {
          title = spec.title
          for (filter in checks.qualificationFilters) {
            val mrc = filter.impressionQualificationFilter.endsWith("/mrc")
            for ((start, end) in periods) {
              val days = ChronoUnit.DAYS.between(start, end).toInt()
              val cumulativeDays = ChronoUnit.DAYS.between(scenario.reportStart, end).toInt()
              for (cell in selectedCells) {
                results +=
                  ResultGroupKt.result {
                    metadata =
                      ResultGroupKt.metricMetadata {
                        metricFrequency = spec.metricFrequency
                        metricEndTime = time(end)
                        cumulativeMetricStartTime = time(scenario.reportStart)
                        nonCumulativeMetricStartTime = time(start)
                        this.filter = filter
                        if (cell.isNotEmpty()) {
                          dimensionSpecSummary =
                            ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                              val (gender, age) = cell.split("/")
                              groupings += eventTemplateField {
                                path = "common.gender"
                                value = EventTemplateFieldKt.fieldValue { enumValue = gender }
                              }
                              groupings += eventTemplateField {
                                path = "common.age_group"
                                value = EventTemplateFieldKt.fieldValue { enumValue = age }
                              }
                            }
                        }
                      }
                    metricSet =
                      ResultGroupKt.metricSet {
                        val unit = spec.resultGroupMetricSpec.reportingUnit
                        reportingUnit =
                          ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                            if (unit.hasNonCumulative()) {
                              nonCumulative =
                                metric(days, mrc, divisor, unit.nonCumulative.kPlusReach > 0)
                            } else {
                              cumulative =
                                metric(cumulativeDays, mrc, divisor, unit.cumulative.kPlusReach > 0)
                            }
                          }
                        if (spec.resultGroupMetricSpec.hasComponent()) {
                          val component = spec.resultGroupMetricSpec.component
                          for (provider in scenario.dataProviders) {
                            components +=
                              ResultGroupKt.MetricSetKt.componentMetricSetMapEntry {
                                key = provider.name
                                value =
                                  ResultGroupKt.MetricSetKt.componentMetricSet {
                                    if (weekly) {
                                      nonCumulative =
                                        metric(
                                          days,
                                          mrc,
                                          divisor,
                                          component.nonCumulative.kPlusReach > 0,
                                          1,
                                        )
                                    } else {
                                      cumulative =
                                        metric(
                                          days,
                                          mrc,
                                          divisor,
                                          component.cumulative.kPlusReach > 0,
                                          1,
                                        )
                                    }
                                    if (component.cumulativeUnique.reach) {
                                      cumulativeUnique =
                                        ResultGroupKt.MetricSetKt.uniqueMetricSet {
                                          reach =
                                            scenario.expectedUniqueReach(cumulativeDays, mrc) /
                                              divisor
                                        }
                                    }
                                    if (component.nonCumulativeUnique.reach) {
                                      nonCumulativeUnique =
                                        ResultGroupKt.MetricSetKt.uniqueMetricSet {
                                          reach = scenario.expectedUniqueReach(days, mrc) / divisor
                                        }
                                    }
                                  }
                              }
                          }
                        }
                      }
                  }
              }
            }
          }
        }
      }
  }

  private fun metric(
    days: Int,
    mrc: Boolean,
    divisor: Int,
    frequency: Boolean,
    providerCount: Int = scenario.dataProviders.size,
  ): ResultGroup.MetricSet.BasicMetricSet {
    val expected = scenario.expectedMetrics(days, mrc, providerCount)
    return ResultGroupKt.MetricSetKt.basicMetricSet {
      reach = expected.reach / divisor
      if (frequency) {
        impressions = expected.impressions / divisor
        kPlusReach += expected.kPlusReach.map { it / divisor }
        averageFrequency = (impressions.toDouble() / reach).toFloat()
      }
    }
  }

  private fun time(date: LocalDate) = date.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
}
