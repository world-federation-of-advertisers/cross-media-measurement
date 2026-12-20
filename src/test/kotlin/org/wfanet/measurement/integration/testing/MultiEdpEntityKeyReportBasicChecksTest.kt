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

class MultiEdpEntityKeyReportBasicChecksTest {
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
  private val checks = MultiEdpEntityKeyReportChecks(scenario, cells)

  @Test
  fun `complete baseline passes`() {
    checks.verify(report(checks.resultGroupSpecs))
  }

  @Test
  fun `missing weekly publisher metric fails`() {
    assertFailsWith<AssertionError> { checks.verify(changePublisherReach(clearMetric = true)) }
  }

  @Test
  fun `present zero publisher reach fails full-period checks`() {
    assertFailsWith<AssertionError> { checks.verify(changePublisherReach(clearMetric = false)) }
  }

  @Test
  fun `one noisy weekly zero is allowed`() {
    val original = report(checks.resultGroupSpecs)
    var changed = false
    val modified =
      changeRows(original, "Weekly publisher unique") { row ->
        if (changed) row
        else {
          changed = true
          row.copy {
            metricSet =
              row.metricSet.copy {
                components.clear()
                components +=
                  row.metricSet.componentsList.map { component ->
                    component.copy {
                      value =
                        component.value.copy {
                          nonCumulative = component.value.nonCumulative.copy { reach = 0 }
                        }
                    }
                  }
              }
          }
        }
      }
    checks.verify(modified)
  }

  @Test
  fun `weekly end at noon fails`() {
    val modified =
      changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
        row.copy {
          metadata =
            row.metadata.copy {
              metricEndTime =
                row.metadata.metricEndTime
                  .toBuilder()
                  .setSeconds(row.metadata.metricEndTime.seconds + 12 * 60 * 60)
                  .build()
            }
        }
      }
    assertFailsWith<AssertionError> { checks.verify(modified) }
  }

  @Test
  fun `redistributed demographic values fail despite correct total`() {
    var changed = 0
    val modified =
      changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
        if (
          row.metadata.metricEndTime == time(scenario.reportEnd) &&
            row.metadata.filter.impressionQualificationFilter.endsWith("/ami") &&
            changed < 2
        ) {
          changed++
          row.copy {
            metricSet =
              row.metricSet.copy {
                reportingUnit =
                  row.metricSet.reportingUnit.copy {
                    cumulative =
                      row.metricSet.reportingUnit.cumulative.copy {
                        reach = if (changed == 1) 0 else reach * 2
                      }
                  }
              }
          }
        } else row
      }
    assertFailsWith<AssertionError> { checks.verify(modified) }
  }

  @Test
  fun `modest demographic privacy noise passes`() {
    var changed = false
    val modified =
      changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
        if (
          !changed &&
            row.metadata.metricEndTime == time(scenario.reportEnd) &&
            row.metadata.filter.impressionQualificationFilter.endsWith("/mrc")
        ) {
          changed = true
          row.copy {
            metricSet =
              row.metricSet.copy {
                reportingUnit =
                  row.metricSet.reportingUnit.copy {
                    cumulative = row.metricSet.reportingUnit.cumulative.copy { reach += 50_000 }
                  }
              }
          }
        } else row
      }
    checks.verify(modified)
  }

  @Test
  fun `unequal demographic audiences pass with their original labels`() {
    checks.verifyDemographicReach(unequalDemographicRows(), UNEQUAL_REACH_BY_CELL)
  }

  @Test
  fun `swapping unequal demographic labels fails with unchanged reaches`() {
    val original = unequalDemographicRows()
    val swapped =
      original.indices.map { index ->
        original[index].copy { metadata = original[1 - index].metadata }
      }
    assertFailsWith<AssertionError> {
      checks.verifyDemographicReach(swapped, UNEQUAL_REACH_BY_CELL)
    }
  }

  private fun unequalDemographicRows(): List<ResultGroup.Result> =
    UNEQUAL_REACH_BY_CELL.map { (cell, expectedReach) ->
      ResultGroupKt.result {
        metadata =
          ResultGroupKt.metricMetadata {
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
        metricSet =
          ResultGroupKt.metricSet {
            reportingUnit =
              ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = expectedReach }
              }
          }
      }
    }

  private fun changePublisherReach(clearMetric: Boolean): BasicReport =
    changeRows(report(checks.resultGroupSpecs), "Weekly publisher unique") { row ->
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
                        if (clearMetric) clearNonCumulative()
                        else nonCumulative = component.value.nonCumulative.copy { reach = 0 }
                      }
                  }
              }
          }
      }
    }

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

  companion object {
    private val UNEQUAL_REACH_BY_CELL =
      linkedMapOf("MALE/YEARS_18_TO_34" to 1_000_000L, "FEMALE/YEARS_55_PLUS" to 3_000_000L)
  }
}
