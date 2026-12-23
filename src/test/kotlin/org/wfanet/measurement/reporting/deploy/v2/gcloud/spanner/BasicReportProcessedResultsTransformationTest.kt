/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner

import com.google.common.truth.Truth.assertThat as standardAssertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.type.DayOfWeek
import com.google.type.copy
import com.google.type.date
import com.google.type.dateTime
import com.google.type.timeZone
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.toTimestamp
import org.wfanet.measurement.internal.reporting.v2.DimensionSpecKt
import org.wfanet.measurement.internal.reporting.v2.EventTemplateFieldKt
import org.wfanet.measurement.internal.reporting.v2.ImpressionQualificationFilterSpec
import org.wfanet.measurement.internal.reporting.v2.MetricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResult
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResultKt
import org.wfanet.measurement.internal.reporting.v2.ReportingUnitKt
import org.wfanet.measurement.internal.reporting.v2.ResultGroupKt
import org.wfanet.measurement.internal.reporting.v2.ResultGroupMetricSpecKt
import org.wfanet.measurement.internal.reporting.v2.basicReport
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.dataProviderKey
import org.wfanet.measurement.internal.reporting.v2.dimensionSpec
import org.wfanet.measurement.internal.reporting.v2.eventTemplateField
import org.wfanet.measurement.internal.reporting.v2.impressionQualificationFilterSpec
import org.wfanet.measurement.internal.reporting.v2.metricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.reportingImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.reportingInterval
import org.wfanet.measurement.internal.reporting.v2.reportingSet
import org.wfanet.measurement.internal.reporting.v2.reportingSetKey
import org.wfanet.measurement.internal.reporting.v2.reportingSetResult
import org.wfanet.measurement.internal.reporting.v2.reportingUnit
import org.wfanet.measurement.internal.reporting.v2.resultGroup
import org.wfanet.measurement.internal.reporting.v2.resultGroupMetricSpec
import org.wfanet.measurement.internal.reporting.v2.resultGroupSpec
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.BasicReportProcessedResultsTransformation.buildResultGroups

@RunWith(JUnit4::class)
class BasicReportProcessedResultsTransformationTest {
  @Test
  fun `buildResultGroups creates result groups correctly`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                stackedIncrementalReach = true
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1.
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Composite
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                      stackedIncrementalReach += 10
                      stackedIncrementalReach += 15 // 25 - 10
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                          cumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 5 // 25 - 20
                            }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 200 }
                          cumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 15 // 25 - 10
                            }
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates ReportingSet components for a ReportingSet reporting unit`() {
    val componentReportingSet1Id = "component-reporting-set-1"
    val componentReportingSet2Id = "component-reporting-set-2"
    val unionReportingSetId = "union-reporting-set"

    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            reportingSetKeys =
              ReportingUnitKt.reportingSetKeys {
                reportingSetKeys += reportingSetKey {
                  externalReportingSetId = componentReportingSet1Id
                }
                reportingSetKeys += reportingSetKey {
                  externalReportingSetId = componentReportingSet2Id
                }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                stackedIncrementalReach = true
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    impressions = true
                  }
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = componentReportingSet1Id
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = componentReportingSet2Id
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Result for the union composite over the two component ReportingSets (the create side
        // mints this).
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = unionReportingSetId
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
      )

    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(listOf(componentReportingSet1Id, componentReportingSet2Id)) to
          unionReportingSetId
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        emptyMap(),
        compositeReportingSetIdBySetExpression,
      )

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          externalReportingSetId = componentReportingSet1Id
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          externalReportingSetId = componentReportingSet2Id
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                      stackedIncrementalReach += 10
                      stackedIncrementalReach += 15 // 25 - 10
                    }
                  reportingSetComponents +=
                    ResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                      externalReportingSetId = componentReportingSet1Id
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 10
                              impressions = 100
                            }
                          cumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 5 // 25 - 20
                            }
                        }
                    }
                  reportingSetComponents +=
                    ResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                      externalReportingSetId = componentReportingSet2Id
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet {
                              reach = 20
                              impressions = 200
                            }
                          cumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 15 // 25 - 10
                            }
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates multiple result groups for multiple result group specs`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                stackedIncrementalReach = true
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-2"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                stackedIncrementalReach = true
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Composite
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                      stackedIncrementalReach += 10
                      stackedIncrementalReach += 15 // 25 - 10
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                          cumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 5 // 25 - 20
                            }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 200 }
                          cumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 15 // 25 - 10
                            }
                        }
                    }
                }
            }
        },
        resultGroup {
          title = "result-group-2"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 10 }
                      stackedIncrementalReach += 10
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                        }
                    }
                }
            }
        },
      )

    assertThat(resultGroups).hasSize(2)
    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates result groups correctly when windowStartDate is set`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Composite
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = date {
                    day = REPORTING_INTERVAL.effectiveReportStart.day + 1
                    month = REPORTING_INTERVAL.effectiveReportStart.month
                    year = REPORTING_INTERVAL.effectiveReportStart.year
                  }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        }
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy { day = REPORTING_INTERVAL.effectiveReportStart.day + 1 }
                      .toTimestamp()
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates result groups correctly when reportingUnit has 1 component`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        }
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    val resultGroups =
      buildResultGroups(basicReport, reportingSetResults, primitiveInfoByDataProviderId, mapOf())

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 10 }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups takes only 5 elements from kplusreach when only 5 asked for`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    kPlusReach = 5
                    percentKPlusReach = true
                  }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          kPlusReach += 10
                          kPlusReach += 9
                          kPlusReach += 8
                          kPlusReach += 7
                          kPlusReach += 6
                          kPlusReach += 5
                          kPlusReach += 4
                          kPlusReach += 3
                          kPlusReach += 2
                          kPlusReach += 1
                          percentKPlusReach += 18.0f
                          percentKPlusReach += 16.0f
                          percentKPlusReach += 14.0f
                          percentKPlusReach += 12.0f
                          percentKPlusReach += 10.0f
                          percentKPlusReach += 9.0f
                          percentKPlusReach += 7.0f
                          percentKPlusReach += 5.0f
                          percentKPlusReach += 3.0f
                          percentKPlusReach += 1.0f
                        }
                    }
                }
            }
        }
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          )
      )

    val resultGroups =
      buildResultGroups(basicReport, reportingSetResults, primitiveInfoByDataProviderId, mapOf())

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      cumulative =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          kPlusReach += 10
                          kPlusReach += 9
                          kPlusReach += 8
                          kPlusReach += 7
                          kPlusReach += 6
                          percentKPlusReach += 18.0f
                          percentKPlusReach += 16.0f
                          percentKPlusReach += 14.0f
                          percentKPlusReach += 12.0f
                          percentKPlusReach += 10.0f
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates result groups correctly when weekly and noncumulative`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Composite
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
        DATA_PROVIDER_3_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_3.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_3_ID,
          ),
      )

    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        day = REPORTING_INTERVAL.reportEnd.day - 7
                        month = REPORTING_INTERVAL.reportEnd.month
                        year = REPORTING_INTERVAL.reportEnd.year
                      }
                      .toTimestamp()
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      nonCumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                          nonCumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 5 // 25 - 20
                            }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 200 }
                          nonCumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 15 // 25 - 10
                            }
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups handles weekly cumulative union alongside per-EDP non-cumulative`() {
    // Regression for issue #4132.
    //
    // Under a weekly cadence with `reporting_unit.cumulative` requested but no
    // `reporting_unit.non_cumulative`, the union composite ReportingSetResult is written as a
    // single
    // whole-report bucket keyed by `end=report_end` with NO `non_cumulative_start`. The
    // per-primitive `component.non_cumulative` RSRs are written per-week and DO have
    // `non_cumulative_start`. Those go to distinct window keys in the read map (one
    // key per `nonCumulativeWindowStartDate`), so the composite union isn't in the
    // per-week window's map and the per-primitives aren't in the union's window map.
    //
    // Pre-fix: `buildResults` unconditionally called `buildReportingUnitMetricSet` and
    // `buildComponentMetricSet` for every window, causing
    // `Map.getValue(...)` to throw `NoSuchElementException` -> `INTERNAL` from
    // `GetBasicReport`. Post-fix: the read skips a component / reporting_unit metric
    // set when the required ReportingSetResult isn't in that window.
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "weekly-cross-media"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                // reporting_unit.cumulative under weekly = whole-report cumulative
                // union reach; produces a single union ReportingSetResult with no
                // `non_cumulative_start`.
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                // Per-primitive weekly non-cumulative; produces one ReportingSetResult per
                // primitive
                // with `non_cumulative_start=Monday, end=Monday`.
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    impressions = true
                  }
              }
          }
        }
      }
    }

    val weeklyStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
    val reportingSetResults =
      listOf(
        // Primitive 1: weekly non-cumulative bucket.
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = weeklyStart
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 2: weekly non-cumulative bucket.
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = weeklyStart
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Composite (union): whole-report cumulative bucket with NO nonCumulativeStart.
        // This is the ReportingSetResult shape that pre-fix caused the crash.
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  // No nonCumulativeStart -- whole-report cumulative.
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )
    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID
      )

    // The main assertion: this call must NOT throw NoSuchElementException.
    val resultGroups =
      BasicReportProcessedResultsTransformation.buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val allResults = resultGroups.flatMap { it.resultsList }

    // The whole-report cumulative union bucket produces one Result carrying
    // reporting_unit.cumulative and no per-component metrics.
    val unionResult =
      allResults.single {
        it.metricSet.reportingUnit.hasCumulative() && it.metricSet.componentsList.isEmpty()
      }
    standardAssertThat(unionResult.metricSet.reportingUnit.cumulative.reach).isEqualTo(25L)

    // The per-week non-cumulative bucket produces one Result carrying per-primitive
    // component metrics for BOTH primitives with their exact reach + impressions.
    val perWeekResult =
      allResults.single {
        it.metricSet.componentsList.isNotEmpty() && !it.metricSet.reportingUnit.hasCumulative()
      }
    val componentByDpId = perWeekResult.metricSet.componentsList.associateBy { it.key }
    standardAssertThat(componentByDpId.keys).containsExactly(DATA_PROVIDER_1_ID, DATA_PROVIDER_2_ID)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_1_ID).value.nonCumulative.reach)
      .isEqualTo(10L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_1_ID).value.nonCumulative.impressions)
      .isEqualTo(100L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_2_ID).value.nonCumulative.reach)
      .isEqualTo(20L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_2_ID).value.nonCumulative.impressions)
      .isEqualTo(200L)
  }

  @Test
  fun `buildResultGroups skips per-primitive component metrics when a primitive's window bucket is absent`() {
    // Regression for the DATA_PROVIDER-keyed `continue` in buildResults. Under a weekly
    // cadence with `component.non_cumulative` requested, per-EDP RSRs live in per-week
    // buckets keyed by `(non_cumulative_start=Monday, end=Monday)`. If one primitive's
    // ReportingSetResult is missing from a given window's map (legitimate coverage gap: nothing was
    // computed for that primitive in that window), the read must skip that primitive's
    // metric slice rather than throw NoSuchElementException.
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "component-only-partial-coverage"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    impressions = true
                  }
              }
          }
        }
      }
    }

    val weeklyStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
    val reportingSetResults =
      listOf(
        // Only primitive 1 has data for this week. Primitive 2's ReportingSetResult is
        // intentionally absent.
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = weeklyStart
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        }
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    // Must not throw NoSuchElementException: Key <PRIMITIVE_REPORTING_SET_2_ID> is missing.
    val resultGroups =
      BasicReportProcessedResultsTransformation.buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression = emptyMap(),
      )

    val perWeekResult = resultGroups.single().resultsList.single()
    val componentByDpId = perWeekResult.metricSet.componentsList.associateBy { it.key }
    // Only the primitive with data appears; the missing one is silently skipped.
    standardAssertThat(componentByDpId.keys).containsExactly(DATA_PROVIDER_1_ID)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_1_ID).value.nonCumulative.reach)
      .isEqualTo(10L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_1_ID).value.nonCumulative.impressions)
      .isEqualTo(100L)
  }

  @Test
  fun `buildResultGroups skips per-composite component metrics when a composite's window bucket is absent`() {
    // Regression for the REPORTING_SET-keyed `continue` in buildResults (mirror of the
    // DATA_PROVIDER-branch test above). Under a weekly cadence with `component.non_cumulative`
    // requested on a ReportingSet-keyed reporting_unit, per-composite RSRs live in per-week
    // buckets keyed by `(non_cumulative_start=Monday, end=Monday)`. If one composite's
    // ReportingSetResult is
    // missing from a given window's map (legitimate coverage gap: nothing was computed for
    // that composite in that window), the read must skip that composite's metric slice rather
    // than throw NoSuchElementException.
    val componentReportingSet1Id = "component-reporting-set-1"
    val componentReportingSet2Id = "component-reporting-set-2"

    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "reporting-set-component-partial-coverage"
          reportingUnit = reportingUnit {
            reportingSetKeys =
              ReportingUnitKt.reportingSetKeys {
                reportingSetKeys += reportingSetKey {
                  externalReportingSetId = componentReportingSet1Id
                }
                reportingSetKeys += reportingSetKey {
                  externalReportingSetId = componentReportingSet2Id
                }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative =
                  ResultGroupMetricSpecKt.basicMetricSetSpec {
                    reach = true
                    impressions = true
                  }
              }
          }
        }
      }
    }

    val weeklyStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
    val reportingSetResults =
      listOf(
        // Only component 1 has data for this week. Component 2's ReportingSetResult is
        // intentionally absent.
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = componentReportingSet1Id
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = weeklyStart
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        }
      )

    // Must not throw NoSuchElementException: Key <componentReportingSet2Id> is missing.
    val resultGroups =
      BasicReportProcessedResultsTransformation.buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId = emptyMap(),
        compositeReportingSetIdBySetExpression = emptyMap(),
      )

    val perWeekResult = resultGroups.single().resultsList.single()
    val componentByRsId =
      perWeekResult.metricSet.reportingSetComponentsList.associateBy { it.externalReportingSetId }
    // Only the composite with data appears; the missing one is silently skipped.
    standardAssertThat(componentByRsId.keys).containsExactly(componentReportingSet1Id)
    standardAssertThat(componentByRsId.getValue(componentReportingSet1Id).value.nonCumulative.reach)
      .isEqualTo(10L)
    standardAssertThat(
        componentByRsId.getValue(componentReportingSet1Id).value.nonCumulative.impressions
      )
      .isEqualTo(100L)
  }

  @Test
  fun `buildResultGroups reports 0 for incremental and unique reach that depend on a suppressed cell`() {
    // A multimeasurement cell that is suppressed has no ReportingSetResult. Here primitive 1's cell
    // is suppressed while the union passes.
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "suppressed-component"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                stackedIncrementalReach = true
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val reportingSetResults =
      listOf(
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 20 }
                    }
                }
            }
        },
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping = ReportingSetResultKt.DimensionKt.grouping {}
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
      )
    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )
    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val metricSet = resultGroups.single().resultsList.single().metricSet
    // The union is reported as usual.
    standardAssertThat(metricSet.reportingUnit.cumulative.reach).isEqualTo(25L)
    // Both stacked incremental entries depend on primitive 1's reach.
    standardAssertThat(metricSet.reportingUnit.stackedIncrementalReachList).containsExactly(0L, 0L)
    val componentByDpId = metricSet.componentsList.associateBy { it.key }
    // Primitive 1 has no result, so its component is not set.
    standardAssertThat(componentByDpId.keys).containsExactly(DATA_PROVIDER_2_ID)
    val component2 = componentByDpId.getValue(DATA_PROVIDER_2_ID).value
    standardAssertThat(component2.cumulative.reach).isEqualTo(20L)
    // Primitive 2's unique reach is the union less primitive 1's reach.
    standardAssertThat(component2.cumulativeUnique.reach).isEqualTo(0L)
  }

  @Test
  fun `buildResultGroups reports unique reach of 3 components when only unique reach is requested`() {
    // Only the unions are computed, so no component has a standalone reach.
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "unique-only"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_3_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val total = metricFrequencySpec { total = true }
    val window = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
    val reportingSetResults =
      listOf(
        buildReportingSetResult(1, COMPOSITE_REPORTING_SET_1_2_3_ID, total, window, reach = 100),
        buildReportingSetResult(2, COMPOSITE_REPORTING_SET_2_3_ID, total, window, reach = 60),
        buildReportingSetResult(3, COMPOSITE_REPORTING_SET_1_3_ID, total, window, reach = 70),
        buildReportingSetResult(4, COMPOSITE_REPORTING_SET_1_2_ID, total, window, reach = 80),
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        threePrimitiveInfoByDataProviderId,
        threeComponentCompositeReportingSetIdBySetExpression,
      )

    val metricSet = resultGroups.single().resultsList.single().metricSet
    val componentByDpId = metricSet.componentsList.associate { it.key to it.value }
    standardAssertThat(componentByDpId.keys)
      .containsExactly(DATA_PROVIDER_1_ID, DATA_PROVIDER_2_ID, DATA_PROVIDER_3_ID)
    // Each unique reach is the union of all three less the union of the other two.
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_1_ID).cumulativeUnique.reach)
      .isEqualTo(40L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_2_ID).cumulativeUnique.reach)
      .isEqualTo(30L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_3_ID).cumulativeUnique.reach)
      .isEqualTo(20L)
    standardAssertThat(componentByDpId.values.none { it.hasCumulative() }).isTrue()
  }

  @Test
  fun `buildResultGroups reports a breakdown whose cells are all suppressed with zero values`() {
    // The total passes but every age group cell is suppressed, so the breakdown has no
    // ReportingSetResult.
    val metricSpec = resultGroupMetricSpec {
      reportingUnit =
        ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
          cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
        }
    }
    val singleComponentReportingUnit = reportingUnit {
      dataProviderKeys =
        ReportingUnitKt.dataProviderKeys {
          dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
        }
    }
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "total"
          reportingUnit = singleComponentReportingUnit
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = metricSpec
        }
        resultGroupSpecs += resultGroupSpec {
          title = "by-age"
          reportingUnit = singleComponentReportingUnit
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += AGE_GROUP_PATH }
          }
          resultGroupMetricSpec = metricSpec
        }
      }
    }
    val reportingSetResults =
      listOf(
        buildReportingSetResult(
          1,
          PRIMITIVE_REPORTING_SET_1_ID,
          metricFrequencySpec { total = true },
          ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd },
          reach = 30,
        )
      )
    val ageGroupings =
      listOf("YEARS_18_TO_34", "YEARS_35_TO_54").map { ageGroup ->
        ReportingSetResultKt.DimensionKt.grouping {
          valueByPath[AGE_GROUP_PATH] = EventTemplateFieldKt.fieldValue { enumValue = ageGroup }
        }
      }
    val genderGrouping =
      ReportingSetResultKt.DimensionKt.grouping {
        valueByPath["person.gender"] = EventTemplateFieldKt.fieldValue { enumValue = "FEMALE" }
      }
    val groupings = ageGroupings + genderGrouping + ReportingSetResultKt.DimensionKt.grouping {}

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        mapOf(
          DATA_PROVIDER_1_ID to
            BasicReportProcessedResultsTransformation.PrimitiveInfo(
              eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
            )
        ),
        emptyMap(),
        groupings,
        multimeasurement = true,
      )

    val resultGroupByTitle = resultGroups.associateBy { it.title }
    val totalResult = resultGroupByTitle.getValue("total").resultsList.single()
    standardAssertThat(totalResult.metricSet.reportingUnit.cumulative.reach).isEqualTo(30L)
    val ageResults = resultGroupByTitle.getValue("by-age").resultsList
    standardAssertThat(ageResults.map { it.metadata.dimensionSpecSummary.groupingsList })
      .containsExactly(
        listOf(
          eventTemplateField {
            path = AGE_GROUP_PATH
            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
          }
        ),
        listOf(
          eventTemplateField {
            path = AGE_GROUP_PATH
            value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_35_TO_54" }
          }
        ),
      )
    for (ageResult in ageResults) {
      standardAssertThat(ageResult.metadata.metricEndTime)
        .isEqualTo(totalResult.metadata.metricEndTime)
      standardAssertThat(ageResult.metricSet.reportingUnit.hasCumulative()).isTrue()
      standardAssertThat(ageResult.metricSet.reportingUnit.cumulative.reach).isEqualTo(0L)
    }
  }

  @Test
  fun `buildResultGroups reports zero weekly reach for each age group when only the total passes`() {
    // Only the ungrouped total passes. Every weekly age group cell is suppressed, so the weekly
    // breakdown has no ReportingSetResult and no other weekly breakdown has windows either.
    val singleComponentReportingUnit = reportingUnit {
      dataProviderKeys =
        ReportingUnitKt.dataProviderKeys {
          dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
        }
    }
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "total"
          reportingUnit = singleComponentReportingUnit
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "weekly-by-age"
          reportingUnit = singleComponentReportingUnit
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += AGE_GROUP_PATH }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val reportingSetResults =
      listOf(
        buildReportingSetResult(
          1,
          PRIMITIVE_REPORTING_SET_1_ID,
          metricFrequencySpec { total = true },
          ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd },
          reach = 30,
        )
      )
    val ageGroups = listOf("YEARS_18_TO_34", "YEARS_35_TO_54")
    val ageGroupings =
      ageGroups.map { ageGroup ->
        ReportingSetResultKt.DimensionKt.grouping {
          valueByPath[AGE_GROUP_PATH] = EventTemplateFieldKt.fieldValue { enumValue = ageGroup }
        }
      }
    val groupings = ageGroupings + ReportingSetResultKt.DimensionKt.grouping {}

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        mapOf(
          DATA_PROVIDER_1_ID to
            BasicReportProcessedResultsTransformation.PrimitiveInfo(
              eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
            )
        ),
        emptyMap(),
        groupings,
        multimeasurement = true,
      )

    val resultGroupByTitle = resultGroups.associateBy { it.title }
    val totalResult = resultGroupByTitle.getValue("total").resultsList.single()
    standardAssertThat(totalResult.metricSet.reportingUnit.cumulative.reach).isEqualTo(30L)
    // The report runs from Wednesday 2025-01-01 to 2025-01-31, in weeks ending on Mondays.
    fun timestampOn(januaryDay: Int) =
      REPORTING_INTERVAL.effectiveReportStart.copy { day = januaryDay }.toTimestamp()
    val weekStartDays = listOf(1, 6, 13, 20, 27)
    val weekEndDays = listOf(6, 13, 20, 27, 31)
    val weeklyAgeResults = resultGroupByTitle.getValue("weekly-by-age").resultsList
    val actualWindows =
      weeklyAgeResults.map { result ->
        Triple(
          result.metadata.dimensionSpecSummary.groupingsList.single().value.enumValue,
          result.metadata.nonCumulativeMetricStartTime,
          result.metadata.metricEndTime,
        )
      }
    val expectedWindows =
      ageGroups.flatMap { ageGroup ->
        weekStartDays.zip(weekEndDays) { startDay, endDay ->
          Triple(ageGroup, timestampOn(startDay), timestampOn(endDay))
        }
      }
    standardAssertThat(actualWindows).containsExactlyElementsIn(expectedWindows)
    for (result in weeklyAgeResults) {
      standardAssertThat(result.metricSet.reportingUnit.hasNonCumulative()).isTrue()
      standardAssertThat(result.metricSet.reportingUnit.nonCumulative.reach).isEqualTo(0L)
    }
  }

  @Test
  fun `buildResultGroups reports zero reach for the suppressed rows of a breakdown with a passing row`() {
    // Of two age groups over five weeks, only YEARS_18_TO_34 in the first week passes. The other
    // nine rows have no ReportingSetResult.
    val weekly = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "weekly-by-age"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = weekly
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += AGE_GROUP_PATH }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val ageGroups = listOf("YEARS_18_TO_34", "YEARS_35_TO_54")
    val ageGroupings =
      ageGroups.map { ageGroup ->
        ReportingSetResultKt.DimensionKt.grouping {
          valueByPath[AGE_GROUP_PATH] = EventTemplateFieldKt.fieldValue { enumValue = ageGroup }
        }
      }
    // The report runs from Wednesday 2025-01-01 to 2025-01-31, in weeks ending on Mondays.
    val firstWeek =
      ReportingSetResultKt.reportingWindow {
        nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day = 1 }
        end = REPORTING_INTERVAL.reportEnd.copy { day = 6 }
      }
    val firstWeekReachByExternalReportingSetId =
      listOf(
        PRIMITIVE_REPORTING_SET_1_ID to 30L,
        PRIMITIVE_REPORTING_SET_2_ID to 25L,
        COMPOSITE_REPORTING_SET_1_2_ID to 50L,
      )
    val reportingSetResults =
      firstWeekReachByExternalReportingSetId.mapIndexed { index, (externalReportingSetId, reach) ->
        buildReportingSetResult(
          index + 1L,
          externalReportingSetId,
          weekly,
          firstWeek,
          reach = reach,
          nonCumulativeReach = reach,
          grouping = ageGroupings.first(),
        )
      }

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        threePrimitiveInfoByDataProviderId,
        threeComponentCompositeReportingSetIdBySetExpression,
        ageGroupings + ReportingSetResultKt.DimensionKt.grouping {},
        multimeasurement = true,
      )

    fun timestampOn(januaryDay: Int) =
      REPORTING_INTERVAL.effectiveReportStart.copy { day = januaryDay }.toTimestamp()
    val weekStartDays = listOf(1, 6, 13, 20, 27)
    val weekEndDays = listOf(6, 13, 20, 27, 31)
    // Each row's non-cumulative and unique reach of data providers 1 and 2.
    val actualReachByRow =
      resultGroups.single().resultsList.associate { result ->
        val componentByDpId = result.metricSet.componentsList.associate { it.key to it.value }
        val dp1 = componentByDpId.getValue(DATA_PROVIDER_1_ID)
        val dp2 = componentByDpId.getValue(DATA_PROVIDER_2_ID)
        val row =
          Triple(
            result.metadata.dimensionSpecSummary.groupingsList.single().value.enumValue,
            result.metadata.nonCumulativeMetricStartTime,
            result.metadata.metricEndTime,
          )
        val reaches =
          listOf(
            dp1.nonCumulative.reach,
            dp1.nonCumulativeUnique.reach,
            dp2.nonCumulative.reach,
            dp2.nonCumulativeUnique.reach,
          )
        row to reaches
      }
    val expectedReachByRow = buildMap {
      for (ageGroup in ageGroups) {
        for ((startDay, endDay) in weekStartDays.zip(weekEndDays)) {
          put(Triple(ageGroup, timestampOn(startDay), timestampOn(endDay)), listOf(0L, 0L, 0L, 0L))
        }
      }
      // The union is 50, so the reach unique to data provider 1 is 25 and to 2 is 20.
      put(Triple(ageGroups.first(), timestampOn(1), timestampOn(6)), listOf(30L, 25L, 25L, 20L))
    }
    standardAssertThat(actualReachByRow).containsExactlyEntriesIn(expectedReachByRow)
    for (result in resultGroups.single().resultsList) {
      for (component in result.metricSet.componentsList) {
        standardAssertThat(component.value.hasNonCumulative()).isTrue()
        standardAssertThat(component.value.hasNonCumulativeUnique()).isTrue()
      }
    }
  }

  @Test
  fun `buildResultGroups reports one row per week when cumulative and weekly groups share ages`() {
    // Both result groups read the same ReportingSetResults. Their rows have a week start because
    // the weekly group asks for non-cumulative reach, which the cumulative group does not.
    val weekly = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
    val singleComponentReportingUnit = reportingUnit {
      dataProviderKeys =
        ReportingUnitKt.dataProviderKeys {
          dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
        }
    }
    val byAge = dimensionSpec {
      grouping = DimensionSpecKt.grouping { eventTemplateFields += AGE_GROUP_PATH }
    }
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "cumulative-by-age"
          reportingUnit = singleComponentReportingUnit
          metricFrequency = weekly
          dimensionSpec = byAge
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
        resultGroupSpecs += resultGroupSpec {
          title = "weekly-by-age"
          reportingUnit = singleComponentReportingUnit
          metricFrequency = weekly
          dimensionSpec = byAge
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val ageGroups = listOf("YEARS_18_TO_34", "YEARS_35_TO_54")
    val ageGroupings =
      ageGroups.map { ageGroup ->
        ReportingSetResultKt.DimensionKt.grouping {
          valueByPath[AGE_GROUP_PATH] = EventTemplateFieldKt.fieldValue { enumValue = ageGroup }
        }
      }
    // The report runs from Wednesday 2025-01-01 to 2025-01-31, in weeks ending on Mondays.
    val firstWeek =
      ReportingSetResultKt.reportingWindow {
        nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day = 1 }
        end = REPORTING_INTERVAL.reportEnd.copy { day = 6 }
      }
    val reportingSetResults =
      listOf(
        buildReportingSetResult(
          1,
          PRIMITIVE_REPORTING_SET_1_ID,
          weekly,
          firstWeek,
          reach = 30,
          nonCumulativeReach = 12,
          grouping = ageGroupings.first(),
        )
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        mapOf(
          DATA_PROVIDER_1_ID to
            BasicReportProcessedResultsTransformation.PrimitiveInfo(
              eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
            )
        ),
        emptyMap(),
        ageGroupings + ReportingSetResultKt.DimensionKt.grouping {},
        multimeasurement = true,
      )

    fun timestampOn(januaryDay: Int) =
      REPORTING_INTERVAL.effectiveReportStart.copy { day = januaryDay }.toTimestamp()
    val weekEndDays = listOf(6, 13, 20, 27, 31)
    val expectedRows =
      ageGroups.flatMap { ageGroup -> weekEndDays.map { ageGroup to timestampOn(it) } }
    val firstRow = ageGroups.first() to timestampOn(6)
    val resultGroupByTitle = resultGroups.associateBy { it.title }
    // Each group has one row per age group and week, whatever the week start of its key.
    for (title in listOf("cumulative-by-age", "weekly-by-age")) {
      val results = resultGroupByTitle.getValue(title).resultsList
      val rows =
        results.map {
          it.metadata.dimensionSpecSummary.groupingsList.single().value.enumValue to
            it.metadata.metricEndTime
        }
      standardAssertThat(rows).containsExactlyElementsIn(expectedRows)
    }
    val cumulativeReachByRow =
      resultGroupByTitle.getValue("cumulative-by-age").resultsList.associate {
        val row =
          it.metadata.dimensionSpecSummary.groupingsList.single().value.enumValue to
            it.metadata.metricEndTime
        row to it.metricSet.reportingUnit.cumulative.reach
      }
    standardAssertThat(cumulativeReachByRow)
      .containsExactlyEntriesIn(expectedRows.associateWith { if (it == firstRow) 30L else 0L })
    val weeklyReachByRow =
      resultGroupByTitle.getValue("weekly-by-age").resultsList.associate {
        val row =
          it.metadata.dimensionSpecSummary.groupingsList.single().value.enumValue to
            it.metadata.metricEndTime
        row to it.metricSet.reportingUnit.nonCumulative.reach
      }
    standardAssertThat(weeklyReachByRow)
      .containsExactlyEntriesIn(expectedRows.associateWith { if (it == firstRow) 12L else 0L })
  }

  @Test
  fun `buildResultGroups combines a cumulative window and weekly windows of the same row`() {
    // The union has only cumulative reach, so its window has no week start. The primitives have
    // weekly reach, so theirs do. All three are in the row for YEARS_18_TO_34 in week one.
    val weekly = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "weekly-by-age"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = weekly
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += AGE_GROUP_PATH }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val ageGroups = listOf("YEARS_18_TO_34", "YEARS_35_TO_54")
    val ageGroupings =
      ageGroups.map { ageGroup ->
        ReportingSetResultKt.DimensionKt.grouping {
          valueByPath[AGE_GROUP_PATH] = EventTemplateFieldKt.fieldValue { enumValue = ageGroup }
        }
      }
    // The report runs from Wednesday 2025-01-01 to 2025-01-31, in weeks ending on Mondays.
    val firstWeekEnd = REPORTING_INTERVAL.reportEnd.copy { day = 6 }
    val firstWeek =
      ReportingSetResultKt.reportingWindow {
        nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day = 1 }
        end = firstWeekEnd
      }
    val reportingSetResults =
      listOf(
        buildReportingSetResult(
          1,
          PRIMITIVE_REPORTING_SET_1_ID,
          weekly,
          firstWeek,
          reach = 35,
          nonCumulativeReach = 30,
          grouping = ageGroupings.first(),
        ),
        buildReportingSetResult(
          2,
          PRIMITIVE_REPORTING_SET_2_ID,
          weekly,
          firstWeek,
          reach = 28,
          nonCumulativeReach = 25,
          grouping = ageGroupings.first(),
        ),
        buildReportingSetResult(
          3,
          COMPOSITE_REPORTING_SET_1_2_ID,
          weekly,
          ReportingSetResultKt.reportingWindow { end = firstWeekEnd },
          reach = 50,
          grouping = ageGroupings.first(),
        ),
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        threePrimitiveInfoByDataProviderId,
        threeComponentCompositeReportingSetIdBySetExpression,
        ageGroupings + ReportingSetResultKt.DimensionKt.grouping {},
        multimeasurement = true,
      )

    fun timestampOn(januaryDay: Int) =
      REPORTING_INTERVAL.effectiveReportStart.copy { day = januaryDay }.toTimestamp()
    val weekStartDays = listOf(1, 6, 13, 20, 27)
    val weekEndDays = listOf(6, 13, 20, 27, 31)
    // Each row's combined cumulative reach and the weekly reach of data providers 1 and 2.
    val actualReachByRow =
      resultGroups.single().resultsList.associate { result ->
        val componentByDpId = result.metricSet.componentsList.associate { it.key to it.value }
        val row =
          Triple(
            result.metadata.dimensionSpecSummary.groupingsList.single().value.enumValue,
            result.metadata.nonCumulativeMetricStartTime,
            result.metadata.metricEndTime,
          )
        val reaches =
          listOf(
            result.metricSet.reportingUnit.cumulative.reach,
            componentByDpId.getValue(DATA_PROVIDER_1_ID).nonCumulative.reach,
            componentByDpId.getValue(DATA_PROVIDER_2_ID).nonCumulative.reach,
          )
        row to reaches
      }
    val expectedReachByRow = buildMap {
      for (ageGroup in ageGroups) {
        for ((startDay, endDay) in weekStartDays.zip(weekEndDays)) {
          put(Triple(ageGroup, timestampOn(startDay), timestampOn(endDay)), listOf(0L, 0L, 0L))
        }
      }
      put(Triple(ageGroups.first(), timestampOn(1), timestampOn(6)), listOf(50L, 30L, 25L))
    }
    standardAssertThat(actualReachByRow).containsExactlyEntriesIn(expectedReachByRow)
    standardAssertThat(resultGroups.single().resultsList).hasSize(10)
  }

  @Test
  fun `buildResultGroups reports cumulative unique reach when a weekly cell is suppressed`() {
    // Primitive 1's weekly cell is suppressed but its cumulative cell passes. Its window keeps the
    // week's start date, so it lands in the same result as the union.
    val weekly = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
    val window =
      ReportingSetResultKt.reportingWindow {
        nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
        end = REPORTING_INTERVAL.reportEnd
      }
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "weekly"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = weekly
          dimensionSpec = dimensionSpec {}
          resultGroupMetricSpec = resultGroupMetricSpec {
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
                cumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }
    val reportingSetResults =
      listOf(
        buildReportingSetResult(1, PRIMITIVE_REPORTING_SET_1_ID, weekly, window, reach = 30),
        buildReportingSetResult(
          2,
          PRIMITIVE_REPORTING_SET_2_ID,
          weekly,
          window,
          reach = 25,
          nonCumulativeReach = 10,
        ),
        buildReportingSetResult(
          3,
          COMPOSITE_REPORTING_SET_1_2_ID,
          weekly,
          window,
          reach = 50,
          nonCumulativeReach = 20,
        ),
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        threePrimitiveInfoByDataProviderId,
        threeComponentCompositeReportingSetIdBySetExpression,
      )

    val metricSet = resultGroups.single().resultsList.single().metricSet
    val componentByDpId = metricSet.componentsList.associate { it.key to it.value }
    // Primitive 2's unique reach is the union less primitive 1's cumulative reach.
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_2_ID).cumulativeUnique.reach)
      .isEqualTo(20L)
    standardAssertThat(componentByDpId.getValue(DATA_PROVIDER_1_ID).cumulativeUnique.reach)
      .isEqualTo(25L)
  }

  @Test
  fun `buildResultGroups creates result groups correctly when reporting unit with 3 components`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_3_ID }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            reportingUnit =
              ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { reach = true }
              }
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                nonCumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                nonCumulativeUnique = ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Primitive 3
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_3_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 30
                          impressions = 300
                        }
                    }
                }
            }
        },
        // Composite
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 4
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 25 }
                    }
                }
            }
        },
        // Composite 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 5
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_2_3_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 30 }
                    }
                }
            }
        },
        // Composite 3
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 6
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_3_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 45 }
                    }
                }
            }
        },
        // Composite 4
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 7
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = COMPOSITE_REPORTING_SET_1_2_3_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart = REPORTING_INTERVAL.reportEnd.copy { day -= 7 }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      nonCumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 55 }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
        DATA_PROVIDER_3_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_3.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_3_ID,
          ),
      )

    val compositeReportingSetIdBySetExpression =
      mapOf(
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)
        ) to COMPOSITE_REPORTING_SET_1_2_ID,
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_3_ID)
        ) to COMPOSITE_REPORTING_SET_1_3_ID,
        buildUnionSetExpression(
          listOf(PRIMITIVE_REPORTING_SET_2_ID, PRIMITIVE_REPORTING_SET_3_ID)
        ) to COMPOSITE_REPORTING_SET_2_3_ID,
        buildUnionSetExpression(
          listOf(
            PRIMITIVE_REPORTING_SET_1_ID,
            PRIMITIVE_REPORTING_SET_2_ID,
            PRIMITIVE_REPORTING_SET_3_ID,
          )
        ) to COMPOSITE_REPORTING_SET_1_2_3_ID,
      )

    val resultGroups =
      buildResultGroups(
        basicReport,
        reportingSetResults,
        primitiveInfoByDataProviderId,
        compositeReportingSetIdBySetExpression,
      )

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_3_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_3_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg3"
                              }
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg4"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        day = REPORTING_INTERVAL.reportEnd.day - 7
                        month = REPORTING_INTERVAL.reportEnd.month
                        year = REPORTING_INTERVAL.reportEnd.year
                      }
                      .toTimestamp()
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  reportingUnit =
                    ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
                      nonCumulative = ResultGroupKt.MetricSetKt.basicMetricSet { reach = 55 }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                          nonCumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 25 // 55 - 30
                            }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 200 }
                          nonCumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 10 // 55 - 45
                            }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_3_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          nonCumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 300 }
                          nonCumulativeUnique =
                            ResultGroupKt.MetricSetKt.uniqueMetricSet {
                              reach = 30 // 55 - 25
                            }
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates different results for different IQFs`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        impressionQualificationFilters += CUSTOM_IMPRESSION_QUALIFICATION_FILTER
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += CUSTOM_IMPRESSION_QUALIFICATION_FILTER
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { total = true }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1
        reportingSetResult {
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 1 custom
        reportingSetResult {
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              custom = true
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Primitive 2
        reportingSetResult {
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 30
                          impressions = 300
                        }
                    }
                }
            }
        },
        // Primitive 2 custom
        reportingSetResult {
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              custom = true
              metricFrequencySpec = metricFrequencySpec { total = true }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key = ReportingSetResultKt.reportingWindow { end = REPORTING_INTERVAL.reportEnd }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 40
                          impressions = 400
                        }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    val resultGroups =
      buildResultGroups(basicReport, reportingSetResults, primitiveInfoByDataProviderId, mapOf())

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 300 }
                        }
                    }
                }
            }
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { total = true }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = CUSTOM_IMPRESSION_QUALIFICATION_FILTER
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 200 }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 400 }
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  @Test
  fun `buildResultGroups creates different results for different windows`() {
    val basicReport = basicReport {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      details = basicReportDetails {
        impressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        effectiveImpressionQualificationFilters += IMPRESSION_QUALIFICATION_FILTER_1
        reportingInterval = REPORTING_INTERVAL
        resultGroupSpecs += resultGroupSpec {
          title = "result-group-1"
          reportingUnit = reportingUnit {
            dataProviderKeys =
              ReportingUnitKt.dataProviderKeys {
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_1_ID }
                dataProviderKeys += dataProviderKey { cmmsDataProviderId = DATA_PROVIDER_2_ID }
              }
          }
          metricFrequency = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
          dimensionSpec = dimensionSpec {
            grouping = DimensionSpecKt.grouping { eventTemplateFields += "person.age_group" }
          }
          resultGroupMetricSpec = resultGroupMetricSpec {
            populationSize = true
            component =
              ResultGroupMetricSpecKt.componentMetricSetSpec {
                cumulative = ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
              }
          }
        }
      }
    }

    val reportingSetResults =
      listOf(
        // Primitive 1
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 1
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart =
                    REPORTING_INTERVAL.reportEnd.copy {
                      day = REPORTING_INTERVAL.effectiveReportStart.day
                      month = REPORTING_INTERVAL.effectiveReportStart.month
                      year = REPORTING_INTERVAL.effectiveReportStart.year
                    }
                  end =
                    REPORTING_INTERVAL.reportEnd.copy {
                      day = REPORTING_INTERVAL.effectiveReportStart.day + 7
                      month = REPORTING_INTERVAL.effectiveReportStart.month
                      year = REPORTING_INTERVAL.effectiveReportStart.year
                    }
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 10
                          impressions = 100
                        }
                    }
                }
            }
        },
        // Primitive 1 week 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 2
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart =
                    REPORTING_INTERVAL.reportEnd.copy {
                      day = REPORTING_INTERVAL.effectiveReportStart.day + 7
                      month = REPORTING_INTERVAL.effectiveReportStart.month
                      year = REPORTING_INTERVAL.effectiveReportStart.year
                    }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 20
                          impressions = 200
                        }
                    }
                }
            }
        },
        // Primitive 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 3
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart =
                    REPORTING_INTERVAL.reportEnd.copy {
                      day = REPORTING_INTERVAL.effectiveReportStart.day
                      month = REPORTING_INTERVAL.effectiveReportStart.month
                      year = REPORTING_INTERVAL.effectiveReportStart.year
                    }
                  end =
                    REPORTING_INTERVAL.reportEnd.copy {
                      day = REPORTING_INTERVAL.effectiveReportStart.day + 7
                      month = REPORTING_INTERVAL.effectiveReportStart.month
                      year = REPORTING_INTERVAL.effectiveReportStart.year
                    }
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 30
                          impressions = 300
                        }
                    }
                }
            }
        },
        // Primitive 2 week 2
        reportingSetResult {
          cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
          externalReportResultId = EXTERNAL_REPORT_RESULT_ID
          externalReportingSetResultId = 4
          dimension =
            ReportingSetResultKt.dimension {
              externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
              externalImpressionQualificationFilterId =
                IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
              metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
              grouping =
                ReportingSetResultKt.DimensionKt.grouping {
                  valueByPath["person.age_group"] =
                    EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                }
            }
          populationSize = 100
          reportingWindowResults +=
            ReportingSetResultKt.reportingWindowEntry {
              key =
                ReportingSetResultKt.reportingWindow {
                  nonCumulativeStart =
                    REPORTING_INTERVAL.reportEnd.copy {
                      day = REPORTING_INTERVAL.effectiveReportStart.day + 7
                      month = REPORTING_INTERVAL.effectiveReportStart.month
                      year = REPORTING_INTERVAL.effectiveReportStart.year
                    }
                  end = REPORTING_INTERVAL.reportEnd
                }
              value =
                ReportingSetResultKt.reportingWindowResult {
                  processedReportResultValues =
                    ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                      cumulativeResults =
                        ResultGroupKt.MetricSetKt.basicMetricSet {
                          reach = 40
                          impressions = 400
                        }
                    }
                }
            }
        },
      )

    val primitiveInfoByDataProviderId =
      mapOf(
        DATA_PROVIDER_1_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
          ),
        DATA_PROVIDER_2_ID to
          BasicReportProcessedResultsTransformation.PrimitiveInfo(
            eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
            externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
          ),
      )

    val resultGroups =
      buildResultGroups(basicReport, reportingSetResults, primitiveInfoByDataProviderId, mapOf())

    val expectedResultGroups =
      listOf(
        resultGroup {
          title = "result-group-1"
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime =
                    REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy { day = REPORTING_INTERVAL.effectiveReportStart.day + 7 }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 100 }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 300 }
                        }
                    }
                }
            }
          results +=
            ResultGroupKt.result {
              metadata =
                ResultGroupKt.metricMetadata {
                  reportingUnitSummary =
                    ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_1_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg1"
                              }
                        }
                      reportingUnitComponentSummary +=
                        ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
                          cmmsDataProviderId = DATA_PROVIDER_2_ID
                          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
                          eventGroupSummaries +=
                            ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt
                              .eventGroupSummary {
                                cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
                                cmmsEventGroupId = "eg2"
                              }
                        }
                    }
                  nonCumulativeMetricStartTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy { day = REPORTING_INTERVAL.effectiveReportStart.day + 7 }
                      .toTimestamp()
                  cumulativeMetricStartTime = REPORTING_INTERVAL.effectiveReportStart.toTimestamp()
                  metricEndTime =
                    REPORTING_INTERVAL.effectiveReportStart
                      .copy {
                        year = REPORTING_INTERVAL.reportEnd.year
                        month = REPORTING_INTERVAL.reportEnd.month
                        day = REPORTING_INTERVAL.reportEnd.day
                      }
                      .toTimestamp()
                  metricFrequencySpec = metricFrequencySpec { weekly = DayOfWeek.MONDAY }
                  dimensionSpecSummary =
                    ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                      groupings += eventTemplateField {
                        path = "person.age_group"
                        value = EventTemplateFieldKt.fieldValue { enumValue = "YEARS_18_TO_34" }
                      }
                    }
                  filter = IMPRESSION_QUALIFICATION_FILTER_1
                }
              metricSet =
                ResultGroupKt.metricSet {
                  populationSize = 100
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_1_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 200 }
                        }
                    }
                  components +=
                    ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                      key = DATA_PROVIDER_2_ID
                      value =
                        ResultGroupKt.MetricSetKt.componentMetricSet {
                          cumulative =
                            ResultGroupKt.MetricSetKt.basicMetricSet { impressions = 400 }
                        }
                    }
                }
            }
        }
      )

    assertThat(resultGroups)
      .ignoringRepeatedFieldOrder()
      .containsExactlyElementsIn(expectedResultGroups)
  }

  private val threePrimitiveInfoByDataProviderId =
    mapOf(
      DATA_PROVIDER_1_ID to
        BasicReportProcessedResultsTransformation.PrimitiveInfo(
          eventGroupKeys = PRIMITIVE_REPORTING_SET_1.primitive.eventGroupKeysList.toSet(),
          externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID,
        ),
      DATA_PROVIDER_2_ID to
        BasicReportProcessedResultsTransformation.PrimitiveInfo(
          eventGroupKeys = PRIMITIVE_REPORTING_SET_2.primitive.eventGroupKeysList.toSet(),
          externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID,
        ),
      DATA_PROVIDER_3_ID to
        BasicReportProcessedResultsTransformation.PrimitiveInfo(
          eventGroupKeys = PRIMITIVE_REPORTING_SET_3.primitive.eventGroupKeysList.toSet(),
          externalReportingSetId = PRIMITIVE_REPORTING_SET_3_ID,
        ),
    )

  private val threeComponentCompositeReportingSetIdBySetExpression =
    mapOf(
      buildUnionSetExpression(listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_2_ID)) to
        COMPOSITE_REPORTING_SET_1_2_ID,
      buildUnionSetExpression(listOf(PRIMITIVE_REPORTING_SET_1_ID, PRIMITIVE_REPORTING_SET_3_ID)) to
        COMPOSITE_REPORTING_SET_1_3_ID,
      buildUnionSetExpression(listOf(PRIMITIVE_REPORTING_SET_2_ID, PRIMITIVE_REPORTING_SET_3_ID)) to
        COMPOSITE_REPORTING_SET_2_3_ID,
      buildUnionSetExpression(
        listOf(
          PRIMITIVE_REPORTING_SET_1_ID,
          PRIMITIVE_REPORTING_SET_2_ID,
          PRIMITIVE_REPORTING_SET_3_ID,
        )
      ) to COMPOSITE_REPORTING_SET_1_2_3_ID,
    )

  /**
   * Builds a [ReportingSetResult] with one window whose processed values have [reach] as the
   * cumulative reach and, if set, [nonCumulativeReach] as the non-cumulative reach.
   */
  private fun buildReportingSetResult(
    externalReportingSetResultId: Long,
    externalReportingSetId: String,
    metricFrequency: MetricFrequencySpec,
    window: ReportingSetResult.ReportingWindow,
    reach: Long,
    nonCumulativeReach: Long? = null,
    grouping: ReportingSetResult.Dimension.Grouping =
      ReportingSetResult.Dimension.Grouping.getDefaultInstance(),
  ): ReportingSetResult = reportingSetResult {
    cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
    externalReportResultId = EXTERNAL_REPORT_RESULT_ID
    this.externalReportingSetResultId = externalReportingSetResultId
    dimension =
      ReportingSetResultKt.dimension {
        this.externalReportingSetId = externalReportingSetId
        externalImpressionQualificationFilterId =
          IMPRESSION_QUALIFICATION_FILTER_1.externalImpressionQualificationFilterId
        metricFrequencySpec = metricFrequency
        this.grouping = grouping
      }
    populationSize = 100
    reportingWindowResults +=
      ReportingSetResultKt.reportingWindowEntry {
        key = window
        value =
          ReportingSetResultKt.reportingWindowResult {
            processedReportResultValues =
              ReportingSetResultKt.ReportingWindowResultKt.reportResultValues {
                cumulativeResults = ResultGroupKt.MetricSetKt.basicMetricSet { this.reach = reach }
                if (nonCumulativeReach != null) {
                  nonCumulativeResults =
                    ResultGroupKt.MetricSetKt.basicMetricSet { this.reach = nonCumulativeReach }
                }
              }
          }
      }
  }

  private fun buildUnionSetExpression(
    externalReportingSetIds: List<String>
  ): ReportingSet.SetExpression {
    var setExpression =
      ReportingSetKt.setExpression {
        operation = ReportingSet.SetExpression.Operation.UNION
        lhs =
          ReportingSetKt.SetExpressionKt.operand {
            externalReportingSetId = externalReportingSetIds.first()
          }
      }

    for (externalReportingSetId in
      externalReportingSetIds.subList(1, externalReportingSetIds.size)) {
      setExpression =
        ReportingSetKt.setExpression {
          operation = ReportingSet.SetExpression.Operation.UNION
          lhs =
            ReportingSetKt.SetExpressionKt.operand {
              this.externalReportingSetId = externalReportingSetId
            }
          rhs = ReportingSetKt.SetExpressionKt.operand { expression = setExpression }
        }
    }

    return setExpression
  }

  companion object {
    private const val CMMS_MEASUREMENT_CONSUMER_ID = "mc1"
    private const val EXTERNAL_REPORT_RESULT_ID = 1234L
    private const val DATA_PROVIDER_1_ID = "dp1"
    private const val DATA_PROVIDER_2_ID = "dp2"
    private const val DATA_PROVIDER_3_ID = "dp3"

    private const val PRIMITIVE_REPORTING_SET_1_ID = "p1"
    private const val PRIMITIVE_REPORTING_SET_2_ID = "p2"
    private const val PRIMITIVE_REPORTING_SET_3_ID = "p3"
    private const val COMPOSITE_REPORTING_SET_1_2_ID = "c12"
    private const val COMPOSITE_REPORTING_SET_1_2_3_ID = "c123"
    private const val COMPOSITE_REPORTING_SET_1_3_ID = "c13"
    private const val COMPOSITE_REPORTING_SET_2_3_ID = "c23"
    private const val AGE_GROUP_PATH = "person.age_group"

    private val CUSTOM_IMPRESSION_QUALIFICATION_FILTER = reportingImpressionQualificationFilter {
      filterSpecs += impressionQualificationFilterSpec {
        mediaType = ImpressionQualificationFilterSpec.MediaType.VIDEO
      }
    }

    private val IMPRESSION_QUALIFICATION_FILTER_1 = reportingImpressionQualificationFilter {
      externalImpressionQualificationFilterId = "iqf-1"
      filterSpecs += impressionQualificationFilterSpec {
        mediaType = ImpressionQualificationFilterSpec.MediaType.DISPLAY
      }
    }

    private val REPORTING_INTERVAL = reportingInterval {
      reportStart = dateTime {
        year = 2025
        month = 1
        day = 1
      }
      effectiveReportStart = dateTime {
        year = 2025
        month = 1
        day = 1
        hours = 5
        timeZone = timeZone { id = "UTC" }
      }
      reportEnd = date {
        year = 2025
        month = 1
        day = 31
      }
    }

    private val PRIMITIVE_REPORTING_SET_1 = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = PRIMITIVE_REPORTING_SET_1_ID
      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = DATA_PROVIDER_1_ID
              cmmsEventGroupId = "eg1"
            }
        }
    }

    private val PRIMITIVE_REPORTING_SET_2 = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = PRIMITIVE_REPORTING_SET_2_ID
      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = DATA_PROVIDER_2_ID
              cmmsEventGroupId = "eg2"
            }
        }
    }

    private val PRIMITIVE_REPORTING_SET_3 = reportingSet {
      cmmsMeasurementConsumerId = CMMS_MEASUREMENT_CONSUMER_ID
      externalReportingSetId = PRIMITIVE_REPORTING_SET_3_ID
      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = DATA_PROVIDER_3_ID
              cmmsEventGroupId = "eg3"
            }
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = DATA_PROVIDER_3_ID
              cmmsEventGroupId = "eg4"
            }
        }
    }
  }
}
