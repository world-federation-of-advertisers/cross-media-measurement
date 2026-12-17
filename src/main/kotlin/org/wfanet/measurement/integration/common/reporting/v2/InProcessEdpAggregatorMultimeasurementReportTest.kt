// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.integration.common.reporting.v2

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.Truth.assertWithMessage
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.common.testing.ProviderRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerDatabaseAdmin
import org.wfanet.measurement.integration.common.AccessServicesFactory
import org.wfanet.measurement.integration.common.InProcessDuchy
import org.wfanet.measurement.internal.reporting.v2.BasicReport as InternalBasicReport
import org.wfanet.measurement.kingdom.deploy.common.service.DataServices
import org.wfanet.measurement.reporting.deploy.v2.common.service.Services
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub

/**
 * Tests a [BasicReport] computed by TrusTEE v2 multimeasurements end to end: the Reporting API
 * accepts it on the multimeasurement path, `BasicReportsMeasurementsJob` creates its CMMS
 * multimeasurements, the EDP Aggregator and the TrusTEE v2 Duchy compute them, and
 * `BasicReportsMultimeasurementResultsJob` writes their results for the report post-processor.
 */
abstract class InProcessEdpAggregatorMultimeasurementReportTest(
  kingdomDataServicesRule: ProviderRule<DataServices>,
  duchyDependenciesRule:
    ProviderRule<(String, ComputationLogEntriesCoroutineStub) -> InProcessDuchy.DuchyDependencies>,
  secureComputationDatabaseAdmin: SpannerDatabaseAdmin,
  accessServicesFactory: AccessServicesFactory,
  reportingDataServicesProviderRule: ProviderRule<Services>,
) :
  InProcessEdpAggregatorLifeOfAReportTest(
    kingdomDataServicesRule,
    duchyDependenciesRule,
    secureComputationDatabaseAdmin,
    accessServicesFactory,
    reportingDataServicesProviderRule,
    hmssEnabled = false,
    trusTeeEnabled = true,
    multiEdpDisplayNames = setOf("edp1", "edp2"),
    multimeasurementEnabled = true,
  ) {

  @Test
  fun `multimeasurement basic report has the expected result`(): Unit = runBlocking {
    val eventGroups = getMultiEdpEventGroups()
    check(eventGroups.size > 1)
    val createBasicReportRequest =
      buildCreateBasicReportRequest(
          eventGroups,
          "multimeasurement-campaign",
          "multimeasurement-basicreport",
          includeIqfFilter = false,
          stackedIncrementalReach = true,
        )
        .copy {
          basicReport =
            basicReport.copy {
              resultGroupSpecs[0] =
                resultGroupSpecs[0].copy {
                  resultGroupMetricSpec =
                    resultGroupMetricSpec.copy {
                      component =
                        component.copy {
                          cumulativeUnique =
                            ResultGroupMetricSpecKt.uniqueMetricSetSpec { reach = true }
                        }
                    }
                }
            }
        }
    val createdBasicReport =
      reportingBasicReportsClient
        .withCallCredentials(credentials)
        .createBasicReport(createBasicReportRequest)

    executeBasicReportsMeasurementsJob()

    val measurements = listMeasurements()
    assertWithMessage("Measurements of the BasicReport").that(measurements).isNotEmpty()
    for (measurement in measurements) {
      assertWithMessage("Protocols of ${measurement.name}")
        .that(measurement.protocolConfig.protocolsList.map { it.protocolCase })
        .containsExactly(ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE_V2)
    }
    assertThat(executeBasicReportsMultimeasurementResultsJob(createdBasicReport.name))
      .isEqualTo(InternalBasicReport.State.UNPROCESSED_RESULTS_READY)

    executeReportProcessorJob(enableValidation = true, enableCorrection = true)

    val completedBasicReport =
      reportingBasicReportsClient
        .withCallCredentials(credentials)
        .getBasicReport(getBasicReportRequest { name = createdBasicReport.name })
    assertThat(completedBasicReport.state).isEqualTo(BasicReport.State.SUCCEEDED)
    val metricSet = completedBasicReport.resultGroupsList.single().resultsList.single().metricSet
    assertThat(metricSet.reportingUnit.cumulative.reach).isEqualTo(EXPECTED_CROSS_PUBLISHER_REACH)
    assertThat(metricSet.reportingUnit.cumulative.impressions)
      .isEqualTo(EXPECTED_CROSS_PUBLISHER_IMPRESSIONS)
    assertThat(metricSet.componentsList.map { it.value.cumulative.reach })
      .containsExactly(EXPECTED_EDP_SPEC1_REACH, EXPECTED_EDP_SPEC2_REACH)
    assertThat(metricSet.reportingUnit.cumulative.kPlusReachList)
      .containsExactlyElementsIn(EXPECTED_CROSS_PUBLISHER_K_PLUS_REACH)
      .inOrder()
    assertThat(metricSet.componentsList.map { it.value.cumulative.kPlusReachList.toList() })
      .containsExactly(EXPECTED_EDP_SPEC1_K_PLUS_REACH, EXPECTED_SINGLE_EDP_SPEC2_K_PLUS_REACH)
    // With two components, the unique reach of each is the union minus the other's reach.
    val reachByComponent: Map<String, Long> =
      metricSet.componentsList.associate { it.key to it.value.cumulative.reach }
    for (component in metricSet.componentsList) {
      val otherReach: Long = reachByComponent.filterKeys { it != component.key }.values.single()
      assertWithMessage("Unique reach of ${component.key}")
        .that(component.value.cumulativeUnique.reach)
        .isEqualTo(EXPECTED_CROSS_PUBLISHER_REACH - otherReach)
    }
    // Stacked incremental reach adds the components in order: the first's reach, then the rest
    // of the union.
    val stacked: List<Long> = metricSet.reportingUnit.stackedIncrementalReachList
    assertThat(stacked).hasSize(2)
    assertThat(stacked.first()).isIn(reachByComponent.values)
    assertThat(stacked.sum()).isEqualTo(EXPECTED_CROSS_PUBLISHER_REACH)
  }

  @Test
  fun `multimeasurement basic report has a result per impression qualification filter`(): Unit =
    runBlocking {
      val eventGroups = getMultiEdpEventGroups()
      check(eventGroups.size > 1)
      // The custom passthrough filter (DISPLAY and VIDEO) plus the configured AMI filter (DISPLAY,
      // VIDEO and OTHER). A report may have at most one custom filter.
      val createBasicReportRequest =
        buildCreateBasicReportRequest(
            eventGroups,
            "multimeasurement-iqf-campaign",
            "multimeasurement-iqf-basicreport",
            includeIqfFilter = false,
            // TODO(world-federation-of-advertisers/cross-media-measurement#4532): Request stacked
            // incremental reach once multimeasurements compute it.
            stackedIncrementalReach = false,
          )
          .copy {
            basicReport =
              basicReport.copy {
                impressionQualificationFilters += reportingImpressionQualificationFilter {
                  impressionQualificationFilter = AMI_IMPRESSION_QUALIFICATION_FILTER
                }
              }
          }
      val measurementCountBefore: Int = listMeasurements().size
      val createdBasicReport =
        reportingBasicReportsClient
          .withCallCredentials(credentials)
          .createBasicReport(createBasicReportRequest)

      executeBasicReportsMeasurementsJob()

      val measurements = listMeasurements()
      assertWithMessage("Multimeasurements created, one per impression qualification filter")
        .that(measurements.size - measurementCountBefore)
        .isEqualTo(2)
      for (measurement in measurements) {
        assertWithMessage("Protocols of ${measurement.name}")
          .that(measurement.protocolConfig.protocolsList.map { it.protocolCase })
          .containsExactly(ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE_V2)
      }
      assertThat(executeBasicReportsMultimeasurementResultsJob(createdBasicReport.name))
        .isEqualTo(InternalBasicReport.State.UNPROCESSED_RESULTS_READY)

      executeReportProcessorJob(enableValidation = true, enableCorrection = true)

      val completedBasicReport =
        reportingBasicReportsClient
          .withCallCredentials(credentials)
          .getBasicReport(getBasicReportRequest { name = createdBasicReport.name })
      assertThat(completedBasicReport.state).isEqualTo(BasicReport.State.SUCCEEDED)
      val (customResults, namedResults) =
        completedBasicReport.resultGroupsList.single().resultsList.partition {
          it.metadata.filter.hasCustom()
        }
      val passthrough = customResults.single().metricSet.reportingUnit
      val ami = namedResults.single()
      assertThat(ami.metadata.filter.impressionQualificationFilter)
        .isEqualTo(AMI_IMPRESSION_QUALIFICATION_FILTER)
      assertThat(passthrough.cumulative.reach).isEqualTo(EXPECTED_CROSS_PUBLISHER_REACH)
      assertThat(passthrough.cumulative.impressions).isEqualTo(EXPECTED_CROSS_PUBLISHER_IMPRESSIONS)
      // AMI admits every media type the passthrough filter does, and OTHER.
      assertThat(ami.metricSet.reportingUnit.cumulative.reach)
        .isAtLeast(passthrough.cumulative.reach)
      assertThat(ami.metricSet.reportingUnit.cumulative.impressions)
        .isAtLeast(passthrough.cumulative.impressions)
    }

  companion object {
    private const val AMI_IMPRESSION_QUALIFICATION_FILTER = "impressionQualificationFilters/ami"
  }
}
