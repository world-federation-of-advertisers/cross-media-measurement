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

import com.google.protobuf.Timestamp
import com.google.type.Date
import com.google.type.DateTime
import com.google.type.copy
import java.time.DayOfWeek
import java.time.LocalDate
import java.time.temporal.TemporalAdjusters
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.common.toTimestamp
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.EventFilter
import org.wfanet.measurement.internal.reporting.v2.MetricFrequencySpec
import org.wfanet.measurement.internal.reporting.v2.ReportResult
import org.wfanet.measurement.internal.reporting.v2.ReportingImpressionQualificationFilter
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResult
import org.wfanet.measurement.internal.reporting.v2.ReportingUnit
import org.wfanet.measurement.internal.reporting.v2.ResultGroup
import org.wfanet.measurement.internal.reporting.v2.ResultGroupKt
import org.wfanet.measurement.internal.reporting.v2.ResultGroupMetricSpec
import org.wfanet.measurement.internal.reporting.v2.ResultGroupSpec
import org.wfanet.measurement.internal.reporting.v2.eventTemplateField
import org.wfanet.measurement.internal.reporting.v2.resultGroup
import org.wfanet.measurement.reporting.service.internal.Normalization

/** The type of the resources that a [ReportingUnit]'s components reference. */
private enum class ReportingUnitComponentType {
  DATA_PROVIDER,
  REPORTING_SET,
}

object BasicReportProcessedResultsTransformation {
  /**
   * Builds a list of [ResultGroup]s for the [BasicReport] given the [ReportResult]
   *
   * @param basicReport [BasicReport] to create [ResultGroup]s for
   * @param reportingSetResults [ReportingSetResult]s for a [ReportResult]
   * @param primitiveInfoByDataProviderId Map that contains [PrimitiveInfo] for each DataProviderId
   *   represented by the CampaignGroup [ReportingSet]
   * @param compositeReportingSetIdBySetExpression Map that contains ExternalReportingSetIDs for
   *   each [ReportingSet.SetExpression] represented by the CampaignGroup [ReportingSet]
   * @param groupings every [ReportingSetResult.Dimension.Grouping] the event template supports,
   *   used to report the suppressed rows of multimeasurement results
   * @param multimeasurement whether [reportingSetResults] are the results of multimeasurements. A
   *   row of multimeasurement results has no [ReportingSetResult] when its cells were suppressed,
   *   so it is reported with zero values, and the windows of a row are combined whether or not
   *   they have a week start. The results of a `Report` have a row for each window.
   */
  fun buildResultGroups(
    basicReport: BasicReport,
    reportingSetResults: Iterable<ReportingSetResult>,
    primitiveInfoByDataProviderId: Map<String, PrimitiveInfo>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    groupings: Collection<ReportingSetResult.Dimension.Grouping> = emptyList(),
    multimeasurement: Boolean = false,
  ): List<ResultGroup> {
    val reportingWindowResultValuesByResultGroupSpecKey:
      Map<ResultGroupSpecKey, Map<ReportingWindowResultKey, ReportingWindowResultValues>> =
      buildReportingWindowResultValuesByResultGroupSpecKey(reportingSetResults, multimeasurement)

    // If there is no custom ReportingImpressionQualificationFilter, this will be unused so the
    // value
    // doesn't matter.
    var customReportingImpressionQualificationFilter: ReportingImpressionQualificationFilter =
      ReportingImpressionQualificationFilter.getDefaultInstance()

    val reportingImpressionQualificationFilterByExternalId:
      Map<String, ReportingImpressionQualificationFilter> =
      buildMap {
        val impressionQualificationFilters =
          basicReport.details.effectiveImpressionQualificationFiltersList

        for (impressionQualificationFilter in impressionQualificationFilters) {
          if (impressionQualificationFilter.externalImpressionQualificationFilterId.isEmpty()) {
            customReportingImpressionQualificationFilter = impressionQualificationFilter
          } else {
            put(
              impressionQualificationFilter.externalImpressionQualificationFilterId,
              impressionQualificationFilter,
            )
          }
        }
      }

    val reportStartTimestamp: Timestamp =
      basicReport.details.reportingInterval.effectiveReportStart.toTimestamp()

    // The external IDs of the effective ReportingImpressionQualificationFilters, null for custom.
    val impressionQualificationFilterIds: List<String?> =
      basicReport.details.effectiveImpressionQualificationFiltersList.map {
        it.externalImpressionQualificationFilterId.ifEmpty { null }
      }

    return buildList {
      for (resultGroupSpec in basicReport.details.resultGroupSpecsList) {
        val reportingUnitComponentType =
          when (resultGroupSpec.reportingUnit.componentsCase) {
            ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS ->
              ReportingUnitComponentType.DATA_PROVIDER
            ReportingUnit.ComponentsCase.REPORTING_SET_KEYS ->
              ReportingUnitComponentType.REPORTING_SET
            ReportingUnit.ComponentsCase.COMPONENTS_NOT_SET ->
              throw IllegalArgumentException("ReportingUnit components not set")
          }

        val reportingUnitDataProviderIds =
          resultGroupSpec.reportingUnit.dataProviderKeys.dataProviderKeysList.map {
            it.cmmsDataProviderId
          }
        val reportingUnitReportingSetIds =
          resultGroupSpec.reportingUnit.reportingSetKeys.reportingSetKeysList.map {
            it.externalReportingSetId
          }

        // ReportingUnitSummary will be the same for every Result in the ResultGroup.
        val reportingUnitSummary: ResultGroup.MetricMetadata.ReportingUnitSummary =
          when (reportingUnitComponentType) {
            ReportingUnitComponentType.DATA_PROVIDER ->
              buildReportingUnitSummary(
                basicReport,
                reportingUnitDataProviderIds,
                primitiveInfoByDataProviderId,
              )
            ReportingUnitComponentType.REPORTING_SET ->
              buildReportingUnitSummaryForReportingSetComponents(reportingUnitReportingSetIds)
          }

        // The reporting-unit union / incremental / unique composites are keyed by component
        // ExternalReportingSetID: the per-DataProvider primitive ID for DataProvider components,
        // the ReportingSet ID for ReportingSet components. Blank when unused.
        val reportingUnitReportingSetId: String =
          when (reportingUnitComponentType) {
            ReportingUnitComponentType.DATA_PROVIDER ->
              getReportingUnitReportingSetId(
                reportingUnitDataProviderIds,
                primitiveInfoByDataProviderId,
                compositeReportingSetIdBySetExpression,
                resultGroupSpec,
              )
            ReportingUnitComponentType.REPORTING_SET ->
              getReportingUnitReportingSetIdForReportingSetComponents(
                reportingUnitReportingSetIds,
                compositeReportingSetIdBySetExpression,
                resultGroupSpec,
              )
          }

        // ExternalReportingSetIDs for StackedIncrementalReach.
        val incrementalReportingSetIds: List<String> =
          when (reportingUnitComponentType) {
            ReportingUnitComponentType.DATA_PROVIDER ->
              buildIncrementalReportingSetIdList(
                reportingUnitDataProviderIds,
                primitiveInfoByDataProviderId,
                compositeReportingSetIdBySetExpression,
                resultGroupSpec,
              )
            ReportingUnitComponentType.REPORTING_SET ->
              buildIncrementalReportingSetIdListForReportingSetComponents(
                reportingUnitReportingSetIds,
                compositeReportingSetIdBySetExpression,
                resultGroupSpec,
              )
          }

        val componentReportingSetIdsByComponentId: Map<String, ComponentReportingSetIds> =
          when (reportingUnitComponentType) {
            ReportingUnitComponentType.DATA_PROVIDER ->
              buildComponentReportingSetIdsByDataProviderIdMap(
                reportingUnitDataProviderIds,
                primitiveInfoByDataProviderId,
                compositeReportingSetIdBySetExpression,
                resultGroupSpec,
              )
            ReportingUnitComponentType.REPORTING_SET ->
              buildComponentReportingSetIdsByReportingSetIdMap(
                reportingUnitReportingSetIds,
                compositeReportingSetIdBySetExpression,
                resultGroupSpec,
              )
          }

        val resultGroup = resultGroup {
          title = resultGroupSpec.title
          results +=
            buildResults(
              reportStart = basicReport.details.reportingInterval.effectiveReportStart,
              reportEndDate = basicReport.details.reportingInterval.reportEnd,
              impressionQualificationFilterIds = impressionQualificationFilterIds,
              resultGroupSpec = resultGroupSpec,
              reportStartTimestamp = reportStartTimestamp,
              reportingUnitSummary = reportingUnitSummary,
              reportingWindowResultValuesByResultGroupSpecKey =
                reportingWindowResultValuesByResultGroupSpecKey,
              reportingImpressionQualificationFilterByExternalId =
                reportingImpressionQualificationFilterByExternalId,
              customReportingImpressionQualificationFilter =
                customReportingImpressionQualificationFilter,
              reportingUnitComponentType = reportingUnitComponentType,
              reportingUnitDataProviderIds = reportingUnitDataProviderIds,
              reportingUnitReportingSetIds = reportingUnitReportingSetIds,
              componentReportingSetIdsByComponentId = componentReportingSetIdsByComponentId,
              incrementalReportingSetIds = incrementalReportingSetIds,
              reportingUnitReportingSetId = reportingUnitReportingSetId,
              supportedGroupings = if (multimeasurement) groupings else emptyList(),
            )
        }

        add(resultGroup)
      }
    }
  }

  // Intentionally writes the deprecated event_group_summaries alongside
  // external_reporting_set_id during the EventGroup-to-ReportingSet migration.
  private fun buildReportingUnitSummary(
    basicReport: BasicReport,
    reportingUnitDataProviderIds: List<String>,
    primitiveInfoByDataProviderId: Map<String, PrimitiveInfo>,
  ): ResultGroup.MetricMetadata.ReportingUnitSummary {
    return ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
      for (dataProviderId in reportingUnitDataProviderIds) {
        reportingUnitComponentSummary +=
          ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
            cmmsDataProviderId = dataProviderId
            val primitiveInfo = primitiveInfoByDataProviderId.getValue(dataProviderId)
            externalReportingSetId = primitiveInfo.externalReportingSetId
            // TODO(world-federation-of-advertisers/cross-media-measurement#3919):
            // Stop setting the deprecated event_group_summaries field once
            // consumers have migrated to reporting_set.
            for (eventGroupKey in primitiveInfo.eventGroupKeys) {
              eventGroupSummaries +=
                ResultGroupKt.MetricMetadataKt.ReportingUnitComponentSummaryKt.eventGroupSummary {
                  cmmsMeasurementConsumerId = basicReport.cmmsMeasurementConsumerId
                  cmmsEventGroupId = eventGroupKey.cmmsEventGroupId
                }
            }
          }
      }
    }
  }

  /**
   * Builds a [ResultGroup.MetricMetadata.ReportingUnitSummary] for a ReportingUnit whose components
   * are ReportingSets.
   *
   * Only [ReportingUnitComponentSummary.external_reporting_set_id] is set; the DataProvider fields
   * are left empty and no EventGroup summaries are emitted.
   */
  private fun buildReportingUnitSummaryForReportingSetComponents(
    reportingUnitReportingSetIds: List<String>
  ): ResultGroup.MetricMetadata.ReportingUnitSummary {
    return ResultGroupKt.MetricMetadataKt.reportingUnitSummary {
      for (reportingSetId in reportingUnitReportingSetIds) {
        reportingUnitComponentSummary +=
          ResultGroupKt.MetricMetadataKt.reportingUnitComponentSummary {
            externalReportingSetId = reportingSetId
          }
      }
    }
  }

  private fun getReportingUnitReportingSetId(
    reportingUnitDataProviderIds: List<String>,
    primitiveInfoByDataProviderId: Map<String, PrimitiveInfo>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    resultGroupSpec: ResultGroupSpec,
  ): String {
    return if (reportingUnitDataProviderIds.size == 1) {
      primitiveInfoByDataProviderId
        .getValue(reportingUnitDataProviderIds.first())
        .externalReportingSetId
    } else if (
      resultGroupSpec.resultGroupMetricSpec.hasReportingUnit() &&
        (resultGroupSpec.resultGroupMetricSpec.reportingUnit.hasNonCumulative() ||
          resultGroupSpec.resultGroupMetricSpec.reportingUnit.hasCumulative())
    ) {
      compositeReportingSetIdBySetExpression.getValue(
        buildUnionSetExpression(
          reportingUnitDataProviderIds.map {
            primitiveInfoByDataProviderId.getValue(it).externalReportingSetId
          }
        )
      )
    } else {
      ""
    }
  }

  private fun buildIncrementalReportingSetIdList(
    reportingUnitDataProviderIds: List<String>,
    primitiveInfoByDataProviderId: Map<String, PrimitiveInfo>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    resultGroupSpec: ResultGroupSpec,
  ): List<String> {
    return buildList {
      if (
        resultGroupSpec.resultGroupMetricSpec.hasReportingUnit() &&
          resultGroupSpec.resultGroupMetricSpec.reportingUnit.stackedIncrementalReach
      ) {
        val firstReportingSetId =
          primitiveInfoByDataProviderId
            .getValue(reportingUnitDataProviderIds.first())
            .externalReportingSetId

        add(firstReportingSetId)

        val primitiveReportingSetIds = mutableListOf<String>()
        primitiveReportingSetIds.add(firstReportingSetId)
        for (dataProviderId in
          reportingUnitDataProviderIds.subList(1, reportingUnitDataProviderIds.size)) {
          primitiveReportingSetIds.add(
            primitiveInfoByDataProviderId.getValue(dataProviderId).externalReportingSetId
          )
          val setExpression = buildUnionSetExpression(primitiveReportingSetIds)
          add(compositeReportingSetIdBySetExpression.getValue(setExpression))
        }
      }
    }
  }

  private fun buildComponentReportingSetIdsByDataProviderIdMap(
    reportingUnitDataProviderIds: List<String>,
    primitiveInfoByDataProviderId: Map<String, PrimitiveInfo>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    resultGroupSpec: ResultGroupSpec,
  ): Map<String, ComponentReportingSetIds> {
    return buildMap {
      val hasUniqueMetricSet =
        resultGroupSpec.resultGroupMetricSpec.hasComponent() &&
          (resultGroupSpec.resultGroupMetricSpec.component.hasNonCumulativeUnique() ||
            resultGroupSpec.resultGroupMetricSpec.component.hasCumulativeUnique())

      val allComponentsReportingSetId =
        if (reportingUnitDataProviderIds.size == 1) {
          null
        } else if (hasUniqueMetricSet) {
          compositeReportingSetIdBySetExpression.getValue(
            buildUnionSetExpression(
              reportingUnitDataProviderIds.map {
                primitiveInfoByDataProviderId.getValue(it).externalReportingSetId
              }
            )
          )
        } else {
          null
        }

      for (dataProviderId in reportingUnitDataProviderIds) {
        val primitiveReportingSet = primitiveInfoByDataProviderId.getValue(dataProviderId)
        val componentReportingSetId = primitiveReportingSet.externalReportingSetId
        val allComponentsWithoutCurrentComponentReportingSetId =
          if (reportingUnitDataProviderIds.size == 2) {
            primitiveInfoByDataProviderId
              .getValue(reportingUnitDataProviderIds.first { it != dataProviderId })
              .externalReportingSetId
            // If there is no UniqueMetricSet requested, the externalReportingSetId may not
            // exist
          } else if (reportingUnitDataProviderIds.size == 1) {
            null
          } else if (hasUniqueMetricSet) {
            compositeReportingSetIdBySetExpression.getValue(
              buildUnionSetExpression(
                reportingUnitDataProviderIds
                  .filter { it != dataProviderId }
                  .map { primitiveInfoByDataProviderId.getValue(it).externalReportingSetId }
              )
            )
          } else {
            null
          }
        put(
          dataProviderId,
          ComponentReportingSetIds(
            componentReportingSetId = componentReportingSetId,
            reportingUnitReportingSetId = allComponentsReportingSetId,
            reportingUnitWithoutComponentReportingSetId =
              allComponentsWithoutCurrentComponentReportingSetId,
          ),
        )
      }
    }
  }

  /**
   * ReportingSet-component analog of [getReportingUnitReportingSetId]. The components are
   * themselves ReportingSets, so each component's ExternalReportingSetID is used directly (no
   * per-DataProvider primitive indirection).
   */
  private fun getReportingUnitReportingSetIdForReportingSetComponents(
    reportingUnitReportingSetIds: List<String>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    resultGroupSpec: ResultGroupSpec,
  ): String {
    return if (reportingUnitReportingSetIds.size == 1) {
      reportingUnitReportingSetIds.first()
    } else if (
      resultGroupSpec.resultGroupMetricSpec.hasReportingUnit() &&
        (resultGroupSpec.resultGroupMetricSpec.reportingUnit.hasNonCumulative() ||
          resultGroupSpec.resultGroupMetricSpec.reportingUnit.hasCumulative())
    ) {
      compositeReportingSetIdBySetExpression.getValue(
        buildUnionSetExpression(reportingUnitReportingSetIds)
      )
    } else {
      ""
    }
  }

  /** ReportingSet-component analog of [buildIncrementalReportingSetIdList]. */
  private fun buildIncrementalReportingSetIdListForReportingSetComponents(
    reportingUnitReportingSetIds: List<String>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    resultGroupSpec: ResultGroupSpec,
  ): List<String> {
    return buildList {
      if (
        resultGroupSpec.resultGroupMetricSpec.hasReportingUnit() &&
          resultGroupSpec.resultGroupMetricSpec.reportingUnit.stackedIncrementalReach
      ) {
        add(reportingUnitReportingSetIds.first())

        val prefixReportingSetIds = mutableListOf(reportingUnitReportingSetIds.first())
        for (reportingSetId in
          reportingUnitReportingSetIds.subList(1, reportingUnitReportingSetIds.size)) {
          prefixReportingSetIds.add(reportingSetId)
          add(
            compositeReportingSetIdBySetExpression.getValue(
              buildUnionSetExpression(prefixReportingSetIds)
            )
          )
        }
      }
    }
  }

  /**
   * ReportingSet-component analog of [buildComponentReportingSetIdsByDataProviderIdMap], keyed by
   * ReportingSet ID.
   */
  private fun buildComponentReportingSetIdsByReportingSetIdMap(
    reportingUnitReportingSetIds: List<String>,
    compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String>,
    resultGroupSpec: ResultGroupSpec,
  ): Map<String, ComponentReportingSetIds> {
    return buildMap {
      val hasUniqueMetricSet =
        resultGroupSpec.resultGroupMetricSpec.hasComponent() &&
          (resultGroupSpec.resultGroupMetricSpec.component.hasNonCumulativeUnique() ||
            resultGroupSpec.resultGroupMetricSpec.component.hasCumulativeUnique())

      val allComponentsReportingSetId =
        if (reportingUnitReportingSetIds.size == 1) {
          null
        } else if (hasUniqueMetricSet) {
          compositeReportingSetIdBySetExpression.getValue(
            buildUnionSetExpression(reportingUnitReportingSetIds)
          )
        } else {
          null
        }

      for (reportingSetId in reportingUnitReportingSetIds) {
        val allComponentsWithoutCurrentComponentReportingSetId =
          if (reportingUnitReportingSetIds.size == 2) {
            reportingUnitReportingSetIds.first { it != reportingSetId }
          } else if (reportingUnitReportingSetIds.size == 1) {
            null
          } else if (hasUniqueMetricSet) {
            compositeReportingSetIdBySetExpression.getValue(
              buildUnionSetExpression(reportingUnitReportingSetIds.filter { it != reportingSetId })
            )
          } else {
            null
          }
        put(
          reportingSetId,
          ComponentReportingSetIds(
            componentReportingSetId = reportingSetId,
            reportingUnitReportingSetId = allComponentsReportingSetId,
            reportingUnitWithoutComponentReportingSetId =
              allComponentsWithoutCurrentComponentReportingSetId,
          ),
        )
      }
    }
  }

  /**
   * Builds a List of [ResultGroup.Result]s for a [ResultGroup]
   *
   * @param reportStart [DateTime] for the start of the report
   * @param resultGroupSpec [ResultGroupSpec] for the [ResultGroup]
   * @param reportStartTimestamp [Timestamp] for the start of the report
   * @param reportingUnitSummary [ResultGroup.MetricMetadata.ReportingUnitSummary]
   * @param reportingWindowResultValuesByResultGroupSpecKey
   * @param reportingImpressionQualificationFilterByExternalId
   * @param customReportingImpressionQualificationFilter
   * @param reportingUnitDataProviderIds
   * @param reportingUnitReportingSetIds
   * @param componentReportingSetIdsByComponentId
   * @param incrementalReportingSetIds List of Strings representing ExternalReportingSetIDs starting
   *   with the ID of the Primitive ReportingSet for the first component of the ReportingUnit, then
   *   the ID of the Composite ReportingSet for the first two components of the ReportingUnit, etc.,
   *   until the ID of the Composite ReportingSet for the entire ReportingUnit. Is empty if it isn't
   *   used.
   * @param reportingUnitReportingSetId String representing ExternalReportingSetID for the
   *   ReportingUnit. Is empty if it isn't used.
   * @param supportedGroupings every [ReportingSetResult.Dimension.Grouping] the event template
   *   supports
   * @param reportEndDate [Date] for the end of the report
   * @param impressionQualificationFilterIds external IDs of the effective
   *   ReportingImpressionQualificationFilters, null for the custom one
   */
  private fun buildResults(
    reportStart: DateTime,
    reportEndDate: Date,
    impressionQualificationFilterIds: List<String?>,
    resultGroupSpec: ResultGroupSpec,
    reportStartTimestamp: Timestamp,
    reportingUnitSummary: ResultGroup.MetricMetadata.ReportingUnitSummary,
    reportingWindowResultValuesByResultGroupSpecKey:
      Map<ResultGroupSpecKey, Map<ReportingWindowResultKey, ReportingWindowResultValues>>,
    reportingImpressionQualificationFilterByExternalId:
      Map<String, ReportingImpressionQualificationFilter>,
    customReportingImpressionQualificationFilter: ReportingImpressionQualificationFilter,
    reportingUnitComponentType: ReportingUnitComponentType,
    reportingUnitDataProviderIds: List<String>,
    reportingUnitReportingSetIds: List<String>,
    componentReportingSetIdsByComponentId: Map<String, ComponentReportingSetIds>,
    incrementalReportingSetIds: List<String>,
    reportingUnitReportingSetId: String,
    supportedGroupings: Collection<ReportingSetResult.Dimension.Grouping>,
  ): List<ResultGroup.Result> {
    val resultGroupSpecKey =
      ResultGroupSpecKey(
        metricFrequencySpec = resultGroupSpec.metricFrequency,
        groupingFields = resultGroupSpec.dimensionSpec.grouping.eventTemplateFieldsList.toSet(),
        eventFilters =
          Normalization.normalizeEventFilters(resultGroupSpec.dimensionSpec.filtersList).toSet(),
      )
    // A requested row with no result had every cell suppressed, so it is reported with zeros.
    val requestedReportingWindowResultValues:
      Map<ReportingWindowResultKey, ReportingWindowResultValues> =
      buildZeroReportingWindowResultValues(
        resultGroupSpec,
        resultGroupSpecKey,
        LocalDate.of(reportStart.year, reportStart.month, reportStart.day),
        reportEndDate.toLocalDate(),
        impressionQualificationFilterIds,
        supportedGroupings,
        buildSet {
          if (reportingUnitReportingSetId.isNotEmpty()) {
            add(reportingUnitReportingSetId)
          }
          addAll(incrementalReportingSetIds)
          for (componentIds in componentReportingSetIdsByComponentId.values) {
            add(componentIds.componentReportingSetId)
            componentIds.reportingUnitReportingSetId?.let { add(it) }
            componentIds.reportingUnitWithoutComponentReportingSetId?.let { add(it) }
          }
        },
      )
    val reportedReportingWindowResultValues:
      Map<ReportingWindowResultKey, ReportingWindowResultValues> =
      reportingWindowResultValuesByResultGroupSpecKey.getOrDefault(resultGroupSpecKey, emptyMap())
    // A reported row replaces its zero-valued row. Rows match by grouping, window end and filter
    // only: a reported row has a week start when any ResultGroupSpec of the BasicReport asks for
    // weekly non-cumulative values, but a zero-valued row has one only when this one does.
    val reportedRows: Set<ReportingWindowResultKey> =
      reportedReportingWindowResultValues.keys.map { it.withoutWindowStart() }.toSet()
    val reportingWindowResultValuesMap: Map<ReportingWindowResultKey, ReportingWindowResultValues> =
      reportedReportingWindowResultValues +
        requestedReportingWindowResultValues.filterKeys { it.withoutWindowStart() !in reportedRows }

    return reportingWindowResultValuesMap.entries.map { reportingWindowResults ->
      ResultGroupKt.result {
        metadata =
          ResultGroupKt.metricMetadata {
            this.reportingUnitSummary = reportingUnitSummary

            val nonCumulativeWindowStartDate =
              reportingWindowResults.key.nonCumulativeWindowStartDate
            if (nonCumulativeWindowStartDate != null) {
              nonCumulativeMetricStartTime =
                reportStart
                  .copy {
                    day = nonCumulativeWindowStartDate.day
                    month = nonCumulativeWindowStartDate.month
                    year = nonCumulativeWindowStartDate.year
                  }
                  .toTimestamp()
            }

            cumulativeMetricStartTime = reportStartTimestamp

            metricEndTime =
              reportStart
                .copy {
                  day = reportingWindowResults.key.windowEndDate.day
                  month = reportingWindowResults.key.windowEndDate.month
                  year = reportingWindowResults.key.windowEndDate.year
                }
                .toTimestamp()

            metricFrequencySpec = resultGroupSpec.metricFrequency

            dimensionSpecSummary =
              ResultGroupKt.MetricMetadataKt.dimensionSpecSummary {
                groupings +=
                  reportingWindowResults.key.grouping.valueByPathMap.toSortedMap().map {
                    eventTemplateField {
                      path = it.key
                      value = it.value
                    }
                  }
                filters += resultGroupSpec.dimensionSpec.filtersList
              }

            filter =
              if (reportingWindowResults.key.externalImpressionQualificationFilterId != null) {
                reportingImpressionQualificationFilterByExternalId.getValue(
                  reportingWindowResults.key.externalImpressionQualificationFilterId!!
                )
              } else {
                customReportingImpressionQualificationFilter
              }
          }

        metricSet =
          ResultGroupKt.metricSet {
            if (resultGroupSpec.resultGroupMetricSpec.populationSize) {
              populationSize = reportingWindowResults.value.populationSize
            }

            if (resultGroupSpec.resultGroupMetricSpec.hasReportingUnit()) {
              // Only emit reporting_unit metrics when the required composite / union
              // ReportingSet has a result in this window. Two skip conditions:
              //   1. reportingUnitReportingSetId is empty: the campaign group has no
              //      composite matching this spec's reporting_unit -- the spec requested
              //      unit metrics that were never materialized on the write side.
              //   2. The current window's map doesn't contain the ID: under a weekly
              //      cadence with only `reporting_unit.cumulative` requested (no per-week
              //      non_cumulative), the union ReportingSetResult is a single whole-report bucket
              // keyed
              //      by `end=report_end` with no `non_cumulative_start`; per-EDP
              //      non-cumulative RSRs live in per-week buckets keyed by
              //      `(non_cumulative_start=Monday, end=Monday)`. Those get separate
              //      windows in this map and the reporting_unit key isn't in the per-EDP
              //      window.
              // Either way, skipping avoids a NoSuchElementException that would surface as
              // UNKNOWN from GetBasicReport (gRPC's default status for uncaught exceptions).
              if (
                reportingUnitReportingSetId.isNotEmpty() &&
                  reportingWindowResults.value.reportResultValuesByExternalReportingSetId
                    .containsKey(reportingUnitReportingSetId)
              ) {
                reportingUnit =
                  buildReportingUnitMetricSet(
                    resultGroupSpec.resultGroupMetricSpec.reportingUnit,
                    reportingUnitReportingSetId,
                    incrementalReportingSetIds,
                    reportingWindowResults.value.reportResultValuesByExternalReportingSetId,
                  )
              }
            }

            if (resultGroupSpec.resultGroupMetricSpec.hasComponent()) {
              when (reportingUnitComponentType) {
                ReportingUnitComponentType.DATA_PROVIDER -> {
                  // Keyed by DataProvider ID.
                  for (dataProviderId in reportingUnitDataProviderIds) {
                    // Same guard as above: skip components whose per-EDP data isn't in
                    // this window. See the reporting_unit guard for the mismatch shape.
                    val componentIds =
                      componentReportingSetIdsByComponentId.getValue(dataProviderId)
                    if (
                      !hasComponentResults(
                        resultGroupSpec.resultGroupMetricSpec.component,
                        componentIds,
                        reportingWindowResults.value.reportResultValuesByExternalReportingSetId,
                      )
                    ) {
                      continue
                    }
                    components +=
                      ResultGroupKt.MetricSetKt.dataProviderComponentMetricSetMapEntry {
                        key = dataProviderId
                        value =
                          buildComponentMetricSet(
                            resultGroupSpec.resultGroupMetricSpec.component,
                            componentIds,
                            reportingWindowResults.value.reportResultValuesByExternalReportingSetId,
                          )
                      }
                  }
                }
                ReportingUnitComponentType.REPORTING_SET -> {
                  // Keyed by external ReportingSet ID.
                  for (reportingSetId in reportingUnitReportingSetIds) {
                    val componentIds =
                      componentReportingSetIdsByComponentId.getValue(reportingSetId)
                    if (
                      !hasComponentResults(
                        resultGroupSpec.resultGroupMetricSpec.component,
                        componentIds,
                        reportingWindowResults.value.reportResultValuesByExternalReportingSetId,
                      )
                    ) {
                      continue
                    }
                    reportingSetComponents +=
                      ResultGroupKt.MetricSetKt.reportingSetComponentMetricSetMapEntry {
                        externalReportingSetId = reportingSetId
                        value =
                          buildComponentMetricSet(
                            resultGroupSpec.resultGroupMetricSpec.component,
                            componentIds,
                            reportingWindowResults.value.reportResultValuesByExternalReportingSetId,
                          )
                      }
                  }
                }
              }
            }
          }
      }
    }
  }

  /** Builds a Map for finding all results for each [ResultGroupSpec] in the [BasicReport] */
  private fun buildReportingWindowResultValuesByResultGroupSpecKey(
    reportingSetResults: Iterable<ReportingSetResult>,
    multimeasurement: Boolean,
  ): Map<ResultGroupSpecKey, Map<ReportingWindowResultKey, ReportingWindowResultValues>> {
    val reportingWindowResultValuesByResultGroupSpecKey =
      buildMap<
        ResultGroupSpecKey,
        MutableMap<ReportingWindowResultKey, ReportingWindowResultValues>,
      > {
        for (reportingSetResult in reportingSetResults) {
          for (reportingWindowEntry in reportingSetResult.reportingWindowResultsList) {
            val externalImpressionQualificationFilterId: String? =
              if (reportingSetResult.dimension.custom) {
                null
              } else {
                reportingSetResult.dimension.externalImpressionQualificationFilterId
              }

            // This isn't unique to a ResultGroupSpec because it doesn't include the ReportingUnit,
            // but it is unique enough to get the results for every ResultGroupSpec that matches
            // this.
            val resultGroupSpecKey =
              ResultGroupSpecKey(
                metricFrequencySpec = reportingSetResult.dimension.metricFrequencySpec,
                groupingFields = reportingSetResult.dimension.grouping.valueByPathMap.keys,
                eventFilters = reportingSetResult.dimension.eventFiltersList.toSet(),
              )

            val reportingWindowResultMap:
              MutableMap<ReportingWindowResultKey, ReportingWindowResultValues> =
              getOrPut(resultGroupSpecKey) { mutableMapOf() }

            val key =
              ReportingWindowResultKey(
                grouping = reportingSetResult.dimension.grouping,
                nonCumulativeWindowStartDate =
                  if (
                    reportingSetResult.dimension.metricFrequencySpec.selectorCase ==
                      MetricFrequencySpec.SelectorCase.WEEKLY &&
                      reportingWindowEntry.key.hasNonCumulativeStart()
                  ) {
                    reportingWindowEntry.key.nonCumulativeStart
                  } else {
                    null
                  },
                windowEndDate = reportingWindowEntry.key.end,
                externalImpressionQualificationFilterId = externalImpressionQualificationFilterId,
              )

            val value =
              ReportingWindowResultValues(
                populationSize = reportingSetResult.populationSize,
                reportResultValuesByExternalReportingSetId = mutableMapOf(),
              )

            val reportingWindowResultValues: ReportingWindowResultValues =
              reportingWindowResultMap.getOrPut(key) { value }

            reportingWindowResultValues.reportResultValuesByExternalReportingSetId[
                reportingSetResult.dimension.externalReportingSetId] =
              reportingWindowEntry.value.processedReportResultValues
          }
        }
      }
    if (!multimeasurement) {
      // A Report renders a whole-report cumulative window apart from the weekly windows.
      return reportingWindowResultValuesByResultGroupSpecKey
    }
    // A multimeasurement window of a ReportingSet without weekly non-cumulative values has no week
    // start, so it has its own key. It is the same row as the windows with the same end that have
    // a week start.
    return reportingWindowResultValuesByResultGroupSpecKey.mapValues { combineRows(it.value) }
  }

  /**
   * Combines the values of [reportingWindowResultValues] that are in the same row, which is the
   * same grouping, window end and filter. The combined row keeps the week start of its windows.
   */
  private fun combineRows(
    reportingWindowResultValues: Map<ReportingWindowResultKey, ReportingWindowResultValues>
  ): Map<ReportingWindowResultKey, ReportingWindowResultValues> {
    return reportingWindowResultValues.entries
      .groupBy { it.key.withoutWindowStart() }
      .entries
      .associate { (rowKey, rowEntries) ->
        val key: ReportingWindowResultKey =
          rowEntries.firstOrNull { it.key.nonCumulativeWindowStartDate != null }?.key ?: rowKey
        val values =
          ReportingWindowResultValues(
            populationSize = rowEntries.first().value.populationSize,
            reportResultValuesByExternalReportingSetId =
              rowEntries
                .flatMap { it.value.reportResultValuesByExternalReportingSetId.entries }
                .associate { it.key to it.value }
                .toMutableMap(),
          )
        key to values
      }
  }

  /**
   * Builds a [ResultGroup.MetricSet.ReportingUnitMetricSet] from a
   * [ResultGroupMetricSpec.ReportingUnitMetricSetSpec] and processed values
   *
   * @param reportingUnitMetricSetSpec [ResultGroupMetricSpec.ReportingUnitMetricSetSpec] specifies
   *   which fields to set.
   * @param reportingUnitReportingSetId String representing ExternalReportingSetID for the
   *   ReportingUnit. Is empty if it isn't used.
   * @param incrementalReportingSetIds List of Strings representing ExternalReportingSetIDs starting
   *   with the ID of the Primitive ReportingSet for the first component of the ReportingUnit, then
   *   the ID of the Composite ReportingSet for the first two components of the ReportingUnit, etc.,
   *   until the ID of the Composite ReportingSet for the entire ReportingUnit. Is empty if it isn't
   *   used.
   * @param reportResultValuesByExternalReportingSetId Map containing processed values.
   */
  private fun buildReportingUnitMetricSet(
    reportingUnitMetricSetSpec: ResultGroupMetricSpec.ReportingUnitMetricSetSpec,
    reportingUnitReportingSetId: String,
    incrementalReportingSetIds: List<String>,
    reportResultValuesByExternalReportingSetId:
      Map<String, ReportingSetResult.ReportingWindowResult.ReportResultValues>,
  ): ResultGroup.MetricSet.ReportingUnitMetricSet {
    return ResultGroupKt.MetricSetKt.reportingUnitMetricSet {
      val reportingUnitProcessedResultValues =
        reportResultValuesByExternalReportingSetId.getValue(reportingUnitReportingSetId)

      if (reportingUnitMetricSetSpec.hasNonCumulative()) {
        nonCumulative =
          buildBasicMetricSet(
            reportingUnitMetricSetSpec.nonCumulative,
            reportingUnitProcessedResultValues.nonCumulativeResults,
          )
      }

      if (reportingUnitMetricSetSpec.hasCumulative()) {
        cumulative =
          buildBasicMetricSet(
            reportingUnitMetricSetSpec.cumulative,
            reportingUnitProcessedResultValues.cumulativeResults,
          )
      }

      if (reportingUnitMetricSetSpec.stackedIncrementalReach) {
        // Subtracts the previous reach to get the difference in reach. A ReportingSet with no
        // result in this window had its cell suppressed, so each entry that depends on its reach
        // is 0.
        var prevReach: Long? = 0L
        for (reportingSetId in incrementalReportingSetIds) {
          val reach: Long? =
            reportResultValuesByExternalReportingSetId[reportingSetId]?.cumulativeResults?.reach
          stackedIncrementalReach +=
            if (reach != null && prevReach != null) reach - prevReach else 0L
          prevReach = reach
        }
      }
    }
  }

  private fun buildComponentMetricSet(
    componentMetricSetSpec: ResultGroupMetricSpec.ComponentMetricSetSpec,
    componentReportingSetIds: ComponentReportingSetIds,
    reportResultValuesByExternalReportingSetId:
      Map<String, ReportingSetResult.ReportingWindowResult.ReportResultValues>,
  ): ResultGroup.MetricSet.ComponentMetricSet {
    // Absent when only unique reach is requested, which needs no standalone reach.
    val componentProcessedResultValues:
      ReportingSetResult.ReportingWindowResult.ReportResultValues? =
      reportResultValuesByExternalReportingSetId[componentReportingSetIds.componentReportingSetId]

    return ResultGroupKt.MetricSetKt.componentMetricSet {
      if (componentMetricSetSpec.hasNonCumulative() && componentProcessedResultValues != null) {
        nonCumulative =
          buildBasicMetricSet(
            componentMetricSetSpec.nonCumulative,
            componentProcessedResultValues.nonCumulativeResults,
          )
      }

      if (componentMetricSetSpec.hasCumulative() && componentProcessedResultValues != null) {
        cumulative =
          buildBasicMetricSet(
            componentMetricSetSpec.cumulative,
            componentProcessedResultValues.cumulativeResults,
          )
      }

      if (
        componentMetricSetSpec.hasNonCumulativeUnique() &&
          componentReportingSetIds.reportingUnitReportingSetId != null &&
          componentReportingSetIds.reportingUnitWithoutComponentReportingSetId != null
      ) {
        nonCumulativeUnique =
          ResultGroupKt.MetricSetKt.uniqueMetricSet {
            reach =
              uniqueReach(
                reportResultValuesByExternalReportingSetId[
                  componentReportingSetIds.reportingUnitReportingSetId],
                reportResultValuesByExternalReportingSetId[
                  componentReportingSetIds.reportingUnitWithoutComponentReportingSetId],
              ) {
                it.nonCumulativeResults.reach
              }
          }
      }

      if (
        componentMetricSetSpec.hasCumulativeUnique() &&
          componentReportingSetIds.reportingUnitReportingSetId != null &&
          componentReportingSetIds.reportingUnitWithoutComponentReportingSetId != null
      ) {
        cumulativeUnique =
          ResultGroupKt.MetricSetKt.uniqueMetricSet {
            reach =
              uniqueReach(
                reportResultValuesByExternalReportingSetId[
                  componentReportingSetIds.reportingUnitReportingSetId],
                reportResultValuesByExternalReportingSetId[
                  componentReportingSetIds.reportingUnitWithoutComponentReportingSetId],
              ) {
                it.cumulativeResults.reach
              }
          }
      }
    }
  }

  /**
   * Returns whether a window has the results that a component's metrics need: the component's own
   * result or, when only unique reach is requested, the result of the ReportingUnit, whose unique
   * reach is computed from union results without a standalone reach for the component.
   */
  private fun hasComponentResults(
    componentMetricSetSpec: ResultGroupMetricSpec.ComponentMetricSetSpec,
    componentReportingSetIds: ComponentReportingSetIds,
    reportResultValuesByExternalReportingSetId:
      Map<String, ReportingSetResult.ReportingWindowResult.ReportResultValues>,
  ): Boolean {
    if (
      componentReportingSetIds.componentReportingSetId in reportResultValuesByExternalReportingSetId
    ) {
      return true
    }
    val onlyUnique: Boolean =
      !componentMetricSetSpec.hasNonCumulative() && !componentMetricSetSpec.hasCumulative()
    val reportingUnitReportingSetId: String? = componentReportingSetIds.reportingUnitReportingSetId
    return onlyUnique &&
      reportingUnitReportingSetId != null &&
      reportingUnitReportingSetId in reportResultValuesByExternalReportingSetId
  }

  /**
   * Builds a zero-valued result for each row that a breakdown requests. A row whose cells were all
   * suppressed has no [ReportingSetResult], so it keeps this result.
   *
   * The breakdown requests a row for each of [groupings] over its fields, in each window that
   * [resultGroupSpec] requests from [reportStart] to [reportEnd], and for each of
   * [impressionQualificationFilterIds]. Every metric of a row is 0, so the metrics that depend on
   * it are 0 as well.
   */
  private fun buildZeroReportingWindowResultValues(
    resultGroupSpec: ResultGroupSpec,
    resultGroupSpecKey: ResultGroupSpecKey,
    reportStart: LocalDate,
    reportEnd: LocalDate,
    impressionQualificationFilterIds: List<String?>,
    groupings: Collection<ReportingSetResult.Dimension.Grouping>,
    externalReportingSetIds: Set<String>,
  ): Map<ReportingWindowResultKey, ReportingWindowResultValues> {
    val windowEnds: List<LocalDate> =
      buildWindowEnds(resultGroupSpec.metricFrequency, reportStart, reportEnd)
    val metricSpec: ResultGroupMetricSpec = resultGroupSpec.resultGroupMetricSpec
    // Like the ReportingSetResults of the multimeasurement results, a window has a start date only
    // when its weekly non-cumulative values are requested.
    val hasNonCumulativeStart: Boolean =
      resultGroupSpec.metricFrequency.selectorCase == MetricFrequencySpec.SelectorCase.WEEKLY &&
        (metricSpec.reportingUnit.hasNonCumulative() ||
          metricSpec.component.hasNonCumulative() ||
          metricSpec.component.hasNonCumulativeUnique())
    val windowStarts: List<LocalDate> = listOf(reportStart) + windowEnds.dropLast(1)
    val breakdownGroupings: Set<ReportingSetResult.Dimension.Grouping> =
      groupings.filter { it.valueByPathMap.keys == resultGroupSpecKey.groupingFields }.toSet()
    val zero = ReportingSetResult.ReportingWindowResult.ReportResultValues.getDefaultInstance()
    return buildMap {
      for (grouping in breakdownGroupings) {
        for (impressionQualificationFilterId in impressionQualificationFilterIds) {
          for ((windowStart, windowEnd) in windowStarts.zip(windowEnds)) {
            put(
              ReportingWindowResultKey(
                grouping = grouping,
                nonCumulativeWindowStartDate =
                  if (hasNonCumulativeStart) windowStart.toProtoDate() else null,
                windowEndDate = windowEnd.toProtoDate(),
                externalImpressionQualificationFilterId = impressionQualificationFilterId,
              ),
              ReportingWindowResultValues(
                populationSize = 0L,
                reportResultValuesByExternalReportingSetId =
                  externalReportingSetIds.associateWith { zero }.toMutableMap(),
              ),
            )
          }
        }
      }
    }
  }

  /**
   * Returns the window ends of [metricFrequency] over
   * [reportStart, reportEnd), ascending, the last being [reportEnd].
   *
   * This follows `MultimeasurementCompiler`, which plans the windows of multimeasurement
   * BasicReports: weekly windows end on the given day of the week, with partial first and last
   * windows.
   */
  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf case fields cannot be null.
  private fun buildWindowEnds(
    metricFrequency: MetricFrequencySpec,
    reportStart: LocalDate,
    reportEnd: LocalDate,
  ): List<LocalDate> {
    return when (metricFrequency.selectorCase) {
      MetricFrequencySpec.SelectorCase.TOTAL -> listOf(reportEnd)
      MetricFrequencySpec.SelectorCase.WEEKLY -> {
        val dayOfWeek = DayOfWeek.valueOf(metricFrequency.weekly.name)
        buildList {
          var end: LocalDate = reportStart.with(TemporalAdjusters.nextOrSame(dayOfWeek))
          if (end == reportStart) {
            end = end.plusWeeks(1)
          }
          while (end < reportEnd) {
            add(end)
            end = end.plusWeeks(1)
          }
          add(reportEnd)
        }
      }
      MetricFrequencySpec.SelectorCase.SELECTOR_NOT_SET -> emptyList()
    }
  }

  private fun LocalDate.toProtoDate(): Date =
    Date.newBuilder().setYear(year).setMonth(monthValue).setDay(dayOfMonth).build()

  /**
   * Returns the reach unique to a component: the reach of the ReportingUnit less that of the
   * ReportingUnit without the component.
   *
   * Either is null when its ReportingSet has no result in the window, which means its cell was
   * suppressed. The unique reach then depends on a suppressed reach and is 0.
   */
  private fun uniqueReach(
    reportingUnitValues: ReportingSetResult.ReportingWindowResult.ReportResultValues?,
    reportingUnitWithoutComponentValues:
      ReportingSetResult.ReportingWindowResult.ReportResultValues?,
    reach: (ReportingSetResult.ReportingWindowResult.ReportResultValues) -> Long,
  ): Long {
    if (reportingUnitValues == null || reportingUnitWithoutComponentValues == null) {
      return 0L
    }
    return reach(reportingUnitValues) - reach(reportingUnitWithoutComponentValues)
  }

  /**
   * Builds a [ResultGroup.MetricSet.BasicMetricSet] from an existing one and a
   * [ResultGroupMetricSpec.BasicMetricSetSpec] detailing which fields to set.
   *
   * @param basicMetricSetSpec [ResultGroupMetricSpec.BasicMetricSetSpec] specifies which fields to
   *   set.
   * @param processedValues [ResultGroup.MetricSet.BasicMetricSet] contains all the processed
   *   values, which may have fields set that the basicMetricSetSpec doesn't ask for.
   */
  private fun buildBasicMetricSet(
    basicMetricSetSpec: ResultGroupMetricSpec.BasicMetricSetSpec,
    processedValues: ResultGroup.MetricSet.BasicMetricSet,
  ): ResultGroup.MetricSet.BasicMetricSet {
    return ResultGroupKt.MetricSetKt.basicMetricSet {
      if (basicMetricSetSpec.reach) {
        reach = processedValues.reach
      }
      if (basicMetricSetSpec.percentReach) {
        percentReach = processedValues.percentReach
      }
      if (basicMetricSetSpec.kPlusReach > 0) {
        kPlusReach += processedValues.kPlusReachList.take(basicMetricSetSpec.kPlusReach)
      }
      if (basicMetricSetSpec.percentKPlusReach) {
        percentKPlusReach +=
          processedValues.percentKPlusReachList.take(basicMetricSetSpec.kPlusReach)
      }
      if (basicMetricSetSpec.averageFrequency) {
        averageFrequency = processedValues.averageFrequency
      }
      if (basicMetricSetSpec.impressions) {
        impressions = processedValues.impressions
      }
      if (basicMetricSetSpec.grps) {
        grps = processedValues.grps
      }
    }
  }

  /**
   * Builds a union-only [ReportingSet.SetExpression] from a List of ExternalReportingSetIDs.
   *
   * @param externalReportingSetIds List of Strings representing ExternalReportingSetIDs.
   * @return [ReportingSet.SetExpression]
   */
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

  private data class ResultGroupSpecKey(
    val metricFrequencySpec: MetricFrequencySpec,
    /** Normalized [EventFilter]s, i.e. as returned by [Normalization.normalizeEventFilters]. */
    val eventFilters: Set<EventFilter>,
    val groupingFields: Set<String>,
  )

  private data class ReportingWindowResultKey(
    val grouping: ReportingSetResult.Dimension.Grouping,
    val nonCumulativeWindowStartDate: Date?,
    val windowEndDate: Date,
    val externalImpressionQualificationFilterId: String? = null,
  ) {
    /** Returns this key without its week start, to identify its row. */
    fun withoutWindowStart(): ReportingWindowResultKey = copy(nonCumulativeWindowStartDate = null)
  }

  private data class ReportingWindowResultValues(
    val populationSize: Long,
    val reportResultValuesByExternalReportingSetId:
      MutableMap<String, ReportingSetResult.ReportingWindowResult.ReportResultValues>,
  )

  private data class ComponentReportingSetIds(
    val componentReportingSetId: String,
    val reportingUnitReportingSetId: String?,
    val reportingUnitWithoutComponentReportingSetId: String?,
  )

  data class PrimitiveInfo(
    val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
    val externalReportingSetId: String,
  )
}
