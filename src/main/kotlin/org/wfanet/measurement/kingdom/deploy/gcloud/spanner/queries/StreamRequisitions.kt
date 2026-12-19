// Copyright 2021 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.queries

import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.toInt64Array
import org.wfanet.measurement.internal.kingdom.Requisition
import org.wfanet.measurement.internal.kingdom.StreamRequisitionsRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.RequisitionReader

class StreamRequisitions(
  requestFilter: StreamRequisitionsRequest.Filter,
  limit: Int,
  view: StreamRequisitionsRequest.View,
) : SimpleSpannerQuery<RequisitionReader.Result>() {

  private val parent: RequisitionReader.Parent =
    if (requestFilter.externalMeasurementId != 0L) {
      RequisitionReader.Parent.MEASUREMENT
    } else if (requestFilter.externalDataProviderId != 0L) {
      RequisitionReader.Parent.DATA_PROVIDER
    } else {
      RequisitionReader.Parent.NONE
    }

  override val reader =
    RequisitionReader.build(parent, metricsView = view == StreamRequisitionsRequest.View.METRICS) {
      orderByClause = ORDER_BY_CLAUSE
      if (limit > 0) {
        bind(LIMIT).to(limit.toLong())
      }
      if (
        parent == RequisitionReader.Parent.NONE &&
          limit > 0 &&
          requestFilter.externalMeasurementConsumerId == 0L &&
          requestFilter.statesList.toSet() == METRICS_STATES
      ) {
        selectMetricsPage(requestFilter)
      } else {
        setWhereClause(requestFilter)
        if (limit > 0) {
          limitClause = "LIMIT @$LIMIT"
        }
      }
    }

  private fun RequisitionReader.Builder.selectMetricsPage(
    filter: StreamRequisitionsRequest.Filter
  ) {
    bind(STATES).toInt64Array(METRICS_STATES.toList())
    val timeConditions =
      timePredicates(filter, INDEXED_AFTER_CONDITION).joinToString("") { "\n            AND $it" }

    // A row beyond the limit for its provider and state cannot be in the global page.
    selectPageKeys(
      """
        SELECT Candidate.MeasurementConsumerId, Candidate.MeasurementId, Candidate.RequisitionId
        FROM DataProviders
        CROSS JOIN UNNEST(@$STATES) AS CandidateState
        CROSS JOIN UNNEST(ARRAY(
          SELECT AS STRUCT
            Requisitions.MeasurementConsumerId,
            Requisitions.MeasurementId,
            Requisitions.RequisitionId,
            Requisitions.UpdateTime,
            Requisitions.ExternalRequisitionId
          FROM Requisitions@{FORCE_INDEX=RequisitionsByDataProviderStateUpdateTime}
          WHERE Requisitions.DataProviderId = DataProviders.DataProviderId
            AND Requisitions.State = CandidateState$timeConditions
          ORDER BY Requisitions.UpdateTime, Requisitions.ExternalRequisitionId
          LIMIT @$LIMIT
        )) AS Candidate
        ORDER BY Candidate.UpdateTime, DataProviders.ExternalDataProviderId, Candidate.ExternalRequisitionId
        LIMIT @$LIMIT
      """
        .trimIndent()
    )
  }

  private fun RequisitionReader.Builder.setWhereClause(filter: StreamRequisitionsRequest.Filter) {
    val conjuncts = mutableListOf<String>()
    if (filter.externalMeasurementConsumerId != 0L) {
      conjuncts.add("ExternalMeasurementConsumerId = @$EXTERNAL_MEASUREMENT_CONSUMER_ID")
      bind(EXTERNAL_MEASUREMENT_CONSUMER_ID).to(filter.externalMeasurementConsumerId)
    }
    if (filter.externalMeasurementId != 0L) {
      conjuncts.add("ExternalMeasurementId = @$EXTERNAL_MEASUREMENT_ID")
      bind(EXTERNAL_MEASUREMENT_ID).to(filter.externalMeasurementId)
    }
    if (filter.externalDataProviderId != 0L) {
      conjuncts.add("ExternalDataProviderId = @$EXTERNAL_DATA_PROVIDER_ID")
      bind(EXTERNAL_DATA_PROVIDER_ID).to(filter.externalDataProviderId)
    }
    if (filter.statesValueList.size == 1) {
      // Equality fixes the state prefix of the pagination index, so the scan can stop at LIMIT.
      conjuncts.add("Requisitions.State = @$STATE")
      bind(STATE).to(filter.statesValueList.single().toLong())
    } else if (filter.statesValueList.isNotEmpty()) {
      conjuncts.add("Requisitions.State IN UNNEST(@$STATES)")
      bind(STATES).toInt64Array(filter.statesList)
    }
    conjuncts.addAll(timePredicates(filter, AFTER_CONDITION))
    if (conjuncts.isNotEmpty()) {
      whereClause = "WHERE " + conjuncts.joinToString(" AND ")
    }
  }

  private fun RequisitionReader.Builder.timePredicates(
    filter: StreamRequisitionsRequest.Filter,
    afterCondition: String,
  ): List<String> = buildList {
    if (filter.hasUpdatedAfter()) {
      add("Requisitions.UpdateTime > @$UPDATE_TIME")
      bind(UPDATE_TIME).to(filter.updatedAfter.toGcloudTimestamp())
    }

    if (filter.hasAfter()) {
      add(afterCondition)
      bind(UPDATED_AFTER).to(filter.after.updateTime.toGcloudTimestamp())
      bind(EXTERNAL_DATA_PROVIDER_ID_AFTER).to(filter.after.externalDataProviderId)
      bind(EXTERNAL_REQUISITION_ID_AFTER).to(filter.after.externalRequisitionId)
    }
  }

  companion object {
    private val METRICS_STATES = setOf(Requisition.State.FULFILLED, Requisition.State.REFUSED)

    private val AFTER_CONDITION =
      """
        CASE
          WHEN Requisitions.UpdateTime > @$UPDATED_AFTER THEN TRUE
          WHEN Requisitions.UpdateTime = @$UPDATED_AFTER
            AND ExternalDataProviderId > @$EXTERNAL_DATA_PROVIDER_ID_AFTER THEN TRUE
          WHEN Requisitions.UpdateTime = @$UPDATED_AFTER
            AND ExternalDataProviderId = @$EXTERNAL_DATA_PROVIDER_ID_AFTER
            AND ExternalRequisitionId > @$EXTERNAL_REQUISITION_ID_AFTER THEN TRUE
          ELSE FALSE
        END
      """
        .trimIndent()

    private val INDEXED_AFTER_CONDITION =
      """
        Requisitions.UpdateTime >= @$UPDATED_AFTER
          AND (
            Requisitions.UpdateTime > @$UPDATED_AFTER
            OR DataProviders.ExternalDataProviderId > @$EXTERNAL_DATA_PROVIDER_ID_AFTER
            OR (
              DataProviders.ExternalDataProviderId = @$EXTERNAL_DATA_PROVIDER_ID_AFTER
              AND Requisitions.ExternalRequisitionId > @$EXTERNAL_REQUISITION_ID_AFTER
            )
          )
      """
        .trimIndent()

    private const val ORDER_BY_CLAUSE =
      "ORDER BY UpdateTime ASC, ExternalDataProviderId ASC, ExternalRequisitionId ASC"

    const val LIMIT = "limit"
    const val EXTERNAL_MEASUREMENT_CONSUMER_ID = "externalMeasurementConsumerId"
    const val EXTERNAL_MEASUREMENT_ID = "externalMeasurementId"
    const val EXTERNAL_DATA_PROVIDER_ID = "externalDataProviderId"
    const val STATE = "state"
    const val STATES = "states"
    const val UPDATE_TIME = "updateTime"
    const val UPDATED_AFTER = "updatedAfter"
    const val EXTERNAL_REQUISITION_ID_AFTER = "externalRequisitionIdAfter"
    const val EXTERNAL_DATA_PROVIDER_ID_AFTER = "externalDataProviderIdAfter"
  }
}
