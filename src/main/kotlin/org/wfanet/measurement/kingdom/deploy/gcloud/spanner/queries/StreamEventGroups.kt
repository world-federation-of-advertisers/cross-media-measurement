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

import com.google.cloud.Timestamp
import com.google.cloud.spanner.Statement
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toCloudDate
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.appendClause
import org.wfanet.measurement.gcloud.spanner.bind
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.gcloud.spanner.toInt64Array
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupKey
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader

class StreamEventGroups(
  requestFilter: StreamEventGroupsRequest.Filter,
  private val orderBy: StreamEventGroupsRequest.OrderBy,
  view: EventGroup.View,
  private val internalDataProviderId: InternalId?,
  private val internalMeasurementConsumerId: InternalId?,
  limit: Int = 0,
) : SimpleSpannerQuery<EventGroupReader.Result>() {
  override val reader =
    (if (
        internalMeasurementConsumerId != null &&
          orderBy.field == StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME &&
          requestFilter.metadataSearchQuery.isEmpty() &&
          limit > 0
      ) {
        buildUpdateTimeReader(requestFilter, view, limit)
      } else if (internalDataProviderId == null) {
        EventGroupReader(view)
      } else {
        EventGroupReader.usingExternalIdIndex(view)
      })
      .fillStatementBuilder {
        appendWhereClause(requestFilter)
        val sortOrder = if (orderBy.descending) "DESC" else "ASC"
        @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf accessors cannot return null.
        when (orderBy.field) {
          StreamEventGroupsRequest.OrderBy.Field.FIELD_NOT_SPECIFIED -> {
            if (internalDataProviderId == null) {
              appendClause("ORDER BY ExternalDataProviderId ASC, ExternalEventGroupId ASC")
            } else {
              // The DataProvider is fixed, so this preserves the default two-field ordering.
              appendClause("ORDER BY ExternalEventGroupId ASC")
            }
          }
          StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME -> {
            appendClause(
              "ORDER BY DataAvailabilityStartTime $sortOrder, ExternalDataProviderId ASC, ExternalEventGroupId ASC"
            )
          }
          StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME -> {
            appendClause(
              "ORDER BY UpdateTime $sortOrder, ExternalEventGroupId ASC, ExternalDataProviderId ASC"
            )
          }
          StreamEventGroupsRequest.OrderBy.Field.UNRECOGNIZED -> error("Unrecognized field")
        }
        if (limit > 0) {
          appendClause("LIMIT @$LIMIT")
          bind(LIMIT to limit.toLong())
        }
      }

  private fun Statement.Builder.appendWhereClause(filter: StreamEventGroupsRequest.Filter) {
    bind(TIMESTAMP_MAX).to(Timestamp.MAX_VALUE)
    val conjuncts = buildList {
      if (filter.externalDataProviderId != 0L) {
        if (internalDataProviderId == null) {
          add("ExternalDataProviderId = @$EXTERNAL_DATA_PROVIDER_ID")
          bind(EXTERNAL_DATA_PROVIDER_ID).to(filter.externalDataProviderId)
        } else {
          add("EventGroups.DataProviderId = @$DATA_PROVIDER_ID")
          bind(DATA_PROVIDER_ID to internalDataProviderId)
        }
      }
      if (filter.externalMeasurementConsumerId != 0L) {
        if (internalMeasurementConsumerId == null) {
          add("ExternalMeasurementConsumerId = @$EXTERNAL_MEASUREMENT_CONSUMER_ID")
          bind(EXTERNAL_MEASUREMENT_CONSUMER_ID).to(filter.externalMeasurementConsumerId)
        } else {
          add("EventGroups.MeasurementConsumerId = @$MEASUREMENT_CONSUMER_ID")
          bind(MEASUREMENT_CONSUMER_ID to internalMeasurementConsumerId)
        }
      }
      if (filter.externalMeasurementConsumerIdInList.isNotEmpty()) {
        add("ExternalMeasurementConsumerId IN UNNEST(@$EXTERNAL_MEASUREMENT_CONSUMER_IDS)")
        bind(EXTERNAL_MEASUREMENT_CONSUMER_IDS)
          .toInt64Array(filter.externalMeasurementConsumerIdInList)
      }
      if (filter.externalDataProviderIdInList.isNotEmpty()) {
        add("ExternalDataProviderId IN UNNEST(@$EXTERNAL_DATA_PROVIDER_IDS)")
        bind(EXTERNAL_DATA_PROVIDER_IDS).toInt64Array(filter.externalDataProviderIdInList)
      }
      if (!filter.showDeleted) {
        add("State != @$DELETED_STATE")
        bind(DELETED_STATE).toInt64(EventGroup.State.DELETED)
      }
      if (filter.mediaTypesIntersectList.isNotEmpty()) {
        add(
          """
          EXISTS(
            SELECT
              MediaType
            FROM
              EventGroupMediaTypes
            WHERE
              EventGroupMediaTypes.DataProviderId = EventGroups.DataProviderId
              AND EventGroupMediaTypes.EventGroupId = EventGroups.EventGroupId
              AND MediaType IN UNNEST(@$MEDIA_TYPES)
          )
          """
            .trimIndent()
        )
        bind(MEDIA_TYPES).toInt64Array(filter.mediaTypesIntersectList)
      }
      if (filter.hasUpdatedAfter()) {
        add("EventGroups.UpdateTime > @$UPDATED_AFTER")
        bind(UPDATED_AFTER).to(filter.updatedAfter.toGcloudTimestamp())
      }
      if (filter.hasUpdatedBefore()) {
        add("EventGroups.UpdateTime < @$UPDATED_BEFORE")
        bind(UPDATED_BEFORE).to(filter.updatedBefore.toGcloudTimestamp())
      }
      if (filter.hasDataAvailabilityStartTimeOnOrAfter()) {
        add("DataAvailabilityStartTime >= @$DATA_AVAILABILITY_START_TIME_GTE")
        bind(DATA_AVAILABILITY_START_TIME_GTE)
          .to(filter.dataAvailabilityStartTimeOnOrAfter.toGcloudTimestamp())
      }
      if (filter.hasDataAvailabilityEndTimeOnOrBefore()) {
        add("IFNULL(DataAvailabilityEndTime, @$TIMESTAMP_MAX) <= @$DATA_AVAILABILITY_END_TIME_LTE")
        bind(DATA_AVAILABILITY_END_TIME_LTE)
          .to(filter.dataAvailabilityEndTimeOnOrBefore.toGcloudTimestamp())
      }
      if (filter.hasDataAvailabilityStartTimeOnOrBefore()) {
        add("DataAvailabilityStartTime <= @$DATA_AVAILABILITY_START_TIME_LTE")
        bind(DATA_AVAILABILITY_START_TIME_LTE)
          .to(filter.dataAvailabilityStartTimeOnOrBefore.toGcloudTimestamp())
      }
      if (filter.hasDataAvailabilityEndTimeOnOrAfter()) {
        add("IFNULL(DataAvailabilityEndTime, @$TIMESTAMP_MAX) >= @$DATA_AVAILABILITY_END_TIME_GTE")
        bind(DATA_AVAILABILITY_END_TIME_GTE)
          .to(filter.dataAvailabilityEndTimeOnOrAfter.toGcloudTimestamp())
      }
      if (filter.metadataSearchQuery.isNotEmpty()) {
        add("SEARCH(Metadata_Tokens, @$METADATA_SEARCH_QUERY)")
        bind(METADATA_SEARCH_QUERY).to(filter.metadataSearchQuery)
      }

      // TODO(@SanjayVas): Stop reading the deprecated field once the replacement has been available
      // for at least one release.
      if (filter.hasAfter() || filter.hasEventGroupKeyAfter()) {
        val afterEventGroupKey: EventGroupKey =
          if (filter.hasAfter()) filter.after.eventGroupKey else filter.eventGroupKeyAfter
        val tieBreaker =
          if (internalDataProviderId == null) {
            """
            (
              ExternalDataProviderId > @${After.EXTERNAL_DATA_PROVIDER_ID}
              OR (
                ExternalDataProviderId = @${After.EXTERNAL_DATA_PROVIDER_ID}
                AND ExternalEventGroupId > @${After.EXTERNAL_EVENT_GROUP_ID}
              )
            )
            """
              .trimIndent()
          } else {
            // The cursor's DataProvider is validated before this optimized path is selected.
            "ExternalEventGroupId > @${After.EXTERNAL_EVENT_GROUP_ID}"
          }

        @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf accessors cannot return null.
        when (orderBy.field) {
          StreamEventGroupsRequest.OrderBy.Field.FIELD_NOT_SPECIFIED -> {
            add(tieBreaker)
          }
          StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME -> {
            val operator = if (orderBy.descending) "<" else ">"
            add(
              """
              (
                DataAvailabilityStartTime $operator @${After.DATA_AVAILABILITY_START_TIME}
                OR (
                  DataAvailabilityStartTime = @${After.DATA_AVAILABILITY_START_TIME}
                  AND $tieBreaker
                )
              )
              """
                .trimIndent()
            )
            bind(After.DATA_AVAILABILITY_START_TIME)
              .to(filter.after.dataAvailabilityStartTime.toGcloudTimestamp())
          }
          StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME -> {
            val operator = if (orderBy.descending) "<" else ">"
            add(
              """
              (EventGroups.UpdateTime $operator @${After.UPDATE_TIME}
                OR (EventGroups.UpdateTime = @${After.UPDATE_TIME}
                  AND (ExternalEventGroupId > @${After.EXTERNAL_EVENT_GROUP_ID}
                    OR (ExternalEventGroupId = @${After.EXTERNAL_EVENT_GROUP_ID}
                      AND ExternalDataProviderId > @${After.EXTERNAL_DATA_PROVIDER_ID}))))
              """
                .trimIndent()
            )
            bind(After.UPDATE_TIME).to(filter.after.updateTime.toGcloudTimestamp())
          }
          StreamEventGroupsRequest.OrderBy.Field.UNRECOGNIZED -> error("Unrecognized field")
        }

        if (internalDataProviderId == null) {
          bind(After.EXTERNAL_DATA_PROVIDER_ID).to(afterEventGroupKey.externalDataProviderId)
        }
        bind(After.EXTERNAL_EVENT_GROUP_ID).to(afterEventGroupKey.externalEventGroupId)
      }

      if (filter.hasActivityContains()) {
        add(
          """
          (
            SELECT
              COUNT(ActivityDate)
            FROM
              EventGroupActivities
            WHERE
              EventGroupActivities.DataProviderId = EventGroups.DataProviderId
              AND EventGroupActivities.EventGroupId = EventGroups.EventGroupId
              AND ActivityDate >= @$ACTIVITY_CONTAINS_START_DATE
              AND ActivityDate <= @$ACTIVITY_CONTAINS_END_DATE
          ) = DATE_DIFF(@$ACTIVITY_CONTAINS_END_DATE, @$ACTIVITY_CONTAINS_START_DATE, DAY) + 1
          """
            .trimIndent()
        )
        bind(ACTIVITY_CONTAINS_START_DATE).to(filter.activityContains.startDate.toCloudDate())
        bind(ACTIVITY_CONTAINS_END_DATE).to(filter.activityContains.endDate.toCloudDate())
      }

      if (filter.entityTypeInList.isNotEmpty()) {
        add("EntityType IN UNNEST(@$ENTITY_TYPES)")
        bind(ENTITY_TYPES).toStringArray(filter.entityTypeInList)
      }
    }

    if (conjuncts.isEmpty()) {
      return
    }

    appendClause("WHERE ")
    append(conjuncts.joinToString(" AND "))
  }

  private fun buildUpdateTimeReader(
    filter: StreamEventGroupsRequest.Filter,
    view: EventGroup.View,
    limit: Int,
  ): EventGroupReader {
    val direction = if (orderBy.descending) "DESC" else "ASC"
    val ordering =
      "ORDER BY UpdateTime $direction, ExternalEventGroupId ASC, ExternalDataProviderId ASC"
    val candidates =
      Statement.newBuilder(
          """
      SELECT AS STRUCT EventGroups.DataProviderId, EventGroups.EventGroupId,
        EventGroups.UpdateTime, EventGroups.ExternalEventGroupId, DataProviders.ExternalDataProviderId
      FROM EventGroups@{FORCE_INDEX=EventGroupsByMeasurementConsumerShardUpdateTime}
        JOIN DataProviders USING (DataProviderId)
        JOIN MeasurementConsumers USING (MeasurementConsumerId)
      """
            .trimIndent()
        )
        .apply {
          appendWhereClause(filter)
          appendClause("AND EventGroups.EventGroupIndexShardId = ShardId")
          appendClause(ordering)
          appendClause("LIMIT @$LIMIT")
          bind(LIMIT).to(limit.toLong())
        }
        .build()
    // Seek each shard independently, merge at most limit keys per shard, then read the page.
    val pageSql =
      """
      WITH PageCandidates AS (
        SELECT Candidate.* FROM UNNEST(GENERATE_ARRAY(0, 63)) AS ShardId
          CROSS JOIN UNNEST(ARRAY(${candidates.sql})) AS Candidate
      ), PageKeys AS (
        SELECT DataProviderId, EventGroupId FROM PageCandidates
        $ordering LIMIT @$LIMIT
      )
      """
        .trimIndent()
    return EventGroupReader.usingUpdateTimePage(view, pageSql).fillStatementBuilder {
      candidates.parameters.forEach { (name, value) -> bind(name).to(value) }
    }
  }

  private object After {
    const val EXTERNAL_EVENT_GROUP_ID = "after_externalEventGroupId"
    const val EXTERNAL_DATA_PROVIDER_ID = "after_externalDataProviderId"
    const val DATA_AVAILABILITY_START_TIME = "after_dataAvailabilityStartTime"
    const val UPDATE_TIME = "after_updateTime"
  }

  companion object {
    private const val UPDATED_AFTER = "updatedAfter"
    private const val UPDATED_BEFORE = "updatedBefore"
    const val LIMIT = "limit"
    const val DATA_PROVIDER_ID = "dataProviderId"
    const val MEASUREMENT_CONSUMER_ID = "measurementConsumerId"
    const val EXTERNAL_DATA_PROVIDER_ID = "externalDataProviderId"
    const val EXTERNAL_MEASUREMENT_CONSUMER_ID = "externalMeasurementConsumerId"
    const val EXTERNAL_MEASUREMENT_CONSUMER_IDS = "externalMeasurementConsumerIds"
    const val EXTERNAL_DATA_PROVIDER_IDS = "externalDataProviderIds"
    const val DELETED_STATE = "deletedState"
    const val MEDIA_TYPES = "mediaTypes"
    const val DATA_AVAILABILITY_START_TIME_LTE = "dataAvailabilityStartTimeLte"
    const val DATA_AVAILABILITY_END_TIME_GTE = "dataAvailabilityEndTimeGte"
    const val DATA_AVAILABILITY_START_TIME_GTE = "dataAvailabilityStartTimeGte"
    const val DATA_AVAILABILITY_END_TIME_LTE = "dataAvailabilityEndTimeLte"
    const val METADATA_SEARCH_QUERY = "metadataSearchQuery"
    const val TIMESTAMP_MAX = "timestampMax"
    const val ACTIVITY_CONTAINS_START_DATE = "activityContainsStartDate"
    const val ACTIVITY_CONTAINS_END_DATE = "activityContainsEndDate"
    const val ENTITY_TYPES = "entityTypes"
  }
}
