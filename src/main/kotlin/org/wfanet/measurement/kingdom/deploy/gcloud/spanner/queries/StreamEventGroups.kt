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
import com.google.cloud.spanner.Type
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toCloudDate
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.appendClause
import org.wfanet.measurement.gcloud.spanner.bind
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.struct
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.gcloud.spanner.toInt64Array
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupKey
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader

class StreamEventGroups(
  requestFilter: StreamEventGroupsRequest.Filter,
  private val orderBy: StreamEventGroupsRequest.OrderBy,
  view: EventGroup.View,
  private val internalDataProviderId: InternalId?,
  private val internalMeasurementConsumerId: InternalId?,
  limit: Int = 0,
  hierarchyFilter: HierarchyFilter? = null,
) : SimpleSpannerQuery<EventGroupReader.Result>() {
  data class ParentPath(
    val dataProviderId: InternalId,
    val measurementConsumerId: InternalId,
    val path: List<EventGroup.EntityKey>,
    val childType: String,
  )

  data class HierarchyFilter(
    val pathPrefix: List<EventGroup.EntityKey>,
    val parents: List<ParentPath>,
  ) {
    fun matches(row: EventGroupReader.Result, path: List<EventGroup.EntityKey>): Boolean =
      path.isNotEmpty() &&
        path.take(pathPrefix.size) == pathPrefix &&
        (parents.isEmpty() ||
          parents.any { parent ->
            parent.dataProviderId == row.internalDataProviderId &&
              parent.measurementConsumerId == row.internalMeasurementConsumerId &&
              parent.path == path.dropLast(1)
          })
  }

  override val reader =
    (if (internalDataProviderId == null || hierarchyFilter != null) {
        EventGroupReader(view)
      } else {
        EventGroupReader.usingExternalIdIndex(view)
      })
      .fillStatementBuilder {
        if (hierarchyFilter != null) {
          appendHierarchyCandidates(hierarchyFilter, requestFilter.entityTypeInList)
        }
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
          StreamEventGroupsRequest.OrderBy.Field.UNRECOGNIZED -> error("Unrecognized field")
        }
        if (limit > 0 && hierarchyFilter == null) {
          appendClause("LIMIT @$LIMIT")
          bind(LIMIT to limit.toLong())
        }
      }

  /**
   * Joins disjoint stored-path and legacy candidates before the shared ordering and cursor. Legacy
   * candidates are matched in Kotlin before the stream's result limit is applied.
   */
  private fun Statement.Builder.appendHierarchyCandidates(
    filter: HierarchyFilter,
    entityTypes: List<String>,
  ) {
    val scope = buildList {
      if (internalDataProviderId != null) {
        add("DataProviderId = @$DATA_PROVIDER_ID")
      }
      if (internalMeasurementConsumerId != null) {
        add("MeasurementConsumerId = @$MEASUREMENT_CONSUMER_ID")
      }
      if (entityTypes.isNotEmpty()) {
        // The parameter is bound by appendWhereClause for the shared filters.
        add("EntityType IN UNNEST(@$ENTITY_TYPES)")
      }
    }

    val parentScope =
      """
      SELECT 1
      FROM UNNEST(@$HIERARCHY_PARENTS) AS parent
      WHERE parent.DataProviderId = candidates.DataProviderId
        AND parent.MeasurementConsumerId = candidates.MeasurementConsumerId
        AND parent.ChildType = candidates.EntityType
      """
        .trimIndent()
    val storedPathConditions = buildList {
      if (filter.pathPrefix.isNotEmpty()) {
        bind(HIERARCHY_PREFIX).to(EventGroupHierarchyPath.encode(filter.pathPrefix))
        add("STARTS_WITH(EntityPath, @$HIERARCHY_PREFIX)")
      }
      if (filter.parents.isNotEmpty()) {
        bind(HIERARCHY_PARENTS)
          .toStructArray(
            HIERARCHY_PARENT_STRUCT,
            filter.parents.map { parent ->
              struct {
                set("DataProviderId").to(parent.dataProviderId.value)
                set("MeasurementConsumerId").to(parent.measurementConsumerId.value)
                set("ChildType").to(parent.childType)
                set("PathPrefix").to(EventGroupHierarchyPath.encode(parent.path))
              }
            },
          )
        add("EXISTS($parentScope AND STARTS_WITH(candidates.EntityPath, parent.PathPrefix))")
      }
    }

    val index =
      if (filter.parents.isEmpty()) "EventGroupsByEntityPath" else "EventGroupsByEntityTypePath"
    val indexedWhere =
      (scope + "EntityPath IS NOT NULL" + storedPathConditions).joinToString(" AND ")
    val legacyScope = if (filter.parents.isEmpty()) scope else scope + "EXISTS($parentScope)"
    val legacyWhere =
      (legacyScope + "EntityPath IS NULL" + "EntityId IS NOT NULL").joinToString(" AND ")
    // The stored-path branch excludes NULL and all other index keys are non-nullable. The
    // emulator cannot infer that for this query shape.
    appendClause(
      """
      JOIN (
        SELECT DataProviderId AS CandidateDataProviderId, EventGroupId AS CandidateEventGroupId
        FROM EventGroups@{
          FORCE_INDEX=$index,
          spanner_emulator.disable_query_null_filtered_index_check=true
        } AS candidates
        WHERE $indexedWhere
        UNION ALL
        SELECT DataProviderId AS CandidateDataProviderId, EventGroupId AS CandidateEventGroupId
        FROM EventGroups AS candidates
        WHERE $legacyWhere
      ) AS hierarchyCandidates
        ON EventGroups.DataProviderId = hierarchyCandidates.CandidateDataProviderId
        AND EventGroups.EventGroupId = hierarchyCandidates.CandidateEventGroupId
      """
        .trimIndent()
    )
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
            val afterStartTime = "@${After.DATA_AVAILABILITY_START_TIME}"
            // NULL sorts before timestamps in ascending order and after timestamps in descending
            // order.
            val nullTransition =
              if (orderBy.descending) {
                "DataAvailabilityStartTime IS NULL AND $afterStartTime IS NOT NULL"
              } else {
                "DataAvailabilityStartTime IS NOT NULL AND $afterStartTime IS NULL"
              }
            add(
              """
              (
                DataAvailabilityStartTime $operator $afterStartTime
                OR ($nullTransition)
                OR (
                  (DataAvailabilityStartTime = $afterStartTime OR
                    (DataAvailabilityStartTime IS NULL AND $afterStartTime IS NULL))
                  AND $tieBreaker
                )
              )
              """
                .trimIndent()
            )
            val cursorStartTime =
              if (filter.after.hasDataAvailabilityStartTime()) {
                filter.after.dataAvailabilityStartTime.toGcloudTimestamp()
              } else {
                null
              }
            bind(After.DATA_AVAILABILITY_START_TIME).to(cursorStartTime)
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
        val matchesEntityType = "EntityType IN UNNEST(@$ENTITY_TYPES)"
        if (filter.showDeleted && filter.includeDeletedWithoutEntityType) {
          add("($matchesEntityType OR (State = @$DELETED_STATE AND EntityType IS NULL))")
          bind(DELETED_STATE).toInt64(EventGroup.State.DELETED)
        } else {
          add(matchesEntityType)
        }
        bind(ENTITY_TYPES).toStringArray(filter.entityTypeInList)
      }
    }

    if (conjuncts.isEmpty()) {
      return
    }

    appendClause("WHERE ")
    append(conjuncts.joinToString(" AND "))
  }

  private object After {
    const val EXTERNAL_EVENT_GROUP_ID = "after_externalEventGroupId"
    const val EXTERNAL_DATA_PROVIDER_ID = "after_externalDataProviderId"
    const val DATA_AVAILABILITY_START_TIME = "after_dataAvailabilityStartTime"
  }

  companion object {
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
    private const val HIERARCHY_PREFIX = "hierarchyPathPrefix"
    private const val HIERARCHY_PARENTS = "hierarchyParents"

    private val HIERARCHY_PARENT_STRUCT =
      Type.struct(
        Type.StructField.of("DataProviderId", Type.int64()),
        Type.StructField.of("MeasurementConsumerId", Type.int64()),
        Type.StructField.of("ChildType", Type.string()),
        Type.StructField.of("PathPrefix", Type.string()),
      )
  }
}
