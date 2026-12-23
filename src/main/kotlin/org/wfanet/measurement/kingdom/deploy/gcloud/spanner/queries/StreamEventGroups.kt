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
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.chunked
import kotlinx.coroutines.flow.flow
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toCloudDate
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.appendClause
import org.wfanet.measurement.gcloud.spanner.bind
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.struct
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.gcloud.spanner.toInt64Array
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.EventGroupKey
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequest
import org.wfanet.measurement.kingdom.common.EntityPaths
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupHierarchyResolver
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader

class StreamEventGroups(
  private val requestFilter: StreamEventGroupsRequest.Filter,
  private val orderBy: StreamEventGroupsRequest.OrderBy,
  private val view: EventGroup.View,
  private val internalDataProviderId: InternalId?,
  private val internalMeasurementConsumerId: InternalId?,
  private val limit: Int = 0,
) : SpannerQuery<EventGroup> {
  private data class ParentPath(
    val dataProviderId: InternalId,
    val measurementConsumerId: InternalId,
    val path: List<EventGroup.EntityKey>,
    val childType: String,
  )

  private data class HierarchyFilter(
    val pathPrefix: List<EventGroup.EntityKey>,
    val parents: List<ParentPath>,
  )

  // Deleted EventGroups retain their identity and path but expose none of these payload fields.
  private val includeDeleted =
    requestFilter.showDeleted &&
      requestFilter.mediaTypesIntersectCount == 0 &&
      !requestFilter.hasDataAvailabilityStartTimeOnOrAfter() &&
      !requestFilter.hasDataAvailabilityStartTimeOnOrBefore() &&
      !requestFilter.hasDataAvailabilityEndTimeOnOrAfter() &&
      !requestFilter.hasDataAvailabilityEndTimeOnOrBefore() &&
      !requestFilter.hasActivityContains() &&
      requestFilter.metadataSearchQuery.isEmpty()

  // Older deleted rows can retain a timestamp. Their public page cursor always has a null start.
  private val startTimeOrderExpression =
    if (includeDeleted) "IF(State = @$DELETED_STATE, NULL, DataAvailabilityStartTime)"
    else "DataAvailabilityStartTime"

  @OptIn(ExperimentalCoroutinesApi::class)
  override fun execute(readContext: AsyncDatabaseClient.ReadContext): Flow<EventGroup> = flow {
    val hierarchy = EventGroupHierarchyResolver(readContext)
    val parents = resolveHierarchyParents(readContext, requestFilter, hierarchy)
    if (requestFilter.parentEventGroupInCount > 0 && parents.isEmpty()) return@flow
    val filter =
      if (requestFilter.entityPathStartsWithCount > 0 || parents.isNotEmpty()) {
        HierarchyFilter(requestFilter.entityPathStartsWithList, parents)
      } else null
    // Resolve shared ancestors once per page. Keep larger or unlimited streams bounded.
    val batchSize = if (limit in 1..MAX_PAGE_ROWS) limit else STREAM_BATCH_SIZE
    buildReader(filter).execute(readContext).chunked(batchSize).collect { rows ->
      for (eventGroup in hierarchy.buildEventGroups(rows)) emit(eventGroup)
    }
  }

  private suspend fun resolveHierarchyParents(
    transaction: AsyncDatabaseClient.ReadContext,
    filter: StreamEventGroupsRequest.Filter,
    hierarchy: EventGroupHierarchyResolver,
  ): List<ParentPath> {
    if (filter.parentEventGroupInCount == 0) return emptyList()
    val (consumerKeys, providerKeys) =
      filter.parentEventGroupInList.partition { it.externalMeasurementConsumerId != 0L }
    val parentRows = buildList {
      val scopedConsumerKeys =
        consumerKeys.filter { filter.includesMeasurementConsumer(it.externalMeasurementConsumerId) }
      if (scopedConsumerKeys.isNotEmpty()) {
        addAll(
          EventGroupReader()
            .batchReadByMeasurementConsumer(transaction, scopedConsumerKeys.distinct())
        )
      }
      for ((providerId, keys) in providerKeys.groupBy { it.externalDataProviderId }) {
        if (!filter.includesDataProvider(providerId)) continue
        addAll(
          EventGroupReader()
            .batchReadByExternalIds(
              transaction,
              ExternalId(providerId),
              keys.map { ExternalId(it.externalEventGroupId) }.distinct(),
            )
            .values
        )
      }
    }
    val eligibleParents =
      parentRows.filter { row ->
        val parent = row.eventGroup
        parent.state == EventGroup.State.ACTIVE &&
          parent.entityPath.isNotEmpty() &&
          filter.includesDataProvider(parent.externalDataProviderId) &&
          filter.includesMeasurementConsumer(parent.externalMeasurementConsumerId)
      }
    hierarchy.loadLevels(eligibleParents.mapTo(mutableSetOf()) { it.internalDataProviderId })
    return eligibleParents
      .mapNotNull { row ->
        val parent = row.eventGroup
        val path = parent.entityPath
        val levels =
          hierarchy.levels(row.internalDataProviderId).activeByType[parent.entityKey.entityType]
        val childType = levels?.getOrNull(path.size)?.entityType ?: return@mapNotNull null
        ParentPath(row.internalDataProviderId, row.internalMeasurementConsumerId, path, childType)
      }
      .distinct()
  }

  private fun StreamEventGroupsRequest.Filter.includesDataProvider(providerId: Long): Boolean =
    (externalDataProviderId == 0L || providerId == externalDataProviderId) &&
      (externalDataProviderIdInCount == 0 || providerId in externalDataProviderIdInList)

  private fun StreamEventGroupsRequest.Filter.includesMeasurementConsumer(
    consumerId: Long
  ): Boolean =
    (externalMeasurementConsumerId == 0L || consumerId == externalMeasurementConsumerId) &&
      (externalMeasurementConsumerIdInCount == 0 ||
        consumerId in externalMeasurementConsumerIdInList)

  private fun buildReader(hierarchyFilter: HierarchyFilter?): EventGroupReader =
    when {
      requestFilter.metadataSearchQuery.isNotEmpty() -> EventGroupReader(view)
      hierarchyFilter != null ->
        EventGroupReader.usingHierarchyIndex(view, hierarchyFilter.parents.isNotEmpty())
      internalMeasurementConsumerId != null &&
        orderBy.field == StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME &&
        limit > 0 -> buildUpdateTimeReader(requestFilter, view, limit)
      internalDataProviderId != null -> EventGroupReader.usingExternalIdIndex(view)
      else -> EventGroupReader(view)
    }.fillStatementBuilder {
      appendWhereClause(requestFilter, hierarchyFilter)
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
            "ORDER BY $startTimeOrderExpression $sortOrder, ExternalDataProviderId ASC, ExternalEventGroupId ASC"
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

  private fun Statement.Builder.hierarchyConditions(filter: HierarchyFilter): List<String> =
    buildList {
      add("EventGroups.EntityPath IS NOT NULL")
      if (filter.pathPrefix.isNotEmpty()) {
        bind(HIERARCHY_PREFIX).to(EntityPaths.encode(filter.pathPrefix))
        add("STARTS_WITH(EventGroups.EntityPath, @$HIERARCHY_PREFIX)")
      }
      if (filter.parents.isEmpty()) {
        // A backfilled path can exist before the level or its preceding levels are active.
        add(
          """
          EXISTS (
            SELECT 1
            FROM EventGroupHierarchies AS h,
              UNNEST(h.EventGroupHierarchyDetails.levels) AS level WITH OFFSET AS levelIndex
            WHERE h.DataProviderId = EventGroups.DataProviderId
              AND level.entity_type = EventGroups.EntityType
              AND NOT EXISTS (
                SELECT 1
                FROM UNNEST(h.EventGroupHierarchyDetails.levels) AS entry WITH OFFSET AS entryIndex
                WHERE entryIndex <= levelIndex AND IFNULL(CAST(entry.state AS INT64), 0) != @$ACTIVE_LEVEL
              )
          )
          """
            .trimIndent()
        )
        bind(ACTIVE_LEVEL).toInt64(Level.State.ACTIVE)
      } else {
        // Parent resolution has already restricted ChildType to the active hierarchy prefix.
        add(
          """
          EXISTS (
            SELECT 1 FROM UNNEST(@$HIERARCHY_PARENTS) AS parent
            WHERE parent.DataProviderId = EventGroups.DataProviderId
              AND parent.MeasurementConsumerId = EventGroups.MeasurementConsumerId
              AND parent.ChildType = EventGroups.EntityType
              AND STARTS_WITH(EventGroups.EntityPath, parent.PathPrefix)
          )
          """
            .trimIndent()
        )
        bind(HIERARCHY_PARENTS)
          .toStructArray(
            HIERARCHY_PARENT_STRUCT,
            filter.parents.map { parent ->
              struct {
                set("DataProviderId").to(parent.dataProviderId.value)
                set("MeasurementConsumerId").to(parent.measurementConsumerId.value)
                set("ChildType").to(parent.childType)
                set("PathPrefix").to(EntityPaths.encode(parent.path))
              }
            },
          )
      }
    }

  private fun Statement.Builder.appendWhereClause(
    filter: StreamEventGroupsRequest.Filter,
    hierarchyFilter: HierarchyFilter?,
  ) {
    bind(DELETED_STATE).toInt64(EventGroup.State.DELETED)
    bind(TIMESTAMP_MAX).to(Timestamp.MAX_VALUE)
    val conjuncts = buildList {
      if (hierarchyFilter != null) {
        addAll(hierarchyConditions(hierarchyFilter))
      }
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
      if (!includeDeleted) {
        add("State != @$DELETED_STATE")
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
            val afterStartTime = "@${After.DATA_AVAILABILITY_START_TIME}"
            // NULL sorts before timestamps in ascending order and after timestamps in descending
            // order.
            val nullTransition =
              if (orderBy.descending) {
                "$startTimeOrderExpression IS NULL AND $afterStartTime IS NOT NULL"
              } else {
                "$startTimeOrderExpression IS NOT NULL AND $afterStartTime IS NULL"
              }
            add(
              """
              (
                $startTimeOrderExpression $operator $afterStartTime
                OR ($nullTransition)
                OR (
                  ($startTimeOrderExpression = $afterStartTime OR
                    ($startTimeOrderExpression IS NULL AND $afterStartTime IS NULL))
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

        if (
          internalDataProviderId == null ||
            orderBy.field == StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        ) {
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
          appendWhereClause(filter, hierarchyFilter = null)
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
    // ListEventGroups requests one extra row for its next page token.
    private const val MAX_PAGE_ROWS = 2_000 + 1
    private const val STREAM_BATCH_SIZE = 100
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
    private const val ACTIVE_LEVEL = "activeHierarchyLevel"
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
