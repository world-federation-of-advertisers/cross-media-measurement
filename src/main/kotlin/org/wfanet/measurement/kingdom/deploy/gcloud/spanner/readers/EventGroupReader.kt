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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers

import com.google.cloud.Timestamp as CloudTimestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.KeySet
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Type
import com.google.protobuf.Struct as ProtobufStruct
import com.google.protobuf.Timestamp
import com.google.type.Interval
import com.google.type.interval
import java.time.LocalDate
import java.time.temporal.ChronoUnit
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.chunked
import kotlinx.coroutines.flow.singleOrNull
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.flow.transform
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.common.toProtoDate
import org.wfanet.measurement.gcloud.common.toProtoDate
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.appendClause
import org.wfanet.measurement.gcloud.spanner.bind
import org.wfanet.measurement.gcloud.spanner.getInternalId
import org.wfanet.measurement.gcloud.spanner.getNullableTimestamp
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.struct
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupDetails
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.EventGroupKey
import org.wfanet.measurement.internal.kingdom.EventGroupKt
import org.wfanet.measurement.internal.kingdom.EventGroupKt.aggregatedActivity
import org.wfanet.measurement.internal.kingdom.EventGroupKt.entityKey
import org.wfanet.measurement.internal.kingdom.MediaType
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.dateInterval
import org.wfanet.measurement.kingdom.common.EntityPaths
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevels

class EventGroupReader
private constructor(private val view: EventGroup.View, private val index: Index, pageSql: String?) :
  BaseSpannerReader<EventGroupReader.Result>() {
  constructor(view: EventGroup.View = EventGroup.View.BASIC) : this(view, Index.NONE, null)

  private enum class Index(val sql: String) {
    NONE(""),
    EXTERNAL_ID("@{FORCE_INDEX=EventGroupsByExternalId}"),
    ENTITY_PATH(
      "@{FORCE_INDEX=EventGroupsByEntityPath, spanner_emulator.disable_query_null_filtered_index_check=true}"
    ),
    ENTITY_TYPE_PATH(
      "@{FORCE_INDEX=EventGroupsByEntityTypePath, spanner_emulator.disable_query_null_filtered_index_check=true}"
    ),
  }

  /** Stored or buffered fields before resolving the hierarchy in this transaction. */
  data class Result(
    val eventGroup: Fields,
    val internalEventGroupId: InternalId,
    val internalDataProviderId: InternalId,
    val internalMeasurementConsumerId: InternalId,
    val createRequestId: String?,
    val isLeaf: Boolean,
    val hasStoredPath: Boolean = eventGroup.entityPath.isNotEmpty(),
  )

  /** Stored columns or buffered values, before adding the fields resolved from related rows. */
  data class Fields(
    val externalDataProviderId: Long,
    val externalMeasurementConsumerId: Long,
    val externalEventGroupId: Long,
    val state: EventGroup.State,
    val entityKey: EventGroup.EntityKey,
    val entityPath: List<EventGroup.EntityKey>,
    val entityMetadata: ProtobufStruct? = null,
    val createTime: Timestamp? = null,
    val updateTime: Timestamp? = null,
    val mediaTypes: List<MediaType> = emptyList(),
    val providedEventGroupId: String = "",
    val dataAvailabilityInterval: Interval? = null,
    val details: EventGroupDetails? = null,
    val aggregatedActivities: List<EventGroup.AggregatedActivity> = emptyList(),
    private val request: EventGroup? = null,
  ) {
    fun effectivePath(hierarchies: Map<String, List<Level>>): List<EventGroup.EntityKey>? {
      if (entityPath.isNotEmpty()) return entityPath
      val metadata = entityMetadata ?: return null
      return EventGroupHierarchyLevels.derivePath(entityKey, metadata.fieldsMap, hierarchies)
    }

    internal fun build(block: EventGroupKt.Dsl.() -> Unit): EventGroup =
      (request ?: EventGroup.getDefaultInstance()).copy {
        if (request == null) {
          externalDataProviderId = this@Fields.externalDataProviderId
          externalMeasurementConsumerId = this@Fields.externalMeasurementConsumerId
          this@Fields.entityMetadata?.let { entityMetadata = it }
          this@Fields.updateTime?.let { updateTime = it }
          mediaTypes += this@Fields.mediaTypes
          providedEventGroupId = this@Fields.providedEventGroupId
          this@Fields.dataAvailabilityInterval?.let { dataAvailabilityInterval = it }
          this@Fields.details?.let { details = it }
          aggregatedActivities += this@Fields.aggregatedActivities
        } else {
          clearEffectiveEntityMetadata()
          clearExternalParentEventGroupId()
          clearHasChildren()
          clearCreateTime()
          clearUpdateTime()
          entityPath.clear()
        }
        externalEventGroupId = this@Fields.externalEventGroupId
        state = this@Fields.state
        entityKey = this@Fields.entityKey
        entityPath += this@Fields.entityPath
        this@Fields.createTime?.let { createTime = it }
        block()
      }

    companion object {
      fun fromRequest(
        request: EventGroup,
        externalEventGroupId: Long,
        state: EventGroup.State,
        path: List<EventGroup.EntityKey>,
        createTime: Timestamp? = null,
      ): Fields =
        Fields(
          externalDataProviderId = request.externalDataProviderId,
          externalMeasurementConsumerId = request.externalMeasurementConsumerId,
          externalEventGroupId = externalEventGroupId,
          state = state,
          entityKey =
            if (request.hasEntityKey()) request.entityKey
            else entityKey { entityType = EntityPaths.DEFAULT_ENTITY_TYPE },
          entityPath = path,
          entityMetadata = request.entityMetadata.takeIf { request.hasEntityMetadata() },
          createTime = createTime,
          mediaTypes = request.mediaTypesList,
          request = request,
        )
    }
  }

  data class HierarchyKey(
    val measurementConsumerId: InternalId,
    val entityKey: EventGroup.EntityKey,
  )

  override val builder: Statement.Builder =
    Statement.newBuilder(
      if (pageSql == null) getSql(view, index)
      else
        pageSql +
          "\n" +
          getSql(view, index)
            .replace(
              "EventGroups\n",
              "PageKeys JOIN EventGroups USING (DataProviderId, EventGroupId)\n",
            )
    )

  /** Fills [builder], returning this [EventGroupReader] for chaining. */
  fun fillStatementBuilder(fill: Statement.Builder.() -> Unit): EventGroupReader {
    builder.fill()
    return this
  }

  /** Builds complete EventGroups in query order, batching related rows outside the result set. */
  @OptIn(ExperimentalCoroutinesApi::class)
  fun readEventGroups(
    readContext: AsyncDatabaseClient.ReadContext,
    hierarchy: EventGroupHierarchyResolver = EventGroupHierarchyResolver(readContext),
  ): Flow<EventGroup> =
    execute(readContext).chunked(HIERARCHY_BATCH_SIZE).transform { rows ->
      for (eventGroup in hierarchy.buildEventGroups(rows)) emit(eventGroup)
    }

  suspend fun readByCreateRequestId(
    readContext: AsyncDatabaseClient.ReadContext,
    dataProviderId: InternalId,
    createRequestId: String,
  ): Result? {
    return fillStatementBuilder {
        appendClause(
          """
          WHERE
            DataProviderId = @${Params.DATA_PROVIDER_ID}
            AND CreateRequestId = @${Params.CREATE_REQUEST_ID}
          """
            .trimIndent()
        )
        bind(Params.DATA_PROVIDER_ID to dataProviderId)
        bind(Params.CREATE_REQUEST_ID to createRequestId)
      }
      .execute(readContext)
      .singleOrNull()
  }

  /** Reads stored fields for the requested hierarchy members in one DataProvider. */
  suspend fun readHierarchyMembers(
    readContext: AsyncDatabaseClient.ReadContext,
    dataProviderId: InternalId,
    keys: Set<HierarchyKey>,
  ): Map<HierarchyKey, Result> {
    if (keys.isEmpty()) return emptyMap()

    val indexKeys =
      KeySet.newBuilder()
        .apply {
          for (key in keys) {
            addKey(
              Key.of(
                dataProviderId.value,
                key.measurementConsumerId.value,
                key.entityKey.entityType,
                key.entityKey.entityId,
              )
            )
          }
        }
        .build()
    val measurementConsumerIdsByEventGroupId =
      readContext
        .readUsingIndex(
          "EventGroups",
          "EventGroupsByActiveEntityKey",
          indexKeys,
          listOf("EventGroupId", "MeasurementConsumerId"),
        )
        .toList()
        .associate { it.getInternalId("EventGroupId") to it.getInternalId("MeasurementConsumerId") }
    if (measurementConsumerIdsByEventGroupId.isEmpty()) return emptyMap()

    return fillStatementBuilder {
        appendClause(
          "WHERE DataProviderId = @dataProviderId AND EventGroupId IN UNNEST(@eventGroupIds)"
        )
        bind("dataProviderId" to dataProviderId)
        bind("eventGroupIds")
          .toInt64Array(measurementConsumerIdsByEventGroupId.keys.map { it.value })
      }
      .execute(readContext)
      .toList()
      .associateBy {
        HierarchyKey(
          measurementConsumerIdsByEventGroupId.getValue(it.internalEventGroupId),
          it.eventGroup.entityKey,
        )
      }
  }

  /**
   * Reads ACTIVE rows at the child level matching a stored parent prefix or needing a path derived
   * from metadata. The caller checks the exact parent of each candidate.
   */
  suspend fun readHierarchyChildCandidates(
    readContext: AsyncDatabaseClient.ReadContext,
    dataProviderId: InternalId,
    measurementConsumerId: InternalId,
    childType: String,
    parentPaths: List<String>,
  ): List<Result> =
    fillStatementBuilder {
        appendClause(
          """
          WHERE EventGroups.DataProviderId = @dataProviderId
            AND EventGroups.MeasurementConsumerId = @measurementConsumerId
            AND EventGroups.EntityType = @childType
            AND EventGroups.State = @state
            AND (
              EventGroups.EntityPath IS NULL
              OR EXISTS(
                SELECT 1
                FROM UNNEST(@parentPaths) AS parentPath
                WHERE STARTS_WITH(EventGroups.EntityPath, parentPath)
              )
            )
          """
            .trimIndent()
        )
        bind("dataProviderId" to dataProviderId)
        bind("measurementConsumerId" to measurementConsumerId)
        bind("childType").to(childType)
        bind("state").toInt64(EventGroup.State.ACTIVE)
        bind("parentPaths").toStringArray(parentPaths)
      }
      .execute(readContext)
      .toList()

  suspend fun readByCreateRequestIds(
    readContext: AsyncDatabaseClient.ReadContext,
    dataProviderId: InternalId,
    createRequestIds: Collection<String>,
  ): Map<String, Result> {
    return buildMap {
      fillStatementBuilder {
          appendClause(
            """
          WHERE
            DataProviderId = @${Params.DATA_PROVIDER_ID}
            AND CreateRequestId IN UNNEST (@${Params.CREATE_REQUEST_IDS})
          """
              .trimIndent()
          )
          bind(Params.DATA_PROVIDER_ID to dataProviderId)
          bind(Params.CREATE_REQUEST_IDS).toStringArray(createRequestIds)
        }
        .execute(readContext)
        .collect { result ->
          if (!result.createRequestId.isNullOrEmpty()) {
            put(result.createRequestId, result)
          }
        }
    }
  }

  suspend fun readByDataProvider(
    readContext: AsyncDatabaseClient.ReadContext,
    externalDataProviderId: ExternalId,
    externalEventGroupId: ExternalId,
  ): EventGroup? {
    val row =
      readStoredByDataProvider(readContext, externalDataProviderId, externalEventGroupId)
        ?: return null
    return EventGroupHierarchyResolver(readContext).buildEventGroups(listOf(row)).single()
  }

  suspend fun readStoredByDataProvider(
    readContext: AsyncDatabaseClient.ReadContext,
    externalDataProviderId: ExternalId,
    externalEventGroupId: ExternalId,
  ): Result? {
    return fillStatementBuilder {
        appendClause(
          """
          WHERE
            ExternalEventGroupId = @${Params.EXTERNAL_EVENT_GROUP_ID}
            AND ExternalDataProviderId = @${Params.EXTERNAL_DATA_PROVIDER_ID}
          """
            .trimIndent()
        )
        bind(Params.EXTERNAL_EVENT_GROUP_ID to externalEventGroupId)
        bind(Params.EXTERNAL_DATA_PROVIDER_ID to externalDataProviderId)
        appendClause("LIMIT 1")
      }
      .execute(readContext)
      .singleOrNull()
  }

  suspend fun batchReadByExternalIds(
    readContext: AsyncDatabaseClient.ReadContext,
    externalDataProviderId: ExternalId,
    externalEventGroupIds: Collection<ExternalId>,
  ): Map<ExternalId, Result> {
    return buildMap {
      fillStatementBuilder {
          appendClause(
            """
          WHERE ExternalDataProviderId = @${Params.EXTERNAL_DATA_PROVIDER_ID}
            AND ExternalEventGroupId IN UNNEST(@${Params.EXTERNAL_EVENT_GROUP_IDS})
          """
              .trimIndent()
          )
          bind(Params.EXTERNAL_EVENT_GROUP_IDS).toInt64Array(externalEventGroupIds.map { it.value })
          bind(Params.EXTERNAL_DATA_PROVIDER_ID to externalDataProviderId)
        }
        .execute(readContext)
        .collect { put(ExternalId(it.eventGroup.externalEventGroupId), it) }
    }
  }

  /** Reads EventGroups matching exact MeasurementConsumer and EventGroup ID pairs. */
  suspend fun batchReadByMeasurementConsumer(
    readContext: AsyncDatabaseClient.ReadContext,
    keys: Collection<EventGroupKey>,
  ): List<Result> =
    fillStatementBuilder {
        appendClause(
          """
          JOIN UNNEST(@parentKeys) AS requested
            ON requested.ExternalMeasurementConsumerId =
              MeasurementConsumers.ExternalMeasurementConsumerId
            AND requested.ExternalEventGroupId = EventGroups.ExternalEventGroupId
          """
            .trimIndent()
        )
        bind("parentKeys")
          .toStructArray(
            MEASUREMENT_CONSUMER_EVENT_GROUP_KEY_STRUCT,
            keys.map { key ->
              struct {
                set("ExternalMeasurementConsumerId").to(key.externalMeasurementConsumerId)
                set("ExternalEventGroupId").to(key.externalEventGroupId)
              }
            },
          )
      }
      .execute(readContext)
      .toList()

  suspend fun readByMeasurementConsumer(
    readContext: AsyncDatabaseClient.ReadContext,
    externalMeasurementConsumerId: ExternalId,
    externalEventGroupId: ExternalId,
  ): EventGroup? {
    val row =
      readStoredByMeasurementConsumer(
        readContext,
        externalMeasurementConsumerId,
        externalEventGroupId,
      ) ?: return null
    return EventGroupHierarchyResolver(readContext).buildEventGroups(listOf(row)).single()
  }

  suspend fun readStoredByMeasurementConsumer(
    readContext: AsyncDatabaseClient.ReadContext,
    externalMeasurementConsumerId: ExternalId,
    externalEventGroupId: ExternalId,
  ): Result? {
    return fillStatementBuilder {
        appendClause(
          """
        WHERE
          ExternalMeasurementConsumerId = @${Params.EXTERNAL_MEASUREMENT_CONSUMER_ID}
          AND ExternalEventGroupId = @${Params.EXTERNAL_EVENT_GROUP_ID}
        """
            .trimIndent()
        )
        bind(Params.EXTERNAL_MEASUREMENT_CONSUMER_ID to externalMeasurementConsumerId)
        bind(Params.EXTERNAL_EVENT_GROUP_ID to externalEventGroupId)
        appendClause("LIMIT 1")
      }
      .execute(readContext)
      .singleOrNull()
  }

  override suspend fun translate(struct: Struct): Result =
    Result(
      readFields(struct),
      InternalId(struct.getLong("EventGroupId")),
      InternalId(struct.getLong("DataProviderId")),
      InternalId(struct.getLong("MeasurementConsumerId")),
      if (struct.isNull("CreateRequestId")) null else struct.getString("CreateRequestId"),
      struct.getBoolean("IsLeaf"),
    )

  private fun readFields(struct: Struct): Fields {
    val state: EventGroup.State = struct.getProtoEnum("State", EventGroup.State::forNumber)
    val deleted = state == EventGroup.State.DELETED
    val dataAvailabilityStartTime: CloudTimestamp? =
      struct.getNullableTimestamp("DataAvailabilityStartTime")
    val dataAvailabilityEndTime: CloudTimestamp? =
      struct.getNullableTimestamp("DataAvailabilityEndTime")

    return Fields(
      externalEventGroupId = struct.getLong("ExternalEventGroupId"),
      externalDataProviderId = struct.getLong("ExternalDataProviderId"),
      externalMeasurementConsumerId = struct.getLong("ExternalMeasurementConsumerId"),
      createTime = struct.getTimestamp("CreateTime").toProto(),
      updateTime = struct.getTimestamp("UpdateTime").toProto(),
      state = state,
      entityKey =
        entityKey {
          entityType = struct.getString("EntityType")
          if (!struct.isNull("EntityId")) {
            entityId = struct.getString("EntityId")
          }
        },
      entityPath =
        if (struct.isNull("EntityPath")) emptyList()
        else EntityPaths.decode(struct.getString("EntityPath")),
      providedEventGroupId =
        if (deleted || struct.isNull("ProvidedEventGroupId")) ""
        else struct.getString("ProvidedEventGroupId"),
      mediaTypes =
        if (deleted) emptyList() else struct.getProtoEnumList("MediaTypes", MediaType::forNumber),
      dataAvailabilityInterval =
        if (deleted || dataAvailabilityStartTime == null) null
        else
          interval {
            startTime = dataAvailabilityStartTime.toProto()
            if (dataAvailabilityEndTime != null) {
              endTime = dataAvailabilityEndTime.toProto()
            }
          },
      details =
        if (deleted || struct.isNull("EventGroupDetails")) null
        else struct.getProtoMessage("EventGroupDetails", EventGroupDetails.getDefaultInstance()),
      entityMetadata =
        if (deleted || struct.isNull("EntityMetadata")) null
        else struct.getProtoMessage("EntityMetadata", ProtobufStruct.getDefaultInstance()),
      aggregatedActivities =
        if (!deleted && view == EventGroup.View.WITH_ACTIVITY_SUMMARY)
          buildAggregatedActivities(struct)
        else emptyList(),
    )
  }

  private fun buildAggregatedActivities(struct: Struct): List<EventGroup.AggregatedActivity> {
    if (struct.isNull("EventGroupActivities")) {
      return emptyList()
    }
    val activityDates: List<LocalDate> =
      struct.getDateList("EventGroupActivities").map {
        LocalDate.of(it.year, it.month, it.dayOfMonth)
      }

    if (activityDates.isEmpty()) {
      return emptyList()
    }

    val aggregatedActivities: List<EventGroup.AggregatedActivity> = buildList {
      var intervalStart: LocalDate = activityDates.first()
      var intervalEnd: LocalDate = activityDates.first()

      for (date in activityDates.drop(1)) {
        if (ChronoUnit.DAYS.between(intervalEnd, date) == 1L) {
          intervalEnd = date
        } else {
          add(
            aggregatedActivity {
              interval = dateInterval {
                startDate = intervalStart.toProtoDate()
                endDate = intervalEnd.toProtoDate()
              }
            }
          )
          intervalStart = date
          intervalEnd = date
        }
      }

      add(
        aggregatedActivity {
          interval = dateInterval {
            startDate = intervalStart.toProtoDate()
            endDate = intervalEnd.toProtoDate()
          }
        }
      )
    }

    return aggregatedActivities
  }

  companion object {
    private const val HIERARCHY_BATCH_SIZE = 100

    private val MEASUREMENT_CONSUMER_EVENT_GROUP_KEY_STRUCT =
      Type.struct(
        Type.StructField.of("ExternalMeasurementConsumerId", Type.int64()),
        Type.StructField.of("ExternalEventGroupId", Type.int64()),
      )

    /** Reads the resources selected by a sharded update-time page. */
    fun usingUpdateTimePage(view: EventGroup.View, pageSql: String): EventGroupReader =
      EventGroupReader(view, Index.NONE, pageSql)

    /** Returns a reader using the index ordered by DataProviderId and ExternalEventGroupId. */
    fun usingExternalIdIndex(view: EventGroup.View): EventGroupReader =
      EventGroupReader(view, Index.EXTERNAL_ID, null)

    /** Reads rows with a stored path using the subtree or direct-child index. */
    fun usingHierarchyIndex(view: EventGroup.View, directChildren: Boolean): EventGroupReader =
      EventGroupReader(
        view,
        if (directChildren) Index.ENTITY_TYPE_PATH else Index.ENTITY_PATH,
        null,
      )

    private fun baseSql(index: Index) =
      """
      SELECT
        EventGroups.EventGroupId,
        EventGroups.ExternalEventGroupId,
        EventGroups.MeasurementConsumerId,
        EventGroups.CreateRequestId,
        EventGroups.DataProviderId,
        EventGroups.ProvidedEventGroupId,
        EventGroups.CreateTime,
        EventGroups.UpdateTime,
        EventGroups.DataAvailabilityStartTime,
        EventGroups.DataAvailabilityEndTime,
        EventGroups.EventGroupDetails,
        EventGroups.EntityType,
        EventGroups.EntityId,
        EventGroups.EntityMetadata,
        EventGroups.EntityPath,
        EventGroups.IsLeaf,
        MeasurementConsumers.ExternalMeasurementConsumerId,
        DataProviders.ExternalDataProviderId,
        EventGroups.State,
        ARRAY(
          SELECT MediaType
          FROM EventGroupMediaTypes
          WHERE
            EventGroupMediaTypes.DataProviderId = EventGroups.DataProviderId
            AND EventGroupMediaTypes.EventGroupId = EventGroups.EventGroupId
        ) AS MediaTypes
      FROM
        EventGroups${index.sql}
        JOIN DataProviders USING (DataProviderId)
        JOIN MeasurementConsumers USING (MeasurementConsumerId)
      """
        .trimIndent()

    private fun withActivitySummaryViewSql(index: Index) =
      """
      SELECT
        EventGroups.EventGroupId,
        EventGroups.ExternalEventGroupId,
        EventGroups.MeasurementConsumerId,
        EventGroups.CreateRequestId,
        EventGroups.DataProviderId,
        EventGroups.ProvidedEventGroupId,
        EventGroups.CreateTime,
        EventGroups.UpdateTime,
        EventGroups.DataAvailabilityStartTime,
        EventGroups.DataAvailabilityEndTime,
        EventGroups.EventGroupDetails,
        EventGroups.EntityType,
        EventGroups.EntityId,
        EventGroups.EntityMetadata,
        EventGroups.EntityPath,
        EventGroups.IsLeaf,
        MeasurementConsumers.ExternalMeasurementConsumerId,
        DataProviders.ExternalDataProviderId,
        EventGroups.State,
        ARRAY(
          SELECT MediaType
          FROM EventGroupMediaTypes
          WHERE
            EventGroupMediaTypes.DataProviderId = EventGroups.DataProviderId
            AND EventGroupMediaTypes.EventGroupId = EventGroups.EventGroupId
        ) AS MediaTypes,
        ARRAY(
          SELECT ActivityDate
          FROM EventGroupActivities
          WHERE EventGroupActivities.DataProviderId = EventGroups.DataProviderId
            AND EventGroupActivities.EventGroupId = EventGroups.EventGroupId
          ORDER BY ActivityDate
        ) AS EventGroupActivities
      FROM
        EventGroups${index.sql}
        JOIN DataProviders USING (DataProviderId)
        JOIN MeasurementConsumers USING (MeasurementConsumerId)
      """
        .trimIndent()

    private fun getSql(view: EventGroup.View, index: Index): String {
      return if (view == EventGroup.View.WITH_ACTIVITY_SUMMARY) {
        withActivitySummaryViewSql(index)
      } else {
        baseSql(index)
      }
    }

    suspend fun readEventGroupId(
      readContext: AsyncDatabaseClient.ReadContext,
      dataProviderId: InternalId,
      externalEventGroupId: ExternalId,
    ): InternalId? {
      val column = "EventGroupId"
      val row: Struct =
        readContext.readRowUsingIndex(
          "EventGroups",
          "EventGroupsByExternalId",
          Key.of(dataProviderId.value, externalEventGroupId.value),
          column,
        ) ?: return null

      return row.getInternalId(column)
    }

    private object Params {
      const val EXTERNAL_DATA_PROVIDER_ID = "externalDataProviderId"
      const val EXTERNAL_MEASUREMENT_CONSUMER_ID = "externalMeasurementConsumerId"
      const val EXTERNAL_EVENT_GROUP_ID = "externalEventGroupId"
      const val EXTERNAL_EVENT_GROUP_IDS = "externalEventGroupIds"
      const val DATA_PROVIDER_ID = "dataProviderId"
      const val CREATE_REQUEST_ID = "createRequestId"
      const val CREATE_REQUEST_IDS = "createRequestIds"
    }
  }
}
