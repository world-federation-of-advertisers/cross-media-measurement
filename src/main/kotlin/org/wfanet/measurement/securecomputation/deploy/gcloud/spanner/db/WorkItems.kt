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

package org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db

import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import com.google.protobuf.Any
import java.time.Instant
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.singleOrNullIfEmpty
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.common.toInstant
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.securecomputation.controlplane.ListWorkItemsPageToken
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem
import org.wfanet.measurement.internal.securecomputation.controlplane.workItem
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping
import org.wfanet.measurement.securecomputation.service.internal.QueueNotFoundForWorkItem
import org.wfanet.measurement.securecomputation.service.internal.WorkItemNotFoundException

data class QueueWorkItemState(val queueId: Long, val state: WorkItem.State, val count: Long)

data class QueueWorkItemSnapshot<T>(val readTime: Instant, val rows: T)

/** Reads counts for the configured queues, including retained terminal WorkItems. */
suspend fun AsyncDatabaseClient.readQueueWorkItemStates(
  queueIds: List<Long>
): QueueWorkItemSnapshot<List<QueueWorkItemState>> {
  require(queueIds.isNotEmpty())
  return singleUseReadOnlyTransaction().use { transaction ->
    val rows =
      transaction
        .executeQuery(
          statement(
            """
        SELECT QueueId, State, COUNT(*) AS ItemCount
        FROM WorkItems
        WHERE QueueId IN UNNEST(@queueIds) AND State IN UNNEST(@states)
        GROUP BY QueueId, State
        """
              .trimIndent()
          ) {
            bind("queueIds").toInt64Array(queueIds)
            bind("states")
              .toInt64Array(
                listOf(
                    WorkItem.State.QUEUED_VALUE,
                    WorkItem.State.RUNNING_VALUE,
                    WorkItem.State.FAILED_VALUE,
                    WorkItem.State.SUCCEEDED_VALUE,
                  )
                  .map(Int::toLong)
              )
          },
          Options.tag("action=readQueueWorkItemStates"),
          Options.priority(Options.RpcPriority.LOW),
        )
        .map { row ->
          QueueWorkItemState(
            row.getLong("QueueId"),
            checkNotNull(WorkItem.State.forNumber(row.getLong("State").toInt())),
            row.getLong("ItemCount"),
          )
        }
        .toList()
    QueueWorkItemSnapshot(transaction.readTimestamp.toInstant(), rows)
  }
}

/** Reads the earliest creation time in each active state per queue. */
suspend fun AsyncDatabaseClient.readQueueOldestActiveWorkItems(
  queueIds: List<Long>
): QueueWorkItemSnapshot<Map<Long, Instant>> {
  require(queueIds.isNotEmpty())
  return singleUseReadOnlyTransaction().use { transaction ->
    val rows =
      transaction
        .executeQuery(
          statement(
            """
            SELECT q AS QueueId, MIN(first_time) AS OldestCreateTime
            FROM UNNEST(@queueIds) AS q
            CROSS JOIN UNNEST([@queuedState, @runningState]) AS s
            CROSS JOIN UNNEST(ARRAY(
              SELECT w.CreateTime
              FROM WorkItems@{FORCE_INDEX=WorkItemsByQueueStateCreateTime} AS w
              WHERE w.QueueId = q AND w.State = s
              ORDER BY w.CreateTime LIMIT 1
            )) AS first_time
            GROUP BY q
            """
              .trimIndent()
          ) {
            bind("queueIds").toInt64Array(queueIds)
            bind("queuedState").to(WorkItem.State.QUEUED.number.toLong())
            bind("runningState").to(WorkItem.State.RUNNING.number.toLong())
          },
          Options.tag("action=readQueueOldestActiveWorkItems"),
          Options.priority(Options.RpcPriority.LOW),
        )
        .map { row -> row.getLong("QueueId") to row.getTimestamp("OldestCreateTime").toInstant() }
        .toList()
        .toMap()
    QueueWorkItemSnapshot(transaction.readTimestamp.toInstant(), rows)
  }
}

data class WorkItemResult(
  val workItemId: Long,
  val workItem: WorkItem,
  val publicationScheduledGeneration: Long?,
  val sourceObject: WorkItemSourceObject?,
)

data class WorkItemSourceObject(
  val dataPath: String,
  val generation: Long,
  val createTime: Instant,
)

private const val INITIAL_WORK_ITEM_GENERATION = 1L

/** @return whether a [WorkItem] with the specified [workItemId] exists. */
suspend fun AsyncDatabaseClient.ReadContext.workItemIdExists(workItemId: Long): Boolean {
  return readRow("WorkItems", Key.of(workItemId), listOf("WorkItemId")) != null
}

/**
 * Buffers an update mutation for the WorkItems table. Set as FAILED all the child WorkItemAttempts.
 *
 * @return the updated `WorkItem.State`.
 */
fun AsyncDatabaseClient.TransactionContext.failWorkItem(workItemId: Long): WorkItem.State {
  val state = WorkItem.State.FAILED
  bufferUpdateMutation("WorkItems") {
    set("WorkItemId").to(workItemId)
    set("State").to(state)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
  deleteWorkItemPublication(workItemId)
  return state
}

/** Buffers the state and outbox mutations needed to retry a failed WorkItem immediately. */
suspend fun AsyncDatabaseClient.TransactionContext.retryWorkItem(
  workItemId: Long,
  generation: Long,
): WorkItem.State {
  return retryWorkItem(workItemId, generation, Instant.now())
}

/**
 * Buffers the state and outbox mutations needed to retry a failed WorkItem at [nextAttemptTime].
 */
suspend fun AsyncDatabaseClient.TransactionContext.retryWorkItem(
  workItemId: Long,
  generation: Long,
  nextAttemptTime: Instant,
): WorkItem.State {
  val state = WorkItem.State.QUEUED
  val nextGeneration = generation + 1L
  bufferUpdateMutation("WorkItems") {
    set("WorkItemId").to(workItemId)
    set("State").to(state)
    set("Generation").to(nextGeneration)
    set("PublicationScheduledGeneration").to(nextGeneration)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
  scheduleWorkItemPublication(workItemId, nextAttemptTime)
  return state
}

/**
 * Buffers an insert mutation for the WorkItems table.
 *
 * @return the resulting `State` of the `WorkItem` after insertion.
 */
fun AsyncDatabaseClient.TransactionContext.insertWorkItem(
  workItemId: Long,
  workItemResourceId: String,
  queueId: Long,
  workItemParams: Any,
  serializationKey: String,
  sourceObject: WorkItemSourceObject? = null,
  state: WorkItem.State = WorkItem.State.QUEUED,
): WorkItem.State {
  bufferInsertMutation("WorkItems") {
    set("WorkItemId").to(workItemId)
    set("WorkItemResourceId").to(workItemResourceId)
    set("QueueId").to(queueId)
    set("State").to(state)
    set("Generation").to(INITIAL_WORK_ITEM_GENERATION)
    if (state == WorkItem.State.QUEUED) {
      set("PublicationScheduledGeneration").to(INITIAL_WORK_ITEM_GENERATION)
    }
    set("WorkItemParams").to(workItemParams)
    if (serializationKey.isNotEmpty()) {
      set("SerializationKey").to(serializationKey)
    }
    if (sourceObject != null) {
      set("SourceDataPath").to(sourceObject.dataPath)
      set("SourceObjectGeneration").to(sourceObject.generation)
      set("SourceObjectCreateTime").to(sourceObject.createTime.toGcloudTimestamp())
    }
    set("CreateTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
  return state
}

/**
 * Supersedes queued older versions of [sourceObject].
 *
 * @return whether [sourceObject] is the newest known version and should be published.
 */
suspend fun AsyncDatabaseClient.TransactionContext.prepareSourceObjectWorkItem(
  queueId: Long,
  sourceObject: WorkItemSourceObject,
): Boolean {
  val rows =
    executeQuery(
        statement(
          """
          SELECT WorkItemId, State, SourceObjectGeneration, SourceObjectCreateTime
          FROM WorkItems@{
            FORCE_INDEX=WorkItemsBySourceObject,
            spanner_emulator.disable_query_null_filtered_index_check=true
          }
          WHERE QueueId = @queueId
            AND SourceDataPath = @sourceDataPath
            AND SourceObjectCreateTime IS NOT NULL
            AND SourceObjectGeneration IS NOT NULL
          ORDER BY SourceObjectCreateTime DESC, SourceObjectGeneration DESC, WorkItemId DESC
          """
            .trimIndent()
        ) {
          bind("queueId").to(queueId)
          bind("sourceDataPath").to(sourceObject.dataPath)
        },
        Options.tag("action=prepareSourceObjectWorkItem"),
      )
      .toList()

  if (rows.any { it.isSameOrNewerThan(sourceObject) }) {
    return false
  }

  for (row in rows) {
    if (WorkItem.State.forNumber(row.getLong("State").toInt()) != WorkItem.State.QUEUED) {
      continue
    }
    val workItemId = row.getLong("WorkItemId")
    bufferUpdateMutation("WorkItems") {
      set("WorkItemId").to(workItemId)
      set("State").to(WorkItem.State.SUCCEEDED)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }
    deleteWorkItemPublication(workItemId)
  }
  return true
}

private fun Struct.isSameOrNewerThan(sourceObject: WorkItemSourceObject): Boolean {
  val createTimeComparison =
    getTimestamp("SourceObjectCreateTime").toInstant().compareTo(sourceObject.createTime)
  return createTimeComparison > 0 ||
    createTimeComparison == 0 && getLong("SourceObjectGeneration") >= sourceObject.generation
}

/** Ensures that [workItemId] has an outbox row for [generation]. */
suspend fun AsyncDatabaseClient.TransactionContext.scheduleWorkItemPublicationIfNeeded(
  workItemId: Long,
  generation: Long,
  publicationScheduledGeneration: Long?,
): Boolean {
  if (publicationScheduledGeneration == generation) {
    return false
  }
  if (!workItemPublicationExists(workItemId)) {
    insertWorkItemPublication(workItemId)
  }
  bufferUpdateMutation("WorkItems") {
    set("WorkItemId").to(workItemId)
    set("PublicationScheduledGeneration").to(generation)
  }
  return true
}

/** Repairs legacy QUEUED WorkItems which were not transactionally added to the outbox. */
suspend fun AsyncDatabaseClient.TransactionContext.reconcileWorkItemPublications(limit: Int): Int {
  val rows =
    executeQuery(
        statement(
          """
          SELECT WorkItemId, COALESCE(Generation, @initialGeneration) AS EffectiveGeneration,
            PublicationScheduledGeneration
          FROM WorkItems@{FORCE_INDEX=WorkItemsByPublicationScheduling}
          WHERE State = @queuedState
            AND (
              PublicationScheduledGeneration IS NULL
              OR PublicationScheduledGeneration != COALESCE(Generation, @initialGeneration)
            )
          ORDER BY PublicationScheduledGeneration ASC, WorkItemId ASC
          LIMIT @limit
          """
            .trimIndent()
        ) {
          bind("initialGeneration").to(INITIAL_WORK_ITEM_GENERATION)
          bind("queuedState").to(WorkItem.State.QUEUED.number.toLong())
          bind("limit").to(limit.toLong())
        },
        Options.tag("action=reconcileWorkItemPublications"),
      )
      .toList()
  for (row in rows) {
    scheduleWorkItemPublicationIfNeeded(
      workItemId = row.getLong("WorkItemId"),
      generation = row.getLong("EffectiveGeneration"),
      publicationScheduledGeneration =
        if (row.isNull("PublicationScheduledGeneration")) {
          null
        } else {
          row.getLong("PublicationScheduledGeneration")
        },
    )
  }
  return rows.size
}

/**
 * Reads a [WorkItem] by its [workItemResourceId].
 *
 * @throws WorkItemNotFoundException
 * @throws QueueNotFoundForWorkItem
 */
suspend fun AsyncDatabaseClient.ReadContext.getWorkItemByResourceId(
  queueMapping: QueueMapping,
  workItemResourceId: String,
): WorkItemResult {
  val sql = buildString {
    appendLine(WorkItems.BASE_SQL)
    appendLine("WHERE WorkItemResourceId = @workItemResourceId")
  }
  val row: Struct =
    executeQuery(
        statement(sql) { bind("workItemResourceId").to(workItemResourceId) },
        Options.tag("action=getWorkItemByResourceId"),
      )
      .singleOrNullIfEmpty() ?: throw WorkItemNotFoundException(workItemResourceId)

  val queueId = row.getLong("QueueId")
  val queue =
    queueMapping.getQueueById(queueId) ?: throw QueueNotFoundForWorkItem(workItemResourceId)

  return WorkItems.buildWorkItemResult(row, queue)
}

/**
 * Reads [WorkItem]s ordered by create time and resource ID.
 *
 * @throws QueueNotFoundForWorkItem
 */
fun AsyncDatabaseClient.ReadContext.readWorkItems(
  queueMapping: QueueMapping,
  limit: Int,
  after: ListWorkItemsPageToken.After? = null,
  queueIds: Collection<Long> = emptyList(),
  states: Collection<WorkItem.State> = emptyList(),
  excludeTerminal: Boolean = false,
): Flow<WorkItemResult> {
  val conditions = buildList {
    if (after != null) {
      add(
        "((CreateTime > @createTime) OR (CreateTime = @createTime AND WorkItemResourceId > @afterWorkItemResourceId))"
      )
    }
    if (queueIds.isNotEmpty()) {
      add("QueueId IN UNNEST(@queueIds)")
    }
    if (states.isNotEmpty()) {
      add("State IN UNNEST(@states)")
    }
    if (excludeTerminal) {
      add("State NOT IN UNNEST(@terminalStates)")
    }
  }
  val sql = buildString {
    appendLine(WorkItems.BASE_SQL)
    if (conditions.isNotEmpty()) {
      appendLine("WHERE " + conditions.joinToString(" AND "))
    }
    appendLine("ORDER BY CreateTime ASC, WorkItemResourceId ASC")
    appendLine("LIMIT @limit")
  }
  val query =
    statement(sql) {
      if (after != null) {
        bind("afterWorkItemResourceId").to(after.workItemResourceId)
        bind("createTime").to(after.createdAfter.toGcloudTimestamp())
      }
      if (queueIds.isNotEmpty()) {
        bind("queueIds").toInt64Array(queueIds.toList())
      }
      if (states.isNotEmpty()) {
        bind("states").toInt64Array(states.map { it.number.toLong() })
      }
      if (excludeTerminal) {
        bind("terminalStates")
          .toInt64Array(
            listOf(WorkItem.State.SUCCEEDED.number.toLong(), WorkItem.State.FAILED.number.toLong())
          )
      }
      bind("limit").to(limit.toLong())
    }

  return executeQuery(query, Options.tag("action=readWorkItems")).map { row ->
    val queueId = row.getLong("QueueId")
    val queue =
      queueMapping.getQueueById(queueId)
        ?: throw QueueNotFoundForWorkItem(row.getString("WorkItemResourceId"))

    WorkItems.buildWorkItemResult(row, queue)
  }
}

internal object WorkItems {
  val BASE_SQL =
    """
    SELECT
      WorkItemId,
      WorkItemResourceId,
      QueueId,
      State,
      WorkItemParams,
      SerializationKey,
      SourceDataPath,
      SourceObjectGeneration,
      SourceObjectCreateTime,
      Generation,
      PublicationScheduledGeneration,
      CreateTime,
      UpdateTime,
    FROM
      WorkItems
    """
      .trimIndent()

  fun buildWorkItemResult(row: Struct, queue: QueueMapping.Queue): WorkItemResult {
    return WorkItemResult(
      row.getLong("WorkItemId"),
      workItem {
        workItemResourceId = row.getString("WorkItemResourceId")
        queueResourceId = queue.queueResourceId
        state = row.getProtoEnum("State", WorkItem.State::forNumber)
        workItemParams = row.getProtoMessage("WorkItemParams", Any.getDefaultInstance())
        if (!row.isNull("SerializationKey")) {
          serializationKey = row.getString("SerializationKey")
        }
        generation =
          if (row.isNull("Generation")) {
            INITIAL_WORK_ITEM_GENERATION
          } else {
            row.getLong("Generation")
          }
        createTime = row.getTimestamp("CreateTime").toProto()
        updateTime = row.getTimestamp("UpdateTime").toProto()
      },
      if (row.isNull("PublicationScheduledGeneration")) {
        null
      } else {
        row.getLong("PublicationScheduledGeneration")
      },
      if (
        row.isNull("SourceDataPath") ||
          row.isNull("SourceObjectGeneration") ||
          row.isNull("SourceObjectCreateTime")
      ) {
        null
      } else {
        WorkItemSourceObject(
          row.getString("SourceDataPath"),
          row.getLong("SourceObjectGeneration"),
          row.getTimestamp("SourceObjectCreateTime").toInstant(),
        )
      },
    )
  }
}
