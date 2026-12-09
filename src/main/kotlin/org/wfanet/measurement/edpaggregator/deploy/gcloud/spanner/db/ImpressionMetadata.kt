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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db

import com.google.cloud.spanner.Key
import com.google.cloud.spanner.KeySet
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Type
import com.google.cloud.spanner.Value
import com.google.type.Interval
import com.google.type.interval
import io.grpc.Status
import java.util.UUID
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.api.ETags
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.common.singleOrNullIfEmpty
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.service.internal.ImpressionMetadataAlreadyExistsException
import org.wfanet.measurement.edpaggregator.service.internal.ImpressionMetadataNotFoundException
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.gcloud.spanner.struct
import org.wfanet.measurement.internal.edpaggregator.CreateImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.EntityKey
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadata
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataState as State
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataPageToken
import org.wfanet.measurement.internal.edpaggregator.ListImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.UpdateImpressionMetadataRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.entityKey
import org.wfanet.measurement.internal.edpaggregator.impressionMetadata

private const val IMPRESSION_METADATA_RESOURCE_ID_PREFIX = "imp"
private const val MAX_ENTITY_KEY_MUTATION_WEIGHT = 7_000

private fun requireEntityKeyMutationBudget(entityKeyWeight: Int) {
  if (entityKeyWeight > MAX_ENTITY_KEY_MUTATION_WEIGHT) {
    throw Status.RESOURCE_EXHAUSTED.withDescription(
        "ImpressionMetadata batch expands to $entityKeyWeight entity-key rows; " +
          "maximum supported weight is $MAX_ENTITY_KEY_MUTATION_WEIGHT"
      )
      .asRuntimeException()
  }
}

// Struct shape for binding the ImpressionMetadataEntityKeys filter as an array parameter.
private val ENTITY_KEY_FILTER_STRUCT: Type =
  Type.struct(
    Type.StructField.of("EntityType", Type.string()),
    Type.StructField.of("EntityId", Type.string()),
  )

data class ImpressionMetadataResult(
  val impressionMetadata: ImpressionMetadata,
  val impressionMetadataId: Long,
)

data class ModelLineBoundResult(val cmmsModelLine: String, val bound: Interval)

/** Returns whether the [ImpressionMetadata] with the specified [impressionMetadataId] exists. */
suspend fun AsyncDatabaseClient.ReadContext.impressionMetadataExists(
  dataProviderResourceId: String,
  impressionMetadataId: Long,
): Boolean {
  return readRow(
    "ImpressionMetadata",
    Key.of(dataProviderResourceId, impressionMetadataId),
    listOf("ImpressionMetadataId"),
  ) != null
}

/**
 * Reads a [ImpressionMetadata] by its public resource ID.
 *
 * @return the [ImpressionMetadataResult]
 * @throws ImpressionMetadataNotFoundException
 */
suspend fun AsyncDatabaseClient.ReadContext.getImpressionMetadataByResourceId(
  dataProviderResourceId: String,
  impressionMetadataResourceId: String,
): ImpressionMetadataResult {
  val sql = buildString {
    appendLine(ImpressionMetadataEntity.BASE_SQL)
    appendLine(
      """
      WHERE ImpressionMetadata.DataProviderResourceId = @dataProviderResourceId
      AND ImpressionMetadata.ImpressionMetadataResourceId = @impressionMetadataResourceId
      """
        .trimIndent()
    )
  }

  val row: Struct =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("impressionMetadataResourceId").to(impressionMetadataResourceId)
        }
      )
      .singleOrNullIfEmpty()
      ?: throw ImpressionMetadataNotFoundException(
        dataProviderResourceId,
        impressionMetadataResourceId,
      )

  return ImpressionMetadataEntity.buildImpressionMetadataResult(row)
}

/**
 * Reads multiple [ImpressionMetadata] entities by their public resource IDs.
 *
 * @returns a list of [ImpressionMetadataResult]s for the found entities
 */
suspend fun AsyncDatabaseClient.ReadContext.getImpressionMetadataByResourceIds(
  dataProviderResourceId: String,
  impressionMetadataResourceIds: List<String>,
): Map<String, ImpressionMetadataResult> {
  val sql = buildString {
    appendLine(ImpressionMetadataEntity.BASE_SQL)
    appendLine(
      """
      WHERE ImpressionMetadata.DataProviderResourceId = @dataProviderResourceId
      AND ImpressionMetadata.ImpressionMetadataResourceId IN UNNEST(@impressionMetadataResourceIds)
      """
        .trimIndent()
    )
  }

  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("impressionMetadataResourceIds").toStringArray(impressionMetadataResourceIds)
    }

  return buildMap {
    executeQuery(query, Options.tag("action=getImpressionMetadataByResourceIds")).collect { row ->
      val result = ImpressionMetadataEntity.buildImpressionMetadataResult(row)
      put(row.getString("ImpressionMetadataResourceId"), result)
    }
  }
}

/**
 * Finds existing [ImpressionMetadata] for a list of create requests.
 *
 * @param dataProviderResourceId the resource ID of the parent DataProvider
 * @return a [Map] of create request ID to [ImpressionMetadataResult]
 */
suspend fun AsyncDatabaseClient.ReadContext.findExistingImpressionMetadataByCreateRequestIds(
  dataProviderResourceId: String,
  requestIds: List<String>,
): Map<String, ImpressionMetadataResult> {
  val sql = buildString {
    appendLine(ImpressionMetadataEntity.BASE_SQL)
    appendLine(
      """
      WHERE ImpressionMetadata.DataProviderResourceId = @dataProviderResourceId
        AND ImpressionMetadata.CreateRequestId IS NOT NULL
        AND ImpressionMetadata.CreateRequestId IN UNNEST(@createRequestIds)
      """
        .trimIndent()
    )
  }

  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("createRequestIds").toStringArray(requestIds)
    }

  return buildMap {
    executeQuery(query, Options.tag("action=findExistingImpressionMetadataByCreateRequestIds"))
      .collect { row ->
        val result = ImpressionMetadataEntity.buildImpressionMetadataResult(row)
        put(row.getString("CreateRequestId"), result)
      }
  }
}

/**
 * Finds existing [ImpressionMetadata] for a list of update request IDs.
 *
 * @param dataProviderResourceId the resource ID of the parent DataProvider
 * @return a [Map] of update request ID to [ImpressionMetadataResult]
 */
suspend fun AsyncDatabaseClient.ReadContext.findExistingImpressionMetadataByUpdateRequestIds(
  dataProviderResourceId: String,
  requestIds: List<String>,
): Map<String, ImpressionMetadataResult> {
  val sql = buildString {
    appendLine(ImpressionMetadataEntity.BASE_SQL)
    appendLine(
      """
      WHERE ImpressionMetadata.DataProviderResourceId = @dataProviderResourceId
        AND ImpressionMetadata.UpdateRequestId IS NOT NULL
        AND ImpressionMetadata.UpdateRequestId IN UNNEST(@updateRequestIds)
      """
        .trimIndent()
    )
  }

  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("updateRequestIds").toStringArray(requestIds)
    }

  return buildMap {
    executeQuery(query, Options.tag("action=findExistingImpressionMetadataByUpdateRequestIds"))
      .collect { row ->
        val result = ImpressionMetadataEntity.buildImpressionMetadataResult(row)
        put(row.getString("UpdateRequestId"), result)
      }
  }
}

/**
 * Finds existing [ImpressionMetadata] for a list of blob URIs.
 *
 * @param dataProviderResourceId the resource ID of the parent DataProvider
 * @param blobUris the list of blob URIs to check
 * @return a [Map] of blob URI to [ImpressionMetadataResult]
 */
suspend fun AsyncDatabaseClient.ReadContext.findExistingImpressionMetadataByBlobUris(
  dataProviderResourceId: String,
  blobUris: List<String>,
): Map<String, ImpressionMetadataResult> {
  val sql = buildString {
    appendLine(ImpressionMetadataEntity.BASE_SQL)
    appendLine(
      """
      WHERE ImpressionMetadata.DataProviderResourceId = @dataProviderResourceId
        AND ImpressionMetadata.BlobUri IN UNNEST(@blobUris)
      """
        .trimIndent()
    )
  }

  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("blobUris").toStringArray(blobUris)
    }

  return executeQuery(query, Options.tag("action=findExistingImpressionMetadataByBlobUris"))
    .map { ImpressionMetadataEntity.buildImpressionMetadataResult(it) }
    .toList()
    .associateBy { it.impressionMetadata.blobUri }
}

/** Buffers an insert mutation for a [ImpressionMetadata] row. */
fun AsyncDatabaseClient.TransactionContext.insertImpressionMetadata(
  impressionMetadataId: Long,
  impressionMetadata: ImpressionMetadata,
  createRequestId: String,
) {
  bufferInsertMutation("ImpressionMetadata") {
    set("DataProviderResourceId").to(impressionMetadata.dataProviderResourceId)
    set("ImpressionMetadataId").to(impressionMetadataId)
    set("ImpressionMetadataResourceId").to(impressionMetadata.impressionMetadataResourceId)
    if (createRequestId.isNotEmpty()) {
      set("CreateRequestId").to(createRequestId)
    }
    set("BlobUri").to(impressionMetadata.blobUri)
    set("BlobTypeUrl").to(impressionMetadata.blobTypeUrl)
    set("EventGroupReferenceId").to(impressionMetadata.eventGroupReferenceId)
    set("CmmsModelLine").to(impressionMetadata.cmmsModelLine)
    if (impressionMetadata.rawImpressionUploadResourceId.isNotEmpty()) {
      set("RawImpressionUploadResourceId").to(impressionMetadata.rawImpressionUploadResourceId)
    }
    if (impressionMetadata.outputDoneBlobGeneration != 0L) {
      set("OutputDoneBlobGeneration").to(impressionMetadata.outputDoneBlobGeneration)
    }
    set("MetadataBlobGeneration")
      .to(
        if (impressionMetadata.metadataBlobGeneration == 0L) Value.int64(null)
        else Value.int64(impressionMetadata.metadataBlobGeneration)
      )
    set("ImpressionsBlobGeneration")
      .to(
        if (impressionMetadata.impressionsBlobGeneration == 0L) Value.int64(null)
        else Value.int64(impressionMetadata.impressionsBlobGeneration)
      )
    set("IntervalStartTime").to(impressionMetadata.interval.startTime.toGcloudTimestamp())
    set("IntervalEndTime").to(impressionMetadata.interval.endTime.toGcloudTimestamp())
    set("State").to(impressionMetadata.state)
    set("CreateTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }

  for (entityKey in impressionMetadata.entityKeysList) {
    insertImpressionMetadataEntityKey(
      impressionMetadata.dataProviderResourceId,
      impressionMetadataId,
      entityKey,
    )
  }
}

/** Buffers an insert mutation for a single [ImpressionMetadataEntityKeys] row. */
private fun AsyncDatabaseClient.TransactionContext.insertImpressionMetadataEntityKey(
  dataProviderResourceId: String,
  impressionMetadataId: Long,
  entityKey: EntityKey,
) {
  bufferInsertMutation("ImpressionMetadataEntityKeys") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("ImpressionMetadataId").to(impressionMetadataId)
    set("EntityType").to(entityKey.entityType)
    set("EntityId").to(entityKey.entityId)
  }
}

/**
 * Buffers a batch of [ImpressionMetadata] to be inserted in a single transaction.
 *
 * This will check for existence prior to insertion. If an entity with the same create_request_id
 * already exists, it will be returned instead.
 *
 * For newly-created entities, the `create_time`, `update_time`, and "etag" fields will not be set
 * in the returned [ImpressionMetadata]. The caller is responsible for populating these from the
 * commit timestamp.
 *
 * @return a list of [ImpressionMetadata], containing both the newly created and existing entities.
 */
suspend fun AsyncDatabaseClient.TransactionContext.batchCreateImpressionMetadata(
  requests: List<CreateImpressionMetadataRequest>
): List<ImpressionMetadata> {
  if (requests.isEmpty()) {
    return emptyList()
  }

  val dataProviderResourceId = requests.first().impressionMetadata.dataProviderResourceId

  val existingRequestIdToImpressionMetadata: Map<String, ImpressionMetadataResult> =
    findExistingImpressionMetadataByCreateRequestIds(
      dataProviderResourceId,
      requests.map { it.requestId },
    )

  val existingBlobUriToImpressionMetadata: Map<String, ImpressionMetadataResult> =
    findExistingImpressionMetadataByBlobUris(
      dataProviderResourceId,
      requests.map { it.impressionMetadata.blobUri },
    )

  val newRequests =
    requests.filter { !existingRequestIdToImpressionMetadata.containsKey(it.requestId) }
  requireEntityKeyMutationBudget(newRequests.sumOf { it.impressionMetadata.entityKeysCount })

  val creations: List<ImpressionMetadata> =
    newRequests.map { request ->
      if (existingBlobUriToImpressionMetadata.containsKey(request.impressionMetadata.blobUri)) {
        throw ImpressionMetadataAlreadyExistsException(request.impressionMetadata.blobUri)
          .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
      }

      val impressionMetadataId =
        IdGenerator.Default.generateNewId { id ->
          impressionMetadataExists(request.impressionMetadata.dataProviderResourceId, id)
        }

      val impressionMetadataResourceId =
        request.impressionMetadata.impressionMetadataResourceId.ifBlank {
          "$IMPRESSION_METADATA_RESOURCE_ID_PREFIX-${UUID.randomUUID()}"
        }

      val created =
        request.impressionMetadata.copy {
          this.impressionMetadataResourceId = impressionMetadataResourceId
          state = State.IMPRESSION_METADATA_STATE_ACTIVE
        }

      insertImpressionMetadata(impressionMetadataId, created, request.requestId)
      created
    }

  val newCreationIterator = creations.iterator()

  return requests.map {
    existingRequestIdToImpressionMetadata[it.requestId]?.impressionMetadata
      ?: newCreationIterator.next()
  }
}

/** Buffers an update to a [ImpressionMetadata] row's state and related fields. */
fun AsyncDatabaseClient.TransactionContext.updateImpressionMetadataState(
  dataProviderResourceId: String,
  impressionMetadataId: Long,
  state: State,
) {
  bufferUpdateMutation("ImpressionMetadata") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("ImpressionMetadataId").to(impressionMetadataId)
    set("State").to(state)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/**
 * Reads [ImpressionMetadata] ordered by blob URI for prefix pagination, or by resource ID
 * otherwise.
 */
fun AsyncDatabaseClient.ReadContext.readImpressionMetadata(
  dataProviderResourceId: String,
  filter: ListImpressionMetadataRequest.Filter,
  limit: Int,
  includeEntityKeys: Boolean,
  after: ListImpressionMetadataPageToken.After? = null,
): Flow<ImpressionMetadataResult> {
  val entityKeyFilter: List<EntityKey> =
    filter.entityKeysList.distinctBy { it.entityType to it.entityId }
  val paginateByBlobUri =
    filter.blobUriPrefix.isNotEmpty() && (after == null || after.blobUri.isNotEmpty())

  // Force indexes for the read shapes they are designed for. Prefix queries use BlobUri ordering
  // so each page can continue the same index range scan rather than repeatedly sorting matches.
  val tableIndexDirective =
    when {
      filter.rawImpressionUploadResourceId.isNotEmpty() ->
        "@{FORCE_INDEX=${ImpressionMetadataEntity.RAW_IMPRESSION_UPLOAD_INDEX}, " +
          "spanner_emulator.disable_query_null_filtered_index_check=true}"
      paginateByBlobUri -> "@{FORCE_INDEX=${ImpressionMetadataEntity.BLOB_URI_PREFIX_INDEX}}"
      filter.cmmsModelLine.isNotEmpty() && filter.eventGroupReferenceIdsList.isNotEmpty() ->
        "@{FORCE_INDEX=${ImpressionMetadataEntity.LIST_FILTER_INDEX}}"
      else -> ""
    }
  // Preserve selective metadata lookups for upload, prefix, reference IDs, and exact blob URIs.
  val filterFromEntityKeys =
    entityKeyFilter.isNotEmpty() && tableIndexDirective.isEmpty() && filter.blobUrisList.isEmpty()

  val sql = buildString {
    appendLine(
      ImpressionMetadataEntity.baseSql(tableIndexDirective, includeEntityKeys, filterFromEntityKeys)
    )

    val conjuncts =
      mutableListOf("ImpressionMetadata.DataProviderResourceId = @dataProviderResourceId")

    if (filter.state != State.IMPRESSION_METADATA_STATE_UNSPECIFIED) {
      conjuncts.add("ImpressionMetadata.State = @state")
    }

    if (filter.cmmsModelLine.isNotEmpty()) {
      conjuncts.add("ImpressionMetadata.CmmsModelLine = @cmmsModelLine")
    }

    if (filter.eventGroupReferenceIdsList.isNotEmpty()) {
      conjuncts.add("ImpressionMetadata.EventGroupReferenceId IN UNNEST(@eventGroupReferenceIds)")
    }

    if (filter.hasIntervalOverlaps()) {
      conjuncts.add(
        "ImpressionMetadata.IntervalStartTime < @intervalOverlapsEndTime AND ImpressionMetadata.IntervalEndTime > @intervalOverlapsStartTime"
      )
    }

    if (filter.blobUriPrefix.isNotEmpty()) {
      conjuncts.add("STARTS_WITH(ImpressionMetadata.BlobUri, @blobUriPrefix)")
    }

    if (filter.blobUrisList.isNotEmpty()) {
      conjuncts.add("ImpressionMetadata.BlobUri IN UNNEST(@blobUris)")
    }

    if (filter.rawImpressionUploadResourceId.isNotEmpty()) {
      conjuncts.add(
        "ImpressionMetadata.RawImpressionUploadResourceId = @rawImpressionUploadResourceId"
      )
    }

    if (entityKeyFilter.isNotEmpty() && !filterFromEntityKeys) {
      conjuncts.add(
        """
        EXISTS (
          SELECT 1
          FROM ImpressionMetadataEntityKeys
          WHERE ImpressionMetadataEntityKeys.DataProviderResourceId = ImpressionMetadata.DataProviderResourceId
            AND ImpressionMetadataEntityKeys.ImpressionMetadataId = ImpressionMetadata.ImpressionMetadataId
            AND EXISTS (
              SELECT 1 FROM UNNEST(@entityKeyFilter) AS f
              WHERE f.EntityType = ImpressionMetadataEntityKeys.EntityType
                AND f.EntityId = ImpressionMetadataEntityKeys.EntityId
            )
        )
        """
          .trimIndent()
      )
    }

    if (after != null) {
      if (paginateByBlobUri) {
        conjuncts.add("ImpressionMetadata.BlobUri > @afterBlobUri")
      } else {
        conjuncts.add(
          "ImpressionMetadata.ImpressionMetadataResourceId > @afterImpressionMetadataResourceId"
        )
      }
    }

    appendLine("WHERE " + conjuncts.joinToString(" AND "))
    if (paginateByBlobUri) {
      appendLine("ORDER BY ImpressionMetadata.BlobUri ASC")
    } else {
      appendLine("ORDER BY ImpressionMetadata.ImpressionMetadataResourceId ASC")
    }
    appendLine("LIMIT @limit")
  }

  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("limit").to(limit.toLong())

      if (filter.state != State.IMPRESSION_METADATA_STATE_UNSPECIFIED) {
        bind("state").to(filter.state.number.toLong())
      }

      if (filter.cmmsModelLine.isNotEmpty()) {
        bind("cmmsModelLine").to(filter.cmmsModelLine)
      }

      if (filter.eventGroupReferenceIdsList.isNotEmpty()) {
        bind("eventGroupReferenceIds").toStringArray(filter.eventGroupReferenceIdsList)
      }

      if (filter.hasIntervalOverlaps()) {
        bind("intervalOverlapsStartTime").to(filter.intervalOverlaps.startTime.toGcloudTimestamp())
        bind("intervalOverlapsEndTime").to(filter.intervalOverlaps.endTime.toGcloudTimestamp())
      }

      if (filter.blobUriPrefix.isNotEmpty()) {
        bind("blobUriPrefix").to(filter.blobUriPrefix)
      }

      if (filter.blobUrisList.isNotEmpty()) {
        bind("blobUris").toStringArray(filter.blobUrisList)
      }

      if (filter.rawImpressionUploadResourceId.isNotEmpty()) {
        bind("rawImpressionUploadResourceId").to(filter.rawImpressionUploadResourceId)
      }

      if (entityKeyFilter.isNotEmpty()) {
        bind("entityKeyFilter")
          .toStructArray(
            ENTITY_KEY_FILTER_STRUCT,
            entityKeyFilter.map { ek ->
              struct {
                set("EntityType").to(ek.entityType)
                set("EntityId").to(ek.entityId)
              }
            },
          )
      }

      if (after != null) {
        if (paginateByBlobUri) {
          bind("afterBlobUri").to(after.blobUri)
        } else {
          bind("afterImpressionMetadataResourceId").to(after.impressionMetadataResourceId)
        }
      }
    }

  return executeQuery(query, Options.tag("action=readImpressionMetadata")).map { row ->
    ImpressionMetadataEntity.buildImpressionMetadataResult(row)
  }
}

suspend fun AsyncDatabaseClient.ReadContext.readModelLinesBounds(
  dataProviderResourceId: String
): List<ModelLineBoundResult> {
  val sql =
    """
      SELECT
        DataProviderResourceId,
        CmmsModelLine,
        MIN(IntervalStartTime) AS StartTime,
        MAX(IntervalEndTime) AS EndTime
      FROM
        ImpressionMetadata
      WHERE
        DataProviderResourceId = @dataProviderResourceId
        AND State = @state
      GROUP BY
        DataProviderResourceId,
        CmmsModelLine
    """
      .trimIndent()
  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("state").to(State.IMPRESSION_METADATA_STATE_ACTIVE.number.toLong())
    }
  return executeQuery(query, Options.tag("action=readModelLinesBounds"))
    .map { row ->
      ModelLineBoundResult(
        row.getString("CmmsModelLine"),
        interval {
          startTime = row.getTimestamp("StartTime").toProto()
          endTime = row.getTimestamp("EndTime").toProto()
        },
      )
    }
    .toList()
}

/** Deletes all [ImpressionMetadataEntityKeys] rows for the given ImpressionMetadata. */
private fun AsyncDatabaseClient.TransactionContext.deleteImpressionMetadataEntityKeys(
  dataProviderResourceId: String,
  impressionMetadataId: Long,
) {
  buffer(
    Mutation.delete(
      "ImpressionMetadataEntityKeys",
      KeySet.prefixRange(Key.of(dataProviderResourceId, impressionMetadataId)),
    )
  )
}

/**
 * Buffers an update mutation for mutable fields on an [ImpressionMetadata] row, and replaces all
 * associated entity keys.
 */
private fun AsyncDatabaseClient.TransactionContext.updateImpressionMetadataFields(
  dataProviderResourceId: String,
  impressionMetadataId: Long,
  impressionMetadata: ImpressionMetadata,
  updateRequestId: String,
) {
  bufferUpdateMutation("ImpressionMetadata") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("ImpressionMetadataId").to(impressionMetadataId)
    set("EventGroupReferenceId").to(impressionMetadata.eventGroupReferenceId)
    set("CmmsModelLine").to(impressionMetadata.cmmsModelLine)
    set("RawImpressionUploadResourceId")
      .to(
        if (impressionMetadata.rawImpressionUploadResourceId.isEmpty()) {
          Value.string(null)
        } else {
          Value.string(impressionMetadata.rawImpressionUploadResourceId)
        }
      )
    set("OutputDoneBlobGeneration")
      .to(
        if (impressionMetadata.outputDoneBlobGeneration == 0L) {
          Value.int64(null)
        } else {
          Value.int64(impressionMetadata.outputDoneBlobGeneration)
        }
      )
    set("MetadataBlobGeneration")
      .to(
        if (impressionMetadata.metadataBlobGeneration == 0L) Value.int64(null)
        else Value.int64(impressionMetadata.metadataBlobGeneration)
      )
    set("ImpressionsBlobGeneration")
      .to(
        if (impressionMetadata.impressionsBlobGeneration == 0L) Value.int64(null)
        else Value.int64(impressionMetadata.impressionsBlobGeneration)
      )
    set("IntervalStartTime").to(impressionMetadata.interval.startTime.toGcloudTimestamp())
    set("IntervalEndTime").to(impressionMetadata.interval.endTime.toGcloudTimestamp())
    if (updateRequestId.isNotEmpty()) {
      set("UpdateRequestId").to(updateRequestId)
    }
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }

  // Replace entity keys: delete all existing rows, then insert the new set.
  deleteImpressionMetadataEntityKeys(dataProviderResourceId, impressionMetadataId)

  for (entityKey in impressionMetadata.entityKeysList) {
    insertImpressionMetadataEntityKey(dataProviderResourceId, impressionMetadataId, entityKey)
  }
}

/**
 * Buffers a batch of [ImpressionMetadata] to be updated in a single transaction.
 *
 * For each request:
 * - If a request with the same `request_id` was already processed, the previously stored result is
 *   returned (idempotency).
 * - The resource is looked up by `impression_metadata_resource_id`.
 * - If the resource exists, its mutable fields and entity keys are replaced.
 * - If the resource does not exist, [ImpressionMetadataNotFoundException] is thrown.
 *
 * @return a list of [ImpressionMetadata], in the same order as the requests.
 */
suspend fun AsyncDatabaseClient.TransactionContext.batchUpdateImpressionMetadata(
  requests: List<UpdateImpressionMetadataRequest>
): List<ImpressionMetadata> {
  if (requests.isEmpty()) {
    return emptyList()
  }

  val dataProviderResourceId = requests.first().impressionMetadata.dataProviderResourceId

  val requestIds = requests.map { it.requestId }
  val existingByRequestId: Map<String, ImpressionMetadataResult> =
    findExistingImpressionMetadataByUpdateRequestIds(dataProviderResourceId, requestIds)

  val resourceIds = requests.map { it.impressionMetadata.impressionMetadataResourceId }
  val existingByResourceId: Map<String, ImpressionMetadataResult> =
    getImpressionMetadataByResourceIds(dataProviderResourceId, resourceIds)

  requireEntityKeyMutationBudget(
    requests
      .filter { !existingByRequestId.containsKey(it.requestId) }
      .sumOf { request ->
        val existing = existingByResourceId[request.impressionMetadata.impressionMetadataResourceId]
        (existing?.impressionMetadata?.entityKeysCount ?: 0) +
          request.impressionMetadata.entityKeysCount
      }
  )

  return requests.map { request ->
    // 1. Idempotency: same request_id → return previous result
    val byRequestId = existingByRequestId[request.requestId]
    if (byRequestId != null) {
      return@map byRequestId.impressionMetadata
    }

    // 2. Look up by resource ID
    val resourceId = request.impressionMetadata.impressionMetadataResourceId
    val existing =
      existingByResourceId[resourceId]
        ?: throw ImpressionMetadataNotFoundException(dataProviderResourceId, resourceId)
          .asStatusRuntimeException(Status.Code.NOT_FOUND)

    // 3. Update mutable fields
    updateImpressionMetadataFields(
      dataProviderResourceId,
      existing.impressionMetadataId,
      request.impressionMetadata,
      request.requestId,
    )
    request.impressionMetadata.copy {
      impressionMetadataResourceId = existing.impressionMetadata.impressionMetadataResourceId
      state = existing.impressionMetadata.state
      createTime = existing.impressionMetadata.createTime
    }
  }
}

private object ImpressionMetadataEntity {
  /** Spanner index that backs source-upload lookups. */
  const val RAW_IMPRESSION_UPLOAD_INDEX = "ImpressionMetadataByRawImpressionUpload"

  /** Spanner index that backs BlobUri prefix scans. */
  const val BLOB_URI_PREFIX_INDEX = "ImpressionMetadataByBlobUriPrefix"

  /** Spanner index that backs the list-filter/pagination read shape. */
  const val LIST_FILTER_INDEX = "ImpressionMetadataByListFilterAndPagination"

  /**
   * Builds the base SELECT.
   *
   * @param tableIndexDirective optional Spanner index directive (e.g.
   *   `@{FORCE_INDEX=ImpressionMetadataByListFilterAndPagination}`) placed immediately after the
   *   `ImpressionMetadata` table reference. Empty by default so the optimizer chooses the index;
   *   other read shapes (by resource id, by blob URI, by create request id) rely on that to keep
   *   using their own indexes.
   */
  fun baseSql(
    tableIndexDirective: String,
    includeEntityKeys: Boolean,
    filterFromEntityKeys: Boolean = false,
  ): String {
    val entityKeysSql =
      if (includeEntityKeys) {
        """
        ARRAY(
          SELECT AS STRUCT
            ImpressionMetadataEntityKeys.EntityType,
            ImpressionMetadataEntityKeys.EntityId
          FROM ImpressionMetadataEntityKeys
          WHERE ImpressionMetadataEntityKeys.DataProviderResourceId = ImpressionMetadata.DataProviderResourceId
            AND ImpressionMetadataEntityKeys.ImpressionMetadataId = ImpressionMetadata.ImpressionMetadataId
          ORDER BY ImpressionMetadataEntityKeys.EntityType, ImpressionMetadataEntityKeys.EntityId
        )
        """
          .trimIndent()
      } else {
        "ARRAY<STRUCT<EntityType STRING, EntityId STRING>>[]"
      }
    val fromSql =
      if (filterFromEntityKeys) {
        // Seek each requested key, deduplicate blobs, then read parents by primary key.
        """
        (
          SELECT DISTINCT EntityKeys.DataProviderResourceId, EntityKeys.ImpressionMetadataId
          FROM UNNEST(@entityKeyFilter) AS RequestedKey
          JOIN @{JOIN_METHOD=APPLY_JOIN, FORCE_JOIN_ORDER=TRUE}
            ImpressionMetadataEntityKeys@{FORCE_INDEX=ImpressionMetadataEntityKeysByTypeAndId} AS EntityKeys
          ON EntityKeys.DataProviderResourceId = @dataProviderResourceId
            AND EntityKeys.EntityType = RequestedKey.EntityType
            AND EntityKeys.EntityId = RequestedKey.EntityId
        ) AS MatchingMetadata
        JOIN @{JOIN_METHOD=APPLY_JOIN, FORCE_JOIN_ORDER=TRUE} ImpressionMetadata
        ON ImpressionMetadata.DataProviderResourceId = MatchingMetadata.DataProviderResourceId
          AND ImpressionMetadata.ImpressionMetadataId = MatchingMetadata.ImpressionMetadataId
        """
          .trimIndent()
      } else {
        "ImpressionMetadata$tableIndexDirective"
      }
    return """
    SELECT
      ImpressionMetadata.DataProviderResourceId,
      ImpressionMetadata.ImpressionMetadataId,
      ImpressionMetadata.ImpressionMetadataResourceId,
      ImpressionMetadata.CreateRequestId,
      ImpressionMetadata.UpdateRequestId,
      ImpressionMetadata.BlobUri,
      ImpressionMetadata.BlobTypeUrl,
      ImpressionMetadata.EventGroupReferenceId,
      ImpressionMetadata.CmmsModelLine,
      ImpressionMetadata.RawImpressionUploadResourceId,
      ImpressionMetadata.OutputDoneBlobGeneration,
      ImpressionMetadata.MetadataBlobGeneration,
      ImpressionMetadata.ImpressionsBlobGeneration,
      ImpressionMetadata.IntervalStartTime,
      ImpressionMetadata.IntervalEndTime,
      ImpressionMetadata.State,
      ImpressionMetadata.CreateTime,
      ImpressionMetadata.UpdateTime,
      $entityKeysSql AS EntityKeys,
    FROM
      $fromSql
    """
      .trimIndent()
  }

  /** Base SELECT with no index directive; the optimizer chooses the index. */
  val BASE_SQL = baseSql(tableIndexDirective = "", includeEntityKeys = true)

  fun buildImpressionMetadataResult(struct: Struct): ImpressionMetadataResult {
    return ImpressionMetadataResult(
      impressionMetadata {
        dataProviderResourceId = struct.getString("DataProviderResourceId")
        impressionMetadataResourceId = struct.getString("ImpressionMetadataResourceId")
        blobUri = struct.getString("BlobUri")
        blobTypeUrl = struct.getString("BlobTypeUrl")
        eventGroupReferenceId = struct.getString("EventGroupReferenceId")
        cmmsModelLine = struct.getString("CmmsModelLine")
        if (!struct.isNull("RawImpressionUploadResourceId")) {
          rawImpressionUploadResourceId = struct.getString("RawImpressionUploadResourceId")
        }
        if (!struct.isNull("OutputDoneBlobGeneration")) {
          outputDoneBlobGeneration = struct.getLong("OutputDoneBlobGeneration")
        }
        if (!struct.isNull("MetadataBlobGeneration")) {
          metadataBlobGeneration = struct.getLong("MetadataBlobGeneration")
        }
        if (!struct.isNull("ImpressionsBlobGeneration")) {
          impressionsBlobGeneration = struct.getLong("ImpressionsBlobGeneration")
        }
        interval =
          Interval.newBuilder()
            .setStartTime(struct.getTimestamp("IntervalStartTime").toProto())
            .setEndTime(struct.getTimestamp("IntervalEndTime").toProto())
            .build()
        state = struct.getProtoEnum("State", State::forNumber)
        createTime = struct.getTimestamp("CreateTime").toProto()
        updateTime = struct.getTimestamp("UpdateTime").toProto()
        etag = ETags.computeETag(updateTime.toInstant())
        entityKeys +=
          struct.getStructList("EntityKeys").map { ekStruct ->
            entityKey {
              entityType = ekStruct.getString("EntityType")
              entityId = ekStruct.getString("EntityId")
            }
          }
      },
      struct.getLong("ImpressionMetadataId"),
    )
  }
}
