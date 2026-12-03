// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db

import com.google.cloud.Timestamp as CloudTimestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import com.google.protobuf.Timestamp
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import org.wfanet.measurement.common.api.ETags
import org.wfanet.measurement.common.singleOrNullIfEmpty
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadNotFoundException
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsPageToken
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadsRequest
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUpload

data class RawImpressionUploadResult(
  val rawImpressionUpload: RawImpressionUpload,
  val rawImpressionUploadId: Long,
  val markRegistrationCompleteRequestId: String,
  val oldestSourceBlobCreateTime: CloudTimestamp?,
) {
  fun isHeldForImpressionDeletion(cutoff: CloudTimestamp?): Boolean =
    cutoff != null && (oldestSourceBlobCreateTime == null || oldestSourceBlobCreateTime <= cutoff)

  fun withImpressionDeletionHold(cutoff: CloudTimestamp?): RawImpressionUpload =
    rawImpressionUpload.copy {
      heldForImpressionDeletion = isHeldForImpressionDeletion(cutoff)
    }
}

/** Reads the active deletion slot and timestamp in the caller's transaction. */
suspend fun AsyncDatabaseClient.ReadContext.getImpressionDeletionCutoff(
  dataProviderResourceId: String,
): CloudTimestamp? {
  val sql =
    """
    SELECT deletion.CreateTime
    FROM ActiveImpressionDeletions AS active
    JOIN ImpressionDeletions AS deletion
      USING (DataProviderResourceId, ImpressionDeletionResourceId)
    WHERE active.DataProviderResourceId = @dataProviderResourceId
    """
      .trimIndent()
  return executeQuery(
      statement(sql) { bind("dataProviderResourceId").to(dataProviderResourceId) },
    )
    .singleOrNullIfEmpty()
    ?.getTimestamp("CreateTime")
}

/** Reads a [RawImpressionUpload] by its resource IDs. */
suspend fun AsyncDatabaseClient.ReadContext.getRawImpressionUploadByResourceId(
  dataProviderResourceId: String,
  rawImpressionUploadResourceId: String,
): RawImpressionUploadResult {
  val sql: String =
    """
    SELECT
      DataProviderResourceId,
      RawImpressionUploadId,
      RawImpressionUploadResourceId,
      DoneBlobUri,
      DoneBlobGeneration,
      DoneBlobCreateTime,
      ReplacesRawImpressionUploadResourceId,
      RegistrationComplete,
      EvictionOperationId,
      ProcessingDeferred,
      CorrectionCandidateId,
      MarkRegistrationCompleteRequestId,
      OldestSourceBlobCreateTime,
      State,
      CreateTime,
      UpdateTime,
    FROM
      RawImpressionUpload
    WHERE
      DataProviderResourceId = @dataProviderResourceId
      AND RawImpressionUploadResourceId = @rawImpressionUploadResourceId
    """
      .trimIndent()

  val row: Struct =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("rawImpressionUploadResourceId").to(rawImpressionUploadResourceId)
        }
      )
      .singleOrNullIfEmpty()
      ?: throw RawImpressionUploadNotFoundException(
        dataProviderResourceId,
        rawImpressionUploadResourceId,
      )

  return buildRawImpressionUploadResult(row)
}

/** Finds an existing [RawImpressionUpload] by request ID for idempotency. */
suspend fun AsyncDatabaseClient.ReadContext.findUploadByCreateRequestId(
  dataProviderResourceId: String,
  requestId: String,
): RawImpressionUploadResult? {
  if (requestId.isEmpty()) return null

  val sql: String =
    """
    SELECT
      DataProviderResourceId,
      RawImpressionUploadId,
      RawImpressionUploadResourceId,
      DoneBlobUri,
      DoneBlobGeneration,
      DoneBlobCreateTime,
      ReplacesRawImpressionUploadResourceId,
      RegistrationComplete,
      EvictionOperationId,
      ProcessingDeferred,
      CorrectionCandidateId,
      MarkRegistrationCompleteRequestId,
      OldestSourceBlobCreateTime,
      State,
      CreateTime,
      UpdateTime,
    FROM
      RawImpressionUpload
    WHERE
      DataProviderResourceId = @dataProviderResourceId
      AND CreateRequestId = @createRequestId
    """
      .trimIndent()

  val row: Struct =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("createRequestId").to(requestId)
        }
      )
      .singleOrNullIfEmpty() ?: return null

  return buildRawImpressionUploadResult(row)
}

/** Finds an upload whose registration was completed using [requestId]. */
suspend fun AsyncDatabaseClient.ReadContext.findUploadByMarkRegistrationCompleteRequestId(
  dataProviderResourceId: String,
  requestId: String,
): RawImpressionUploadResult? {
  val sql: String =
    """
    SELECT
      DataProviderResourceId,
      RawImpressionUploadId,
      RawImpressionUploadResourceId,
      DoneBlobUri,
      DoneBlobGeneration,
      DoneBlobCreateTime,
      ReplacesRawImpressionUploadResourceId,
      RegistrationComplete,
      EvictionOperationId,
      ProcessingDeferred,
      CorrectionCandidateId,
      MarkRegistrationCompleteRequestId,
      OldestSourceBlobCreateTime,
      State,
      CreateTime,
      UpdateTime,
    FROM RawImpressionUpload@{
      FORCE_INDEX=RawImpressionUploadByMarkRegistrationCompleteRequestId,
      spanner_emulator.disable_query_null_filtered_index_check=true
    }
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND MarkRegistrationCompleteRequestId = @requestId
    """
      .trimIndent()

  val row =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("requestId").to(requestId)
        }
      )
      .singleOrNullIfEmpty() ?: return null
  return buildRawImpressionUploadResult(row)
}

/** Finds the latest registered version for a done-blob path. */
suspend fun AsyncDatabaseClient.ReadContext.findLatestUploadByDoneBlobUri(
  dataProviderResourceId: String,
  doneBlobUri: String,
): RawImpressionUploadResult? {
  val generatedSql =
    """
    SELECT
      DataProviderResourceId,
      RawImpressionUploadId,
      RawImpressionUploadResourceId,
      DoneBlobUri,
      DoneBlobGeneration,
      DoneBlobCreateTime,
      ReplacesRawImpressionUploadResourceId,
      RegistrationComplete,
      EvictionOperationId,
      ProcessingDeferred,
      CorrectionCandidateId,
      MarkRegistrationCompleteRequestId,
      OldestSourceBlobCreateTime,
      State,
      CreateTime,
      UpdateTime,
    FROM RawImpressionUpload@{
      FORCE_INDEX=RawImpressionUploadByDoneBlobCreateTime,
      spanner_emulator.disable_query_null_filtered_index_check=true
    }
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND DoneBlobUri = @doneBlobUri
      AND DoneBlobCreateTime IS NOT NULL
    ORDER BY DoneBlobCreateTime DESC, CreateTime DESC, RawImpressionUploadResourceId DESC
    LIMIT 1
    """
      .trimIndent()

  val generatedRow =
    executeQuery(
        statement(generatedSql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("doneBlobUri").to(doneBlobUri)
        }
      )
      .singleOrNullIfEmpty()
  if (generatedRow != null) return buildRawImpressionUploadResult(generatedRow)

  val legacySql =
    """
    SELECT
      DataProviderResourceId,
      RawImpressionUploadId,
      RawImpressionUploadResourceId,
      DoneBlobUri,
      DoneBlobGeneration,
      DoneBlobCreateTime,
      ReplacesRawImpressionUploadResourceId,
      RegistrationComplete,
      EvictionOperationId,
      ProcessingDeferred,
      CorrectionCandidateId,
      MarkRegistrationCompleteRequestId,
      OldestSourceBlobCreateTime,
      State,
      CreateTime,
      UpdateTime,
    FROM RawImpressionUpload
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND DoneBlobUri = @doneBlobUri
      AND DoneBlobCreateTime IS NULL
    ORDER BY CreateTime DESC
    LIMIT 1
    """
      .trimIndent()
  val legacyRow =
    executeQuery(
        statement(legacySql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("doneBlobUri").to(doneBlobUri)
        }
      )
      .singleOrNullIfEmpty() ?: return null
  return buildRawImpressionUploadResult(legacyRow)
}

/** Checks whether an upload with the given internal ID exists. */
suspend fun AsyncDatabaseClient.ReadContext.rawImpressionUploadExists(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
): Boolean {
  return readRow(
    "RawImpressionUpload",
    Key.of(dataProviderResourceId, rawImpressionUploadId),
    listOf("RawImpressionUploadId"),
  ) != null
}

/** Buffers an insert mutation for a [RawImpressionUpload] row. */
fun AsyncDatabaseClient.TransactionContext.insertRawImpressionUpload(
  rawImpressionUploadId: Long,
  dataProviderResourceId: String,
  rawImpressionUploadResourceId: String,
  doneBlobUri: String,
  createRequestId: String,
  state: RawImpressionUploadState,
  doneBlobGeneration: Long,
  doneBlobCreateTime: Timestamp?,
  replacesRawImpressionUploadResourceId: String?,
  evictionOperationId: String? = null,
  processingDeferred: Boolean = false,
  correctionCandidateId: String? = null,
) {
  bufferInsertMutation("RawImpressionUpload") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("RawImpressionUploadResourceId").to(rawImpressionUploadResourceId)
    if (createRequestId.isNotEmpty()) {
      set("CreateRequestId").to(createRequestId)
    }
    set("DoneBlobUri").to(doneBlobUri)
    set("DoneBlobGeneration").to(doneBlobGeneration)
    if (doneBlobCreateTime != null) {
      set("DoneBlobCreateTime").to(doneBlobCreateTime.toGcloudTimestamp())
    }
    if (replacesRawImpressionUploadResourceId != null) {
      set("ReplacesRawImpressionUploadResourceId").to(replacesRawImpressionUploadResourceId)
    }
    if (evictionOperationId != null) {
      set("EvictionOperationId").to(evictionOperationId)
    }
    set("ProcessingDeferred").to(processingDeferred)
    if (correctionCandidateId != null) {
      set("CorrectionCandidateId").to(correctionCandidateId)
    }
    set("RegistrationComplete").to(false)
    set("State").to(state)
    set("CreateTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Reads [RawImpressionUpload] entries ordered by CreateTime then resource ID. */
fun AsyncDatabaseClient.ReadContext.readRawImpressionUploads(
  dataProviderResourceId: String,
  filter: ListRawImpressionUploadsRequest.Filter,
  limit: Int,
  after: ListRawImpressionUploadsPageToken.After? = null,
): Flow<RawImpressionUploadResult> {
  val sql: String = buildString {
    appendLine(
      """
      SELECT
        DataProviderResourceId,
        RawImpressionUploadId,
        RawImpressionUploadResourceId,
        DoneBlobUri,
        DoneBlobGeneration,
        DoneBlobCreateTime,
        ReplacesRawImpressionUploadResourceId,
        RegistrationComplete,
        EvictionOperationId,
        ProcessingDeferred,
        CorrectionCandidateId,
        MarkRegistrationCompleteRequestId,
        OldestSourceBlobCreateTime,
        State,
        CreateTime,
        UpdateTime,
      FROM
        RawImpressionUpload
      """
        .trimIndent()
    )

    val conjuncts: MutableList<String> =
      mutableListOf("DataProviderResourceId = @dataProviderResourceId")

    if (filter.stateInList.isNotEmpty()) {
      conjuncts.add("CAST(State AS INT64) IN UNNEST(@stateIn)")
    }

    if (filter.hasCreateTimeIn()) {
      if (filter.createTimeIn.hasStartTime()) {
        conjuncts.add("CreateTime >= @createTimeStart")
      }
      if (filter.createTimeIn.hasEndTime()) {
        conjuncts.add("CreateTime < @createTimeEnd")
      }
    }

    if (filter.doneBlobUri.isNotEmpty()) {
      conjuncts.add("DoneBlobUri = @doneBlobUri")
    }

    if (after != null) {
      conjuncts.add(
        "((CreateTime > @afterCreateTime) OR (CreateTime = @afterCreateTime AND RawImpressionUploadResourceId > @afterRawImpressionUploadResourceId))"
      )
    }

    appendLine("WHERE " + conjuncts.joinToString(" AND "))
    appendLine("ORDER BY CreateTime ASC, RawImpressionUploadResourceId ASC")
    appendLine("LIMIT @limit")
  }

  val query: Statement =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("limit").to(limit.toLong())

      if (filter.stateInList.isNotEmpty()) {
        bind("stateIn").toInt64Array(filter.stateInList.map { it.number.toLong() })
      }

      if (filter.hasCreateTimeIn()) {
        if (filter.createTimeIn.hasStartTime()) {
          bind("createTimeStart").to(filter.createTimeIn.startTime.toGcloudTimestamp())
        }
        if (filter.createTimeIn.hasEndTime()) {
          bind("createTimeEnd").to(filter.createTimeIn.endTime.toGcloudTimestamp())
        }
      }

      if (filter.doneBlobUri.isNotEmpty()) {
        bind("doneBlobUri").to(filter.doneBlobUri)
      }

      if (after != null) {
        bind("afterRawImpressionUploadResourceId").to(after.rawImpressionUploadResourceId)
        bind("afterCreateTime").to(after.createTime.toGcloudTimestamp())
      }
    }

  return executeQuery(query, Options.tag("action=readRawImpressionUploads")).map { row ->
    buildRawImpressionUploadResult(row)
  }
}

private fun buildRawImpressionUploadResult(struct: Struct): RawImpressionUploadResult {
  return RawImpressionUploadResult(
    rawImpressionUpload {
      dataProviderResourceId = struct.getString("DataProviderResourceId")
      rawImpressionUploadResourceId = struct.getString("RawImpressionUploadResourceId")
      doneBlobUri = struct.getString("DoneBlobUri")
      if (!struct.isNull("DoneBlobGeneration")) {
        doneBlobGeneration = struct.getLong("DoneBlobGeneration")
      }
      if (!struct.isNull("DoneBlobCreateTime")) {
        doneBlobCreateTime = struct.getTimestamp("DoneBlobCreateTime").toProto()
      }
      if (!struct.isNull("ReplacesRawImpressionUploadResourceId")) {
        replacesRawImpressionUploadResourceId =
          struct.getString("ReplacesRawImpressionUploadResourceId")
      }
      registrationComplete = struct.getBoolean("RegistrationComplete")
      if (!struct.isNull("EvictionOperationId")) {
        evictionOperationId = struct.getString("EvictionOperationId")
      }
      processingDeferred = struct.getBoolean("ProcessingDeferred")
      if (!struct.isNull("CorrectionCandidateId")) {
        correctionCandidateId = struct.getString("CorrectionCandidateId")
      }
      state = struct.getProtoEnum("State", RawImpressionUploadState::forNumber)
      createTime = struct.getTimestamp("CreateTime").toProto()
      updateTime = struct.getTimestamp("UpdateTime").toProto()
      etag = ETags.computeETag(updateTime.toInstant())
    },
    struct.getLong("RawImpressionUploadId"),
    if (struct.isNull("MarkRegistrationCompleteRequestId")) {
      ""
    } else {
      struct.getString("MarkRegistrationCompleteRequestId")
    },
    if (struct.isNull("OldestSourceBlobCreateTime")) null
    else struct.getTimestamp("OldestSourceBlobCreateTime"),
  )
}

/** Reads the internal IDs of uploads whose processing is held by an eviction fence. */
fun AsyncDatabaseClient.ReadContext.readProcessingDeferredRawImpressionUploadIds(
  dataProviderResourceId: String
): Flow<Long> {
  val sql =
    """
    SELECT RawImpressionUploadId
    FROM RawImpressionUpload
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND ProcessingDeferred = TRUE
    """
      .trimIndent()
  return executeQuery(
      statement(sql) { bind("dataProviderResourceId").to(dataProviderResourceId) },
      Options.tag("action=readProcessingDeferredRawImpressionUploadIds"),
    )
    .map { it.getLong("RawImpressionUploadId") }
}

/** Reads queued uploads that must be held before an approved correction starts draining. */
fun AsyncDatabaseClient.ReadContext.readDispatchableRawImpressionUploadIds(
  dataProviderResourceId: String
): Flow<Long> {
  val dispatchableStates =
    listOf(
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED,
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE,
    )
  val sql =
    """
    SELECT upload.RawImpressionUploadId
    FROM RawImpressionUpload AS upload
    WHERE upload.DataProviderResourceId = @dataProviderResourceId
      AND upload.ProcessingDeferred = FALSE
      AND CAST(upload.State AS INT64) IN UNNEST(@dispatchableStates)
      AND (
        upload.State = @createdUploadState
        OR EXISTS (
          SELECT 1
          FROM RawImpressionUploadModelLine AS modelLine
          WHERE modelLine.DataProviderResourceId = upload.DataProviderResourceId
            AND modelLine.RawImpressionUploadId = upload.RawImpressionUploadId
            AND modelLine.State = @createdModelLineState
        )
      )
    """
      .trimIndent()
  return executeQuery(
      statement(sql) {
        bind("dataProviderResourceId").to(dataProviderResourceId)
        bind("dispatchableStates").toInt64Array(dispatchableStates.map { it.number.toLong() })
        bind("createdUploadState").to(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED)
        bind("createdModelLineState")
          .to(RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_CREATED)
      },
      Options.tag("action=readDispatchableRawImpressionUploadIds"),
    )
    .map { it.getLong("RawImpressionUploadId") }
}

/** Makes a previously deferred upload eligible for ordered dispatch. */
fun AsyncDatabaseClient.TransactionContext.updateRawImpressionUploadProcessingDeferred(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  processingDeferred: Boolean,
) {
  bufferUpdateMutation("RawImpressionUpload") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("ProcessingDeferred").to(processingDeferred)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Clears the correction-candidate association for an upload. */
fun AsyncDatabaseClient.TransactionContext.clearRawImpressionUploadCorrectionCandidate(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
) {
  bufferUpdateMutation("RawImpressionUpload") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("CorrectionCandidateId").to(null as String?)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Binds a queued correction to the processed lineage captured by its approved plan. */
fun AsyncDatabaseClient.TransactionContext.reparentQuarantinedRawImpressionUpload(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  predecessorResourceId: String,
) {
  bufferUpdateMutation("RawImpressionUpload") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("ReplacesRawImpressionUploadResourceId").to(predecessorResourceId)
  }
}

/** Makes an approved quarantined upload resumable without replacing its persisted files. */
fun AsyncDatabaseClient.TransactionContext.activateQuarantinedRawImpressionUpload(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  evictionOperationId: String,
) {
  bufferUpdateMutation("RawImpressionUpload") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("State").to(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED)
    set("RegistrationComplete").to(false)
    set("EvictionOperationId").to(evictionOperationId)
    set("ProcessingDeferred").to(false)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Marks registration of an upload's children complete. */
suspend fun AsyncDatabaseClient.TransactionContext.updateRawImpressionUploadRegistrationComplete(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  requestId: String,
  state: RawImpressionUploadState? = null,
) {
  val sql =
    """
    SELECT IF(COUNTIF(SourceBlobCreateTime IS NULL) = 0, MIN(SourceBlobCreateTime), NULL)
      AS OldestSourceBlobCreateTime
    FROM RawImpressionUploadFile
    WHERE DataProviderResourceId = @dataProviderResourceId
      AND RawImpressionUploadId = @rawImpressionUploadId
      AND DeleteTime IS NULL
    """
      .trimIndent()
  val times =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("rawImpressionUploadId").to(rawImpressionUploadId)
        },
      )
      .singleOrNullIfEmpty()
  val oldestSourceBlobCreateTime =
    times
      ?.takeUnless { it.isNull("OldestSourceBlobCreateTime") }
      ?.getTimestamp("OldestSourceBlobCreateTime")
  bufferUpdateMutation("RawImpressionUpload") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("RegistrationComplete").to(true)
    set("MarkRegistrationCompleteRequestId").to(requestId)
    set("OldestSourceBlobCreateTime").to(oldestSourceBlobCreateTime)
    if (state != null) {
      set("State").to(state)
    }
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}
