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

import com.google.cloud.Date
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Type
import com.google.cloud.spanner.Value
import com.google.protobuf.Timestamp
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.singleOrNullIfEmpty
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadFileNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadNotFoundException
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.common.toProtoDate
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesPageToken
import org.wfanet.measurement.internal.edpaggregator.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFile
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadFile

/**
 * A [RawImpressionUploadFile] read result together with the internal numeric IDs (surrogate primary
 * keys) of the file and its parent upload.
 */
data class RawImpressionUploadFileResult(
  val rawImpressionUploadFile: RawImpressionUploadFile,
  val rawImpressionUploadId: Long,
  val fileId: Long,
  val createBlobUri: String,
  val createBlobGeneration: Long,
  val createSizeBytes: Long,
)

private const val SELECT_FILE =
  """
  SELECT
    RawImpressionUploadFile.DataProviderResourceId,
    RawImpressionUploadFile.RawImpressionUploadId,
    RawImpressionUploadFile.FileId,
    RawImpressionUploadFile.FileResourceId,
    RawImpressionUploadFile.CreateRequestId,
    RawImpressionUploadFile.BlobUri,
    COALESCE(RawImpressionUploadFile.CreateBlobUri, RawImpressionUploadFile.BlobUri) AS CreateBlobUri,
    RawImpressionUploadFile.BlobGeneration,
    RawImpressionUploadFile.SourceBlobCreateTime,
    RawImpressionUploadFile.ReplacementSourceBlobUri,
    RawImpressionUploadFile.ReplacementSourceBlobGeneration,
    RawImpressionUploadFile.SizeBytes,
    COALESCE(RawImpressionUploadFile.CreateBlobGeneration, RawImpressionUploadFile.BlobGeneration)
      AS CreateBlobGeneration,
    COALESCE(RawImpressionUploadFile.CreateSizeBytes, RawImpressionUploadFile.SizeBytes)
      AS CreateSizeBytes,
    RawImpressionUploadFile.EventDate,
    RawImpressionUploadFile.CreateTime,
    RawImpressionUploadFile.UpdateTime,
    RawImpressionUploadFile.DeleteTime,
    RawImpressionUpload.RawImpressionUploadResourceId,
  """

private const val BASE_SQL =
  """
  $SELECT_FILE
  FROM
    RawImpressionUploadFile
    JOIN RawImpressionUpload USING (DataProviderResourceId, RawImpressionUploadId)
  """

/** Resolves the internal numeric ID of a [RawImpressionUpload] from its resource ID. */
suspend fun AsyncDatabaseClient.ReadContext.getRawImpressionUploadId(
  dataProviderResourceId: String,
  rawImpressionUploadResourceId: String,
): Long {
  val sql: String =
    """
    SELECT RawImpressionUploadId
    FROM RawImpressionUpload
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

  return row.getLong("RawImpressionUploadId")
}

/** Reads a [RawImpressionUploadFile] by its resource IDs. */
suspend fun AsyncDatabaseClient.ReadContext.getRawImpressionUploadFileByResourceId(
  dataProviderResourceId: String,
  rawImpressionUploadResourceId: String,
  fileResourceId: String,
): RawImpressionUploadFileResult {
  val sql: String =
    """
    $BASE_SQL
    WHERE
      RawImpressionUploadFile.DataProviderResourceId = @dataProviderResourceId
      AND RawImpressionUpload.RawImpressionUploadResourceId = @rawImpressionUploadResourceId
      AND RawImpressionUploadFile.FileResourceId = @fileResourceId
    """
      .trimIndent()

  val row: Struct =
    executeQuery(
        statement(sql) {
          bind("dataProviderResourceId").to(dataProviderResourceId)
          bind("rawImpressionUploadResourceId").to(rawImpressionUploadResourceId)
          bind("fileResourceId").to(fileResourceId)
        }
      )
      .singleOrNullIfEmpty()
      ?: throw RawImpressionUploadFileNotFoundException(
        dataProviderResourceId,
        rawImpressionUploadResourceId,
        fileResourceId,
      )

  return buildRawImpressionUploadFileResult(row)
}

/** Finds existing [RawImpressionUploadFile] entries by request IDs for idempotency. */
suspend fun AsyncDatabaseClient.ReadContext.findExistingUploadFilesByRequestIds(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  requestIds: List<String>,
): Map<String, RawImpressionUploadFileResult> {
  if (requestIds.isEmpty()) return emptyMap()

  val sql: String =
    """
    $BASE_SQL
    WHERE
      RawImpressionUploadFile.DataProviderResourceId = @dataProviderResourceId
      AND RawImpressionUploadFile.RawImpressionUploadId = @rawImpressionUploadId
      AND RawImpressionUploadFile.CreateRequestId IN UNNEST(@createRequestIds)
    """
      .trimIndent()

  val query: Statement =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("rawImpressionUploadId").to(rawImpressionUploadId)
      bind("createRequestIds").toStringArray(requestIds)
    }

  return buildMap {
    executeQuery(query, Options.tag("action=findExistingUploadFilesByRequestIds")).collect { row ->
      if (!row.isNull("CreateRequestId")) {
        put(row.getString("CreateRequestId"), buildRawImpressionUploadFileResult(row))
      }
    }
  }
}

/** Reads multiple [RawImpressionUploadFile] entries by their resource IDs. */
suspend fun AsyncDatabaseClient.ReadContext.getUploadFilesByResourceIds(
  dataProviderResourceId: String,
  rawImpressionUploadResourceId: String,
  fileResourceIds: List<String>,
): Map<String, RawImpressionUploadFileResult> {
  if (fileResourceIds.isEmpty()) return emptyMap()

  val sql: String =
    """
    $BASE_SQL
    WHERE
      RawImpressionUploadFile.DataProviderResourceId = @dataProviderResourceId
      AND RawImpressionUpload.RawImpressionUploadResourceId = @rawImpressionUploadResourceId
      AND RawImpressionUploadFile.FileResourceId IN UNNEST(@fileResourceIds)
    """
      .trimIndent()

  val query: Statement =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("rawImpressionUploadResourceId").to(rawImpressionUploadResourceId)
      bind("fileResourceIds").toStringArray(fileResourceIds)
    }

  return buildMap {
    executeQuery(query, Options.tag("action=getUploadFilesByResourceIds")).collect { row ->
      put(row.getString("FileResourceId"), buildRawImpressionUploadFileResult(row))
    }
  }
}

/** Finds server-owned replacement proofs for exact versions retained by upload healing. */
suspend fun AsyncDatabaseClient.ReadContext.findRetainedReplacementFiles(
  provider: String,
  doneBlobUri: String,
  files: List<RawImpressionUploadFile>,
): List<RawImpressionUploadFile> {
  if (files.isEmpty()) return emptyList()
  val versionType =
    Type.struct(
      Type.StructField.of("Uri", Type.string()),
      Type.StructField.of("Generation", Type.int64()),
    )
  return executeQuery(
      statement(
        """
        $BASE_SQL
        JOIN UNNEST(@versions) AS version ON RawImpressionUploadFile.BlobUri = version.Uri
          AND RawImpressionUploadFile.BlobGeneration = version.Generation
        WHERE RawImpressionUploadFile.DataProviderResourceId = @provider
          AND RawImpressionUpload.DoneBlobUri = @doneBlobUri
          AND RawImpressionUploadFile.DeleteTime IS NULL
          AND RawImpressionUploadFile.ReplacementSourceBlobUri IS NOT NULL
        """
          .trimIndent()
      ) {
        bind("provider").to(provider)
        bind("doneBlobUri").to(doneBlobUri)
        bind("versions")
          .toStructArray(
            versionType,
            files.map { file ->
              Struct.newBuilder()
                .set("Uri")
                .to(file.blobUri)
                .set("Generation")
                .to(file.blobGeneration)
                .build()
            },
          )
      }
    )
    .map { buildRawImpressionUploadFileResult(it).rawImpressionUploadFile }
    .toList()
}

/** Checks whether an upload file with the given numeric ID exists. */
suspend fun AsyncDatabaseClient.ReadContext.rawImpressionUploadFileExists(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  fileId: Long,
): Boolean {
  return readRow(
    "RawImpressionUploadFile",
    Key.of(dataProviderResourceId, rawImpressionUploadId, fileId),
    listOf("FileId"),
  ) != null
}

/** Buffers an insert mutation for a [RawImpressionUploadFile] row. */
fun AsyncDatabaseClient.TransactionContext.insertRawImpressionUploadFile(
  fileId: Long,
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  fileResourceId: String,
  blobUri: String,
  sizeBytes: Long,
  eventDate: com.google.type.Date,
  createRequestId: String,
  blobGeneration: Long,
  sourceBlobCreateTime: Timestamp?,
  replacementSource: RawImpressionUploadFile.ReplacementSource? = null,
) {
  bufferInsertMutation("RawImpressionUploadFile") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("FileId").to(fileId)
    set("FileResourceId").to(fileResourceId)
    set("CreateRequestId").to(createRequestId)
    set("BlobUri").to(blobUri)
    set("BlobGeneration").to(blobGeneration)
    set("SourceBlobCreateTime").to(sourceBlobCreateTime?.toGcloudTimestamp())
    if (replacementSource != null) {
      set("ReplacementSourceBlobUri").to(replacementSource.blobUri)
      set("ReplacementSourceBlobGeneration").to(replacementSource.blobGeneration)
    }
    set("SizeBytes").to(sizeBytes)
    set("EventDate").to(eventDate.toCloudDate())
    set("CreateTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/** Soft-deletes a [RawImpressionUploadFile] by setting DeleteTime. */
fun AsyncDatabaseClient.TransactionContext.softDeleteRawImpressionUploadFile(
  dataProviderResourceId: String,
  rawImpressionUploadId: Long,
  fileId: Long,
) {
  bufferUpdateMutation("RawImpressionUploadFile") {
    set("DataProviderResourceId").to(dataProviderResourceId)
    set("RawImpressionUploadId").to(rawImpressionUploadId)
    set("FileId").to(fileId)
    set("DeleteTime").to(Value.COMMIT_TIMESTAMP)
    set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
  }
}

/**
 * Reads [RawImpressionUploadFile] entries ordered by CreateTime, RawImpressionUploadResourceId and
 * FileResourceId.
 *
 * When [rawImpressionUploadResourceId] is empty, files across all uploads for the DataProvider are
 * returned (AIP-159 wildcard).
 */
fun AsyncDatabaseClient.ReadContext.readRawImpressionUploadFiles(
  dataProviderResourceId: String,
  rawImpressionUploadResourceId: String,
  filter: ListRawImpressionUploadFilesRequest.Filter,
  limit: Int,
  showDeleted: Boolean,
  after: ListRawImpressionUploadFilesPageToken.After? = null,
  pageEnd: Timestamp? = null,
): Flow<RawImpressionUploadFileResult> {
  val sql: String = buildString {
    if (pageEnd == null) {
      appendLine(BASE_SQL.trimIndent())
    } else {
      appendLine(
        """
        $SELECT_FILE
        FROM RawImpressionUploadFile@{FORCE_INDEX=RawImpressionUploadFileByProviderAndCreateTime}
        JOIN RawImpressionUpload USING (DataProviderResourceId, RawImpressionUploadId)
        """
          .trimIndent()
      )
    }

    val conjuncts: MutableList<String> =
      mutableListOf("RawImpressionUploadFile.DataProviderResourceId = @dataProviderResourceId")

    if (rawImpressionUploadResourceId.isNotEmpty()) {
      conjuncts.add(
        "RawImpressionUpload.RawImpressionUploadResourceId = @rawImpressionUploadResourceId"
      )
    }

    if (!showDeleted) {
      conjuncts.add("RawImpressionUploadFile.DeleteTime IS NULL")
    }

    if (filter.blobUriInList.isNotEmpty()) {
      conjuncts.add("RawImpressionUploadFile.BlobUri IN UNNEST(@blobUriIn)")
    }

    if (filter.hasCreateTimeIn()) {
      if (filter.createTimeIn.hasStartTime()) {
        conjuncts.add("RawImpressionUploadFile.CreateTime >= @createTimeStart")
      }
      if (filter.createTimeIn.hasEndTime()) {
        conjuncts.add("RawImpressionUploadFile.CreateTime < @createTimeEnd")
      }
    }

    if (pageEnd != null) {
      conjuncts.add("RawImpressionUploadFile.CreateTime <= @pageEnd")
      if (after != null) conjuncts.add("RawImpressionUploadFile.CreateTime >= @afterCreateTime")
    }

    if (after != null) {
      conjuncts.add(
        """
        (
          (RawImpressionUploadFile.CreateTime > @afterCreateTime)
          OR (RawImpressionUploadFile.CreateTime = @afterCreateTime
              AND RawImpressionUpload.RawImpressionUploadResourceId > @afterRawImpressionUploadResourceId)
          OR (RawImpressionUploadFile.CreateTime = @afterCreateTime
              AND RawImpressionUpload.RawImpressionUploadResourceId = @afterRawImpressionUploadResourceId
              AND RawImpressionUploadFile.FileResourceId > @afterFileResourceId)
        )
        """
          .trimIndent()
      )
    }

    appendLine("WHERE " + conjuncts.joinToString(" AND "))
    appendLine(
      "ORDER BY RawImpressionUploadFile.CreateTime ASC, " +
        "RawImpressionUpload.RawImpressionUploadResourceId ASC, " +
        "RawImpressionUploadFile.FileResourceId ASC"
    )
    appendLine("LIMIT @limit")
  }

  val query: Statement =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("limit").to(limit.toLong())

      if (rawImpressionUploadResourceId.isNotEmpty()) {
        bind("rawImpressionUploadResourceId").to(rawImpressionUploadResourceId)
      }

      if (filter.blobUriInList.isNotEmpty()) {
        bind("blobUriIn").toStringArray(filter.blobUriInList)
      }

      if (filter.hasCreateTimeIn()) {
        if (filter.createTimeIn.hasStartTime()) {
          bind("createTimeStart").to(filter.createTimeIn.startTime.toGcloudTimestamp())
        }
        if (filter.createTimeIn.hasEndTime()) {
          bind("createTimeEnd").to(filter.createTimeIn.endTime.toGcloudTimestamp())
        }
      }

      if (pageEnd != null) bind("pageEnd").to(pageEnd.toGcloudTimestamp())

      if (after != null) {
        bind("afterCreateTime").to(after.createTime.toGcloudTimestamp())
        bind("afterRawImpressionUploadResourceId").to(after.rawImpressionUploadResourceId)
        bind("afterFileResourceId").to(after.fileResourceId)
      }
    }

  return executeQuery(query, Options.tag("action=readRawImpressionUploadFiles")).map { row ->
    buildRawImpressionUploadFileResult(row)
  }
}

/**
 * Bounds a provider-wide page using the creation-time index. Include the entire boundary timestamp
 * in the second read so it can preserve the existing resource-ID ordering for ties.
 */
suspend fun AsyncDatabaseClient.ReadContext.findProviderUploadFilePageEnd(
  dataProviderResourceId: String,
  filter: ListRawImpressionUploadFilesRequest.Filter,
  limit: Int,
  showDeleted: Boolean,
  after: ListRawImpressionUploadFilesPageToken.After?,
): Timestamp? {
  val sql = buildString {
    appendLine(
      """
      SELECT MAX(CreateTime) AS PageEnd
      FROM (
        SELECT CreateTime
        FROM RawImpressionUploadFile@{FORCE_INDEX=RawImpressionUploadFileByProviderAndCreateTime}
        WHERE DataProviderResourceId = @dataProviderResourceId
      """
        .trimIndent()
    )
    if (!showDeleted) appendLine("AND DeleteTime IS NULL")
    if (filter.createTimeIn.hasStartTime()) appendLine("AND CreateTime >= @createTimeStart")
    if (filter.createTimeIn.hasEndTime()) appendLine("AND CreateTime < @createTimeEnd")
    if (after != null) appendLine("AND CreateTime > @afterCreateTime")
    appendLine("ORDER BY CreateTime, RawImpressionUploadId, FileId LIMIT @limit)")
  }
  val query =
    statement(sql) {
      bind("dataProviderResourceId").to(dataProviderResourceId)
      bind("limit").to(limit.toLong())
      if (filter.createTimeIn.hasStartTime()) {
        bind("createTimeStart").to(filter.createTimeIn.startTime.toGcloudTimestamp())
      }
      if (filter.createTimeIn.hasEndTime()) {
        bind("createTimeEnd").to(filter.createTimeIn.endTime.toGcloudTimestamp())
      }
      if (after != null) {
        bind("afterCreateTime").to(after.createTime.toGcloudTimestamp())
      }
    }
  val result =
    checkNotNull(
      executeQuery(query, Options.tag("action=findProviderUploadFilePageEnd")).singleOrNullIfEmpty()
    )
  return if (result.isNull("PageEnd")) after?.createTime
  else result.getTimestamp("PageEnd").toProto()
}

private fun com.google.type.Date.toCloudDate(): Date = Date.fromYearMonthDay(year, month, day)

private fun buildRawImpressionUploadFileResult(struct: Struct): RawImpressionUploadFileResult {
  return RawImpressionUploadFileResult(
    rawImpressionUploadFile {
      dataProviderResourceId = struct.getString("DataProviderResourceId")
      rawImpressionUploadResourceId = struct.getString("RawImpressionUploadResourceId")
      fileResourceId = struct.getString("FileResourceId")
      blobUri = struct.getString("BlobUri")
      if (!struct.isNull("BlobGeneration")) {
        blobGeneration = struct.getLong("BlobGeneration")
      }
      if (!struct.isNull("SourceBlobCreateTime")) {
        sourceBlobCreateTime = struct.getTimestamp("SourceBlobCreateTime").toProto()
      }
      if (!struct.isNull("ReplacementSourceBlobUri")) {
        replacementSource =
          RawImpressionUploadFile.ReplacementSource.newBuilder()
            .setBlobUri(struct.getString("ReplacementSourceBlobUri"))
            .setBlobGeneration(struct.getLong("ReplacementSourceBlobGeneration"))
            .build()
      }
      sizeBytes = struct.getLong("SizeBytes")
      eventDate = struct.getDate("EventDate").toProtoDate()
      createTime = struct.getTimestamp("CreateTime").toProto()
      updateTime = struct.getTimestamp("UpdateTime").toProto()
      if (!struct.isNull("DeleteTime")) {
        deleteTime = struct.getTimestamp("DeleteTime").toProto()
      }
    },
    struct.getLong("RawImpressionUploadId"),
    struct.getLong("FileId"),
    struct.getString("CreateBlobUri"),
    if (struct.isNull("CreateBlobGeneration")) 0L else struct.getLong("CreateBlobGeneration"),
    struct.getLong("CreateSizeBytes"),
  )
}
