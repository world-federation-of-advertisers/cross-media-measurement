/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.cloud.Timestamp as CloudTimestamp
import com.google.cloud.spanner.ErrorCode
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.KeySet
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.SpannerException
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import com.google.protobuf.Timestamp
import io.grpc.Status
import java.net.URI
import java.time.Duration
import java.time.Instant
import java.util.UUID
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collectIndexed
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.RankIndexBlobResult
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRankIndexBlobByRequestId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRankIndexBlobsByRequestIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRankIndexBlobByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRankIndexBlobsByResourceIds
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadModelLineStateByCmmsModelLine
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertRankIndexBlob
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.rankIndexBlobExists
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.readRankIndexBlobs
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.softDeleteRankIndexBlob
import org.wfanet.measurement.edpaggregator.service.internal.Errors as InternalErrors
import org.wfanet.measurement.edpaggregator.service.internal.InvalidFieldValueException
import org.wfanet.measurement.edpaggregator.service.internal.RankIndexBlobAlreadyExistsException
import org.wfanet.measurement.edpaggregator.service.internal.RankIndexBlobNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadModelLineNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadModelLineStateInvalidException
import org.wfanet.measurement.edpaggregator.service.internal.RawImpressionUploadNotFoundException
import org.wfanet.measurement.edpaggregator.service.internal.RequiredFieldNotSetException
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.edpaggregator.AdmitRankIndexPublicationAttemptRequest
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.BatchDeleteRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.BatchDeleteRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.CreateRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.CreateRankIndexPublicationAttemptRequest
import org.wfanet.measurement.internal.edpaggregator.DeleteRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.GetRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsPageTokenKt
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexPublicationAttemptsRequest
import org.wfanet.measurement.internal.edpaggregator.ListRankIndexPublicationAttemptsResponse
import org.wfanet.measurement.internal.edpaggregator.MarkRankIndexPublicationAttemptCleanedRequest
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlob
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RankIndexPublicationAttempt
import org.wfanet.measurement.internal.edpaggregator.RankIndexPublicationAttempt.State
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.batchCreateRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.batchDeleteRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.listRankIndexBlobsPageToken
import org.wfanet.measurement.internal.edpaggregator.listRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.listRankIndexPublicationAttemptsResponse
import org.wfanet.measurement.internal.edpaggregator.rankIndexPublicationAttempt
import org.wfanet.measurement.internal.edpaggregator.rankIndexPublicationAttemptPageToken

/**
 * Cloud Spanner implementation of the internal [RankIndexBlob] service.
 *
 * Persists RankIndexBlob rows interleaved under their parent RawImpressionUpload. Blobs are
 * immutable apart from soft-deletion (the `DeleteTime` column), with `request_id` idempotency on
 * creation.
 */
class SpannerRankIndexBlobService(
  private val databaseClient: AsyncDatabaseClient,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  private val idGenerator: IdGenerator = IdGenerator.Default,
  private val readPublicationTime: suspend (AsyncDatabaseClient.ReadContext) -> Instant =
    ::readDatabaseTime,
  private val onPublicationAttemptLocked: suspend () -> Unit = {},
) : RankIndexBlobServiceCoroutineImplBase(coroutineContext) {

  override suspend fun createRankIndexPublicationAttempt(
    request: CreateRankIndexPublicationAttemptRequest
  ): RankIndexPublicationAttempt {
    if (!request.hasPoolOffset() || request.poolOffset < 0L) invalidPublicationField("pool_offset")
    if (!OWNER_ID.matches(request.dataProviderResourceId))
      invalidPublicationField("data_provider_resource_id")
    if (!OWNER_ID.matches(request.rawImpressionUploadResourceId))
      invalidPublicationField("raw_impression_upload_resource_id")
    val line = request.cmmsModelLine.substringAfterLast('/')
    if ('/' !in request.cmmsModelLine || !OWNER_ID.matches(line))
      invalidPublicationField("cmms_model_line")
    val requestId = request.requestId.lowercase()
    if (!UUID4_PATTERN.matches(requestId)) invalidPublicationField("request_id")
    val (bucket, prefix) = parsePublicationStorageRoot(request.storageRoot)
    val storageRoot = if (prefix.isEmpty()) "gs://$bucket" else "gs://$bucket/$prefix"
    val newAttemptId = UUID.randomUUID().toString()
    val ownerPath =
      listOf(prefix, "upload", request.rawImpressionUploadResourceId, "modelLine", line)
        .filter { it.isNotEmpty() }
        .joinToString("/")
    val leaf = "subpoolOffset/${request.poolOffset}/$MANAGED_RANK_NAMESPACE/$newAttemptId"
    val newSnapshot = "$ownerPath/snapshot/$leaf"
    val newDayOnly = "$ownerPath/dayOnly/$leaf"

    fun response(id: String, snapshot: String, dayOnly: String, deadline: CloudTimestamp) =
      rankIndexPublicationAttempt {
        dataProviderResourceId = request.dataProviderResourceId
        rawImpressionUploadResourceId = request.rawImpressionUploadResourceId
        attemptId = id
        snapshotUri = "gs://$bucket/$snapshot"
        dayOnlyUri = "gs://$bucket/$dayOnly"
        expireTime = deadline.toProto()
        cmmsModelLine = request.cmmsModelLine
        poolOffset = request.poolOffset
        this.storageRoot = storageRoot
        storageBucket = bucket
        state = State.PENDING
      }

    suspend fun replay(context: AsyncDatabaseClient.ReadContext): RankIndexPublicationAttempt? {
      val key =
        context
          .readUsingIndex(
            "RankIndexPublicationAttempt",
            "RankIndexPublicationAttemptByRequestId",
            KeySet.prefixRange(Key.of(requestId)),
            listOf("DataProviderResourceId", "AttemptId"),
          )
          .toList()
          .singleOrNull() ?: return null
      val row =
        checkNotNull(
          context.readRow(
            "RankIndexPublicationAttempt",
            Key.of(key.getString("DataProviderResourceId"), key.getString("AttemptId")),
            listOf(
              "RawImpressionUploadResourceId",
              "CmmsModelLine",
              "PoolOffset",
              "StorageBucket",
              "StoragePrefix",
              "SnapshotKey",
              "DayOnlyKey",
              "ExpireTime",
            ),
          )
        )
      if (
        key.getString("DataProviderResourceId") != request.dataProviderResourceId ||
          row.getString("RawImpressionUploadResourceId") != request.rawImpressionUploadResourceId ||
          row.getString("CmmsModelLine") != request.cmmsModelLine ||
          row.getLong("PoolOffset") != request.poolOffset ||
          row.getString("StorageBucket") != bucket ||
          row.getString("StoragePrefix") != prefix
      ) {
        invalidPublicationField("request_id")
      }
      return response(
        key.getString("AttemptId"),
        row.getString("SnapshotKey"),
        row.getString("DayOnlyKey"),
        row.getTimestamp("ExpireTime"),
      )
    }

    return try {
      databaseClient
        .readWriteTransaction(Options.tag("action=createRankIndexPublicationAttempt"))
        .run { txn ->
          replay(txn)?.let {
            return@run it
          }
          val uploadId =
            txn.getRawImpressionUploadId(
              request.dataProviderResourceId,
              request.rawImpressionUploadResourceId,
            )
          if (
            txn.getRawImpressionUploadModelLineStateByCmmsModelLine(
              request.dataProviderResourceId,
              uploadId,
              request.cmmsModelLine,
            ) != RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING
          ) {
            throw InternalErrors.rankAttemptPublicationClosed()
          }
          val start = readPublicationTime(txn)
          val deadline = start.plus(PUBLICATION_WINDOW).toCloudTimestamp()
          txn.bufferInsertMutation("RankIndexPublicationAttempt") {
            set("DataProviderResourceId").to(request.dataProviderResourceId)
            set("AttemptId").to(newAttemptId)
            set("RawImpressionUploadResourceId").to(request.rawImpressionUploadResourceId)
            set("CmmsModelLine").to(request.cmmsModelLine)
            set("PoolOffset").to(request.poolOffset)
            set("StorageBucket").to(bucket)
            set("StoragePrefix").to(prefix)
            set("SnapshotKey").to(newSnapshot)
            set("DayOnlyKey").to(newDayOnly)
            set("StartTime").to(start.toCloudTimestamp())
            set("ExpireTime").to(deadline)
            set("RequestId").to(requestId)
          }
          response(newAttemptId, newSnapshot, newDayOnly, deadline)
        }
    } catch (e: RawImpressionUploadNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: SpannerException) {
      if (e.errorCode != ErrorCode.ALREADY_EXISTS) throw e
      databaseClient.singleUse().use { replay(it) } ?: throw e
    }
  }

  private fun parsePublicationStorageRoot(value: String): Pair<String, String> {
    val uri =
      try {
        URI.create(value)
      } catch (_: IllegalArgumentException) {
        invalidPublicationField("storage_root")
      }
    val bucket = uri.rawAuthority
    if (
      uri.scheme != "gs" ||
        bucket == null ||
        !STORAGE_BUCKET.matches(bucket) ||
        uri.rawQuery != null ||
        uri.rawFragment != null ||
        uri.rawPath != uri.path
    ) {
      invalidPublicationField("storage_root")
    }
    val path = uri.path
    val prefix = path.removePrefix("/").removeSuffix("/")
    if (
      path.startsWith("//") ||
        path.endsWith("//") ||
        (prefix.isNotEmpty() && prefix.split('/').any { it.isEmpty() || it == "." || it == ".." })
    ) {
      invalidPublicationField("storage_root")
    }
    return bucket to prefix
  }

  override suspend fun listRankIndexPublicationAttempts(
    request: ListRankIndexPublicationAttemptsRequest
  ): ListRankIndexPublicationAttemptsResponse {
    if (!OWNER_ID.matches(request.dataProviderResourceId))
      invalidPublicationField("data_provider_resource_id")
    if (request.storageBucket.isNotEmpty() && !STORAGE_BUCKET.matches(request.storageBucket))
      invalidPublicationField("storage_bucket")
    if (
      request.rawImpressionUploadResourceId.isNotEmpty() &&
        !OWNER_ID.matches(request.rawImpressionUploadResourceId)
    )
      invalidPublicationField("raw_impression_upload_resource_id")
    if (request.state == State.UNRECOGNIZED) invalidPublicationField("state")
    if (request.pageSize < 0) invalidPublicationField("page_size")
    val size = if (request.pageSize == 0) 50 else minOf(request.pageSize, 100)
    val token = request.pageToken.takeIf { request.hasPageToken() }
    if (
      token != null &&
        (token.dataProviderResourceId != request.dataProviderResourceId ||
          token.storageBucket != request.storageBucket ||
          token.rawImpressionUploadResourceId != request.rawImpressionUploadResourceId ||
          token.state != request.state ||
          !token.hasExpireTime() ||
          !token.hasScanTime() ||
          !UUID_PATTERN.matches(token.attemptId))
    ) {
      invalidPublicationField("page_token")
    }
    val after = token?.expireTime?.toCursorTimestamp()
    val epoch = token?.scanTime?.toCursorTimestamp()
    val (page, last, cutoff) =
      databaseClient
        .readWriteTransaction(Options.tag("action=listRankIndexPublicationAttempts"))
        .run { txn ->
          val now = readPublicationTime(txn).toCloudTimestamp()
          // One traversal has a fixed end. Newly expired rows belong to the next traversal.
          val cutoff = epoch?.let { minOf(it, now) } ?: now
          val cursor =
            if (token == null) ""
            else "AND (ExpireTime > @after OR (ExpireTime = @after AND AttemptId > @attempt))"
          val stateFilter =
            when (request.state) {
              State.PENDING ->
                "AND CleanedTime IS NULL AND CommitTime IS NULL AND ExpireTime > @now"
              State.COMMITTED -> "AND CleanedTime IS NULL AND CommitTime IS NOT NULL"
              State.EXPIRED ->
                "AND CleanedTime IS NULL AND CommitTime IS NULL AND ExpireTime <= @now"
              State.CLEANED -> "AND CleanedTime IS NOT NULL"
              else -> ""
            }
          val bucketFilter =
            if (request.storageBucket.isEmpty()) "" else "AND StorageBucket = @bucket"
          val uploadFilter =
            if (request.rawImpressionUploadResourceId.isEmpty()) ""
            else "AND RawImpressionUploadResourceId = @upload"
          val source =
            if (request.state == State.EXPIRED && request.storageBucket.isNotEmpty())
              "RankIndexPublicationAttempt@{FORCE_INDEX=RankIndexPublicationAttemptByCleanup}"
            else "RankIndexPublicationAttempt"
          val candidates =
            txn
              .executeQuery(
                statement(
                  """
        SELECT AttemptId, ExpireTime
        FROM $source
        WHERE DataProviderResourceId = @provider $bucketFilter $uploadFilter $stateFilter $cursor
        ORDER BY ExpireTime, AttemptId
        LIMIT @max
        """
                    .trimIndent()
                ) {
                  bind("provider").to(request.dataProviderResourceId)
                  if (bucketFilter.isNotEmpty()) bind("bucket").to(request.storageBucket)
                  if (uploadFilter.isNotEmpty())
                    bind("upload").to(request.rawImpressionUploadResourceId)
                  if (request.state == State.PENDING || request.state == State.EXPIRED)
                    bind("now").to(cutoff)
                  bind("max").to((size + 1).toLong())
                  if (token != null) {
                    bind("after").to(checkNotNull(after))
                    bind("attempt").to(token.attemptId)
                  }
                }
              )
              .toList()
          // Registration can have read the clock before expiry and still be in flight. Recheck
          // every selected row under the same primary-key lock as finalization.
          val locked =
            candidates.take(size).mapNotNull { candidate ->
              txn
                .lockPublicationAttempt(
                  request.dataProviderResourceId,
                  candidate.getString("AttemptId"),
                )
                ?.takeIf {
                  request.state == State.STATE_UNSPECIFIED ||
                    publicationState(it, cutoff) == request.state
                }
            }
          // A rank row remains authoritative even if an old server registered it without
          // finalizing the attempt during a metadata rollout.
          val expiredRows = locked.filter { publicationState(it, cutoff) == State.EXPIRED }
          val registeredKeys =
            registeredAttemptKeys(
              txn,
              request.dataProviderResourceId,
              expiredRows.flatMap {
                listOf(it.getString("SnapshotKey"), it.getString("DayOnlyKey"))
              },
            )
          val unregistered =
            locked.filter {
              publicationState(it, cutoff) != State.EXPIRED ||
                (it.getString("SnapshotKey") !in registeredKeys &&
                  it.getString("DayOnlyKey") !in registeredKeys)
            }
          Triple(
            unregistered,
            candidates.getOrNull(size - 1)?.takeIf { candidates.size > size },
            cutoff,
          )
        }
    return listRankIndexPublicationAttemptsResponse {
      for (row in page) {
        val state = publicationState(row, cutoff)
        val cleanupReady =
          state == State.EXPIRED &&
            !row.isNull("RequestId") &&
            cutoff >= cleanupFinalizationTime(row.getTimestamp("ExpireTime"))
        rankIndexPublicationAttempts += attemptFromRow(row, state, cleanupReady)
      }
      if (last != null)
        nextPageToken = rankIndexPublicationAttemptPageToken {
          dataProviderResourceId = request.dataProviderResourceId
          storageBucket = request.storageBucket
          expireTime = last.getTimestamp("ExpireTime").toProto()
          attemptId = last.getString("AttemptId")
          scanTime = cutoff.toProto()
          rawImpressionUploadResourceId = request.rawImpressionUploadResourceId
          state = request.state
        }
    }
  }

  override suspend fun admitRankIndexPublicationAttempt(
    request: AdmitRankIndexPublicationAttemptRequest
  ): RankIndexPublicationAttempt {
    val requestId = request.requestId.lowercase()
    if (!UUID4_PATTERN.matches(requestId)) invalidPublicationField("request_id")
    return databaseClient.readWriteTransaction(Options.tag("action=admitRankPublication")).run { txn
      ->
      val row =
        txn.requirePublicationAttempt(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.attemptId,
        )
      if (!row.isNull("AdmissionId")) {
        if (row.getString("AdmissionId") != requestId)
          throw InternalErrors.rankAttemptPublicationClosed()
        // Replay the original response without reopening the publication window.
        return@run attemptFromRow(row, State.PENDING)
      }
      val now = readPublicationTime(txn).toCloudTimestamp()
      if (publicationState(row, now) != State.PENDING || row.isNull("RequestId"))
        throw InternalErrors.rankAttemptPublicationClosed()
      txn.bufferUpdateMutation("RankIndexPublicationAttempt") {
        set("DataProviderResourceId").to(request.dataProviderResourceId)
        set("AttemptId").to(request.attemptId)
        set("AdmissionId").to(requestId)
      }
      attemptFromRow(row, State.PENDING)
    }
  }

  override suspend fun markRankIndexPublicationAttemptCleaned(
    request: MarkRankIndexPublicationAttemptCleanedRequest
  ): RankIndexPublicationAttempt =
    databaseClient.readWriteTransaction(Options.tag("action=cleanRankPublication")).run { txn ->
      val row =
        txn.requirePublicationAttempt(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.attemptId,
        )
      if (!row.isNull("CleanedTime")) return@run attemptFromRow(row, State.CLEANED)
      val now = readPublicationTime(txn).toCloudTimestamp()
      if (
        publicationState(row, now) != State.EXPIRED ||
          row.isNull("RequestId") ||
          now < cleanupFinalizationTime(row.getTimestamp("ExpireTime")) ||
          registeredAttemptKeys(
              txn,
              request.dataProviderResourceId,
              listOf(row.getString("SnapshotKey"), row.getString("DayOnlyKey")),
            )
            .isNotEmpty()
      ) {
        throw InternalErrors.rankAttemptPublicationClosed()
      }
      txn.bufferUpdateMutation("RankIndexPublicationAttempt") {
        set("DataProviderResourceId").to(request.dataProviderResourceId)
        set("AttemptId").to(request.attemptId)
        set("CleanedTime").to(Value.COMMIT_TIMESTAMP)
      }
      attemptFromRow(row, State.CLEANED)
    }

  private suspend fun AsyncDatabaseClient.TransactionContext.requirePublicationAttempt(
    provider: String,
    upload: String,
    attempt: String,
  ): Struct {
    if (!OWNER_ID.matches(provider) || !OWNER_ID.matches(upload) || !UUID_PATTERN.matches(attempt))
      invalidPublicationField("name")
    return lockPublicationAttempt(provider, attempt)?.takeIf {
      it.getString("RawImpressionUploadResourceId") == upload
    } ?: invalidPublicationField("name")
  }

  private suspend fun registeredAttemptKeys(
    txn: AsyncDatabaseClient.ReadContext,
    provider: String,
    keys: List<String>,
  ): Set<String> {
    if (keys.isEmpty()) return emptySet()
    return txn
      .executeQuery(
        statement(
          """SELECT BlobUri FROM RankIndexBlob
          WHERE DataProviderResourceId = @provider AND BlobUri IN UNNEST(@keys)"""
        ) {
          bind("provider").to(provider)
          bind("keys").toStringArray(keys)
        }
      )
      .toList()
      .map { it.getString("BlobUri") }
      .toSet()
  }

  private fun publicationState(row: Struct, time: CloudTimestamp): State =
    when {
      !row.isNull("CleanedTime") -> State.CLEANED
      !row.isNull("CommitTime") -> State.COMMITTED
      row.getTimestamp("ExpireTime") <= time -> State.EXPIRED
      else -> State.PENDING
    }

  private fun attemptFromRow(
    row: Struct,
    status: State,
    readyForCleanup: Boolean = false,
  ): RankIndexPublicationAttempt = rankIndexPublicationAttempt {
    val bucket = row.getString("StorageBucket")
    val prefix = if (row.isNull("StoragePrefix")) "" else row.getString("StoragePrefix")
    val deadline = row.getTimestamp("ExpireTime")
    dataProviderResourceId = row.getString("DataProviderResourceId")
    rawImpressionUploadResourceId = row.getString("RawImpressionUploadResourceId")
    attemptId = row.getString("AttemptId")
    snapshotUri = "gs://$bucket/${row.getString("SnapshotKey")}"
    dayOnlyUri = "gs://$bucket/${row.getString("DayOnlyKey")}"
    expireTime = deadline.toProto()
    cmmsModelLine = row.getString("CmmsModelLine")
    poolOffset = row.getLong("PoolOffset")
    storageRoot = if (prefix.isEmpty()) "gs://$bucket" else "gs://$bucket/$prefix"
    storageBucket = bucket
    state = status
    cleanupReady = readyForCleanup
  }

  // Cloud Storage's resumable session expiry is measured from initiation. The worker opens both
  // sessions before admission, so neither can finish after this conservative upper bound.
  private fun cleanupFinalizationTime(expiry: CloudTimestamp): CloudTimestamp =
    Instant.ofEpochSecond(expiry.seconds, expiry.nanos.toLong())
      .plus(UPLOAD_SESSION_LIFETIME)
      .plus(UPLOAD_CLOCK_MARGIN)
      .toCloudTimestamp()

  private suspend fun AsyncDatabaseClient.TransactionContext.validatePublicationPair(
    request: BatchCreateRankIndexBlobsRequest
  ): Boolean {
    val id = request.publicationAttemptId
    if (!UUID_PATTERN.matches(id)) invalidPublicationField("publication_attempt_id")
    val row =
      lockPublicationAttempt(request.dataProviderResourceId, id)
        ?: invalidPublicationField("publication_attempt_id")
    if (
      row.getString("RawImpressionUploadResourceId") != request.rawImpressionUploadResourceId ||
        request.requestsCount != 2 ||
        request.requestsList.map { it.rankIndexBlob.blobType }.toSet() !=
          setOf(BlobType.BLOB_TYPE_SNAPSHOT, BlobType.BLOB_TYPE_DAY_ONLY)
    )
      invalidPublicationField("publication_attempt_id")
    for (item in request.requestsList) {
      val blob = item.rankIndexBlob
      val uri = if (blob.blobType == BlobType.BLOB_TYPE_SNAPSHOT) "SnapshotKey" else "DayOnlyKey"
      if (
        blob.blobUri != row.getString(uri) ||
          blob.cmmsModelLine != row.getString("CmmsModelLine") ||
          blob.poolOffset != row.getLong("PoolOffset")
      )
        invalidPublicationField("requests")
    }
    val committed = !row.isNull("CommitTime")
    if (
      !committed && readPublicationTime(this).toCloudTimestamp() >= row.getTimestamp("ExpireTime")
    ) {
      throw InternalErrors.rankAttemptPublicationClosed()
    }
    return committed
  }

  private suspend fun AsyncDatabaseClient.TransactionContext.lockPublicationAttempt(
    provider: String,
    id: String,
  ) =
    executeQuery(
        statement(
          """
    SELECT * FROM RankIndexPublicationAttempt
    WHERE DataProviderResourceId = @provider AND AttemptId = @attempt
    FOR UPDATE
    """
            .trimIndent()
        ) {
          bind("provider").to(provider)
          bind("attempt").to(id)
        }
      )
      .toList()
      .singleOrNull()
      ?.also { onPublicationAttemptLocked() }

  private fun Timestamp.toCursorTimestamp(): CloudTimestamp =
    try {
      require(nanos in 0..999_999_999)
      CloudTimestamp.ofTimeSecondsAndNanos(seconds, nanos)
    } catch (_: IllegalArgumentException) {
      invalidPublicationField("page_token")
    }

  private fun invalidPublicationField(field: String): Nothing =
    throw InvalidFieldValueException(field).asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)

  override suspend fun createRankIndexBlob(request: CreateRankIndexBlobRequest): RankIndexBlob {
    try {
      validateCreateRequest(request)
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val dataProviderResourceId = request.dataProviderResourceId
    val rawImpressionUploadResourceId = request.rawImpressionUploadResourceId

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=createRankIndexBlob"))
    val createdBlob: RankIndexBlob =
      try {
        transactionRunner.run { txn ->
          val existing =
            txn.findRankIndexBlobByRequestId(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              request.requestId,
            )
          if (existing != null) {
            return@run replayCreatedBlob(
              existing.rankIndexBlob,
              request.rankIndexBlob,
              "request_id",
            )
          }

          val rawImpressionUploadId =
            txn.getRawImpressionUploadId(dataProviderResourceId, rawImpressionUploadResourceId)

          insertNewRankIndexBlob(
            txn,
            dataProviderResourceId,
            rawImpressionUploadResourceId,
            rawImpressionUploadId,
            request.requestId,
            request.rankIndexBlob,
          )
        }
      } catch (e: RawImpressionUploadNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw RankIndexBlobAlreadyExistsException(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              e,
            )
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        }
        throw e
      }

    return if (createdBlob.hasCreateTime()) {
      createdBlob
    } else {
      val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
      createdBlob.copy { createTime = commitTimestamp }
    }
  }

  override suspend fun batchCreateRankIndexBlobs(
    request: BatchCreateRankIndexBlobsRequest
  ): BatchCreateRankIndexBlobsResponse {
    if (request.requestsList.size > MAX_BATCH_CREATE_SIZE) {
      throw InvalidFieldValueException("requests") {
          "$it must contain at most $MAX_BATCH_CREATE_SIZE elements"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.requestsList.isEmpty()) {
      if (request.publicationAttemptId.isNotEmpty()) invalidPublicationField("requests")
      return BatchCreateRankIndexBlobsResponse.getDefaultInstance()
    }

    val dataProviderResourceId = request.dataProviderResourceId
    val rawImpressionUploadResourceId = request.rawImpressionUploadResourceId

    if (dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val requestIdSet = mutableSetOf<String>()
    request.requestsList.forEachIndexed { index, subRequest ->
      if (
        subRequest.dataProviderResourceId.isNotEmpty() &&
          subRequest.dataProviderResourceId != dataProviderResourceId
      ) {
        throw InvalidFieldValueException("requests[$index].data_provider_resource_id") {
            "$it does not match the parent"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (
        subRequest.rawImpressionUploadResourceId.isNotEmpty() &&
          subRequest.rawImpressionUploadResourceId != rawImpressionUploadResourceId
      ) {
        throw InvalidFieldValueException("requests[$index].raw_impression_upload_resource_id") {
            "$it does not match the parent"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      try {
        validateRankIndexBlob(subRequest, "requests[$index].")
      } catch (e: RequiredFieldNotSetException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      } catch (e: InvalidFieldValueException) {
        throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      val requestId = subRequest.requestId
      if (!requestIdSet.add(requestId)) {
        throw InvalidFieldValueException("requests[$index].request_id") {
            "Duplicate request_id $requestId in batch"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=batchCreateRankIndexBlobs"))

    val results: List<RankIndexBlob> =
      try {
        transactionRunner.run { txn ->
          val rawImpressionUploadId =
            txn.getRawImpressionUploadId(dataProviderResourceId, rawImpressionUploadResourceId)

          val usesAttempt = request.publicationAttemptId.isNotEmpty()
          val committed = if (usesAttempt) txn.validatePublicationPair(request) else false
          val existingByRequestId: Map<String, RankIndexBlobResult> =
            txn.findRankIndexBlobsByRequestIds(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              request.requestsList.map { it.requestId },
            )

          if (usesAttempt && !committed && existingByRequestId.isNotEmpty()) {
            throw RankIndexBlobAlreadyExistsException(
                dataProviderResourceId,
                rawImpressionUploadResourceId,
              )
              .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
          }
          if (committed && existingByRequestId.size != 2)
            throw InternalErrors.rankAttemptPublicationClosed()
          if (usesAttempt && !committed) {
            txn.bufferUpdateMutation("RankIndexPublicationAttempt") {
              set("DataProviderResourceId").to(dataProviderResourceId)
              set("AttemptId").to(request.publicationAttemptId)
              set("CommitTime").to(Value.COMMIT_TIMESTAMP)
            }
          }

          request.requestsList.mapIndexed { index, subRequest ->
            val existing = existingByRequestId[subRequest.requestId]
            if (existing != null) {
              replayCreatedBlob(
                existing.rankIndexBlob,
                subRequest.rankIndexBlob,
                "requests[$index].request_id",
              )
            } else {
              insertNewRankIndexBlob(
                txn,
                dataProviderResourceId,
                rawImpressionUploadResourceId,
                rawImpressionUploadId,
                subRequest.requestId,
                subRequest.rankIndexBlob,
                publicationAttempt = usesAttempt,
              )
            }
          }
        }
      } catch (e: RawImpressionUploadNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw RankIndexBlobAlreadyExistsException(
              dataProviderResourceId,
              rawImpressionUploadResourceId,
              e,
            )
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        }
        throw e
      }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return batchCreateRankIndexBlobsResponse {
      rankIndexBlobs +=
        results.map { result ->
          if (result.hasCreateTime()) result else result.copy { createTime = commitTimestamp }
        }
    }
  }

  override suspend fun getRankIndexBlob(request: GetRankIndexBlobRequest): RankIndexBlob {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.rankIndexBlobResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("rank_index_blob_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    return databaseClient.singleUse().use { txn ->
      txn
        .getRankIndexBlobByResourceId(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.rankIndexBlobResourceId,
        )
        ?.rankIndexBlob
        ?: throw RankIndexBlobNotFoundException(
            request.dataProviderResourceId,
            request.rawImpressionUploadResourceId,
            request.rankIndexBlobResourceId,
          )
          .asStatusRuntimeException(Status.Code.NOT_FOUND)
    }
  }

  override suspend fun listRankIndexBlobs(
    request: ListRankIndexBlobsRequest
  ): ListRankIndexBlobsResponse {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.pageSize < 0) {
      throw InvalidFieldValueException("page_size") { fieldName ->
          "$fieldName must be non-negative"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val pageSize =
      if (request.pageSize == 0) DEFAULT_PAGE_SIZE else request.pageSize.coerceAtMost(MAX_PAGE_SIZE)

    val after = if (request.hasPageToken()) request.pageToken.after else null

    databaseClient.singleUse().use { txn ->
      val rows: Flow<RankIndexBlobResult> =
        txn.readRankIndexBlobs(
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId.ifEmpty { null },
          filter = if (request.hasFilter()) request.filter else null,
          showDeleted = request.showDeleted,
          limit = pageSize + 1,
          after = after,
        )

      return listRankIndexBlobsResponse {
        rows.collectIndexed { index, result ->
          if (index == pageSize) {
            val lastIncluded = rankIndexBlobs.last()
            nextPageToken = listRankIndexBlobsPageToken {
              this.after =
                ListRankIndexBlobsPageTokenKt.after {
                  createTime = lastIncluded.createTime
                  rankIndexBlobResourceId = lastIncluded.rankIndexBlobResourceId
                }
            }
          } else {
            rankIndexBlobs += result.rankIndexBlob
          }
        }
      }
    }
  }

  override suspend fun deleteRankIndexBlob(request: DeleteRankIndexBlobRequest): RankIndexBlob {
    validateDeleteRequest(
      request.dataProviderResourceId,
      request.rawImpressionUploadResourceId,
      request.rankIndexBlobResourceId,
    )

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=deleteRankIndexBlob"))

    val deletedBlob: RankIndexBlob =
      transactionRunner.run { txn ->
        deleteOneRankIndexBlob(
          txn,
          request.dataProviderResourceId,
          request.rawImpressionUploadResourceId,
          request.rankIndexBlobResourceId,
        )
      }

    // If the row was already soft-deleted, deleteOneRankIndexBlob returns it unchanged (with its
    // original delete_time) for idempotency; otherwise stamp the new delete_time from the commit.
    return if (deletedBlob.hasDeleteTime()) {
      deletedBlob
    } else {
      val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
      deletedBlob.copy { deleteTime = commitTimestamp }
    }
  }

  override suspend fun batchDeleteRankIndexBlobs(
    request: BatchDeleteRankIndexBlobsRequest
  ): BatchDeleteRankIndexBlobsResponse {
    if (request.requestsList.size > MAX_BATCH_DELETE_SIZE) {
      throw InvalidFieldValueException("requests") {
          "$it must contain at most $MAX_BATCH_DELETE_SIZE elements"
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.requestsList.isEmpty()) {
      return BatchDeleteRankIndexBlobsResponse.getDefaultInstance()
    }

    val dataProviderResourceId = request.dataProviderResourceId
    val rawImpressionUploadResourceId = request.rawImpressionUploadResourceId
    if (dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val resourceIdSet = mutableSetOf<String>()
    request.requestsList.forEachIndexed { index, subRequest ->
      if (subRequest.rankIndexBlobResourceId.isEmpty()) {
        throw RequiredFieldNotSetException("requests[$index].rank_index_blob_resource_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (
        subRequest.dataProviderResourceId.isNotEmpty() &&
          subRequest.dataProviderResourceId != dataProviderResourceId
      ) {
        throw InvalidFieldValueException("requests[$index].data_provider_resource_id") {
            "$it does not match the parent"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (
        subRequest.rawImpressionUploadResourceId.isNotEmpty() &&
          subRequest.rawImpressionUploadResourceId != rawImpressionUploadResourceId
      ) {
        throw InvalidFieldValueException("requests[$index].raw_impression_upload_resource_id") {
            "$it does not match the parent"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!resourceIdSet.add(subRequest.rankIndexBlobResourceId)) {
        throw InvalidFieldValueException("requests[$index].rank_index_blob_resource_id") {
            "Duplicate rank_index_blob_resource_id ${subRequest.rankIndexBlobResourceId} in batch"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    val transactionRunner =
      databaseClient.readWriteTransaction(Options.tag("action=batchDeleteRankIndexBlobs"))

    val deletedBlobs: List<RankIndexBlob> =
      transactionRunner.run { txn ->
        val byResourceId: Map<String, RankIndexBlobResult> =
          txn.getRankIndexBlobsByResourceIds(
            dataProviderResourceId,
            rawImpressionUploadResourceId,
            request.requestsList.map { it.rankIndexBlobResourceId },
          )

        request.requestsList.map { subRequest ->
          val result =
            byResourceId[subRequest.rankIndexBlobResourceId]
              ?: throw RankIndexBlobNotFoundException(
                  dataProviderResourceId,
                  rawImpressionUploadResourceId,
                  subRequest.rankIndexBlobResourceId,
                )
                .asStatusRuntimeException(Status.Code.NOT_FOUND)
          // Idempotent (AIP-135): an already soft-deleted row is returned unchanged (with its
          // original delete_time) rather than treated as not-found; only a row that never existed
          // is NOT_FOUND.
          if (!result.rankIndexBlob.hasDeleteTime()) {
            txn.softDeleteRankIndexBlob(
              dataProviderResourceId,
              result.rawImpressionUploadId,
              result.rankIndexBlobId,
            )
          }
          result.rankIndexBlob
        }
      }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()
    return batchDeleteRankIndexBlobsResponse {
      // Newly soft-deleted rows take the commit timestamp; already-deleted rows (idempotent
      // replays) keep their original delete_time.
      rankIndexBlobs +=
        deletedBlobs.map { blob ->
          if (blob.hasDeleteTime()) blob else blob.copy { deleteTime = commitTimestamp }
        }
    }
  }

  /**
   * Inserts a new [RankIndexBlob] row within [txn] and returns the corresponding resource with its
   * internal/parent IDs populated but `create_time` left unset (filled by the caller from the
   * commit timestamp).
   */
  private suspend fun insertNewRankIndexBlob(
    txn: AsyncDatabaseClient.TransactionContext,
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    rawImpressionUploadId: Long,
    requestId: String,
    rankIndexBlob: RankIndexBlob,
    publicationAttempt: Boolean = false,
  ): RankIndexBlob {
    if (
      !publicationAttempt &&
        rankIndexBlob.blobUri.substringBeforeLast('/').substringAfterLast('/') ==
          MANAGED_RANK_NAMESPACE &&
        UUID_PATTERN.matches(rankIndexBlob.blobUri.substringAfterLast('/'))
    ) {
      invalidPublicationField("publication_attempt_id")
    }
    val modelLineState =
      txn.getRawImpressionUploadModelLineStateByCmmsModelLine(
        dataProviderResourceId,
        rawImpressionUploadId,
        rankIndexBlob.cmmsModelLine,
      )
        ?: throw RawImpressionUploadModelLineNotFoundException(
            dataProviderResourceId,
            rawImpressionUploadResourceId,
            rankIndexBlob.cmmsModelLine,
          )
          .asStatusRuntimeException(Status.Code.NOT_FOUND)
    if (
      modelLineState !=
        RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING
    ) {
      throw RawImpressionUploadModelLineStateInvalidException(
          dataProviderResourceId,
          rawImpressionUploadResourceId,
          rankIndexBlob.cmmsModelLine,
          modelLineState,
          listOf(RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING),
        )
        .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }

    val rankIndexBlobId =
      idGenerator.generateNewId { id ->
        txn.rankIndexBlobExists(dataProviderResourceId, rawImpressionUploadId, id)
      }
    val resourceId = "$RANK_INDEX_BLOB_RESOURCE_ID_PREFIX-${UUID.randomUUID()}"

    txn.insertRankIndexBlob(
      rawImpressionUploadId = rawImpressionUploadId,
      rankIndexBlobId = rankIndexBlobId,
      rankIndexBlobResourceId = resourceId,
      dataProviderResourceId = dataProviderResourceId,
      createRequestId = requestId,
      rankIndexBlob = rankIndexBlob,
    )

    return rankIndexBlob.copy {
      this.dataProviderResourceId = dataProviderResourceId
      this.rawImpressionUploadResourceId = rawImpressionUploadResourceId
      rankIndexBlobResourceId = resourceId
      clearCreateTime()
      clearDeleteTime()
    }
  }

  /** Soft-deletes a single [RankIndexBlob] within [txn], returning the pre-delete resource. */
  private suspend fun deleteOneRankIndexBlob(
    txn: AsyncDatabaseClient.TransactionContext,
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    rankIndexBlobResourceId: String,
  ): RankIndexBlob {
    val result =
      txn.getRankIndexBlobByResourceId(
        dataProviderResourceId,
        rawImpressionUploadResourceId,
        rankIndexBlobResourceId,
      )
        ?: throw RankIndexBlobNotFoundException(
            dataProviderResourceId,
            rawImpressionUploadResourceId,
            rankIndexBlobResourceId,
          )
          .asStatusRuntimeException(Status.Code.NOT_FOUND)

    // Idempotent (AIP-135): a row that is already soft-deleted is returned unchanged with its
    // original delete_time, rather than treated as not-found.
    if (result.rankIndexBlob.hasDeleteTime()) {
      return result.rankIndexBlob
    }

    txn.softDeleteRankIndexBlob(
      dataProviderResourceId,
      result.rawImpressionUploadId,
      result.rankIndexBlobId,
    )
    return result.rankIndexBlob
  }

  /** Returns the original create response if its immutable fields match the replay. */
  private fun replayCreatedBlob(
    existing: RankIndexBlob,
    requested: RankIndexBlob,
    field: String,
  ): RankIndexBlob {
    val matches =
      existing.cmmsModelLine == requested.cmmsModelLine &&
        existing.blobType == requested.blobType &&
        existing.poolOffset == requested.poolOffset &&
        existing.blobUri == requested.blobUri &&
        existing.blobChecksum == requested.blobChecksum &&
        existing.encryptedDek == requested.encryptedDek &&
        existing.maxEventDate == requested.maxEventDate
    if (!matches) {
      throw InvalidFieldValueException(field) {
          "$it was reused with different immutable blob fields"
        }
        .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
    }
    return existing.copy { clearDeleteTime() }
  }

  private fun validateCreateRequest(request: CreateRankIndexBlobRequest) {
    if (request.dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
    }
    if (request.rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
    }
    validateRankIndexBlob(request, "")
  }

  /** Validates the [RankIndexBlob] payload and required `request_id` of a create sub-request. */
  private fun validateRankIndexBlob(request: CreateRankIndexBlobRequest, fieldPathPrefix: String) {
    if (!request.hasRankIndexBlob()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob")
    }
    val rankIndexBlob = request.rankIndexBlob
    if (rankIndexBlob.blobType == BlobType.BLOB_TYPE_UNSPECIFIED) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob.blob_type")
    }
    if (rankIndexBlob.blobType == BlobType.UNRECOGNIZED) {
      throw InvalidFieldValueException("${fieldPathPrefix}rank_index_blob.blob_type")
    }
    if (rankIndexBlob.cmmsModelLine.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob.cmms_model_line")
    }
    if (rankIndexBlob.blobUri.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob.blob_uri")
    }
    if (rankIndexBlob.blobChecksum.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob.blob_checksum")
    }
    if (!rankIndexBlob.hasEncryptedDek()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob.encrypted_dek")
    }
    if (!rankIndexBlob.hasMaxEventDate()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}rank_index_blob.max_event_date")
    }
    if (request.requestId.isEmpty()) {
      throw RequiredFieldNotSetException("${fieldPathPrefix}request_id")
    }
    try {
      UUID.fromString(request.requestId)
    } catch (e: IllegalArgumentException) {
      throw InvalidFieldValueException("${fieldPathPrefix}request_id", e)
    }
  }

  private fun validateDeleteRequest(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    rankIndexBlobResourceId: String,
  ) {
    if (dataProviderResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("data_provider_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rawImpressionUploadResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("raw_impression_upload_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (rankIndexBlobResourceId.isEmpty()) {
      throw RequiredFieldNotSetException("rank_index_blob_resource_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
  }

  companion object {
    private const val RANK_INDEX_BLOB_RESOURCE_ID_PREFIX = "rankIndexBlob"
    private const val MAX_PAGE_SIZE = 100
    private const val DEFAULT_PAGE_SIZE = 50
    private const val MANAGED_RANK_NAMESPACE = "rank-publication"
    private val PUBLICATION_WINDOW = Duration.ofHours(24)
    private val UPLOAD_SESSION_LIFETIME = Duration.ofDays(7)
    private val UPLOAD_CLOCK_MARGIN = Duration.ofMinutes(5)
    private val STORAGE_BUCKET = Regex("[a-z0-9][a-z0-9._-]{1,221}")
    private val OWNER_ID = Regex("[A-Za-z0-9_-]{1,63}")
    private val UUID4_PATTERN =
      Regex("[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
    private val UUID_PATTERN = Regex("[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")
    private const val MAX_BATCH_CREATE_SIZE = 50
    private const val MAX_BATCH_DELETE_SIZE = 1000

    private suspend fun readDatabaseTime(context: AsyncDatabaseClient.ReadContext): Instant {
      val timestamp =
        context
          .executeQuery(statement("SELECT CURRENT_TIMESTAMP() AS Now") {})
          .first()
          .getTimestamp("Now")
      return Instant.ofEpochSecond(timestamp.seconds, timestamp.nanos.toLong())
    }
  }
}

private fun Instant.toCloudTimestamp(): CloudTimestamp =
  CloudTimestamp.ofTimeSecondsAndNanos(epochSecond, nano)
