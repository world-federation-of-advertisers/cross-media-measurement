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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db

import com.google.cloud.ByteArray as GcloudByteArray
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState

/** A journal owned by EDPA metadata storage. Only call it from the trusted scrub service. */
class ImpressionScrubPublicationJournal(
  private val database: AsyncDatabaseClient,
  private val rankStoragePrefixes: Map<String, String> = emptyMap(),
) {
  enum class Failure {
    FENCE_NOT_READY,
    FENCE_ETAG_MISMATCH,
    HEALING_PINS_PRESENT,
    PUBLICATION_PENDING,
    REGISTRATION_CHANGED,
    PUBLICATION_NOT_PREPARED,
    PUBLICATION_REPLAY_MISMATCH,
    PUBLICATION_REPLAY_UNAVAILABLE,
  }

  class PublicationFailure(val reason: Failure) : IllegalStateException(reason.name)

  data class ObjectVersion(val uri: String, val generation: Long) {
    init {
      require(uri.startsWith("gs://") && generation > 0)
    }
  }

  sealed interface Target

  data object Raw : Target

  data class Rank(val details: ImpressionScrubPublication.Rank) : Target {
    init {
      require(details.rawImpressionUploadResourceId.isNotBlank())
      require(details.rankIndexBlobResourceId.isNotBlank())
      require(details.oldChecksum.isEmpty || details.oldChecksum.size() == 32)
      require(details.newChecksum.size() == 32 && details.oldChecksum != details.newChecksum)
    }
  }

  data class Publication(
    val original: ObjectVersion,
    val staged: ObjectVersion,
    val target: Target,
  ) {
    init {
      require(original.uri != staged.uri)
    }

    val token: String
      get() =
        Base64.getUrlEncoder()
          .withoutPadding()
          .encodeToString(
            MessageDigest.getInstance("SHA-256")
              .digest((original.generation.toString() + ":" + original.uri).toByteArray(UTF_8))
          )
  }

  suspend fun prepare(
    provider: String,
    operation: String,
    etag: String,
    publication: Publication,
  ): String =
    database.readWriteTransaction(Options.tag("action=prepareImpressionScrubPublication")).run { txn
      ->
      txn.requireScrubFence(provider, operation, etag)
      val existing = txn.readRow(TABLE, Key.of(provider, operation, publication.token), COLUMNS)
      if (existing != null) {
        if (existing.asPublication() != publication) {
          throw PublicationFailure(Failure.PUBLICATION_REPLAY_MISMATCH)
        }
        return@run publication.token
      }
      if (txn.hasPendingImpressionScrubPublication(provider, operation)) {
        throw PublicationFailure(Failure.PUBLICATION_PENDING)
      }
      txn.requireNoHealingPins(provider)
      txn.checkReferences(provider, publication)
      txn.bufferInsertMutation(TABLE) {
        set("DataProviderResourceId").to(provider)
        set("OperationId").to(operation)
        set("PublicationId").to(publication.token)
        set("OriginalUri").to(publication.original.uri)
        set("OriginalGeneration").to(publication.original.generation)
        set("StagedUri").to(publication.staged.uri)
        set("StagedGeneration").to(publication.staged.generation)
        val rank = publication.target as? Rank
        rank?.let { set("RankPublication").to(GcloudByteArray.copyFrom(it.details.toByteArray())) }
      }
      publication.token
    }

  /** Loads any uncommitted publication so a resumed worker can reconcile the exact staged bytes. */
  suspend fun pending(provider: String, operation: String, etag: String): List<Publication> =
    database.readOnlyTransaction().use { txn ->
      txn.requireScrubFence(provider, operation, etag)
      val pending =
        txn
          .executeQuery(
            statement(
              """
          SELECT ${COLUMNS.joinToString(", ")} FROM $TABLE@{FORCE_INDEX=ImpressionScrubPublicationByOperationAndPublishedGeneration}
          WHERE DataProviderResourceId = @provider AND OperationId = @operation
            AND PublishedGeneration IS NULL LIMIT 2
          """
                .trimIndent()
            ) {
              bind("provider").to(provider)
              bind("operation").to(operation)
            }
          )
          .map { it.asPublication() }
          .toList()
      check(pending.size <= 1) { "Multiple publications are pending under one fence" }
      if (pending.isEmpty()) txn.requireNoHealingPins(provider)
      pending
    }

  /** Advances the registrations and marks the journal entry committed in the same transaction. */
  suspend fun commit(
    provider: String,
    operation: String,
    etag: String,
    publicationToken: String,
    publishedGeneration: Long,
    publishedSize: Long?,
  ) {
    require(PUBLICATION_TOKEN.matches(publicationToken))
    require(publishedGeneration > 0 && (publishedSize == null || publishedSize > 0))
    database.readWriteTransaction(Options.tag("action=commitImpressionScrubPublication")).run { txn
      ->
      txn.requireScrubFence(provider, operation, etag)
      val row =
        txn.readRow(TABLE, Key.of(provider, operation, publicationToken), COLUMNS)
          ?: throw PublicationFailure(Failure.PUBLICATION_NOT_PREPARED)
      val publication = row.asPublication()
      require(publishedGeneration != publication.original.generation)
      val sizeRequired = publication.target is Raw
      require((publishedSize != null) == sizeRequired)
      if (!row.isNull("PublishedGeneration")) {
        if (row.getLong("PublishedGeneration") != publishedGeneration) {
          throw PublicationFailure(Failure.PUBLICATION_REPLAY_MISMATCH)
        }
        val committedSize =
          if (row.isNull("PublishedSizeBytes")) null else row.getLong("PublishedSizeBytes")
        if (sizeRequired && committedSize == null) {
          throw PublicationFailure(Failure.PUBLICATION_REPLAY_UNAVAILABLE)
        }
        if (committedSize != publishedSize) {
          throw PublicationFailure(Failure.PUBLICATION_REPLAY_MISMATCH)
        }
        return@run
      }
      val references = txn.checkReferences(provider, publication)
      for (reference in references) {
        when (val target = publication.target) {
          Raw ->
            txn.bufferUpdateMutation("RawImpressionUploadFile") {
              set("DataProviderResourceId").to(provider)
              set("RawImpressionUploadId").to(reference.getLong("RawImpressionUploadId"))
              set("FileId").to(reference.getLong("FileId"))
              // Preserve the part of the Create request that publication changes.
              set("CreateBlobGeneration").to(reference.getLong("CreateBlobGeneration"))
              set("CreateSizeBytes").to(reference.getLong("CreateSizeBytes"))
              set("BlobGeneration").to(publishedGeneration)
              set("SizeBytes").to(checkNotNull(publishedSize))
              set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
            }
          is Rank ->
            txn.bufferUpdateMutation("RankIndexBlob") {
              set("DataProviderResourceId").to(provider)
              set("RawImpressionUploadId").to(reference.getLong("RawImpressionUploadId"))
              set("RankIndexBlobId").to(reference.getLong("RankIndexBlobId"))
              set("BlobChecksum")
                .to(GcloudByteArray.copyFrom(target.details.newChecksum.toByteArray()))
              set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
            }
        }
      }
      txn.bufferUpdateMutation(TABLE) {
        set("DataProviderResourceId").to(provider)
        set("OperationId").to(operation)
        set("PublicationId").to(publicationToken)
        set("PublishedGeneration").to(publishedGeneration)
        set("PublishedSizeBytes").to(publishedSize)
        set("CommitTime").to(Value.COMMIT_TIMESTAMP)
      }
    }
  }

  private suspend fun AsyncDatabaseClient.ReadContext.requireScrubFence(
    provider: String,
    operation: String,
    etag: String,
  ) {
    val fence = getVidLabelingEvictionFence(provider)
    if (
      fence?.evictionOperationId != operation ||
        fence?.state != VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
    ) {
      throw PublicationFailure(Failure.FENCE_NOT_READY)
    }
    if (fence.etag != etag) throw PublicationFailure(Failure.FENCE_ETAG_MISMATCH)
  }

  private suspend fun AsyncDatabaseClient.ReadContext.requireNoHealingPins(provider: String) {
    if (hasPendingVidLabelingCorrection(provider) || hasVidLabelingHealingDispatchGate(provider)) {
      throw PublicationFailure(Failure.HEALING_PINS_PRESENT)
    }
  }

  private suspend fun AsyncDatabaseClient.ReadContext.checkReferences(
    provider: String,
    publication: Publication,
  ): List<Struct> {
    val original = publication.original
    return when (val target = publication.target) {
      Raw -> {
        val sql =
          """
          SELECT RawImpressionUploadId, FileId,
                 COALESCE(CreateBlobGeneration, BlobGeneration) AS CreateBlobGeneration,
                 COALESCE(CreateSizeBytes, SizeBytes) AS CreateSizeBytes
          FROM RawImpressionUploadFile
          WHERE DataProviderResourceId = @provider AND BlobUri = @uri
            AND BlobGeneration = @generation AND DeleteTime IS NULL
          """
            .trimIndent()
        executeQuery(
            statement(sql) {
              bind("provider").to(provider)
              bind("uri").to(original.uri)
              bind("generation").to(original.generation)
            }
          )
          .toList()
          .also { if (it.isEmpty()) throw PublicationFailure(Failure.REGISTRATION_CHANGED) }
      }
      is Rank -> {
        val details = target.details
        val sql =
          """
          SELECT R.RawImpressionUploadId, R.RankIndexBlobId, R.BlobUri, R.BlobChecksum
          FROM RankIndexBlob AS R JOIN RawImpressionUpload AS U
            ON U.DataProviderResourceId = R.DataProviderResourceId
              AND U.RawImpressionUploadId = R.RawImpressionUploadId
          WHERE R.DataProviderResourceId = @provider
            AND U.RawImpressionUploadResourceId = @upload
            AND R.RankIndexBlobResourceId = @rank AND R.DeleteTime IS NULL
          """
            .trimIndent()
        val rows =
          executeQuery(
              statement(sql) {
                bind("provider").to(provider)
                bind("upload").to(details.rawImpressionUploadResourceId)
                bind("rank").to(details.rankIndexBlobResourceId)
              }
            )
            .toList()
        val row = rows.singleOrNull()
        val matches =
          row != null &&
            resolveRankUri(provider, row.getString("BlobUri")) == original.uri &&
            (if (row.isNull("BlobChecksum")) details.oldChecksum.isEmpty
            else
              row
                .getBytes("BlobChecksum")
                .toByteArray()
                .contentEquals(details.oldChecksum.toByteArray()))
        if (!matches) throw PublicationFailure(Failure.REGISTRATION_CHANGED)
        rows
      }
    }
  }

  private fun resolveRankUri(provider: String, registeredUri: String): String? {
    if (registeredUri.startsWith("gs://")) return registeredUri
    val prefix = rankStoragePrefixes[provider]?.trimEnd('/') ?: return null
    val bucket = prefix.removePrefix("gs://").substringBefore('/')
    return "gs://$bucket/$registeredUri".takeIf { it.startsWith("$prefix/") }
  }

  private fun Struct.asPublication(): Publication {
    val target =
      if (isNull("RankPublication")) Raw
      else
        Rank(
          ImpressionScrubPublication.Rank.parseFrom(getBytes("RankPublication").toByteArray())
            .toBuilder()
            .setUnknownFields(com.google.protobuf.UnknownFieldSet.getDefaultInstance())
            .build()
        )
    return Publication(
      ObjectVersion(getString("OriginalUri"), getLong("OriginalGeneration")),
      ObjectVersion(getString("StagedUri"), getLong("StagedGeneration")),
      target,
    )
  }

  companion object {
    private val PUBLICATION_TOKEN = Regex("[A-Za-z0-9_-]{43}")
    private val COLUMNS =
      listOf(
        "OriginalUri",
        "OriginalGeneration",
        "StagedUri",
        "StagedGeneration",
        "RankPublication",
        "PublishedGeneration",
        "PublishedSizeBytes",
      )
  }
}

private const val TABLE = "ImpressionScrubPublication"

/** Used while releasing the shared DataProvider fence to prevent orphaned publications. */
suspend fun AsyncDatabaseClient.ReadContext.hasPendingImpressionScrubPublication(
  provider: String,
  operation: String,
): Boolean =
  executeQuery(
      statement(
        """
      SELECT PublicationId FROM $TABLE@{FORCE_INDEX=ImpressionScrubPublicationByOperationAndPublishedGeneration}
      WHERE DataProviderResourceId = @provider AND OperationId = @operation
        AND PublishedGeneration IS NULL LIMIT 1
      """
          .trimIndent()
      ) {
        bind("provider").to(provider)
        bind("operation").to(operation)
      }
    )
    .firstOrNull() != null
