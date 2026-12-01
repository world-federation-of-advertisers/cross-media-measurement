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
import org.wfanet.measurement.gcloud.spanner.toInt64Array
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState

/** A journal owned by EDPA metadata storage. Only call it from the trusted scrub service. */
class ImpressionScrubPublicationJournal(private val database: AsyncDatabaseClient) {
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
      require(details.catalogUri.isNotBlank())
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

    internal val id: String
      get() =
        Base64.getUrlEncoder()
          .withoutPadding()
          .encodeToString(
            MessageDigest.getInstance("SHA-256")
              .digest((original.generation.toString() + ":" + original.uri).toByteArray(UTF_8))
          )
  }

  suspend fun prepare(provider: String, operation: String, publication: Publication) {
    database.readWriteTransaction(Options.tag("action=prepareImpressionScrubPublication")).run { txn
      ->
      txn.requireScrubFence(provider, operation)
      val existing = txn.readRow(TABLE, Key.of(provider, operation, publication.id), COLUMNS)
      if (existing != null) {
        check(existing.asPublication() == publication) {
          "A different scrub publication was already prepared"
        }
        return@run
      }
      check(!txn.hasPendingImpressionScrubPublication(provider, operation)) {
        "Another scrub publication still needs reconciliation"
      }
      txn.checkReferences(provider, publication)
      txn.bufferInsertMutation(TABLE) {
        set("DataProviderResourceId").to(provider)
        set("OperationId").to(operation)
        set("PublicationId").to(publication.id)
        set("OriginalUri").to(publication.original.uri)
        set("OriginalGeneration").to(publication.original.generation)
        set("StagedUri").to(publication.staged.uri)
        set("StagedGeneration").to(publication.staged.generation)
        val rank = publication.target as? Rank
        set("SidecarUris").toStringArray(emptyList())
        set("SidecarGenerations").toInt64Array(emptyList())
        rank?.let { set("RankPublication").to(GcloudByteArray.copyFrom(it.details.toByteArray())) }
      }
    }
  }

  /** Loads any uncommitted publication so a resumed worker can reconcile the exact staged bytes. */
  suspend fun pending(provider: String, operation: String): List<Publication> =
    database.readOnlyTransaction().use { txn ->
      txn.requireScrubFence(provider, operation)
      val pending =
        txn
          .executeQuery(
            statement(
              """
          SELECT ${COLUMNS.joinToString(", ")} FROM $TABLE
          WHERE DataProviderResourceId = @provider AND OperationId = @operation
            AND PublishedGeneration IS NULL
          """
                .trimIndent()
            ) {
              bind("provider").to(provider)
              bind("operation").to(operation)
            }
          )
          .map { it.asPublication() }
          .toList()
      if (pending.isEmpty()) txn.requireNoHealingPins(provider)
      pending
    }

  /** Advances the registrations and marks the journal entry committed in the same transaction. */
  suspend fun commit(
    provider: String,
    operation: String,
    publication: Publication,
    publishedGeneration: Long,
    publishedSize: Long,
  ) {
    require(publishedGeneration > 0 && publishedGeneration != publication.original.generation)
    require(publishedSize > 0)
    database.readWriteTransaction(Options.tag("action=commitImpressionScrubPublication")).run { txn
      ->
      txn.requireScrubFence(provider, operation)
      val row =
        checkNotNull(txn.readRow(TABLE, Key.of(provider, operation, publication.id), COLUMNS)) {
          "No prepared scrub publication"
        }
      check(row.asPublication() == publication) { "The prepared scrub publication changed" }
      if (!row.isNull("PublishedGeneration")) {
        check(row.getLong("PublishedGeneration") == publishedGeneration) {
          "A different scrub generation was already committed"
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
              set("BlobGeneration").to(publishedGeneration)
              set("SizeBytes").to(publishedSize)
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
        set("PublicationId").to(publication.id)
        set("PublishedGeneration").to(publishedGeneration)
        set("CommitTime").to(Value.COMMIT_TIMESTAMP)
      }
    }
  }

  private suspend fun AsyncDatabaseClient.ReadContext.requireScrubFence(
    provider: String,
    operation: String,
  ) {
    val fence = getVidLabelingEvictionFence(provider)
    check(
      fence?.evictionOperationId == operation &&
        fence?.state == VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
    ) {
      "The scrub operation does not own a drained DataProvider fence"
    }
  }

  private suspend fun AsyncDatabaseClient.ReadContext.requireNoHealingPins(provider: String) {
    check(
      !hasPendingVidLabelingCorrection(provider) && !hasVidLabelingHealingDispatchGate(provider)
    ) {
      "A VID labeling correction still uses retained generations"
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
          SELECT RawImpressionUploadId, FileId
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
          .also {
            check(it.isNotEmpty()) { "No raw registration points to the original generation" }
          }
      }
      is Rank -> {
        val details = target.details
        val originalKey = original.uri.removePrefix("gs://").substringAfter('/')
        check(details.catalogUri == original.uri || details.catalogUri == originalKey) {
          "The rank storage object does not match its catalog entry"
        }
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
        check(
          rows.size == 1 &&
            rows.single().let {
              it.getString("BlobUri") == details.catalogUri &&
                (if (it.isNull("BlobChecksum")) details.oldChecksum.isEmpty
                else
                  it
                    .getBytes("BlobChecksum")
                    .toByteArray()
                    .contentEquals(details.oldChecksum.toByteArray()))
            }
        ) {
          "The active rank-map registration or checksum changed"
        }
        rows
      }
    }
  }

  private fun Struct.asPublication(): Publication {
    check(isNull("ModelLine")) {
      "This older labeled-impression publication is no longer supported"
    }
    val target =
      if (isNull("RankPublication")) Raw
      else
        Rank(ImpressionScrubPublication.Rank.parseFrom(getBytes("RankPublication").toByteArray()))
    return Publication(
      ObjectVersion(getString("OriginalUri"), getLong("OriginalGeneration")),
      ObjectVersion(getString("StagedUri"), getLong("StagedGeneration")),
      target,
    )
  }

  companion object {
    private val COLUMNS =
      listOf(
        "OriginalUri",
        "OriginalGeneration",
        "StagedUri",
        "StagedGeneration",
        "ModelLine",
        "RankPublication",
        "PublishedGeneration",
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
      SELECT PublicationId FROM $TABLE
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
