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
import com.google.cloud.Timestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.KeySet
import com.google.cloud.spanner.Options
import com.google.cloud.spanner.Struct
import com.google.cloud.spanner.Value
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import java.util.UUID
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.copy

/** A journal owned by EDPA metadata storage. Only call it from the trusted scrub service. */
class ImpressionScrubPublicationJournal(
  private val database: AsyncDatabaseClient,
  private val rankStoragePrefixes: Map<String, String> = emptyMap(),
  private val requireAcceptedDeletion: Boolean = false,
  private val managedRawStoragePrefixes: Map<String, String> = emptyMap(),
  private val originalBlobCreateTimeLookup: (suspend (String, Long) -> Timestamp?)? = null,
) {
  enum class Failure {
    DELETION_NOT_ACTIVE,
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

  data class RelocatedRaw(val uri: String) : Target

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
      if (target is Rank) {
        val destination = target.details.replacementBlobUri
        require(
          destination != original.uri &&
            destination != staged.uri &&
            destination.substringBeforeLast('/') == original.uri.substringBeforeLast('/') &&
            REPLACEMENT_OBJECT_NAME.matches(destination.substringAfterLast('/'))
        ) {
          "Rank replacements must use a new scrubbed rank object in the original directory"
        }
      }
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

  /** Selects the managed object name from the verified provider scope and original generation. */
  fun relocatedRawPublication(
    provider: String,
    original: ObjectVersion,
    staged: ObjectVersion,
  ): Publication {
    val publication = Publication(original, staged, Raw)
    return publication.copy(target = RelocatedRaw(managedDestination(provider, publication)))
  }

  private fun managedDestination(provider: String, publication: Publication): String {
    val prefix =
      requireNotNull(managedRawStoragePrefixes[provider]) {
          "The provider has no managed raw storage"
        }
        .trimEnd('/')
    return "$prefix/impression-${publication.token}.parquet"
  }

  suspend fun prepare(
    provider: String,
    operation: String,
    etag: String,
    publication: Publication,
  ): String {
    // Capture legacy source metadata while the original exact version may still be readable.
    // Keep the external read outside the Spanner transaction and journal it before publication.
    val lookup = originalBlobCreateTimeLookup
    val verifiedOriginalTime =
      if (
        lookup != null &&
          publication.target !is Rank &&
          requiresSourceTime(provider, publication.original)
      ) {
        lookup(publication.original.uri, publication.original.generation)
      } else {
        null
      }
    val runner =
      database.readWriteTransaction(Options.tag("action=prepareImpressionScrubPublication"))
    return runner.run { txn ->
      txn.requireActiveDeletion(
        provider,
        operation,
        allowPreparing = false,
        allowRanksCleaned = publication.target !is Rank,
      )
      txn.requireScrubFence(provider, operation, etag)
      val relocationUri = (publication.target as? RelocatedRaw)?.uri
      if (relocationUri != null) {
        require(
          relocationUri == managedDestination(provider, publication) &&
            relocationUri != publication.original.uri &&
            relocationUri != publication.staged.uri
        ) {
          "The relocated raw replacement is outside the provider's managed storage"
        }
      }
      val existing = txn.readRow(TABLE, Key.of(provider, operation, publication.token), COLUMNS)
      if (existing != null) {
        val previous = existing.asPublication()
        val redirect = previous != publication
        if (redirect) {
          // An EDP upload can displace an in-place publication after Prepare. The replacement
          // stays pinned; only an uncommitted journal entry may switch to its managed
          // destination.
          if (
            relocationUri == null ||
              !existing.isNull("PublishedGeneration") ||
              previous.copy(target = publication.target) != publication ||
              previous.target != Raw
          ) {
            throw PublicationFailure(Failure.PUBLICATION_REPLAY_MISMATCH)
          }
          txn.checkRawReferences(provider, publication.original)
        }
        val saveSourceTime =
          verifiedOriginalTime != null &&
            existing.isNull("PublishedGeneration") &&
            existing.isNull("VerifiedOriginalBlobCreateTime")
        if (redirect || saveSourceTime) {
          txn.bufferUpdateMutation(TABLE) {
            set("DataProviderResourceId").to(provider)
            set("OperationId").to(operation)
            set("PublicationId").to(publication.token)
            if (redirect) set("RawReplacementUri").to(checkNotNull(relocationUri))
            if (saveSourceTime) set("VerifiedOriginalBlobCreateTime").to(verifiedOriginalTime)
          }
        }
        return@run publication.token
      }
      val hasConflict =
        if (publication.target is Rank) {
          txn.hasPendingImpressionScrubPublication(provider, operation)
        } else {
          txn.hasPendingPublicationForRawUri(provider, operation, publication.original.uri)
        }
      if (hasConflict) {
        throw PublicationFailure(Failure.PUBLICATION_PENDING)
      }
      txn.requireNoHealingPins(provider)
      when (val target = publication.target) {
        Raw,
        is RelocatedRaw -> txn.checkRawReferences(provider, publication.original)
        is Rank -> {
          txn.checkRankReference(provider, publication.original, target)
          txn.checkNewRankUri(provider, target)
        }
      }
      txn.bufferInsertMutation(TABLE) {
        set("DataProviderResourceId").to(provider)
        set("OperationId").to(operation)
        set("PublicationId").to(publication.token)
        set("OriginalUri").to(publication.original.uri)
        set("OriginalGeneration").to(publication.original.generation)
        set("StagedUri").to(publication.staged.uri)
        set("StagedGeneration").to(publication.staged.generation)
        if (relocationUri != null) set("RawReplacementUri").to(relocationUri)
        if (verifiedOriginalTime != null)
          set("VerifiedOriginalBlobCreateTime").to(verifiedOriginalTime)
        val rank = publication.target as? Rank
        rank?.let { set("RankPublication").to(GcloudByteArray.copyFrom(it.details.toByteArray())) }
      }
      publication.token
    }
  }

  /** Loads one unfinished publication so a resumed worker can reconcile its exact staged bytes. */
  suspend fun pending(provider: String, operation: String, etag: String): List<Publication> =
    database.readOnlyTransaction().use { txn ->
      txn.requireActiveDeletion(provider, operation, allowPreparing = true)
      txn.requireScrubFence(provider, operation, etag)
      val pending =
        txn
          .executeQuery(
            statement(
              """
          SELECT ${COLUMNS.joinToString(", ")} FROM $TABLE@{FORCE_INDEX=ImpressionScrubPublicationByOperationAndPublishedGeneration}
          WHERE DataProviderResourceId = @provider AND OperationId = @operation
            AND PublishedGeneration IS NULL ORDER BY PublicationId LIMIT 1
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
    etag: String,
    publicationToken: String,
    publishedGeneration: Long,
    publishedSize: Long?,
  ) {
    require(PUBLICATION_TOKEN.matches(publicationToken))
    require(publishedGeneration > 0 && (publishedSize == null || publishedSize > 0))
    database.readWriteTransaction(Options.tag("action=commitImpressionScrubPublication")).run { txn
      ->
      txn.requireActiveDeletion(provider, operation, allowPreparing = false)
      txn.requireScrubFence(provider, operation, etag)
      val row =
        txn.readRow(TABLE, Key.of(provider, operation, publicationToken), COLUMNS)
          ?: throw PublicationFailure(Failure.PUBLICATION_NOT_PREPARED)
      val publication = row.asPublication()
      val sizeRequired = publication.target == Raw || publication.target is RelocatedRaw
      require((publishedSize != null) == sizeRequired)
      if (publication.target == Raw) require(publishedGeneration != publication.original.generation)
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
      if (publication.target is Rank) {
        txn.requireActiveDeletion(
          provider,
          operation,
          allowPreparing = false,
          allowRanksCleaned = false,
        )
      }
      when (val target = publication.target) {
        Raw,
        is RelocatedRaw -> {
          for (reference in txn.checkRawReferences(provider, publication.original)) {
            val sourceUri = reference.getString("ReplacementSourceBlobUri")
            val sourceGeneration = reference.getLong("ReplacementSourceBlobGeneration")
            txn.bufferUpdateMutation("RawImpressionUploadFile") {
              set("DataProviderResourceId").to(provider)
              set("RawImpressionUploadId").to(reference.getLong("RawImpressionUploadId"))
              set("FileId").to(reference.getLong("FileId"))
              // Preserve the part of the Create request that publication changes.
              set("CreateBlobGeneration").to(reference.getLong("CreateBlobGeneration"))
              set("CreateSizeBytes").to(reference.getLong("CreateSizeBytes"))
              set("ReplacementSourceBlobUri").to(sourceUri)
              set("ReplacementSourceBlobGeneration").to(sourceGeneration)
              if (
                reference.isNull("SourceBlobCreateTime") &&
                  sourceUri == publication.original.uri &&
                  sourceGeneration == publication.original.generation &&
                  !row.isNull("VerifiedOriginalBlobCreateTime")
              ) {
                set("SourceBlobCreateTime").to(row.getTimestamp("VerifiedOriginalBlobCreateTime"))
              }
              if (target is RelocatedRaw) {
                set("CreateBlobUri").to(reference.getString("CreateBlobUri"))
                set("BlobUri").to(target.uri)
              }
              set("BlobGeneration").to(publishedGeneration)
              set("SizeBytes").to(checkNotNull(publishedSize))
              set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
            }
          }
        }
        is Rank -> {
          val original = txn.checkRankReference(provider, publication.original, target)
          txn.checkNewRankUri(provider, target)
          txn.replaceRankIndexBlob(provider, original, target)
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

  private suspend fun AsyncDatabaseClient.ReadContext.requireActiveDeletion(
    provider: String,
    operation: String,
    allowPreparing: Boolean,
    allowRanksCleaned: Boolean = true,
  ) {
    if (
      requireAcceptedDeletion &&
        !hasActiveImpressionDeletion(provider, operation, allowPreparing, allowRanksCleaned)
    ) {
      throw PublicationFailure(Failure.DELETION_NOT_ACTIVE)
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
    val healingPinsPresent =
      if (requireAcceptedDeletion) {
        // The accepted deletion prevents new healing from starting. Pending corrections cannot
        // prevent cleanup; otherwise neither the correction nor the deletion could finish.
        hasExecutingUploadHealingOperation(provider)
      } else {
        hasPendingVidLabelingCorrection(provider) || hasVidLabelingHealingDispatchGate(provider)
      }
    if (healingPinsPresent) {
      throw PublicationFailure(Failure.HEALING_PINS_PRESENT)
    }
  }

  private suspend fun requiresSourceTime(provider: String, original: ObjectVersion): Boolean =
    database.singleUse().use { txn ->
      txn
        .executeQuery(
          statement(
            """
            SELECT 1 FROM RawImpressionUploadFile@{FORCE_INDEX=RawImpressionUploadFileByBlobUriAndGeneration}
            WHERE DataProviderResourceId = @provider AND BlobUri = @uri
              AND BlobGeneration = @generation AND DeleteTime IS NULL
              AND SourceBlobCreateTime IS NULL
              AND COALESCE(ReplacementSourceBlobUri, CreateBlobUri, BlobUri) = @uri
              AND COALESCE(ReplacementSourceBlobGeneration, CreateBlobGeneration, BlobGeneration) = @generation
            LIMIT 1
            """
              .trimIndent()
          ) {
            bind("provider").to(provider)
            bind("uri").to(original.uri)
            bind("generation").to(original.generation)
          }
        )
        .firstOrNull() != null
    }

  private suspend fun AsyncDatabaseClient.ReadContext.checkRawReferences(
    provider: String,
    original: ObjectVersion,
  ): List<Struct> =
    executeQuery(
        statement(
          """
          SELECT RawImpressionUploadId, FileId,
                 COALESCE(CreateBlobUri, BlobUri) AS CreateBlobUri,
                 COALESCE(CreateBlobGeneration, BlobGeneration) AS CreateBlobGeneration,
                 COALESCE(CreateSizeBytes, SizeBytes) AS CreateSizeBytes,
                 COALESCE(ReplacementSourceBlobUri, CreateBlobUri, BlobUri) AS ReplacementSourceBlobUri,
                 COALESCE(ReplacementSourceBlobGeneration, CreateBlobGeneration, BlobGeneration)
                   AS ReplacementSourceBlobGeneration,
                 SourceBlobCreateTime
          FROM RawImpressionUploadFile
          WHERE DataProviderResourceId = @provider AND BlobUri = @uri
            AND BlobGeneration = @generation AND DeleteTime IS NULL
          """
            .trimIndent()
        ) {
          bind("provider").to(provider)
          bind("uri").to(original.uri)
          bind("generation").to(original.generation)
        }
      )
      .toList()
      .also { if (it.isEmpty()) throw PublicationFailure(Failure.REGISTRATION_CHANGED) }

  private suspend fun AsyncDatabaseClient.ReadContext.checkRankReference(
    provider: String,
    original: ObjectVersion,
    target: Rank,
  ): RankIndexBlobResult {
    val details = target.details
    val row =
      getRankIndexBlobByResourceId(
        provider,
        details.rawImpressionUploadResourceId,
        details.rankIndexBlobResourceId,
      ) ?: throw PublicationFailure(Failure.REGISTRATION_CHANGED)
    val rank = row.rankIndexBlob
    if (
      rank.hasDeleteTime() ||
        resolveRankUri(provider, rank.blobUri) != original.uri ||
        rank.blobChecksum != details.oldChecksum
    ) {
      throw PublicationFailure(Failure.REGISTRATION_CHANGED)
    }
    return row
  }

  private suspend fun AsyncDatabaseClient.ReadContext.checkNewRankUri(
    provider: String,
    target: Rank,
  ) {
    val destination = target.details.replacementBlobUri
    val bucketRelative = destination.removePrefix("gs://").substringAfter('/')
    val existing =
      executeQuery(
          statement(
            "SELECT 1 FROM RankIndexBlob WHERE DataProviderResourceId = @provider AND BlobUri IN UNNEST(@uris) LIMIT 1"
          ) {
            bind("provider").to(provider)
            bind("uris").toStringArray(listOf(destination, bucketRelative))
          }
        )
        .firstOrNull()
    if (existing != null) throw PublicationFailure(Failure.REGISTRATION_CHANGED)
  }

  private suspend fun AsyncDatabaseClient.TransactionContext.replaceRankIndexBlob(
    provider: String,
    original: RankIndexBlobResult,
    target: Rank,
  ) {
    val rank = original.rankIndexBlob
    val id =
      IdGenerator.Default.generateNewId { id ->
        rankIndexBlobExists(provider, original.rawImpressionUploadId, id)
      }
    // Swap ownership of the natural key while preserving the rest of the old resource.
    bufferUpdateMutation("RankIndexBlob") {
      set("DataProviderResourceId").to(provider)
      set("RawImpressionUploadId").to(original.rawImpressionUploadId)
      set("RankIndexBlobId").to(original.rankIndexBlobId)
      set("ReplacementRankIndexBlobId").to(id)
      set("DeleteTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }
    val destination = target.details.replacementBlobUri
    insertRankIndexBlob(
      rawImpressionUploadId = original.rawImpressionUploadId,
      rankIndexBlobId = id,
      rankIndexBlobResourceId = "rankIndexBlob-${UUID.randomUUID()}",
      dataProviderResourceId = provider,
      createRequestId = "",
      rankIndexBlob =
        rank.copy {
          blobUri =
            if (rank.blobUri.startsWith("gs://")) destination
            else destination.removePrefix("gs://").substringAfter('/')
          blobChecksum = target.details.newChecksum
        },
      snapshotTime =
        if (rank.blobType != BlobType.BLOB_TYPE_SNAPSHOT) null
        else if (rank.hasSnapshotTime()) rank.snapshotTime else rank.createTime,
      snapshotOrderKey =
        if (rank.blobType == BlobType.BLOB_TYPE_SNAPSHOT) {
          rank.snapshotOrderKey.ifEmpty { rank.rankIndexBlobResourceId }
        } else null,
    )
  }

  private fun resolveRankUri(provider: String, registeredUri: String): String? {
    if (registeredUri.startsWith("gs://")) return registeredUri
    val prefix = rankStoragePrefixes[provider]?.trimEnd('/') ?: return null
    val bucket = prefix.removePrefix("gs://").substringBefore('/')
    return "gs://$bucket/$registeredUri".takeIf { it.startsWith("$prefix/") }
  }

  private fun Struct.asPublication(): Publication {
    val target =
      when {
        !isNull("RawReplacementUri") -> RelocatedRaw(getString("RawReplacementUri"))
        !isNull("RankPublication") ->
          Rank(
            ImpressionScrubPublication.Rank.parseFrom(getBytes("RankPublication").toByteArray())
              .toBuilder()
              .setUnknownFields(com.google.protobuf.UnknownFieldSet.getDefaultInstance())
              .build()
          )
        else -> Raw
      }
    return Publication(
      ObjectVersion(getString("OriginalUri"), getLong("OriginalGeneration")),
      ObjectVersion(getString("StagedUri"), getLong("StagedGeneration")),
      target,
    )
  }

  companion object {
    private val REPLACEMENT_OBJECT_NAME =
      Regex("scrubbed-rank-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
    private val PUBLICATION_TOKEN = Regex("[A-Za-z0-9_-]{43}")
    private val COLUMNS =
      listOf(
        "OriginalUri",
        "OriginalGeneration",
        "StagedUri",
        "StagedGeneration",
        "RankPublication",
        "RawReplacementUri",
        "VerifiedOriginalBlobCreateTime",
        "PublishedGeneration",
        "PublishedSizeBytes",
      )
  }
}

private const val TABLE = "ImpressionScrubPublication"

/** Checks for unfinished publications before releasing the fence or preparing a rank map. */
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

/** Checks two index keys so prepares for different raw objects do not lock the same rows. */
private suspend fun AsyncDatabaseClient.ReadContext.hasPendingPublicationForRawUri(
  provider: String,
  operation: String,
  rawUri: String,
): Boolean =
  readUsingIndex(
      TABLE,
      "ImpressionScrubPublicationByPendingPublicationKey",
      KeySet.newBuilder()
        .addKey(Key.of(provider, operation, "rank"))
        .addKey(Key.of(provider, operation, "raw:$rawUri"))
        .build(),
      listOf("PublicationId"),
    )
    .firstOrNull() != null
