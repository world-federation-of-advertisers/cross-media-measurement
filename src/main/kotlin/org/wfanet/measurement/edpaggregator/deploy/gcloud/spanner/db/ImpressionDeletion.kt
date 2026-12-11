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

import com.google.cloud.Timestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Struct
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionPublicationOperationId
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionRankCleanupOperationId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletion.State
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionDetails

suspend fun AsyncDatabaseClient.ReadContext.getActiveImpressionDeletionId(
  provider: String
): String? =
  readRow("ActiveImpressionDeletions", Key.of(provider), listOf("ImpressionDeletionResourceId"))
    ?.getString("ImpressionDeletionResourceId")

/** Identifies the provider's active coordinated deletion for a publication or fence operation. */
suspend fun AsyncDatabaseClient.ReadContext.hasActiveImpressionDeletion(
  provider: String,
  operation: String,
  allowPreparing: Boolean,
  allowRanksCleaned: Boolean = true,
): Boolean {
  val state = getFenceDeletion(provider, operation, listOf("State"))?.state()
  return when (state) {
    State.PREPARING -> allowPreparing
    State.APPLYING -> true
    State.RANKS_CLEANED -> allowRanksCleaned
    else -> false
  }
}

data class ImpressionDeletionFencePolicy(val cutoff: Timestamp, val holdsRankWork: Boolean)

/**
 * Old uploads stay paused; a rank cleanup also pauses workers that use rank maps until
 * verification.
 */
suspend fun AsyncDatabaseClient.ReadContext.getImpressionDeletionFencePolicy(
  provider: String,
  operation: String,
): ImpressionDeletionFencePolicy? {
  val row =
    getFenceDeletion(provider, operation, listOf("State", "Details", "CreateTime")) ?: return null
  return row.toFencePolicy()
}

/** Reads the policy for the active deletion, including while the worker prepares files. */
suspend fun AsyncDatabaseClient.ReadContext.getActiveImpressionDeletionFencePolicy(
  provider: String
): ImpressionDeletionFencePolicy? = readActiveImpressionDeletion(provider)?.toFencePolicy()

/** Preserves registration safeguards after a partially applied attempt releases its fence. */
suspend fun AsyncDatabaseClient.ReadContext.getApplyingImpressionDeletionFencePolicy(
  provider: String
): ImpressionDeletionFencePolicy? =
  readActiveImpressionDeletion(provider)
    ?.takeIf { it.state() in setOf(State.APPLYING, State.RANKS_CLEANED) }
    ?.toFencePolicy()

private suspend fun AsyncDatabaseClient.ReadContext.readActiveImpressionDeletion(
  provider: String
): Struct? {
  val id = getActiveImpressionDeletionId(provider) ?: return null
  return readRow(
    "ImpressionDeletions",
    Key.of(provider, id),
    listOf("State", "Details", "CreateTime"),
  )
}

private fun Struct.toFencePolicy(): ImpressionDeletionFencePolicy? {
  val state = state()
  if (state !in setOf(State.PREPARING, State.APPLYING, State.RANKS_CLEANED)) return null
  val details = ImpressionDeletionDetails.parseFrom(getBytes("Details").toByteArray())
  return ImpressionDeletionFencePolicy(
    getTimestamp("CreateTime"),
    holdsRankWork = details.purgeRankMaps && state != State.RANKS_CLEANED,
  )
}

private fun Struct.state(): State? = State.forNumber(getLong("State").toInt())

private suspend fun AsyncDatabaseClient.ReadContext.getFenceDeletion(
  provider: String,
  operation: String,
  columns: List<String>,
): Struct? {
  val id = getActiveImpressionDeletionId(provider) ?: return null
  val raw = deletionPublicationOperationId(provider, id)
  val ranks = deletionRankCleanupOperationId(provider, id)
  if (operation != raw && operation != ranks) return null
  val row =
    readRow(
      "ImpressionDeletions",
      Key.of(provider, id),
      (columns + listOf("Details", "State")).distinct(),
    ) ?: return null
  val details = ImpressionDeletionDetails.parseFrom(row.getBytes("Details").toByteArray())
  val expected = if (details.purgeRankMaps && row.state() != State.RANKS_CLEANED) ranks else raw
  return row.takeIf { operation == expected }
}
