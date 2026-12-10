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
): Boolean {
  val state = getFenceDeletion(provider, operation, listOf("State"))?.getLong("State")
  return state == State.APPLYING.number.toLong() ||
    (allowPreparing && state == State.PREPARING.number.toLong())
}

/**
 * Returns the cutoff for a coordinated deletion that only changes raw storage.
 *
 * A rank cleanup still uses the provider-wide drain: an active rank writer can publish a new
 * cumulative map seeded from an older map even if the upload itself only contains clean rows.
 */
suspend fun AsyncDatabaseClient.ReadContext.getRawOnlyDeletionFenceCutoff(
  provider: String,
  operation: String,
): Timestamp? {
  val row =
    getFenceDeletion(provider, operation, listOf("State", "Details", "CreateTime")) ?: return null
  val state = State.forNumber(row.getLong("State").toInt())
  if (state != State.PREPARING && state != State.APPLYING) return null
  val details = ImpressionDeletionDetails.parseFrom(row.getBytes("Details").toByteArray())
  return if (details.purgeRankMaps) null else row.getTimestamp("CreateTime")
}

/** Returns the durable registration cutoff after publication has started. */
suspend fun AsyncDatabaseClient.ReadContext.getApplyingImpressionDeletionRegistrationCutoff(
  provider: String
): Timestamp? {
  val id = getActiveImpressionDeletionId(provider) ?: return null
  val row =
    readRow("ImpressionDeletions", Key.of(provider, id), listOf("State", "CreateTime"))
      ?: return null
  return row.getTimestamp("CreateTime").takeIf {
    row.getLong("State") == State.APPLYING.number.toLong()
  }
}

private suspend fun AsyncDatabaseClient.ReadContext.getFenceDeletion(
  provider: String,
  operation: String,
  columns: List<String>,
): Struct? {
  val id = getActiveImpressionDeletionId(provider) ?: return null
  if (deletionPublicationOperationId(provider, id) != operation) return null
  return readRow("ImpressionDeletions", Key.of(provider, id), columns)
}
