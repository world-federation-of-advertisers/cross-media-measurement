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
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionPublicationOperationId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletion.State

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
  val id = getActiveImpressionDeletionId(provider) ?: return false
  if (deletionPublicationOperationId(provider, id) != operation) return false
  val state =
    readRow("ImpressionDeletions", Key.of(provider, id), listOf("State"))?.getLong("State")
  return state == State.APPLYING.number.toLong() ||
    (allowPreparing && state == State.PREPARING.number.toLong())
}
