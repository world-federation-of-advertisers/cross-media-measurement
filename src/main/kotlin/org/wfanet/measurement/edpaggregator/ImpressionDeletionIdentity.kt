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

package org.wfanet.measurement.edpaggregator

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID

object ImpressionDeletionIdentity {
  /** Stable provider-scoped UUID for the accepted request's publication journal and fence. */
  fun deletionPublicationOperationId(dataProviderId: String, deletionId: String): String =
    operationId("dataProviders/$dataProviderId/impressionDeletions/$deletionId")

  /** Rank cleanup and raw publication have independent WorkItem attempt counters. */
  fun deletionRankCleanupOperationId(dataProviderId: String, deletionId: String): String =
    operationId("dataProviders/$dataProviderId/impressionDeletions/$deletionId/ranks")

  private fun operationId(material: String): String {
    val digest = MessageDigest.getInstance("SHA-256").digest(material.encodeToByteArray())
    // The existing fence accepts UUID4-format operation IDs.
    digest[6] = ((digest[6].toInt() and 0x0f) or 0x40).toByte()
    digest[8] = ((digest[8].toInt() and 0x3f) or 0x80).toByte()
    val bytes = ByteBuffer.wrap(digest)
    return UUID(bytes.long, bytes.long).toString()
  }
}
