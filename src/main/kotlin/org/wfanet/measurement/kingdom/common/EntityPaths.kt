// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.kingdom.common

import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupKt.entityKey

/** Encoding and validation of EventGroup entity paths. */
object EntityPaths {
  const val DEFAULT_ENTITY_TYPE = "campaign"
  private val URL_SAFE_ID = Regex("[A-Za-z0-9._~-]+")

  fun isUrlSafeId(id: String): Boolean = URL_SAFE_ID.matches(id)

  fun isValidPath(path: List<EventGroup.EntityKey>): Boolean =
    path.all { isUrlSafeId(it.entityType) && isUrlSafeId(it.entityId) }

  /** Validates the key and path independently of the configured hierarchy. */
  fun validateEntityFields(
    eventGroup: EventGroup,
    fieldPath: String,
    invalid: (String, String) -> Nothing,
  ) {
    val key = eventGroup.entityKey
    val path = eventGroup.entityPathList
    if (eventGroup.hasEntityKey()) {
      if (!isUrlSafeId(key.entityType)) {
        invalid("$fieldPath.entity_key.entity_type", "must be URL-safe.")
      }
      if (key.entityType == DEFAULT_ENTITY_TYPE && key.entityId.isEmpty() && path.isEmpty()) return
      if (!isUrlSafeId(key.entityId)) {
        invalid(
          "$fieldPath.entity_key.entity_id",
          "must be URL-safe and may be omitted only for standalone campaigns.",
        )
      }
    }
    if (path.isEmpty()) return
    if (path.last() != key || !isValidPath(path)) {
      invalid(
        "$fieldPath.entity_path",
        "must contain URL-safe types and IDs and end at the entity key.",
      )
    }
    if (!fitsIndexKey(key.entityType, encode(path))) {
      invalid("$fieldPath.entity_path", "exceeds the Spanner index key size limit.")
    }
  }

  fun encode(path: List<EventGroup.EntityKey>): String =
    path.joinToString(separator = "") { "${it.entityType}/${it.entityId}/" }

  fun decode(storedPath: String): List<EventGroup.EntityKey> {
    val segments = storedPath.removeSuffix("/").split('/')
    check(storedPath.endsWith('/') && segments.size % 2 == 0 && segments.none(String::isEmpty))
    return segments.chunked(2).map { (type, id) ->
      entityKey {
        entityType = type
        entityId = id
      }
    }
  }

  private const val MAX_INDEX_KEY_BYTES = 8 * 1024

  /** Checks the full `EventGroupsByEntityTypePath` key, including its base-table key suffix. */
  fun fitsIndexKey(entityType: String, entityPath: String): Boolean {
    // DataProviderId, MeasurementConsumerId, and EventGroupId are INT64 columns.
    val keyBytes =
      3 * Long.SIZE_BYTES +
        entityType.toByteArray(Charsets.UTF_8).size +
        entityPath.toByteArray(Charsets.UTF_8).size
    return keyBytes <= MAX_INDEX_KEY_BYTES
  }
}
