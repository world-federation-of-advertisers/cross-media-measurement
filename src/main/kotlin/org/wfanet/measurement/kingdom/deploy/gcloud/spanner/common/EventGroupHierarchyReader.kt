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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common

import com.google.protobuf.Value
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bind
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyState
import org.wfanet.measurement.internal.kingdom.EventGroupKt.entityKey

/** Active prefixes and pending entity types for one DataProvider at a single snapshot. */
class EventGroupHierarchyLevels(
  val activeByType: Map<String, List<Level>>,
  val pendingTypes: Set<String>,
) {
  fun requireWritable(entityType: String) {
    if (entityType in pendingTypes) {
      throw EventGroupHierarchyConflictException(
        "The EventGroup hierarchy level is pending activation."
      )
    }
  }
}

suspend fun readHierarchyLevels(
  readContext: AsyncDatabaseClient.ReadContext,
  dataProviderId: InternalId,
): EventGroupHierarchyLevels {
  val query =
    statement(
      """
      SELECT EventGroupHierarchyDetails
      FROM EventGroupHierarchies
      WHERE DataProviderId = @dataProviderId
      """
        .trimIndent()
    ) {
      bind("dataProviderId" to dataProviderId)
    }
  val activeByType = mutableMapOf<String, List<Level>>()
  val pendingTypes = mutableSetOf<String>()
  readContext.executeQuery(query).collect { row ->
    val levels =
      row
        .getProtoMessage(
          "EventGroupHierarchyDetails",
          EventGroupHierarchyDetails.getDefaultInstance(),
        )
        .levelsList
    val activePrefix = levels.takeWhile { it.state == EventGroupHierarchyState.ACTIVE }
    for ((index, level) in levels.withIndex()) {
      val type = level.entityType
      check(EventGroupHierarchyPath.isUrlSafeId(type)) {
        "A hierarchy entity type must be URL-safe."
      }
      check(type !in activeByType && type !in pendingTypes) {
        "An entity type occurs more than once in the hierarchy configuration."
      }
      if (index < activePrefix.size) {
        activeByType[type] = activePrefix
      } else {
        pendingTypes.add(type)
      }
    }
  }
  return EventGroupHierarchyLevels(activeByType, pendingTypes)
}

/** Uses a stored path when present or derives one from the configured legacy ID keys. */
fun effectiveEventGroupPath(
  eventGroup: EventGroup,
  hierarchies: Map<String, List<Level>>,
): List<EventGroup.EntityKey>? {
  if (eventGroup.entityPathCount > 0) return eventGroup.entityPathList
  val levels = hierarchies[eventGroup.entityKey.entityType] ?: return null
  val metadata = eventGroup.entityMetadata.fieldsMap
  val levelIndex = levels.indexOfFirst { it.entityType == eventGroup.entityKey.entityType }
  val path =
    levels.take(levelIndex + 1).map { level ->
      val value = metadata[level.idEntityMetadataKey]
      if (
        value?.kindCase != Value.KindCase.STRING_VALUE ||
          !EventGroupHierarchyPath.isUrlSafeId(value.stringValue)
      ) {
        return null
      }
      entityKey {
        entityType = level.entityType
        entityId = value.stringValue
      }
    }
  return path.takeIf { it.lastOrNull() == eventGroup.entityKey }
}
