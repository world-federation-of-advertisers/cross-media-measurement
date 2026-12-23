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
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.EventGroupKt.entityKey
import org.wfanet.measurement.kingdom.common.EntityPaths

/** Active prefixes and pending entity types for one DataProvider at a single snapshot. */
class EventGroupHierarchyLevels(
  val activeByType: Map<String, List<Level>>,
  val pendingTypes: Set<String>,
) {
  fun requireWritable(entityType: String) {
    if (entityType in pendingTypes) {
      throw EventGroupHierarchyLevelStateIllegalException(entityType)
    }
  }

  companion object {
    fun from(hierarchies: List<EventGroupHierarchyDetails>): EventGroupHierarchyLevels {
      val activeByType = mutableMapOf<String, List<Level>>()
      val pendingTypes = mutableSetOf<String>()
      for (hierarchy in hierarchies) {
        val levels = hierarchy.levelsList
        val activePrefix = levels.takeWhile { it.state == Level.State.ACTIVE }
        for ((index, level) in levels.withIndex()) {
          val type = level.entityType
          check(EntityPaths.isUrlSafeId(type)) { "A hierarchy entity type must be URL-safe." }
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

    /** Derives a path from a keyed EventGroup's configured metadata fields. */
    fun derivePath(
      key: EventGroup.EntityKey,
      metadata: Map<String, Value>,
      hierarchies: Map<String, List<Level>>,
    ): List<EventGroup.EntityKey>? {
      val levels = hierarchies[key.entityType] ?: return null
      val levelIndex = levels.indexOfFirst { it.entityType == key.entityType }
      val path =
        levels.take(levelIndex + 1).map { level ->
          val value = metadata[level.idEntityMetadataKey]
          if (
            value?.kindCase != Value.KindCase.STRING_VALUE ||
              !EntityPaths.isUrlSafeId(value.stringValue)
          ) {
            return null
          }
          entityKey {
            entityType = level.entityType
            entityId = value.stringValue
          }
        }
      return path.takeIf { it.lastOrNull() == key }
    }
  }
}
