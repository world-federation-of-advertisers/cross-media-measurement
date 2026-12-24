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
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchy
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.EventGroupKt.entityKey
import org.wfanet.measurement.kingdom.common.EntityPaths

/** All EventGroup hierarchies for one DataProvider at a single snapshot. */
class EventGroupHierarchies(hierarchies: List<EventGroupHierarchy>) {
  /** The active levels from the root through this level, and its next active child type. */
  class ActiveLevel internal constructor(val levels: List<Level>, val childType: String?)

  private val activeByType = mutableMapOf<String, ActiveLevel>()
  private val pendingTypes = mutableSetOf<String>()

  init {
    for (hierarchy in hierarchies) {
      val levels = hierarchy.details.levelsList
      val activePrefix = levels.takeWhile { it.state == Level.State.ACTIVE }
      for ((index, level) in levels.withIndex()) {
        val type = level.entityType
        check(EntityPaths.isUrlSafeId(type)) { "A hierarchy entity type must be URL-safe." }
        check(type !in activeByType && type !in pendingTypes) {
          "An entity type occurs more than once in the hierarchy configuration."
        }
        if (index < activePrefix.size) {
          activeByType[type] =
            ActiveLevel(levels.subList(0, index + 1), activePrefix.getOrNull(index + 1)?.entityType)
        } else {
          pendingTypes.add(type)
        }
      }
    }
  }

  fun isActive(entityType: String): Boolean = entityType in activeByType

  fun isPending(entityType: String): Boolean = entityType in pendingTypes

  fun requireWritable(entityType: String) {
    if (isPending(entityType)) {
      throw EventGroupHierarchyLevelStateIllegalException(entityType)
    }
  }

  fun activeLevelsFor(entityType: String): List<Level>? = activeByType[entityType]?.levels

  fun levelForPath(path: List<EventGroup.EntityKey>): ActiveLevel? {
    val type = path.lastOrNull()?.entityType ?: return null
    val level = activeByType[type] ?: return null
    if (level.levels.size != path.size) return null
    for ((index, key) in path.withIndex()) {
      if (
        key.entityType != level.levels[index].entityType || !EntityPaths.isUrlSafeId(key.entityId)
      ) {
        return null
      }
    }
    return level
  }

  fun childType(path: List<EventGroup.EntityKey>): String? = levelForPath(path)?.childType

  /** Derives a path from a keyed EventGroup's configured metadata fields. */
  fun derivePath(
    key: EventGroup.EntityKey,
    metadata: Map<String, Value>,
  ): List<EventGroup.EntityKey>? {
    val levels = activeLevelsFor(key.entityType) ?: return null
    val path =
      levels.map { level ->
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
