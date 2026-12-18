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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers

import com.google.protobuf.copy
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.readHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader.HierarchyKey

/** Resolves EventGroup hierarchies and metadata from a single read snapshot. */
class EventGroupHierarchyReader(
  private val loadLevels: suspend (InternalId) -> EventGroupHierarchyLevels,
  private val readMembers:
    suspend (InternalId, Set<HierarchyKey>) -> Map<HierarchyKey, EventGroupReader.Result>,
  private val readChildren:
    suspend (InternalId, InternalId, String, List<String>) -> List<EventGroupReader.Result>,
) {
  constructor(
    readContext: AsyncDatabaseClient.ReadContext
  ) : this(
    loadLevels = { readHierarchyLevels(readContext, it) },
    readMembers = { dataProviderId, keys ->
      EventGroupReader().readHierarchyMembers(readContext, dataProviderId, keys)
    },
    readChildren = { dataProviderId, measurementConsumerId, childType, paths ->
      EventGroupReader()
        .readHierarchyChildCandidates(
          readContext,
          dataProviderId,
          measurementConsumerId,
          childType,
          paths,
        )
    },
  )

  private val levelsByProvider = mutableMapOf<InternalId, EventGroupHierarchyLevels>()

  suspend fun levels(dataProviderId: InternalId): EventGroupHierarchyLevels =
    levelsByProvider.getOrPut(dataProviderId) { loadLevels(dataProviderId) }

  suspend fun withPath(row: EventGroupReader.Result): EventGroup {
    val group = row.eventGroup
    if (group.state == EventGroup.State.DELETED) return group
    if (group.entityPathCount == 0 && group.entityKey.entityId.isEmpty()) return group

    val levels = levels(row.internalDataProviderId)
    if (group.entityPathCount > 0) {
      return if (group.entityKey.entityType in levels.pendingTypes)
        group.copy { entityPath.clear() }
      else group
    }
    val path = effectiveEventGroupPath(group, levels.activeByType) ?: return group
    return group.copy { entityPath += path }
  }

  /** Resolves hierarchy fields and effective metadata for the input rows in order. */
  suspend fun withHierarchyDetails(rows: List<EventGroupReader.Result>): List<EventGroup> {
    val keysByProvider = mutableMapOf<InternalId, MutableSet<HierarchyKey>>()
    val projections =
      rows.map { row ->
        val group = withPath(row)
        val projection =
          Projection(
            group,
            row.internalDataProviderId,
            row.internalMeasurementConsumerId,
            hierarchyLevels(row.internalDataProviderId, group),
          )
        val ancestors = projection.ancestorLevels
        for ((index, level) in ancestors.withIndex()) {
          if (level.entityMetadataKeysCount > 0 || index == ancestors.lastIndex) {
            keysByProvider
              .getOrPut(projection.dataProviderId) { mutableSetOf() }
              .add(projection.ancestorKey(index))
          }
        }
        projection
      }

    val ancestorsByProvider =
      keysByProvider.mapValues { (dataProviderId, keys) ->
        buildMap {
          for ((key, row) in readMembers(dataProviderId, keys)) {
            if (
              row.eventGroup.state == EventGroup.State.ACTIVE &&
                row.internalDataProviderId == dataProviderId &&
                row.internalMeasurementConsumerId == key.measurementConsumerId &&
                row.eventGroup.entityKey == key.entityKey
            ) {
              put(key, withPath(row))
            }
          }
        }
      }
    val parentsWithChildren = findParentsWithChildren(projections)

    return projections.map { projection ->
      if (projection.hierarchyLevels == null) {
        val group = projection.group
        return@map if (group.hasEntityMetadata()) {
          group.copy { effectiveEntityMetadata = entityMetadata }
        } else {
          group
        }
      }

      val path = projection.group.entityPathList
      val ancestors = ancestorsByProvider[projection.dataProviderId].orEmpty()
      projection.group.copy {
        val parentPath = path.dropLast(1)
        val parent =
          parentPath
            .lastOrNull()
            ?.let { ancestors[HierarchyKey(projection.measurementConsumerId, it)] }
            ?.takeIf { it.entityPathList == parentPath }
        if (parent != null) {
          externalParentEventGroupId = parent.externalEventGroupId
        }
        hasChildren =
          projection.childScope?.let { path in parentsWithChildren[it].orEmpty() } == true
        val resolvedMetadata =
          entityMetadata.copy {
            for ((index, level) in projection.ancestorLevels.withIndex()) {
              val ancestor = ancestors[projection.ancestorKey(index)] ?: continue
              if (ancestor.entityPathList != path.take(index + 1)) continue

              for (key in level.entityMetadataKeysList) {
                val ownerValue = ancestor.entityMetadata.fieldsMap[key] ?: continue
                fields[key] = ownerValue
              }
            }
          }
        if (projection.group.hasEntityMetadata() || resolvedMetadata.fieldsCount > 0) {
          effectiveEntityMetadata = resolvedMetadata
        }
      }
    }
  }

  private suspend fun findParentsWithChildren(
    projections: List<Projection>
  ): Map<ChildScope, Set<List<EventGroup.EntityKey>>> {
    val pathsByScope = mutableMapOf<ChildScope, MutableSet<List<EventGroup.EntityKey>>>()
    for (projection in projections) {
      val scope = projection.childScope ?: continue
      pathsByScope.getOrPut(scope) { mutableSetOf() }.add(projection.group.entityPathList)
    }
    return pathsByScope.mapValues { (scope, paths) ->
      val activeLevels = levels(scope.dataProviderId).activeByType
      readChildren(
          scope.dataProviderId,
          scope.measurementConsumerId,
          scope.entityType,
          paths.map(EventGroupHierarchyPath::encode),
        )
        .mapNotNullTo(mutableSetOf()) { child ->
          effectiveEventGroupPath(child.eventGroup, activeLevels)
            ?.dropLast(1)
            ?.takeIf(paths::contains)
        }
    }
  }

  private suspend fun hierarchyLevels(dataProviderId: InternalId, group: EventGroup): List<Level>? {
    val path = group.entityPathList
    if (group.state != EventGroup.State.ACTIVE || path.lastOrNull() != group.entityKey) return null

    val hierarchy = levels(dataProviderId).activeByType[group.entityKey.entityType] ?: return null
    val prefix = hierarchy.take(path.size)
    if (
      prefix.map { it.entityType } != path.map { it.entityType } ||
        path.any { !EventGroupHierarchyPath.isUrlSafeId(it.entityId) }
    )
      return null

    return hierarchy
  }

  private data class ChildScope(
    val dataProviderId: InternalId,
    val measurementConsumerId: InternalId,
    val entityType: String,
  )

  private data class Projection(
    val group: EventGroup,
    val dataProviderId: InternalId,
    val measurementConsumerId: InternalId,
    val hierarchyLevels: List<Level>?,
  ) {
    val ancestorLevels: List<Level>
      get() = hierarchyLevels?.take(group.entityPathCount - 1).orEmpty()

    val childScope: ChildScope?
      get() =
        hierarchyLevels?.getOrNull(group.entityPathCount)?.let { child ->
          ChildScope(dataProviderId, measurementConsumerId, child.entityType)
        }

    fun ancestorKey(levelIndex: Int): HierarchyKey =
      HierarchyKey(measurementConsumerId, group.getEntityPath(levelIndex))
  }
}
