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
import org.wfanet.measurement.kingdom.common.EntityPaths
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader.HierarchyKey

/** Transaction-scoped resolution of EventGroup paths, relationships, and inherited metadata. */
class EventGroupHierarchyResolver(private val readContext: AsyncDatabaseClient.ReadContext) {
  private val levelsByProvider = mutableMapOf<InternalId, EventGroupHierarchyLevels>()

  suspend fun loadLevels(dataProviderIds: Set<InternalId>) {
    val missing = dataProviderIds - levelsByProvider.keys
    if (missing.isNotEmpty()) {
      levelsByProvider.putAll(EventGroupHierarchyReader().readLevels(readContext, missing))
    }
  }

  suspend fun levels(dataProviderId: InternalId): EventGroupHierarchyLevels {
    levelsByProvider[dataProviderId]?.let {
      return it
    }
    loadLevels(setOf(dataProviderId))
    return levelsByProvider.getValue(dataProviderId)
  }

  private fun resolvePath(row: EventGroupReader.Result): EventGroupReader.Result {
    val group = row.eventGroup
    if (group.state == EventGroup.State.DELETED) return row
    if (group.entityPath.isEmpty() && group.entityKey.entityId.isEmpty()) return row

    val levels = levelsByProvider.getValue(row.internalDataProviderId)
    val path =
      if (group.entityKey.entityType in levels.pendingTypes) emptyList()
      else group.effectivePath(levels.activeByType).orEmpty()
    if (path == group.entityPath) return row
    return row.copy(eventGroup = group.copy(entityPath = path))
  }

  /** Builds each result once, including any mutations buffered by the current transaction. */
  suspend fun buildEventGroups(
    rows: List<EventGroupReader.Result>,
    pendingLeafUpdates: Map<InternalId, Boolean> = emptyMap(),
  ): List<EventGroup> {
    loadLevels(
      rows
        .filter {
          it.eventGroup.state != EventGroup.State.DELETED &&
            (it.eventGroup.entityPath.isNotEmpty() || it.eventGroup.entityKey.entityId.isNotEmpty())
        }
        .mapTo(mutableSetOf()) { it.internalDataProviderId }
    )
    // Reuse page members and include buffered writes that Spanner cannot read back yet.
    val resolvedRows = rows.map(::resolvePath)
    val activeRows = resolvedRows.filter { it.eventGroup.state == EventGroup.State.ACTIVE }
    val keysByProvider = mutableMapOf<InternalId, MutableSet<HierarchyKey>>()
    val projections =
      resolvedRows.map { row ->
        val pendingIsLeaf = pendingLeafUpdates[row.internalEventGroupId]
        // IsLeaf may still hold its default when the path is derived from metadata.
        val isLeaf = pendingIsLeaf ?: row.isLeaf.takeIf { row.hasStoredPath }
        val projection = Projection(row, hierarchyLevels(row), isLeaf)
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
        val local =
          activeRows
            .filter { it.internalDataProviderId == dataProviderId }
            .associateBy { HierarchyKey(it.internalMeasurementConsumerId, it.eventGroup.entityKey) }
            .filterKeys(keys::contains)
        val stored =
          EventGroupReader().readHierarchyMembers(readContext, dataProviderId, keys - local.keys)
        buildMap {
          for ((key, row) in stored + local) {
            if (
              row.eventGroup.state == EventGroup.State.ACTIVE &&
                row.internalDataProviderId == dataProviderId &&
                row.internalMeasurementConsumerId == key.measurementConsumerId &&
                row.eventGroup.entityKey == key.entityKey
            ) {
              put(key, resolvePath(row).eventGroup)
            }
          }
        }
      }
    val parentsWithChildren = findParentsWithDerivedPathsAndChildren(projections, activeRows)

    return projections.map { projection ->
      val path = projection.group.entityPath
      val ancestors = ancestorsByProvider[projection.dataProviderId].orEmpty()
      projection.group.build {
        if (projection.row.internalEventGroupId in pendingLeafUpdates) clearUpdateTime()
        if (projection.hierarchyLevels == null) {
          if (hasEntityMetadata()) effectiveEntityMetadata = entityMetadata
          return@build
        }
        val parentPath = path.dropLast(1)
        val parent =
          parentPath
            .lastOrNull()
            ?.let { ancestors[HierarchyKey(projection.measurementConsumerId, it)] }
            ?.takeIf { it.entityPath == parentPath }
        if (parent != null) {
          externalParentEventGroupId = parent.externalEventGroupId
        }
        hasChildren =
          projection.childScope?.let { scope ->
            projection.isLeaf?.not() ?: (path in parentsWithChildren[scope].orEmpty())
          } == true
        val resolvedMetadata =
          entityMetadata.copy {
            for ((index, level) in projection.ancestorLevels.withIndex()) {
              val ancestor = ancestors[projection.ancestorKey(index)] ?: continue
              if (ancestor.entityPath != path.take(index + 1)) continue

              for (key in level.entityMetadataKeysList) {
                val ownerValue = ancestor.entityMetadata?.fieldsMap?.get(key) ?: continue
                fields[key] = ownerValue
              }
            }
          }
        if (hasEntityMetadata() || resolvedMetadata.fieldsCount > 0) {
          effectiveEntityMetadata = resolvedMetadata
        }
      }
    }
  }

  private suspend fun findParentsWithDerivedPathsAndChildren(
    projections: List<Projection>,
    activeRows: List<EventGroupReader.Result>,
  ): Map<ChildScope, Set<List<EventGroup.EntityKey>>> {
    val pathsByScope = mutableMapOf<ChildScope, MutableSet<List<EventGroup.EntityKey>>>()
    for (projection in projections) {
      if (projection.isLeaf != null) continue
      val scope = projection.childScope ?: continue
      pathsByScope.getOrPut(scope) { mutableSetOf() }.add(projection.group.entityPath)
    }
    return pathsByScope.mapValues { (scope, paths) ->
      val activeLevels = levelsByProvider.getValue(scope.dataProviderId).activeByType
      val found =
        activeRows
          .filter {
            it.internalDataProviderId == scope.dataProviderId &&
              it.internalMeasurementConsumerId == scope.measurementConsumerId &&
              it.eventGroup.entityKey.entityType == scope.entityType
          }
          .mapNotNullTo(mutableSetOf()) { child ->
            child.eventGroup.entityPath.dropLast(1).takeIf(paths::contains)
          }
      val missing = paths - found
      if (missing.isNotEmpty()) {
        EventGroupReader()
          .readHierarchyChildCandidates(
            readContext,
            scope.dataProviderId,
            scope.measurementConsumerId,
            scope.entityType,
            missing.map(EntityPaths::encode),
          )
          .mapNotNullTo(found) { child ->
            child.eventGroup.effectivePath(activeLevels)?.dropLast(1)?.takeIf(missing::contains)
          }
      }
      found
    }
  }

  private fun hierarchyLevels(row: EventGroupReader.Result): List<Level>? {
    val group = row.eventGroup
    val path = group.entityPath
    if (row.eventGroup.state != EventGroup.State.ACTIVE || path.lastOrNull() != group.entityKey)
      return null

    val hierarchy =
      levelsByProvider.getValue(row.internalDataProviderId).activeByType[group.entityKey.entityType]
        ?: return null
    val prefix = hierarchy.take(path.size)
    if (
      prefix.map { it.entityType } != path.map { it.entityType } ||
        path.any { !EntityPaths.isUrlSafeId(it.entityId) }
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
    val row: EventGroupReader.Result,
    val hierarchyLevels: List<Level>?,
    val isLeaf: Boolean?,
  ) {
    val group: EventGroupReader.Fields
      get() = row.eventGroup

    val dataProviderId: InternalId
      get() = row.internalDataProviderId

    val measurementConsumerId: InternalId
      get() = row.internalMeasurementConsumerId

    val ancestorLevels: List<Level>
      get() = hierarchyLevels?.take(group.entityPath.size - 1).orEmpty()

    val childScope: ChildScope?
      get() =
        hierarchyLevels?.getOrNull(group.entityPath.size)?.let { child ->
          ChildScope(dataProviderId, measurementConsumerId, child.entityType)
        }

    fun ancestorKey(levelIndex: Int): HierarchyKey =
      HierarchyKey(measurementConsumerId, group.entityPath[levelIndex])
  }
}
