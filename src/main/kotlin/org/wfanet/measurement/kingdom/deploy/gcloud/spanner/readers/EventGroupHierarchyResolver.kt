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
import org.wfanet.measurement.internal.kingdom.EventGroupOrBuilder
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EntityPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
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

  private fun resolvePath(row: EventGroupReader.Result) {
    val group = row.eventGroup
    if (row.storedState == EventGroup.State.DELETED) return
    if (group.entityPathCount == 0 && group.entityKey.entityId.isEmpty()) return

    val levels = levelsByProvider.getValue(row.internalDataProviderId)
    if (group.entityKey.entityType in levels.pendingTypes) {
      row.builder.clearEntityPath()
    } else if (group.entityPathCount == 0) {
      effectiveEventGroupPath(group, levels.activeByType)?.let { row.builder.addAllEntityPath(it) }
    }
  }

  /** Builds each result once, including any mutations buffered by the current transaction. */
  suspend fun buildEventGroups(
    rows: List<EventGroupReader.Result>,
    pendingLeafUpdates: Map<InternalId, Boolean> = emptyMap(),
  ): List<EventGroup> {
    loadLevels(
      rows
        .filter {
          it.storedState != EventGroup.State.DELETED &&
            (it.eventGroup.entityPathCount > 0 || it.eventGroup.entityKey.entityId.isNotEmpty())
        }
        .mapTo(mutableSetOf()) { it.internalDataProviderId }
    )
    // Reuse page members and include buffered writes that Spanner cannot read back yet.
    val activeRows = rows.filter { it.storedState == EventGroup.State.ACTIVE }
    val keysByProvider = mutableMapOf<InternalId, MutableSet<HierarchyKey>>()
    val projections =
      rows.map { row ->
        resolvePath(row)
        val pendingIsLeaf = pendingLeafUpdates[row.internalEventGroupId]
        if (pendingIsLeaf != null) row.builder.clearUpdateTime()
        // A legacy row can have a derived path while IsLeaf still has its default value.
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
              row.storedState == EventGroup.State.ACTIVE &&
                row.internalDataProviderId == dataProviderId &&
                row.internalMeasurementConsumerId == key.measurementConsumerId &&
                row.eventGroup.entityKey == key.entityKey
            ) {
              resolvePath(row)
              put(key, row.eventGroup)
            }
          }
        }
      }
    val parentsWithChildren = findLegacyParentsWithChildren(projections, activeRows)

    return projections.map { projection ->
      val builder = projection.row.builder
      if (projection.hierarchyLevels == null) {
        if (builder.hasEntityMetadata()) builder.effectiveEntityMetadata = builder.entityMetadata
        return@map builder.build()
      }

      val path = projection.group.entityPathList
      val ancestors = ancestorsByProvider[projection.dataProviderId].orEmpty()
      builder
        .apply {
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
            projection.childScope?.let { scope ->
              projection.isLeaf?.not() ?: (path in parentsWithChildren[scope].orEmpty())
            } == true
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
        .build()
    }
  }

  private suspend fun findLegacyParentsWithChildren(
    projections: List<Projection>,
    activeRows: List<EventGroupReader.Result>,
  ): Map<ChildScope, Set<List<EventGroup.EntityKey>>> {
    val pathsByScope = mutableMapOf<ChildScope, MutableSet<List<EventGroup.EntityKey>>>()
    for (projection in projections) {
      if (projection.isLeaf != null) continue
      val scope = projection.childScope ?: continue
      pathsByScope.getOrPut(scope) { mutableSetOf() }.add(projection.group.entityPathList)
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
            child.eventGroup.entityPathList.dropLast(1).takeIf(paths::contains)
          }
      val missing = paths - found
      if (missing.isNotEmpty()) {
        EventGroupReader()
          .readHierarchyChildCandidates(
            readContext,
            scope.dataProviderId,
            scope.measurementConsumerId,
            scope.entityType,
            missing.map(EntityPath::encode),
          )
          .mapNotNullTo(found) { child ->
            effectiveEventGroupPath(child.eventGroup, activeLevels)
              ?.dropLast(1)
              ?.takeIf(missing::contains)
          }
      }
      found
    }
  }

  private fun hierarchyLevels(row: EventGroupReader.Result): List<Level>? {
    val group = row.eventGroup
    val path = group.entityPathList
    if (row.storedState != EventGroup.State.ACTIVE || path.lastOrNull() != group.entityKey)
      return null

    val hierarchy =
      levelsByProvider.getValue(row.internalDataProviderId).activeByType[group.entityKey.entityType]
        ?: return null
    val prefix = hierarchy.take(path.size)
    if (
      prefix.map { it.entityType } != path.map { it.entityType } ||
        path.any { !EntityPath.isUrlSafeId(it.entityId) }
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
    val group: EventGroupOrBuilder
      get() = row.eventGroup

    val dataProviderId: InternalId
      get() = row.internalDataProviderId

    val measurementConsumerId: InternalId
      get() = row.internalMeasurementConsumerId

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
