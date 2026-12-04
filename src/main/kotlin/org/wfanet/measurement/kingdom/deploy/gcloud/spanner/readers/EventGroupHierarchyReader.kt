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
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.readActiveHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader.HierarchyKey

/** Resolves EventGroup hierarchies and metadata from a single read snapshot. */
class EventGroupHierarchyReader(
  private val loadLevels: suspend (InternalId) -> Map<String, List<Level>>,
  private val readMembers:
    suspend (InternalId, Set<HierarchyKey>) -> Map<HierarchyKey, EventGroupReader.Result>,
) {
  constructor(
    readContext: AsyncDatabaseClient.ReadContext
  ) : this(
    loadLevels = { readActiveHierarchyLevels(readContext, it) },
    readMembers = { dataProviderId, keys ->
      EventGroupReader().readHierarchyMembers(readContext, dataProviderId, keys)
    },
  )

  private val levelsByProvider = mutableMapOf<InternalId, Map<String, List<Level>>>()

  suspend fun levels(dataProviderId: InternalId): Map<String, List<Level>> =
    levelsByProvider.getOrPut(dataProviderId) { loadLevels(dataProviderId) }

  suspend fun withPath(row: EventGroupReader.Result): EventGroup {
    val group = row.eventGroup
    if (group.entityPathCount != 0 || group.entityKey.entityId.isEmpty()) return group

    val path = effectiveEventGroupPath(group, levels(row.internalDataProviderId)) ?: return group
    return group.copy { entityPath += path }
  }

  /** Resolves paths and effective metadata for the input rows in order. */
  suspend fun withEffectiveMetadata(rows: List<EventGroupReader.Result>): List<EventGroup> {
    val ownerKeysByProvider = mutableMapOf<InternalId, MutableSet<HierarchyKey>>()
    val projections =
      rows.map { row ->
        val group = withPath(row)
        val ancestors = ancestorLevels(row.internalDataProviderId, group)
        val projection =
          Projection(
            group,
            row.internalDataProviderId,
            row.internalMeasurementConsumerId,
            ancestors,
          )
        if (ancestors != null) {
          for ((index, level) in ancestors.withIndex()) {
            if (level.entityMetadataKeysCount > 0) {
              ownerKeysByProvider
                .getOrPut(projection.dataProviderId) { mutableSetOf() }
                .add(projection.ownerKey(index))
            }
          }
        }
        projection
      }

    val ownersByProvider =
      ownerKeysByProvider.mapValues { (dataProviderId, keys) ->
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

    return projections.map { projection ->
      val ancestors = projection.ancestorLevels ?: return@map projection.group
      val owners = ownersByProvider[projection.dataProviderId].orEmpty()
      projection.group.copy {
        effectiveEntityMetadata =
          entityMetadata.copy {
            for ((index, level) in ancestors.withIndex()) {
              val owner = owners[projection.ownerKey(index)] ?: continue
              if (owner.entityPathList != projection.group.entityPathList.take(index + 1)) continue

              for (key in level.entityMetadataKeysList) {
                val ownerValue = owner.entityMetadata.fieldsMap[key]
                if (ownerValue != null) {
                  fields[key] = ownerValue
                } else {
                  fields.remove(key)
                }
              }
            }
          }
      }
    }
  }

  private suspend fun ancestorLevels(dataProviderId: InternalId, group: EventGroup): List<Level>? {
    val path = group.entityPathList
    if (group.state != EventGroup.State.ACTIVE || path.lastOrNull() != group.entityKey) return null

    val hierarchy = levels(dataProviderId)[group.entityKey.entityType] ?: return null
    val prefix = hierarchy.take(path.size)
    if (
      prefix.map { it.entityType } != path.map { it.entityType } ||
        path.any { !EventGroupHierarchyPath.isUrlSafeId(it.entityId) }
    )
      return null

    return prefix.dropLast(1)
  }

  private data class Projection(
    val group: EventGroup,
    val dataProviderId: InternalId,
    val measurementConsumerId: InternalId,
    val ancestorLevels: List<Level>?,
  ) {
    fun ownerKey(levelIndex: Int): HierarchyKey =
      HierarchyKey(measurementConsumerId, group.getEntityPath(levelIndex))
  }
}
