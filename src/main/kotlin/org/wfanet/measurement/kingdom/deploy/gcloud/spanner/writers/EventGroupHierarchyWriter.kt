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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers

import com.google.cloud.spanner.Value as SpannerValue
import com.google.protobuf.Value
import com.google.protobuf.util.Timestamps
import com.google.type.Interval
import com.google.type.endTimeOrNull
import com.google.type.interval
import com.google.type.startTimeOrNull
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.internal.kingdom.CreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.MediaType
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.readHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader.HierarchyKey

/** Plans and buffers EventGroup creations and ancestor rollups in a single transaction. */
internal class EventGroupHierarchyWriter(
  private val transaction: SpannerWriter.TransactionScope,
  private val dataProviderId: InternalId,
) {
  data class Creation(
    val request: CreateEventGroupRequest,
    val measurementConsumerId: InternalId,
    val batchIndex: Int? = null,
  ) {
    fun eventGroupFieldPath(fieldName: String): String {
      val batchPrefix = batchIndex?.let { "requests.$it." }.orEmpty()
      return "${batchPrefix}event_group.$fieldName"
    }
  }

  private data class Member(
    val measurementConsumerId: InternalId,
    val path: List<EventGroup.EntityKey>,
  ) {
    val key: HierarchyKey
      get() = HierarchyKey(measurementConsumerId, path.last())

    val parent: Member?
      get() = if (path.size > 1) copy(path = path.dropLast(1)) else null
  }

  private data class Child(val member: Member, val eventGroup: EventGroup)

  private data class Rollup(val mediaTypes: Set<MediaType>, val availability: Interval)

  suspend fun create(creations: List<Creation>): List<EventGroup> {
    if (creations.isEmpty()) return emptyList()
    val levels = readHierarchyLevels(transaction.transactionContext, dataProviderId)
    val activeHierarchies = levels.activeByType
    val members =
      creations.map { creation ->
        val entityType = creation.request.eventGroup.storedEntityType
        levels.requireWritable(entityType)
        validateCreatePath(creation, activeHierarchies[entityType])
      }
    val ancestorPaths =
      members.filterNotNull().flatMap { member ->
        (1 until member.path.size).map { depth -> member.copy(path = member.path.take(depth)) }
      }
    val storedMembers =
      EventGroupReader()
        .readHierarchyMembers(
          transaction.transactionContext,
          dataProviderId,
          ancestorPaths.map { it.key }.toSet(),
        )
    val ancestors =
      ancestorPaths
        .distinct()
        .mapNotNull { ancestor ->
          val stored = storedMembers[ancestor.key] ?: return@mapNotNull null
          if (
            stored.eventGroup.state == EventGroup.State.ACTIVE &&
              effectiveEventGroupPath(stored.eventGroup, activeHierarchies) == ancestor.path
          ) {
            ancestor to stored
          } else {
            null
          }
        }
        .toMap()
    for (member in members.filterNotNull()) {
      val parent = member.parent ?: continue
      if (parent !in ancestors) {
        throw EventGroupHierarchyConflictException(
          "No live EventGroup exists at the supplied parent path for this DataProvider and MeasurementConsumer."
        )
      }
    }

    val affected = members.filterNotNull().toSet() + ancestors.keys
    val children = readChildren(affected, activeHierarchies)
    val newChildren =
      members
        .zip(creations)
        .mapNotNull { (member, creation) -> member?.let { Child(it, creation.request.eventGroup) } }
        .groupBy { it.member.parent }

    // Buffered mutations are not visible to reads in this transaction. Include new children and
    // use their planned rollups while aggregating existing ancestors from the bottom up.
    val rollups = mutableMapOf<Member, Rollup>()
    for (member in affected.sortedByDescending { it.path.size }) {
      val directChildren = children[member].orEmpty() + newChildren[member].orEmpty()
      if (directChildren.isEmpty()) continue

      val mediaTypes = mutableSetOf<MediaType>()
      var availability = Interval.getDefaultInstance()
      for (child in directChildren) {
        val rollup = rollups[child.member]
        mediaTypes.addAll(rollup?.mediaTypes ?: child.eventGroup.mediaTypesList)
        availability =
          availability.span(rollup?.availability ?: child.eventGroup.dataAvailabilityInterval)
      }
      rollups[member] = Rollup(mediaTypes, availability)
    }

    for ((ancestor, stored) in ancestors) {
      val rollup = rollups[ancestor] ?: continue
      updateAncestorRollup(stored, rollup)
    }

    return creations.mapIndexed { index, creation ->
      val member = members[index]
      val rollup = member?.let(rollups::get)
      val request =
        if (rollup == null) creation.request
        else
          creation.request.copy {
            eventGroup =
              eventGroup.copy {
                mediaTypes.clear()
                mediaTypes += rollup.mediaTypes
                if (rollup.availability.hasStartTime()) {
                  dataAvailabilityInterval = rollup.availability
                } else {
                  clearDataAvailabilityInterval()
                }
              }
          }
      transaction.createEventGroup(
        dataProviderId,
        creation.measurementConsumerId,
        request,
        entityPath = member?.path?.let(EventGroupHierarchyPath::encode),
        isLeaf = rollup == null,
      )
    }
  }

  private suspend fun readChildren(
    members: Set<Member>,
    hierarchies: Map<String, List<Level>>,
  ): Map<Member, List<Child>> {
    val parentsByScope =
      members
        .mapNotNull { member ->
          val childType =
            hierarchies.getValue(member.key.entityKey.entityType).getOrNull(member.path.size)
              ?: return@mapNotNull null
          (member.measurementConsumerId to childType.entityType) to member
        }
        .groupBy({ it.first }, { it.second })

    val children = mutableMapOf<Member, MutableList<Child>>()
    for ((scope, parents) in parentsByScope) {
      val (measurementConsumerId, childType) = scope
      val candidates =
        EventGroupReader()
          .readHierarchyChildCandidates(
            transaction.transactionContext,
            dataProviderId,
            measurementConsumerId,
            childType,
            parents.map { EventGroupHierarchyPath.encode(it.path) },
          )
      for (candidate in candidates) {
        val path = effectiveEventGroupPath(candidate.eventGroup, hierarchies) ?: continue
        val child = Member(measurementConsumerId, path)
        val parent = child.parent ?: continue
        if (parent in members) {
          children.getOrPut(parent) { mutableListOf() }.add(Child(child, candidate.eventGroup))
        }
      }
    }
    return children
  }

  private fun validateCreatePath(creation: Creation, levels: List<Level>?): Member? {
    val eventGroup = creation.request.eventGroup
    val suppliedPath = eventGroup.entityPathList
    val pathField = creation.eventGroupFieldPath("entity_path")
    if (levels == null) {
      if (suppliedPath.isNotEmpty()) {
        throw InvalidFieldValueException(pathField) {
          "$it requires an active hierarchy for the requested entity type."
        }
      }
      return null
    }

    val expectedLevels =
      levels.take(levels.indexOfFirst { it.entityType == eventGroup.storedEntityType } + 1)
    if (
      suppliedPath.map { it.entityType } != expectedLevels.map { it.entityType } ||
        suppliedPath.lastOrNull() != eventGroup.entityKey ||
        suppliedPath.any { !EventGroupHierarchyPath.isUrlSafeId(it.entityId) }
    ) {
      throw InvalidFieldValueException(pathField) {
        "$it must follow the hierarchy from the root, end at the entity key, and contain URL-safe IDs."
      }
    }

    val metadata = eventGroup.entityMetadata.fieldsMap
    for ((level, key) in expectedLevels.zip(suppliedPath)) {
      val value = metadata[level.idEntityMetadataKey]
      if (value?.kindCase != Value.KindCase.STRING_VALUE || value.stringValue != key.entityId) {
        throw InvalidFieldValueException(creation.eventGroupFieldPath("entity_metadata")) {
          "$it must contain the path's ID at hierarchy ID key '${level.idEntityMetadataKey}'."
        }
      }
    }
    val encodedPath = EventGroupHierarchyPath.encode(suppliedPath)
    if (!EventGroupHierarchyPath.fitsIndexKey(eventGroup.entityKey.entityType, encodedPath)) {
      throw InvalidFieldValueException(pathField) {
        "$it exceeds the Spanner index key size limit."
      }
    }
    return Member(creation.measurementConsumerId, suppliedPath)
  }

  private fun updateAncestorRollup(stored: EventGroupReader.Result, rollup: Rollup) {
    val oldMediaTypes = stored.eventGroup.mediaTypesList.toSet()
    if (
      !stored.isLeaf &&
        oldMediaTypes == rollup.mediaTypes &&
        stored.eventGroup.dataAvailabilityInterval == rollup.availability
    ) {
      return
    }

    transaction.transactionContext.bufferUpdateMutation(Table.EVENT_GROUPS) {
      set("DataProviderId").to(dataProviderId)
      set("EventGroupId").to(stored.internalEventGroupId)
      set("IsLeaf").to(false)
      set("UpdateTime").to(SpannerValue.COMMIT_TIMESTAMP)
      set("DataAvailabilityStartTime").to(rollup.availability.startTimeOrNull?.toGcloudTimestamp())
      set("DataAvailabilityEndTime").to(rollup.availability.endTimeOrNull?.toGcloudTimestamp())
    }
    transaction.transactionContext.syncMediaTypes(
      dataProviderId,
      stored.internalEventGroupId,
      oldMediaTypes,
      rollup.mediaTypes,
    )
  }

  private fun Interval.span(other: Interval): Interval {
    if (!other.hasStartTime()) return this
    if (!hasStartTime()) return other
    return interval {
      startTime = minOf(this@span.startTime, other.startTime, Timestamps.comparator())
      if (this@span.hasEndTime() && other.hasEndTime()) {
        endTime = maxOf(this@span.endTime, other.endTime, Timestamps.comparator())
      }
    }
  }
}
