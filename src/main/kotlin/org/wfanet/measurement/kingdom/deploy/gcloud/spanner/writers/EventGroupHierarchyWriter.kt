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
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.internal.kingdom.CreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupHierarchyReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader.HierarchyKey

/** Validates hierarchy writes and buffers their mutations in a single transaction. */
internal class EventGroupHierarchyWriter(
  private val transaction: SpannerWriter.TransactionScope,
  private val dataProviderId: InternalId,
) {
  private val hierarchy = EventGroupHierarchyReader(transaction.transactionContext)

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

    fun ancestors(): List<Member> =
      (1 until path.size).map { depth -> copy(path = path.take(depth)) }
  }

  suspend fun create(creations: List<Creation>): List<EventGroupReader.Result> {
    if (creations.isEmpty()) return emptyList()
    val levels = hierarchy.levels(dataProviderId)
    val activeHierarchies = levels.activeByType
    val members =
      creations.map { creation ->
        val entityType = creation.request.eventGroup.storedEntityType
        levels.requireWritable(entityType)
        validateCreatePath(creation, activeHierarchies[entityType])
      }
    val ancestors =
      readAncestors(members.filterNotNull().flatMap { it.ancestors() }.toSet(), activeHierarchies)
    val parents = members.mapNotNull { it?.parent }.toSet()
    if (!ancestors.keys.containsAll(parents)) {
      throw EventGroupHierarchyConflictException(
        "No ACTIVE EventGroup exists at the supplied parent path for this DataProvider and MeasurementConsumer."
      )
    }

    val touchedMembers = members.filterNotNull().toSet() + ancestors.keys
    val parentsWithChildren = parents + readChildren(touchedMembers, activeHierarchies).keys
    for ((member, row) in ancestors) {
      if (member in parentsWithChildren) updateLeaf(row, isLeaf = false)
    }

    return creations.mapIndexed { index, creation ->
      val member = members[index]
      transaction.createEventGroup(
        dataProviderId,
        creation.measurementConsumerId,
        creation.request,
        entityPath = member?.path?.let(EventGroupHierarchyPath::encode),
        isLeaf = member == null || member !in parentsWithChildren,
      )
    }
  }

  suspend fun update(updates: List<EventGroupUpdate>): List<EventGroup> {
    val precedingRequests = mutableMapOf<InternalId, EventGroup>()
    val validated =
      updates.map { update ->
        val previous = precedingRequests.put(update.stored.internalEventGroupId, update.request)
        update to update.validate(hierarchy, previous ?: update.stored.eventGroup)
      }
    // Synchronize the media types once per row, even if a batch targets a row more than once.
    val finalUpdates = validated.associateBy { (update, _) -> update.stored.internalEventGroupId }
    for ((update, _) in finalUpdates.values) {
      transaction.transactionContext.syncMediaTypes(
        dataProviderId,
        update.stored.internalEventGroupId,
        update.stored.eventGroup.mediaTypesList.toSet(),
        update.request.mediaTypesList.toSet(),
      )
    }
    val results =
      validated.map { (update, path) ->
        transaction.bufferEventGroupUpdate(update.request, update.stored, path)
      }
    val rows =
      updates.zip(results) { update, result ->
        update.stored.copy(eventGroup = result.copy { state = update.stored.eventGroup.state })
      }
    val resolved = withHierarchyDetails(rows)
    return results.zip(resolved) { result, details ->
      result.copy {
        entityPath.clear()
        entityPath += details.entityPathList
        externalParentEventGroupId = details.externalParentEventGroupId
        hasChildren = details.hasChildren
        clearEffectiveEntityMetadata()
        if (details.hasEffectiveEntityMetadata()) {
          effectiveEntityMetadata = details.effectiveEntityMetadata
        }
      }
    }
  }

  /** Resolves the response from this transaction's snapshot and the rows in the batch. */
  suspend fun withHierarchyDetails(rows: List<EventGroupReader.Result>): List<EventGroup> {
    val activeRows = rows.filter { it.eventGroup.state == EventGroup.State.ACTIVE }
    val members =
      activeRows.associateBy {
        HierarchyKey(it.internalMeasurementConsumerId, it.eventGroup.entityKey)
      }
    val reader =
      EventGroupHierarchyReader(
        loadLevels = hierarchy::levels,
        readMembers = { providerId, keys ->
          val local = members.filterKeys(keys::contains)
          EventGroupReader()
            .readHierarchyMembers(transaction.transactionContext, providerId, keys - local.keys) +
            local
        },
        readChildren = { providerId, consumerId, entityType, paths ->
          EventGroupReader()
            .readHierarchyChildCandidates(
              transaction.transactionContext,
              providerId,
              consumerId,
              entityType,
              paths,
            ) +
            activeRows.filter {
              it.internalMeasurementConsumerId == consumerId &&
                it.eventGroup.entityKey.entityType == entityType
            }
        },
      )
    return reader.withHierarchyDetails(rows)
  }

  suspend fun prepareDeletion(row: EventGroupReader.Result): List<EventGroup.EntityKey> {
    val configuration = hierarchy.levels(dataProviderId)
    val entityKey = row.eventGroup.entityKey
    configuration.requireWritable(entityKey.entityType)
    val hierarchies = configuration.activeByType
    val path = effectiveEventGroupPath(row.eventGroup, hierarchies) ?: return emptyList()
    if (entityKey.entityType !in hierarchies) return path

    val member = Member(row.internalMeasurementConsumerId, path)
    val parent = member.parent
    val children = readChildren(setOfNotNull(member, parent), hierarchies)
    if (!children[member].isNullOrEmpty()) {
      throw EventGroupHierarchyConflictException(
        "EventGroup has ACTIVE children and cannot be deleted."
      )
    }

    if (parent != null) {
      val parentRow = readAncestors(setOf(parent), hierarchies)[parent] ?: return path
      val isLeaf =
        children[parent].orEmpty().none { it.internalEventGroupId != row.internalEventGroupId }
      updateLeaf(parentRow, isLeaf)
    }
    return path
  }

  private fun updateLeaf(row: EventGroupReader.Result, isLeaf: Boolean) {
    if (row.isLeaf == isLeaf) return
    transaction.transactionContext.bufferUpdateMutation(Table.EVENT_GROUPS) {
      set("DataProviderId").to(dataProviderId)
      set("EventGroupId").to(row.internalEventGroupId)
      set("IsLeaf").to(isLeaf)
      set("UpdateTime").to(SpannerValue.COMMIT_TIMESTAMP)
    }
  }

  private suspend fun readAncestors(
    paths: Set<Member>,
    hierarchies: Map<String, List<Level>>,
  ): Map<Member, EventGroupReader.Result> {
    val rows =
      EventGroupReader()
        .readHierarchyMembers(
          transaction.transactionContext,
          dataProviderId,
          paths.map { it.key }.toSet(),
        )
    return buildMap {
      for (member in paths) {
        val row = rows[member.key] ?: continue
        if (
          row.eventGroup.state == EventGroup.State.ACTIVE &&
            effectiveEventGroupPath(row.eventGroup, hierarchies) == member.path
        ) {
          put(member, row)
        }
      }
    }
  }

  private suspend fun readChildren(
    members: Set<Member>,
    hierarchies: Map<String, List<Level>>,
  ): Map<Member, List<EventGroupReader.Result>> {
    val parentsByScope =
      members
        .mapNotNull { member ->
          val childLevel =
            hierarchies[member.key.entityKey.entityType]?.getOrNull(member.path.size)
              ?: return@mapNotNull null
          (member.measurementConsumerId to childLevel.entityType) to member
        }
        .groupBy({ it.first }, { it.second })

    val children = mutableMapOf<Member, MutableList<EventGroupReader.Result>>()
    for ((scope, parents) in parentsByScope) {
      val (measurementConsumerId, entityType) = scope
      val parentSet = parents.toSet()
      val candidates =
        EventGroupReader()
          .readHierarchyChildCandidates(
            transaction.transactionContext,
            dataProviderId,
            measurementConsumerId,
            entityType,
            parents.map { EventGroupHierarchyPath.encode(it.path) },
          )
      for (row in candidates) {
        val path = effectiveEventGroupPath(row.eventGroup, hierarchies) ?: continue
        val parent = Member(measurementConsumerId, path).parent ?: continue
        if (parent in parentSet) {
          children.getOrPut(parent) { mutableListOf() }.add(row)
        }
      }
    }
    return children
  }

  private fun validateCreatePath(creation: Creation, levels: List<Level>?): Member? {
    val eventGroup = creation.request.eventGroup
    eventGroup.validateEntityKey(creation.eventGroupFieldPath("entity_key"))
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
}

internal fun EventGroup.validateEntityKey(fieldPath: String) {
  if (!EventGroupHierarchyPath.isUrlSafeId(storedEntityType)) {
    throw InvalidFieldValueException("$fieldPath.entity_type") { "$it must be URL-safe." }
  }
  if (entityKey.entityId.isEmpty() && storedEntityType == Table.DEFAULT_ENTITY_TYPE) return
  if (!EventGroupHierarchyPath.isUrlSafeId(entityKey.entityId)) {
    throw InvalidFieldValueException("$fieldPath.entity_id") {
      "$it must be URL-safe and may be omitted only for campaigns."
    }
  }
}
