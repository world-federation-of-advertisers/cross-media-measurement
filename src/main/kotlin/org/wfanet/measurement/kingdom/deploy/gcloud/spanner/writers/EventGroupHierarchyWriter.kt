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
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.internal.kingdom.CreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails.Level
import org.wfanet.measurement.internal.kingdom.MediaType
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

  private data class Descendant(val depth: Int, val row: EventGroupReader.Result)

  private data class Coverage(val mediaTypes: Set<MediaType>, val availability: Interval?) {
    constructor(
      eventGroup: EventGroup
    ) : this(
      eventGroup.mediaTypesList.toSet(),
      eventGroup.dataAvailabilityInterval.takeIf { it.hasStartTime() },
    )

    val isSpecified: Boolean
      get() = mediaTypes.isNotEmpty() || availability != null

    // Unspecified dimensions impose no constraint. An interval with no end is unbounded.
    fun covers(descendant: Coverage): Boolean =
      (mediaTypes.isEmpty() || mediaTypes.containsAll(descendant.mediaTypes)) &&
        (availability == null ||
          descendant.availability == null ||
          availability.encloses(descendant.availability))

    fun narrows(previous: Coverage): Boolean =
      (mediaTypes.isNotEmpty() &&
        (previous.mediaTypes.isEmpty() || !mediaTypes.containsAll(previous.mediaTypes))) ||
        (availability != null &&
          (previous.availability == null || !availability.encloses(previous.availability)))

    private fun Interval.encloses(other: Interval): Boolean =
      Timestamps.compare(startTime, other.startTime) <= 0 &&
        (!hasEndTime() || (other.hasEndTime() && Timestamps.compare(other.endTime, endTime) <= 0))
  }

  private data class CoverageUpdate(
    val member: Member,
    val previous: Coverage,
    val proposed: Coverage,
  )

  suspend fun create(creations: List<Creation>): List<EventGroup> {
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
    val newCoverage = buildMap {
      for ((member, creation) in members.zip(creations)) {
        if (member == null) continue
        val parent = member.parent
        if (parent != null && parent !in ancestors) {
          throw EventGroupHierarchyConflictException(
            "No live EventGroup exists at the supplied parent path for this DataProvider and MeasurementConsumer."
          )
        }
        val coverage = Coverage(creation.request.eventGroup)
        if (coverage.isSpecified) put(member, coverage)
      }
    }

    // A batch can register an ancestor and a grandchild of that ancestor through a legacy parent.
    val ancestorCoverage = ancestors.mapValues { Coverage(it.value.eventGroup) } + newCoverage
    for ((member, coverage) in newCoverage) {
      for (ancestor in member.ancestors().mapNotNull(ancestorCoverage::get)) {
        requireAncestorCoverage(ancestor, coverage)
      }
    }

    // A newly registered ancestor can already have legacy descendants.
    val touchedMembers = members.filterNotNull().toSet() + ancestors.keys
    val descendants = readDescendants(touchedMembers, newCoverage.keys, activeHierarchies)
    for ((member, coverage) in newCoverage) {
      for (descendant in descendants[member].orEmpty()) {
        requireDescendantCoverage(coverage, Coverage(descendant.row.eventGroup))
      }
    }

    val parentsWithChildren =
      members.mapNotNull { it?.parent }.toSet() +
        descendants.filter { (member, rows) -> rows.any { it.depth == member.path.size + 1 } }.keys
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
    val validated = updates.map { it to it.validate(hierarchy) }
    // Buffered writes are invisible to reads. Compare the final proposals for this transaction
    // on both sides of every coverage check, regardless of the order of batch requests.
    val finalUpdates = validated.associateBy { (update, _) -> update.stored.internalEventGroupId }
    val finalCoverage = finalUpdates.mapValues { (_, update) -> Coverage(update.first.request) }
    val changes =
      finalUpdates.mapNotNull { (id, entry) ->
        val (update, path) = entry
        if (path.isEmpty()) return@mapNotNull null
        val previous = Coverage(update.stored.eventGroup)
        val proposed = finalCoverage.getValue(id)
        if (proposed == previous) return@mapNotNull null
        CoverageUpdate(
          Member(update.stored.internalMeasurementConsumerId, path),
          previous,
          proposed,
        )
      }

    if (changes.isNotEmpty()) {
      val activeHierarchies = hierarchy.levels(dataProviderId).activeByType
      val changesWithCoverage = changes.filter { it.proposed.isSpecified }
      val ancestors =
        readAncestors(
          changesWithCoverage.flatMap { it.member.ancestors() }.toSet(),
          activeHierarchies,
        )
      for ((member, _, proposed) in changesWithCoverage) {
        for (ancestor in member.ancestors().mapNotNull(ancestors::get)) {
          val coverage =
            finalCoverage[ancestor.internalEventGroupId] ?: Coverage(ancestor.eventGroup)
          requireAncestorCoverage(coverage, proposed)
        }
      }

      val narrowing = changes.filter { it.proposed.narrows(it.previous) }
      val narrowedMembers = narrowing.map { it.member }.toSet()
      // Check all live descendants. An intermediate group can leave a coverage field unspecified.
      val descendants = readDescendants(narrowedMembers, narrowedMembers, activeHierarchies)
      for ((member, _, proposed) in narrowing) {
        for ((_, row) in descendants[member].orEmpty()) {
          val coverage = finalCoverage[row.internalEventGroupId] ?: Coverage(row.eventGroup)
          requireDescendantCoverage(proposed, coverage)
        }
      }
    }

    // Synchronize the media types once per row, even if a batch targets a row more than once.
    for ((update, _) in finalUpdates.values) {
      transaction.transactionContext.syncMediaTypes(
        dataProviderId,
        update.stored.internalEventGroupId,
        update.stored.eventGroup.mediaTypesList.toSet(),
        update.request.mediaTypesList.toSet(),
      )
    }
    return validated.map { (update, path) ->
      transaction.bufferEventGroupUpdate(update.request, update.stored, path)
    }
  }

  suspend fun prepareDeletion(row: EventGroupReader.Result): List<EventGroup.EntityKey>? {
    val configuration = hierarchy.levels(dataProviderId)
    val entityKey = row.eventGroup.entityKey
    configuration.requireWritable(entityKey.entityType)
    if (entityKey.entityId.isEmpty()) return null

    val hierarchies = configuration.activeByType
    val path = effectiveEventGroupPath(row.eventGroup, hierarchies) ?: return null
    if (entityKey.entityType !in hierarchies) return path

    val member = Member(row.internalMeasurementConsumerId, path)
    val parent = member.parent
    val children = readDescendants(setOfNotNull(member, parent), emptySet(), hierarchies)
    if (children[member].orEmpty().any { it.depth == path.size + 1 }) {
      throw EventGroupHierarchyConflictException(
        "EventGroup has live children and cannot be deleted."
      )
    }

    if (parent != null) {
      val parentRow = readAncestors(setOf(parent), hierarchies)[parent] ?: return path
      val isLeaf =
        children[parent].orEmpty().none {
          it.depth == path.size && it.row.internalEventGroupId != row.internalEventGroupId
        }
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

  private suspend fun readDescendants(
    members: Set<Member>,
    allDescendantsOf: Set<Member>,
    hierarchies: Map<String, List<Level>>,
  ): Map<Member, List<Descendant>> {
    val parentsByScope =
      members
        .flatMap { member ->
          val levels = hierarchies[member.key.entityKey.entityType].orEmpty().drop(member.path.size)
          val descendantLevels = if (member in allDescendantsOf) levels else levels.take(1)
          descendantLevels.map { (member.measurementConsumerId to it.entityType) to member }
        }
        .groupBy({ it.first }, { it.second })

    val descendants = mutableMapOf<Member, MutableList<Descendant>>()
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
        for (ancestor in Member(measurementConsumerId, path).ancestors()) {
          if (ancestor in parentSet) {
            descendants.getOrPut(ancestor) { mutableListOf() }.add(Descendant(path.size, row))
          }
        }
      }
    }
    return descendants
  }

  private fun requireAncestorCoverage(ancestor: Coverage, child: Coverage) {
    if (!ancestor.covers(child)) {
      throw EventGroupHierarchyConflictException(
        "An ancestor EventGroup's declared media types and availability must cover the EventGroup."
      )
    }
  }

  private fun requireDescendantCoverage(parent: Coverage, descendant: Coverage) {
    if (!parent.covers(descendant)) {
      throw EventGroupHierarchyConflictException(
        "An EventGroup's declared media types and availability must cover its live descendants."
      )
    }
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
}
