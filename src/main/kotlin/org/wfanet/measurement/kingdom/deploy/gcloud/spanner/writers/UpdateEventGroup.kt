// Copyright 2020 The Cross-Media Measurement Authors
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

import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Value
import com.google.protobuf.Struct
import com.google.type.endTimeOrNull
import com.google.type.startTimeOrNull
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupDetails
import org.wfanet.measurement.internal.kingdom.EventGroupKt
import org.wfanet.measurement.internal.kingdom.EventGroupOrBuilder
import org.wfanet.measurement.internal.kingdom.MediaType
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupInvalidArgsException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupHierarchyResolver
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader

/**
 * Update [EventGroup] in the database.
 *
 * Throws one of the following [KingdomInternalException] types on [execute].
 * * [EventGroupNotFoundException] EventGroup not found
 * * [EventGroupStateIllegalException] EventGroup state is DELETED
 * * [EventGroupInvalidArgsException] MeasurementConsumer ids mismatch
 * * [InvalidFieldValueException] EventGroup identity or hierarchy metadata changes
 * * [EventGroupHierarchyConflictException] EventGroup hierarchy level is pending activation
 */
class UpdateEventGroup(private val request: EventGroup) : SpannerWriter<EventGroup, EventGroup>() {
  override suspend fun TransactionScope.runTransaction(): EventGroup {
    val externalDataProviderId = ExternalId(request.externalDataProviderId)
    val externalEventGroupId = ExternalId(request.externalEventGroupId)

    val result: EventGroupReader.Result =
      EventGroupReader()
        .readStoredByDataProvider(transactionContext, externalDataProviderId, externalEventGroupId)
        ?: throw EventGroupNotFoundException(externalDataProviderId, externalEventGroupId)

    return EventGroupHierarchyMutations(this, result.internalDataProviderId)
      .update(listOf(EventGroupUpdate(request, result)))
      .single()
  }

  override fun ResultScope<EventGroup>.buildResult(): EventGroup {
    return checkNotNull(transactionResult).copy { updateTime = commitTimestamp.toProto() }
  }
}

internal data class EventGroupUpdate(
  val request: EventGroup,
  val stored: EventGroupReader.Result,
  val batchIndex: Int? = null,
) {
  suspend fun validate(
    hierarchy: EventGroupHierarchyResolver,
    previous: EventGroupOrBuilder,
  ): List<EventGroup.EntityKey> {
    val externalEventGroupId = ExternalId(request.externalEventGroupId)
    val externalMeasurementConsumerId = ExternalId(request.externalMeasurementConsumerId)

    if (stored.eventGroup.state == EventGroup.State.DELETED) {
      throw EventGroupStateIllegalException(
        externalEventGroupId,
        externalEventGroupId,
        stored.eventGroup.state,
      )
    }

    if (stored.eventGroup.externalMeasurementConsumerId != externalMeasurementConsumerId.value) {
      throw EventGroupInvalidArgsException(
        ExternalId(stored.eventGroup.externalMeasurementConsumerId),
        externalMeasurementConsumerId,
      )
    }
    val eventGroupField =
      if (batchIndex == null) "event_group" else "requests.$batchIndex.event_group"
    return validateHierarchyIdentity(request, stored, previous, hierarchy, eventGroupField)
  }
}

/** Buffers the mutation and prepares the response for hierarchy resolution. */
internal fun SpannerWriter.TransactionScope.bufferEventGroupUpdate(
  request: EventGroup,
  result: EventGroupReader.Result,
  effectivePath: List<EventGroup.EntityKey>,
): EventGroup.Builder {
  val providedEventGroupId: String? = request.providedEventGroupId.ifBlank { null }

  transactionContext.bufferUpdateMutation(Table.EVENT_GROUPS) {
    set("DataProviderId").to(result.internalDataProviderId)
    set("EventGroupId").to(result.internalEventGroupId)
    set("ProvidedEventGroupId" to providedEventGroupId)
    set("UpdateTime" to Value.COMMIT_TIMESTAMP)
    set("DataAvailabilityStartTime")
      .to(request.dataAvailabilityInterval.startTimeOrNull?.toGcloudTimestamp())
    set("DataAvailabilityEndTime")
      .to(request.dataAvailabilityInterval.endTimeOrNull?.toGcloudTimestamp())

    val detailsValue =
      if (request.hasDetails()) {
        Value.protoMessage(request.details)
      } else {
        Value.protoMessage(null, EventGroupDetails.getDescriptor())
      }
    set("EventGroupDetails").to(detailsValue)

    if (request.hasEntityKey()) {
      set("EntityType" to request.entityKey.entityType)
      set("EntityId" to request.entityKey.entityId.ifEmpty { null })
    } else {
      set("EntityType" to Table.DEFAULT_ENTITY_TYPE)
      set("EntityId" to null as String?)
    }

    val entityMetadataValue =
      if (request.hasEntityMetadata()) {
        Value.protoMessage(request.entityMetadata)
      } else {
        Value.protoMessage(null, Struct.getDescriptor())
      }
    set("EntityMetadata").to(entityMetadataValue)
  }

  return request.toBuilder().apply {
    state = result.storedState
    clearEffectiveEntityMetadata()
    clearExternalParentEventGroupId()
    clearHasChildren()
    // An update can omit its immutable path. Return the effective path without backfilling it.
    clearEntityPath()
    addAllEntityPath(effectivePath)
    if (!request.hasEntityKey()) {
      entityKey = EventGroupKt.entityKey { entityType = Table.DEFAULT_ENTITY_TYPE }
    }
  }
}

private suspend fun validateHierarchyIdentity(
  request: EventGroup,
  result: EventGroupReader.Result,
  previous: EventGroupOrBuilder,
  hierarchy: EventGroupHierarchyResolver,
  eventGroupField: String,
): List<EventGroup.EntityKey> {
  val existing = result.eventGroup
  val configuration = hierarchy.levels(result.internalDataProviderId)
  val existingType = existing.storedEntityType
  val requestedType = request.storedEntityType
  configuration.requireWritable(existingType)
  configuration.requireWritable(requestedType)
  val activeHierarchies = configuration.activeByType
  val existingPath = effectiveEventGroupPath(existing, activeHierarchies).orEmpty()

  if (request.entityPathCount > 0 && request.entityPathList != existingPath) {
    throw InvalidFieldValueException("$eventGroupField.entity_path") {
      "$it cannot change on update."
    }
  }

  // A standalone EventGroup may acquire its first key during migration.
  val keyIsFixed =
    previous.entityKey.entityId.isNotEmpty() ||
      existingPath.isNotEmpty() ||
      existingType in activeHierarchies ||
      requestedType in activeHierarchies
  if (
    previous.storedEntityType != requestedType ||
      previous.entityKey.entityId != request.entityKey.entityId
  ) {
    if (keyIsFixed) {
      throw InvalidFieldValueException("$eventGroupField.entity_key") {
        "$it cannot change on update."
      }
    }
    request.validateEntityKey("$eventGroupField.entity_key")
  }

  if (existingPath.isEmpty()) {
    if (effectiveEventGroupPath(request, activeHierarchies) != null) {
      throw InvalidFieldValueException("$eventGroupField.entity_metadata") {
        "$it cannot introduce a hierarchy path on update."
      }
    }
    return existingPath
  }

  val levels = activeHierarchies[existing.entityKey.entityType].orEmpty()
  for ((level, key) in levels.zip(existingPath)) {
    val idKey = level.idEntityMetadataKey
    if (request.entityMetadata.fieldsMap[idKey]?.stringValue != key.entityId) {
      throw InvalidFieldValueException("$eventGroupField.entity_metadata") {
        "$it must preserve the value at hierarchy ID key '$idKey'."
      }
    }
  }
  return existingPath
}

internal fun AsyncDatabaseClient.TransactionContext.syncMediaTypes(
  dataProviderId: InternalId,
  eventGroupId: InternalId,
  existingMediaTypes: Set<MediaType>,
  replacementMediaTypes: Set<MediaType>,
) {
  if (replacementMediaTypes == existingMediaTypes) {
    return // Optimization.
  }

  for (mediaType in replacementMediaTypes subtract existingMediaTypes) {
    bufferInsertMutation(Table.EVENT_GROUP_MEDIA_TYPES) {
      set("DataProviderId").to(dataProviderId)
      set("EventGroupId").to(eventGroupId)
      set("MediaType").to(mediaType)
    }
  }
  for (mediaType in existingMediaTypes subtract replacementMediaTypes) {
    buffer(
      Mutation.delete(
        Table.EVENT_GROUP_MEDIA_TYPES,
        Key.of(dataProviderId.value, eventGroupId.value, mediaType),
      )
    )
  }
}

/** Entity type persisted by the create and update writers when the request omits its key. */
internal val EventGroupOrBuilder.storedEntityType: String
  get() = if (hasEntityKey()) entityKey.entityType else Table.DEFAULT_ENTITY_TYPE

internal object Table {
  const val EVENT_GROUPS = "EventGroups"
  const val EVENT_GROUP_MEDIA_TYPES = "EventGroupMediaTypes"
  /** Mirrors the column default declared in `add-event-group-entity-key.sql`. */
  const val DEFAULT_ENTITY_TYPE = "campaign"
}
