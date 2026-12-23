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
import org.wfanet.measurement.internal.kingdom.MediaType
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.common.EntityPaths
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupFieldConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevelStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupInvalidArgsException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupHierarchyResolver
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader

/**
 * Update [EventGroup] in the database.
 *
 * Throws one of the following [KingdomInternalException] types on [execute].
 * * [EventGroupNotFoundException] EventGroup not found
 * * [EventGroupStateIllegalException] EventGroup state is DELETED
 * * [EventGroupInvalidArgsException] MeasurementConsumer ids mismatch
 * * [EventGroupFieldConflictException] EventGroup identity or hierarchy metadata changes
 * * [EventGroupHierarchyLevelStateIllegalException] EventGroup hierarchy level is pending
 *   activation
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
    previous: EventGroup?,
  ): List<EventGroup.EntityKey> {
    val externalEventGroupId = ExternalId(request.externalEventGroupId)
    val externalMeasurementConsumerId = ExternalId(request.externalMeasurementConsumerId)

    if (stored.eventGroup.state == EventGroup.State.DELETED) {
      throw EventGroupStateIllegalException(
        ExternalId(stored.eventGroup.externalDataProviderId),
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
    val existing = stored.eventGroup
    val configuration = hierarchy.levels(stored.internalDataProviderId)
    val existingType = existing.entityKey.entityType
    val requestedType = request.entityTypeOrDefault
    configuration.requireWritable(existingType)
    configuration.requireWritable(requestedType)
    val activeHierarchies = configuration.activeByType
    val existingPath = existing.effectivePath(activeHierarchies).orEmpty()

    if (request.entityPathCount > 0 && request.entityPathList != existingPath) {
      throw EventGroupFieldConflictException("$eventGroupField.entity_path") {
        "$it cannot change on update."
      }
    }

    // A standalone EventGroup may acquire its first key during migration.
    val previousKey = previous?.entityKey ?: existing.entityKey
    val previousType = previous?.entityTypeOrDefault ?: existingType
    val keyIsFixed =
      previousKey.entityId.isNotEmpty() ||
        existingPath.isNotEmpty() ||
        existingType in activeHierarchies ||
        requestedType in activeHierarchies
    if (
      keyIsFixed &&
        (previousType != requestedType || previousKey.entityId != request.entityKey.entityId)
    ) {
      throw EventGroupFieldConflictException("$eventGroupField.entity_key") {
        "$it cannot change on update."
      }
    }

    if (existingPath.isEmpty()) {
      if (
        EventGroupHierarchyLevels.derivePath(
          request.entityKey,
          request.entityMetadata.fieldsMap,
          activeHierarchies,
        ) != null
      ) {
        throw EventGroupFieldConflictException("$eventGroupField.entity_metadata") {
          "$it cannot introduce a hierarchy path on update."
        }
      }
      return existingPath
    }

    val levels = activeHierarchies[existing.entityKey.entityType].orEmpty()
    for ((level, key) in levels.zip(existingPath)) {
      val idKey = level.idEntityMetadataKey
      if (request.entityMetadata.fieldsMap[idKey]?.stringValue != key.entityId) {
        throw EventGroupFieldConflictException("$eventGroupField.entity_metadata") {
          "$it must preserve the value at hierarchy ID key '$idKey'."
        }
      }
    }
    return existingPath
  }
}

/** Buffers the mutation and prepares the response for hierarchy resolution. */
internal fun SpannerWriter.TransactionScope.bufferEventGroupUpdate(
  request: EventGroup,
  result: EventGroupReader.Result,
  effectivePath: List<EventGroup.EntityKey>,
): EventGroupReader.Fields {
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
      set("EntityType" to EntityPaths.DEFAULT_ENTITY_TYPE)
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

  return EventGroupReader.Fields.fromRequest(
    request,
    request.externalEventGroupId,
    result.eventGroup.state,
    effectivePath,
    request.createTime.takeIf { request.hasCreateTime() },
  )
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

/** The entity type or the default entity type if unspecified. */
internal val EventGroup.entityTypeOrDefault: String
  get() = if (hasEntityKey()) entityKey.entityType else EntityPaths.DEFAULT_ENTITY_TYPE

internal object Table {
  const val EVENT_GROUPS = "EventGroups"
  const val EVENT_GROUP_MEDIA_TYPES = "EventGroupMediaTypes"
}
