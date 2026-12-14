/*
 * Copyright 2023 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers

import com.google.cloud.spanner.Value
import com.google.protobuf.Struct
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.internal.kingdom.DeleteEventGroupRequest
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupDetails
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.effectiveEventGroupPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.readHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader

/**
 * Soft Delete [EventGroup] in the database.
 *
 * Throws one of the following [KingdomInternalException] types on [execute]:
 * * [EventGroupNotFoundException] EventGroup not found
 * * [EventGroupStateIllegalException] EventGroup state is DELETED
 * * [EventGroupHierarchyConflictException] EventGroup has live children
 */
class DeleteEventGroup(private val request: DeleteEventGroupRequest) :
  SpannerWriter<EventGroup, EventGroup>() {

  override suspend fun TransactionScope.runTransaction(): EventGroup {
    val externalEventGroupId = ExternalId(request.externalEventGroupId)
    val externalDataProviderId = ExternalId(request.externalDataProviderId)
    val result: EventGroupReader.Result =
      EventGroupReader()
        .readByDataProvider(transactionContext, externalDataProviderId, externalEventGroupId)
        ?: throw EventGroupNotFoundException(externalDataProviderId, externalEventGroupId)
    if (result.eventGroup.state == EventGroup.State.DELETED) {
      throw EventGroupStateIllegalException(
        ExternalId(result.eventGroup.externalDataProviderId),
        externalEventGroupId,
        result.eventGroup.state,
      )
    }
    val derivedPath = readPathForDeletion(result)?.takeIf { result.eventGroup.entityPathCount == 0 }

    // Deleting a child leaves its ancestors' accumulated media types and availability unchanged.
    transactionContext.bufferUpdateMutation("EventGroups") {
      set("DataProviderId" to result.internalDataProviderId.value)
      set("EventGroupId" to result.internalEventGroupId.value)
      set("MeasurementConsumerCertificateId" to null as Long?)
      set("ProvidedEventGroupId" to null as String?)
      set("DataAvailabilityStartTime").to(Value.timestamp(null))
      set("DataAvailabilityEndTime").to(Value.timestamp(null))
      set("EventGroupDetails").to(null, EventGroupDetails.getDescriptor())
      if (derivedPath != null) {
        // Preserve a legacy path before clearing the metadata that supplied its IDs.
        val encoded = EventGroupHierarchyPath.encode(derivedPath)
        if (
          !EventGroupHierarchyPath.fitsIndexKey(result.eventGroup.entityKey.entityType, encoded)
        ) {
          throw EventGroupHierarchyConflictException(
            "The EventGroup's hierarchy path is too large to preserve on deletion."
          )
        }
        set("EntityPath" to encoded)
      }
      set("EntityMetadata").to(null, Struct.getDescriptor())
      set("IsLeaf" to true)
      set("UpdateTime" to Value.COMMIT_TIMESTAMP)
      set("State").toInt64(EventGroup.State.DELETED)
    }
    transactionContext.syncMediaTypes(
      result.internalDataProviderId,
      result.internalEventGroupId,
      existingMediaTypes = result.eventGroup.mediaTypesList.toSet(),
      replacementMediaTypes = emptySet(),
    )

    return result.eventGroup.copy {
      this.state = EventGroup.State.DELETED
      clearProvidedEventGroupId()
      mediaTypes.clear()
      clearDataAvailabilityInterval()
      clearDetails()
      if (derivedPath != null) entityPath += derivedPath
      clearEntityMetadata()
    }
  }

  private suspend fun TransactionScope.readPathForDeletion(
    parent: EventGroupReader.Result
  ): List<EventGroup.EntityKey>? {
    val configuration = readHierarchyLevels(transactionContext, parent.internalDataProviderId)
    val entityKey = parent.eventGroup.entityKey
    configuration.requireWritable(entityKey.entityType)
    if (entityKey.entityId.isEmpty()) return null

    val hierarchies = configuration.activeByType
    val parentPath = effectiveEventGroupPath(parent.eventGroup, hierarchies) ?: return null
    val childType =
      hierarchies[entityKey.entityType]?.getOrNull(parentPath.size)?.entityType ?: return parentPath
    val candidates =
      EventGroupReader()
        .readHierarchyChildCandidates(
          transactionContext,
          parent.internalDataProviderId,
          parent.internalMeasurementConsumerId,
          childType,
          listOf(EventGroupHierarchyPath.encode(parentPath)),
        )
    if (
      candidates.any {
        effectiveEventGroupPath(it.eventGroup, hierarchies)?.dropLast(1) == parentPath
      }
    ) {
      throw EventGroupHierarchyConflictException(
        "EventGroup has live children and cannot be deleted."
      )
    }
    return parentPath
  }

  override fun ResultScope<EventGroup>.buildResult(): EventGroup {
    val eventGroup = checkNotNull(transactionResult)
    return eventGroup.copy { updateTime = commitTimestamp.toProto() }
  }
}
