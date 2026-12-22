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

import com.google.cloud.spanner.Value
import com.google.protobuf.Timestamp
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.common.toGcloudTimestamp
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.set
import org.wfanet.measurement.gcloud.spanner.to
import org.wfanet.measurement.gcloud.spanner.toInt64
import org.wfanet.measurement.internal.kingdom.CreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupKt
import org.wfanet.measurement.internal.kingdom.MediaType
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.DataProviderNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementConsumerNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.DataProviderReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.MeasurementConsumerReader

/**
 * Creates a EventGroup in the database
 *
 * Throws one of the following [KingdomInternalException] types on [execute].
 * * [MeasurementConsumerNotFoundException] MeasurementConsumer not found
 * * [DataProviderNotFoundException] DataProvider not found
 */
class CreateEventGroup(private val request: CreateEventGroupRequest) :
  SpannerWriter<EventGroup, EventGroup>() {

  override suspend fun TransactionScope.runTransaction(): EventGroup {
    val externalMeasurementConsumerId = ExternalId(request.eventGroup.externalMeasurementConsumerId)
    val measurementConsumerId: InternalId =
      MeasurementConsumerReader.readMeasurementConsumerId(
        transactionContext,
        externalMeasurementConsumerId,
      ) ?: throw MeasurementConsumerNotFoundException(externalMeasurementConsumerId)

    val externalDataProviderId = ExternalId(request.eventGroup.externalDataProviderId)
    val dataProviderId: InternalId =
      DataProviderReader.readDataProviderId(transactionContext, externalDataProviderId)
        ?: throw DataProviderNotFoundException(externalDataProviderId)

    val mutations = EventGroupHierarchyMutations(this, dataProviderId)
    val existing =
      if (request.requestId.isEmpty()) null
      else
        EventGroupReader()
          .readByCreateRequestId(transactionContext, dataProviderId, request.requestId)
    val rows =
      existing?.let { listOf(it) }
        ?: mutations.create(
          listOf(EventGroupHierarchyMutations.Creation(request, measurementConsumerId))
        )
    return mutations.buildEventGroups(rows).single()
  }

  override fun ResultScope<EventGroup>.buildResult(): EventGroup {
    val eventGroup: EventGroup = checkNotNull(transactionResult)
    return if (eventGroup.hasCreateTime() && eventGroup.hasUpdateTime()) {
      // Existing EventGroup.
      eventGroup
    } else {
      // New EventGroup.
      val commitTime: Timestamp = commitTimestamp.toProto()
      eventGroup.copy {
        createTime = commitTime
        updateTime = commitTime
      }
    }
  }
}

/** Buffers an insert mutation for the EventGroups table. */
internal fun SpannerWriter.TransactionScope.createEventGroup(
  dataProviderId: InternalId,
  measurementConsumerId: InternalId,
  request: CreateEventGroupRequest,
  entityPath: String? = null,
  isLeaf: Boolean = true,
): EventGroupReader.Result {
  val internalEventGroupId: InternalId = idGenerator.generateInternalId()
  val externalEventGroupId: ExternalId = idGenerator.generateExternalId()
  transactionContext.bufferInsertMutation("EventGroups") {
    set("EventGroupId" to internalEventGroupId)
    set("ExternalEventGroupId" to externalEventGroupId)
    set("MeasurementConsumerId" to measurementConsumerId)
    set("DataProviderId" to dataProviderId)
    if (request.requestId.isNotEmpty()) {
      set("CreateRequestId" to request.requestId)
    }
    if (request.eventGroup.providedEventGroupId.isNotEmpty()) {
      set("ProvidedEventGroupId" to request.eventGroup.providedEventGroupId)
    }
    set("CreateTime" to Value.COMMIT_TIMESTAMP)
    set("UpdateTime" to Value.COMMIT_TIMESTAMP)
    if (request.eventGroup.dataAvailabilityInterval.hasStartTime()) {
      set("DataAvailabilityStartTime")
        .to(request.eventGroup.dataAvailabilityInterval.startTime.toGcloudTimestamp())
    }
    if (request.eventGroup.dataAvailabilityInterval.hasEndTime()) {
      set("DataAvailabilityEndTime")
        .to(request.eventGroup.dataAvailabilityInterval.endTime.toGcloudTimestamp())
    }
    if (request.eventGroup.hasDetails()) {
      set("EventGroupDetails").to(request.eventGroup.details)
    }
    if (request.eventGroup.hasEntityKey()) {
      set("EntityType" to request.eventGroup.entityKey.entityType)
      set("EntityId" to request.eventGroup.entityKey.entityId.ifEmpty { null })
    }
    if (request.eventGroup.hasEntityMetadata()) {
      set("EntityMetadata").to(request.eventGroup.entityMetadata)
    }
    if (entityPath != null) {
      set("EntityPath").to(entityPath)
      set("IsLeaf").to(isLeaf)
    }
    set("State").toInt64(EventGroup.State.ACTIVE)
  }

  insertEventGroupMediaTypes(
    dataProviderId,
    internalEventGroupId,
    request.eventGroup.mediaTypesList,
  )

  val eventGroup =
    request.eventGroup.toBuilder().apply {
      this.externalEventGroupId = externalEventGroupId.value
      this.state = EventGroup.State.ACTIVE
      clearEffectiveEntityMetadata()
      clearExternalParentEventGroupId()
      clearHasChildren()
      clearCreateTime()
      clearUpdateTime()
      // Mirror the EntityType column DEFAULT: when the caller doesn't supply entity_key, the row
      // is stored with EntityType="campaign" and EntityId=NULL. Reflect that in the echoed
      // response so it matches what a subsequent Get returns.
      if (!request.eventGroup.hasEntityKey()) {
        entityKey = EventGroupKt.entityKey { entityType = Table.DEFAULT_ENTITY_TYPE }
      }
    }
  return EventGroupReader.Result(
    eventGroup,
    internalEventGroupId,
    dataProviderId,
    measurementConsumerId,
    request.requestId.ifEmpty { null },
    isLeaf,
  )
}

internal fun SpannerWriter.TransactionScope.insertEventGroupMediaTypes(
  dataProviderId: InternalId,
  eventGroupId: InternalId,
  mediaTypes: Iterable<MediaType>,
) {
  for (mediaType in mediaTypes) {
    transactionContext.bufferInsertMutation(Table.EVENT_GROUP_MEDIA_TYPES) {
      set("DataProviderId").to(dataProviderId)
      set("EventGroupId").to(eventGroupId)
      set("MediaType").to(mediaType)
    }
  }
}
