// Copyright 2021 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.kingdom.deploy.gcloud.spanner

import com.google.cloud.spanner.ErrorCode
import com.google.cloud.spanner.SpannerException
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.TimestampBound
import com.google.protobuf.util.Timestamps
import io.grpc.Status
import java.time.DateTimeException
import java.time.Duration
import java.time.LocalDate
import java.util.concurrent.TimeUnit
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.single
import org.wfanet.measurement.common.grpc.grpcRequire
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.kingdom.BatchCreateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.BatchCreateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.BatchUpdateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.BatchUpdateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.CreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.DeleteEventGroupRequest
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.GetEventGroupRequest
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.UpdateEventGroupRequest
import org.wfanet.measurement.kingdom.common.EntityPaths
import org.wfanet.measurement.kingdom.common.EntityPaths.DEFAULT_ENTITY_TYPE
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.CertificateIsInvalidException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.DataProviderNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupFieldConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHasActiveChildrenException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevelStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupInvalidArgsException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundByEntityPathException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundByMeasurementConsumerException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementConsumerCertificateNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementConsumerNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.RequiredFieldNotSetException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.queries.StreamEventGroups
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.DataProviderReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.MeasurementConsumerReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers.BatchCreateEventGroups
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers.BatchUpdateEventGroups
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers.CreateEventGroup
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers.DeleteEventGroup
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.writers.UpdateEventGroup

class SpannerEventGroupsService(
  private val idGenerator: IdGenerator,
  private val client: AsyncDatabaseClient,
  maxReadStaleness: Duration,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
) : EventGroupsCoroutineImplBase(coroutineContext) {
  private val staleReadTimestampBound =
    if (maxReadStaleness.isZero) TimestampBound.strong()
    else TimestampBound.ofMaxStaleness(maxReadStaleness.toNanos(), TimeUnit.NANOSECONDS)

  private fun EventGroup.validateEntityFields(fieldPath: String) {
    fun invalid(field: String, reason: String): Nothing {
      throw InvalidFieldValueException("$fieldPath.$field") { name -> "$name $reason" }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val key = entityKey
    val path = entityPathList
    if (hasEntityKey()) {
      if (!EntityPaths.isUrlSafeId(key.entityType)) {
        invalid("entity_key.entity_type", "must be URL-safe.")
      }
      if (key.entityType == DEFAULT_ENTITY_TYPE && key.entityId.isEmpty() && path.isEmpty()) return
      if (!EntityPaths.isUrlSafeId(key.entityId)) {
        invalid(
          "entity_key.entity_id",
          "must be URL-safe and may be omitted only for standalone campaigns.",
        )
      }
    }
    if (path.isEmpty()) return
    if (path.last() != key || !isValidEntityPath(path)) {
      invalid("entity_path", "must contain URL-safe types and IDs and end at the entity key.")
    }
    if (!EntityPaths.fitsIndexKey(key.entityType, EntityPaths.encode(path))) {
      invalid("entity_path", "exceeds the Spanner index key size limit.")
    }
  }

  private fun isValidEntityPath(path: List<EventGroup.EntityKey>): Boolean =
    path.all { EntityPaths.isUrlSafeId(it.entityType) && EntityPaths.isUrlSafeId(it.entityId) }

  override suspend fun createEventGroup(request: CreateEventGroupRequest): EventGroup {
    request.eventGroup.validateEntityFields("event_group")
    try {
      return CreateEventGroup(request).execute(client, idGenerator)
    } catch (e: SpannerException) {
      throw e.asWriteException()
    } catch (e: EventGroupFieldConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupHierarchyLevelStateIllegalException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupNotFoundByEntityPathException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: MeasurementConsumerNotFoundException) {
      throw e.asStatusRuntimeException(
        Status.Code.FAILED_PRECONDITION,
        "MeasurementConsumer not found.",
      )
    } catch (e: DataProviderNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND, "DataProvider not found.")
    } catch (e: CertificateIsInvalidException) {
      throw e.asStatusRuntimeException(
        Status.Code.FAILED_PRECONDITION,
        "MeasurementConsumer's Certificate is invalid.",
      )
    } catch (e: MeasurementConsumerCertificateNotFoundException) {
      throw e.asStatusRuntimeException(
        Status.Code.FAILED_PRECONDITION,
        "MeasurementConsumer's Certificate not found.",
      )
    } catch (e: KingdomInternalException) {
      throw e.asStatusRuntimeException(Status.Code.INTERNAL, "Unexpected internal error.")
    }
  }

  override suspend fun batchCreateEventGroups(
    request: BatchCreateEventGroupsRequest
  ): BatchCreateEventGroupsResponse {
    val externalDataProviderId = request.externalDataProviderId
    if (externalDataProviderId == 0L) {
      throw RequiredFieldNotSetException("external_data_provider_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val requestIdSet = mutableSetOf<String>()
    request.requestsList.forEachIndexed { index, subRequest ->
      val childExternalDataProviderId = subRequest.eventGroup.externalDataProviderId
      if (
        childExternalDataProviderId != 0L && childExternalDataProviderId != externalDataProviderId
      ) {
        throw InvalidFieldValueException("requests.$index.event_group.external_data_provider_id") {
            fieldPath ->
            "Value of $fieldPath differs from that of the parent request"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      val requestId = subRequest.requestId
      if (requestId.isNotEmpty()) {
        if (!requestIdSet.add(requestId)) {
          throw InvalidFieldValueException("requests.$index.request_id") { fieldPath ->
              "Value of $fieldPath is duplicate in the batch of requests"
            }
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }
      }

      if (!subRequest.hasEventGroup()) {
        throw RequiredFieldNotSetException("requests.$index.event_group")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      subRequest.eventGroup.validateEntityFields("requests.$index.event_group")
    }

    try {
      return BatchCreateEventGroups(request).execute(client, idGenerator)
    } catch (e: SpannerException) {
      throw e.asWriteException()
    } catch (e: EventGroupFieldConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupHierarchyLevelStateIllegalException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupNotFoundByEntityPathException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: MeasurementConsumerNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: DataProviderNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: CertificateIsInvalidException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: MeasurementConsumerCertificateNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: KingdomInternalException) {
      throw e.asStatusRuntimeException(Status.Code.INTERNAL, "Unexpected internal error.")
    }
  }

  private fun SpannerException.asWriteException(): RuntimeException {
    if (errorCode != ErrorCode.ALREADY_EXISTS) return this
    return Status.ALREADY_EXISTS.withDescription("EventGroup already exists.")
      .withCause(this)
      .asRuntimeException()
  }

  override suspend fun updateEventGroup(request: UpdateEventGroupRequest): EventGroup {
    grpcRequire(request.eventGroup.externalDataProviderId > 0L) {
      "ExternalDataProviderId unspecified"
    }
    grpcRequire(request.eventGroup.externalEventGroupId > 0L) { "ExternalEventGroupId unspecified" }
    request.eventGroup.validateEntityFields("event_group")
    try {
      return UpdateEventGroup(request.eventGroup).execute(client, idGenerator)
    } catch (e: SpannerException) {
      throw e.asWriteException()
    } catch (e: EventGroupFieldConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupHierarchyLevelStateIllegalException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupInvalidArgsException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: CertificateIsInvalidException) {
      throw e.asStatusRuntimeException(
        Status.Code.FAILED_PRECONDITION,
        "MeasurementConsumer's Certificate is invalid.",
      )
    } catch (e: MeasurementConsumerCertificateNotFoundException) {
      throw e.asStatusRuntimeException(
        Status.Code.FAILED_PRECONDITION,
        "MeasurementConsumer's Certificate not found.",
      )
    } catch (e: EventGroupNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
    } catch (e: EventGroupStateIllegalException) {
      when (e.state) {
        EventGroup.State.DELETED -> {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup state is DELETED.")
        }
        EventGroup.State.ACTIVE,
        EventGroup.State.STATE_UNSPECIFIED,
        EventGroup.State.UNRECOGNIZED -> {
          throw e.asStatusRuntimeException(Status.Code.INTERNAL, "Unexpected internal error.")
        }
      }
    } catch (e: KingdomInternalException) {
      throw e.asStatusRuntimeException(Status.Code.INTERNAL, "Unexpected internal error.")
    }
  }

  override suspend fun batchUpdateEventGroup(
    request: BatchUpdateEventGroupsRequest
  ): BatchUpdateEventGroupsResponse {
    if (request.externalDataProviderId == 0L) {
      throw RequiredFieldNotSetException("external_data_provider_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    val externalDataProviderId = request.externalDataProviderId

    request.requestsList.forEachIndexed { index, subRequest ->
      val subRequestExternalDataProviderId = subRequest.eventGroup.externalDataProviderId

      if (subRequestExternalDataProviderId == 0L) {
        throw RequiredFieldNotSetException("requests.$index.event_group.external_data_provider_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      if (subRequestExternalDataProviderId != externalDataProviderId) {
        throw InvalidFieldValueException("requests.$index.event_group.external_data_provider_id") {
            "Subrequest's externalDataProviderId $subRequestExternalDataProviderId different from parent's externalDataProviderId $externalDataProviderId"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      if (subRequest.eventGroup.externalEventGroupId == 0L) {
        throw RequiredFieldNotSetException("requests.$index.event_group.external_event_group_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      subRequest.eventGroup.validateEntityFields("requests.$index.event_group")
    }

    try {
      return BatchUpdateEventGroups(request).execute(client, idGenerator)
    } catch (e: SpannerException) {
      throw e.asWriteException()
    } catch (e: EventGroupFieldConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupHierarchyLevelStateIllegalException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupInvalidArgsException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: CertificateIsInvalidException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: MeasurementConsumerCertificateNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: EventGroupStateIllegalException) {
      when (e.state) {
        EventGroup.State.DELETED -> {
          throw e.asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup state is DELETED.")
        }
        EventGroup.State.ACTIVE,
        EventGroup.State.STATE_UNSPECIFIED,
        EventGroup.State.UNRECOGNIZED -> {
          throw e.asStatusRuntimeException(Status.Code.INTERNAL, "Unexpected internal error.")
        }
      }
    } catch (e: KingdomInternalException) {
      throw e.asStatusRuntimeException(Status.Code.INTERNAL, "Unexpected internal error.")
    }
  }

  override suspend fun getEventGroup(request: GetEventGroupRequest): EventGroup {
    grpcRequire(request.externalEventGroupId != 0L) { "external_event_group_id not specified" }
    val externalEventGroupId = ExternalId(request.externalEventGroupId)
    val reader = EventGroupReader(request.view)

    client.readOnlyTransaction().use { transaction ->
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf enum accessors cannot return null.
      return when (request.externalParentIdCase) {
        GetEventGroupRequest.ExternalParentIdCase.EXTERNAL_DATA_PROVIDER_ID -> {
          val externalDataProviderId = ExternalId(request.externalDataProviderId)
          reader.readByDataProvider(transaction, externalDataProviderId, externalEventGroupId)
            ?: throw EventGroupNotFoundException(externalDataProviderId, externalEventGroupId)
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
        }
        GetEventGroupRequest.ExternalParentIdCase.EXTERNAL_MEASUREMENT_CONSUMER_ID -> {
          val externalMeasurementConsumerId = ExternalId(request.externalMeasurementConsumerId)
          reader.readByMeasurementConsumer(
            transaction,
            externalMeasurementConsumerId,
            externalEventGroupId,
          )
            ?: throw EventGroupNotFoundByMeasurementConsumerException(
                externalMeasurementConsumerId,
                externalEventGroupId,
              )
              .asStatusRuntimeException(Status.Code.NOT_FOUND)
        }
        GetEventGroupRequest.ExternalParentIdCase.EXTERNALPARENTID_NOT_SET ->
          throw Status.INVALID_ARGUMENT.withDescription("external_parent_id not specified")
            .asRuntimeException()
      }
    }
  }

  override suspend fun deleteEventGroup(request: DeleteEventGroupRequest): EventGroup {
    grpcRequire(request.externalDataProviderId != 0L) { "external_data_provider_id unspecified" }
    grpcRequire(request.externalEventGroupId > 0L) { "external_event_group_id unspecified" }

    try {
      return DeleteEventGroup(request).execute(client, idGenerator)
    } catch (e: EventGroupFieldConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupHierarchyLevelStateIllegalException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupHasActiveChildrenException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: EventGroupNotFoundByMeasurementConsumerException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: EventGroupStateIllegalException) {
      throw when (e.state) {
        EventGroup.State.DELETED -> {
          e.asStatusRuntimeException(Status.Code.NOT_FOUND)
        }
        EventGroup.State.ACTIVE,
        EventGroup.State.STATE_UNSPECIFIED,
        EventGroup.State.UNRECOGNIZED -> {
          e.asStatusRuntimeException(Status.Code.INTERNAL)
        }
      }
    } catch (e: KingdomInternalException) {
      throw e.asStatusRuntimeException(Status.Code.INTERNAL)
    }
  }

  override fun streamEventGroups(request: StreamEventGroupsRequest): Flow<EventGroup> {
    if (request.filter.hasUpdatedAfter() && !Timestamps.isValid(request.filter.updatedAfter)) {
      throw InvalidFieldValueException("filter.updated_after")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.filter.hasUpdatedBefore() && !Timestamps.isValid(request.filter.updatedBefore)) {
      throw InvalidFieldValueException("filter.updated_before")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (
      request.filter.hasUpdatedAfter() &&
        request.filter.hasUpdatedBefore() &&
        Timestamps.compare(request.filter.updatedAfter, request.filter.updatedBefore) > 0
    ) {
      throw InvalidFieldValueException("filter.updated_after")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (
      request.orderBy.field == StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME &&
        (request.filter.hasAfter() || request.filter.hasEventGroupKeyAfter()) &&
        !request.filter.after.hasUpdateTime()
    ) {
      throw RequiredFieldNotSetException("filter.after.update_time")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (
      request.orderBy.field == StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME &&
        request.filter.after.hasUpdateTime() &&
        !Timestamps.isValid(request.filter.after.updateTime)
    ) {
      throw InvalidFieldValueException("filter.after.update_time")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    if (request.filter.hasActivityContains()) {
      val interval = request.filter.activityContains
      if (!interval.hasStartDate()) {
        throw RequiredFieldNotSetException("filter.activity_contains.start_date")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      if (!interval.hasEndDate()) {
        throw RequiredFieldNotSetException("filter.activity_contains.end_date")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

      val startDate: LocalDate =
        try {
          val date = interval.startDate
          if (date.year <= 0) {
            throw DateTimeException("Year must be positive")
          }
          LocalDate.of(date.year, date.month, date.day)
        } catch (_: DateTimeException) {
          throw InvalidFieldValueException("filter.activity_contains.start_date")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

      val endDate: LocalDate =
        try {
          val date = interval.endDate
          if (date.year <= 0) {
            throw DateTimeException("Year must be positive")
          }
          LocalDate.of(date.year, date.month, date.day)
        } catch (_: DateTimeException) {
          throw InvalidFieldValueException("filter.activity_contains.end_date")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        }

      if (startDate > endDate) {
        throw InvalidFieldValueException("filter.activity_contains") {
            "start_date must be before or equal to end_date"
          }
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    val filter = request.filter
    val hasHierarchyFilter =
      filter.parentEventGroupInCount > 0 || filter.entityPathStartsWithCount > 0
    if (!isValidEntityPath(filter.entityPathStartsWithList)) {
      throw InvalidFieldValueException("filter.entity_path_starts_with") { fieldPath ->
          "$fieldPath must contain URL-safe entity types and IDs."
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    filter.parentEventGroupInList.forEachIndexed { index, parent ->
      val field = "filter.parent_event_group_in[$index]"
      if (parent.externalEventGroupId == 0L) {
        throw RequiredFieldNotSetException("$field.external_event_group_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (!parent.hasExternalDataProviderId() && !parent.hasExternalMeasurementConsumerId()) {
        throw RequiredFieldNotSetException("$field.external_parent_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (parent.hasExternalDataProviderId() && parent.externalDataProviderId == 0L) {
        throw InvalidFieldValueException("$field.external_data_provider_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
      if (parent.hasExternalMeasurementConsumerId() && parent.externalMeasurementConsumerId == 0L) {
        throw InvalidFieldValueException("$field.external_measurement_consumer_id")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }
    }

    // The internal ID is the leading key of EventGroupsByExternalId.
    val afterDataProviderId = getAfterDataProviderId(filter)
    val useDataProviderIndex =
      request.filter.externalDataProviderId != 0L &&
        request.orderBy.field == StreamEventGroupsRequest.OrderBy.Field.FIELD_NOT_SPECIFIED &&
        hasCompatibleDataProviderIndexFilters(request.filter) &&
        (afterDataProviderId == 0L || afterDataProviderId == request.filter.externalDataProviderId)

    return flow {
      client.readOnlyTransaction(streamReadBound(request.allowStaleReads)).use { transaction ->
        val dataProviderId =
          if (filter.externalDataProviderId != 0L && (hasHierarchyFilter || useDataProviderIndex)) {
            DataProviderReader.readDataProviderId(
              transaction,
              ExternalId(filter.externalDataProviderId),
            ) ?: return@use
          } else null
        val measurementConsumerId =
          if (filter.externalMeasurementConsumerId != 0L) {
            MeasurementConsumerReader.readMeasurementConsumerId(
              transaction,
              ExternalId(filter.externalMeasurementConsumerId),
            ) ?: return@use
          } else null

        emitAll(
          StreamEventGroups(
              requestFilter = filter,
              orderBy = request.orderBy,
              limit = request.limit,
              view = request.view,
              internalDataProviderId = dataProviderId,
              internalMeasurementConsumerId = measurementConsumerId,
            )
            .execute(transaction)
        )
      }
    }
  }

  private suspend fun streamReadBound(allowStaleReads: Boolean): TimestampBound {
    if (!allowStaleReads || staleReadTimestampBound.mode == TimestampBound.Mode.STRONG) {
      return TimestampBound.strong()
    }
    // MAX_STALENESS is single-use only. Let Spanner choose the timestamp without reading any
    // application data, then use it for one transaction covering the page and its hierarchy.
    return client.singleUseReadOnlyTransaction(staleReadTimestampBound).use { snapshot ->
      snapshot.executeQuery(Statement.of("SELECT 1")).single()
      TimestampBound.ofReadTimestamp(snapshot.readTimestamp)
    }
  }

  @Suppress("DEPRECATION") // The deprecated pagination field is still part of the internal API.
  private fun getAfterDataProviderId(filter: StreamEventGroupsRequest.Filter): Long {
    val key = if (filter.hasAfter()) filter.after.eventGroupKey else filter.eventGroupKeyAfter
    if (key.hasExternalMeasurementConsumerId()) {
      val field =
        if (filter.hasAfter()) "filter.after.event_group_key" else "filter.event_group_key_after"
      throw InvalidFieldValueException(field) { fieldPath ->
          "$fieldPath must identify the EventGroup by DataProvider."
        }
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }
    return key.externalDataProviderId
  }

  private fun hasCompatibleDataProviderIndexFilters(
    filter: StreamEventGroupsRequest.Filter
  ): Boolean =
    filter.externalMeasurementConsumerId == 0L &&
      filter.externalMeasurementConsumerIdInList.isEmpty() &&
      filter.externalDataProviderIdInList.isEmpty() &&
      filter.mediaTypesIntersectList.isEmpty() &&
      !filter.hasDataAvailabilityStartTimeOnOrAfter() &&
      !filter.hasDataAvailabilityEndTimeOnOrBefore() &&
      !filter.hasDataAvailabilityStartTimeOnOrBefore() &&
      !filter.hasDataAvailabilityEndTimeOnOrAfter() &&
      filter.metadataSearchQuery.isEmpty() &&
      !filter.hasActivityContains()
}
