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
import com.google.cloud.spanner.TimestampBound
import com.google.protobuf.util.Timestamps
import io.grpc.Status
import java.time.DateTimeException
import java.time.Duration
import java.time.LocalDate
import java.util.concurrent.TimeUnit
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.chunked
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.transform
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
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.CertificateIsInvalidException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.DataProviderNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyPath
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupInvalidArgsException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundByMeasurementConsumerException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.KingdomInternalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementConsumerCertificateNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementConsumerNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.RequiredFieldNotSetException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.readHierarchyLevels
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.queries.StreamEventGroups
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.DataProviderReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupHierarchyReader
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
    TimestampBound.ofMaxStaleness(maxReadStaleness.toMillis(), TimeUnit.MILLISECONDS)

  override suspend fun createEventGroup(request: CreateEventGroupRequest): EventGroup {
    try {
      return CreateEventGroup(request).execute(client, idGenerator) { eventGroup, commitTime ->
        withCommittedHierarchyDetails(
            listOf(eventGroup),
            TimestampBound.ofReadTimestamp(commitTime),
          )
          .single()
      }
    } catch (e: SpannerException) {
      throw e.asCreateException()
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: EventGroupHierarchyConflictException) {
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
    }

    try {
      return BatchCreateEventGroups(request).execute(client, idGenerator) { response, commitTime ->
        val eventGroupsWithMetadata =
          withCommittedHierarchyDetails(
            response.eventGroupsList,
            TimestampBound.ofReadTimestamp(commitTime),
          )
        response.copy {
          eventGroups.clear()
          eventGroups += eventGroupsWithMetadata
        }
      }
    } catch (e: SpannerException) {
      throw e.asCreateException()
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: EventGroupHierarchyConflictException) {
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

  private fun SpannerException.asCreateException(): RuntimeException {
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
    try {
      return UpdateEventGroup(request.eventGroup).execute(client, idGenerator) {
        eventGroup,
        commitTime ->
        withCommittedHierarchyDetails(
            listOf(eventGroup),
            TimestampBound.ofReadTimestamp(commitTime),
          )
          .single()
      }
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: EventGroupHierarchyConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupInvalidArgsException) {
      throw e.asStatusRuntimeException(
        Status.Code.INVALID_ARGUMENT,
        "EventGroup modification param is invalid.",
      )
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
    }

    try {
      return BatchUpdateEventGroups(request).execute(client, idGenerator) { response, commitTime ->
        val eventGroupsWithMetadata =
          withCommittedHierarchyDetails(
            response.eventGroupsList,
            TimestampBound.ofReadTimestamp(commitTime),
          )
        response.copy {
          eventGroups.clear()
          eventGroups += eventGroupsWithMetadata
        }
      }
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: EventGroupHierarchyConflictException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: EventGroupInvalidArgsException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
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

  private suspend fun withCommittedHierarchyDetails(
    eventGroups: List<EventGroup>,
    commitTimestampBound: TimestampBound,
  ): List<EventGroup> {
    val candidates = eventGroups.filter { it.entityKey.entityId.isNotEmpty() }
    val groupsByProvider =
      if (candidates.isEmpty()) {
        emptyMap()
      } else {
        client.readOnlyTransaction(commitTimestampBound).use { snapshot ->
          val hierarchy = EventGroupHierarchyReader(snapshot)
          candidates
            .groupBy { it.externalDataProviderId }
            .mapValues { (providerId, groups) ->
              val rows =
                EventGroupReader()
                  .batchReadByExternalIds(
                    snapshot,
                    ExternalId(providerId),
                    groups.map { ExternalId(it.externalEventGroupId) },
                  )
              hierarchy.withHierarchyDetails(rows.values.toList()).associateBy {
                it.externalEventGroupId
              }
            }
        }
      }
    return eventGroups.map { eventGroup ->
      val committed =
        groupsByProvider[eventGroup.externalDataProviderId]?.get(eventGroup.externalEventGroupId)
      eventGroup.copy {
        clearEffectiveEntityMetadata()
        externalParentEventGroupId = committed?.externalParentEventGroupId ?: 0L
        hasChildren = committed?.hasChildren ?: false
        if (committed != null) {
          entityPath.clear()
          entityPath += committed.entityPathList
          if (committed.hasEffectiveEntityMetadata()) {
            effectiveEntityMetadata = committed.effectiveEntityMetadata
          }
        } else if (eventGroup.hasEntityMetadata()) {
          effectiveEntityMetadata = entityMetadata
        }
      }
    }
  }

  override suspend fun getEventGroup(request: GetEventGroupRequest): EventGroup {
    grpcRequire(request.externalEventGroupId != 0L) { "external_event_group_id not specified" }
    val externalEventGroupId = ExternalId(request.externalEventGroupId)
    val reader = EventGroupReader(request.view)

    client.readOnlyTransaction().use { transaction ->
      @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf enum accessors cannot return null.
      val result =
        when (request.externalParentIdCase) {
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
      return EventGroupHierarchyReader(transaction).withHierarchyDetails(listOf(result)).single()
    }
  }

  override suspend fun deleteEventGroup(request: DeleteEventGroupRequest): EventGroup {
    grpcRequire(request.externalDataProviderId != 0L) { "external_data_provider_id unspecified" }
    grpcRequire(request.externalEventGroupId > 0L) { "external_event_group_id unspecified" }

    try {
      return DeleteEventGroup(request).execute(client, idGenerator)
    } catch (e: EventGroupHierarchyConflictException) {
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
    val timestampBound =
      if (request.allowStaleReads) {
        staleReadTimestampBound
      } else {
        TimestampBound.strong()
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
    if (filter.parentEventGroupInCount > 0 || filter.entityPathStartsWithCount > 0) {
      grpcRequire(
        filter.entityPathStartsWithList.all {
          EventGroupHierarchyPath.isUrlSafeId(it.entityType) &&
            EventGroupHierarchyPath.isUrlSafeId(it.entityId)
        }
      ) {
        "filter.entity_path_starts_with must contain URL-safe entity types and IDs"
      }
      grpcRequire(
        filter.parentEventGroupInList.all {
          it.externalEventGroupId != 0L &&
            (it.externalDataProviderId != 0L || it.externalMeasurementConsumerId != 0L)
        }
      ) {
        "filter.parent_event_group_in must specify an EventGroup ID and exactly one owner ID"
      }
      return streamHierarchyEventGroups(request)
    }

    // The internal ID is the leading key of EventGroupsByExternalId.
    val afterDataProviderId = getAfterDataProviderId(request)
    val useDataProviderIndex =
      request.filter.externalDataProviderId != 0L &&
        request.orderBy.field == StreamEventGroupsRequest.OrderBy.Field.FIELD_NOT_SPECIFIED &&
        hasCompatibleDataProviderIndexFilters(request.filter) &&
        (afterDataProviderId == 0L || afterDataProviderId == request.filter.externalDataProviderId)

    return flow {
      val internalDataProviderId =
        if (useDataProviderIndex) {
          DataProviderReader.readDataProviderId(
            client.singleUse(timestampBound),
            ExternalId(request.filter.externalDataProviderId),
          ) ?: return@flow
        } else {
          null
        }
      val internalMeasurementConsumerId =
        if (request.filter.externalMeasurementConsumerId != 0L) {
          MeasurementConsumerReader.readMeasurementConsumerId(
            client.singleUse(timestampBound),
            ExternalId(request.filter.externalMeasurementConsumerId),
          ) ?: return@flow
        } else {
          null
        }

      client.singleUseReadOnlyTransaction(timestampBound).use { snapshot ->
        val hierarchy =
          EventGroupHierarchyReader(
            loadLevels = { dataProviderId ->
              client.singleUse(TimestampBound.ofReadTimestamp(snapshot.readTimestamp)).use {
                readHierarchyLevels(it, dataProviderId)
              }
            },
            readMembers = { dataProviderId, keys ->
              client
                .readOnlyTransaction(TimestampBound.ofReadTimestamp(snapshot.readTimestamp))
                .use { EventGroupReader().readHierarchyMembers(it, dataProviderId, keys) }
            },
            readChildren = { dataProviderId, measurementConsumerId, childType, paths ->
              client
                .readOnlyTransaction(TimestampBound.ofReadTimestamp(snapshot.readTimestamp))
                .use {
                  EventGroupReader()
                    .readHierarchyChildCandidates(
                      it,
                      dataProviderId,
                      measurementConsumerId,
                      childType,
                      paths,
                    )
                }
            },
          )
        emitAll(
          StreamEventGroups(
              requestFilter = request.filter,
              orderBy = request.orderBy,
              limit = request.limit,
              view = request.view,
              internalDataProviderId = internalDataProviderId,
              internalMeasurementConsumerId = internalMeasurementConsumerId,
            )
            .execute(snapshot)
            .withHierarchyDetails(hierarchy)
        )
      }
    }
  }

  private fun streamHierarchyEventGroups(request: StreamEventGroupsRequest): Flow<EventGroup> =
    flow {
      // Parent resolution, hierarchy configuration and candidates use one snapshot. Hierarchy
      // requests use a strong read because the max-staleness bound is for single-use reads.
      client.readOnlyTransaction().use { transaction ->
        val filter = request.filter
        val dataProviderId =
          if (filter.externalDataProviderId == 0L) null
          else
            DataProviderReader.readDataProviderId(
              transaction,
              ExternalId(filter.externalDataProviderId),
            ) ?: return@use
        val measurementConsumerId =
          if (filter.externalMeasurementConsumerId == 0L) null
          else
            MeasurementConsumerReader.readMeasurementConsumerId(
              transaction,
              ExternalId(filter.externalMeasurementConsumerId),
            ) ?: return@use
        val hierarchy = EventGroupHierarchyReader(transaction)
        val parents = resolveHierarchyParents(transaction, filter, hierarchy)
        if (filter.parentEventGroupInCount > 0 && parents.isEmpty()) return@use

        emitAll(
          StreamEventGroups(
              requestFilter = filter,
              orderBy = request.orderBy,
              limit = request.limit,
              view = request.view,
              internalDataProviderId = dataProviderId,
              internalMeasurementConsumerId = measurementConsumerId,
              hierarchyFilter =
                StreamEventGroups.HierarchyFilter(filter.entityPathStartsWithList, parents),
            )
            .execute(transaction)
            .withHierarchyDetails(hierarchy)
        )
      }
    }

  private suspend fun resolveHierarchyParents(
    transaction: AsyncDatabaseClient.ReadContext,
    filter: StreamEventGroupsRequest.Filter,
    hierarchy: EventGroupHierarchyReader,
  ): List<StreamEventGroups.ParentPath> {
    val (consumerKeys, providerKeys) =
      filter.parentEventGroupInList.partition { it.externalMeasurementConsumerId != 0L }
    val parentRows = buildList {
      val scopedConsumerKeys =
        consumerKeys.filter { filter.includesMeasurementConsumer(it.externalMeasurementConsumerId) }
      if (scopedConsumerKeys.isNotEmpty()) {
        addAll(
          EventGroupReader()
            .batchReadByMeasurementConsumer(transaction, scopedConsumerKeys.distinct())
        )
      }
      for ((providerId, keys) in providerKeys.groupBy { it.externalDataProviderId }) {
        if (!filter.includesDataProvider(providerId)) continue
        addAll(
          EventGroupReader()
            .batchReadByExternalIds(
              transaction,
              ExternalId(providerId),
              keys.map { ExternalId(it.externalEventGroupId) }.distinct(),
            )
            .values
        )
      }
    }
    return parentRows
      .mapNotNull { row ->
        val parent = row.eventGroup
        if (
          parent.state != EventGroup.State.ACTIVE ||
            !filter.includesDataProvider(parent.externalDataProviderId) ||
            !filter.includesMeasurementConsumer(parent.externalMeasurementConsumerId)
        ) {
          return@mapNotNull null
        }

        val path = parent.entityPathList
        if (path.isEmpty()) return@mapNotNull null

        val levels =
          hierarchy.levels(row.internalDataProviderId).activeByType[parent.entityKey.entityType]
        val childType = levels?.getOrNull(path.size)?.entityType ?: return@mapNotNull null
        StreamEventGroups.ParentPath(
          row.internalDataProviderId,
          row.internalMeasurementConsumerId,
          path,
          childType,
        )
      }
      .distinct()
  }

  private fun StreamEventGroupsRequest.Filter.includesDataProvider(providerId: Long): Boolean =
    (externalDataProviderId == 0L || providerId == externalDataProviderId) &&
      (externalDataProviderIdInCount == 0 || providerId in externalDataProviderIdInList)

  private fun StreamEventGroupsRequest.Filter.includesMeasurementConsumer(
    consumerId: Long
  ): Boolean =
    (externalMeasurementConsumerId == 0L || consumerId == externalMeasurementConsumerId) &&
      (externalMeasurementConsumerIdInCount == 0 ||
        consumerId in externalMeasurementConsumerIdInList)

  @OptIn(ExperimentalCoroutinesApi::class) // Flow.chunked bounds each batch of owner lookups.
  private fun Flow<EventGroupReader.Result>.withHierarchyDetails(
    hierarchy: EventGroupHierarchyReader
  ): Flow<EventGroup> =
    chunked(HIERARCHY_METADATA_BATCH_SIZE).transform { rows ->
      for (eventGroup in hierarchy.withHierarchyDetails(rows)) {
        emit(eventGroup)
      }
    }

  private companion object {
    const val HIERARCHY_METADATA_BATCH_SIZE = 100
  }

  @Suppress("DEPRECATION") // The deprecated pagination field is still part of the internal API.
  private fun getAfterDataProviderId(request: StreamEventGroupsRequest): Long =
    when {
      request.filter.hasAfter() -> request.filter.after.eventGroupKey.externalDataProviderId
      request.filter.hasEventGroupKeyAfter() ->
        request.filter.eventGroupKeyAfter.externalDataProviderId
      else -> 0L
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
