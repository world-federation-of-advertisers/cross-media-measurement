/*
 * Copyright 2020 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.kingdom.service.api.v2alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.Timestamp
import com.google.protobuf.struct
import com.google.protobuf.timestamp
import com.google.protobuf.value
import com.google.rpc.errorInfo
import com.google.type.Interval
import com.google.type.date
import com.google.type.interval
import io.grpc.Status
import io.grpc.StatusRuntimeException
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.never
import org.mockito.kotlin.stub
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.mockito.kotlin.wheneverBlocking
import org.wfanet.measurement.api.Version
import org.wfanet.measurement.api.v2alpha.BatchCreateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupMetadata
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt
import org.wfanet.measurement.api.v2alpha.ListEventGroupsPageToken
import org.wfanet.measurement.api.v2alpha.ListEventGroupsPageTokenKt.previousPageEnd
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt.filter
import org.wfanet.measurement.api.v2alpha.ListEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.UpdateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.batchCreateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.batchCreateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.batchUpdateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.batchUpdateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.dateInterval
import org.wfanet.measurement.api.v2alpha.deleteEventGroupRequest
import org.wfanet.measurement.api.v2alpha.encryptedMessage
import org.wfanet.measurement.api.v2alpha.encryptionPublicKey
import org.wfanet.measurement.api.v2alpha.eventGroup
import org.wfanet.measurement.api.v2alpha.eventGroupMetadata
import org.wfanet.measurement.api.v2alpha.getEventGroupRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsPageToken
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.signedMessage
import org.wfanet.measurement.api.v2alpha.testing.makeDataProvider
import org.wfanet.measurement.api.v2alpha.updateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.withDataProviderPrincipal
import org.wfanet.measurement.api.v2alpha.withMeasurementConsumerPrincipal
import org.wfanet.measurement.api.v2alpha.withModelProviderPrincipal
import org.wfanet.measurement.common.ProtoReflection
import org.wfanet.measurement.common.base64UrlDecode
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.apiIdToExternalId
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.testing.captureFirst
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.internal.kingdom.EventGroup as InternalEventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupDetailsKt
import org.wfanet.measurement.internal.kingdom.EventGroupKt as InternalEventGroupKt
import org.wfanet.measurement.internal.kingdom.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.internal.kingdom.MediaType as InternalMediaType
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequestKt
import org.wfanet.measurement.internal.kingdom.batchCreateEventGroupsRequest as internalBatchCreateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.batchCreateEventGroupsResponse as internalBatchCreateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.batchUpdateEventGroupsRequest as internalBatchUpdateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.batchUpdateEventGroupsResponse as internalBatchUpdateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.createEventGroupRequest as internalCreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.dateInterval as internalDateInterval
import org.wfanet.measurement.internal.kingdom.deleteEventGroupRequest as internalDeleteEventGroupRequest
import org.wfanet.measurement.internal.kingdom.eventGroup as internalEventGroup
import org.wfanet.measurement.internal.kingdom.eventGroupDetails
import org.wfanet.measurement.internal.kingdom.eventGroupKey
import org.wfanet.measurement.internal.kingdom.eventTemplate
import org.wfanet.measurement.internal.kingdom.getEventGroupRequest as internalGetEventGroupRequest
import org.wfanet.measurement.internal.kingdom.streamEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.updateEventGroupRequest as internalUpdateEventGroupRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.DataProviderNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupFieldConflictException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHasActiveChildrenException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupHierarchyLevelStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupInvalidArgsException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundByEntityPathException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundByMeasurementConsumerException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupNotFoundException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.EventGroupStateIllegalException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.InvalidFieldValueException as InternalInvalidFieldValueException
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.common.MeasurementConsumerNotFoundException

private val CREATE_TIME: Timestamp = Instant.ofEpochSecond(123).toProtoTime()

private val DATA_PROVIDER_NAME = makeDataProvider(123L)
private val DATA_PROVIDER_NAME_2 = makeDataProvider(124L)
private val DATA_PROVIDER_EXTERNAL_ID =
  apiIdToExternalId(DataProviderKey.fromName(DATA_PROVIDER_NAME)!!.dataProviderId)

private const val MODEL_PROVIDER_NAME = "modelProviders/AAAAAAAAAHs"

private val EVENT_GROUP_NAME = "$DATA_PROVIDER_NAME/eventGroups/AAAAAAAAAHs"
private val EVENT_GROUP_NAME_2 = "$DATA_PROVIDER_NAME/eventGroups/AAAAAAAAAJs"
private val EVENT_GROUP_NAME_3 = "$DATA_PROVIDER_NAME/eventGroups/AAAAAAAAAKs"
private val EVENT_GROUP_NAME_4 = "$DATA_PROVIDER_NAME_2/eventGroups/AAAAAAAAAHs"
private const val MEASUREMENT_CONSUMER_NAME = "measurementConsumers/AAAAAAAAAHs"
private const val MEASUREMENT_CONSUMER_NAME_2 = "measurementConsumers/BBBBBBBBBHs"
private const val MEASUREMENT_CONSUMER_EVENT_GROUP_NAME =
  "$MEASUREMENT_CONSUMER_NAME/eventGroups/AAAAAAAAAHs"
private const val MEASUREMENT_CONSUMER_EVENT_GROUP_NAME_2 =
  "$MEASUREMENT_CONSUMER_NAME/eventGroups/AAAAAAAAAJs"
private val ENCRYPTED_METADATA = encryptedMessage {
  ciphertext = ByteString.copyFromUtf8("encryptedMetadata")
  typeUrl = ProtoReflection.getTypeUrl(EventGroup.Metadata.getDescriptor())
}
private val API_VERSION = Version.V2_ALPHA

private val EVENT_GROUP_EXTERNAL_ID =
  apiIdToExternalId(EventGroupKey.fromName(EVENT_GROUP_NAME)!!.eventGroupId)
private val EVENT_GROUP_EXTERNAL_ID_2 =
  apiIdToExternalId(EventGroupKey.fromName(EVENT_GROUP_NAME_2)!!.eventGroupId)
private val EVENT_GROUP_EXTERNAL_ID_3 =
  apiIdToExternalId(EventGroupKey.fromName(EVENT_GROUP_NAME_3)!!.eventGroupId)
private val MEASUREMENT_CONSUMER_EXTERNAL_ID =
  apiIdToExternalId(
    MeasurementConsumerKey.fromName(MEASUREMENT_CONSUMER_NAME)!!.measurementConsumerId
  )
private val MEASUREMENT_CONSUMER_EXTERNAL_ID_2 =
  apiIdToExternalId(
    MeasurementConsumerKey.fromName(MEASUREMENT_CONSUMER_NAME_2)!!.measurementConsumerId
  )

private val MEASUREMENT_CONSUMER_PUBLIC_KEY = encryptionPublicKey {
  data = ByteString.copyFromUtf8("foodata")
}
private val VID_MODEL_LINES = listOf("model1", "model2")
private val EVENT_TEMPLATE_TYPES = listOf("type1", "type2")
private val EVENT_TEMPLATES =
  EVENT_TEMPLATE_TYPES.map { type -> EventGroupKt.eventTemplate { this.type = type } }
private val INTERNAL_EVENT_TEMPLATES =
  EVENT_TEMPLATE_TYPES.map { type -> eventTemplate { fullyQualifiedType = type } }

private val ENTITY_METADATA_STRUCT = struct {
  fields["brand"] = value { stringValue = "Blammo!" }
  fields["objective"] = value { stringValue = "awareness" }
}

private val EFFECTIVE_ENTITY_METADATA_STRUCT = struct {
  fields["brand"] = value { stringValue = "Inherited brand" }
  fields["objective"] = value { stringValue = "awareness" }
}

private val EVENT_GROUP: EventGroup = eventGroup {
  name = EVENT_GROUP_NAME
  measurementConsumer = MEASUREMENT_CONSUMER_NAME
  eventGroupReferenceId = "aaa"
  measurementConsumerPublicKey = MEASUREMENT_CONSUMER_PUBLIC_KEY.pack()
  // TODO(world-federation-of-advertisers/cross-media-measurement#1301): Stop setting this field.
  signedMeasurementConsumerPublicKey = signedMessage {
    message = this@eventGroup.measurementConsumerPublicKey
    data = message.value
  }
  vidModelLines.addAll(VID_MODEL_LINES)
  eventTemplates.addAll(EVENT_TEMPLATES)
  mediaTypes += MediaType.VIDEO
  eventGroupMetadata = eventGroupMetadata {
    adMetadata =
      EventGroupMetadataKt.adMetadata {
        campaignMetadata =
          EventGroupMetadataKt.AdMetadataKt.campaignMetadata {
            brandName = "Blammo!"
            campaignName = "Log: Better Than Bad"
          }
      }
    entityMetadata = ENTITY_METADATA_STRUCT
  }
  encryptedMetadata = ENCRYPTED_METADATA
  // TODO(world-federation-of-advertisers/cross-media-measurement#1301): Stop setting this field.
  serializedEncryptedMetadata = ENCRYPTED_METADATA.ciphertext
  state = EventGroup.State.ACTIVE
  dataAvailabilityInterval = interval {
    startTime = LocalDate.of(2025, 2, 6).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
    endTime = LocalDate.of(2025, 5, 4).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
  }
  entityKey =
    EventGroupKt.entityKey {
      entityType = "creative"
      entityId = "creative-abc-123"
    }
}

private val INTERNAL_EVENT_GROUP: InternalEventGroup = internalEventGroup {
  externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
  externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
  externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
  providedEventGroupId = EVENT_GROUP.eventGroupReferenceId
  createTime = CREATE_TIME
  mediaTypes += InternalMediaType.VIDEO
  details = eventGroupDetails {
    apiVersion = API_VERSION.string
    measurementConsumerPublicKey = EVENT_GROUP.measurementConsumerPublicKey.value
    vidModelLines.addAll(VID_MODEL_LINES)
    eventTemplates.addAll(INTERNAL_EVENT_TEMPLATES)
    metadata =
      EventGroupDetailsKt.eventGroupMetadata {
        adMetadata =
          EventGroupDetailsKt.EventGroupMetadataKt.adMetadata {
            campaignMetadata =
              EventGroupDetailsKt.EventGroupMetadataKt.AdMetadataKt.campaignMetadata {
                brandName = EVENT_GROUP.eventGroupMetadata.adMetadata.campaignMetadata.brandName
                campaignName =
                  EVENT_GROUP.eventGroupMetadata.adMetadata.campaignMetadata.campaignName
              }
          }
      }
    encryptedMetadata = ENCRYPTED_METADATA.ciphertext
  }
  state = InternalEventGroup.State.ACTIVE
  dataAvailabilityInterval = EVENT_GROUP.dataAvailabilityInterval
  entityKey =
    InternalEventGroupKt.entityKey {
      entityType = EVENT_GROUP.entityKey.entityType
      entityId = EVENT_GROUP.entityKey.entityId
    }
  entityMetadata = ENTITY_METADATA_STRUCT
}

private val EVENT_GROUP_WITH_PATH =
  EVENT_GROUP.copy {
    entityPath +=
      EventGroupKt.entityKey {
        entityType = "campaign"
        entityId = "campaign-abc-123"
      }
    entityPath += EVENT_GROUP.entityKey
  }

private val INTERNAL_EVENT_GROUP_WITH_PATH =
  INTERNAL_EVENT_GROUP.copy {
    entityPath +=
      InternalEventGroupKt.entityKey {
        entityType = "campaign"
        entityId = "campaign-abc-123"
      }
    entityPath += INTERNAL_EVENT_GROUP.entityKey
  }

private val DELETED_EVENT_GROUP: EventGroup = eventGroup {
  name = EVENT_GROUP_NAME
  measurementConsumer = MEASUREMENT_CONSUMER_NAME
  state = EventGroup.State.DELETED
  entityKey = EVENT_GROUP.entityKey
  entityPath += EVENT_GROUP_WITH_PATH.entityPathList
}

private val INTERNAL_DELETED_EVENT_GROUP: InternalEventGroup = internalEventGroup {
  externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
  externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
  externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
  providedEventGroupId = EVENT_GROUP.eventGroupReferenceId
  createTime = CREATE_TIME
  entityKey = INTERNAL_EVENT_GROUP.entityKey
  entityPath += INTERNAL_EVENT_GROUP_WITH_PATH.entityPathList
  state = InternalEventGroup.State.DELETED
}

private val DATE_1 = date {
  year = 2023
  month = 1
  day = 1
}
private val DATE_2 = date {
  year = 2023
  month = 1
  day = 2
}

private val INTERNAL_AGGREGATED_ACTIVITY =
  InternalEventGroupKt.aggregatedActivity {
    interval = internalDateInterval {
      startDate = DATE_1
      endDate = DATE_2
    }
  }
private val AGGREGATED_ACTIVITY =
  EventGroupKt.aggregatedActivity {
    interval = dateInterval {
      startDate = DATE_1
      endDate = DATE_2
    }
  }

private val INTERNAL_EVENT_GROUP_WITH_ACTIVITIES =
  INTERNAL_EVENT_GROUP.copy { aggregatedActivities += INTERNAL_AGGREGATED_ACTIVITY }

private val EVENT_GROUP_WITH_ACTIVITIES =
  EVENT_GROUP.copy { aggregatedActivities += AGGREGATED_ACTIVITY }

@RunWith(JUnit4::class)
class EventGroupsServiceTest {

  private val internalEventGroupsMock: EventGroupsCoroutineImplBase = mockService {
    onBlocking { getEventGroup(any()) }.thenReturn(INTERNAL_EVENT_GROUP)
    onBlocking { createEventGroup(any()) }.thenReturn(INTERNAL_EVENT_GROUP)
    onBlocking { batchCreateEventGroups(any()) }
      .thenReturn(
        internalBatchCreateEventGroupsResponse {
          eventGroups += INTERNAL_EVENT_GROUP
          eventGroups +=
            INTERNAL_EVENT_GROUP.copy {
              externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID_2
              externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
            }
        }
      )
    onBlocking { updateEventGroup(any()) }.thenReturn(INTERNAL_EVENT_GROUP)
    onBlocking { batchUpdateEventGroup(any()) }
      .thenReturn(
        internalBatchUpdateEventGroupsResponse {
          eventGroups += INTERNAL_EVENT_GROUP
          eventGroups +=
            INTERNAL_EVENT_GROUP.copy { externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2 }
        }
      )
    onBlocking { deleteEventGroup(any()) }.thenReturn(INTERNAL_DELETED_EVENT_GROUP)
    onBlocking { streamEventGroups(any()) }
      .thenReturn(
        flowOf(
          INTERNAL_EVENT_GROUP,
          INTERNAL_EVENT_GROUP.copy { externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2 },
          INTERNAL_EVENT_GROUP.copy { externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_3 },
        )
      )
  }

  @get:Rule val grpcTestServerRule = GrpcTestServerRule { addService(internalEventGroupsMock) }

  private lateinit var service: EventGroupsService

  @Before
  fun initService() {
    service = EventGroupsService(EventGroupsCoroutineStub(grpcTestServerRule.channel))
  }

  @Test
  fun `listEventGroups uses strong reads for update ordering without bounds`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        }
    }
    withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
      runBlocking { service.listEventGroups(request) }
    }
    val internal: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internal.allowStaleReads).isFalse()
  }

  @Test
  fun `listEventGroups accepts legacy tokens for existing sort modes`() {
    for (field in
      listOf(
        ListEventGroupsRequest.OrderBy.Field.FIELD_UNSPECIFIED,
        ListEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME,
      )) {
      val request = listEventGroupsRequest {
        parent = MEASUREMENT_CONSUMER_NAME
        pageSize = 2
        orderBy = ListEventGroupsRequestKt.orderBy { this.field = field }
      }
      val response =
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking { service.listEventGroups(request) }
        }
      val token = ListEventGroupsPageToken.parseFrom(response.nextPageToken.base64UrlDecode())
      assertThat(token.hasOrderBy()).isTrue()
      assertThat(token.orderBy).isEqualTo(request.orderBy)
      val legacyToken = token.copy { clearOrderBy() }
      val continued =
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking {
            service.listEventGroups(
              request.copy { pageToken = legacyToken.toByteString().base64UrlEncode() }
            )
          }
        }
      assertThat(continued.eventGroupsCount).isEqualTo(2)
      val error =
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          assertFailsWith<StatusRuntimeException> {
            runBlocking {
              service.listEventGroups(
                request.copy {
                  pageToken = response.nextPageToken
                  orderBy = orderBy.copy { descending = true }
                }
              )
            }
          }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
  }

  @Test
  fun `listEventGroups forwards update bounds with strong reads and update ordering`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      filter = filter {
        updatedAfter = timestamp { seconds = 1 }
        updatedBefore = timestamp { seconds = 2 }
      }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        }
      showDeleted = true
    }
    withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
      runBlocking { service.listEventGroups(request) }
    }
    val internal: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internal.filter.updatedAfter).isEqualTo(request.filter.updatedAfter)
    assertThat(internal.filter.updatedBefore).isEqualTo(request.filter.updatedBefore)
    assertThat(internal.filter.showDeleted).isTrue()
    assertThat(internal.allowStaleReads).isFalse()
    assertThat(internal.orderBy.field).isEqualTo(StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME)
  }

  @Test
  fun `listEventGroups preserves update bounds deletion flag and time cursor while paging`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = 2
      showDeleted = true
      filter = filter {
        updatedAfter = timestamp { seconds = 1 }
        updatedBefore = timestamp { seconds = 2 }
      }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        }
    }
    val updateTime = timestamp {
      seconds = 1
      nanos = 7
    }
    whenever(internalEventGroupsMock.streamEventGroups(any()))
      .thenReturn(
        flowOf(
          INTERNAL_EVENT_GROUP.copy { this.updateTime = updateTime },
          INTERNAL_DELETED_EVENT_GROUP.copy {
            externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
            this.updateTime = updateTime
          },
          INTERNAL_EVENT_GROUP.copy {
            externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_3
            this.updateTime = updateTime
          },
        )
      )
    val response =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }
    assertThat(response.eventGroupsList.map { it.updateTime })
      .containsExactly(updateTime, updateTime)
      .inOrder()
    assertThat(response.eventGroupsList[1])
      .isEqualTo(
        DELETED_EVENT_GROUP.copy {
          name = EVENT_GROUP_NAME_2
          this.updateTime = updateTime
        }
      )
    val token = ListEventGroupsPageToken.parseFrom(response.nextPageToken.base64UrlDecode())
    assertThat(token.updatedAfter).isEqualTo(request.filter.updatedAfter)
    assertThat(token.updatedBefore).isEqualTo(request.filter.updatedBefore)
    assertThat(token.orderBy).isEqualTo(request.orderBy)
    assertThat(token.showDeleted).isTrue()
    assertThat(token.lastEventGroup.updateTime).isEqualTo(updateTime)
    withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
      runBlocking { service.listEventGroups(request.copy { pageToken = response.nextPageToken }) }
    }
    val missingCursor = token.copy { lastEventGroup = lastEventGroup.copy { clearUpdateTime() } }
    val invalidCursorError =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        assertFailsWith<StatusRuntimeException> {
          runBlocking {
            service.listEventGroups(
              request.copy { pageToken = missingCursor.toByteString().base64UrlEncode() }
            )
          }
        }
      }
    assertThat(invalidCursorError.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    val changed =
      listOf(
        request.copy { filter = filter.copy { updatedAfter = timestamp { seconds = 0 } } },
        request.copy { filter = filter.copy { clearUpdatedBefore() } },
        request.copy { orderBy = orderBy.copy { descending = true } },
        request.copy { showDeleted = false },
      )
    for (change in changed) {
      val error =
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          assertFailsWith<StatusRuntimeException> {
            runBlocking {
              service.listEventGroups(change.copy { pageToken = response.nextPageToken })
            }
          }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
  }

  @Test
  fun `listEventGroups rejects invalid update timestamps and reversed bounds`() {
    val invalid = timestamp { nanos = -1 }
    val filters =
      listOf(
        filter { updatedAfter = invalid },
        filter { updatedBefore = invalid },
        filter {
          updatedAfter = timestamp { seconds = 2 }
          updatedBefore = timestamp { seconds = 1 }
        },
      )
    for (criteria in filters) {
      val error =
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          assertFailsWith<StatusRuntimeException> {
            runBlocking {
              service.listEventGroups(
                listEventGroupsRequest {
                  parent = MEASUREMENT_CONSUMER_NAME
                  filter = criteria
                }
              )
            }
          }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
  }

  @Test
  fun `getEventGroup returns the deletion time for a deleted event group`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.getEventGroup(any()) }
      .thenReturn(INTERNAL_DELETED_EVENT_GROUP.copy { this.updateTime = updateTime })
    val result =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP_NAME }) }
      }
    assertThat(result).isEqualTo(DELETED_EVENT_GROUP.copy { this.updateTime = updateTime })
  }

  @Test
  fun `getEventGroup returns event group when mc caller is found`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.getEventGroup(any()) }
      .thenReturn(INTERNAL_EVENT_GROUP.copy { this.updateTime = updateTime })
    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }

    val result =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.getEventGroup(request) }
      }

    val expected = EVENT_GROUP.copy { this.updateTime = updateTime }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::getEventGroup)
      .isEqualTo(
        internalGetEventGroupRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
        }
      )

    assertThat(result).isEqualTo(expected)
  }

  @Test
  fun `getEventGroup returns event group when edp caller is found`() {
    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(request) }
      }

    val expected = EVENT_GROUP

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::getEventGroup)
      .isEqualTo(
        internalGetEventGroupRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
        }
      )

    assertThat(result).isEqualTo(expected)
  }

  @Test
  fun `getEventGroup returns a deleted key without an ID only for campaigns`() {
    val deleted =
      INTERNAL_DELETED_EVENT_GROUP.copy {
        entityKey = InternalEventGroupKt.entityKey { entityType = "creative" }
        entityPath.clear()
      }
    val campaign = InternalEventGroupKt.entityKey { entityType = "campaign" }
    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) }.thenReturn(deleted, deleted.copy { entityKey = campaign })
    }

    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }
    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      runBlocking {
        assertThat(service.getEventGroup(request).hasEntityKey()).isFalse()
        assertThat(service.getEventGroup(request).entityKey)
          .isEqualTo(EventGroupKt.entityKey { entityType = "campaign" })
      }
    }
  }

  @Test
  fun `getEventGroup with view UNSPECIFIED returns event group`() {
    val request = getEventGroupRequest {
      name = EVENT_GROUP_NAME
      view = EventGroup.View.VIEW_UNSPECIFIED
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::getEventGroup)
      .isEqualTo(
        internalGetEventGroupRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
          view = InternalEventGroup.View.VIEW_UNSPECIFIED
        }
      )

    assertThat(result).isEqualTo(EVENT_GROUP)
    assertThat(result.aggregatedActivitiesList).isEmpty()
  }

  @Test
  fun `getEventGroup with view BASIC returns event group`() {
    val request = getEventGroupRequest {
      name = EVENT_GROUP_NAME
      view = EventGroup.View.BASIC
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::getEventGroup)
      .isEqualTo(
        internalGetEventGroupRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
          view = InternalEventGroup.View.BASIC
        }
      )

    assertThat(result).isEqualTo(EVENT_GROUP)
    assertThat(result.aggregatedActivitiesList).isEmpty()
  }

  @Test
  fun `getEventGroup with view WITH_ACTIVITY_SUMMARY returns event group with activities`() {
    val request = getEventGroupRequest {
      name = EVENT_GROUP_NAME
      view = EventGroup.View.WITH_ACTIVITY_SUMMARY
    }

    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) }.thenReturn(INTERNAL_EVENT_GROUP_WITH_ACTIVITIES)
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::getEventGroup)
      .isEqualTo(
        internalGetEventGroupRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
          view = InternalEventGroup.View.WITH_ACTIVITY_SUMMARY
        }
      )

    assertThat(result).isEqualTo(EVENT_GROUP_WITH_ACTIVITIES)
  }

  @Test
  fun `getEventGroup throws PERMISSION_DENIED when edp caller doesn't match`() {
    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.getEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `getEventGroup throws PERMISSION_DENIED when mc caller doesn't match`() {
    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME_2) {
          runBlocking { service.getEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `getEventGroup throws PERMISSION_DENIED when principal without authorization is found`() {
    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withModelProviderPrincipal(MODEL_PROVIDER_NAME) {
          runBlocking { service.getEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `getEventGroup throws UNAUTHENTICATED when no principal is found`() {
    val request = getEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> { runBlocking { service.getEventGroup(request) } }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `getEventGroup throws INVALID_ARGUMENT when name is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking { service.getEventGroup(getEventGroupRequest {}) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createEventGroup returns created event group`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.createEventGroup(any()) }
      .thenReturn(INTERNAL_EVENT_GROUP_WITH_PATH.copy { this.updateTime = updateTime })
    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP_WITH_PATH.copy { this.updateTime = timestamp { seconds = 999 } }
      requestId = "foo"
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.createEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::createEventGroup)
      .isEqualTo(
        internalCreateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP_WITH_PATH.copy {
              clearCreateTime()
              clearExternalEventGroupId()
              clearState()
            }
          requestId = request.requestId
        }
      )
    assertThat(response).isEqualTo(EVENT_GROUP_WITH_PATH.copy { this.updateTime = updateTime })
  }

  @Test
  fun `createEventGroup with legacy message returns created event group`() {
    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup =
        EVENT_GROUP.copy {
          clearMeasurementConsumerPublicKey()
          // TODO(world-federation-of-advertisers/cross-media-measurement#1301): Remove this test.
          signedMeasurementConsumerPublicKey =
            signedMeasurementConsumerPublicKey.copy { clearMessage() }
        }
      requestId = "foo"
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.createEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::createEventGroup)
      .isEqualTo(
        internalCreateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearExternalEventGroupId()
              clearState()
            }
          requestId = request.requestId
        }
      )
    assertThat(response).isEqualTo(EVENT_GROUP)
  }

  @Test
  fun `createEventGroup returns event group when data_availability_interval start_time set`() {
    val dataAvailabilityInterval = interval { startTime = timestamp { seconds = 300 } }

    runBlocking {
      whenever(internalEventGroupsMock.createEventGroup(any()))
        .thenReturn(
          INTERNAL_EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
        )
    }

    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.createEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::createEventGroup)
      .isEqualTo(
        internalCreateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearExternalEventGroupId()
              clearState()
              this.dataAvailabilityInterval = dataAvailabilityInterval
            }
        }
      )
    assertThat(response)
      .isEqualTo(EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval })
  }

  @Test
  fun `createEventGroup returns event group when data_availability_interval end_time set`() {
    val dataAvailabilityInterval = interval {
      startTime = timestamp { seconds = 300 }
      endTime = timestamp { seconds = 400 }
    }

    runBlocking {
      whenever(internalEventGroupsMock.createEventGroup(any()))
        .thenReturn(
          INTERNAL_EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
        )
    }

    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.createEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::createEventGroup)
      .isEqualTo(
        internalCreateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearExternalEventGroupId()
              clearState()
              this.dataAvailabilityInterval = dataAvailabilityInterval
            }
        }
      )
    assertThat(response)
      .isEqualTo(EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval })
  }

  @Test
  fun `createEventGroup throws UNAUTHENTICATED when no principal is found`() {
    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { runBlocking { service.createEventGroup(request) } }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `createEventGroup throws PERMISSION_DENIED when principal without authorization is found`() {
    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withModelProviderPrincipal(MODEL_PROVIDER_NAME) {
          runBlocking { service.createEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `createEventGroup throws PERMISSION_DENIED when edp caller doesn't match`() {
    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.createEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `createEventGroup throws INVALID_ARGUMENT when parent is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(createEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createEventGroup throws INVALID_ARGUMENT when measurement consumer is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(
              createEventGroupRequest {
                parent = DATA_PROVIDER_NAME
                eventGroup = EVENT_GROUP.copy { clearMeasurementConsumer() }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createEventGroup throws INVALID_ARGUMENT if encrypted_metadata is set without public key`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(
              createEventGroupRequest {
                parent = DATA_PROVIDER_NAME
                eventGroup =
                  EVENT_GROUP.copy {
                    clearMeasurementConsumerPublicKey()
                    clearSignedMeasurementConsumerPublicKey()
                  }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `createEventGroup throws INVALID_ARGUMENT if data_availability_interval has no start_time`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(
              createEventGroupRequest {
                parent = DATA_PROVIDER_NAME
                eventGroup =
                  EVENT_GROUP.copy { dataAvailabilityInterval = Interval.getDefaultInstance() }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("start_time required")
  }

  @Test
  fun `createEventGroup throws INVALID_ARGUMENT if data_availability_interval end_time bad`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(
              createEventGroupRequest {
                parent = DATA_PROVIDER_NAME
                eventGroup =
                  EVENT_GROUP.copy {
                    dataAvailabilityInterval = interval {
                      startTime = timestamp { seconds = 500 }
                      endTime = timestamp { seconds = 300 }
                    }
                  }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("before")
  }

  @Test
  fun `batchCreateEventGroup returns created event groups`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.batchCreateEventGroups(any()) }
      .thenReturn(
        internalBatchCreateEventGroupsResponse {
          eventGroups += INTERNAL_EVENT_GROUP_WITH_PATH.copy { this.updateTime = updateTime }
          eventGroups +=
            INTERNAL_EVENT_GROUP.copy {
              externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
              externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID_2
              this.updateTime = updateTime
            }
        }
      )
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP_WITH_PATH
        requestId = "foo"
      }
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP.copy { measurementConsumer = MEASUREMENT_CONSUMER_NAME_2 }
        requestId = "boo"
      }
    }

    val response: BatchCreateEventGroupsResponse =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.batchCreateEventGroups(request) }
      }

    verifyProtoArgument(
        internalEventGroupsMock,
        EventGroupsCoroutineImplBase::batchCreateEventGroups,
      )
      .isEqualTo(
        internalBatchCreateEventGroupsRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          requests += internalCreateEventGroupRequest {
            eventGroup =
              INTERNAL_EVENT_GROUP_WITH_PATH.copy {
                clearCreateTime()
                clearExternalEventGroupId()
                clearState()
              }
            requestId = request.requestsList[0].requestId
          }
          requests += internalCreateEventGroupRequest {
            eventGroup =
              INTERNAL_EVENT_GROUP.copy {
                externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID_2
                externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
                clearCreateTime()
                clearExternalEventGroupId()
                clearState()
              }
            requestId = request.requestsList[1].requestId
          }
        }
      )
    assertThat(response)
      .isEqualTo(
        batchCreateEventGroupsResponse {
          eventGroups += EVENT_GROUP_WITH_PATH.copy { this.updateTime = updateTime }
          eventGroups +=
            EVENT_GROUP.copy {
              name = EVENT_GROUP_NAME_2
              measurementConsumer = MEASUREMENT_CONSUMER_NAME_2
              this.updateTime = updateTime
            }
        }
      )
  }

  @Test
  fun `batchCreateEventGroup throws INVALID_ARGUMENT when parent is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchCreateEventGroups(
              batchCreateEventGroupsRequest {
                requests += createEventGroupRequest {
                  parent = DATA_PROVIDER_NAME
                  eventGroup = EVENT_GROUP
                }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchCreateEventGroup throws INVALID_ARGUMENT when parent is malformed`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchCreateEventGroups(
              batchCreateEventGroupsRequest {
                parent = "malformed-parent-name"
                requests += createEventGroupRequest {
                  parent = DATA_PROVIDER_NAME
                  eventGroup = EVENT_GROUP
                }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchCreateEventGroup throws UNAUTHENTICATED when no principal is found`() {
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP
        requestId = "foo"
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        runBlocking { service.batchCreateEventGroups(request) }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `batchCreateEventGroup throws PERMISSION_DENIED when principal without authorization is found`() {
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP
        requestId = "foo"
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withModelProviderPrincipal(MODEL_PROVIDER_NAME) {
          runBlocking { service.batchCreateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `batchCreateEventGroup throws PERMISSION_DENIED when edp caller doesn't match`() {
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP
        requestId = "foo"
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.batchCreateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `batchCreateEventGroup throws INVALID_ARGUMENT when parent and child DataProvider doesn't match`() {
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME_2
        eventGroup = EVENT_GROUP
        requestId = "foo"
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.batchCreateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("Parent and child")
  }

  @Test
  fun `batchCreateEventGroup throws INVALID_ARGUMENT when child event group isn't specified`() {
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        requestId = "foo"
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.batchCreateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("event group is unspecified")
  }

  @Test
  fun `batchCreateEventGroup throws INVALID_ARGUMENT when child request id is duplicate in the batch`() {
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP
        requestId = "foo"
      }
      requests += createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = EVENT_GROUP.copy { measurementConsumer = MEASUREMENT_CONSUMER_NAME_2 }
        requestId = "foo"
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.batchCreateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("duplicate")
  }

  @Test
  fun `updateEventGroup returns event group`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.updateEventGroup(any()) }
      .thenReturn(INTERNAL_EVENT_GROUP.copy { this.updateTime = updateTime })
    val request = updateEventGroupRequest {
      eventGroup = EVENT_GROUP.copy { this.updateTime = timestamp { seconds = 999 } }
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.updateEventGroup(request) }
      }

    val expected = EVENT_GROUP.copy { this.updateTime = updateTime }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::updateEventGroup)
      .isEqualTo(
        internalUpdateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearState()
            }
        }
      )

    assertThat(result).isEqualTo(expected)
  }

  @Test
  fun `updateEventGroup ignores client-supplied effective metadata`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenReturn(
          INTERNAL_EVENT_GROUP.copy {
            details = details.copy { clearMetadata() }
            effectiveEntityMetadata = EFFECTIVE_ENTITY_METADATA_STRUCT
          }
        )
    }
    val request = updateEventGroupRequest {
      eventGroup =
        EVENT_GROUP.copy {
          eventGroupMetadata =
            eventGroupMetadata.copy {
              clearAdMetadata()
              effectiveEntityMetadata = struct {
                fields["brand"] = value { stringValue = "Client override" }
              }
            }
        }
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.updateEventGroup(request) }
      }

    val expected =
      request.eventGroup.copy {
        eventGroupMetadata =
          eventGroupMetadata.copy { effectiveEntityMetadata = EFFECTIVE_ENTITY_METADATA_STRUCT }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::updateEventGroup)
      .isEqualTo(
        internalUpdateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearState()
              details = details.copy { clearMetadata() }
            }
        }
      )

    assertThat(result).isEqualTo(expected)
  }

  @Test
  fun `updateEventGroup returns event group when data_availability_interval start_time set`() {
    val dataAvailabilityInterval = interval { startTime = timestamp { seconds = 300 } }

    runBlocking {
      whenever(internalEventGroupsMock.updateEventGroup(any()))
        .thenReturn(
          INTERNAL_EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
        )
    }

    val request = updateEventGroupRequest {
      eventGroup = EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.updateEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::updateEventGroup)
      .isEqualTo(
        internalUpdateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearState()
              this.dataAvailabilityInterval = dataAvailabilityInterval
            }
        }
      )
    assertThat(response)
      .isEqualTo(EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval })
  }

  @Test
  fun `updateEventGroup returns event group when data_availability_interval end_time set`() {
    val dataAvailabilityInterval = interval {
      startTime = timestamp { seconds = 300 }
      endTime = timestamp { seconds = 400 }
    }

    runBlocking {
      whenever(internalEventGroupsMock.updateEventGroup(any()))
        .thenReturn(
          INTERNAL_EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
        )
    }

    val request = updateEventGroupRequest {
      eventGroup = EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval }
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.updateEventGroup(request) }
      }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::updateEventGroup)
      .isEqualTo(
        internalUpdateEventGroupRequest {
          eventGroup =
            INTERNAL_EVENT_GROUP.copy {
              clearCreateTime()
              clearState()
              this.dataAvailabilityInterval = dataAvailabilityInterval
            }
        }
      )
    assertThat(response)
      .isEqualTo(EVENT_GROUP.copy { this.dataAvailabilityInterval = dataAvailabilityInterval })
  }

  @Test
  fun `updateEventGroup throws UNAUTHENTICATED when no principal is found`() {
    val request = updateEventGroupRequest { eventGroup = EVENT_GROUP }

    val exception =
      assertFailsWith<StatusRuntimeException> { runBlocking { service.updateEventGroup(request) } }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `updateEventGroup throws PERMISSION_DENIED when principal without authorization is found`() {
    val request = updateEventGroupRequest { eventGroup = EVENT_GROUP }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withModelProviderPrincipal(MODEL_PROVIDER_NAME) {
          runBlocking { service.updateEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `updateEventGroup throws PERMISSION_DENIED when edp caller doesn't match `() {
    val request = updateEventGroupRequest { eventGroup = EVENT_GROUP }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.updateEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `updateEventGroup throws INVALID_ARGUMENT when name is missing or invalid`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(
              updateEventGroupRequest {
                eventGroup = EVENT_GROUP.toBuilder().apply { clearName() }.build()
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `updateEventGroup throws INVALID_ARGUMENT if encrypted_metadata is set without public key`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(
              updateEventGroupRequest {
                eventGroup =
                  EVENT_GROUP.copy {
                    name = EVENT_GROUP_NAME
                    clearMeasurementConsumerPublicKey()
                    clearSignedMeasurementConsumerPublicKey()
                  }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `updateEventGroup throws INVALID_ARGUMENT if data_availability_interval has no start_time`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(
              updateEventGroupRequest {
                eventGroup =
                  EVENT_GROUP.copy { dataAvailabilityInterval = Interval.getDefaultInstance() }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("start_time required")
  }

  @Test
  fun `updateEventGroup throws INVALID_ARGUMENT if data_availability_interval end_time bad`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(
              updateEventGroupRequest {
                eventGroup =
                  EVENT_GROUP.copy {
                    dataAvailabilityInterval = interval {
                      startTime = timestamp { seconds = 500 }
                      endTime = timestamp { seconds = 300 }
                    }
                  }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("before")
  }

  @Test
  fun `updateEventGroup throws INVALID_ARGUMENT when measurement consumer is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(
              updateEventGroupRequest {
                eventGroup = EVENT_GROUP.copy { clearMeasurementConsumer() }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `deleteEventGroup returns event group when edp caller is found`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.deleteEventGroup(any()) }
      .thenReturn(INTERNAL_DELETED_EVENT_GROUP.copy { this.updateTime = updateTime })
    val request = deleteEventGroupRequest { name = EVENT_GROUP_NAME }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.deleteEventGroup(request) }
      }

    val expected = DELETED_EVENT_GROUP.copy { this.updateTime = updateTime }

    verifyProtoArgument(internalEventGroupsMock, EventGroupsCoroutineImplBase::deleteEventGroup)
      .isEqualTo(
        internalDeleteEventGroupRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
        }
      )
    assertThat(result).isEqualTo(expected)
  }

  @Test
  fun `deleteEventGroup throws UNAUTHENTICATED when no principal is found`() {
    val request = deleteEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> { runBlocking { service.deleteEventGroup(request) } }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `deleteEventGroup throws PERMISSION_DENIED when principal without authorization is found`() {
    val request = deleteEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking { service.deleteEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `deleteEventGroup throws PERMISSION_DENIED when edp caller does not match`() {
    val request = deleteEventGroupRequest { name = EVENT_GROUP_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.deleteEventGroup(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `deleteEventGroup throws INVALID_ARGUMENT when name is missing or invalid`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.deleteEventGroup(deleteEventGroupRequest {}) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `listEventGroups requests EventGroups by DataProvider`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      pageSize = 100
    }

    val response: ListEventGroupsResponse =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response)
      .isEqualTo(
        listEventGroupsResponse {
          eventGroups += EVENT_GROUP
          eventGroups += EVENT_GROUP.copy { name = EVENT_GROUP_NAME_2 }
          eventGroups += EVENT_GROUP.copy { name = EVENT_GROUP_NAME_3 }
        }
      )
    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest)
      .isEqualTo(
        streamEventGroupsRequest {
          filter =
            StreamEventGroupsRequestKt.filter {
              externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
              entityTypeIn += "campaign"
            }
          limit = request.pageSize + 1
          allowStaleReads = true
        }
      )
  }

  @Test
  fun `listEventGroups returns effective metadata when client metadata is absent`() {
    internalEventGroupsMock.stub {
      onBlocking { streamEventGroups(any()) }
        .thenReturn(
          flowOf(
            INTERNAL_EVENT_GROUP.copy {
              details = details.copy { clearMetadata() }
              clearEntityMetadata()
              effectiveEntityMetadata = EFFECTIVE_ENTITY_METADATA_STRUCT
            }
          )
        )
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking {
          service.listEventGroups(listEventGroupsRequest { parent = DATA_PROVIDER_NAME })
        }
      }

    val metadata = response.eventGroupsList.single().eventGroupMetadata
    assertThat(metadata.hasEntityMetadata()).isFalse()
    assertThat(metadata.effectiveEntityMetadata).isEqualTo(EFFECTIVE_ENTITY_METADATA_STRUCT)
  }

  @Test
  fun `listEventGroups requests EventGroups by MeasurementConsumer`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = 100
      filter = filter {
        dataAvailabilityStartTimeOnOrBefore = EVENT_GROUP.dataAvailabilityInterval.startTime
        dataAvailabilityEndTimeOnOrAfter = EVENT_GROUP.dataAvailabilityInterval.endTime
      }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
          descending = true
        }
    }

    val response: ListEventGroupsResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response)
      .isEqualTo(
        listEventGroupsResponse {
          eventGroups += EVENT_GROUP
          eventGroups += EVENT_GROUP.copy { name = EVENT_GROUP_NAME_2 }
          eventGroups += EVENT_GROUP.copy { name = EVENT_GROUP_NAME_3 }
        }
      )
    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest)
      .isEqualTo(
        streamEventGroupsRequest {
          filter =
            StreamEventGroupsRequestKt.filter {
              externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
              dataAvailabilityStartTimeOnOrBefore =
                request.filter.dataAvailabilityStartTimeOnOrBefore
              dataAvailabilityEndTimeOnOrAfter = request.filter.dataAvailabilityEndTimeOnOrAfter
              entityTypeIn += "campaign"
            }
          orderBy =
            StreamEventGroupsRequestKt.orderBy {
              field = StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
              descending = true
            }
          limit = request.pageSize + 1
          allowStaleReads = true
        }
      )
  }

  @Test
  fun `listEventGroups with view BASIC requests internal BASIC view`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      view = EventGroup.View.BASIC
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response.eventGroupsList).contains(EVENT_GROUP)
    assertThat(response.eventGroupsList[0].aggregatedActivitiesList).isEmpty()

    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest.view).isEqualTo(InternalEventGroup.View.BASIC)
  }

  @Test
  fun `listEventGroups with view UNSPECIFIED requests internal UNSPECIFIED view`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      view = EventGroup.View.VIEW_UNSPECIFIED
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response.eventGroupsList).contains(EVENT_GROUP)
    assertThat(response.eventGroupsList[0].aggregatedActivitiesList).isEmpty()

    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest.view).isEqualTo(InternalEventGroup.View.VIEW_UNSPECIFIED)
  }

  @Test
  fun `listEventGroups with view WITH_ACTIVITY_SUMMARY requests internal WITH_ACTIVITY_SUMMARY view`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      view = EventGroup.View.WITH_ACTIVITY_SUMMARY
    }

    internalEventGroupsMock.stub {
      onBlocking { streamEventGroups(any()) }
        .thenReturn(flowOf(INTERNAL_EVENT_GROUP_WITH_ACTIVITIES))
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP_WITH_ACTIVITIES)

    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest.view).isEqualTo(InternalEventGroup.View.WITH_ACTIVITY_SUMMARY)
  }

  @Test
  fun `listEventGroups with activity_contains filter returns EventGroups filtered by activity interval`() {
    val activityInterval = dateInterval {
      startDate = DATE_1
      endDate = DATE_2
    }
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      filter = filter { activityContains = activityInterval }
    }

    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      runBlocking { service.listEventGroups(request) }
    }

    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest.filter.activityContains)
      .isEqualTo(
        internalDateInterval {
          startDate = DATE_1
          endDate = DATE_2
        }
      )
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when activity_contains start date is after end date`() {
    val activityInterval = dateInterval {
      startDate = DATE_2
      endDate = DATE_1
    }
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      filter = filter { activityContains = activityInterval }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.listEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("start_date must be before or equal to")
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when activity_contains date is invalid`() {
    val activityInterval = dateInterval {
      startDate = date {
        year = 2023
        month = 13
        day = 1
      }
      endDate = DATE_2
    }
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      filter = filter { activityContains = activityInterval }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.listEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("dates are invalid")
  }

  @Test
  fun `listEventGroups response includes next page token when there are more items`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      filter = filter {
        dataProviderIn += DATA_PROVIDER_NAME
        mediaTypesIntersect += MediaType.VIDEO
        dataAvailabilityStartTimeOnOrAfter = EVENT_GROUP.dataAvailabilityInterval.startTime
        dataAvailabilityEndTimeOnOrBefore = EVENT_GROUP.dataAvailabilityInterval.endTime
        metadataSearchQuery = "log"
      }
      pageSize = 2
    }

    val response: ListEventGroupsResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response)
      .ignoringFields(ListEventGroupsResponse.NEXT_PAGE_TOKEN_FIELD_NUMBER)
      .isEqualTo(
        listEventGroupsResponse {
          eventGroups += EVENT_GROUP
          eventGroups += EVENT_GROUP.copy { name = EVENT_GROUP_NAME_2 }
        }
      )
    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest)
      .isEqualTo(
        streamEventGroupsRequest {
          filter =
            StreamEventGroupsRequestKt.filter {
              externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
              externalDataProviderIdIn += DATA_PROVIDER_EXTERNAL_ID
              mediaTypesIntersect += InternalMediaType.VIDEO
              dataAvailabilityStartTimeOnOrAfter = request.filter.dataAvailabilityStartTimeOnOrAfter
              dataAvailabilityEndTimeOnOrBefore = request.filter.dataAvailabilityEndTimeOnOrBefore
              metadataSearchQuery = request.filter.metadataSearchQuery
              entityTypeIn += "campaign"
            }
          limit = request.pageSize + 1
          allowStaleReads = true
        }
      )
    val nextPageToken = ListEventGroupsPageToken.parseFrom(response.nextPageToken.base64UrlDecode())
    assertThat(nextPageToken)
      .isEqualTo(
        listEventGroupsPageToken {
          orderBy = ListEventGroupsRequest.OrderBy.getDefaultInstance()
          externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
          externalDataProviderIdIn += DATA_PROVIDER_EXTERNAL_ID
          mediaTypesIntersect += MediaType.VIDEO
          dataAvailabilityStartTimeOnOrAfter = request.filter.dataAvailabilityStartTimeOnOrAfter
          dataAvailabilityEndTimeOnOrBefore = request.filter.dataAvailabilityEndTimeOnOrBefore
          metadataSearchQuery = request.filter.metadataSearchQuery
          lastEventGroup = previousPageEnd {
            externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
            externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
            dataAvailabilityStartTime = EVENT_GROUP.dataAvailabilityInterval.startTime
          }
        }
      )
  }

  @Test
  fun `listEventGroups with page token gets the next page`() {
    val pageToken = listEventGroupsPageToken {
      externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
      externalMeasurementConsumerIdIn += MEASUREMENT_CONSUMER_EXTERNAL_ID
      mediaTypesIntersect += MediaType.VIDEO
      lastEventGroup = previousPageEnd {
        externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
        externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
        dataAvailabilityStartTime = EVENT_GROUP.dataAvailabilityInterval.startTime
      }
    }
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      pageSize = 2
      filter = filter {
        measurementConsumerIn += MEASUREMENT_CONSUMER_NAME
        mediaTypesIntersect += MediaType.VIDEO
      }
      this.pageToken = pageToken.toByteArray().base64UrlEncode()
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    val nextPageToken =
      pageToken.copy {
        orderBy = ListEventGroupsRequest.OrderBy.getDefaultInstance()
        lastEventGroup = previousPageEnd {
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          dataAvailabilityStartTime = EVENT_GROUP.dataAvailabilityInterval.startTime
        }
      }
    val expected = listEventGroupsResponse {
      eventGroups += EVENT_GROUP
      eventGroups += EVENT_GROUP.copy { name = EVENT_GROUP_NAME_2 }
      this.nextPageToken = nextPageToken.toByteArray().base64UrlEncode()
    }

    val streamEventGroupsRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }

    assertThat(streamEventGroupsRequest)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        streamEventGroupsRequest {
          limit = request.pageSize + 1
          filter =
            StreamEventGroupsRequestKt.filter {
              externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
              externalMeasurementConsumerIdIn += MEASUREMENT_CONSUMER_EXTERNAL_ID
              mediaTypesIntersect += InternalMediaType.VIDEO
              entityTypeIn += "campaign"
              after =
                StreamEventGroupsRequestKt.FilterKt.after {
                  eventGroupKey = eventGroupKey {
                    externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
                    externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
                  }
                  dataAvailabilityStartTime = EVENT_GROUP.dataAvailabilityInterval.startTime
                }
              // TODO(@SanjayVas): Stop writing the deprecated field once the replacement has been
              // available for at least one release.
              eventGroupKeyAfter = after.eventGroupKey
            }
          allowStaleReads = true
        }
      )

    assertThat(result).ignoringRepeatedFieldOrder().isEqualTo(expected)
  }

  @Test
  fun `listEventGroups preserves hierarchy filters across pages`() {
    val pathEntry =
      EventGroupKt.entityKey {
        entityType = "brand"
        entityId = "brand-1"
      }
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      pageSize = 2
      showDeleted = true
      filter = filter {
        entityTypeIn += "creative"
        parentEventGroupIn += EVENT_GROUP_NAME
        entityPathStartsWith += pathEntry
      }
    }

    val firstPage =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }
    val token = ListEventGroupsPageToken.parseFrom(firstPage.nextPageToken.base64UrlDecode())
    assertThat(token.parentEventGroupInList).containsExactly(EVENT_GROUP_NAME)
    assertThat(token.entityPathStartsWithList).containsExactly(pathEntry)
    assertThat(token.showDeleted).isTrue()

    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      runBlocking { service.listEventGroups(request.copy { pageToken = firstPage.nextPageToken }) }
    }
    val streamRequests = argumentCaptor<StreamEventGroupsRequest>()
    verify(internalEventGroupsMock, times(2)).streamEventGroups(streamRequests.capture())
    val firstFilter = streamRequests.firstValue.filter
    val secondFilter = streamRequests.secondValue.filter
    val expectedParent = eventGroupKey {
      externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
      externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
    }
    val expectedPathEntry =
      InternalEventGroupKt.entityKey {
        entityType = "brand"
        entityId = "brand-1"
      }
    assertThat(firstFilter.parentEventGroupInList).containsExactly(expectedParent)
    assertThat(firstFilter.entityPathStartsWithList).containsExactly(expectedPathEntry)
    assertThat(firstFilter.entityTypeInList).containsExactly("creative")
    assertThat(secondFilter.parentEventGroupInList).containsExactly(expectedParent)
    assertThat(secondFilter.entityPathStartsWithList).containsExactly(expectedPathEntry)
    assertThat(secondFilter.after.eventGroupKey.externalEventGroupId)
      .isEqualTo(EVENT_GROUP_EXTERNAL_ID_2)
  }

  @Test
  fun `listEventGroups rejects changed hierarchy filters on the next page`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      pageSize = 2
      filter = filter {
        parentEventGroupIn += EVENT_GROUP_NAME
        entityPathStartsWith +=
          EventGroupKt.entityKey {
            entityType = "brand"
            entityId = "brand-1"
          }
      }
    }
    val firstPage =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }
    val changedFilters =
      listOf(
        request.filter.copy { parentEventGroupIn.clear() },
        request.filter.copy { entityPathStartsWith.clear() },
      )
    for (changedFilter in changedFilters) {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withDataProviderPrincipal(DATA_PROVIDER_NAME) {
            runBlocking {
              service.listEventGroups(
                request.copy {
                  filter = changedFilter
                  pageToken = firstPage.nextPageToken
                }
              )
            }
          }
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("subsequent page")
    }
    verify(internalEventGroupsMock).streamEventGroups(any())
  }

  @Test
  fun `listEventGroups sends all distinct measurement consumer parent keys in the list request`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      filter = filter {
        parentEventGroupIn +=
          listOf(
            MEASUREMENT_CONSUMER_EVENT_GROUP_NAME,
            MEASUREMENT_CONSUMER_EVENT_GROUP_NAME_2,
            MEASUREMENT_CONSUMER_EVENT_GROUP_NAME,
          )
      }
    }
    withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
      runBlocking { service.listEventGroups(request) }
    }

    runBlocking { verify(internalEventGroupsMock, never()).getEventGroup(any()) }
    val streamRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(streamRequest.filter.parentEventGroupInList)
      .containsExactly(
        eventGroupKey {
          externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID
        },
        eventGroupKey {
          externalMeasurementConsumerId = MEASUREMENT_CONSUMER_EXTERNAL_ID
          externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
        },
      )
    assertThat(streamRequest.filter.entityTypeInList).containsExactly("campaign")
  }

  @Test
  fun `listEventGroups returns no matches for hierarchy parent names outside the caller scope`() {
    val providerRequest = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      filter = filter { parentEventGroupIn += EVENT_GROUP_NAME_4 }
    }
    val consumerRequest = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME_2
      filter = filter { parentEventGroupIn += MEASUREMENT_CONSUMER_EVENT_GROUP_NAME }
    }

    val providerResponse =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(providerRequest) }
      }
    val consumerResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME_2) {
        runBlocking { service.listEventGroups(consumerRequest) }
      }

    assertThat(providerResponse.eventGroupsList).isEmpty()
    assertThat(consumerResponse.eventGroupsList).isEmpty()
    verify(internalEventGroupsMock, never()).streamEventGroups(any())
  }

  @Test
  fun `listEventGroups rejects invalid hierarchy filter values`() {
    val invalidFilters =
      listOf(
        filter { parentEventGroupIn += DATA_PROVIDER_NAME },
        filter { parentEventGroupIn += "$DATA_PROVIDER_NAME/eventGroups/123" },
        filter { parentEventGroupIn += "$DATA_PROVIDER_NAME/eventGroups/AAAAAAAAAAA" },
        filter {
          entityPathStartsWith +=
            EventGroupKt.entityKey {
              entityType = "brand"
              entityId = "brand/1"
            }
        },
      )
    for (invalidFilter in invalidFilters) {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withDataProviderPrincipal(DATA_PROVIDER_NAME) {
            runBlocking {
              service.listEventGroups(
                listEventGroupsRequest {
                  parent = DATA_PROVIDER_NAME
                  filter = invalidFilter
                }
              )
            }
          }
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo?.reason).isEqualTo("INVALID_FIELD_VALUE")
      val field =
        if (invalidFilter.parentEventGroupInCount > 0) "parent_event_group_in"
        else "entity_path_starts_with"
      assertThat(exception.errorInfo?.metadataMap).containsEntry("fieldName", "filter.$field")
    }
    verify(internalEventGroupsMock, never()).streamEventGroups(any())
  }

  @Test
  fun `listEventGroups returns 2000 resources when page size exceeds maximum`() {
    val internalEventGroups =
      (1L..2_001L).map { id -> INTERNAL_EVENT_GROUP.copy { externalEventGroupId = id } }
    whenever(internalEventGroupsMock.streamEventGroups(any()))
      .thenReturn(flowOf(*internalEventGroups.toTypedArray()))
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      pageSize = 4_000
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    assertThat(response.eventGroupsCount).isEqualTo(2_000)
    val nextPageToken = ListEventGroupsPageToken.parseFrom(response.nextPageToken.base64UrlDecode())
    assertThat(nextPageToken.lastEventGroup.externalEventGroupId).isEqualTo(2_000L)
    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(internalRequest.limit).isEqualTo(2_001)
  }

  @Test
  fun `listEventGroups uses default page size when unspecified`() {
    val request = listEventGroupsRequest { parent = DATA_PROVIDER_NAME }

    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      runBlocking { service.listEventGroups(request) }
    }

    val streamEventGroupsRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    assertThat(streamEventGroupsRequest)
      .comparingExpectedFieldsOnly()
      .isEqualTo(streamEventGroupsRequest { limit = 11 })
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when subsequent request params mismatch page token`() {
    val initialRequest = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      filter = filter { dataProviderIn += DATA_PROVIDER_NAME }
      pageSize = 2
    }
    val initialResponse: ListEventGroupsResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(initialRequest) }
      }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking {
            service.listEventGroups(
              initialRequest.copy {
                showDeleted = true
                pageToken = initialResponse.nextPageToken
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("page")
  }

  @Test
  fun `listEventGroups throws UNAUTHENTICATED when no principal is found`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      filter = filter { measurementConsumerIn += MEASUREMENT_CONSUMER_NAME }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { runBlocking { service.listEventGroups(request) } }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `listEventGroups throws PERMISSION_DENIED when DataProvider principal mismatches`() {
    val request = listEventGroupsRequest { parent = DATA_PROVIDER_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.listEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `listEventGroups throws PERMISSION_DENIED when MeasurementConsumer principal mismatches`() {
    val request = listEventGroupsRequest { parent = MEASUREMENT_CONSUMER_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME_2) {
          runBlocking { service.listEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `listEventGroups throws PERMISSION_DENIED parent type mismatches`() {
    val request = listEventGroupsRequest { parent = DATA_PROVIDER_NAME }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking { service.listEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `listRequisitions throws INVALID_ARGUMENT when parent is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking { service.listEventGroups(ListEventGroupsRequest.getDefaultInstance()) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when measurement consumer in filter is invalid`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.listEventGroups(
              listEventGroupsRequest {
                parent = DATA_PROVIDER_NAME
                filter = filter { measurementConsumerIn += "asdf" }
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when page size is less than 0`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking {
            service.listEventGroups(
              listEventGroupsRequest {
                parent = DATA_PROVIDER_NAME
                pageSize = -1
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `getEventGroup throws NOT_FOUND with event group name when event group not found`() {
    val internalApiException =
      EventGroupNotFoundException(
          ExternalId(DATA_PROVIDER_EXTERNAL_ID),
          ExternalId(EVENT_GROUP_EXTERNAL_ID),
        )
        .asStatusRuntimeException(Status.Code.NOT_FOUND)
    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) } doThrow internalApiException
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP_NAME }) }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.cause).hasMessageThat().isEqualTo(internalApiException.message)
    assertThat(exception.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = "halo.wfanet.org"
          reason = "EVENT_GROUP_NOT_FOUND"
          metadata["eventGroup"] = EVENT_GROUP_NAME
        }
      )
  }

  @Test
  fun `getEventGroup throws NOT_FOUND with event group name when event group not found by measurement consumer`() {
    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) }
        .thenThrow(
          EventGroupNotFoundByMeasurementConsumerException(
              ExternalId(MEASUREMENT_CONSUMER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking {
            service.getEventGroup(
              getEventGroupRequest { name = MEASUREMENT_CONSUMER_EVENT_GROUP_NAME }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("eventGroup", MEASUREMENT_CONSUMER_EVENT_GROUP_NAME)
  }

  @Test
  fun `createEventGroup throws FAILED_PRECONDITION with measurement consumer name when measurement consumer not found`() {
    internalEventGroupsMock.stub {
      onBlocking { createEventGroup(any()) }
        .thenThrow(
          MeasurementConsumerNotFoundException(ExternalId(MEASUREMENT_CONSUMER_EXTERNAL_ID))
            .asStatusRuntimeException(
              Status.Code.FAILED_PRECONDITION,
              "MeasurementConsumer not found.",
            )
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(
              createEventGroupRequest {
                parent = DATA_PROVIDER_NAME
                eventGroup = EVENT_GROUP
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("measurementConsumer", MEASUREMENT_CONSUMER_NAME)
  }

  @Test
  fun `createEventGroup throws FAILED_PRECONDITION with data provider name when data provider not found`() {
    internalEventGroupsMock.stub {
      onBlocking { createEventGroup(any()) }
        .thenThrow(
          DataProviderNotFoundException(ExternalId(DATA_PROVIDER_EXTERNAL_ID))
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION, "DataProvider not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.createEventGroup(
              createEventGroupRequest {
                parent = DATA_PROVIDER_NAME
                eventGroup = EVENT_GROUP
              }
            )
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.metadataMap).containsEntry("dataProvider", DATA_PROVIDER_NAME)
  }

  @Test
  fun `create and update RPCs report ALREADY_EXISTS for a duplicate entity key`() {
    val conflict = Status.ALREADY_EXISTS.withDescription("EventGroup already exists.")
    internalEventGroupsMock.stub {
      onBlocking { createEventGroup(any()) }.thenThrow(conflict.asRuntimeException())
      onBlocking { batchCreateEventGroups(any()) }.thenThrow(conflict.asRuntimeException())
      onBlocking { updateEventGroup(any()) }.thenThrow(conflict.asRuntimeException())
      onBlocking { batchUpdateEventGroup(any()) }.thenThrow(conflict.asRuntimeException())
    }
    val request = createEventGroupRequest {
      parent = DATA_PROVIDER_NAME
      eventGroup = EVENT_GROUP
    }
    val batchRequest = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += request
    }
    val updateRequest = updateEventGroupRequest { eventGroup = EVENT_GROUP }
    val batchUpdateRequest = batchUpdateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += updateRequest
    }

    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      val singleError =
        assertFailsWith<StatusRuntimeException> {
          runBlocking { service.createEventGroup(request) }
        }
      val batchError =
        assertFailsWith<StatusRuntimeException> {
          runBlocking { service.batchCreateEventGroups(batchRequest) }
        }
      val updateError =
        assertFailsWith<StatusRuntimeException> {
          runBlocking { service.updateEventGroup(updateRequest) }
        }
      val batchUpdateError =
        assertFailsWith<StatusRuntimeException> {
          runBlocking { service.batchUpdateEventGroups(batchUpdateRequest) }
        }
      for (error in listOf(singleError, batchError, updateError, batchUpdateError)) {
        assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
        assertThat(error.status.description).isEqualTo(conflict.description)
      }
    }
  }

  @Test
  fun `createEventGroup rejects malformed entity keys and paths before calling the internal API`() {
    val malformed =
      listOf(
        EVENT_GROUP.copy { entityKey = entityKey.copy { entityType = "ad/type" } } to
          "entity_key.entity_type",
        EVENT_GROUP.copy { entityKey = entityKey.copy { clearEntityId() } } to
          "entity_key.entity_id",
        EVENT_GROUP.copy {
          clearMeasurementConsumer()
          entityKey = entityKey.copy { entityId = "bad/id" }
        } to "entity_key.entity_id",
        EVENT_GROUP.copy {
          entityKey = entityKey.copy { entityId = "a".repeat(8192) }
          entityPath += entityKey
        } to "entity_path",
        EVENT_GROUP.copy { entityPath += entityKey.copy { entityId = "other" } } to "entity_path",
        EVENT_GROUP.copy {
          entityPath += entityKey.copy { entityId = "bad/id" }
          entityPath += entityKey
        } to "entity_path",
      )

    for ((invalidGroup, field) in malformed) {
      val request = createEventGroupRequest {
        parent = DATA_PROVIDER_NAME
        eventGroup = invalidGroup
      }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          withDataProviderPrincipal(DATA_PROVIDER_NAME) {
            runBlocking { service.createEventGroup(request) }
          }
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo?.reason).isEqualTo("INVALID_FIELD_VALUE")
      assertThat(exception.errorInfo?.metadataMap).containsEntry("fieldName", "event_group.$field")
    }
    runBlocking { verify(internalEventGroupsMock, never()).createEventGroup(any()) }
  }

  @Test
  fun `batch writes identify the index of an invalid entity path before calling the internal API`() {
    val invalid = EVENT_GROUP.copy { entityPath += entityKey.copy { entityId = "wrong" } }
    val createRequest = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest { eventGroup = EVENT_GROUP }
      requests += createEventGroupRequest { eventGroup = invalid }
    }
    val updateRequest = batchUpdateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
      requests += updateEventGroupRequest { eventGroup = invalid }
    }

    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      val createError =
        assertFailsWith<StatusRuntimeException> {
          runBlocking { service.batchCreateEventGroups(createRequest) }
        }
      val updateError =
        assertFailsWith<StatusRuntimeException> {
          runBlocking { service.batchUpdateEventGroups(updateRequest) }
        }
      for (error in listOf(createError, updateError)) {
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertThat(error.errorInfo?.metadataMap)
          .containsEntry("fieldName", "requests[1].event_group.entity_path")
      }
    }
    runBlocking {
      verify(internalEventGroupsMock, never()).batchCreateEventGroups(any())
      verify(internalEventGroupsMock, never()).batchUpdateEventGroup(any())
    }
  }

  @Test
  fun `updateEventGroup does not expose invalid fields from an internal request`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenThrow(
          InternalInvalidFieldValueException("event_group.entity_metadata")
            .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
        )
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(updateEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.INTERNAL)
    assertThat(exception.errorInfo).isNull()
  }

  @Test
  fun `updateEventGroup reports a conflict with stored metadata without leaking internal fields`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenThrow(
          EventGroupFieldConflictException("event_group.entity_metadata")
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(updateEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_INVALID_ARGS")
    assertThat(exception.errorInfo?.metadataMap).doesNotContainKey("fieldName")
    assertThat(exception.status.description).doesNotContain("entity_metadata")
  }

  @Test
  fun `batchCreateEventGroups reports the missing parent path`() {
    val path = "campaign/campaign-abc-123/"
    internalEventGroupsMock.stub {
      onBlocking { batchCreateEventGroups(any()) }
        .thenThrow(
          EventGroupNotFoundByEntityPathException(path)
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        )
    }
    val request = batchCreateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += createEventGroupRequest { eventGroup = EVENT_GROUP_WITH_PATH }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking { service.batchCreateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_NOT_FOUND")
    assertThat(exception.errorInfo?.metadataMap).containsEntry("entityPath", path)
  }

  @Test
  fun `updateEventGroup identifies a pending hierarchy level`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenThrow(
          EventGroupHierarchyLevelStateIllegalException("creative")
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        )
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(updateEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_HIERARCHY_LEVEL_STATE_INVALID")
    assertThat(exception.errorInfo?.metadataMap).containsEntry("entityType", "creative")
  }

  @Test
  fun `deleteEventGroup identifies the parent with active children`() {
    internalEventGroupsMock.stub {
      onBlocking { deleteEventGroup(any()) }
        .thenThrow(
          EventGroupHasActiveChildrenException(
              ExternalId(DATA_PROVIDER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        )
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.deleteEventGroup(deleteEventGroupRequest { name = EVENT_GROUP_NAME })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_HAS_ACTIVE_CHILDREN")
    assertThat(exception.errorInfo?.metadataMap).containsEntry("eventGroup", EVENT_GROUP_NAME)
  }

  @Test
  fun `updateEventGroup throws FAILED_PRECONDITION with original and provided measurement consumer ids when event group argument invalid`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenThrow(
          EventGroupInvalidArgsException(
              ExternalId(MEASUREMENT_CONSUMER_EXTERNAL_ID),
              ExternalId(MEASUREMENT_CONSUMER_EXTERNAL_ID_2),
            )
            .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION, "EventGroup invalid args.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(updateEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("originalMeasurementConsumer", MEASUREMENT_CONSUMER_NAME)
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("providedMeasurementConsumer", MEASUREMENT_CONSUMER_NAME_2)
  }

  @Test
  fun `updateEventGroup throws NOT_FOUND with event group name when event group not found`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenThrow(
          EventGroupNotFoundException(
              ExternalId(DATA_PROVIDER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(updateEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap).containsEntry("eventGroup", EVENT_GROUP_NAME)
  }

  @Test
  fun `updateEventGroup throws NOT_FOUND with event group name when event group stated is DELETED`() {
    internalEventGroupsMock.stub {
      onBlocking { updateEventGroup(any()) }
        .thenThrow(
          EventGroupStateIllegalException(
              ExternalId(DATA_PROVIDER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
              InternalEventGroup.State.DELETED,
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.updateEventGroup(updateEventGroupRequest { eventGroup = EVENT_GROUP })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap).containsEntry("eventGroup", EVENT_GROUP_NAME)
  }

  @Test
  fun `deleteEventGroup throws NOT_FOUND with event group name when event group not found`() {
    internalEventGroupsMock.stub {
      onBlocking { deleteEventGroup(any()) }
        .thenThrow(
          EventGroupNotFoundException(
              ExternalId(DATA_PROVIDER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.deleteEventGroup(deleteEventGroupRequest { name = EVENT_GROUP_NAME })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap).containsEntry("eventGroup", EVENT_GROUP_NAME)
  }

  @Test
  fun `deleteEventGroup throws NOT_FOUND with event group name when event group not found by measurement consumer`() {
    internalEventGroupsMock.stub {
      onBlocking { deleteEventGroup(any()) }
        .thenThrow(
          EventGroupNotFoundByMeasurementConsumerException(
              ExternalId(MEASUREMENT_CONSUMER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.deleteEventGroup(deleteEventGroupRequest { name = EVENT_GROUP_NAME })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("eventGroup", MEASUREMENT_CONSUMER_EVENT_GROUP_NAME)
  }

  @Test
  fun `deleteEventGroup throws NOT_FOUND with event group name when event group stated is DELETED`() {
    internalEventGroupsMock.stub {
      onBlocking { deleteEventGroup(any()) }
        .thenThrow(
          EventGroupStateIllegalException(
              ExternalId(DATA_PROVIDER_EXTERNAL_ID),
              ExternalId(EVENT_GROUP_EXTERNAL_ID),
              InternalEventGroup.State.DELETED,
            )
            .asStatusRuntimeException(Status.Code.NOT_FOUND, "EventGroup not found.")
        )
    }
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.deleteEventGroup(deleteEventGroupRequest { name = EVENT_GROUP_NAME })
          }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap).containsEntry("eventGroup", EVENT_GROUP_NAME)
  }

  @Test
  fun `batchUpdateEventGroup returns event groups`() {
    val updateTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    wheneverBlocking { internalEventGroupsMock.batchUpdateEventGroup(any()) }
      .thenReturn(
        internalBatchUpdateEventGroupsResponse {
          eventGroups += INTERNAL_EVENT_GROUP.copy { this.updateTime = updateTime }
          eventGroups +=
            INTERNAL_EVENT_GROUP.copy {
              externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
              this.updateTime = updateTime
            }
        }
      )
    val request = batchUpdateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
      requests += updateEventGroupRequest {
        eventGroup = EVENT_GROUP.copy { name = EVENT_GROUP_NAME_2 }
      }
    }

    val result =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.batchUpdateEventGroups(request) }
      }

    verifyProtoArgument(
        internalEventGroupsMock,
        EventGroupsCoroutineImplBase::batchUpdateEventGroup,
      )
      .isEqualTo(
        internalBatchUpdateEventGroupsRequest {
          externalDataProviderId = DATA_PROVIDER_EXTERNAL_ID
          requests += internalUpdateEventGroupRequest {
            eventGroup =
              INTERNAL_EVENT_GROUP.copy {
                clearCreateTime()
                clearState()
              }
          }
          requests += internalUpdateEventGroupRequest {
            eventGroup =
              INTERNAL_EVENT_GROUP.copy {
                externalEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
                clearCreateTime()
                clearState()
              }
          }
        }
      )

    assertThat(result)
      .isEqualTo(
        batchUpdateEventGroupsResponse {
          eventGroups += EVENT_GROUP.copy { this.updateTime = updateTime }
          eventGroups +=
            EVENT_GROUP.copy {
              name = EVENT_GROUP_NAME_2
              this.updateTime = updateTime
            }
        }
      )
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for missing parent`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchUpdateEventGroups(
              batchUpdateEventGroupsRequest {
                requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for invalid parent`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchUpdateEventGroups(
              batchUpdateEventGroupsRequest {
                parent = "invalid-parent"
                requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for missing event group in child requests`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchUpdateEventGroups(
              batchUpdateEventGroupsRequest {
                parent = DATA_PROVIDER_NAME
                requests += UpdateEventGroupRequest.getDefaultInstance()
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for missing event group name in child requests`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchUpdateEventGroups(
              batchUpdateEventGroupsRequest {
                parent = DATA_PROVIDER_NAME
                requests += updateEventGroupRequest {
                  eventGroup = EVENT_GROUP.copy { clearName() }
                }
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for invalid event group name in child requests`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchUpdateEventGroups(
              batchUpdateEventGroupsRequest {
                parent = DATA_PROVIDER_NAME
                requests += updateEventGroupRequest {
                  eventGroup = EVENT_GROUP.copy { name = "invalid-name" }
                }
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for different parent and child DataProvider`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME) {
          runBlocking {
            service.batchUpdateEventGroups(
              batchUpdateEventGroupsRequest {
                parent = DATA_PROVIDER_NAME
                requests += updateEventGroupRequest {
                  eventGroup = EVENT_GROUP.copy { name = EVENT_GROUP_NAME_4 }
                }
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `batchUpdateEventGroup throws UNAUTHENTICATED when no principal is found`() {
    val request = batchUpdateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        runBlocking { service.batchUpdateEventGroups(request) }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
  }

  @Test
  fun `batchUpdateEventGroup throws PERMISSION_DENIED when principal without authorization is found`() {
    val request = batchUpdateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withModelProviderPrincipal(MODEL_PROVIDER_NAME) {
          runBlocking { service.batchUpdateEventGroups(request) }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `batchUpdateEventGroup throws PERMISSION_DENIED when edp caller doesn't match `() {
    val request = batchUpdateEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      requests += updateEventGroupRequest { eventGroup = EVENT_GROUP }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withDataProviderPrincipal(DATA_PROVIDER_NAME_2) {
          runBlocking { service.batchUpdateEventGroups(request) }
        }
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
  }

  @Test
  fun `listEventGroups forwards entity_type_in filter to internal request`() {
    val request = listEventGroupsRequest {
      parent = DATA_PROVIDER_NAME
      pageSize = 100
      filter = filter {
        entityTypeIn += "creative"
        entityTypeIn += "ad_group"
      }
    }

    withDataProviderPrincipal(DATA_PROVIDER_NAME) {
      runBlocking { service.listEventGroups(request) }
    }

    val internalRequest: StreamEventGroupsRequest = captureFirst {
      verify(internalEventGroupsMock).streamEventGroups(capture())
    }
    // Caller-supplied entity_type_in flows through unchanged; no "campaign" substitution.
    assertThat(internalRequest.filter.entityTypeInList)
      .containsExactly("creative", "ad_group")
      .inOrder()
  }

  @Test
  fun `listEventGroups stores caller's entity_type_in on the page token`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = 2
      filter = filter { entityTypeIn += "creative" }
    }

    val response: ListEventGroupsResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    val nextPageToken = ListEventGroupsPageToken.parseFrom(response.nextPageToken.base64UrlDecode())
    assertThat(nextPageToken.entityTypeInList).containsExactly("creative")
  }

  @Test
  fun `listEventGroups stores empty entity_type_in on page token when caller omits filter`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = 2
    }

    val response: ListEventGroupsResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(request) }
      }

    val nextPageToken = ListEventGroupsPageToken.parseFrom(response.nextPageToken.base64UrlDecode())
    // Page token reflects caller intent (empty), not the post-substitution ["campaign"].
    // Without this, a caller who never set the filter would mismatch the token on page 2.
    assertThat(nextPageToken.entityTypeInList).isEmpty()
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when entity_type_in mismatches page token`() {
    val initialRequest = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      filter = filter { entityTypeIn += "creative" }
      pageSize = 2
    }
    val initialResponse: ListEventGroupsResponse =
      withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
        runBlocking { service.listEventGroups(initialRequest) }
      }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withMeasurementConsumerPrincipal(MEASUREMENT_CONSUMER_NAME) {
          runBlocking {
            service.listEventGroups(
              initialRequest.copy {
                filter = filter.copy { entityTypeIn.clear() }
                pageToken = initialResponse.nextPageToken
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("page")
  }

  @Test
  fun `getEventGroup returns a parent resource name and child presence`() {
    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) }
        .thenReturn(
          INTERNAL_EVENT_GROUP_WITH_PATH.copy {
            externalParentEventGroupId = EVENT_GROUP_EXTERNAL_ID_2
            hasChildren = true
          }
        )
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP_NAME }) }
      }

    assertThat(response)
      .isEqualTo(
        EVENT_GROUP_WITH_PATH.copy {
          parentEventGroup = EVENT_GROUP_NAME_2
          hasChildren = true
        }
      )
  }

  @Test
  fun `getEventGroup returns raw and effective metadata when details metadata is unset`() {
    val internalEventGroup =
      INTERNAL_EVENT_GROUP.copy {
        details = details.copy { clearMetadata() }
        effectiveEntityMetadata = EFFECTIVE_ENTITY_METADATA_STRUCT
      }
    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) }.thenReturn(internalEventGroup)
    }

    val response: EventGroup =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP_NAME }) }
      }

    assertThat(response.hasEventGroupMetadata()).isTrue()
    assertThat(response.eventGroupMetadata.entityMetadata).isEqualTo(ENTITY_METADATA_STRUCT)
    assertThat(response.eventGroupMetadata.effectiveEntityMetadata)
      .isEqualTo(EFFECTIVE_ENTITY_METADATA_STRUCT)
    assertThat(response.eventGroupMetadata.selectorCase)
      .isEqualTo(EventGroupMetadata.SelectorCase.SELECTOR_NOT_SET)
  }

  @Test
  fun `getEventGroup preserves explicitly empty effective metadata`() {
    val internalEventGroup =
      INTERNAL_EVENT_GROUP.copy {
        details = details.copy { clearMetadata() }
        entityMetadata = struct {}
        effectiveEntityMetadata = struct {}
      }
    internalEventGroupsMock.stub {
      onBlocking { getEventGroup(any()) }.thenReturn(internalEventGroup)
    }

    val response =
      withDataProviderPrincipal(DATA_PROVIDER_NAME) {
        runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP_NAME }) }
      }

    assertThat(response.eventGroupMetadata.hasEntityMetadata()).isTrue()
    assertThat(response.eventGroupMetadata.hasEffectiveEntityMetadata()).isTrue()
    assertThat(response.eventGroupMetadata.effectiveEntityMetadata.fieldsCount).isEqualTo(0)
  }
}
