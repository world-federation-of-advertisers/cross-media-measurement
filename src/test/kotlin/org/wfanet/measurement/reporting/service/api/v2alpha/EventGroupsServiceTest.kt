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

package org.wfanet.measurement.reporting.service.api.v2alpha

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Struct
import com.google.protobuf.Value
import com.google.type.date
import com.google.type.interval
import io.grpc.Deadline
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.NettyServerBuilder
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.stub
import org.mockito.kotlin.whenever
import org.mockito.kotlin.wheneverBlocking
import org.wfanet.measurement.access.client.v1alpha.Authorization
import org.wfanet.measurement.access.client.v1alpha.testing.Authentication.withPrincipalAndScopes
import org.wfanet.measurement.access.v1alpha.CheckPermissionsRequest
import org.wfanet.measurement.access.v1alpha.CheckPermissionsResponse
import org.wfanet.measurement.access.v1alpha.PermissionsGrpcKt
import org.wfanet.measurement.access.v1alpha.checkPermissionsResponse
import org.wfanet.measurement.access.v1alpha.principal
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EventGroup as CmmsEventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKey as CmmsEventGroupKey
import org.wfanet.measurement.api.v2alpha.EventGroupKt as CmmsEventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt as CmmsEventGroupMetadataKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest as CmmsListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt as CmmsListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerEventGroupKey
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerKey
import org.wfanet.measurement.api.v2alpha.MediaType as CmmsMediaType
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.dateInterval as cmmsDateInterval
import org.wfanet.measurement.api.v2alpha.eventGroup as cmmsEventGroup
import org.wfanet.measurement.api.v2alpha.eventGroupMetadata
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.getEventGroupRequest as cmmsGetEventGroupRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsPageToken
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest as cmmsListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsResponse as cmmsListEventGroupsResponse
import org.wfanet.measurement.common.base64UrlEncode
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.testing.verifyProtoArgument
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.reporting.measurementConsumerConfig
import org.wfanet.measurement.config.reporting.measurementConsumerConfigs
import org.wfanet.measurement.reporting.v2alpha.EventGroup
import org.wfanet.measurement.reporting.v2alpha.EventGroupKt
import org.wfanet.measurement.reporting.v2alpha.ListEventGroupsRequest
import org.wfanet.measurement.reporting.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.reporting.v2alpha.ListEventGroupsResponse
import org.wfanet.measurement.reporting.v2alpha.MediaType
import org.wfanet.measurement.reporting.v2alpha.copy
import org.wfanet.measurement.reporting.v2alpha.dateInterval
import org.wfanet.measurement.reporting.v2alpha.eventGroup
import org.wfanet.measurement.reporting.v2alpha.getEventGroupRequest
import org.wfanet.measurement.reporting.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.reporting.v2alpha.listEventGroupsResponse

@RunWith(JUnit4::class)
class EventGroupsServiceTest {
  private val cmmsEventGroupsMock: EventGroupsCoroutineImplBase = mockService {
    onBlocking { listEventGroups(any()) }
      .thenReturn(
        cmmsListEventGroupsResponse {
          eventGroups += listOf(CMMS_EVENT_GROUP, CMMS_EVENT_GROUP_2)
          nextPageToken = ""
        }
      )
    onBlocking { getEventGroup(any()) }.thenReturn(CMMS_EVENT_GROUP)
  }

  private val permissionsServiceMock: PermissionsGrpcKt.PermissionsCoroutineImplBase = mockService {
    onBlocking { checkPermissions(any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<CheckPermissionsRequest>(0)
        checkPermissionsResponse { permissions += request.permissionsList }
      }
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(cmmsEventGroupsMock)
    addService(permissionsServiceMock)
  }

  private lateinit var authorization: Authorization
  private lateinit var service: EventGroupsService
  private val fakeTicker = SettableSystemTicker()

  @Before
  fun initService() {
    authorization =
      Authorization(PermissionsGrpcKt.PermissionsCoroutineStub(grpcTestServerRule.channel))

    service =
      EventGroupsService(
        EventGroupsCoroutineStub(grpcTestServerRule.channel),
        authorization,
        MEASUREMENT_CONSUMER_CONFIGS,
        ticker = fakeTicker,
      )
  }

  @Test
  fun `listEventGroups rejects invalid update filters`() {
    val invalid = com.google.protobuf.Timestamp.newBuilder().setNanos(-1).build()
    val criteria =
      listOf(
        ListEventGroupsRequestKt.filter { updatedAfter = invalid },
        ListEventGroupsRequestKt.filter { updatedBefore = invalid },
        ListEventGroupsRequestKt.filter {
          updatedAfter = Instant.parse("2026-01-02T00:00:00Z").toProtoTime()
          updatedBefore = Instant.parse("2026-01-01T00:00:00Z").toProtoTime()
        },
      )
    for (filter in criteria) {
      val error =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          assertFailsWith<StatusRuntimeException> {
            runBlocking {
              service.listEventGroups(
                listEventGroupsRequest {
                  parent = MEASUREMENT_CONSUMER_NAME
                  structuredFilter = filter
                }
              )
            }
          }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
  }

  @Test
  fun `listEventGroups preserves INVALID_ARGUMENT from backend token validation`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) }
      .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
    val error =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        assertFailsWith<StatusRuntimeException> {
          runBlocking {
            service.listEventGroups(
              listEventGroupsRequest {
                parent = MEASUREMENT_CONSUMER_NAME
                pageToken = "invalid-page"
              }
            )
          }
        }
      }
    assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `listEventGroups rejects invalid backend update-time responses`() {
    val lower = Instant.parse("2026-01-01T00:00:00Z").toProtoTime()
    val upper = Instant.parse("2026-01-02T00:00:00Z").toProtoTime()
    val invalid = com.google.protobuf.Timestamp.newBuilder().setNanos(-1).build()
    val responses =
      listOf(
        CMMS_EVENT_GROUP.copy { clearUpdateTime() },
        CMMS_EVENT_GROUP.copy { updateTime = invalid },
        CMMS_EVENT_GROUP.copy { updateTime = lower },
        CMMS_EVENT_GROUP.copy { updateTime = upper },
      )
    for (source in responses) {
      wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
        cmmsListEventGroupsResponse { eventGroups += source }
      val error =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          assertFailsWith<StatusRuntimeException> {
            runBlocking {
              service.listEventGroups(
                listEventGroupsRequest {
                  parent = MEASUREMENT_CONSUMER_NAME
                  structuredFilter =
                    ListEventGroupsRequestKt.filter {
                      updatedAfter = lower
                      updatedBefore = upper
                    }
                }
              )
            }
          }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }
  }

  @Test
  fun `listEventGroups accepts empty backend update-time responses`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {}
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(
            listEventGroupsRequest {
              parent = MEASUREMENT_CONSUMER_NAME
              structuredFilter =
                ListEventGroupsRequestKt.filter {
                  updatedAfter = Instant.parse("2026-01-01T00:00:00Z").toProtoTime()
                }
            }
          )
        }
      }
    assertThat(response.eventGroupsList).isEmpty()
    assertThat(response.nextPageToken).isEmpty()
  }

  @Test
  fun `listEventGroups forwards update filters ordering and deleted flag for one MeasurementConsumer`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = 10
      showDeleted = true
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          updatedAfter = Instant.parse("2026-01-01T00:00:00Z").toProtoTime()
          updatedBefore = Instant.parse("2026-01-02T00:00:00Z").toProtoTime()
        }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        }
    }
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {
        eventGroups +=
          CMMS_EVENT_GROUP.copy { updateTime = Instant.parse("2026-01-01T12:00:00Z").toProtoTime() }
      }
    withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }
    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = request.parent
          pageSize = request.pageSize
          showDeleted = true
          filter =
            CmmsListEventGroupsRequestKt.filter {
              updatedAfter = request.structuredFilter.updatedAfter
              updatedBefore = request.structuredFilter.updatedBefore
            }
          orderBy =
            CmmsListEventGroupsRequestKt.orderBy {
              field = CmmsListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
            }
        }
      )
  }

  @Test
  fun `getEventGroup returns update time for active and deleted event groups`() {
    val activeTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    val deletedTime = Instant.parse("2026-01-02T00:00:00.987654321Z").toProtoTime()
    val cases =
      listOf(
        CMMS_EVENT_GROUP.copy { updateTime = activeTime } to
          EVENT_GROUP.copy { updateTime = activeTime },
        CMMS_EVENT_GROUP_2.copy {
          state = CmmsEventGroup.State.DELETED
          eventTemplates.clear()
          updateTime = deletedTime
        } to
          EVENT_GROUP_2.copy {
            state = EventGroup.State.DELETED
            eventTemplates.clear()
            updateTime = deletedTime
          },
      )
    for ((source, expected) in cases) {
      wheneverBlocking { cmmsEventGroupsMock.getEventGroup(any()) } doReturn source
      val result =
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking { service.getEventGroup(getEventGroupRequest { name = expected.name }) }
        }
      assertThat(result).isEqualTo(expected)
    }
  }

  @Test
  fun `listEventGroups returns active and deleted states and preserves backend page token`() {
    val activeTime = Instant.parse("2026-01-01T00:00:00.123456789Z").toProtoTime()
    val deletedTime = Instant.parse("2026-01-02T00:00:00.987654321Z").toProtoTime()
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {
        eventGroups +=
          CMMS_EVENT_GROUP.copy {
            state = CmmsEventGroup.State.ACTIVE
            updateTime = activeTime
          }
        eventGroups +=
          CMMS_EVENT_GROUP_2.copy {
            state = CmmsEventGroup.State.DELETED
            updateTime = deletedTime
          }
        nextPageToken = "next-window-page"
      }
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(
            listEventGroupsRequest {
              parent = MEASUREMENT_CONSUMER_NAME
              pageSize = 2
              showDeleted = true
            }
          )
        }
      }
    assertThat(response.eventGroupsList)
      .containsExactly(
        EVENT_GROUP.copy {
          state = EventGroup.State.ACTIVE
          updateTime = activeTime
        },
        EVENT_GROUP_2.copy {
          state = EventGroup.State.DELETED
          updateTime = deletedTime
        },
      )
      .inOrder()
    assertThat(response.nextPageToken).isEqualTo("next-window-page")
  }

  @Test
  fun `listEventGroups keeps update criteria on every backend page`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {
        eventGroups +=
          CMMS_EVENT_GROUP.copy { updateTime = Instant.parse("2026-01-01T12:00:00Z").toProtoTime() }
        nextPageToken = "second-page"
      } doReturn
      cmmsListEventGroupsResponse {
        eventGroups +=
          CMMS_EVENT_GROUP_2.copy {
            updateTime = Instant.parse("2026-01-01T13:00:00Z").toProtoTime()
          }
      }
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = 2
      showDeleted = true
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          updatedAfter = Instant.parse("2026-01-01T00:00:00Z").toProtoTime()
        }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        }
    }
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }
    assertThat(response.eventGroupsList).hasSize(2)
    val requests =
      org.mockito.kotlin.argumentCaptor<org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest>()
    runBlocking {
      org.mockito.kotlin
        .verify(cmmsEventGroupsMock, org.mockito.kotlin.times(2))
        .listEventGroups(requests.capture())
    }
    assertThat(requests.allValues.map { it.filter.updatedAfter })
      .containsExactly(request.structuredFilter.updatedAfter, request.structuredFilter.updatedAfter)
    assertThat(requests.allValues.map { it.showDeleted }).containsExactly(true, true)
    assertThat(requests.allValues.map { it.orderBy.field })
      .containsExactly(
        CmmsListEventGroupsRequest.OrderBy.Field.UPDATE_TIME,
        CmmsListEventGroupsRequest.OrderBy.Field.UPDATE_TIME,
      )
    assertThat(requests.lastValue.pageToken).isEqualTo("second-page")
  }

  @Test
  fun `listEventGroups delegates to CMMS API when structured filter is specified`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {
        eventGroups += CMMS_EVENT_GROUP
        eventGroups += CMMS_EVENT_GROUP_2
      }
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          cmmsDataProviderIn += DATA_PROVIDER_NAME
          mediaTypesIntersect += MediaType.VIDEO
          mediaTypesIntersect += MediaType.DISPLAY
          dataAvailabilityStartTimeOnOrAfter =
            LocalDate.of(2025, 1, 1).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
          dataAvailabilityEndTimeOnOrBefore =
            LocalDate.of(2025, 4, 20).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
          dataAvailabilityStartTimeOnOrBefore =
            LocalDate.of(2025, 1, 11).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
          dataAvailabilityEndTimeOnOrAfter =
            LocalDate.of(2025, 4, 12).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
          metadataSearchQuery = "log"
        }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
          descending = true
        }
      pageSize = 10
    }

    val response: ListEventGroupsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = request.parent
          filter =
            CmmsListEventGroupsRequestKt.filter {
              dataProviderIn += request.structuredFilter.cmmsDataProviderInList
              mediaTypesIntersect += CmmsMediaType.VIDEO
              mediaTypesIntersect += CmmsMediaType.DISPLAY
              dataAvailabilityStartTimeOnOrAfter =
                request.structuredFilter.dataAvailabilityStartTimeOnOrAfter
              dataAvailabilityEndTimeOnOrBefore =
                request.structuredFilter.dataAvailabilityEndTimeOnOrBefore
              dataAvailabilityStartTimeOnOrBefore =
                request.structuredFilter.dataAvailabilityStartTimeOnOrBefore
              dataAvailabilityEndTimeOnOrAfter =
                request.structuredFilter.dataAvailabilityEndTimeOnOrAfter
              metadataSearchQuery = request.structuredFilter.metadataSearchQuery
            }
          orderBy =
            CmmsListEventGroupsRequestKt.orderBy {
              field = CmmsListEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
              descending = true
            }
          pageSize = request.pageSize
        }
      )
    assertThat(response)
      .ignoringRepeatedFieldOrderOfFieldDescriptors(
        EventGroup.getDescriptor().findFieldByNumber(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      )
      .isEqualTo(
        listEventGroupsResponse {
          eventGroups += EVENT_GROUP
          eventGroups += EVENT_GROUP_2
        }
      )
  }

  @Test
  fun `listEventGroups delegates to CMMS API when view is WITH_ACTIVITY_SUMMARY`() {
    val startDate = date {
      year = 2023
      month = 1
      day = 1
    }
    val endDate = date {
      year = 2023
      month = 1
      day = 2
    }
    val cmmsAggregatedActivity =
      CmmsEventGroupKt.aggregatedActivity {
        interval = cmmsDateInterval {
          this.startDate = startDate
          this.endDate = endDate
        }
      }
    val cmmsEventGroupWithActivities =
      CMMS_EVENT_GROUP.copy { aggregatedActivities += cmmsAggregatedActivity }

    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse { eventGroups += cmmsEventGroupWithActivities }

    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      view = EventGroup.View.WITH_ACTIVITY_SUMMARY
    }

    val response: ListEventGroupsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = request.parent
          view = CmmsEventGroup.View.WITH_ACTIVITY_SUMMARY
          pageSize = DEFAULT_PAGE_SIZE
        }
      )

    val expectedEventGroup =
      EVENT_GROUP.copy {
        aggregatedActivities +=
          EventGroupKt.aggregatedActivity {
            interval = dateInterval {
              this.startDate = startDate
              this.endDate = endDate
            }
          }
      }

    assertThat(response.eventGroupsList).containsExactly(expectedEventGroup)
  }

  @Test
  fun `listEventGroups delegates to CMMS API when view is BASIC`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse { eventGroups += CMMS_EVENT_GROUP }

    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      view = EventGroup.View.BASIC
    }

    val response: ListEventGroupsResponse =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = request.parent
          view = CmmsEventGroup.View.BASIC
          pageSize = DEFAULT_PAGE_SIZE
        }
      )

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP)
  }

  @Test
  fun `listEventGroups delegates to CMMS API when activity_contains is specified`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse { eventGroups += CMMS_EVENT_GROUP }

    val startDate = date {
      year = 2023
      month = 1
      day = 1
    }
    val endDate = date {
      year = 2023
      month = 1
      day = 2
    }
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          activityContains = dateInterval {
            this.startDate = startDate
            this.endDate = endDate
          }
        }
    }

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = request.parent
          filter =
            CmmsListEventGroupsRequestKt.filter {
              activityContains = cmmsDateInterval {
                this.startDate = startDate
                this.endDate = endDate
              }
            }
          pageSize = DEFAULT_PAGE_SIZE
        }
      )
  }

  @Test
  fun `listEventGroups delegates to CMMS API when entity_type_in is specified`() {
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse { eventGroups += CMMS_EVENT_GROUP }

    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          entityTypeIn += "creative"
          entityTypeIn += "ad_group"
        }
    }

    withPrincipalAndScopes(PRINCIPAL, SCOPES) { runBlocking { service.listEventGroups(request) } }

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = request.parent
          filter =
            CmmsListEventGroupsRequestKt.filter {
              entityTypeIn += "creative"
              entityTypeIn += "ad_group"
            }
          pageSize = DEFAULT_PAGE_SIZE
        }
      )
  }

  @Test
  fun `listEventGroups returns all event groups as is when no filter`() = runBlocking {
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(listEventGroupsRequest { parent = MEASUREMENT_CONSUMER_NAME })
        }
      }

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP, EVENT_GROUP_2).inOrder()

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = MEASUREMENT_CONSUMER_NAME
          pageSize = DEFAULT_PAGE_SIZE
        }
      )
  }

  @Test
  fun `listEventGroups returns entity metadata without ad metadata`() {
    val cmmsEventGroup =
      CMMS_EVENT_GROUP.copy {
        eventGroupMetadata = eventGroupMetadata { entityMetadata = ENTITY_METADATA }
      }
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {
        eventGroups += cmmsEventGroup
        eventGroups += CMMS_EVENT_GROUP_2
      }

    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(listEventGroupsRequest { parent = MEASUREMENT_CONSUMER_NAME })
        }
      }

    val expected =
      EVENT_GROUP.copy {
        eventGroupMetadata = EventGroupKt.eventGroupMetadata { entityMetadata = ENTITY_METADATA }
      }
    assertThat(response.eventGroupsList).containsExactly(expected, EVENT_GROUP_2).inOrder()
  }

  @Test
  fun `listEventGroups uses page token when page token present`() {
    val pageToken =
      listEventGroupsPageToken { externalMeasurementConsumerId = 1234 }
        .toByteString()
        .base64UrlEncode()

    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(
            listEventGroupsRequest {
              parent = MEASUREMENT_CONSUMER_NAME
              this.pageToken = pageToken
            }
          )
        }
      }

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP, EVENT_GROUP_2).inOrder()

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = MEASUREMENT_CONSUMER_NAME
          pageSize = DEFAULT_PAGE_SIZE
          this.pageToken = pageToken
        }
      )
  }

  @Test
  fun `getEventGroup returns expected EventGroup`() {
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP.name }) }
      }

    assertThat(response).isEqualTo(EVENT_GROUP)

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::getEventGroup)
      .isEqualTo(
        cmmsGetEventGroupRequest {
          name = MeasurementConsumerEventGroupKey(MEASUREMENT_CONSUMER_ID, EVENT_GROUP_ID).toName()
        }
      )
  }

  @Test
  fun `getEventGroup returns entity metadata without ad metadata`() {
    wheneverBlocking { cmmsEventGroupsMock.getEventGroup(any()) } doReturn
      CMMS_EVENT_GROUP.copy {
        eventGroupMetadata = eventGroupMetadata { entityMetadata = ENTITY_METADATA }
      }

    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP.name }) }
      }

    val expected =
      EVENT_GROUP.copy {
        eventGroupMetadata = EventGroupKt.eventGroupMetadata { entityMetadata = ENTITY_METADATA }
      }
    assertThat(response).isEqualTo(expected)
  }

  @Test
  fun `getEventGroup throws NOT_FOUND when EventGroup not found`() {
    runBlocking {
      whenever(cmmsEventGroupsMock.getEventGroup(any()))
        .thenThrow(Status.NOT_FOUND.asRuntimeException())
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking { service.getEventGroup(getEventGroupRequest { name = EVENT_GROUP.name }) }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
  }

  @Test
  fun `listEventGroups returns nextPageToken when it is present`() {
    val nextPageToken =
      listEventGroupsPageToken { externalMeasurementConsumerId = 1234 }
        .toByteString()
        .base64UrlEncode()

    runBlocking {
      whenever(cmmsEventGroupsMock.listEventGroups(any()))
        .thenReturn(
          cmmsListEventGroupsResponse {
            eventGroups += listOf(CMMS_EVENT_GROUP, CMMS_EVENT_GROUP_2)
            this.nextPageToken = nextPageToken
          }
        )
    }

    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(
            listEventGroupsRequest {
              parent = MEASUREMENT_CONSUMER_NAME
              pageSize = 2
            }
          )
        }
      }

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP, EVENT_GROUP_2).inOrder()
    assertThat(response.nextPageToken).isEqualTo(nextPageToken)

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = MEASUREMENT_CONSUMER_NAME
          pageSize = 2
        }
      )
  }

  @Test
  fun `listEventGroups use default page_size when page_size is too small`() {
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(
            listEventGroupsRequest {
              parent = MEASUREMENT_CONSUMER_NAME
              pageSize = 0
            }
          )
        }
      }

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP, EVENT_GROUP_2).inOrder()

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = MEASUREMENT_CONSUMER_NAME
          pageSize = DEFAULT_PAGE_SIZE
        }
      )
  }

  @Test
  fun `listEventGroups reports oversized pages and retries from the same token`() {
    val lower = Instant.parse("2026-01-01T00:00:00Z")
    val largeMetadata =
      Struct.newBuilder()
        .putFields("payload", Value.newBuilder().setStringValue("x".repeat(3 * 1024)).build())
        .build()
    val groups =
      (0 until MAX_PAGE_SIZE).map { index ->
        val id =
          java.nio.ByteBuffer.allocate(Long.SIZE_BYTES)
            .putLong(index.toLong() + 1)
            .array()
            .base64UrlEncode()
        CMMS_EVENT_GROUP.copy {
          name = CmmsEventGroupKey(DATA_PROVIDER_ID, id).toName()
          updateTime = lower.plusSeconds(1).plusNanos(index.toLong()).toProtoTime()
          state = CmmsEventGroup.State.ACTIVE
          eventGroupMetadata =
            CMMS_EVENT_GROUP.eventGroupMetadata.copy { entityMetadata = largeMetadata }
        }
      }
    val requests = ConcurrentLinkedQueue<CmmsListEventGroupsRequest>()
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<CmmsListEventGroupsRequest>(0)
        requests += request
        val offset = request.pageToken.removePrefix("offset-").toInt()
        val end = minOf(offset + request.pageSize, groups.size)
        cmmsListEventGroupsResponse {
          eventGroups += groups.subList(offset, end)
          if (end < groups.size) nextPageToken = "offset-" + end
        }
      }
    val server = NettyServerBuilder.forPort(0).addService(cmmsEventGroupsMock).build().start()
    val channel =
      NettyChannelBuilder.forAddress("localhost", server.port)
        .usePlaintext()
        .maxInboundMessageSize(4 * 1024 * 1024)
        .build()
    try {
      val networkService =
        EventGroupsService(
          EventGroupsCoroutineStub(channel),
          authorization,
          MEASUREMENT_CONSUMER_CONFIGS,
          ticker = fakeTicker,
        )
      val request = listEventGroupsRequest {
        parent = MEASUREMENT_CONSUMER_NAME
        pageSize = MAX_PAGE_SIZE
        pageToken = "offset-0"
        structuredFilter =
          ListEventGroupsRequestKt.filter {
            updatedAfter = lower.toProtoTime()
            updatedBefore = lower.plusSeconds(86_400).toProtoTime()
          }
        orderBy =
          ListEventGroupsRequestKt.orderBy {
            field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
          }
      }
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          val exception =
            assertFailsWith<StatusRuntimeException> { networkService.listEventGroups(request) }
          assertThat(exception.status.code).isEqualTo(Status.Code.RESOURCE_EXHAUSTED)
          assertThat(Status.fromThrowable(exception.cause).code)
            .isEqualTo(Status.Code.RESOURCE_EXHAUSTED)

          val returnedGroups = mutableListOf<EventGroup>()
          var pageToken = request.pageToken
          do {
            val response =
              networkService.listEventGroups(
                request.copy {
                  pageSize = 500
                  this.pageToken = pageToken
                }
              )
            assertThat(response.eventGroupsCount).isEqualTo(500)
            returnedGroups += response.eventGroupsList
            pageToken = response.nextPageToken
          } while (pageToken.isNotEmpty())
          assertThat(returnedGroups.map { it.cmmsEventGroup })
            .containsExactlyElementsIn(groups.map { it.name })
            .inOrder()
          assertThat(returnedGroups.map { it.updateTime })
            .containsExactlyElementsIn(groups.map { it.updateTime })
            .inOrder()
        }
      }
      assertThat(requests.map { it.pageSize }).containsExactly(2_000, 500, 500, 500, 500).inOrder()
      assertThat(requests.map { it.pageToken })
        .containsExactly("offset-0", "offset-0", "offset-500", "offset-1000", "offset-1500")
        .inOrder()
      assertThat(requests.map { it.filter.updatedAfter }.toSet())
        .containsExactly(request.structuredFilter.updatedAfter)
    } finally {
      channel.shutdownNow()
      server.shutdownNow()
      channel.awaitTermination(5, TimeUnit.SECONDS)
      server.awaitTermination(5, TimeUnit.SECONDS)
    }
  }

  @Test
  fun `listEventGroups returns a full 2000 group update-time page and continues`() {
    val lower = Instant.parse("2026-01-01T00:00:00Z")
    val groups =
      (0..MAX_PAGE_SIZE).map { index ->
        val id =
          java.nio.ByteBuffer.allocate(Long.SIZE_BYTES)
            .putLong(index.toLong() + 1)
            .array()
            .base64UrlEncode()
        CMMS_EVENT_GROUP.copy {
          name = CmmsEventGroupKey(DATA_PROVIDER_ID, id).toName()
          updateTime = lower.plusSeconds(1).plusNanos(index.toLong()).toProtoTime()
          state = if (index % 2 == 0) CmmsEventGroup.State.ACTIVE else CmmsEventGroup.State.DELETED
        }
      }
    wheneverBlocking { cmmsEventGroupsMock.listEventGroups(any()) } doReturn
      cmmsListEventGroupsResponse {
        eventGroups += groups.take(MAX_PAGE_SIZE)
        nextPageToken = "large-page-end"
      } doReturn
      cmmsListEventGroupsResponse { eventGroups += groups.last() }
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      pageSize = MAX_PAGE_SIZE
      showDeleted = true
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          updatedAfter = lower.toProtoTime()
          updatedBefore = lower.plusSeconds(86_400).toProtoTime()
        }
      orderBy =
        ListEventGroupsRequestKt.orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.UPDATE_TIME
        }
    }
    withPrincipalAndScopes(PRINCIPAL, SCOPES) {
      runBlocking {
        val firstPage = service.listEventGroups(request)
        assertThat(firstPage.eventGroupsCount).isEqualTo(2_000)
        assertThat(firstPage.nextPageToken).isEqualTo("large-page-end")
        assertThat(firstPage.eventGroupsList.map { it.cmmsEventGroup })
          .containsExactlyElementsIn(groups.take(MAX_PAGE_SIZE).map { it.name })
          .inOrder()
        assertThat(firstPage.eventGroupsList.map { it.state.name })
          .containsExactlyElementsIn(groups.take(MAX_PAGE_SIZE).map { it.state.name })
          .inOrder()
        assertThat(firstPage.eventGroupsList.map { it.updateTime })
          .containsExactlyElementsIn(groups.take(MAX_PAGE_SIZE).map { it.updateTime })
          .inOrder()
        val lastPage = service.listEventGroups(request.copy { pageToken = firstPage.nextPageToken })
        assertThat(lastPage.eventGroupsCount).isEqualTo(1)
        assertThat(lastPage.eventGroupsList.single().cmmsEventGroup).isEqualTo(groups.last().name)
        assertThat(lastPage.eventGroupsList.single().updateTime).isEqualTo(groups.last().updateTime)
        assertThat(lastPage.nextPageToken).isEmpty()
      }
    }
    val requests = org.mockito.kotlin.argumentCaptor<CmmsListEventGroupsRequest>()
    runBlocking {
      org.mockito.kotlin
        .verify(cmmsEventGroupsMock, org.mockito.kotlin.times(2))
        .listEventGroups(requests.capture())
    }
    assertThat(requests.allValues.map { it.pageSize }).containsExactly(2_000, 2_000)
    assertThat(requests.allValues.map { it.pageToken })
      .containsExactly("", "large-page-end")
      .inOrder()
    assertThat(requests.allValues.map { it.showDeleted }).containsExactly(true, true)
    assertThat(requests.allValues.map { it.filter.updatedAfter })
      .containsExactly(request.structuredFilter.updatedAfter, request.structuredFilter.updatedAfter)
  }

  @Test
  fun `listEventGroups use max page_size when page_size is too big`() {
    val response =
      withPrincipalAndScopes(PRINCIPAL, SCOPES) {
        runBlocking {
          service.listEventGroups(
            listEventGroupsRequest {
              parent = MEASUREMENT_CONSUMER_NAME
              pageSize = MAX_PAGE_SIZE + 1
            }
          )
        }
      }

    assertThat(response.eventGroupsList).containsExactly(EVENT_GROUP, EVENT_GROUP_2).inOrder()

    verifyProtoArgument(cmmsEventGroupsMock, EventGroupsCoroutineImplBase::listEventGroups)
      .ignoringRepeatedFieldOrder()
      .isEqualTo(
        cmmsListEventGroupsRequest {
          parent = MEASUREMENT_CONSUMER_NAME
          pageSize = MAX_PAGE_SIZE
        }
      )
  }

  @Test
  fun `listEventGroups throws UNAUTHENTICATED when principal is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        runBlocking {
          service.listEventGroups(listEventGroupsRequest { parent = MEASUREMENT_CONSUMER_NAME })
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.UNAUTHENTICATED)
    assertThat(exception.message).ignoringCase().contains("principal")
  }

  @Test
  fun `listEventGroups throws PERMISSION_DENIED when principal does not have required permissions`() {
    permissionsServiceMock.stub {
      onBlocking { checkPermissions(any()) } doReturn CheckPermissionsResponse.getDefaultInstance()
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking {
            service.listEventGroups(
              listEventGroupsRequest { parent = MEASUREMENT_CONSUMER_NAME + 2 }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
    assertThat(exception.message).contains(EventGroupsService.LIST_EVENT_GROUPS_PERMISSIONS.first())
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when page_size is negative`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking {
            service.listEventGroups(
              listEventGroupsRequest {
                parent = MEASUREMENT_CONSUMER_NAME
                pageSize = -1
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("page_size")
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when parent is missing`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking { service.listEventGroups(listEventGroupsRequest {}) }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("unspecified")
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when parent is malformed`() {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking {
            service.listEventGroups(
              listEventGroupsRequest {
                parent = "$MEASUREMENT_CONSUMER_NAME//"
                pageSize = -1
              }
            )
          }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("unspecified")
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when activity_contains has invalid date`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          activityContains = dateInterval {
            startDate = date {
              year = 2023
              month = 0
              day = 1
            }
            endDate = date {
              year = 2023
              month = 1
              day = 1
            }
          }
        }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking { service.listEventGroups(request) }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message).contains("activity_contains has invalid date(s)")
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when activity_contains start date is after end date`() {
    val request = listEventGroupsRequest {
      parent = MEASUREMENT_CONSUMER_NAME
      structuredFilter =
        ListEventGroupsRequestKt.filter {
          activityContains = dateInterval {
            startDate = date {
              year = 2023
              month = 2
              day = 1
            }
            endDate = date {
              year = 2023
              month = 1
              day = 1
            }
          }
        }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking { service.listEventGroups(request) }
        }
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception.message)
      .contains("activity_contains.start_date must be before or equal to")
  }

  @Test
  fun `listEventGroups throws INVALID_ARGUMENT when view is invalid`() {
    val request =
      ListEventGroupsRequest.newBuilder()
        .apply {
          parent = MEASUREMENT_CONSUMER_NAME
          viewValue = 100 // Invalid enum value
        }
        .build()

    val exception =
      assertFailsWith<IllegalStateException> {
        withPrincipalAndScopes(PRINCIPAL, SCOPES) {
          runBlocking { service.listEventGroups(request) }
        }
      }

    assertThat(exception.message).contains("EventGroup.View unrecognized")
  }

  companion object {
    private const val DEFAULT_PAGE_SIZE = 50
    private const val MAX_PAGE_SIZE = 2_000

    private const val API_AUTHENTICATION_KEY = "nR5QPN7ptx"
    private val CONFIG = measurementConsumerConfig { apiKey = API_AUTHENTICATION_KEY }
    private const val MEASUREMENT_CONSUMER_ID = "1234"
    private val MEASUREMENT_CONSUMER_NAME = MeasurementConsumerKey(MEASUREMENT_CONSUMER_ID).toName()
    private val MEASUREMENT_CONSUMER_CONFIGS = measurementConsumerConfigs {
      configs[MEASUREMENT_CONSUMER_NAME] = CONFIG
    }
    private val PRINCIPAL = principal { name = "principals/${MEASUREMENT_CONSUMER_ID}-user" }
    private val SCOPES =
      EventGroupsService.LIST_EVENT_GROUPS_PERMISSIONS +
        EventGroupsService.GET_EVENT_GROUP_PERMISSIONS

    private const val DATA_PROVIDER_ID = "1235"
    private val DATA_PROVIDER_NAME = DataProviderKey(DATA_PROVIDER_ID).toName()

    private const val EVENT_GROUP_REFERENCE_ID = "ref"
    private const val EVENT_GROUP_ID = "1237"
    private const val ENTITY_TYPE = "creative"
    private const val ENTITY_ID = "cr_12345"
    private val ENTITY_METADATA: Struct =
      Struct.newBuilder()
        .putFields("placement", Value.newBuilder().setStringValue("homepage").build())
        .putFields("creative_id", Value.newBuilder().setStringValue(ENTITY_ID).build())
        .build()
    private val CMMS_EVENT_GROUP_NAME = CmmsEventGroupKey(DATA_PROVIDER_ID, EVENT_GROUP_ID).toName()
    private val CMMS_EVENT_GROUP = cmmsEventGroup {
      name = CMMS_EVENT_GROUP_NAME
      measurementConsumer = MEASUREMENT_CONSUMER_NAME
      eventGroupReferenceId = EVENT_GROUP_REFERENCE_ID
      eventTemplates += CmmsEventGroupKt.eventTemplate { type = TestEvent.getDescriptor().fullName }
      dataAvailabilityInterval = interval {
        startTime = LocalDate.of(2025, 1, 11).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
        endTime = LocalDate.of(2025, 4, 11).atStartOfDay().toInstant(ZoneOffset.UTC).toProtoTime()
      }
      mediaTypes += CmmsMediaType.VIDEO
      eventGroupMetadata = eventGroupMetadata {
        adMetadata =
          CmmsEventGroupMetadataKt.adMetadata {
            campaignMetadata =
              CmmsEventGroupMetadataKt.AdMetadataKt.campaignMetadata {
                brandName = "Blammo!"
                campaignName = "Log: Better Than Bad"
              }
          }
        entityMetadata = ENTITY_METADATA
      }
      entityKey =
        CmmsEventGroupKt.entityKey {
          entityType = ENTITY_TYPE
          entityId = ENTITY_ID
        }
      state = CmmsEventGroup.State.ACTIVE
    }

    private const val EVENT_GROUP_REFERENCE_ID_2 = "ref2"
    private const val EVENT_GROUP_ID_2 = "2237"
    private val CMMS_EVENT_GROUP_NAME_2 =
      CmmsEventGroupKey(DATA_PROVIDER_ID, EVENT_GROUP_ID_2).toName()
    private val CMMS_EVENT_GROUP_2 = cmmsEventGroup {
      name = CMMS_EVENT_GROUP_NAME_2
      measurementConsumer = MEASUREMENT_CONSUMER_NAME
      eventGroupReferenceId = EVENT_GROUP_REFERENCE_ID_2
      eventTemplates += CmmsEventGroupKt.eventTemplate { type = TestEvent.getDescriptor().fullName }
      state = CmmsEventGroup.State.ACTIVE
    }

    private val EVENT_GROUP = eventGroup {
      state = EventGroup.State.ACTIVE
      name = EventGroupKey(MEASUREMENT_CONSUMER_ID, EVENT_GROUP_ID).toName()
      cmmsEventGroup = CMMS_EVENT_GROUP_NAME
      cmmsDataProvider = DATA_PROVIDER_NAME
      eventGroupReferenceId = EVENT_GROUP_REFERENCE_ID
      eventTemplates += EventGroupKt.eventTemplate { type = TestEvent.getDescriptor().fullName }
      dataAvailabilityInterval = CMMS_EVENT_GROUP.dataAvailabilityInterval
      mediaTypes += MediaType.VIDEO
      eventGroupMetadata =
        EventGroupKt.eventGroupMetadata {
          adMetadata =
            EventGroupKt.EventGroupMetadataKt.adMetadata {
              campaignMetadata =
                EventGroupKt.EventGroupMetadataKt.AdMetadataKt.campaignMetadata {
                  brandName =
                    CMMS_EVENT_GROUP.eventGroupMetadata.adMetadata.campaignMetadata.brandName
                  campaignName =
                    CMMS_EVENT_GROUP.eventGroupMetadata.adMetadata.campaignMetadata.campaignName
                }
            }
          entityMetadata = ENTITY_METADATA
        }
      entityKey =
        EventGroupKt.entityKey {
          entityType = ENTITY_TYPE
          entityId = ENTITY_ID
        }
    }

    private val EVENT_GROUP_2 = eventGroup {
      state = EventGroup.State.ACTIVE
      name = EventGroupKey(MEASUREMENT_CONSUMER_ID, EVENT_GROUP_ID_2).toName()
      cmmsEventGroup = CMMS_EVENT_GROUP_NAME_2
      cmmsDataProvider = DATA_PROVIDER_NAME
      eventGroupReferenceId = EVENT_GROUP_REFERENCE_ID_2
      eventTemplates += EventGroupKt.eventTemplate { type = TestEvent.getDescriptor().fullName }
    }
  }

  /**
   * Fake [Deadline.Ticker] implementation that allows time to be specified to override delegation
   * to the system ticker.
   */
  private class SettableSystemTicker : Deadline.Ticker() {
    private var nanoTime: Long? = null

    fun setNanoTime(value: Long) {
      nanoTime = value
    }

    override fun nanoTime(): Long {
      return this.nanoTime ?: Deadline.getSystemTicker().nanoTime()
    }
  }
}
