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

package org.wfanet.measurement.kingdom.service.internal.testing

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.Struct
import com.google.protobuf.copy
import com.google.protobuf.struct
import com.google.protobuf.util.Timestamps
import com.google.protobuf.value
import com.google.type.copy
import com.google.type.date
import com.google.type.endTimeOrNull
import com.google.type.interval
import io.grpc.Status
import io.grpc.StatusRuntimeException
import java.time.Clock
import java.time.Instant
import java.time.temporal.ChronoUnit
import kotlin.random.Random
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.Version
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.identity.RandomIdGenerator
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.internal.kingdom.AccountsGrpcKt.AccountsCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.BatchCreateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.BatchCreateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.BatchUpdateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.CreateEventGroupRequest
import org.wfanet.measurement.internal.kingdom.DataProvider
import org.wfanet.measurement.internal.kingdom.DataProvidersGrpcKt.DataProvidersCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.EventGroup
import org.wfanet.measurement.internal.kingdom.EventGroupActivitiesGrpcKt.EventGroupActivitiesCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.EventGroupDetailsKt.EventGroupMetadataKt.AdMetadataKt.campaignMetadata
import org.wfanet.measurement.internal.kingdom.EventGroupDetailsKt.EventGroupMetadataKt.adMetadata
import org.wfanet.measurement.internal.kingdom.EventGroupDetailsKt.eventGroupMetadata
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetailsKt.level
import org.wfanet.measurement.internal.kingdom.EventGroupKt.entityKey
import org.wfanet.measurement.internal.kingdom.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.GetEventGroupRequest
import org.wfanet.measurement.internal.kingdom.MeasurementConsumer
import org.wfanet.measurement.internal.kingdom.MeasurementConsumersGrpcKt.MeasurementConsumersCoroutineImplBase
import org.wfanet.measurement.internal.kingdom.MediaType
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequestKt
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequestKt.filter
import org.wfanet.measurement.internal.kingdom.StreamEventGroupsRequestKt.orderBy
import org.wfanet.measurement.internal.kingdom.batchCreateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.batchUpdateEventGroupActivitiesRequest
import org.wfanet.measurement.internal.kingdom.batchUpdateEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.batchUpdateEventGroupsResponse
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.createEventGroupRequest
import org.wfanet.measurement.internal.kingdom.dateInterval
import org.wfanet.measurement.internal.kingdom.deleteEventGroupRequest
import org.wfanet.measurement.internal.kingdom.eventGroup
import org.wfanet.measurement.internal.kingdom.eventGroupActivity
import org.wfanet.measurement.internal.kingdom.eventGroupDetails
import org.wfanet.measurement.internal.kingdom.eventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.eventGroupKey
import org.wfanet.measurement.internal.kingdom.getEventGroupRequest
import org.wfanet.measurement.internal.kingdom.streamEventGroupsRequest
import org.wfanet.measurement.internal.kingdom.updateEventGroupActivityRequest
import org.wfanet.measurement.internal.kingdom.updateEventGroupRequest
import org.wfanet.measurement.kingdom.deploy.common.testing.DuchyIdSetter

private const val RANDOM_SEED = 1
private const val EXTERNAL_EVENT_GROUP_ID = 123L
private const val FIXED_EXTERNAL_ID = 6789L
private const val PROVIDED_EVENT_GROUP_ID = "ProvidedEventGroupId"
private const val PROVIDED_EVENT_GROUP_ID_2 = "ProvidedEventGroupId2"
private val DETAILS = eventGroupDetails {
  apiVersion = Version.V2_ALPHA.string
  encryptedMetadata = ByteString.copyFromUtf8("somedata")
  metadata = eventGroupMetadata {
    adMetadata = adMetadata {
      campaignMetadata = campaignMetadata {
        brandName = "Blammo!"
        campaignName = "Log: Better Than Bad"
      }
    }
  }
}

private val ENTITY_KEY = entityKey {
  entityType = "creative"
  entityId = "creative-abc-123"
}

private val ENTITY_KEY_OTHER = entityKey {
  entityType = "ad_group"
  entityId = "ad-group-xyz-789"
}

private val INVALID_ENTITY_KEYS =
  listOf(
    ENTITY_KEY.copy { entityId = "a/b" } to "entity_id",
    ENTITY_KEY.copy { clearEntityId() } to "entity_id",
    ENTITY_KEY.copy { entityType = "ad/group" } to "entity_type",
    ENTITY_KEY.copy { clearEntityType() } to "entity_type",
  )

private val ENTITY_METADATA = struct {
  fields["brand"] = value { stringValue = "Blammo!" }
  fields["objective"] = value { stringValue = "awareness" }
}

@RunWith(JUnit4::class)
abstract class EventGroupsServiceTest<T : EventGroupsCoroutineImplBase> {

  @get:Rule val duchyIdSetter = DuchyIdSetter(Population.DUCHIES)

  private val testClock: Clock = Clock.systemUTC()
  protected val idGenerator = RandomIdGenerator(testClock, Random(RANDOM_SEED))
  private val population = Population(testClock, idGenerator)

  private lateinit var eventGroupsService: T

  protected lateinit var measurementConsumersService: MeasurementConsumersCoroutineImplBase
    private set

  protected lateinit var dataProvidersService: DataProvidersCoroutineImplBase
    private set

  protected lateinit var accountsService: AccountsCoroutineImplBase
    private set

  protected lateinit var eventGroupActivitiesService: EventGroupActivitiesCoroutineImplBase
    private set

  protected abstract fun newServices(idGenerator: IdGenerator): EventGroupAndHelperServices<T>

  protected abstract suspend fun setHierarchyDetails(
    externalDataProviderId: Long,
    details: EventGroupHierarchyDetails,
  )

  /** Simulates the availability start retained by earlier versions of the delete writer. */
  protected abstract suspend fun setLegacyTombstoneStartTime(
    externalDataProviderId: Long,
    externalEventGroupId: Long,
  )

  /** The raw hierarchy fields persisted for an EventGroup. */
  protected data class StoredHierarchyRow(
    val entityPath: String?,
    val entityMetadata: Struct,
    val isLeaf: Boolean,
  )

  protected abstract suspend fun readStoredHierarchyRows(
    externalDataProviderId: Long
  ): Map<Long, StoredHierarchyRow>

  private suspend fun readStoredEntityPaths(externalDataProviderId: Long): Map<Long, String?> {
    return readStoredHierarchyRows(externalDataProviderId).mapValues { (_, row) -> row.entityPath }
  }

  @Before
  fun initServices() {
    val services = newServices(idGenerator)
    eventGroupsService = services.eventGroupsService
    measurementConsumersService = services.measurementConsumersService
    dataProvidersService = services.dataProvidersService
    accountsService = services.accountsService
    eventGroupActivitiesService = services.eventGroupActivitiesService
  }

  @Test
  fun `streamEventGroups filters latest updates with exclusive bounds`(): Unit = runBlocking {
    val group = createUpdateFilterGroups(1, null).single()
    val before = Timestamps.fromNanos(Timestamps.toNanos(group.updateTime) + 1)
    val after = Timestamps.fromNanos(Timestamps.toNanos(group.updateTime) - 1)
    val request = streamEventGroupsRequest {
      filter = filter {
        externalMeasurementConsumerId = group.externalMeasurementConsumerId
        updatedAfter = after
        updatedBefore = before
      }
    }
    assertThat(eventGroupsService.streamEventGroups(request).toList()).containsExactly(group)
    assertThat(
        eventGroupsService
          .streamEventGroups(
            request.copy { filter = filter.copy { updatedAfter = group.updateTime } }
          )
          .toList()
      )
      .isEmpty()
    assertThat(
        eventGroupsService
          .streamEventGroups(
            request.copy { filter = filter.copy { updatedBefore = group.updateTime } }
          )
          .toList()
      )
      .isEmpty()
    assertThat(
        eventGroupsService
          .streamEventGroups(
            request.copy {
              filter =
                filter.copy {
                  updatedAfter = group.updateTime
                  updatedBefore = group.updateTime
                }
            }
          )
          .toList()
      )
      .isEmpty()
  }

  @Test
  fun `streamEventGroups pages equal update times across shards and DataProviders`(): Unit =
    runBlocking {
      val first = createUpdateFilterGroups(32, null)
      val second = createUpdateFilterGroups(12, first.first().externalMeasurementConsumerId)
      createUpdateFilterGroups(4, null)
      val expected =
        (first + second).sortedWith(
          compareBy<EventGroup> { it.updateTime.seconds }
            .thenBy { it.updateTime.nanos }
            .thenBy { it.externalEventGroupId }
            .thenBy { it.externalDataProviderId }
        )
      assertThat(first.map { it.updateTime }.distinct()).hasSize(1)
      val request = streamEventGroupsRequest {
        filter = filter {
          externalMeasurementConsumerId = first.first().externalMeasurementConsumerId
        }
        orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
        limit = 3
      }
      assertThat(readUpdateTimePages(request)).containsExactlyElementsIn(expected).inOrder()
      assertThat(readUpdateTimePages(request.copy { orderBy = orderBy.copy { descending = true } }))
        .containsExactlyElementsIn(
          expected.sortedWith(
            compareByDescending<EventGroup> { it.updateTime.seconds }
              .thenByDescending { it.updateTime.nanos }
              .thenBy { it.externalEventGroupId }
              .thenBy { it.externalDataProviderId }
          )
        )
        .inOrder()
    }

  @Test
  fun `streamEventGroups pages update times within a DataProvider`(): Unit = runBlocking {
    val groups = createUpdateFilterGroups(6, null)
    createUpdateFilterGroups(2, groups.first().externalMeasurementConsumerId)
    val changed =
      eventGroupsService.updateEventGroup(
        updateEventGroupRequest {
          eventGroup = groups.first().copy { providedEventGroupId = "updated-for-ordering" }
        }
      )
    val expected = (groups.drop(1) + changed)
    val request = streamEventGroupsRequest {
      filter = filter {
        externalDataProviderId = groups.first().externalDataProviderId
        updatedAfter = Timestamps.fromSeconds(0)
      }
      orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
      limit = 2
    }
    for (scopedRequest in
      listOf(
        request,
        request.copy {
          filter =
            filter.copy {
              externalMeasurementConsumerId = groups.first().externalMeasurementConsumerId
              externalDataProviderIdIn += groups.first().externalDataProviderId
            }
        },
      )) {
      assertThat(readUpdateTimePages(scopedRequest))
        .containsExactlyElementsIn(
          expected.sortedWith(
            compareBy<EventGroup> { it.updateTime.seconds }
              .thenBy { it.updateTime.nanos }
              .thenBy { it.externalEventGroupId }
              .thenBy { it.externalDataProviderId }
          )
        )
        .inOrder()
      assertThat(
          readUpdateTimePages(scopedRequest.copy { orderBy = orderBy.copy { descending = true } })
        )
        .containsExactlyElementsIn(
          expected.sortedWith(
            compareByDescending<EventGroup> { it.updateTime.seconds }
              .thenByDescending { it.updateTime.nanos }
              .thenBy { it.externalEventGroupId }
              .thenBy { it.externalDataProviderId }
          )
        )
        .inOrder()
    }
  }

  @Test
  fun `streamEventGroups includes latest deleted state only when requested`(): Unit = runBlocking {
    val group = createUpdateFilterGroups(1, null).single()
    val deleted =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          externalDataProviderId = group.externalDataProviderId
          externalEventGroupId = group.externalEventGroupId
        }
      )
    val request = streamEventGroupsRequest {
      filter = filter {
        externalMeasurementConsumerId = group.externalMeasurementConsumerId
        updatedAfter = group.updateTime
      }
      orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
      limit = 1
    }
    assertThat(eventGroupsService.streamEventGroups(request).toList()).isEmpty()
    assertThat(
        eventGroupsService
          .streamEventGroups(request.copy { filter = filter.copy { showDeleted = true } })
          .toList()
      )
      .containsExactly(deleted)
    assertThat(deleted.state).isEqualTo(EventGroup.State.DELETED)
  }

  @Test
  fun `streamEventGroups defers updates during paging to the next time window`(): Unit =
    runBlocking {
      val groups = createUpdateFilterGroups(6, null).sortedBy { it.externalEventGroupId }
      val cutoff = Timestamps.fromNanos(Timestamps.toNanos(groups.first().updateTime) + 1)
      val request = streamEventGroupsRequest {
        filter = filter {
          externalMeasurementConsumerId = groups.first().externalMeasurementConsumerId
          updatedBefore = cutoff
        }
        orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
        limit = 2
      }
      val firstPage = eventGroupsService.streamEventGroups(request).toList()
      val changed =
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest {
            eventGroup = groups.last().copy { providedEventGroupId = "updated-during-list" }
          }
        )
      val remaining =
        readUpdateTimePages(
          request.copy { filter = filter.copy { after = updateTimeCursor(firstPage.last()) } }
        )
      assertThat(firstPage + remaining).containsExactlyElementsIn(groups.dropLast(1)).inOrder()
      assertThat(
          eventGroupsService
            .streamEventGroups(
              request.copy {
                filter =
                  filter.copy {
                    clearUpdatedBefore()
                    updatedAfter = cutoff
                  }
              }
            )
            .toList()
        )
        .containsExactly(changed)
    }

  @Test
  fun `streamEventGroups rejects invalid update bounds and missing time cursor`(): Unit =
    runBlocking {
      val invalid = com.google.protobuf.Timestamp.newBuilder().setNanos(-1).build()
      val valid = Timestamps.fromSeconds(1)
      val requests =
        listOf(
          streamEventGroupsRequest { filter = filter { updatedAfter = invalid } },
          streamEventGroupsRequest { filter = filter { updatedBefore = invalid } },
          streamEventGroupsRequest {
            filter = filter {
              updatedAfter = valid
              updatedBefore = Timestamps.fromSeconds(0)
            }
          },
          streamEventGroupsRequest {
            filter = filter {
              after =
                StreamEventGroupsRequestKt.FilterKt.after {
                  eventGroupKey = eventGroupKey {
                    externalDataProviderId = 1
                    externalEventGroupId = 1
                  }
                }
            }
            orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
          },
          streamEventGroupsRequest {
            filter = filter {
              eventGroupKeyAfter = eventGroupKey {
                externalDataProviderId = 1
                externalEventGroupId = 1
              }
            }
            orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
          },
          streamEventGroupsRequest {
            filter = filter {
              after =
                StreamEventGroupsRequestKt.FilterKt.after {
                  updateTime = invalid
                  eventGroupKey = eventGroupKey {
                    externalDataProviderId = 1
                    externalEventGroupId = 1
                  }
                }
            }
            orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
          },
        )
      for (request in requests) {
        assertThat(
            assertFailsWith<StatusRuntimeException> {
                eventGroupsService.streamEventGroups(request).toList()
              }
              .status
              .code
          )
          .isEqualTo(Status.Code.INVALID_ARGUMENT)
      }
    }

  private suspend fun createUpdateFilterGroups(count: Int, consumerId: Long?): List<EventGroup> {
    val mc =
      consumerId
        ?: population
          .createMeasurementConsumer(measurementConsumersService, accountsService)
          .externalMeasurementConsumerId
    val dp = population.createDataProvider(dataProvidersService).externalDataProviderId
    return eventGroupsService
      .batchCreateEventGroups(
        batchCreateEventGroupsRequest {
          externalDataProviderId = dp
          repeat(count) {
            requests += createEventGroupRequest {
              eventGroup = eventGroup {
                externalDataProviderId = dp
                externalMeasurementConsumerId = mc
              }
            }
          }
        }
      )
      .eventGroupsList
  }

  private fun updateTimeCursor(group: EventGroup): StreamEventGroupsRequest.Filter.After =
    StreamEventGroupsRequestKt.FilterKt.after {
      updateTime = group.updateTime
      eventGroupKey = eventGroupKey {
        externalDataProviderId = group.externalDataProviderId
        externalEventGroupId = group.externalEventGroupId
      }
    }

  private suspend fun readUpdateTimePages(request: StreamEventGroupsRequest): List<EventGroup> {
    var pageRequest = request
    return buildList {
      while (true) {
        val page = eventGroupsService.streamEventGroups(pageRequest).toList()
        if (page.isEmpty()) break
        addAll(page)
        check(size <= 100) { "Paging did not advance" }
        pageRequest =
          pageRequest.copy { filter = filter.copy { after = updateTimeCursor(page.last()) } }
      }
    }
  }

  @Test
  fun `getEventGroup throws INVALID_ARGUMENT when parent ID omitted`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.getEventGroup(
          GetEventGroupRequest.newBuilder().setExternalEventGroupId(EXTERNAL_EVENT_GROUP_ID).build()
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("external_parent_id")
  }

  @Test
  fun `getEventGroup throws NOT_FOUND when EventGroup not found`(): Unit = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.getEventGroup(
          getEventGroupRequest {
            externalDataProviderId = 404L
            externalEventGroupId = EXTERNAL_EVENT_GROUP_ID
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception.errorInfo?.metadataMap)
      .containsAtLeast(
        "external_data_provider_id",
        "404",
        "external_event_group_id",
        EXTERNAL_EVENT_GROUP_ID.toString(),
      )
  }

  @Test
  fun `deleteEventGroup fails for missing EventGroup`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.deleteEventGroup(
          deleteEventGroupRequest {
            this.externalDataProviderId = FIXED_EXTERNAL_ID
            this.externalEventGroupId = EXTERNAL_EVENT_GROUP_ID
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup")
  }

  @Test
  fun `createEventGroup fails for missing data provider`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId

    val eventGroup = eventGroup {
      externalDataProviderId = FIXED_EXTERNAL_ID
      this.externalMeasurementConsumerId = externalMeasurementConsumerId
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.createEventGroup(
          createEventGroupRequest { this.eventGroup = eventGroup }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("DataProvider not found")
  }

  @Test
  fun `createEventGroup fails for missing measurement consumer`() = runBlocking {
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup = eventGroup {
      this.externalDataProviderId = externalDataProviderId
      externalMeasurementConsumerId = FIXED_EXTERNAL_ID
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.createEventGroup(
          createEventGroupRequest { this.eventGroup = eventGroup }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception).hasMessageThat().contains("MeasurementConsumer not found")
  }

  @Test
  fun `createEventGroup returns created EventGroup`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val request = createEventGroupRequest {
      this.eventGroup = eventGroup {
        this.externalDataProviderId = externalDataProviderId
        this.externalMeasurementConsumerId = externalMeasurementConsumerId
        providedEventGroupId = PROVIDED_EVENT_GROUP_ID
        mediaTypes += MediaType.VIDEO
        details = DETAILS
      }
    }

    val response: EventGroup = eventGroupsService.createEventGroup(request)

    assertThat(response)
      .ignoringFields(
        EventGroup.EXTERNAL_EVENT_GROUP_ID_FIELD_NUMBER,
        EventGroup.CREATE_TIME_FIELD_NUMBER,
        EventGroup.UPDATE_TIME_FIELD_NUMBER,
      )
      .isEqualTo(
        request.eventGroup.copy {
          this.state = EventGroup.State.ACTIVE
          entityKey = entityKey { entityType = "campaign" }
        }
      )
    assertThat(response.externalEventGroupId).isNotEqualTo(0)
    assertThat(response.createTime.seconds).isGreaterThan(0)
    assertThat(response.updateTime).isEqualTo(response.createTime)
    assertThat(response)
      .isEqualTo(
        eventGroupsService.getEventGroup(
          getEventGroupRequest {
            this.externalDataProviderId = externalDataProviderId
            externalEventGroupId = response.externalEventGroupId
          }
        )
      )
  }

  @Test
  fun `createEventGroup returns created EventGroup with data availability interval`() =
    runBlocking {
      val measurementConsumer: MeasurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider: DataProvider = population.createDataProvider(dataProvidersService)
      val request = createEventGroupRequest {
        this.eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
          providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          mediaTypes += MediaType.VIDEO
          dataAvailabilityInterval = interval { startTime = testClock.instant().toProtoTime() }
          details = DETAILS
        }
      }

      val response: EventGroup = eventGroupsService.createEventGroup(request)

      assertThat(response.dataAvailabilityInterval)
        .isEqualTo(request.eventGroup.dataAvailabilityInterval)
      assertThat(response)
        .isEqualTo(
          eventGroupsService.getEventGroup(
            getEventGroupRequest {
              this.externalDataProviderId = response.externalDataProviderId
              externalEventGroupId = response.externalEventGroupId
            }
          )
        )
    }

  @Test
  fun `createEventGroup returns existing EventGroup for same request ID`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val request = createEventGroupRequest {
      eventGroup = eventGroup {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
      }
      requestId = "foo"
    }
    val existingEventGroup: EventGroup = eventGroupsService.createEventGroup(request)

    val response: EventGroup = eventGroupsService.createEventGroup(request)

    assertThat(response).isEqualTo(existingEventGroup)
  }

  @Test
  fun `createEventGroup creates new EventGroup for different request ID`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val request = createEventGroupRequest {
      eventGroup = eventGroup {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
      }
      requestId = "foo"
    }
    val existingEventGroup: EventGroup = eventGroupsService.createEventGroup(request)

    val response: EventGroup =
      eventGroupsService.createEventGroup(request.copy { requestId = "bar" })

    assertThat(response.externalEventGroupId).isNotEqualTo(existingEventGroup.externalEventGroupId)
  }

  @Test
  fun `batchCreateEventGroups returns created EventGroups`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
    val measurementConsumer2 =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val externalMeasurementConsumerId2 = measurementConsumer2.externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val request = batchCreateEventGroupsRequest {
      this.externalDataProviderId = externalDataProviderId
      requests += createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = externalDataProviderId
          this.externalMeasurementConsumerId = externalMeasurementConsumerId
          providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          mediaTypes += MediaType.VIDEO
          details = DETAILS
        }
      }
      requests += createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = externalDataProviderId
          this.externalMeasurementConsumerId = externalMeasurementConsumerId2
          providedEventGroupId = PROVIDED_EVENT_GROUP_ID_2
          mediaTypes += MediaType.DISPLAY
          details = DETAILS
        }
      }
    }

    val response: BatchCreateEventGroupsResponse =
      eventGroupsService.batchCreateEventGroups(request)

    assertThat(response.eventGroupsList)
      .ignoringFields(
        EventGroup.EXTERNAL_EVENT_GROUP_ID_FIELD_NUMBER,
        EventGroup.CREATE_TIME_FIELD_NUMBER,
        EventGroup.UPDATE_TIME_FIELD_NUMBER,
      )
      .containsExactly(
        request.requestsList[0].eventGroup.copy {
          this.state = EventGroup.State.ACTIVE
          entityKey = entityKey { entityType = "campaign" }
        },
        request.requestsList[1].eventGroup.copy {
          this.state = EventGroup.State.ACTIVE
          entityKey = entityKey { entityType = "campaign" }
        },
      )

    for (eventGroup in response.eventGroupsList) {
      assertThat(eventGroup.externalEventGroupId).isNotEqualTo(0)
      assertThat(eventGroup.createTime.seconds).isGreaterThan(0)
      assertThat(eventGroup.updateTime).isEqualTo(eventGroup.createTime)
      assertThat(eventGroup)
        .isEqualTo(
          eventGroupsService.getEventGroup(
            getEventGroupRequest {
              this.externalDataProviderId = externalDataProviderId
              externalEventGroupId = eventGroup.externalEventGroupId
            }
          )
        )
    }
  }

  @Test
  fun `batchCreateEventGroups throws INVALID_ARGUMENT when parent external data provider id is not set`() =
    runBlocking {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val request = batchCreateEventGroupsRequest {
        requests += createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            details = DETAILS
          }
        }
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(request)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("external_data_provider_id")
    }

  @Test
  fun `batchCreateEventGroups throws INVALID_ARGUMENT when parent and child has different external data provider id`() =
    runBlocking {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId
      val externalDataProviderId2 =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val request = batchCreateEventGroupsRequest {
        this.externalDataProviderId = externalDataProviderId2
        requests += createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            details = DETAILS
          }
        }
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(request)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("differs from that of the parent request")
    }

  @Test
  fun `batchCreateEventGroups throws INVALID_ARGUMENT when child event group is not set`() =
    runBlocking {
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val request = batchCreateEventGroupsRequest {
        this.externalDataProviderId = externalDataProviderId
        requests += CreateEventGroupRequest.getDefaultInstance()
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(request)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("not set")
    }

  @Test
  fun `batchCreateEventGroups throws INVALID_ARGUMENT when child request request id is duplicate in the batch`() =
    runBlocking {
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val request = batchCreateEventGroupsRequest {
        this.externalDataProviderId = externalDataProviderId
        requests += createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            details = DETAILS
          }
          requestId = "duplicate-id"
        }
        requests += createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID_2
            mediaTypes += MediaType.DISPLAY
            details = DETAILS
          }
          requestId = "duplicate-id"
        }
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(request)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("duplicate")
    }

  @Test
  fun `batchCreateEventGroups throws FAILED_PRECONDITION when measurement consumer is not found`() =
    runBlocking {
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val request = batchCreateEventGroupsRequest {
        this.externalDataProviderId = externalDataProviderId
        requests += createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = 123L
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            details = DETAILS
          }
        }
      }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(request)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception).hasMessageThat().contains("MeasurementConsumer not found")
    }

  @Test
  fun `batchCreateEventGroups throws NOT_FOUND when data provider is not found`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId

    val request = batchCreateEventGroupsRequest {
      this.externalDataProviderId = 123L
      requests += createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = 123L
          this.externalMeasurementConsumerId = externalMeasurementConsumerId
          providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          mediaTypes += MediaType.VIDEO
          details = DETAILS
        }
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { eventGroupsService.batchCreateEventGroups(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("DataProvider not found")
  }

  @Test
  fun `updateEventGroup fails for missing EventGroup`() = runBlocking {
    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup { this.externalEventGroupId = 1L } }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("ExternalDataProviderId unspecified")
  }

  @Test
  fun `updateEventGroup fails for missing data provider`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId

    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val createdEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )

    val modifyEventGroup = createdEventGroup.copy { this.externalDataProviderId = 1L }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup = modifyEventGroup }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup not found")
  }

  @Test
  fun `updateEventGroup fails for missing measurement consumer`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId

    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val createdEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )

    val modifyEventGroup = createdEventGroup.copy { this.externalMeasurementConsumerId = 1L }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup = modifyEventGroup }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception).hasMessageThat().contains("EventGroup invalid arguments")
  }

  @Test
  fun `updateEventGroup succeeds`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val eventGroup: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )
    val request = updateEventGroupRequest {
      this.eventGroup =
        eventGroup.copy {
          clearState()
          details = eventGroupDetails { encryptedMetadata = ByteString.copyFromUtf8("metadata") }
          dataAvailabilityInterval = interval {
            startTime = now.minus(90L, ChronoUnit.DAYS).toProtoTime()
            endTime = now.minus(3L, ChronoUnit.DAYS).toProtoTime()
          }
          mediaTypes.clear()
          mediaTypes += MediaType.DISPLAY
          mediaTypes += MediaType.OTHER
        }
    }

    val response: EventGroup = eventGroupsService.updateEventGroup(request)

    assertThat(response)
      .ignoringFields(EventGroup.UPDATE_TIME_FIELD_NUMBER)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .isEqualTo(request.eventGroup.copy { state = EventGroup.State.ACTIVE })
    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .isEqualTo(
        eventGroupsService.getEventGroup(
          getEventGroupRequest {
            this.externalDataProviderId = eventGroup.externalDataProviderId
            externalEventGroupId = eventGroup.externalEventGroupId
          }
        )
      )
  }

  @Test
  fun `updateEventGroup succeeds when clearing non-required fields`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)

    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val createdEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          }
        }
      )

    val modifyEventGroup = createdEventGroup.copy { providedEventGroupId = "" }

    val updatedEventGroup =
      eventGroupsService.updateEventGroup(updateEventGroupRequest { eventGroup = modifyEventGroup })

    assertThat(updatedEventGroup)
      .isEqualTo(
        createdEventGroup
          .toBuilder()
          .also {
            it.updateTime = updatedEventGroup.updateTime
            it.providedEventGroupId = ""
          }
          .build()
      )
  }

  @Test
  fun `batchUpdateEventGroup succeeds`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup1: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )

    val eventGroup2: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = "ProvidedEventGroupId2"
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )

    val request = batchUpdateEventGroupsRequest {
      this.externalDataProviderId = externalDataProviderId
      requests += updateEventGroupRequest {
        eventGroup =
          eventGroup1.copy {
            clearState()
            details = eventGroupDetails { encryptedMetadata = ByteString.copyFromUtf8("metadata") }
            dataAvailabilityInterval = interval {
              startTime = now.minus(90L, ChronoUnit.DAYS).toProtoTime()
              endTime = now.minus(3L, ChronoUnit.DAYS).toProtoTime()
            }
            mediaTypes.clear()
            mediaTypes += MediaType.DISPLAY
            mediaTypes += MediaType.OTHER
          }
      }
      requests += updateEventGroupRequest {
        eventGroup =
          eventGroup2.copy {
            details = eventGroupDetails { encryptedMetadata = ByteString.copyFromUtf8("metadata2") }
            dataAvailabilityInterval = interval {
              startTime = now.minus(100L, ChronoUnit.DAYS).toProtoTime()
              endTime = now.minus(4L, ChronoUnit.DAYS).toProtoTime()
            }
            mediaTypes.clear()
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
      }
    }

    val response: BatchUpdateEventGroupsResponse = eventGroupsService.batchUpdateEventGroup(request)

    assertThat(response)
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        batchUpdateEventGroupsResponse {
          eventGroups +=
            request.requestsList.first().eventGroup.copy {
              state = EventGroup.State.ACTIVE
              clearUpdateTime()
              mediaTypes.clear()
              mediaTypes += MediaType.DISPLAY
              mediaTypes += MediaType.OTHER
            }
          eventGroups +=
            request.requestsList.last().eventGroup.copy {
              clearUpdateTime()
              mediaTypes.clear()
              mediaTypes += MediaType.VIDEO
              mediaTypes += MediaType.OTHER
            }
        }
      )

    assertThat(response)
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        batchUpdateEventGroupsResponse {
          eventGroups +=
            eventGroupsService
              .getEventGroup(
                getEventGroupRequest {
                  this.externalDataProviderId = eventGroup1.externalDataProviderId
                  externalEventGroupId = eventGroup1.externalEventGroupId
                }
              )
              .copy {
                mediaTypes.clear()
                mediaTypes += MediaType.DISPLAY
                mediaTypes += MediaType.OTHER
              }

          eventGroups +=
            eventGroupsService
              .getEventGroup(
                getEventGroupRequest {
                  this.externalDataProviderId = eventGroup2.externalDataProviderId
                  externalEventGroupId = eventGroup2.externalEventGroupId
                }
              )
              .copy {
                mediaTypes.clear()
                mediaTypes += MediaType.VIDEO
                mediaTypes += MediaType.OTHER
              }
        }
      )
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for missing parent external data provider id`():
    Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup1: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            requests += updateEventGroupRequest {
              eventGroup = eventGroup1.copy { mediaTypes += MediaType.DISPLAY }
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("external_data_provider_id")
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for missing child external data provider id`():
    Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup1: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            this.externalDataProviderId = externalDataProviderId
            requests += updateEventGroupRequest {
              eventGroup = eventGroup1.copy { clearExternalDataProviderId() }
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception)
      .hasMessageThat()
      .contains("requests.0.event_group.external_data_provider_id")
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for different parent and child external data provider id`():
    Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup1: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            this.externalDataProviderId = 1
            requests += updateEventGroupRequest { eventGroup = eventGroup1 }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    assertThat(exception).hasMessageThat().contains("different")
  }

  @Test
  fun `batchUpdateEventGroup throws INVALID_ARGUMENT for missing external event group id`(): Unit =
    runBlocking {
      val externalMeasurementConsumerId =
        population
          .createMeasurementConsumer(measurementConsumersService, accountsService)
          .externalMeasurementConsumerId
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val eventGroup1: EventGroup =
        eventGroupsService.createEventGroup(
          createEventGroupRequest {
            eventGroup = eventGroup {
              this.externalDataProviderId = externalDataProviderId
              this.externalMeasurementConsumerId = externalMeasurementConsumerId
              providedEventGroupId = PROVIDED_EVENT_GROUP_ID
              mediaTypes += MediaType.VIDEO
              mediaTypes += MediaType.OTHER
            }
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchUpdateEventGroup(
            batchUpdateEventGroupsRequest {
              this.externalDataProviderId = externalDataProviderId
              requests += updateEventGroupRequest {
                eventGroup = eventGroup1.copy { clearExternalEventGroupId() }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .hasMessageThat()
        .contains("requests.0.event_group.external_event_group_id")
    }

  @Test
  fun `batchUpdateEventGroup throws NOT_FOUND for non-existent event group`(): Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup = eventGroup {
      this.externalDataProviderId = externalDataProviderId
      this.externalMeasurementConsumerId = externalMeasurementConsumerId
      externalEventGroupId = 123L
      mediaTypes += MediaType.VIDEO
      mediaTypes += MediaType.OTHER
    }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            this.externalDataProviderId = externalDataProviderId
            requests += updateEventGroupRequest {
              this.eventGroup = eventGroup.copy { mediaTypes += MediaType.DISPLAY }
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup not found")
  }

  @Test
  fun `batchUpdateEventGroup throws NOT_FOUND for deleted event group`(): Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            mediaTypes += MediaType.OTHER
          }
        }
      )

    eventGroupsService.deleteEventGroup(
      deleteEventGroupRequest {
        this.externalDataProviderId = eventGroup.externalDataProviderId
        externalEventGroupId = eventGroup.externalEventGroupId
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            this.externalDataProviderId = externalDataProviderId
            requests += updateEventGroupRequest {
              this.eventGroup = eventGroup.copy { mediaTypes += MediaType.DISPLAY }
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup state is DELETED")
  }

  @Test
  fun `batchUpdateEventGroup rejects changes to the original MeasurementConsumer`(): Unit =
    runBlocking {
      val externalMeasurementConsumerId =
        population
          .createMeasurementConsumer(measurementConsumersService, accountsService)
          .externalMeasurementConsumerId
      val externalMeasurementConsumerId2 =
        population
          .createMeasurementConsumer(measurementConsumersService, accountsService)
          .externalMeasurementConsumerId
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId

      val eventGroup: EventGroup =
        eventGroupsService.createEventGroup(
          createEventGroupRequest {
            eventGroup = eventGroup {
              this.externalDataProviderId = externalDataProviderId
              this.externalMeasurementConsumerId = externalMeasurementConsumerId
              providedEventGroupId = PROVIDED_EVENT_GROUP_ID
              mediaTypes += MediaType.VIDEO
              mediaTypes += MediaType.OTHER
            }
          }
        )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchUpdateEventGroup(
            batchUpdateEventGroupsRequest {
              this.externalDataProviderId = externalDataProviderId
              requests += updateEventGroupRequest {
                this.eventGroup =
                  eventGroup.copy {
                    mediaTypes += MediaType.DISPLAY
                    this.externalMeasurementConsumerId = externalMeasurementConsumerId2
                  }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception).hasMessageThat().contains("invalid arguments")
      assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_INVALID_ARGS")
      assertThat(exception.errorInfo?.metadataMap)
        .containsExactly(
          "original_external_measurement_consumer_id",
          externalMeasurementConsumerId.toString(),
          "provided_external_measurement_consumer_id",
          externalMeasurementConsumerId2.toString(),
        )
    }

  @Test
  fun `getEventGroup returns EventGroup by MeasurementConsumer`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val eventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )

    val response: EventGroup =
      eventGroupsService.getEventGroup(
        getEventGroupRequest {
          this.externalMeasurementConsumerId = externalMeasurementConsumerId
          externalEventGroupId = eventGroup.externalEventGroupId
        }
      )

    assertThat(response).isEqualTo(eventGroup)
  }

  @Test
  fun `streamEventGroups returns all eventGroups in order`(): Unit = runBlocking {
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val eventGroup1 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup1"
          }
        }
      )
    val eventGroup2 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup2"
          }
        }
      )
    val eventGroups =
      listOf(eventGroup1, eventGroup2)
        .sortedWith(
          compareBy<EventGroup> { it.externalDataProviderId }.thenBy { it.externalEventGroupId }
        )

    val response: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { externalDataProviderIdIn += externalDataProviderId }
          }
        )
        .toList()

    assertThat(response).containsExactlyElementsIn(eventGroups).inOrder()
  }

  @Test
  fun `streamEventGroups can get one page at a time`(): Unit = runBlocking {
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup1 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup1"
          }
        }
      )

    val eventGroup2 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup2"
          }
        }
      )

    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { externalDataProviderIdIn += externalDataProviderId }
            limit = 1
          }
        )
        .toList()

    assertThat(eventGroups).containsAnyOf(eventGroup1, eventGroup2)
    assertThat(eventGroups).hasSize(1)

    val eventGroups2: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              this.externalDataProviderId = externalDataProviderId
              after =
                StreamEventGroupsRequestKt.FilterKt.after {
                  eventGroupKey = eventGroupKey {
                    this.externalDataProviderId = eventGroups[0].externalDataProviderId
                    externalEventGroupId = eventGroups[0].externalEventGroupId
                  }
                }
            }
            limit = 1
          }
        )
        .toList()

    assertThat(eventGroups2).hasSize(1)
    assertThat(eventGroups2).containsAnyOf(eventGroup1, eventGroup2)
    assertThat(eventGroups2[0].externalEventGroupId)
      .isGreaterThan(eventGroups[0].externalEventGroupId)
  }

  @Test
  @Suppress("DEPRECATION") // The legacy cursor is still accepted by the internal API.
  fun `streamEventGroups rejects MeasurementConsumer keys in pagination cursors`() = runBlocking {
    val key = eventGroupKey {
      externalMeasurementConsumerId = 1L
      externalEventGroupId = 2L
    }
    val filters =
      listOf(
        filter { after = StreamEventGroupsRequestKt.FilterKt.after { eventGroupKey = key } } to
          "filter.after.event_group_key",
        filter { eventGroupKeyAfter = key } to "filter.event_group_key_after",
      )
    for ((cursor, fieldName) in filters) {
      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService
            .streamEventGroups(streamEventGroupsRequest { filter = cursor })
            .toList()
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.reason).isEqualTo("INVALID_FIELD_VALUE")
      assertThat(error.errorInfo?.metadataMap).containsEntry("field_name", fieldName)
    }
  }

  @Test
  fun `streamEventGroups continues DataProvider page from legacy token cursor`(): Unit =
    runBlocking {
      val externalDataProviderId =
        population.createDataProvider(dataProvidersService).externalDataProviderId
      val externalMeasurementConsumerId =
        population
          .createMeasurementConsumer(measurementConsumersService, accountsService)
          .externalMeasurementConsumerId
      val expectedEventGroups =
        (1..3)
          .map {
            eventGroupsService.createEventGroup(
              createEventGroupRequest {
                eventGroup = eventGroup {
                  this.externalDataProviderId = externalDataProviderId
                  this.externalMeasurementConsumerId = externalMeasurementConsumerId
                }
              }
            )
          }
          .sortedWith(
            compareBy<EventGroup> { it.externalDataProviderId }.thenBy { it.externalEventGroupId }
          )
      // Legacy page tokens are converted to this two-field cursor by the public API.
      val legacyPageEnd: EventGroup = expectedEventGroups.first()

      val nextPage: List<EventGroup> =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                this.externalDataProviderId = externalDataProviderId
                after =
                  StreamEventGroupsRequestKt.FilterKt.after {
                    eventGroupKey = eventGroupKey {
                      this.externalDataProviderId = legacyPageEnd.externalDataProviderId
                      externalEventGroupId = legacyPageEnd.externalEventGroupId
                    }
                  }
              }
              limit = 2
            }
          )
          .toList()

      assertThat(nextPage).containsExactlyElementsIn(expectedEventGroups.drop(1)).inOrder()
    }

  @Test
  fun `streamEventGroups continues MeasurementConsumer page from legacy token cursor`(): Unit =
    runBlocking {
      val externalMeasurementConsumerId =
        population
          .createMeasurementConsumer(measurementConsumersService, accountsService)
          .externalMeasurementConsumerId
      val externalDataProviderIds =
        listOf(
            population.createDataProvider(dataProvidersService).externalDataProviderId,
            population.createDataProvider(dataProvidersService).externalDataProviderId,
          )
          .sorted()

      suspend fun createEventGroup(externalDataProviderId: Long): EventGroup {
        return eventGroupsService.createEventGroup(
          createEventGroupRequest {
            eventGroup = eventGroup {
              this.externalDataProviderId = externalDataProviderId
              this.externalMeasurementConsumerId = externalMeasurementConsumerId
            }
          }
        )
      }

      val expectedEventGroups =
        listOf(
            createEventGroup(externalDataProviderIds[0]),
            createEventGroup(externalDataProviderIds[0]),
            createEventGroup(externalDataProviderIds[1]),
          )
          .sortedWith(
            compareBy<EventGroup> { it.externalDataProviderId }.thenBy { it.externalEventGroupId }
          )
      // Legacy page tokens are converted to this two-field cursor by the public API.
      val legacyPageEnd: EventGroup = expectedEventGroups.first()

      val nextPage: List<EventGroup> =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                this.externalMeasurementConsumerId = externalMeasurementConsumerId
                after =
                  StreamEventGroupsRequestKt.FilterKt.after {
                    eventGroupKey = eventGroupKey {
                      externalDataProviderId = legacyPageEnd.externalDataProviderId
                      externalEventGroupId = legacyPageEnd.externalEventGroupId
                    }
                  }
              }
              limit = 2
            }
          )
          .toList()

      assertThat(nextPage).containsExactlyElementsIn(expectedEventGroups.drop(1)).inOrder()
    }

  @Test
  fun `streamEventGroups respects limit`(): Unit = runBlocking {
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = externalDataProviderId
          this.externalMeasurementConsumerId =
            population
              .createMeasurementConsumer(measurementConsumersService, accountsService)
              .externalMeasurementConsumerId
          providedEventGroupId = "eventGroup1"
        }
      }
    )

    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = externalDataProviderId
          this.externalMeasurementConsumerId =
            population
              .createMeasurementConsumer(measurementConsumersService, accountsService)
              .externalMeasurementConsumerId
          providedEventGroupId = "eventGroup2"
        }
      }
    )

    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { this.externalDataProviderId = externalDataProviderId }
            limit = 1
          }
        )
        .toList()

    assertThat(eventGroups).hasSize(1)
  }

  @Test
  fun `streamEventGroups respects externalDataProviderId`(): Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val otherExternalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val expectedEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )
    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = otherExternalDataProviderId
          this.externalMeasurementConsumerId = externalMeasurementConsumerId
        }
      }
    )

    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { this.externalDataProviderId = externalDataProviderId }
          }
        )
        .toList()

    assertThat(eventGroups).containsExactly(expectedEventGroup)
  }

  @Test
  fun `streamEventGroups returns empty for missing DataProvider`(): Unit = runBlocking {
    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest { filter = filter { externalDataProviderId = 404L } }
        )
        .toList()

    assertThat(eventGroups).isEmpty()
  }

  @Test
  fun `streamEventGroups paginates MeasurementConsumer across DataProviders`(): Unit = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val otherExternalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderIds =
      listOf(
        population.createDataProvider(dataProvidersService).externalDataProviderId,
        population.createDataProvider(dataProvidersService).externalDataProviderId,
      )
    val expectedEventGroups =
      externalDataProviderIds
        .map { externalDataProviderId ->
          eventGroupsService.createEventGroup(
            createEventGroupRequest {
              eventGroup = eventGroup {
                this.externalDataProviderId = externalDataProviderId
                this.externalMeasurementConsumerId = externalMeasurementConsumerId
              }
            }
          )
        }
        .sortedWith(
          compareBy<EventGroup> { it.externalDataProviderId }.thenBy { it.externalEventGroupId }
        )
    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = externalDataProviderIds.first()
          this.externalMeasurementConsumerId = otherExternalMeasurementConsumerId
        }
      }
    )

    suspend fun streamPage(afterEventGroup: EventGroup?): List<EventGroup> {
      return eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              this.externalMeasurementConsumerId = externalMeasurementConsumerId
              if (afterEventGroup != null) {
                after =
                  StreamEventGroupsRequestKt.FilterKt.after {
                    eventGroupKey = eventGroupKey {
                      externalDataProviderId = afterEventGroup.externalDataProviderId
                      externalEventGroupId = afterEventGroup.externalEventGroupId
                    }
                  }
              }
            }
            limit = 1
          }
        )
        .toList()
    }

    val firstPage: List<EventGroup> = streamPage(afterEventGroup = null)
    val secondPage: List<EventGroup> = streamPage(firstPage.single())
    val thirdPage: List<EventGroup> = streamPage(secondPage.single())

    assertThat(firstPage + secondPage).containsExactlyElementsIn(expectedEventGroups).inOrder()
    assertThat(thirdPage).isEmpty()
  }

  @Test
  fun `streamEventGroups returns empty for missing MeasurementConsumer`(): Unit = runBlocking {
    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest { filter = filter { externalMeasurementConsumerId = 404L } }
        )
        .toList()

    assertThat(eventGroups).isEmpty()
  }

  @Test
  fun `streamEventGroups respects externalMeasurementConsumerIdIn`(): Unit = runBlocking {
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          this.externalDataProviderId = externalDataProviderId
          this.externalMeasurementConsumerId =
            population
              .createMeasurementConsumer(measurementConsumersService, accountsService)
              .externalMeasurementConsumerId
          providedEventGroupId = "eventGroup1"
        }
      }
    )

    val eventGroup2 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup2"
          }
        }
      )

    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              this.externalDataProviderId = externalDataProviderId
              this.externalMeasurementConsumerIdIn += eventGroup2.externalMeasurementConsumerId
            }
          }
        )
        .toList()

    assertThat(eventGroups).comparingExpectedFieldsOnly().containsExactly(eventGroup2)
  }

  @Test
  fun `streamEventGroups respects metadata search query on campaign name`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val measurementConsumer: MeasurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
    val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
    val eventGroups: List<EventGroup> =
      populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)

    val response =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              metadataSearchQuery = "better"
            }
          }
        )
        .toList()

    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .containsExactlyElementsIn(
        eventGroups.filter {
          it.details.metadata.adMetadata.campaignMetadata.campaignName.contains(
            "better",
            ignoreCase = true,
          )
        }
      )
  }

  @Test
  fun `streamEventGroups respects metadata search query on brand name`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val measurementConsumer: MeasurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
    val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
    val eventGroups: List<EventGroup> =
      populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)

    val response =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              metadataSearchQuery = "log"
            }
          }
        )
        .toList()

    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .containsExactlyElementsIn(
        eventGroups.filter {
          it.details.metadata.adMetadata.campaignMetadata.brandName.contains(
            "log",
            ignoreCase = true,
          )
        }
      )
  }

  @Test
  fun `streamEventGroups respects media types filter`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val measurementConsumer: MeasurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
    val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
    val eventGroups: List<EventGroup> =
      populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)

    val response =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              mediaTypesIntersect += MediaType.VIDEO
              mediaTypesIntersect += MediaType.DISPLAY
            }
          }
        )
        .toList()

    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .containsExactlyElementsIn(
        eventGroups.filter {
          it.mediaTypesList.contains(MediaType.VIDEO) ||
            it.mediaTypesList.contains(MediaType.DISPLAY)
        }
      )
  }

  @Test
  fun `streamEventGroups respects data availability interval filter`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val measurementConsumer: MeasurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
    val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
    val eventGroups: List<EventGroup> =
      populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)
    val filterRange: ClosedRange<Instant> =
      now.minus(92L, ChronoUnit.DAYS)..now.minus(59L, ChronoUnit.DAYS)

    val response =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              dataAvailabilityStartTimeOnOrAfter = filterRange.start.toProtoTime()
              dataAvailabilityEndTimeOnOrBefore = filterRange.endInclusive.toProtoTime()
            }
          }
        )
        .toList()

    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .containsExactlyElementsIn(
        eventGroups.filter {
          it.dataAvailabilityInterval.startTime.toInstant() in filterRange &&
            (it.dataAvailabilityInterval.hasEndTime() &&
              it.dataAvailabilityInterval.endTime.toInstant() in filterRange)
        }
      )
  }

  @Test
  fun `streamEventGroups respects data availability interval contains filter`(): Unit =
    runBlocking {
      val now: Instant = testClock.instant()
      val measurementConsumer: MeasurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
      val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
      val eventGroups: List<EventGroup> =
        populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)
      val filterRange: ClosedRange<Instant> =
        now.minus(92L, ChronoUnit.DAYS)..now.minus(59L, ChronoUnit.DAYS)

      val response =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
                dataAvailabilityStartTimeOnOrBefore = filterRange.start.toProtoTime()
                dataAvailabilityEndTimeOnOrAfter = filterRange.endInclusive.toProtoTime()
              }
            }
          )
          .toList()

      assertThat(response)
        .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
        .containsExactlyElementsIn(
          eventGroups.filter {
            val availabilityRange =
              it.dataAvailabilityInterval.startTime.toInstant()..<(it.dataAvailabilityInterval
                    .endTimeOrNull ?: Timestamps.MAX_VALUE)
                  .toInstant()

            filterRange in availabilityRange
          }
        )
    }

  @Test
  fun `streamEventGroups respects orderBy`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val measurementConsumer: MeasurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
    val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
    val eventGroups: List<EventGroup> =
      populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)

    val response =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            }
            orderBy = orderBy {
              field = StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
              descending = true
            }
          }
        )
        .toList()

    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .containsExactlyElementsIn(
        eventGroups.sortedWith(
          compareByDescending<EventGroup> { it.dataAvailabilityInterval.startTime.toInstant() }
            .thenBy { it.externalDataProviderId }
            .thenBy { it.externalEventGroupId }
        )
      )
      .inOrder()
  }

  @Test
  fun `streamEventGroups pages across legacy tombstones with stored availability`(): Unit =
    runBlocking {
      val dataProvider = population.createDataProvider(dataProvidersService)
      val consumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val create = createEventGroupRequest {
        eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = consumer.externalMeasurementConsumerId
          dataAvailabilityInterval = interval { startTime = Instant.EPOCH.toProtoTime() }
        }
      }
      val active = eventGroupsService.createEventGroup(create)
      val old = eventGroupsService.createEventGroup(create)
      val deleted =
        eventGroupsService.deleteEventGroup(
          deleteEventGroupRequest {
            externalDataProviderId = old.externalDataProviderId
            externalEventGroupId = old.externalEventGroupId
          }
        )
      setLegacyTombstoneStartTime(old.externalDataProviderId, old.externalEventGroupId)
      val scope = filter {
        externalDataProviderId = dataProvider.externalDataProviderId
        showDeleted = true
      }
      for (descending in listOf(false, true)) {
        val request = streamEventGroupsRequest {
          filter = scope
          orderBy = orderBy {
            field = StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
            this.descending = descending
          }
          limit = 1
        }
        var page = request
        val expected = if (descending) listOf(active, deleted) else listOf(deleted, active)
        for (expectedGroup in expected) {
          val group = eventGroupsService.streamEventGroups(page).single()
          assertThat(group).isEqualTo(expectedGroup)
          page =
            request.copy {
              filter =
                scope.copy {
                  after =
                    StreamEventGroupsRequestKt.FilterKt.after {
                      eventGroupKey = eventGroupKey {
                        externalDataProviderId = group.externalDataProviderId
                        externalEventGroupId = group.externalEventGroupId
                      }
                      if (group.dataAvailabilityInterval.hasStartTime()) {
                        dataAvailabilityStartTime = group.dataAvailabilityInterval.startTime
                      }
                    }
                }
            }
        }
        assertThat(eventGroupsService.streamEventGroups(page).toList()).isEmpty()
      }
      val filtered = streamEventGroupsRequest {
        filter = scope.copy { dataAvailabilityStartTimeOnOrAfter = Instant.EPOCH.toProtoTime() }
      }
      assertThat(eventGroupsService.streamEventGroups(filtered).toList()).containsExactly(active)
    }

  @Test
  fun `streamEventGroups returns subsequent page with orderBy`(): Unit = runBlocking {
    val now: Instant = testClock.instant()
    val measurementConsumer: MeasurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider1: DataProvider = population.createDataProvider(dataProvidersService)
    val dataProvider2: DataProvider = population.createDataProvider(dataProvidersService)
    val eventGroups: List<EventGroup> =
      populateTestEventGroups(now, measurementConsumer, dataProvider1, dataProvider2)
    val orderBy = orderBy {
      field = StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
      descending = true
    }
    val endOfPage: EventGroup =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            }
            this.orderBy = orderBy
            limit = 1
          }
        )
        .single()
    val request = streamEventGroupsRequest {
      filter = filter {
        externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
        after =
          StreamEventGroupsRequestKt.FilterKt.after {
            dataAvailabilityStartTime = endOfPage.dataAvailabilityInterval.startTime
            eventGroupKey = eventGroupKey {
              externalDataProviderId = endOfPage.externalDataProviderId
              externalEventGroupId = endOfPage.externalEventGroupId
            }
          }
      }
      this.orderBy = orderBy
    }

    val response: List<EventGroup> = eventGroupsService.streamEventGroups(request).toList()

    assertThat(response)
      .ignoringRepeatedFieldOrderOfFields(EventGroup.MEDIA_TYPES_FIELD_NUMBER)
      .containsExactlyElementsIn(
        eventGroups
          .filter {
            !(it.externalDataProviderId == endOfPage.externalDataProviderId &&
              it.externalEventGroupId == endOfPage.externalEventGroupId)
          }
          .sortedWith(
            compareByDescending<EventGroup> { it.dataAvailabilityInterval.startTime.toInstant() }
              .thenBy { it.externalDataProviderId }
              .thenBy { it.externalEventGroupId }
          )
      )
      .inOrder()
  }

  /** Populates a set of test [EventGroup]s for the same [measurementConsumer]. */
  private suspend fun populateTestEventGroups(
    now: Instant,
    measurementConsumer: MeasurementConsumer,
    dataProvider1: DataProvider,
    dataProvider2: DataProvider,
  ): List<EventGroup> {
    val eventGroup1 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider1.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            dataAvailabilityInterval = interval {
              startTime = now.minus(90L, ChronoUnit.DAYS).toProtoTime()
              endTime = now.minus(60L, ChronoUnit.DAYS).toProtoTime()
            }
            mediaTypes += MediaType.VIDEO
            details = eventGroupDetails {
              metadata = eventGroupMetadata {
                adMetadata = adMetadata {
                  campaignMetadata = campaignMetadata {
                    brandName = "Log, from Blammo!"
                    campaignName = "Better Than Bad"
                  }
                }
              }
            }
          }
        }
      )
    val eventGroup2 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup =
            eventGroup1.copy {
              externalDataProviderId = dataProvider2.externalDataProviderId
              dataAvailabilityInterval =
                dataAvailabilityInterval.copy {
                  startTime = now.minus(91L, ChronoUnit.DAYS).toProtoTime()
                  clearEndTime()
                }
              mediaTypes.clear()
              mediaTypes += MediaType.OTHER
            }
        }
      )
    val eventGroup3 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup =
            eventGroup1.copy {
              mediaTypes += MediaType.DISPLAY
              details =
                details.copy {
                  metadata =
                    metadata.copy {
                      adMetadata =
                        adMetadata.copy {
                          campaignMetadata = campaignMetadata.copy { campaignName = "It's Good" }
                        }
                    }
                }
            }
        }
      )
    val eventGroup4 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup =
            eventGroup1.copy {
              dataAvailabilityInterval =
                dataAvailabilityInterval.copy {
                  startTime = now.minus(93L, ChronoUnit.DAYS).toProtoTime()
                }
              details =
                details.copy {
                  metadata =
                    metadata.copy {
                      adMetadata =
                        adMetadata.copy {
                          campaignMetadata =
                            campaignMetadata.copy {
                              brandName = "Flod"
                              campaignName = "The most perfect cube of fat"
                            }
                        }
                    }
                }
            }
        }
      )

    return listOf(eventGroup1, eventGroup2, eventGroup3, eventGroup4)
  }

  @Test
  fun `deleteEventGroup throws NOT_FOUND for missing DataProvider`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId

    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val createdEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.deleteEventGroup(
          deleteEventGroupRequest {
            this.externalDataProviderId = 1L
            this.externalEventGroupId = createdEventGroup.externalEventGroupId
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup")
  }

  @Test
  fun `deleteEventGroup clears mutable resource data and retains the entity key`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val created =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            mediaTypes += MediaType.VIDEO
            dataAvailabilityInterval = interval {
              startTime = Instant.ofEpochSecond(100).toProtoTime()
              endTime = Instant.ofEpochSecond(200).toProtoTime()
            }
            details = DETAILS
            entityKey = ENTITY_KEY
            entityMetadata = ENTITY_METADATA
          }
        }
      )

    val deleted =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          externalDataProviderId = created.externalDataProviderId
          externalEventGroupId = created.externalEventGroupId
        }
      )

    assertThat(deleted)
      .isEqualTo(
        eventGroup {
          externalDataProviderId = created.externalDataProviderId
          externalEventGroupId = created.externalEventGroupId
          externalMeasurementConsumerId = created.externalMeasurementConsumerId
          createTime = created.createTime
          updateTime = deleted.updateTime
          entityKey = ENTITY_KEY
          state = EventGroup.State.DELETED
        }
      )
    assertThat(fetchEventGroup(created)).isEqualTo(deleted)
  }

  @Test
  fun `deleteEventGroup fails for deleted EventGroup`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId

    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val createdEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )

    val deletedEventGroup =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          this.externalDataProviderId = externalDataProviderId
          this.externalEventGroupId = createdEventGroup.externalEventGroupId
        }
      )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.deleteEventGroup(
          deleteEventGroupRequest {
            this.externalDataProviderId = deletedEventGroup.externalDataProviderId
            this.externalEventGroupId = deletedEventGroup.externalEventGroupId
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup state is DELETED")
  }

  @Test
  fun `updateEventGroup fails for deleted EventGroup`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId

    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val createdEventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )

    val deletedEventGroup =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          this.externalDataProviderId = externalDataProviderId
          this.externalEventGroupId = createdEventGroup.externalEventGroupId
        }
      )

    val modifyEventGroup =
      deletedEventGroup.copy {
        details = eventGroupDetails { encryptedMetadata = ByteString.copyFromUtf8("metadata") }
      }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup = modifyEventGroup }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(exception).hasMessageThat().contains("EventGroup state is DELETED")
  }

  @Test
  fun `getEventGroup succeeds for deleted EventGroup`() = runBlocking {
    val externalMeasurementConsumerId =
      population
        .createMeasurementConsumer(measurementConsumersService, accountsService)
        .externalMeasurementConsumerId
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId
    val eventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId = externalMeasurementConsumerId
          }
        }
      )
    val deletedEventGroup: EventGroup =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          this.externalDataProviderId = externalDataProviderId
          this.externalEventGroupId = eventGroup.externalEventGroupId
        }
      )

    val response: EventGroup =
      eventGroupsService.getEventGroup(
        getEventGroupRequest {
          this.externalDataProviderId = externalDataProviderId
          this.externalEventGroupId = eventGroup.externalEventGroupId
        }
      )

    assertThat(response).isEqualTo(deletedEventGroup)
    assertThat(response.entityKey).isEqualTo(eventGroup.entityKey)
  }

  @Test
  fun `streamEventGroups applies entity_type_in to deleted EventGroups`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val (root, parent) = createHierarchyParents(request)
      val child = eventGroupsService.createEventGroup(request)
      for (group in listOf(child, parent)) {
        eventGroupsService.deleteEventGroup(
          deleteEventGroupRequest {
            externalDataProviderId = group.externalDataProviderId
            externalEventGroupId = group.externalEventGroupId
          }
        )
      }

      val page = streamEventGroupsRequest {
        filter = filter {
          externalDataProviderId = root.externalDataProviderId
          showDeleted = true
          entityTypeIn += child.entityKey.entityType
        }
      }
      val matched = eventGroupsService.streamEventGroups(page).single()
      assertThat(matched.externalEventGroupId).isEqualTo(child.externalEventGroupId)
      assertThat(matched.state).isEqualTo(EventGroup.State.DELETED)
    }

  @Test
  fun `streamEventGroups respects show_deleted is false`(): Unit = runBlocking {
    val externalDataProviderId =
      population.createDataProvider(dataProvidersService).externalDataProviderId

    val eventGroup1 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup1"
          }
        }
      )

    val eventGroup2 =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            this.externalDataProviderId = externalDataProviderId
            this.externalMeasurementConsumerId =
              population
                .createMeasurementConsumer(measurementConsumersService, accountsService)
                .externalMeasurementConsumerId
            providedEventGroupId = "eventGroup2"
          }
        }
      )

    eventGroupsService.deleteEventGroup(
      deleteEventGroupRequest {
        this.externalDataProviderId = externalDataProviderId
        this.externalEventGroupId = eventGroup1.externalEventGroupId
      }
    )

    eventGroupsService.deleteEventGroup(
      deleteEventGroupRequest {
        this.externalDataProviderId = externalDataProviderId
        this.externalEventGroupId = eventGroup2.externalEventGroupId
      }
    )

    val eventGroups: List<EventGroup> =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              this.externalDataProviderId = externalDataProviderId
              this.showDeleted = false
            }
          }
        )
        .toList()

    assertThat(eventGroups).isEmpty()
  }

  @Test
  fun `getEventGroup respects view`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val eventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          this.eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          }
        }
      )

    eventGroupActivitiesService.batchUpdateEventGroupActivities(
      batchUpdateEventGroupActivitiesRequest {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalEventGroupId = eventGroup.externalEventGroupId
        requests += updateEventGroupActivityRequest {
          eventGroupActivity = eventGroupActivity {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalEventGroupId = eventGroup.externalEventGroupId
            date = date {
              year = 2023
              month = 1
              day = 1
            }
          }
          allowMissing = true
        }
      }
    )

    val basicResponse =
      eventGroupsService.getEventGroup(
        getEventGroupRequest {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalEventGroupId = eventGroup.externalEventGroupId
          view = EventGroup.View.BASIC
        }
      )
    assertThat(basicResponse.aggregatedActivitiesList).isEmpty()

    val summaryResponse =
      eventGroupsService.getEventGroup(
        getEventGroupRequest {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalEventGroupId = eventGroup.externalEventGroupId
          view = EventGroup.View.WITH_ACTIVITY_SUMMARY
        }
      )
    assertThat(summaryResponse.aggregatedActivitiesList).isNotEmpty()
  }

  @Test
  fun `streamEventGroups respects view`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val eventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          this.eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          }
        }
      )

    eventGroupActivitiesService.batchUpdateEventGroupActivities(
      batchUpdateEventGroupActivitiesRequest {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalEventGroupId = eventGroup.externalEventGroupId
        requests += updateEventGroupActivityRequest {
          eventGroupActivity = eventGroupActivity {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalEventGroupId = eventGroup.externalEventGroupId
            date = date {
              year = 2023
              month = 1
              day = 1
            }
          }
          allowMissing = true
        }
      }
    )

    val basicResponse =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { externalDataProviderIdIn += dataProvider.externalDataProviderId }
            view = EventGroup.View.BASIC
          }
        )
        .single()
    assertThat(basicResponse.aggregatedActivitiesList).isEmpty()

    val summaryResponse =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { externalDataProviderIdIn += dataProvider.externalDataProviderId }
            view = EventGroup.View.WITH_ACTIVITY_SUMMARY
          }
        )
        .single()
    assertThat(summaryResponse.aggregatedActivitiesList).isNotEmpty()

    val indexedSummaryResponse =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter { externalDataProviderId = dataProvider.externalDataProviderId }
            view = EventGroup.View.WITH_ACTIVITY_SUMMARY
          }
        )
        .single()
    assertThat(indexedSummaryResponse).isEqualTo(summaryResponse)
  }

  @Test
  fun `streamEventGroups respects activity_contains filter`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val eventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          this.eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          }
        }
      )

    val date1 = date {
      year = 2023
      month = 1
      day = 1
    }
    val date2 = date {
      year = 2023
      month = 1
      day = 2
    }

    eventGroupActivitiesService.batchUpdateEventGroupActivities(
      batchUpdateEventGroupActivitiesRequest {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalEventGroupId = eventGroup.externalEventGroupId
        requests += updateEventGroupActivityRequest {
          eventGroupActivity = eventGroupActivity {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalEventGroupId = eventGroup.externalEventGroupId
            date = date1
          }
          allowMissing = true
        }
      }
    )
    eventGroupActivitiesService.batchUpdateEventGroupActivities(
      batchUpdateEventGroupActivitiesRequest {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalEventGroupId = eventGroup.externalEventGroupId
        requests += updateEventGroupActivityRequest {
          eventGroupActivity = eventGroupActivity {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalEventGroupId = eventGroup.externalEventGroupId
            date = date2
          }
          allowMissing = true
        }
      }
    )

    val responseMatch =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalDataProviderIdIn += dataProvider.externalDataProviderId
              activityContains = dateInterval {
                startDate = date1
                endDate = date2
              }
            }
          }
        )
        .toList()
    assertThat(responseMatch).containsExactly(eventGroup)

    val responseNoMatch =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalDataProviderIdIn += dataProvider.externalDataProviderId
              activityContains = dateInterval {
                startDate = date1
                endDate = date {
                  year = 2023
                  month = 1
                  day = 3
                }
              }
            }
          }
        )
        .toList()
    assertThat(responseNoMatch).isEmpty()
  }

  @Test
  fun `streamEventGroups throws INVALID_ARGUMENT when activity_contains start_date is invalid`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                activityContains = dateInterval {
                  startDate = date {
                    year = 2023
                    month = 2
                    day = 30 // Invalid date
                  }
                  endDate = date {
                    year = 2023
                    month = 3
                    day = 1
                  }
                }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("filter.activity_contains.start_date")
    }

  @Test
  fun `streamEventGroups throws INVALID_ARGUMENT when activity_contains end_date is invalid`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                activityContains = dateInterval {
                  startDate = date {
                    year = 2023
                    month = 1
                    day = 1
                  }
                  endDate = date {
                    year = 2023
                    month = 13 // Invalid Month
                    day = 30
                  }
                }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("filter.activity_contains.end_date")
    }

  @Test
  fun `streamEventGroups throws INVALID_ARGUMENT when activity_contains start_date is after end_date`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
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
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception)
        .hasMessageThat()
        .contains("start_date must be before or equal to end_date")
    }

  @Test
  fun `streamEventGroups throws INVALID_ARGUMENT when activity_contains start_date year is missing`() =
    runBlocking {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                activityContains = dateInterval {
                  startDate = date {
                    // year missing
                    month = 1
                    day = 1
                  }
                  endDate = date {
                    year = 2023
                    month = 1
                    day = 2
                  }
                }
              }
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception).hasMessageThat().contains("filter.activity_contains.start_date")
    }

  @Test
  fun `createEventGroup with entity_key and entity_metadata round-trips through Get`() =
    runBlocking {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider = population.createDataProvider(dataProvidersService)
      val request = createEventGroupRequest {
        eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
          providedEventGroupId = PROVIDED_EVENT_GROUP_ID
          details = DETAILS
          entityKey = ENTITY_KEY
          entityMetadata = ENTITY_METADATA
        }
      }

      val created: EventGroup = eventGroupsService.createEventGroup(request)
      assertThat(created.entityKey).isEqualTo(ENTITY_KEY)
      assertThat(created.entityMetadata).isEqualTo(ENTITY_METADATA)
      assertThat(created.effectiveEntityMetadata).isEqualTo(ENTITY_METADATA)

      val fetched: EventGroup =
        eventGroupsService.getEventGroup(
          getEventGroupRequest {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalEventGroupId = created.externalEventGroupId
          }
        )
      assertThat(fetched.entityKey).isEqualTo(ENTITY_KEY)
      assertThat(fetched.entityMetadata).isEqualTo(ENTITY_METADATA)
      assertThat(fetched.effectiveEntityMetadata).isEqualTo(ENTITY_METADATA)
    }

  @Test
  fun `flat EventGroup preserves effective metadata presence until deletion`() =
    runBlocking<Unit> {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider = population.createDataProvider(dataProvidersService)
      val emptyMetadata = Struct.getDefaultInstance()
      val created =
        eventGroupsService.createEventGroup(
          createEventGroupRequest {
            eventGroup = eventGroup {
              externalDataProviderId = dataProvider.externalDataProviderId
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              entityMetadata = emptyMetadata
            }
          }
        )
      for (result in listOf(created, fetchEventGroup(created))) {
        assertThat(result.hasEffectiveEntityMetadata()).isTrue()
        assertThat(result.effectiveEntityMetadata).isEqualTo(emptyMetadata)
      }

      val cleared =
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup = created.copy { clearEntityMetadata() } }
        )
      for (result in listOf(cleared, fetchEventGroup(cleared))) {
        assertThat(result.hasEffectiveEntityMetadata()).isFalse()
      }

      val updated =
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup = cleared.copy { entityMetadata = ENTITY_METADATA } }
        )
      val deleted =
        eventGroupsService.deleteEventGroup(
          deleteEventGroupRequest {
            externalDataProviderId = updated.externalDataProviderId
            externalEventGroupId = updated.externalEventGroupId
          }
        )
      assertThat(updated.effectiveEntityMetadata).isEqualTo(ENTITY_METADATA)
      for (result in listOf(deleted, fetchEventGroup(deleted))) {
        assertThat(result.hasEffectiveEntityMetadata()).isFalse()
      }
    }

  @Test
  fun `createEventGroup stores the supplied hierarchy path with explicitly created parents`() =
    runBlocking {
      val request = newHierarchicalCreateRequest()
      val externalDataProviderId = request.eventGroup.externalDataProviderId
      val (root, parent) = createHierarchyParents(request)

      val leaf = eventGroupsService.createEventGroup(request)

      assertThat(root.entityPathList).containsExactly(request.eventGroup.entityPathList.first())
      assertThat(leaf.entityPathList)
        .containsExactlyElementsIn(request.eventGroup.entityPathList)
        .inOrder()
      assertThat(readStoredEntityPaths(externalDataProviderId))
        .containsExactly(
          root.externalEventGroupId,
          "campaign/X/",
          parent.externalEventGroupId,
          "campaign/X/line-item/L1/",
          leaf.externalEventGroupId,
          "campaign/X/line-item/L1/creative/C1/",
        )
      assertThat(fetchEventGroup(leaf).entityPathList)
        .containsExactlyElementsIn(request.eventGroup.entityPathList)
        .inOrder()
    }

  @Test
  fun `createEventGroup rejects writes to a pending level until activation`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val providerId = request.eventGroup.externalDataProviderId
      val pathlessGroup =
        createPathlessEventGroup(request.withCreativePath("X", "L1", "pathlessGroup"))
      configureHierarchy(providerId, creativeState = EventGroupHierarchyDetails.Level.State.PENDING)
      val parent = createHierarchyParents(request).last()

      assertThat(fetchEventGroup(pathlessGroup).entityPathList).isEmpty()
      assertThat(fetchEventGroup(parent).hasChildren).isFalse()
      val pathless = request.copy { eventGroup = eventGroup.copy { entityPath.clear() } }
      for (write in listOf(pathless, request)) {
        val error =
          assertFailsWith<StatusRuntimeException> { eventGroupsService.createEventGroup(write) }
        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(error.errorInfo?.reason).isEqualTo("EVENT_GROUP_HIERARCHY_LEVEL_STATE_INVALID")
        assertThat(error.errorInfo?.metadataMap).containsEntry("entity_type", "creative")
      }

      configureHierarchy(providerId)
      val created = eventGroupsService.createEventGroup(request)
      assertThat(created.externalParentEventGroupId).isEqualTo(parent.externalEventGroupId)
      assertThat(fetchEventGroup(pathlessGroup).externalParentEventGroupId)
        .isEqualTo(parent.externalEventGroupId)
    }

  @Test
  fun `createEventGroup blocks the default campaign and later levels when the root state is unset`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val providerId = request.eventGroup.externalDataProviderId
      val campaign = request.hierarchyParents().first()
      createPathlessEventGroup(campaign)
      configureHierarchy(
        providerId,
        campaignState = EventGroupHierarchyDetails.Level.State.STATE_UNSPECIFIED,
      )

      val unkeyed =
        campaign.copy {
          eventGroup =
            eventGroup.copy {
              clearEntityKey()
              entityPath.clear()
            }
        }
      val newLineItem = request.withCreativePath("X", "L2", "C2").hierarchyParents().last()
      for (write in listOf(unkeyed, newLineItem)) {
        val error =
          assertFailsWith<StatusRuntimeException> { eventGroupsService.createEventGroup(write) }
        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      }
    }

  @Test
  fun `updateEventGroup and deleteEventGroup reject a pathless EventGroup at a pending level`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val pathlessGroup = createPathlessEventGroup(request)
      configureHierarchy(
        pathlessGroup.externalDataProviderId,
        creativeState = EventGroupHierarchyDetails.Level.State.PENDING,
      )
      val before = fetchEventGroup(pathlessGroup)

      val update =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.updateEventGroup(
            updateEventGroupRequest { eventGroup = pathlessGroup.copy { clearEntityKey() } }
          )
        }
      val delete =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.deleteEventGroup(
            deleteEventGroupRequest {
              externalDataProviderId = pathlessGroup.externalDataProviderId
              externalEventGroupId = pathlessGroup.externalEventGroupId
            }
          )
        }
      assertThat(update.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(delete.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(fetchEventGroup(pathlessGroup)).isEqualTo(before)
    }

  @Test
  fun `batch writes roll back changes to active levels when a later member is pending`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val pathlessGroup =
        createPathlessEventGroup(request.withCreativePath("X", "L1", "pathlessGroup"))
      configureHierarchy(
        pathlessGroup.externalDataProviderId,
        creativeState = EventGroupHierarchyDetails.Level.State.PENDING,
      )
      val root = createHierarchyParents(request).first()
      val rootBefore = fetchEventGroup(root)
      val pathsBefore = readStoredEntityPaths(pathlessGroup.externalDataProviderId)
      val sibling = request.withCreativePath("X", "L2", "C2").hierarchyParents().last()

      val createError =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(hierarchyBatch(sibling, request))
        }
      val updateError =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchUpdateEventGroup(
            batchUpdateEventGroupsRequest {
              externalDataProviderId = pathlessGroup.externalDataProviderId
              requests += updateEventGroupRequest {
                eventGroup = rootBefore.copy { providedEventGroupId = "changed" }
              }
              requests += updateEventGroupRequest { eventGroup = pathlessGroup }
            }
          )
        }

      assertThat(createError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(updateError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(readStoredEntityPaths(pathlessGroup.externalDataProviderId))
        .containsExactlyEntriesIn(pathsBefore)
      assertThat(fetchEventGroup(root)).isEqualTo(rootBefore)
    }

  @Test
  fun `createEventGroup requires the configured path at an active level`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val error =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.createEventGroup(
          request.copy { eventGroup = eventGroup.copy { entityPath.clear() } }
        )
      }
    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(error.errorInfo?.reason).isEqualTo("EVENT_GROUP_INVALID_ARGS")
    assertThat(error.errorInfo?.metadataMap).containsEntry("field_name", "event_group.entity_path")
  }

  @Test
  fun `streamEventGroups rejects malformed hierarchy filters with field details`() = runBlocking {
    val parent = eventGroupKey { externalEventGroupId = 123L }
    val filters =
      listOf(
        filter {
          entityPathStartsWith += entityKey {
            entityType = "campaign"
            entityId = "bad/id"
          }
        } to "filter.entity_path_starts_with",
        filter { parentEventGroupIn += parent.copy { externalDataProviderId = 0L } } to
          "filter.parent_event_group_in[0].external_data_provider_id",
        filter { parentEventGroupIn += parent.copy { externalMeasurementConsumerId = 0L } } to
          "filter.parent_event_group_in[0].external_measurement_consumer_id",
      )
    for ((invalidFilter, fieldName) in filters) {
      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService
            .streamEventGroups(streamEventGroupsRequest { filter = invalidFilter })
            .toList()
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.reason).isEqualTo("INVALID_FIELD_VALUE")
      assertThat(error.errorInfo?.metadataMap).containsEntry("field_name", fieldName)
    }
  }

  @Test
  fun `streamEventGroups identifies missing fields in indexed parent keys`() = runBlocking {
    val incompleteKeys =
      listOf(
        eventGroupKey { externalEventGroupId = 123L } to "external_parent_id",
        eventGroupKey { externalDataProviderId = 456L } to "external_event_group_id",
      )
    for ((key, fieldName) in incompleteKeys) {
      val request = streamEventGroupsRequest {
        filter = filter {
          parentEventGroupIn += eventGroupKey {
            externalDataProviderId = 1L
            externalEventGroupId = 2L
          }
          parentEventGroupIn += eventGroupKey {
            externalMeasurementConsumerId = 3L
            externalEventGroupId = 4L
          }
          parentEventGroupIn += key
        }
      }
      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.streamEventGroups(request).toList()
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.reason).isEqualTo("REQUIRED_FIELD_NOT_SET")
      assertThat(error.errorInfo?.metadataMap)
        .containsEntry("field_name", "filter.parent_event_group_in[2].$fieldName")
    }
  }

  @Test
  fun `createEventGroup rejects a path ending in the wrong key`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val path = request.eventGroup.entityPathList
    val wrongFinalKey = path.last().copy { entityId = "wrong-creative" }

    for (invalidPath in listOf(path.reversed(), path.dropLast(1) + wrongFinalKey)) {
      val invalidRequest =
        request.copy {
          eventGroup =
            eventGroup.copy {
              entityPath.clear()
              entityPath += invalidPath
            }
        }
      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.createEventGroup(invalidRequest)
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_path")
    }
    assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId)).isEmpty()
  }

  @Test
  fun `createEventGroup rejects a leaf missing an intermediate metadata ID`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val invalidRequest =
      request.copy {
        eventGroup =
          eventGroup.copy { entityMetadata = entityMetadata.copy { fields.remove("line_item_id") } }
      }

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.createEventGroup(invalidRequest)
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("field_name", "event_group.entity_metadata")
    assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId)).isEmpty()
  }

  @Test
  fun `createEventGroup rejects a metadata ID that disagrees with the supplied path`() =
    runBlocking {
      val request = newHierarchicalCreateRequest()
      val invalidRequest =
        request.copy {
          eventGroup =
            eventGroup.copy {
              entityMetadata =
                entityMetadata.copy {
                  fields["creative_id"] = value { stringValue = "another-creative" }
                }
            }
        }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.createEventGroup(invalidRequest)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_metadata")
      assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId)).isEmpty()
    }

  @Test
  fun `createEventGroup accepts an indexed hierarchy key at the size limit`() = runBlocking {
    val request = newIndexedHierarchyRequest(creativeIdLength = 2129)
    createHierarchyParents(request)

    val created = eventGroupsService.createEventGroup(request)

    assertThat(created.entityKey).isEqualTo(request.eventGroup.entityKey)
    assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId)).hasSize(3)
  }

  @Test
  fun `createEventGroup rejects an oversized indexed hierarchy path before writing`() =
    runBlocking {
      val request = newIndexedHierarchyRequest(creativeIdLength = 2130)

      val exception =
        assertFailsWith<StatusRuntimeException> { eventGroupsService.createEventGroup(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.status.description).contains("Spanner index key")
      assertThat(exception.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_path")
      assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId)).isEmpty()
    }

  private suspend fun newIndexedHierarchyRequest(creativeIdLength: Int): CreateEventGroupRequest {
    // Fixed-width key columns and the repeated entity type add 32 bytes to the leaf path.
    return newHierarchicalCreateRequest()
      .withCreativePath(
        campaignId = "a".repeat(3000),
        lineItemId = "b".repeat(3000),
        creativeId = "c".repeat(creativeIdLength),
        campaignName = "Campaign X",
      )
  }

  @Test
  fun `createEventGroup rejects a missing hierarchy parent without creating it`() = runBlocking {
    val request = newHierarchicalCreateRequest()

    val exception =
      assertFailsWith<StatusRuntimeException> { eventGroupsService.createEventGroup(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_NOT_FOUND")
    assertThat(exception.errorInfo?.metadataMap)
      .containsEntry("entity_path", "campaign/X/line-item/L1/")
    assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId)).isEmpty()
  }

  @Test
  fun `createEventGroup rejects a deleted hierarchy parent`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val (_, parent) = createHierarchyParents(request)
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          externalDataProviderId = parent.externalDataProviderId
          externalEventGroupId = parent.externalEventGroupId
        }
      )
      val storedPaths = readStoredEntityPaths(parent.externalDataProviderId)

      val exception =
        assertFailsWith<StatusRuntimeException> { eventGroupsService.createEventGroup(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(readStoredEntityPaths(parent.externalDataProviderId))
        .containsExactlyEntriesIn(storedPaths)
    }

  @Test
  fun `createEventGroup rejects a parent at a different path or for another consumer`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val otherConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      createHierarchyParents(
        request.withCreativePath(campaignId = "X2", lineItemId = "L1", creativeId = "C1")
      )
      createHierarchyParents(
        request.copy {
          eventGroup =
            eventGroup.copy {
              externalMeasurementConsumerId = otherConsumer.externalMeasurementConsumerId
            }
        }
      )
      val storedPaths = readStoredEntityPaths(request.eventGroup.externalDataProviderId)

      val exception =
        assertFailsWith<StatusRuntimeException> { eventGroupsService.createEventGroup(request) }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId))
        .containsExactlyEntriesIn(storedPaths)
    }

  @Test
  fun `createEventGroup accepts a parent with a derived path`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val (root, parent) =
        request.hierarchyParents().map { parentRequest ->
          eventGroupsService.createEventGroup(
            parentRequest.copy {
              eventGroup =
                eventGroup.copy {
                  entityPath.clear()
                  mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY, MediaType.OTHER)
                }
            }
          )
        }
      val pathlessSibling =
        eventGroupsService.createEventGroup(
          request.withCreativePath("X", "L1", "pathlessGroup").copy {
            eventGroup =
              eventGroup.copy {
                entityPath.clear()
                mediaTypes.clear()
                mediaTypes += MediaType.DISPLAY
              }
          }
        )
      configureHierarchy(request.eventGroup.externalDataProviderId)

      val leaf = eventGroupsService.createEventGroup(request)

      assertThat(leaf.entityPathList)
        .containsExactlyElementsIn(request.eventGroup.entityPathList)
        .inOrder()
      assertThat(readStoredEntityPaths(request.eventGroup.externalDataProviderId))
        .containsExactly(
          root.externalEventGroupId,
          null,
          parent.externalEventGroupId,
          null,
          pathlessSibling.externalEventGroupId,
          null,
          leaf.externalEventGroupId,
          "campaign/X/line-item/L1/creative/C1/",
        )
      for (ancestor in listOf(root, parent)) {
        assertThat(fetchEventGroup(ancestor).mediaTypesList)
          .containsExactly(MediaType.VIDEO, MediaType.DISPLAY, MediaType.OTHER)
      }
    }

  @Test
  fun `createEventGroup preserves existing ancestor coverage and metadata`() = runBlocking {
    val firstRequest =
      newHierarchicalCreateRequest().copy {
        requestId = "first-creative"
        eventGroup =
          eventGroup.copy {
            dataAvailabilityInterval = interval {
              startTime = Instant.ofEpochSecond(100).toProtoTime()
              endTime = Instant.ofEpochSecond(200).toProtoTime()
            }
          }
      }
    val (root, parent) =
      createHierarchyParents(firstRequest) {
        it.withCoverage(listOf(MediaType.VIDEO, MediaType.DISPLAY, MediaType.OTHER), start = 10)
      }
    val first = eventGroupsService.createEventGroup(firstRequest)
    val secondRequest =
      firstRequest
        .withCreativePath(
          campaignId = "X",
          lineItemId = "L1",
          creativeId = "C2",
          campaignName = "Local campaign fallback",
        )
        .copy {
          requestId = "second-creative"
          eventGroup =
            eventGroup.copy {
              mediaTypes.clear()
              mediaTypes += MediaType.DISPLAY
              dataAvailabilityInterval = interval {
                startTime = Instant.ofEpochSecond(50).toProtoTime()
              }
            }
        }

    val second = eventGroupsService.createEventGroup(secondRequest)

    for (ancestor in listOf(root, parent)) {
      val current = fetchEventGroup(ancestor)
      assertThat(current.mediaTypesList).containsExactlyElementsIn(ancestor.mediaTypesList)
      assertThat(current.dataAvailabilityInterval).isEqualTo(ancestor.dataAvailabilityInterval)
      assertThat(current.entityMetadata).isEqualTo(ancestor.entityMetadata)
    }
    val storedRows = readStoredHierarchyRows(root.externalDataProviderId)
    assertThat(storedRows.getValue(root.externalEventGroupId).isLeaf).isFalse()
    assertThat(storedRows.getValue(parent.externalEventGroupId).isLeaf).isFalse()
    val storedLeaf = storedRows.getValue(second.externalEventGroupId)
    assertThat(storedLeaf.isLeaf).isTrue()
    assertThat(storedLeaf.entityMetadata).isEqualTo(secondRequest.eventGroup.entityMetadata)
    assertThat(eventGroupsService.createEventGroup(firstRequest)).isEqualTo(first)
  }

  @Test
  fun `createEventGroup stores child coverage independently of its ancestors`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val (rootRequest, parentRequest) = request.hierarchyParents()
    val root =
      eventGroupsService.createEventGroup(
        rootRequest.copy {
          eventGroup = eventGroup.withCoverage(listOf(MediaType.VIDEO), start = 100, end = 200)
        }
      )
    val parent = eventGroupsService.createEventGroup(parentRequest)
    val child = request.eventGroup.withCoverage(listOf(MediaType.DISPLAY), start = 50)

    val created = eventGroupsService.createEventGroup(request.copy { eventGroup = child })

    val storedChild = fetchEventGroup(created)
    assertThat(storedChild.mediaTypesList).containsExactly(MediaType.DISPLAY)
    assertThat(storedChild.dataAvailabilityInterval).isEqualTo(child.dataAvailabilityInterval)
    val storedRoot = fetchEventGroup(root)
    assertThat(storedRoot.mediaTypesList).containsExactly(MediaType.VIDEO)
    assertThat(storedRoot.dataAvailabilityInterval).isEqualTo(root.dataAvailabilityInterval)
    val storedParent = fetchEventGroup(parent)
    assertThat(storedParent.mediaTypesList).isEmpty()
    assertThat(storedParent.hasDataAvailabilityInterval()).isFalse()
  }

  @Test
  fun `get and list return an ancestor rename only in effective entity metadata`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val root = createHierarchyParents(request).first()
      val childRequest =
        request.withCreativePath("X", "L1", "C1", campaignName = "Local campaign fallback")
      val rawMetadata = childRequest.eventGroup.entityMetadata

      val child = eventGroupsService.createEventGroup(childRequest)

      assertThat(child.entityMetadata).isEqualTo(rawMetadata)
      assertThat(child.effectiveEntityMetadata)
        .isEqualTo(
          rawMetadata.copy {
            fields["campaign_name"] = root.entityMetadata.getFieldsOrThrow("campaign_name")
          }
        )

      val renamed = value { stringValue = "Renamed campaign" }
      eventGroupsService.updateEventGroup(
        updateEventGroupRequest {
          eventGroup =
            root.copy { entityMetadata = entityMetadata.copy { fields["campaign_name"] = renamed } }
        }
      )

      val expectedEffectiveMetadata = rawMetadata.copy { fields["campaign_name"] = renamed }
      val fetched = fetchEventGroup(child)
      assertThat(fetched.entityMetadata).isEqualTo(rawMetadata)
      assertThat(fetched.effectiveEntityMetadata).isEqualTo(expectedEffectiveMetadata)

      val listed =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                externalDataProviderId = child.externalDataProviderId
                entityTypeIn += "creative"
              }
            }
          )
          .single()
      assertThat(listed.entityMetadata).isEqualTo(rawMetadata)
      assertThat(listed.effectiveEntityMetadata).isEqualTo(expectedEffectiveMetadata)
    }

  @Test
  fun `streamEventGroups preserves order and inherited metadata across a large page`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      createHierarchyParents(request)
      createHierarchyParents(request.withCreativePath("Y", "L2", "other"))
      val batch = batchCreateEventGroupsRequest {
        externalDataProviderId = request.eventGroup.externalDataProviderId
        repeat(51) {
          requests += request.withCreativePath("X", "L1", "X$it", campaignName = "local")
          requests += request.withCreativePath("Y", "L2", "Y$it", campaignName = "local")
        }
      }
      val expected =
        eventGroupsService.batchCreateEventGroups(batch).eventGroupsList.sortedBy {
          it.externalEventGroupId
        }
      val page = streamEventGroupsRequest {
        filter = filter {
          externalDataProviderId = batch.externalDataProviderId
          entityTypeIn += "creative"
        }
        limit = 101
      }

      assertThat(eventGroupsService.streamEventGroups(page).toList())
        .containsExactlyElementsIn(expected.take(page.limit))
        .inOrder()
      assertThat(eventGroupsService.streamEventGroups(page.copy { clearLimit() }).toList())
        .containsExactlyElementsIn(expected)
        .inOrder()
    }

  @Test
  fun `streamEventGroups returns hierarchy details when relatives are outside the result`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest().withCreativePath("123", "456", "789")
      val (root, parent) = createHierarchyParents(request)
      eventGroupsService.createEventGroup(request)

      val expected = fetchEventGroup(parent)
      assertThat(expected.externalParentEventGroupId).isEqualTo(root.externalEventGroupId)
      assertThat(expected.hasChildren).isTrue()
      assertThat(expected.entityMetadata.fieldsMap).doesNotContainKey("campaign_name")
      assertThat(expected.effectiveEntityMetadata.getFieldsOrThrow("campaign_name"))
        .isEqualTo(root.entityMetadata.getFieldsOrThrow("campaign_name"))

      val byType = filter {
        externalMeasurementConsumerId = parent.externalMeasurementConsumerId
        entityTypeIn += parent.entityKey.entityType
      }
      val byPath = byType.copy { entityPathStartsWith += root.entityPathList }
      for (scope in listOf(byType, byPath)) {
        val stream = streamEventGroupsRequest { filter = scope }
        assertThat(eventGroupsService.streamEventGroups(stream).single()).isEqualTo(expected)
      }
    }

  @Test
  fun `getEventGroup falls back to local metadata when an ACTIVE owner omits a key`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val (root, parent) = request.hierarchyParents()
      eventGroupsService.createEventGroup(
        root.copy {
          eventGroup =
            eventGroup.copy {
              entityMetadata = entityMetadata.copy { fields.remove("campaign_name") }
            }
        }
      )
      eventGroupsService.createEventGroup(parent)
      val child = eventGroupsService.createEventGroup(request)

      val fetched = fetchEventGroup(child)

      assertThat(fetched.entityMetadata).isEqualTo(request.eventGroup.entityMetadata)
      assertThat(fetched.effectiveEntityMetadata).isEqualTo(fetched.entityMetadata)
    }

  @Test
  fun `batchUpdateEventGroup resolves effective metadata from the updated owner`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val root = createHierarchyParents(request).first()
      val child = eventGroupsService.createEventGroup(request)
      val currentRoot = fetchEventGroup(root)
      val childMetadata =
        child.entityMetadata.copy {
          fields["campaign_name"] = value { stringValue = "Batch child fallback" }
        }
      val ownerName = value { stringValue = "Batch campaign rename" }

      val response =
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            externalDataProviderId = root.externalDataProviderId
            requests += updateEventGroupRequest {
              eventGroup = child.copy { entityMetadata = childMetadata }
            }
            requests += updateEventGroupRequest {
              eventGroup =
                currentRoot.copy {
                  entityMetadata = entityMetadata.copy { fields["campaign_name"] = ownerName }
                }
            }
          }
        )

      val updatedChild = response.eventGroupsList.first()
      assertThat(updatedChild.externalEventGroupId).isEqualTo(child.externalEventGroupId)
      assertThat(updatedChild.entityMetadata).isEqualTo(childMetadata)
      assertThat(updatedChild.effectiveEntityMetadata)
        .isEqualTo(childMetadata.copy { fields["campaign_name"] = ownerName })
    }

  @Test
  fun `batchUpdateEventGroup returns each update's metadata for a repeated unkeyed EventGroup`() =
    runBlocking<Unit> { assertRepeatedUpdateMetadata(createUpdateFilterGroups(1, null).single()) }

  @Test
  fun `batchUpdateEventGroup returns each update's metadata for a repeated keyed EventGroup`() =
    runBlocking<Unit> {
      val root = newHierarchicalCreateRequest().hierarchyParents().first()
      assertRepeatedUpdateMetadata(eventGroupsService.createEventGroup(root))
    }

  private suspend fun assertRepeatedUpdateMetadata(group: EventGroup) {
    val metadata =
      listOf("first", "second").map { name ->
        group.entityMetadata.copy { fields["campaign_name"] = value { stringValue = name } }
      }
    val response =
      eventGroupsService.batchUpdateEventGroup(
        batchUpdateEventGroupsRequest {
          externalDataProviderId = group.externalDataProviderId
          requests +=
            metadata.map { update ->
              updateEventGroupRequest { eventGroup = group.copy { entityMetadata = update } }
            }
        }
      )
    assertThat(response.eventGroupsList.map { it.entityMetadata })
      .containsExactlyElementsIn(metadata)
      .inOrder()
    assertThat(response.eventGroupsList.map { it.effectiveEntityMetadata })
      .containsExactlyElementsIn(metadata)
      .inOrder()
  }

  @Test
  fun `updateEventGroup preserves an omitted hierarchy path when editing metadata`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      createHierarchyParents(request)
      val created = eventGroupsService.createEventGroup(request)
      val metadata =
        created.entityMetadata.copy {
          fields["creative_name"] = value { stringValue = "Renamed creative" }
        }

      val updated =
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest {
            eventGroup =
              created.copy {
                entityPath.clear()
                entityMetadata = metadata
              }
          }
        )

      assertThat(updated.entityKey).isEqualTo(created.entityKey)
      assertThat(updated.entityPathList).containsExactlyElementsIn(created.entityPathList).inOrder()
      assertThat(updated.entityMetadata).isEqualTo(metadata)
      assertThat(fetchEventGroup(created).entityMetadata).isEqualTo(metadata)
    }

  @Test
  fun `updateEventGroup accepts child coverage outside its parent`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val (_, parent) =
      createHierarchyParents(request) { it.withCoverage(listOf(MediaType.VIDEO), start = 100) }
    val child = eventGroupsService.createEventGroup(request)
    val replacement = child.withCoverage(listOf(MediaType.DISPLAY), start = 50)

    eventGroupsService.updateEventGroup(updateEventGroupRequest { eventGroup = replacement })

    val storedChild = fetchEventGroup(child)
    assertThat(storedChild.mediaTypesList).containsExactly(MediaType.DISPLAY)
    assertThat(storedChild.dataAvailabilityInterval).isEqualTo(replacement.dataAvailabilityInterval)
    val storedParent = fetchEventGroup(parent)
    assertThat(storedParent.mediaTypesList).containsExactly(MediaType.VIDEO)
    assertThat(storedParent.dataAvailabilityInterval).isEqualTo(parent.dataAvailabilityInterval)
  }

  @Test
  fun `updateEventGroup accepts parent coverage that excludes an ACTIVE child`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val (_, parent) = createHierarchyParents(request)
    val child = eventGroupsService.createEventGroup(request)
    val replacement = parent.withCoverage(listOf(MediaType.DISPLAY), start = 250, end = 350)

    eventGroupsService.updateEventGroup(updateEventGroupRequest { eventGroup = replacement })

    val storedParent = fetchEventGroup(parent)
    assertThat(storedParent.mediaTypesList).containsExactly(MediaType.DISPLAY)
    assertThat(storedParent.dataAvailabilityInterval)
      .isEqualTo(replacement.dataAvailabilityInterval)
    val storedChild = fetchEventGroup(child)
    assertThat(storedChild.mediaTypesList).containsExactlyElementsIn(child.mediaTypesList)
    assertThat(storedChild.dataAvailabilityInterval).isEqualTo(child.dataAvailabilityInterval)
  }

  @Test
  fun `updateEventGroup rejects changes to a stored hierarchy identity`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      createHierarchyParents(request)
      val created = eventGroupsService.createEventGroup(request)
      val original = fetchEventGroup(created)
      val otherPath =
        request.withCreativePath("X", "other-line-item", "C1").eventGroup.entityPathList
      val invalidUpdates =
        listOf(
          created.copy {
            entityPath.clear()
            entityPath += otherPath
          } to "event_group.entity_path",
          created.copy {
            entityPath.clear()
            entityKey = entityKey.copy { entityId = "other-creative" }
          } to "event_group.entity_key",
          created.copy { entityMetadata = entityMetadata.copy { fields.remove("line_item_id") } } to
            "event_group.entity_metadata",
        )

      for ((invalid, field) in invalidUpdates) {
        val error =
          assertFailsWith<StatusRuntimeException> {
            eventGroupsService.updateEventGroup(updateEventGroupRequest { eventGroup = invalid })
          }

        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(error.errorInfo?.metadataMap).containsEntry("field_name", field)
      }
      assertThat(fetchEventGroup(created)).isEqualTo(original)
    }

  @Test
  fun `updateEventGroup rejects reparenting a member with a derived path`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val created = createPathlessEventGroup(request)
      configureHierarchy(created.externalDataProviderId)
      val original = fetchEventGroup(created)
      assertThat(original.entityPathList)
        .containsExactlyElementsIn(request.eventGroup.entityPathList)
        .inOrder()

      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.updateEventGroup(
            updateEventGroupRequest {
              eventGroup =
                created.copy {
                  entityMetadata =
                    entityMetadata.copy {
                      fields["line_item_id"] = value { stringValue = "different-line-item" }
                    }
                }
            }
          )
        }

      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(error.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_metadata")
      assertThat(fetchEventGroup(created)).isEqualTo(original)
    }

  @Test
  fun `updateEventGroup preserves the identity of a pathless hierarchy member`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val created =
        createPathlessEventGroup(
          request.copy {
            eventGroup =
              eventGroup.copy {
                entityMetadata = entityMetadata.copy { fields.remove("line_item_id") }
              }
          }
        )
      configureHierarchy(created.externalDataProviderId)
      val original = fetchEventGroup(created)
      assertThat(original.entityPathList).isEmpty()

      val invalidUpdates =
        listOf(
          created.copy {
            entityPath.clear()
            entityKey = entityKey.copy { entityId = "other-creative" }
          } to "event_group.entity_key",
          created.copy { entityKey = ENTITY_KEY_OTHER } to "event_group.entity_key",
          created.copy { entityPath += request.eventGroup.entityPathList } to
            "event_group.entity_path",
          created.copy { entityMetadata = request.eventGroup.entityMetadata } to
            "event_group.entity_metadata",
        )
      for ((invalid, field) in invalidUpdates) {
        val error =
          assertFailsWith<StatusRuntimeException> {
            eventGroupsService.updateEventGroup(updateEventGroupRequest { eventGroup = invalid })
          }
        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(error.errorInfo?.metadataMap).containsEntry("field_name", field)
      }
      assertThat(fetchEventGroup(created)).isEqualTo(original)
    }

  @Test
  fun `batchUpdateEventGroup rejects moving a pathless group into a hierarchy`() = runBlocking {
    val request = newHierarchicalCreateRequest(hierarchyActive = false)
    val legacy =
      createPathlessEventGroup(
        request.hierarchyParents().first().copy {
          eventGroup = eventGroup.copy { clearEntityKey() }
        }
      )
    val standalone =
      createPathlessEventGroup(
        request.copy { eventGroup = eventGroup.copy { entityKey = ENTITY_KEY_OTHER } }
      )
    configureHierarchy(legacy.externalDataProviderId)
    val originalLegacy = fetchEventGroup(legacy)
    val originalStandalone = fetchEventGroup(standalone)
    val legacyUpdate = updateEventGroupRequest {
      eventGroup =
        originalLegacy.copy {
          clearEntityKey()
          providedEventGroupId = "updated"
        }
    }

    val error =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            externalDataProviderId = legacy.externalDataProviderId
            requests += legacyUpdate
            requests += updateEventGroupRequest {
              eventGroup =
                originalStandalone.copy {
                  entityKey = request.eventGroup.entityKey
                  clearEntityMetadata()
                }
            }
          }
        )
      }
    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(error.errorInfo?.metadataMap)
      .containsEntry("field_name", "requests.1.event_group.entity_key")
    assertThat(fetchEventGroup(legacy)).isEqualTo(originalLegacy)
    assertThat(fetchEventGroup(standalone)).isEqualTo(originalStandalone)

    val updated = eventGroupsService.updateEventGroup(legacyUpdate)
    assertThat(updated.entityKey).isEqualTo(entityKey { entityType = "campaign" })
    assertThat(updated.entityPathList).isEmpty()
    assertThat(updated.providedEventGroupId).isEqualTo("updated")
  }

  @Test
  fun `batchUpdateEventGroup rolls back when a later update changes a hierarchy ID`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val root = createHierarchyParents(request).first()
      val child = eventGroupsService.createEventGroup(request)
      val originalRoot = fetchEventGroup(root)
      val originalChild = fetchEventGroup(child)

      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchUpdateEventGroup(
            batchUpdateEventGroupsRequest {
              externalDataProviderId = root.externalDataProviderId
              requests += updateEventGroupRequest {
                eventGroup =
                  originalRoot.copy {
                    entityMetadata =
                      entityMetadata.copy {
                        fields["campaign_name"] = value { stringValue = "Should roll back" }
                      }
                  }
              }
              requests += updateEventGroupRequest {
                eventGroup =
                  child.copy {
                    entityMetadata =
                      entityMetadata.copy {
                        fields["line_item_id"] = value { stringValue = "different-line-item" }
                      }
                  }
              }
            }
          )
        }

      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(error.errorInfo?.metadataMap)
        .containsEntry("field_name", "requests.1.event_group.entity_metadata")
      assertThat(fetchEventGroup(root)).isEqualTo(originalRoot)
      assertThat(fetchEventGroup(child)).isEqualTo(originalChild)
    }

  @Test
  fun `batchUpdateEventGroup stores parent and child coverage independently`() =
    runBlocking<Unit> {
      val video = listOf(MediaType.VIDEO)
      val display = listOf(MediaType.DISPLAY)
      val request =
        newHierarchicalCreateRequest().copy {
          eventGroup = eventGroup.withCoverage(video, start = 125, end = 175)
        }
      val (rootRequest, parentRequest) = request.hierarchyParents()
      eventGroupsService.createEventGroup(rootRequest)
      val parent =
        eventGroupsService.createEventGroup(
          parentRequest.copy { eventGroup = eventGroup.withCoverage(video, start = 100, end = 200) }
        )
      val child = eventGroupsService.createEventGroup(request)
      val updatedParent = parent.withCoverage(display, start = 250, end = 350)
      val updatedChild = child.withCoverage(video, start = 275, end = 375)

      val response =
        eventGroupsService.batchUpdateEventGroup(
          batchUpdateEventGroupsRequest {
            externalDataProviderId = parent.externalDataProviderId
            requests += updateEventGroupRequest { eventGroup = updatedChild }
            requests += updateEventGroupRequest { eventGroup = updatedParent }
          }
        )

      assertThat(response.eventGroupsList.map { it.externalEventGroupId })
        .containsExactly(child.externalEventGroupId, parent.externalEventGroupId)
        .inOrder()
      val savedParent = fetchEventGroup(parent)
      val savedChild = fetchEventGroup(child)
      assertThat(savedParent.mediaTypesList).containsExactlyElementsIn(updatedParent.mediaTypesList)
      assertThat(savedParent.dataAvailabilityInterval)
        .isEqualTo(updatedParent.dataAvailabilityInterval)
      assertThat(savedChild.mediaTypesList).containsExactlyElementsIn(updatedChild.mediaTypesList)
      assertThat(savedChild.dataAvailabilityInterval)
        .isEqualTo(updatedChild.dataAvailabilityInterval)
    }

  @Test
  fun `batchCreateEventGroups stores supplied paths in request order and permits local fallbacks`() =
    runBlocking {
      val first = newHierarchicalCreateRequest().copy { requestId = "first-creative" }
      val second =
        first
          .withCreativePath("X", "L1", "C2", campaignName = "Different local campaign name")
          .copy { requestId = "second-creative" }
      val otherBranch =
        first.withCreativePath("X2", "L3", "C3").copy { requestId = "third-creative" }
      val parents =
        listOf(first, otherBranch).flatMap { child ->
          createHierarchyParents(child) {
            it.withCoverage(listOf(MediaType.OTHER), start = 100, end = 200)
          }
        }
      val request = hierarchyBatch(first, second, otherBranch)

      val response = eventGroupsService.batchCreateEventGroups(request)

      assertThat(response.eventGroupsList.map { it.entityKey.entityId })
        .containsExactly("C1", "C2", "C3")
        .inOrder()
      val paths = readStoredEntityPaths(request.externalDataProviderId)
      assertThat(paths.values)
        .containsExactly(
          "campaign/X/",
          "campaign/X/line-item/L1/",
          "campaign/X/line-item/L1/creative/C1/",
          "campaign/X/line-item/L1/creative/C2/",
          "campaign/X2/",
          "campaign/X2/line-item/L3/",
          "campaign/X2/line-item/L3/creative/C3/",
        )
      for (parent in parents) {
        val current = fetchEventGroup(parent)
        assertThat(current.mediaTypesList).containsExactlyElementsIn(parent.mediaTypesList)
        assertThat(current.dataAvailabilityInterval).isEqualTo(parent.dataAvailabilityInterval)
        assertThat(current.entityMetadata).isEqualTo(parent.entityMetadata)
      }
      assertThat(eventGroupsService.batchCreateEventGroups(request)).isEqualTo(response)
    }

  @Test
  fun `batchCreateEventGroups includes a new child on a replayed parent`() = runBlocking {
    val childRequest = newHierarchicalCreateRequest()
    val (rootRequest, parentRequest) = childRequest.hierarchyParents()
    eventGroupsService.createEventGroup(rootRequest)
    val replay = parentRequest.copy { requestId = "existing-parent" }
    val parent = eventGroupsService.createEventGroup(replay)
    assertThat(parent.hasChildren).isFalse()

    val (replayedParent, newChild) =
      eventGroupsService
        .batchCreateEventGroups(hierarchyBatch(replay, childRequest))
        .eventGroupsList

    assertThat(replayedParent.externalEventGroupId).isEqualTo(parent.externalEventGroupId)
    assertThat(replayedParent.hasChildren).isTrue()
    assertThat(replayedParent).isEqualTo(fetchEventGroup(parent))
    assertThat(newChild.externalParentEventGroupId).isEqualTo(parent.externalEventGroupId)
  }

  @Test
  fun `batchCreateEventGroups rolls back a valid create when another parent is missing`() =
    runBlocking {
      val valid = newHierarchicalCreateRequest()
      val (root, parent) = createHierarchyParents(valid)
      val missingParent = valid.withCreativePath("X", "missing", "C2")
      val request = hierarchyBatch(valid, missingParent)
      val storedPaths = readStoredEntityPaths(request.externalDataProviderId)
      val rootBefore = fetchEventGroup(root)
      val parentBefore = fetchEventGroup(parent)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(request)
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_NOT_FOUND")
      assertThat(exception.errorInfo?.metadataMap)
        .containsEntry("entity_path", "campaign/X/line-item/missing/")
      assertThat(readStoredEntityPaths(request.externalDataProviderId))
        .containsExactlyEntriesIn(storedPaths)
      assertThat(fetchEventGroup(root)).isEqualTo(rootBefore)
      assertThat(fetchEventGroup(parent)).isEqualTo(parentBefore)
    }

  @Test
  fun `batchCreateEventGroups rejects a parent created by the same batch`() = runBlocking {
    val request = newHierarchicalCreateRequest()
    val (root, parent) = request.hierarchyParents()
    val batch = hierarchyBatch(root, parent)

    val exception =
      assertFailsWith<StatusRuntimeException> { eventGroupsService.batchCreateEventGroups(batch) }

    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(readStoredEntityPaths(batch.externalDataProviderId)).isEmpty()
  }

  @Test
  fun `batchCreateEventGroups reports the original batch index after replayed requests`(): Unit =
    runBlocking {
      val first = newHierarchicalCreateRequest().copy { requestId = "first-creative" }
      createHierarchyParents(first)
      eventGroupsService.createEventGroup(first)
      val externalDataProviderId = first.eventGroup.externalDataProviderId
      val existingPaths = readStoredEntityPaths(externalDataProviderId)
      val invalid =
        first.withCreativePath(campaignId = "X", lineItemId = "L1", creativeId = "C2").copy {
          clearRequestId()
          eventGroup =
            eventGroup.copy {
              entityMetadata = entityMetadata.copy { fields.remove("line_item_id") }
            }
        }

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchCreateEventGroups(hierarchyBatch(first, invalid))
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception.errorInfo?.metadataMap)
        .containsEntry("field_name", "requests.1.event_group.entity_metadata")
      assertThat(readStoredEntityPaths(externalDataProviderId))
        .containsExactlyEntriesIn(existingPaths)
    }

  @Test
  fun `streamEventGroups applies hierarchy filters before the page limit`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val (root, parent) = createHierarchyParents(request)
      val otherRequest = request.withCreativePath("X2", "L2", "other")
      createHierarchyParents(otherRequest)
      eventGroupsService.createEventGroup(
        otherRequest.withAvailabilityStartTime(Instant.ofEpochSecond(10))
      )
      val firstChild =
        eventGroupsService.createEventGroup(
          request.withAvailabilityStartTime(Instant.ofEpochSecond(20))
        )
      val secondChild =
        eventGroupsService.createEventGroup(
          request
            .withCreativePath("X", "L1", "C2")
            .withAvailabilityStartTime(Instant.ofEpochSecond(30))
        )
      val parentKey = eventGroupKey {
        externalDataProviderId = parent.externalDataProviderId
        externalEventGroupId = parent.externalEventGroupId
      }
      val prefix = root.entityPathList
      val pathFilters =
        listOf(
          filter { parentEventGroupIn += parentKey },
          filter {
            parentEventGroupIn += eventGroupKey {
              externalMeasurementConsumerId = parent.externalMeasurementConsumerId
              externalEventGroupId = parent.externalEventGroupId
            }
          },
          filter { entityPathStartsWith += prefix },
          filter {
            entityPathStartsWith += prefix
            metadataSearchQuery = "better"
          },
        )

      for (pathFilter in pathFilters) {
        val firstPageRequest = streamEventGroupsRequest {
          filter =
            pathFilter.copy {
              externalDataProviderId = root.externalDataProviderId
              entityTypeIn += "creative"
            }
          orderBy = orderBy {
            field = StreamEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
          }
          limit = 1
        }
        val first = eventGroupsService.streamEventGroups(firstPageRequest).single()
        assertThat(first.externalEventGroupId).isEqualTo(firstChild.externalEventGroupId)
        assertThat(first.entityPathList).isEqualTo(firstChild.entityPathList)

        val secondPageRequest =
          firstPageRequest.copy {
            filter =
              filter.copy {
                after =
                  StreamEventGroupsRequestKt.FilterKt.after {
                    dataAvailabilityStartTime = first.dataAvailabilityInterval.startTime
                    eventGroupKey = eventGroupKey {
                      externalDataProviderId = first.externalDataProviderId
                      externalEventGroupId = first.externalEventGroupId
                    }
                  }
              }
          }
        val second = eventGroupsService.streamEventGroups(secondPageRequest).single()
        assertThat(second.externalEventGroupId).isEqualTo(secondChild.externalEventGroupId)
      }
    }

  @Test
  fun `streamEventGroups pages a DataProvider subtree by update time`() =
    runBlocking<Unit> {
      val (root, child) = createHierarchyParents(newHierarchicalCreateRequest())
      val request = streamEventGroupsRequest {
        filter = filter {
          externalDataProviderId = root.externalDataProviderId
          entityPathStartsWith += root.entityPathList
        }
        orderBy = orderBy { field = StreamEventGroupsRequest.OrderBy.Field.UPDATE_TIME }
        limit = 1
      }
      assertThat(readUpdateTimePages(request).map { it.externalEventGroupId })
        .containsExactly(root.externalEventGroupId, child.externalEventGroupId)
    }

  @Test
  fun `streamEventGroups resolves DataProvider and MeasurementConsumer parent keys together`() =
    runBlocking<Unit> {
      val (firstParent, firstChild) = createHierarchyParents(newHierarchicalCreateRequest())
      val (secondParent, secondChild) = createHierarchyParents(newHierarchicalCreateRequest())
      val request = streamEventGroupsRequest {
        filter = filter {
          parentEventGroupIn += eventGroupKey {
            externalDataProviderId = firstParent.externalDataProviderId
            externalEventGroupId = firstParent.externalEventGroupId
          }
          parentEventGroupIn += eventGroupKey {
            externalMeasurementConsumerId = secondParent.externalMeasurementConsumerId
            externalEventGroupId = secondParent.externalEventGroupId
          }
        }
      }

      val children = eventGroupsService.streamEventGroups(request).toList()
      assertThat(children.map { it.externalEventGroupId })
        .containsExactly(firstChild.externalEventGroupId, secondChild.externalEventGroupId)
    }

  @Test
  fun `streamEventGroups restricts a hierarchy parent to direct children in its scope`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val (root, directChild) = createHierarchyParents(request)
      val grandchild = eventGroupsService.createEventGroup(request)
      val otherProvider = population.createDataProvider(dataProvidersService)
      configureHierarchy(otherProvider.externalDataProviderId)
      createHierarchyParents(
        request.copy {
          eventGroup =
            eventGroup.copy { externalDataProviderId = otherProvider.externalDataProviderId }
        }
      )
      val otherConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val otherConsumerRequest =
        request.copy {
          eventGroup =
            eventGroup.copy {
              externalMeasurementConsumerId = otherConsumer.externalMeasurementConsumerId
            }
        }
      val otherConsumerChild = createHierarchyParents(otherConsumerRequest).last()

      val children =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                parentEventGroupIn += eventGroupKey {
                  externalDataProviderId = root.externalDataProviderId
                  externalEventGroupId = root.externalEventGroupId
                }
              }
            }
          )
          .toList()
      assertThat(children.map { it.externalEventGroupId })
        .containsExactly(directChild.externalEventGroupId)

      val unmatchedParents =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                entityPathStartsWith += root.entityKey
                parentEventGroupIn += eventGroupKey {
                  externalMeasurementConsumerId = otherConsumer.externalMeasurementConsumerId
                  externalEventGroupId = root.externalEventGroupId
                }
                parentEventGroupIn += eventGroupKey {
                  externalMeasurementConsumerId = root.externalMeasurementConsumerId
                  externalEventGroupId = otherConsumerChild.externalEventGroupId
                }
              }
            }
          )
          .toList()
      assertThat(unmatchedParents).isEmpty()

      val subtree =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              filter = filter {
                externalDataProviderId = root.externalDataProviderId
                externalMeasurementConsumerIdIn += root.externalMeasurementConsumerId
                entityPathStartsWith += root.entityPathList
              }
            }
          )
          .toList()
      assertThat(subtree.map { it.externalEventGroupId })
        .containsExactly(
          root.externalEventGroupId,
          directChild.externalEventGroupId,
          grandchild.externalEventGroupId,
        )
    }

  @Test
  fun `streamEventGroups excludes backfilled children from hierarchy filters until activation`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest()
      val (_, parent) = createHierarchyParents(request)
      val child = eventGroupsService.createEventGroup(request)
      configureHierarchy(
        child.externalDataProviderId,
        creativeState = EventGroupHierarchyDetails.Level.State.PENDING,
      )
      assertThat(fetchEventGroup(parent).hasChildren).isFalse()
      val parentKey = eventGroupKey {
        externalDataProviderId = parent.externalDataProviderId
        externalEventGroupId = parent.externalEventGroupId
      }
      for (pathFilter in
        listOf(
          filter { parentEventGroupIn += parentKey },
          filter { entityPathStartsWith += parent.entityPathList },
        )) {
        val page = streamEventGroupsRequest {
          filter =
            pathFilter.copy {
              externalDataProviderId = child.externalDataProviderId
              entityTypeIn += child.entityKey.entityType
            }
          limit = 1
        }
        assertThat(eventGroupsService.streamEventGroups(page).toList()).isEmpty()
      }
    }

  @Test
  fun `streamEventGroups resolves the same entity type independently for each DataProvider`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val active = createPathlessEventGroup(request)
      val pending = createPathlessEventGroup(newHierarchicalCreateRequest(hierarchyActive = false))
      configureHierarchy(active.externalDataProviderId)
      configureHierarchy(
        pending.externalDataProviderId,
        creativeState = EventGroupHierarchyDetails.Level.State.PENDING,
      )

      val groups =
        eventGroupsService.streamEventGroups(streamEventGroupsRequest {}).toList().associateBy {
          it.externalDataProviderId
        }

      assertThat(groups.getValue(active.externalDataProviderId).entityPathList)
        .containsExactlyElementsIn(request.eventGroup.entityPathList)
        .inOrder()
      assertThat(groups.getValue(pending.externalDataProviderId).entityPathList).isEmpty()
    }

  @Test
  fun `get and list derive only valid paths from metadata in an active hierarchy`() =
    runBlocking<Unit> {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val valid = createPathlessEventGroup(request)
      val invalid =
        createPathlessEventGroup(
          request.withCreativePath("X", "L1", "invalid").copy {
            eventGroup =
              eventGroup.copy {
                entityMetadata = entityMetadata.copy { fields.remove("line_item_id") }
              }
          }
        )

      val beforeActivation = fetchEventGroup(valid)
      assertThat(beforeActivation.entityPathList).isEmpty()
      assertThat(beforeActivation.effectiveEntityMetadata).isEqualTo(valid.entityMetadata)
      configureHierarchy(valid.externalDataProviderId)

      val loaded =
        eventGroupsService
          .streamEventGroups(
            streamEventGroupsRequest {
              allowStaleReads = true
              filter = filter { externalDataProviderId = valid.externalDataProviderId }
            }
          )
          .toList()
          .associateBy { it.externalEventGroupId }
      val expectedPath = request.eventGroup.entityPathList
      for (result in listOf(fetchEventGroup(valid), loaded.getValue(valid.externalEventGroupId))) {
        assertThat(result.entityPathList).containsExactlyElementsIn(expectedPath).inOrder()
        assertThat(result.entityMetadata).isEqualTo(valid.entityMetadata)
        assertThat(result.effectiveEntityMetadata).isEqualTo(valid.entityMetadata)
      }
      for (result in
        listOf(fetchEventGroup(invalid), loaded.getValue(invalid.externalEventGroupId))) {
        assertThat(result.entityPathList).isEmpty()
        assertThat(result.effectiveEntityMetadata).isEqualTo(invalid.entityMetadata)
      }
    }

  @Test
  fun `deleteEventGroup rejects a parent until its stored child is deleted`() =
    runBlocking<Unit> {
      val childRequest = newHierarchicalCreateRequest()
      val parent =
        createHierarchyParents(childRequest) {
            it.withCoverage(listOf(MediaType.VIDEO, MediaType.DISPLAY), start = 10)
          }
          .last()
      val child =
        eventGroupsService.createEventGroup(
          childRequest.withAvailabilityStartTime(Instant.ofEpochSecond(20))
        )

      assertParentDeletionRequiresDeletingChild(parent, child)
    }

  @Test
  fun `deleteEventGroup rejects a parent until its child with a derived path is deleted`() =
    runBlocking<Unit> {
      val childRequest = newHierarchicalCreateRequest(hierarchyActive = false)
      val parent = createPathlessEventGroup(childRequest.hierarchyParents().last())
      val child = createPathlessEventGroup(childRequest)
      configureHierarchy(parent.externalDataProviderId)
      assertThat(fetchEventGroup(parent).hasChildren).isTrue()

      val sibling =
        eventGroupsService.createEventGroup(childRequest.withCreativePath("X", "L1", "C2"))
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          externalDataProviderId = sibling.externalDataProviderId
          externalEventGroupId = sibling.externalEventGroupId
        }
      )

      assertParentDeletionRequiresDeletingChild(parent, child)
    }

  private suspend fun assertParentDeletionRequiresDeletingChild(
    parent: EventGroup,
    child: EventGroup,
  ) {
    val parentBeforeDelete = fetchEventGroup(parent)
    val storedBeforeDelete = readStoredHierarchyRows(parent.externalDataProviderId)
    assertThat(storedBeforeDelete.getValue(parent.externalEventGroupId).isLeaf).isFalse()

    assertThat(parentBeforeDelete.hasChildren).isTrue()
    assertThat(fetchEventGroup(child).externalParentEventGroupId)
      .isEqualTo(parent.externalEventGroupId)

    val deleteParent = deleteEventGroupRequest {
      externalDataProviderId = parent.externalDataProviderId
      externalEventGroupId = parent.externalEventGroupId
    }
    val exception =
      assertFailsWith<StatusRuntimeException> { eventGroupsService.deleteEventGroup(deleteParent) }
    assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_HAS_ACTIVE_CHILDREN")
    assertThat(exception.errorInfo?.metadataMap)
      .containsExactly(
        "external_data_provider_id",
        parent.externalDataProviderId.toString(),
        "external_event_group_id",
        parent.externalEventGroupId.toString(),
      )
    assertThat(fetchEventGroup(parent).state).isEqualTo(EventGroup.State.ACTIVE)

    eventGroupsService.deleteEventGroup(
      deleteEventGroupRequest {
        externalDataProviderId = child.externalDataProviderId
        externalEventGroupId = child.externalEventGroupId
      }
    )
    val parentAfterDelete = fetchEventGroup(parent)
    val storedAfterDelete = readStoredHierarchyRows(parent.externalDataProviderId)
    assertThat(storedAfterDelete.getValue(parent.externalEventGroupId).isLeaf).isTrue()
    assertThat(parentAfterDelete.hasChildren).isFalse()
    assertThat(parentAfterDelete.mediaTypesList)
      .containsExactlyElementsIn(parentBeforeDelete.mediaTypesList)
    assertThat(parentAfterDelete.dataAvailabilityInterval)
      .isEqualTo(parentBeforeDelete.dataAvailabilityInterval)
    assertThat(eventGroupsService.deleteEventGroup(deleteParent).state)
      .isEqualTo(EventGroup.State.DELETED)
  }

  private suspend fun createPathlessEventGroup(request: CreateEventGroupRequest): EventGroup =
    eventGroupsService.createEventGroup(
      request.copy { eventGroup = eventGroup.copy { entityPath.clear() } }
    )

  private fun CreateEventGroupRequest.withAvailabilityStartTime(
    start: Instant
  ): CreateEventGroupRequest = copy {
    eventGroup =
      eventGroup.copy { dataAvailabilityInterval = interval { startTime = start.toProtoTime() } }
  }

  private fun EventGroup.withCoverage(
    types: List<MediaType>,
    start: Long,
    end: Long? = null,
  ): EventGroup = copy {
    mediaTypes.clear()
    mediaTypes += types
    dataAvailabilityInterval = interval {
      startTime = Instant.ofEpochSecond(start).toProtoTime()
      if (end != null) {
        endTime = Instant.ofEpochSecond(end).toProtoTime()
      }
    }
  }

  private suspend fun fetchEventGroup(group: EventGroup): EventGroup {
    return eventGroupsService.getEventGroup(
      getEventGroupRequest {
        externalDataProviderId = group.externalDataProviderId
        externalEventGroupId = group.externalEventGroupId
      }
    )
  }

  private fun hierarchyBatch(
    first: CreateEventGroupRequest,
    vararg rest: CreateEventGroupRequest,
  ): BatchCreateEventGroupsRequest = batchCreateEventGroupsRequest {
    externalDataProviderId = first.eventGroup.externalDataProviderId
    requests += first
    requests += rest.asList()
  }

  private suspend fun createHierarchyParents(
    request: CreateEventGroupRequest,
    coverage: (EventGroup) -> EventGroup = { it },
  ): List<EventGroup> {
    return request.hierarchyParents().map { parent ->
      eventGroupsService.createEventGroup(parent.copy { eventGroup = coverage(eventGroup) })
    }
  }

  private fun CreateEventGroupRequest.hierarchyParents(): List<CreateEventGroupRequest> {
    val path = eventGroup.entityPathList
    return path.dropLast(1).mapIndexed { index, key ->
      copy {
        clearRequestId()
        eventGroup =
          eventGroup.copy {
            clearProvidedEventGroupId()
            clearDataAvailabilityInterval()
            mediaTypes.clear()
            entityKey = key
            entityPath.clear()
            entityPath += path.take(index + 1)
            entityMetadata =
              entityMetadata.copy {
                fields.remove("creative_id")
                if (index == 0) {
                  fields.remove("line_item_id")
                } else {
                  fields.remove("campaign_name")
                }
              }
          }
      }
    }
  }

  private fun CreateEventGroupRequest.withCreativePath(
    campaignId: String,
    lineItemId: String,
    creativeId: String,
    campaignName: String = "Campaign $campaignId",
  ): CreateEventGroupRequest = copy {
    eventGroup =
      eventGroup.copy {
        providedEventGroupId = creativeId
        entityKey = entityKey {
          entityType = "creative"
          entityId = creativeId
        }
        entityPath.clear()
        entityPath += entityKey {
          entityType = "campaign"
          entityId = campaignId
        }
        entityPath += entityKey {
          entityType = "line-item"
          entityId = lineItemId
        }
        entityPath += entityKey
        entityMetadata = struct {
          fields["campaign_id"] = value { stringValue = campaignId }
          fields["campaign_name"] = value { stringValue = campaignName }
          fields["line_item_id"] = value { stringValue = lineItemId }
          fields["creative_id"] = value { stringValue = creativeId }
        }
      }
  }

  private suspend fun newHierarchicalCreateRequest(
    hierarchyActive: Boolean = true
  ): CreateEventGroupRequest {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    if (hierarchyActive) configureHierarchy(dataProvider.externalDataProviderId)

    return createEventGroupRequest {
        eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
          mediaTypes += MediaType.VIDEO
          details = DETAILS
        }
      }
      .withCreativePath(campaignId = "X", lineItemId = "L1", creativeId = "C1")
  }

  private suspend fun configureHierarchy(
    externalDataProviderId: Long,
    creativeState: EventGroupHierarchyDetails.Level.State =
      EventGroupHierarchyDetails.Level.State.ACTIVE,
    campaignState: EventGroupHierarchyDetails.Level.State =
      EventGroupHierarchyDetails.Level.State.ACTIVE,
  ) {
    setHierarchyDetails(
      externalDataProviderId,
      eventGroupHierarchyDetails {
        levels += level {
          state = campaignState
          entityType = "campaign"
          idEntityMetadataKey = "campaign_id"
          entityMetadataKeys += "campaign_name"
        }
        levels += level {
          state = EventGroupHierarchyDetails.Level.State.ACTIVE
          entityType = "line-item"
          idEntityMetadataKey = "line_item_id"
        }
        levels += level {
          state = creativeState
          entityType = "creative"
          idEntityMetadataKey = "creative_id"
        }
      },
    )
  }

  @Test
  fun `createEventGroup without entity_key defaults entity_type to campaign on Get`() =
    runBlocking {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider = population.createDataProvider(dataProvidersService)

      val created: EventGroup =
        eventGroupsService.createEventGroup(
          createEventGroupRequest {
            eventGroup = eventGroup {
              externalDataProviderId = dataProvider.externalDataProviderId
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              providedEventGroupId = PROVIDED_EVENT_GROUP_ID
              details = DETAILS
            }
          }
        )

      val fetched: EventGroup =
        eventGroupsService.getEventGroup(
          getEventGroupRequest {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalEventGroupId = created.externalEventGroupId
          }
        )
      // EntityType column has NOT NULL DEFAULT "campaign" so the row carries that value;
      // EntityId stays NULL, so entity_id is not surfaced.
      assertThat(fetched.entityKey).isEqualTo(entityKey { entityType = "campaign" })
      assertThat(fetched.hasEntityMetadata()).isFalse()
    }

  @Test
  fun `createEventGroup with duplicate entity_key under same parent fails`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)

    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
          details = DETAILS
          entityKey = ENTITY_KEY
        }
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.createEventGroup(
          createEventGroupRequest {
            eventGroup = eventGroup {
              externalDataProviderId = dataProvider.externalDataProviderId
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              details = DETAILS
              entityKey = ENTITY_KEY
            }
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `createEventGroup allows same entity_key under different DataProviders`(): Unit =
    runBlocking {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider1 = population.createDataProvider(dataProvidersService)
      val dataProvider2 = population.createDataProvider(dataProvidersService)

      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider1.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY
          }
        }
      )

      // Same entity_key under a different DataProvider must succeed.
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider2.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY
          }
        }
      )
    }

  @Test
  fun `createEventGroup allows same entity_key under different MeasurementConsumers`(): Unit =
    runBlocking {
      val measurementConsumer1 =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val measurementConsumer2 =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider = population.createDataProvider(dataProvidersService)

      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer1.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY
          }
        }
      )

      // Same entity_key under a different MeasurementConsumer must succeed.
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer2.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY
          }
        }
      )
    }

  @Test
  fun `createEventGroup allows multiple EventGroups without entity_key under same parent`(): Unit =
    runBlocking {
      val measurementConsumer =
        population.createMeasurementConsumer(measurementConsumersService, accountsService)
      val dataProvider = population.createDataProvider(dataProvidersService)

      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            details = DETAILS
          }
        }
      )
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID_2
            details = DETAILS
          }
        }
      )
    }

  @Test
  fun `streamEventGroups respects entity_type_in filter`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)

    val creativeEventGroup: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY
          }
        }
      )
    val adGroupEventGroup: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY_OTHER
          }
        }
      )
    val legacyEventGroup: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            providedEventGroupId = PROVIDED_EVENT_GROUP_ID
            details = DETAILS
          }
        }
      )

    val creativeOnly =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              entityTypeIn += "creative"
            }
          }
        )
        .toList()
    assertThat(creativeOnly.map { it.externalEventGroupId })
      .containsExactly(creativeEventGroup.externalEventGroupId)

    val campaignOnly =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              entityTypeIn += "campaign"
            }
          }
        )
        .toList()
    assertThat(campaignOnly.map { it.externalEventGroupId })
      .containsExactly(legacyEventGroup.externalEventGroupId)

    val multiple =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
              entityTypeIn += "creative"
              entityTypeIn += "ad_group"
            }
          }
        )
        .toList()
    assertThat(multiple.map { it.externalEventGroupId })
      .containsExactly(
        creativeEventGroup.externalEventGroupId,
        adGroupEventGroup.externalEventGroupId,
      )

    val noFilter =
      eventGroupsService
        .streamEventGroups(
          streamEventGroupsRequest {
            filter = filter {
              externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            }
          }
        )
        .toList()
    assertThat(noFilter.map { it.externalEventGroupId })
      .containsExactly(
        creativeEventGroup.externalEventGroupId,
        adGroupEventGroup.externalEventGroupId,
        legacyEventGroup.externalEventGroupId,
      )
  }

  @Test
  fun `createEventGroup rejects invalid standalone keys`() = runBlocking {
    val request = newHierarchicalCreateRequest(hierarchyActive = false)
    for ((key, field) in INVALID_ENTITY_KEYS) {
      val error =
        assertFailsWith<StatusRuntimeException> {
          createPathlessEventGroup(
            request.copy { eventGroup = eventGroup.copy { entityKey = key } }
          )
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_key.$field")
    }
  }

  @Test
  fun `updateEventGroup rejects invalid first standalone keys`() = runBlocking {
    val request = newHierarchicalCreateRequest(hierarchyActive = false)
    val created =
      createPathlessEventGroup(request.copy { eventGroup = eventGroup.copy { clearEntityKey() } })

    for ((key, field) in INVALID_ENTITY_KEYS) {
      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.updateEventGroup(
            updateEventGroupRequest { eventGroup = created.copy { entityKey = key } }
          )
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_key.$field")
    }
    assertThat(fetchEventGroup(created).entityKey).isEqualTo(created.entityKey)
  }

  @Test
  fun `updateEventGroup assigns the first standalone key`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val created: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
          }
        }
      )

    eventGroupsService.updateEventGroup(
      updateEventGroupRequest { eventGroup = created.copy { entityKey = ENTITY_KEY_OTHER } }
    )

    val fetched =
      eventGroupsService.getEventGroup(
        getEventGroupRequest {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalEventGroupId = created.externalEventGroupId
        }
      )
    assertThat(fetched.entityKey).isEqualTo(ENTITY_KEY_OTHER)
  }

  @Test
  fun `updateEventGroup rejects assigning a duplicate ACTIVE key`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val eventGroupA: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
          }
        }
      )
    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
          details = DETAILS
          entityKey = ENTITY_KEY_OTHER
        }
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        eventGroupsService.updateEventGroup(
          updateEventGroupRequest { eventGroup = eventGroupA.copy { entityKey = ENTITY_KEY_OTHER } }
        )
      }
    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `batchUpdateEventGroup rolls back duplicate entity key assignments`() = runBlocking {
    val groups = createUpdateFilterGroups(2, null)
    val request = batchUpdateEventGroupsRequest {
      externalDataProviderId = groups.first().externalDataProviderId
      for (group in groups) {
        requests += updateEventGroupRequest { eventGroup = group.copy { entityKey = ENTITY_KEY } }
      }
    }

    val exception =
      assertFailsWith<StatusRuntimeException> { eventGroupsService.batchUpdateEventGroup(request) }

    assertThat(exception.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    for (group in groups) {
      assertThat(fetchEventGroup(group).entityKey).isEqualTo(group.entityKey)
    }
  }

  @Test
  fun `updateEventGroup rejects changing an assigned key`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val created: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
            entityKey = ENTITY_KEY
            entityMetadata = ENTITY_METADATA
          }
        }
      )

    for (modified in
      listOf(
        created.copy { clearEntityKey() },
        created.copy { entityKey = ENTITY_KEY_OTHER },
        created.copy { entityKey = entityKey.copy { entityType = ENTITY_KEY_OTHER.entityType } },
      )) {
      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.updateEventGroup(updateEventGroupRequest { eventGroup = modified })
        }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(error.errorInfo?.metadataMap).containsEntry("field_name", "event_group.entity_key")
    }
    assertThat(fetchEventGroup(created).entityKey).isEqualTo(ENTITY_KEY)
  }

  @Test
  fun `batchUpdateEventGroup cannot replace a key assigned earlier in the same batch`() =
    runBlocking {
      val request = newHierarchicalCreateRequest(hierarchyActive = false)
      val created =
        createPathlessEventGroup(request.copy { eventGroup = eventGroup.copy { clearEntityKey() } })
      val error =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.batchUpdateEventGroup(
            batchUpdateEventGroupsRequest {
              externalDataProviderId = created.externalDataProviderId
              for (key in listOf(ENTITY_KEY, ENTITY_KEY_OTHER)) {
                requests += updateEventGroupRequest {
                  eventGroup = created.copy { entityKey = key }
                }
              }
            }
          )
        }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(error.errorInfo?.metadataMap)
        .containsEntry("field_name", "requests.1.event_group.entity_key")
      assertThat(fetchEventGroup(created).entityKey).isEqualTo(created.entityKey)
    }

  @Test
  fun `createEventGroup reuses a deleted EventGroup's entity key`() = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)
    val request = createEventGroupRequest {
      eventGroup = eventGroup {
        externalDataProviderId = dataProvider.externalDataProviderId
        externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
        entityKey = ENTITY_KEY
      }
    }
    val created = eventGroupsService.createEventGroup(request)
    eventGroupsService.deleteEventGroup(
      deleteEventGroupRequest {
        externalDataProviderId = created.externalDataProviderId
        externalEventGroupId = created.externalEventGroupId
      }
    )

    val replacement = eventGroupsService.createEventGroup(request)
    assertThat(replacement.externalEventGroupId).isNotEqualTo(created.externalEventGroupId)
    assertThat(fetchEventGroup(replacement).entityKey).isEqualTo(ENTITY_KEY)
  }

  @Test
  fun `deleted EventGroup retains its identity after key reuse`() = runBlocking {
    val childRequest = newHierarchicalCreateRequest()
    val (rootRequest, parentRequest) = childRequest.hierarchyParents()
    eventGroupsService.createEventGroup(rootRequest)
    val original = eventGroupsService.createEventGroup(parentRequest)
    assertThat(fetchEventGroup(original).effectiveEntityMetadata.fieldsMap)
      .containsKey("campaign_name")
    val deleted =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          externalDataProviderId = original.externalDataProviderId
          externalEventGroupId = original.externalEventGroupId
        }
      )

    val replacement =
      eventGroupsService
        .batchCreateEventGroups(hierarchyBatch(parentRequest))
        .eventGroupsList
        .single()
    assertThat(replacement.externalEventGroupId).isNotEqualTo(original.externalEventGroupId)
    assertThat(replacement.entityPathList).isEqualTo(parentRequest.eventGroup.entityPathList)
    val child = eventGroupsService.createEventGroup(childRequest)
    assertThat(fetchEventGroup(child).externalParentEventGroupId)
      .isEqualTo(replacement.externalEventGroupId)
    val subtree = streamEventGroupsRequest {
      filter = filter {
        externalDataProviderId = original.externalDataProviderId
        showDeleted = true
        entityPathStartsWith += original.entityPathList
      }
    }
    assertThat(
        eventGroupsService.streamEventGroups(subtree).toList().map { it.externalEventGroupId }
      )
      .containsExactly(
        original.externalEventGroupId,
        replacement.externalEventGroupId,
        child.externalEventGroupId,
      )
    val childSubtree =
      subtree.copy {
        filter =
          filter.copy {
            entityPathStartsWith.clear()
            entityPathStartsWith += child.entityPathList
          }
      }
    assertThat(eventGroupsService.streamEventGroups(childSubtree).single().externalEventGroupId)
      .isEqualTo(child.externalEventGroupId)
    for (result in listOf(deleted, fetchEventGroup(original))) {
      assertThat(result.state).isEqualTo(EventGroup.State.DELETED)
      assertThat(result.externalEventGroupId).isEqualTo(original.externalEventGroupId)
      assertThat(result.entityKey).isEqualTo(original.entityKey)
      assertThat(result.entityPathList).isEqualTo(original.entityPathList)
      assertThat(result.hasEntityMetadata()).isFalse()
      assertThat(result.hasEffectiveEntityMetadata()).isFalse()
      assertThat(result.externalParentEventGroupId).isEqualTo(0L)
      assertThat(result.hasChildren).isFalse()
    }
  }

  @Test
  fun `deleteEventGroup preserves the metadata-derived path`() = runBlocking {
    val request = newHierarchicalCreateRequest(hierarchyActive = false)
    val original = createPathlessEventGroup(request)
    assertThat(readStoredEntityPaths(original.externalDataProviderId))
      .containsEntry(original.externalEventGroupId, null)
    configureHierarchy(original.externalDataProviderId)

    val deleted =
      eventGroupsService.deleteEventGroup(
        deleteEventGroupRequest {
          externalDataProviderId = original.externalDataProviderId
          externalEventGroupId = original.externalEventGroupId
        }
      )

    for (result in listOf(deleted, fetchEventGroup(original))) {
      assertThat(result.entityPathList).isEqualTo(request.eventGroup.entityPathList)
      assertThat(result.hasEntityMetadata()).isFalse()
      assertThat(result.hasEffectiveEntityMetadata()).isFalse()
    }
  }

  @Test
  fun `deleteEventGroup keeps metadata when the derived path exceeds the index limit`() =
    runBlocking {
      val request =
        newHierarchicalCreateRequest(hierarchyActive = false)
          .withCreativePath("X".repeat(4096), "L".repeat(4096), "C1", campaignName = "Campaign")
      val original = createPathlessEventGroup(request)
      configureHierarchy(original.externalDataProviderId)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          eventGroupsService.deleteEventGroup(
            deleteEventGroupRequest {
              externalDataProviderId = original.externalDataProviderId
              externalEventGroupId = original.externalEventGroupId
            }
          )
        }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(exception.errorInfo?.reason).isEqualTo("EVENT_GROUP_INVALID_ARGS")
      assertThat(exception.errorInfo?.metadataMap)
        .containsEntry("field_name", "event_group.entity_path")
      val persisted = fetchEventGroup(original)
      assertThat(persisted.state).isEqualTo(EventGroup.State.ACTIVE)
      assertThat(persisted.entityMetadata).isEqualTo(request.eventGroup.entityMetadata)
      assertThat(persisted.entityPathList).isEqualTo(request.eventGroup.entityPathList)
    }

  @Test
  fun `createEventGroup accepts campaign keys without an ID`(): Unit = runBlocking {
    val measurementConsumer =
      population.createMeasurementConsumer(measurementConsumersService, accountsService)
    val dataProvider = population.createDataProvider(dataProvidersService)

    val created: EventGroup =
      eventGroupsService.createEventGroup(
        createEventGroupRequest {
          eventGroup = eventGroup {
            externalDataProviderId = dataProvider.externalDataProviderId
            externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
            details = DETAILS
            entityKey = entityKey {
              entityType = "campaign"
              // entity_id intentionally not set (blank).
            }
          }
        }
      )

    // Blank entity_id is persisted as NULL in EntityId; the entity_type round-trips unchanged
    // since EntityType is NOT NULL.
    val fetched =
      eventGroupsService.getEventGroup(
        getEventGroupRequest {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalEventGroupId = created.externalEventGroupId
        }
      )
    assertThat(fetched.entityKey).isEqualTo(entityKey { entityType = "campaign" })

    eventGroupsService.createEventGroup(
      createEventGroupRequest {
        eventGroup = eventGroup {
          externalDataProviderId = dataProvider.externalDataProviderId
          externalMeasurementConsumerId = measurementConsumer.externalMeasurementConsumerId
          details = DETAILS
          entityKey = entityKey { entityType = "campaign" }
        }
      }
    )
  }
}

data class EventGroupAndHelperServices<T : EventGroupsCoroutineImplBase>(
  val eventGroupsService: T,
  val measurementConsumersService: MeasurementConsumersCoroutineImplBase,
  val dataProvidersService: DataProvidersCoroutineImplBase,
  val accountsService: AccountsCoroutineImplBase,
  val eventGroupActivitiesService: EventGroupActivitiesCoroutineImplBase,
)

private operator fun OpenEndRange<Instant>.contains(other: ClosedRange<Instant>): Boolean {
  return start <= other.start && endExclusive > other.endInclusive
}
