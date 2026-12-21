/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.eventgroups

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Empty
import com.google.protobuf.listValue
import com.google.protobuf.struct
import com.google.protobuf.timestamp
import com.google.protobuf.value
import com.google.type.interval
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.export.MetricReader
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.time.Clock
import java.time.Duration
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.atLeastOnce
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.wheneverBlocking
import org.wfanet.measurement.api.v2alpha.BatchCreateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.BatchCreateUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.BatchDeleteUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.BatchUpdateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ClientAccountsGrpcKt.ClientAccountsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.ClientAccountsGrpcKt.ClientAccountsCoroutineStub
import org.wfanet.measurement.api.v2alpha.CreateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.DeleteEventGroupRequest
import org.wfanet.measurement.api.v2alpha.EventGroup as CmmsEventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt.entityKey as cmmsEntityKey
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt.AdMetadataKt.campaignMetadata as cmmsCampaignMetadata
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt.adMetadata as cmmsAdMetadata
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ListUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.MeasurementConsumerClientAccountKey
import org.wfanet.measurement.api.v2alpha.MediaType as CmmsMediaType
import org.wfanet.measurement.api.v2alpha.UnlinkedClientAccountsGrpcKt.UnlinkedClientAccountsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.UnlinkedClientAccountsGrpcKt.UnlinkedClientAccountsCoroutineStub
import org.wfanet.measurement.api.v2alpha.UpdateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.batchCreateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.batchCreateUnlinkedClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.batchUpdateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.clientAccount
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.eventGroup as cmmsEventGroup
import org.wfanet.measurement.api.v2alpha.eventGroupMetadata as cmmsEventGroupMetadata
import org.wfanet.measurement.api.v2alpha.listClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.listEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.listUnlinkedClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.unlinkedClientAccount
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.edpaggregator.EventGroupReferenceIdEntityKeyMapping
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup as EdpaEventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup.MediaType
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup.State
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.MetadataKt.AdMetadataKt.campaignMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.MetadataKt.adMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.entityKey
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.metadata as eventGroupMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.MappedEventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.copy
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.eventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.mappedEventGroup

private const val RUN_OPERATION_RATIO_METRIC = "edpa.event_group.sync_run_operation_failure_ratio"

@RunWith(JUnit4::class)
class EventGroupSyncTest {

  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var metricExporter: InMemoryMetricExporter
  private lateinit var metricReader: MetricReader
  private lateinit var spanExporter: InMemorySpanExporter

  @Before
  fun initTelemetry() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    metricExporter = InMemoryMetricExporter.create()
    metricReader = PeriodicMetricReader.create(metricExporter)
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
  }

  @After
  fun cleanupTelemetry() {
    openTelemetry.close()
  }

  private fun getMetrics(): List<MetricData> {
    metricReader.forceFlush()
    return metricExporter.finishedMetricItems
  }

  private fun getSpans(): List<SpanData> {
    return spanExporter.finishedSpanItems
  }

  private val eventGroupsServiceMock: EventGroupsCoroutineImplBase = mockService {
    onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
      .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
    onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
      .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
    onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
      .thenAnswer { invocation ->
        batchCreateEventGroupsResponse {
          eventGroups +=
            invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
              it.eventGroup
            }
        }
      }
    onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
      .thenAnswer { invocation ->
        batchUpdateEventGroupsResponse {
          eventGroups +=
            invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
              it.eventGroup
            }
        }
      }
    onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups +=
            listOf(
              cmmsEventGroup {
                name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
                measurementConsumer = "measurementConsumers/measurement-consumer-1"
                eventGroupReferenceId = "reference-id-1"
                mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-1"
                      campaignName = "campaign-1"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
              },
              cmmsEventGroup {
                name = "dataProviders/data-provider-2/eventGroups/resource-id-2"
                measurementConsumer = "measurementConsumers/measurement-consumer-2"
                eventGroupReferenceId = "reference-id-2"
                mediaTypes += listOf(CmmsMediaType.OTHER)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-2"
                      campaignName = "campaign-2"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
              },
              cmmsEventGroup {
                name = "dataProviders/data-provider-3/eventGroups/resource-id-3"
                measurementConsumer = "measurementConsumers/measurement-consumer-2"
                eventGroupReferenceId = "reference-id-3"
                mediaTypes += listOf(CmmsMediaType.OTHER)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "new-brand-name"
                      campaignName = "campaign-3"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
              },
              cmmsEventGroup {
                name = "dataProviders/data-provider-3/eventGroups/resource-id-4"
                measurementConsumer = "measurementConsumers/measurement-consumer-other"
                eventGroupReferenceId = "reference-id-1"
                mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-1"
                      campaignName = "campaign-1"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
              },
            )
        }
      }
  }

  private val clientAccountsServiceMock: ClientAccountsCoroutineImplBase = mockService {
    onBlocking { listClientAccounts(any<ListClientAccountsRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ListClientAccountsRequest>(0)
        when (request.filter.clientAccountReferenceId) {
          "client-ref-1" ->
            listClientAccountsResponse {
              clientAccounts += clientAccount {
                name =
                  MeasurementConsumerClientAccountKey("measurement-consumer-1", "client-account-1")
                    .toName()
                clientAccountReferenceId = "client-ref-1"
              }
            }
          "client-ref-multiple" ->
            listClientAccountsResponse {
              clientAccounts +=
                listOf(
                  clientAccount {
                    name =
                      MeasurementConsumerClientAccountKey(
                          "measurement-consumer-1",
                          "client-account-1",
                        )
                        .toName()
                    clientAccountReferenceId = "client-ref-multiple"
                  },
                  clientAccount {
                    name =
                      MeasurementConsumerClientAccountKey(
                          "measurement-consumer-2",
                          "client-account-2",
                        )
                        .toName()
                    clientAccountReferenceId = "client-ref-multiple"
                  },
                )
            }
          else -> listClientAccountsResponse {}
        }
      }
  }

  private val unlinkedClientAccountsServiceMock: UnlinkedClientAccountsCoroutineImplBase =
    mockService {
      onBlocking { listUnlinkedClientAccounts(any<ListUnlinkedClientAccountsRequest>()) }
        .thenAnswer { listUnlinkedClientAccountsResponse {} }
      onBlocking {
          batchCreateUnlinkedClientAccounts(any<BatchCreateUnlinkedClientAccountsRequest>())
        }
        .thenAnswer { invocation ->
          batchCreateUnlinkedClientAccountsResponse {
            unlinkedClientAccounts +=
              invocation.getArgument<BatchCreateUnlinkedClientAccountsRequest>(0).requestsList.map {
                it.unlinkedClientAccount
              }
          }
        }
      onBlocking {
          batchDeleteUnlinkedClientAccounts(any<BatchDeleteUnlinkedClientAccountsRequest>())
        }
        .thenAnswer { Empty.getDefaultInstance() }
    }

  private val eventGroupsStub: EventGroupsCoroutineStub by lazy {
    EventGroupsCoroutineStub(grpcTestServerRule.channel)
  }

  private val clientAccountsStub: ClientAccountsCoroutineStub by lazy {
    ClientAccountsCoroutineStub(grpcTestServerRule.channel)
  }

  private val unlinkedClientAccountsStub: UnlinkedClientAccountsCoroutineStub by lazy {
    UnlinkedClientAccountsCoroutineStub(grpcTestServerRule.channel)
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(eventGroupsServiceMock)
    addService(clientAccountsServiceMock)
    addService(unlinkedClientAccountsServiceMock)
  }

  private fun validEventGroupMetadata() = eventGroupMetadata {
    this.adMetadata = adMetadata {
      this.campaignMetadata = campaignMetadata {
        brand = "brand-1"
        campaign = "campaign-1"
      }
    }
  }

  @Test
  fun `syncWithCompleteEventGroupMap includes unuploaded groups across pages and consumers`() =
    runBlocking {
      val createdEventGroup = cmmsEventGroup {
        name = "dataProviders/data-provider-1/eventGroups/created"
        eventGroupReferenceId = CAMPAIGNS.first().eventGroupReferenceId
        measurementConsumer = CAMPAIGNS.first().measurementConsumer
      }
      val unuploadedEventGroup = cmmsEventGroup {
        name = "dataProviders/data-provider-1/eventGroups/unuploaded"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        entityKey = cmmsEntityKey {
          entityType = "creative"
          entityId = "shared-entity-id"
        }
      }
      val otherConsumerEventGroup = cmmsEventGroup {
        name = "dataProviders/data-provider-1/eventGroups/other-consumer"
        measurementConsumer = "measurementConsumers/measurement-consumer-2"
        entityKey = unuploadedEventGroup.entityKey
      }
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any()) }
        .thenReturn(
          listEventGroupsResponse {
            eventGroups += unuploadedEventGroup
            nextPageToken = "next-page"
          }
        )
        .thenReturn(listEventGroupsResponse { eventGroups += otherConsumerEventGroup })
      wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
        .thenReturn(batchCreateEventGroupsResponse { eventGroups += createdEventGroup })
      val sync =
        EventGroupSync(
          edpName = "dataProviders/data-provider-1",
          eventGroupsStub = eventGroupsStub,
          clientAccountsStub = clientAccountsStub,
          unlinkedClientAccountsStub = unlinkedClientAccountsStub,
          eventGroups = listOf(CAMPAIGNS.first()).asFlow(),
          throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
          listEventGroupPageSize = 2,
          entityKeyTypes = listOf("campaign", "creative"),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      assertThat(sync.syncWithCompleteEventGroupMap().toList())
        .containsExactly(
          mappedEventGroup {
            eventGroupReferenceId = createdEventGroup.eventGroupReferenceId
            eventGroupResource = createdEventGroup.name
          },
          mappedEventGroup {
            eventGroupResource = unuploadedEventGroup.name
            entityKey = entityKey {
              entityType = "creative"
              entityId = "shared-entity-id"
            }
          },
          mappedEventGroup {
            eventGroupResource = otherConsumerEventGroup.name
            entityKey = entityKey {
              entityType = "creative"
              entityId = "shared-entity-id"
            }
          },
        )
      val listCaptor = argumentCaptor<ListEventGroupsRequest>()
      verifyBlocking(eventGroupsServiceMock, times(2)) { listEventGroups(listCaptor.capture()) }
      assertThat(listCaptor.allValues.map { it.pageToken })
        .containsExactly("", "next-page")
        .inOrder()
      for (request in listCaptor.allValues) {
        assertThat(request.parent).isEqualTo("dataProviders/data-provider-1")
        assertThat(request.pageSize).isEqualTo(2)
        assertThat(request.filter.entityTypeInList).containsExactly("campaign", "creative")
      }
      verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    }

  @Test
  fun `syncWithCompleteEventGroupMap excludes deleted Kingdom groups`() = runBlocking {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any()) }
      .thenReturn(
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/deleted"
            state = CmmsEventGroup.State.DELETED
          }
        }
      )
    val sync =
      EventGroupSync(
        edpName = "dataProviders/data-provider-1",
        eventGroupsStub = eventGroupsStub,
        clientAccountsStub = clientAccountsStub,
        unlinkedClientAccountsStub = unlinkedClientAccountsStub,
        eventGroups = emptyList<EdpaEventGroup>().asFlow(),
        throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
        listEventGroupPageSize = 100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    assertThat(sync.syncWithCompleteEventGroupMap().toList()).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(1)) { listEventGroups(any()) }
  }

  @Test
  fun `syncWithCompleteEventGroupMap retains original mapping when an individual update fails`() =
    runBlocking {
      val existingEventGroup = cmmsEventGroup {
        name = "dataProviders/data-provider-1/eventGroups/existing"
        measurementConsumer = CAMPAIGNS.first().measurementConsumer
        eventGroupReferenceId = CAMPAIGNS.first().eventGroupReferenceId
        entityKey = cmmsEntityKey {
          entityType = "creative"
          entityId = "original-entity"
        }
      }
      val update =
        CAMPAIGNS.first().copy {
          entityKey = entityKey {
            entityType = "creative"
            entityId = "new-entity"
          }
        }
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any()) }
        .thenReturn(listEventGroupsResponse { eventGroups += existingEventGroup })
      wheneverBlocking { eventGroupsServiceMock.batchUpdateEventGroups(any()) }
        .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
      wheneverBlocking { eventGroupsServiceMock.updateEventGroup(any()) }
        .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
      val sync =
        EventGroupSync(
          edpName = "dataProviders/data-provider-1",
          eventGroupsStub = eventGroupsStub,
          clientAccountsStub = clientAccountsStub,
          unlinkedClientAccountsStub = unlinkedClientAccountsStub,
          eventGroups = listOf(update).asFlow(),
          throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
          listEventGroupPageSize = 100,
          entityKeyTypes = listOf("creative"),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      assertThat(sync.syncWithCompleteEventGroupMap().toList())
        .containsExactly(
          mappedEventGroup {
            eventGroupReferenceId = existingEventGroup.eventGroupReferenceId
            eventGroupResource = existingEventGroup.name
            entityKey = entityKey {
              entityType = "creative"
              entityId = "original-entity"
            }
          }
        )
      verifyBlocking(eventGroupsServiceMock, times(1)) { listEventGroups(any()) }
      verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
      verifyBlocking(eventGroupsServiceMock, times(1)) { updateEventGroup(any()) }
    }

  @Test
  fun `syncWithCompleteEventGroupMap rejects an uploaded entity type outside the listing scope`() =
    runBlocking {
      val source =
        CAMPAIGNS.first().copy {
          clearEventGroupReferenceId()
          entityKey = entityKey {
            entityType = "adset"
            entityId = "new-entity"
          }
        }
      val sync =
        EventGroupSync(
          edpName = "dataProviders/data-provider-1",
          eventGroupsStub = eventGroupsStub,
          clientAccountsStub = clientAccountsStub,
          unlinkedClientAccountsStub = unlinkedClientAccountsStub,
          eventGroups = listOf(CAMPAIGNS.first(), source).asFlow(),
          throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
          listEventGroupPageSize = 100,
          entityKeyTypes = listOf("ad", "campaign"),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      val error =
        assertFailsWith<IllegalArgumentException> { sync.syncWithCompleteEventGroupMap().collect() }
      assertThat(error)
        .hasMessageThat()
        .contains(
          "dataProviders/data-provider-1 must include entity type 'adset' in entity_key_types"
        )
      verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
      verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    }

  @Test
  fun `sync rejects a delete for an unlisted entity type`() = runBlocking {
    val source = eventGroup {
      state = EdpaEventGroup.State.DELETED
      measurementConsumer = CAMPAIGNS.first().measurementConsumer
      entityKey = entityKey {
        entityType = "adset"
        entityId = "deleted-entity"
      }
    }
    val sync =
      EventGroupSync(
        edpName = "dataProviders/data-provider-1",
        eventGroupsStub = eventGroupsStub,
        clientAccountsStub = clientAccountsStub,
        unlinkedClientAccountsStub = unlinkedClientAccountsStub,
        eventGroups = listOf(source).asFlow(),
        throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
        listEventGroupPageSize = 100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val error = assertFailsWith<IllegalArgumentException> { sync.sync().collect() }
    assertThat(error).hasMessageThat().contains("entity type 'adset' in entity_key_types")
    verifyBlocking(eventGroupsServiceMock, times(0)) { deleteEventGroup(any()) }
  }

  @Test
  fun `sync requires the campaign type for a reference-ID-only upload`() = runBlocking {
    val source = CAMPAIGNS.first().copy { clearEntityKey() }
    val sync =
      EventGroupSync(
        edpName = "dataProviders/data-provider-1",
        eventGroupsStub = eventGroupsStub,
        clientAccountsStub = clientAccountsStub,
        unlinkedClientAccountsStub = unlinkedClientAccountsStub,
        eventGroups = listOf(source).asFlow(),
        throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
        listEventGroupPageSize = 100,
        entityKeyTypes = listOf("ad"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val error = assertFailsWith<IllegalArgumentException> { sync.sync().collect() }
    assertThat(error).hasMessageThat().contains("entity type 'campaign' in entity_key_types")
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `sync registersUnregisteredEventGroups`() {
    val newCampaign = eventGroup {
      eventGroupReferenceId = "reference-id-4"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-2"
            campaign = "campaign-2"
          }
        }
      }
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER, MediaType.VIDEO, MediaType.DISPLAY)
    }
    val testCampaigns = CAMPAIGNS + newCampaign
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        testCampaigns.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `sync does not delete event groups missing from input`() {
    val newCampaign = eventGroup {
      eventGroupReferenceId = "reference-id-4"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-2"
            campaign = "campaign-2"
          }
        }
      }
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER, MediaType.VIDEO, MediaType.DISPLAY)
    }
    val testCampaigns = listOf(newCampaign)
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        testCampaigns.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    assertThat(createCaptor.firstValue.requestsList.single().eventGroup.eventGroupReferenceId)
      .isEqualTo("reference-id-4")
    verifyBlocking(eventGroupsServiceMock, times(0)) { deleteEventGroup(any()) }
  }

  @Test
  fun `sync deletes event groups with DELETED state`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups +=
            listOf(
              cmmsEventGroup {
                name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
                measurementConsumer = "measurementConsumers/measurement-consumer-1"
                eventGroupReferenceId = "reference-id-1"
                mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-1"
                      campaignName = "campaign-1"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
                this.entityKey = cmmsEntityKey {
                  entityType = "campaign"
                  entityId = "reference-id-1"
                }
              },
              cmmsEventGroup {
                name = "dataProviders/data-provider-3/eventGroups/resource-id-4"
                measurementConsumer = "measurementConsumers/measurement-consumer-other"
                eventGroupReferenceId = "reference-id-1"
                mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-1"
                      campaignName = "campaign-1"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
                this.entityKey = cmmsEntityKey {
                  entityType = "campaign"
                  entityId = "reference-id-1"
                }
              },
            )
        }
      }

    val deletedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      state = State.DELETED
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "reference-id-1"
      }
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(deletedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val result = runBlocking { eventGroupSync.sync().toList() }
    val deleteCaptor = argumentCaptor<DeleteEventGroupRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) { deleteEventGroup(deleteCaptor.capture()) }
    assertThat(deleteCaptor.firstValue.name)
      .isEqualTo("dataProviders/data-provider-1/eventGroups/resource-id-1")
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    assertThat(result).isEmpty()
  }

  @Test
  fun `sync deletes only the targeted MC event group when same entity key is mapped to multiple MCs`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups +=
            listOf(
              cmmsEventGroup {
                name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
                measurementConsumer = "measurementConsumers/measurement-consumer-1"
                eventGroupReferenceId = "reference-id-1"
                mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-1"
                      campaignName = "campaign-1"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
                this.entityKey = cmmsEntityKey {
                  entityType = "campaign"
                  entityId = "reference-id-1"
                }
              },
              cmmsEventGroup {
                name = "dataProviders/data-provider-3/eventGroups/resource-id-4"
                measurementConsumer = "measurementConsumers/measurement-consumer-other"
                eventGroupReferenceId = "reference-id-1"
                mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "brand-1"
                      campaignName = "campaign-1"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
              },
            )
        }
      }

    val deletedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      state = State.DELETED
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "reference-id-1"
      }
    }
    val activeEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-other"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-1"
            campaign = "campaign-1"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(deletedEventGroup, activeEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val result = runBlocking { eventGroupSync.sync().toList() }

    val deleteCaptor = argumentCaptor<DeleteEventGroupRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) { deleteEventGroup(deleteCaptor.capture()) }
    assertThat(deleteCaptor.firstValue.name)
      .isEqualTo("dataProviders/data-provider-1/eventGroups/resource-id-1")

    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }

    assertThat(result).hasSize(1)
    assertThat(result.first().eventGroupReferenceId).isEqualTo("reference-id-1")
    assertThat(result.first().eventGroupResource)
      .isEqualTo("dataProviders/data-provider-3/eventGroups/resource-id-4")
  }

  @Test
  fun `sync skips delete when DELETED event group not found in CMMS`() {
    val deletedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-nonexistent"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      state = State.DELETED
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "reference-id-nonexistent"
      }
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(deletedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val result = runBlocking { eventGroupSync.sync().toList() }
    verifyBlocking(eventGroupsServiceMock, times(0)) { deleteEventGroup(any()) }
    assertThat(result).isEmpty()
  }

  @Test
  fun `records sync_deleted metric when event group is deleted`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "reference-id-1"
            mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            this.entityKey = cmmsEntityKey {
              entityType = "campaign"
              entityId = "reference-id-1"
            }
          }
        }
      }
    runBlocking {
      val deletedEventGroup = eventGroup {
        eventGroupReferenceId = "reference-id-1"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        state = State.DELETED
        entityKey = entityKey {
          entityType = "campaign"
          entityId = "reference-id-1"
        }
      }
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-delete-metric",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(deletedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val metrics = getMetrics()
      val syncDeletedMetric = metrics.find { it.name == "edpa.event_group.sync_deleted" }
      assertThat(syncDeletedMetric).isNotNull()
      assertThat(syncDeletedMetric!!.description)
        .isEqualTo("Number of Event Groups successfully deleted")
      assertThat(syncDeletedMetric.longSumData.points.sumOf { it.value }).isEqualTo(1)

      val firstPoint = syncDeletedMetric.longSumData.points.first()
      assertThat(firstPoint.attributes.get(AttributeKey.stringKey("data_provider_name")))
        .isEqualTo("dataProviders/test-edp-delete-metric")
    }
  }

  @Test
  fun `does not record sync_deleted metric when DELETED event group not found in CMMS`() {
    runBlocking {
      val deletedEventGroup = eventGroup {
        eventGroupReferenceId = "reference-id-nonexistent"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        state = State.DELETED
        entityKey = entityKey {
          entityType = "campaign"
          entityId = "reference-id-nonexistent"
        }
      }
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-no-delete-metric",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(deletedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      assertThat(operationRatios()).isEmpty()
      val metrics = getMetrics()
      val syncDeletedMetric = metrics.find { it.name == "edpa.event_group.sync_deleted" }
      if (syncDeletedMetric != null) {
        assertThat(syncDeletedMetric.longSumData.points).isEmpty()
      }
    }
  }

  @Test
  fun `create new event group when measurement consumer differs`() {
    val newCampaign = eventGroup {
      eventGroupReferenceId = "reference-id-3"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-2"
            campaign = "campaign-2"
          }
        }
      }
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER, MediaType.VIDEO, MediaType.DISPLAY)
    }
    val testCampaigns = listOf(newCampaign)
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        testCampaigns.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
  }

  @Test
  fun `sync forwards entity_key and entity_metadata on create`() {
    val newStyleEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-new-style"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-new"
            campaign = "campaign-new"
          }
        }
        entityMetadata = struct {
          fields["ad_group"] = value { stringValue = "ag-42" }
          fields["creative"] = value { stringValue = "cr-7" }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-7"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(newStyleEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val created = createCaptor.firstValue.requestsList.single().eventGroup
    assertThat(created.entityKey.entityType).isEqualTo("creative")
    assertThat(created.entityKey.entityId).isEqualTo("cr-7")
    assertThat(created.eventGroupMetadata.entityMetadata.fieldsMap["ad_group"])
      .isEqualTo(value { stringValue = "ag-42" })
    assertThat(created.eventGroupMetadata.entityMetadata.fieldsMap["creative"])
      .isEqualTo(value { stringValue = "cr-7" })
  }

  @Test
  fun `sync leaves entity_key and entity_metadata unset on create for legacy event group`() {
    val legacyEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-legacy"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-legacy"
            campaign = "campaign-legacy"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(legacyEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val created = createCaptor.firstValue.requestsList.single().eventGroup
    assertThat(created.hasEntityKey()).isFalse()
    assertThat(created.eventGroupMetadata.hasEntityMetadata()).isFalse()
  }

  @Test
  fun `sync with mixed legacy and new-style event groups creates both`() {
    val legacyEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-mixed-legacy"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-legacy"
            campaign = "campaign-legacy"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val newStyleEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-mixed-new"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-new"
            campaign = "campaign-new"
          }
        }
        entityMetadata = struct { fields["placement"] = value { stringValue = "homepage" } }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-mix"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(legacyEventGroup, newStyleEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val byRefId =
      createCaptor.firstValue.requestsList.associateBy { it.eventGroup.eventGroupReferenceId }

    val legacy = byRefId.getValue("reference-id-mixed-legacy").eventGroup
    assertThat(legacy.hasEntityKey()).isFalse()
    assertThat(legacy.eventGroupMetadata.hasEntityMetadata()).isFalse()

    val newStyle = byRefId.getValue("reference-id-mixed-new").eventGroup
    assertThat(newStyle.entityKey.entityType).isEqualTo("creative")
    assertThat(newStyle.entityKey.entityId).isEqualTo("cr-mix")
    assertThat(newStyle.eventGroupMetadata.entityMetadata.fieldsMap["placement"])
      .isEqualTo(value { stringValue = "homepage" })
  }

  @Test
  fun `sync preserves nested entity_metadata values on create`() {
    val sourceEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-rich"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-rich"
            campaign = "campaign-rich"
          }
        }
        entityMetadata = struct {
          fields["ad_group_id"] = value { stringValue = "ag-42" }
          fields["impressions"] = value { numberValue = 12345.0 }
          fields["is_seasonal"] = value { boolValue = true }
          fields["tags"] = value {
            listValue = listValue {
              values += value { stringValue = "holiday" }
              values += value { stringValue = "promo" }
            }
          }
          fields["targeting"] = value {
            structValue = struct {
              fields["geo"] = value { stringValue = "US" }
              fields["age_min"] = value { numberValue = 18.0 }
            }
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-rich"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(sourceEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val forwarded =
      createCaptor.firstValue.requestsList.single().eventGroup.eventGroupMetadata.entityMetadata

    assertThat(forwarded.fieldsMap.getValue("ad_group_id").stringValue).isEqualTo("ag-42")
    assertThat(forwarded.fieldsMap.getValue("impressions").numberValue).isEqualTo(12345.0)
    assertThat(forwarded.fieldsMap.getValue("is_seasonal").boolValue).isTrue()

    val tags = forwarded.fieldsMap.getValue("tags").listValue.valuesList
    assertThat(tags.map { it.stringValue }).containsExactly("holiday", "promo").inOrder()

    val targeting = forwarded.fieldsMap.getValue("targeting").structValue
    assertThat(targeting.fieldsMap.getValue("geo").stringValue).isEqualTo("US")
    assertThat(targeting.fieldsMap.getValue("age_min").numberValue).isEqualTo(18.0)
  }

  @Test
  fun `sync updatesExistingEventGroups`() {
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        CAMPAIGNS.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
  }

  @Test
  fun `sync forwards entity_key and entity_metadata on update when existing CMMS event group lacks them`() {
    val sourceEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-1"
            campaign = "campaign-1"
          }
        }
        entityMetadata = struct { fields["ad_group"] = value { stringValue = "ag-upd" } }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-upd"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(sourceEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchUpdateEventGroups(updateCaptor.capture())
    }
    val updated = updateCaptor.firstValue.requestsList.single().eventGroup
    assertThat(updated.entityKey.entityType).isEqualTo("creative")
    assertThat(updated.entityKey.entityId).isEqualTo("cr-upd")
    assertThat(updated.eventGroupMetadata.entityMetadata.fieldsMap["ad_group"])
      .isEqualTo(value { stringValue = "ag-upd" })
  }

  @Test
  fun `sync clears entity_key on update when source lacks it and existing has it`() {
    val eventGroupsMock: EventGroupsCoroutineImplBase = mockService {
      onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
      onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
      onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "reference-id-1"
              mediaTypes += listOf(CmmsMediaType.VIDEO, CmmsMediaType.DISPLAY)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "brand-1"
                    campaignName = "campaign-1"
                  }
                }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "cr-existing"
              }
            }
          }
        }
    }

    val testRule = GrpcTestServerRule {
      addService(eventGroupsMock)
      addService(clientAccountsServiceMock)
      addService(unlinkedClientAccountsServiceMock)
    }

    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          val sourceEventGroup = eventGroup {
            eventGroupReferenceId = "reference-id-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand-1"
                  campaign = "campaign-1"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
          }

          val eventGroupSync =
            EventGroupSync(
              "edp-name",
              EventGroupsCoroutineStub(testRule.channel),
              ClientAccountsCoroutineStub(testRule.channel),
              UnlinkedClientAccountsCoroutineStub(testRule.channel),
              listOf(sourceEventGroup).asFlow(),
              MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
              100,
              entityKeyTypes = listOf("campaign", "creative"),
              eventGroupReferenceIdEntityKeyMapping = null,
            )

          runBlocking { eventGroupSync.sync().collect() }

          val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
          verifyBlocking(eventGroupsMock, times(1)) {
            batchUpdateEventGroups(updateCaptor.capture())
          }
          val updated = updateCaptor.firstValue.requestsList.single().eventGroup
          assertThat(updated.hasEntityKey()).isFalse()
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `sync does not update when entity_metadata fields differ only in insertion order`() {
    val eventGroupsMock: EventGroupsCoroutineImplBase = mockService {
      onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
      onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
      onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "reference-id-1"
              mediaTypes += listOf(CmmsMediaType.VIDEO)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "brand-1"
                    campaignName = "campaign-1"
                  }
                }
                this.entityMetadata = struct {
                  fields["alpha"] = value { stringValue = "a" }
                  fields["beta"] = value { stringValue = "b" }
                }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "cr-1"
              }
            }
          }
        }
    }

    val testRule = GrpcTestServerRule {
      addService(eventGroupsMock)
      addService(clientAccountsServiceMock)
      addService(unlinkedClientAccountsServiceMock)
    }

    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          val sourceEventGroup = eventGroup {
            eventGroupReferenceId = "reference-id-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand-1"
                  campaign = "campaign-1"
                }
              }
              entityMetadata = struct {
                fields["beta"] = value { stringValue = "b" }
                fields["alpha"] = value { stringValue = "a" }
              }
            }
            entityKey = entityKey {
              entityType = "creative"
              entityId = "cr-1"
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.VIDEO)
          }

          val eventGroupSync =
            EventGroupSync(
              "edp-name",
              EventGroupsCoroutineStub(testRule.channel),
              ClientAccountsCoroutineStub(testRule.channel),
              UnlinkedClientAccountsCoroutineStub(testRule.channel),
              listOf(sourceEventGroup).asFlow(),
              MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
              100,
              entityKeyTypes = listOf("campaign", "creative"),
              eventGroupReferenceIdEntityKeyMapping = null,
            )
          runBlocking { eventGroupSync.sync().collect() }

          verifyBlocking(eventGroupsMock, times(0)) { batchUpdateEventGroups(any()) }
          verifyBlocking(eventGroupsMock, times(0)) { batchCreateEventGroups(any()) }
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `sync updates when source adds a new entity_metadata key`() {
    val eventGroupsMock: EventGroupsCoroutineImplBase = mockService {
      onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
      onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
      onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "reference-id-1"
              mediaTypes += listOf(CmmsMediaType.VIDEO)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "brand-1"
                    campaignName = "campaign-1"
                  }
                }
                this.entityMetadata = struct { fields["alpha"] = value { stringValue = "a" } }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "cr-1"
              }
            }
          }
        }
    }

    val testRule = GrpcTestServerRule {
      addService(eventGroupsMock)
      addService(clientAccountsServiceMock)
      addService(unlinkedClientAccountsServiceMock)
    }

    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          val sourceEventGroup = eventGroup {
            eventGroupReferenceId = "reference-id-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand-1"
                  campaign = "campaign-1"
                }
              }
              entityMetadata = struct {
                fields["alpha"] = value { stringValue = "a" }
                fields["gamma"] = value { stringValue = "new" }
              }
            }
            entityKey = entityKey {
              entityType = "creative"
              entityId = "cr-1"
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.VIDEO)
          }

          val eventGroupSync =
            EventGroupSync(
              "edp-name",
              EventGroupsCoroutineStub(testRule.channel),
              ClientAccountsCoroutineStub(testRule.channel),
              UnlinkedClientAccountsCoroutineStub(testRule.channel),
              listOf(sourceEventGroup).asFlow(),
              MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
              100,
              entityKeyTypes = listOf("campaign", "creative"),
              eventGroupReferenceIdEntityKeyMapping = null,
            )
          runBlocking { eventGroupSync.sync().collect() }

          val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
          verifyBlocking(eventGroupsMock, times(1)) {
            batchUpdateEventGroups(updateCaptor.capture())
          }
          val updatedMetadata =
            updateCaptor.firstValue.requestsList
              .single()
              .eventGroup
              .eventGroupMetadata
              .entityMetadata
          assertThat(updatedMetadata.fieldsMap.getValue("alpha").stringValue).isEqualTo("a")
          assertThat(updatedMetadata.fieldsMap.getValue("gamma").stringValue).isEqualTo("new")
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `sync updates when source changes the value for an existing entity_metadata key`() {
    val eventGroupsMock: EventGroupsCoroutineImplBase = mockService {
      onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
      onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
      onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "reference-id-1"
              mediaTypes += listOf(CmmsMediaType.VIDEO)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "brand-1"
                    campaignName = "campaign-1"
                  }
                }
                this.entityMetadata = struct { fields["alpha"] = value { stringValue = "old" } }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "cr-1"
              }
            }
          }
        }
    }

    val testRule = GrpcTestServerRule {
      addService(eventGroupsMock)
      addService(clientAccountsServiceMock)
      addService(unlinkedClientAccountsServiceMock)
    }

    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          val sourceEventGroup = eventGroup {
            eventGroupReferenceId = "reference-id-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand-1"
                  campaign = "campaign-1"
                }
              }
              entityMetadata = struct { fields["alpha"] = value { stringValue = "new" } }
            }
            entityKey = entityKey {
              entityType = "creative"
              entityId = "cr-1"
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.VIDEO)
          }

          val eventGroupSync =
            EventGroupSync(
              "edp-name",
              EventGroupsCoroutineStub(testRule.channel),
              ClientAccountsCoroutineStub(testRule.channel),
              UnlinkedClientAccountsCoroutineStub(testRule.channel),
              listOf(sourceEventGroup).asFlow(),
              MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
              100,
              entityKeyTypes = listOf("campaign", "creative"),
              eventGroupReferenceIdEntityKeyMapping = null,
            )
          runBlocking { eventGroupSync.sync().collect() }

          val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
          verifyBlocking(eventGroupsMock, times(1)) {
            batchUpdateEventGroups(updateCaptor.capture())
          }
          val updatedMetadata =
            updateCaptor.firstValue.requestsList
              .single()
              .eventGroup
              .eventGroupMetadata
              .entityMetadata
          assertThat(updatedMetadata.fieldsMap.getValue("alpha").stringValue).isEqualTo("new")
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `sync updates when source removes an entity_metadata key`() {
    val eventGroupsMock: EventGroupsCoroutineImplBase = mockService {
      onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
      onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
      onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/resource-id-1"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "reference-id-1"
              mediaTypes += listOf(CmmsMediaType.VIDEO)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "brand-1"
                    campaignName = "campaign-1"
                  }
                }
                this.entityMetadata = struct {
                  fields["alpha"] = value { stringValue = "a" }
                  fields["beta"] = value { stringValue = "b" }
                }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "cr-1"
              }
            }
          }
        }
    }

    val testRule = GrpcTestServerRule {
      addService(eventGroupsMock)
      addService(clientAccountsServiceMock)
      addService(unlinkedClientAccountsServiceMock)
    }

    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          val sourceEventGroup = eventGroup {
            eventGroupReferenceId = "reference-id-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand-1"
                  campaign = "campaign-1"
                }
              }
              entityMetadata = struct { fields["alpha"] = value { stringValue = "a" } }
            }
            entityKey = entityKey {
              entityType = "creative"
              entityId = "cr-1"
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.VIDEO)
          }

          val eventGroupSync =
            EventGroupSync(
              "edp-name",
              EventGroupsCoroutineStub(testRule.channel),
              ClientAccountsCoroutineStub(testRule.channel),
              UnlinkedClientAccountsCoroutineStub(testRule.channel),
              listOf(sourceEventGroup).asFlow(),
              MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
              100,
              entityKeyTypes = listOf("campaign", "creative"),
              eventGroupReferenceIdEntityKeyMapping = null,
            )
          runBlocking { eventGroupSync.sync().collect() }

          val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
          verifyBlocking(eventGroupsMock, times(1)) {
            batchUpdateEventGroups(updateCaptor.capture())
          }
          val updatedMetadata =
            updateCaptor.firstValue.requestsList
              .single()
              .eventGroup
              .eventGroupMetadata
              .entityMetadata
          assertThat(updatedMetadata.fieldsMap).containsKey("alpha")
          assertThat(updatedMetadata.fieldsMap).doesNotContainKey("beta")
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `sync returns Map Of Event Group Reference Ids To Event Groups`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      val result = runBlocking { eventGroupSync.sync() }
      assertThat(result.toList().map { it.eventGroupResource to it.eventGroupReferenceId })
        .containsExactly(
          "dataProviders/data-provider-1/eventGroups/resource-id-1" to "reference-id-1",
          "dataProviders/data-provider-2/eventGroups/resource-id-2" to "reference-id-2",
          "dataProviders/data-provider-3/eventGroups/resource-id-3" to "reference-id-3",
          "dataProviders/data-provider-3/eventGroups/resource-id-4" to "reference-id-1",
        )
    }
  }

  @Test
  fun `records sync_attempts metric for all event groups`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-123",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val metrics = getMetrics()
      val syncAttemptsMetric = metrics.find { it.name == "edpa.event_group.sync_attempts" }
      assertThat(syncAttemptsMetric).isNotNull()
      assertThat(syncAttemptsMetric!!.description).isEqualTo("Number of Event Group sync attempts")

      val sumData = syncAttemptsMetric.longSumData
      // Should have 1 aggregated point for the data provider with total of 3 attempts
      assertThat(sumData.points).hasSize(1)
      val totalAttempts = sumData.points.sumOf { it.value }
      assertThat(totalAttempts).isEqualTo(4)

      // Verify attributes
      val firstPoint = sumData.points.first()
      assertThat(firstPoint.attributes.get(AttributeKey.stringKey("data_provider_name")))
        .isEqualTo("dataProviders/test-edp-123")
    }
  }

  @Test
  fun `records sync_success metric for successful syncs`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-456",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val metrics = getMetrics()
      val syncSuccessMetric = metrics.find { it.name == "edpa.event_group.sync_success" }
      assertThat(syncSuccessMetric).isNotNull()
      assertThat(syncSuccessMetric!!.description)
        .isEqualTo("Number of successful Event Group syncs")

      val sumData = syncSuccessMetric.longSumData
      // Should have 1 aggregated point for the data provider with total of 3 successful syncs
      assertThat(sumData.points).hasSize(1)
      val totalSuccess = sumData.points.sumOf { it.value }
      assertThat(totalSuccess).isEqualTo(4)
    }
  }

  @Test
  fun `records sync_latency metric for each sync`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-789",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val metrics = getMetrics()
      val syncLatencyMetric = metrics.find { it.name == "edpa.event_group.sync_latency" }
      assertThat(syncLatencyMetric).isNotNull()
      assertThat(syncLatencyMetric!!.description)
        .isEqualTo("Time to complete Event Group sync operation")
      assertThat(syncLatencyMetric.unit).isEqualTo("s")

      val histogramData = syncLatencyMetric.histogramData
      // Should have 1 aggregated point for the data provider with 3 recorded latencies
      assertThat(histogramData.points).hasSize(1)

      // Verify all latencies are recorded (may be 0 for very fast operations)
      val point = histogramData.points.first()
      assertThat(point.count).isEqualTo(4)
      assertThat(point.sum).isAtLeast(0.0)
      assertThat(point.attributes.get(AttributeKey.stringKey("data_provider_name")))
        .isEqualTo("dataProviders/test-edp-789")
    }
  }

  @Test
  fun `records only failure metrics when validation fails early`() {
    runBlocking {
      val invalidEventGroup = eventGroup {
        eventGroupReferenceId = "invalid-ref-id"
        measurementConsumer = "" // Invalid - empty
        mediaTypes += listOf(MediaType.OTHER)
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
      }

      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-error",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(invalidEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val metrics = getMetrics()
      assertThat(metrics.map { it.name }).doesNotContain(RUN_OPERATION_RATIO_METRIC)

      val syncAttemptsMetric = metrics.find { it.name == "edpa.event_group.sync_attempts" }
      val syncSuccessMetric = metrics.find { it.name == "edpa.event_group.sync_success" }
      val invalidEventGroupFailureMetric =
        metrics.find { it.name == "edpa.event_group.invalid_event_group_failure" }

      // No attempt should be recorded (validation happens before syncEventGroupItem)
      if (syncAttemptsMetric != null) {
        assertThat(syncAttemptsMetric.longSumData.points).isEmpty()
      }

      // Invalid event group failure should be recorded
      assertThat(invalidEventGroupFailureMetric).isNotNull()
      assertThat(invalidEventGroupFailureMetric!!.description)
        .isEqualTo("Number of Event Groups that failed validation")
      val invalidPoint = invalidEventGroupFailureMetric.longSumData.points.single()
      assertThat(invalidPoint.value).isEqualTo(1)
      assertThat(invalidPoint.attributes.get(AttributeKey.stringKey("failure_reason")))
        .isEqualTo("validation_failure")

      // No success metrics should be recorded (validation failed)
      if (syncSuccessMetric != null) {
        assertThat(syncSuccessMetric.longSumData.points).isEmpty()
      }
    }
  }

  @Test
  fun `creates EventGroupSync span with correct attributes`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-123",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val spans = getSpans()
      val syncSpans = spans.filter { it.name == "EventGroupSync" }

      // Should have exactly one EventGroupSync span
      assertThat(syncSpans).hasSize(1)

      val syncSpan = syncSpans.first()
      assertThat(syncSpan.attributes.get(AttributeKey.stringKey("data_provider_name")))
        .isEqualTo("dataProviders/test-edp-123")
      assertThat(syncSpan.attributes.get(AttributeKey.stringKey("source"))).isEqualTo("kingdom")
      assertThat(syncSpan.status.statusCode).isEqualTo(StatusCode.OK)
    }
  }

  @Test
  fun `creates EventGroupSync Item span for each event group`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-456",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val spans = getSpans()
      val itemSpans = spans.filter { it.name == "EventGroupSync.Item" }

      // Should have one span per event group (3 in CAMPAIGNS)
      assertThat(itemSpans).hasSize(4)

      // All spans should have the correct attributes and status
      itemSpans.forEach { span ->
        assertThat(span.attributes.get(AttributeKey.stringKey("data_provider_name")))
          .isEqualTo("dataProviders/test-edp-456")
        assertThat(span.attributes.get(AttributeKey.stringKey("event_group_reference_id")))
          .isNotEmpty()
        assertThat(span.status.statusCode).isEqualTo(StatusCode.OK)
      }

      // Verify specific event group reference IDs
      val refIds =
        itemSpans
          .map { it.attributes.get(AttributeKey.stringKey("event_group_reference_id")) }
          .toSet()
      assertThat(refIds).containsExactly("reference-id-1", "reference-id-2", "reference-id-3")
    }
  }

  @Test
  fun `does not create Item span when validation fails early`() {
    runBlocking {
      val invalidEventGroup = eventGroup {
        eventGroupReferenceId = "invalid-ref-id"
        measurementConsumer = "" // Invalid - empty
        mediaTypes += listOf(MediaType.OTHER)
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
      }

      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-error",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(invalidEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val spans = getSpans()
      val itemSpans = spans.filter { it.name == "EventGroupSync.Item" }

      // No Item span should be created (validation happens before syncEventGroupItem)
      assertThat(itemSpans).isEmpty()

      // But the main EventGroupSync span should exist
      val syncSpans = spans.filter { it.name == "EventGroupSync" }
      assertThat(syncSpans).hasSize(1)
    }
  }

  @Test
  fun `parent EventGroupSync span remains OK even when item fails`() {
    runBlocking {
      val invalidEventGroup = eventGroup {
        eventGroupReferenceId = "invalid-ref-id"
        measurementConsumer = "" // Invalid - empty
        mediaTypes += listOf(MediaType.OTHER)
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
      }

      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-parent-ok",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(invalidEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val spans = getSpans()
      val syncSpans = spans.filter { it.name == "EventGroupSync" }

      assertThat(syncSpans).hasSize(1)

      // Parent span should be OK even though item failed
      val syncSpan = syncSpans.first()
      assertThat(syncSpan.status.statusCode).isEqualTo(StatusCode.OK)
    }
  }

  @Test
  fun `metrics do not contain event_group_reference_id attribute`() {
    runBlocking {
      val eventGroupSync =
        EventGroupSync(
          "dataProviders/test-edp-no-high-cardinality",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          CAMPAIGNS.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      val metrics = getMetrics()

      // Check all EDPA event group metrics
      val edpaMetrics = metrics.filter { it.name.startsWith("edpa.event_group") }

      edpaMetrics.forEach { metric ->
        when (metric.name) {
          "edpa.event_group.sync_attempts",
          "edpa.event_group.sync_success",
          "edpa.event_group.sync_failure" -> {
            metric.longSumData.points.forEach { point ->
              // Should NOT have event_group_reference_id
              assertThat(point.attributes.get(AttributeKey.stringKey("event_group_reference_id")))
                .isNull()
              // Should have data_provider_name
              assertThat(point.attributes.get(AttributeKey.stringKey("data_provider_name")))
                .isNotNull()
            }
          }
          "edpa.event_group.sync_latency" -> {
            metric.histogramData.points.forEach { point ->
              // Should NOT have event_group_reference_id
              assertThat(point.attributes.get(AttributeKey.stringKey("event_group_reference_id")))
                .isNull()
              // Should have data_provider_name
              assertThat(point.attributes.get(AttributeKey.stringKey("data_provider_name")))
                .isNotNull()
            }
          }
        }
      }
    }
  }

  // ClientAccount resolution tests

  @Test
  fun `sync with client_account_reference_id resolves to measurement consumer`() {
    val eventGroupWithClientRef = eventGroup {
      eventGroupReferenceId = "reference-id-resolved"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-resolved"
            campaign = "campaign-resolved"
          }
        }
      }
      clientAccountReferenceId = "client-ref-1"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithClientRef).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    runBlocking { eventGroupSync.sync().collect() }

    // Verify that ClientAccounts service was called
    verifyBlocking(clientAccountsServiceMock, times(1)) { listClientAccounts(any()) }

    // Verify that EventGroup was created with the resolved measurement consumer
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    assertThat(createCaptor.firstValue.requestsList.single().eventGroup.measurementConsumer)
      .isEqualTo("measurementConsumers/measurement-consumer-1")
  }

  @Test
  fun `sync with both measurement_consumer and client_account_reference_id uses both`() {
    val eventGroupWithBoth = eventGroup {
      eventGroupReferenceId = "reference-id-both"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-both"
            campaign = "campaign-both"
          }
        }
      }
      measurementConsumer = "measurementConsumers/direct-consumer"
      clientAccountReferenceId = "client-ref-1"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithBoth).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val result = runBlocking { eventGroupSync.sync().toList() }

    // Verify that ClientAccounts service WAS called (both mappings are used)
    verifyBlocking(clientAccountsServiceMock, times(1)) { listClientAccounts(any()) }

    // Verify that EventGroups were created for BOTH the direct MC and the looked-up MC
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }

    val measurementConsumers =
      createCaptor.firstValue.requestsList.map { it.eventGroup.measurementConsumer }
    assertThat(measurementConsumers)
      .containsExactly(
        "measurementConsumers/direct-consumer",
        "measurementConsumers/measurement-consumer-1",
      )

    // Verify two results were returned
    assertThat(result).hasSize(2)
  }

  @Test
  fun `sync skips event group when client_account_reference_id has no match`() {
    val eventGroupWithNoMatch = eventGroup {
      eventGroupReferenceId = "reference-id-no-match"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-no-match"
            campaign = "campaign-no-match"
          }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithNoMatch).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val result = runBlocking { eventGroupSync.sync().toList() }

    // Verify that ClientAccounts service was called
    verifyBlocking(clientAccountsServiceMock, times(1)) { listClientAccounts(any()) }

    // Verify that EventGroup was NOT created
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }

    // Verify no results were returned
    assertThat(result).isEmpty()
  }

  @Test
  fun `sync creates event groups for all measurement consumers when client_account_reference_id has multiple matches`() {
    val eventGroupWithMultiple = eventGroup {
      eventGroupReferenceId = "reference-id-multiple"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-multiple"
            campaign = "campaign-multiple"
          }
        }
      }
      clientAccountReferenceId = "client-ref-multiple"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithMultiple).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val result = runBlocking { eventGroupSync.sync().toList() }

    // Verify that ClientAccounts service was called
    verifyBlocking(clientAccountsServiceMock, times(1)) { listClientAccounts(any()) }

    // Verify that EventGroups were created for BOTH measurement consumers
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }

    val measurementConsumers =
      createCaptor.firstValue.requestsList.map { it.eventGroup.measurementConsumer }
    assertThat(measurementConsumers)
      .containsExactly(
        "measurementConsumers/measurement-consumer-1",
        "measurementConsumers/measurement-consumer-2",
      )

    // Verify two results were returned (one for each measurement consumer)
    assertThat(result).hasSize(2)
  }

  @Test
  fun `sync maps one entity key to distinct resources for all matched measurement consumers`() {
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList
        batchCreateEventGroupsResponse {
          eventGroups +=
            requests.map { request ->
              val source = request.eventGroup
              cmmsEventGroup {
                name =
                  "dataProviders/edp/eventGroups/" +
                    source.measurementConsumer.substringAfterLast("/")
                measurementConsumer = source.measurementConsumer
                entityKey = source.entityKey
                eventGroupMetadata = source.eventGroupMetadata
                dataAvailabilityInterval = source.dataAvailabilityInterval
                mediaTypes += source.mediaTypesList
              }
            }
        }
      }
    val source = eventGroup {
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "campaign-123"
      }
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      clientAccountReferenceId = "client-ref-multiple"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(source).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val mappings = runBlocking { eventGroupSync.sync().toList() }

    assertThat(mappings.map { it.entityKey }).containsExactly(source.entityKey, source.entityKey)
    assertThat(mappings.map { it.eventGroupResource })
      .containsExactly(
        "dataProviders/edp/eventGroups/measurement-consumer-1",
        "dataProviders/edp/eventGroups/measurement-consumer-2",
      )
    assertThat(mappings.all { it.eventGroupReferenceId.isEmpty() }).isTrue()
  }

  @Test
  fun `records unmapped metric when event group cannot be resolved`() {
    runBlocking {
      val unmappableEventGroup = eventGroup {
        eventGroupReferenceId = "reference-id-unmapped"
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "brand-unmapped"
              campaign = "campaign-unmapped"
            }
          }
        }
        clientAccountReferenceId = "client-ref-nonexistent"
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.OTHER)
      }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(unmappableEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      eventGroupSync.sync().collect()

      val metrics = getMetrics()
      val unmappedMetric = metrics.find { it.name == "edpa.event_group.unmapped" }

      assertThat(unmappedMetric).isNotNull()
      assertThat(unmappedMetric!!.description)
        .isEqualTo("Number of Event Groups that could not be mapped to any MeasurementConsumer")
      assertThat(unmappedMetric.longSumData.points.sumOf { it.value }).isEqualTo(1)

      val syncFailureMetric = metrics.find { it.name == "edpa.event_group.sync_failure" }
      assertThat(syncFailureMetric).isNotNull()
      assertThat(syncFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)

      // Verify no EventGroup was created
      verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    }
  }

  @Test
  fun `sync continues processing after unresolved measurement consumer`() {
    runBlocking {
      val unmappableEventGroup = eventGroup {
        eventGroupReferenceId = "reference-id-unmapped"
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "brand-unmapped"
              campaign = "campaign-unmapped"
            }
          }
        }
        clientAccountReferenceId = "client-ref-nonexistent"
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.OTHER)
      }

      val validEventGroup = eventGroup {
        eventGroupReferenceId = "reference-id-1"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "brand-1"
              campaign = "campaign-1"
            }
          }
        }
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
      }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(unmappableEventGroup, validEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      val result = eventGroupSync.sync().toList()

      assertThat(result).hasSize(1)
      assertThat(result[0].eventGroupReferenceId).isEqualTo("reference-id-1")

      val metrics = getMetrics()
      val syncFailureMetric = metrics.find { it.name == "edpa.event_group.sync_failure" }
      assertThat(syncFailureMetric).isNotNull()
      assertThat(syncFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)

      val syncSuccessMetric = metrics.find { it.name == "edpa.event_group.sync_success" }
      assertThat(syncSuccessMetric).isNotNull()
      assertThat(syncSuccessMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)
    }
  }

  @Test
  fun `throws exception if API returns malformed value`() {
    wheneverBlocking { clientAccountsServiceMock.listClientAccounts(any()) }
      .thenThrow(StatusRuntimeException(io.grpc.Status.INTERNAL.withDescription("API error")))

    val eventGroupWithFailingLookup = eventGroup {
      eventGroupReferenceId = "reference-id-failing"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-failing"
            campaign = "campaign-failing"
          }
        }
      }
      clientAccountReferenceId = "client-ref-failing"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithFailingLookup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    assertFailsWith<Exception> { runBlocking { eventGroupSync.sync().toList() } }
  }

  @Test
  fun `sync skips event group with malformed measurement_consumer and records failure`() {
    runBlocking {
      val malformedEventGroup = eventGroup {
        eventGroupReferenceId = "120238654476370672"
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "UNKNOWN"
              campaign = "New Traffic Campaign"
            }
          }
        }
        measurementConsumer = "measurementConsumers/"
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.OTHER)
      }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(malformedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      val result = eventGroupSync.sync().toList()

      assertThat(result).isEmpty()

      val metrics = getMetrics()
      val invalidMetric = metrics.find { it.name == "edpa.event_group.invalid_event_group_failure" }
      assertThat(invalidMetric).isNotNull()
      assertThat(invalidMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)

      verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    }
  }

  @Test
  fun `does not delete event groups when account linkage is removed and fewer MCs are mapped`() {
    val clientAccountsMock: ClientAccountsCoroutineImplBase = mockService {
      onBlocking { listClientAccounts(any<ListClientAccountsRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListClientAccountsRequest>(0)
          when (request.filter.clientAccountReferenceId) {
            "client-ref-reduced" ->
              listClientAccountsResponse {
                clientAccounts += clientAccount {
                  name =
                    MeasurementConsumerClientAccountKey(
                        "measurement-consumer-1",
                        "client-account-1",
                      )
                      .toName()
                  clientAccountReferenceId = "client-ref-reduced"
                }
              }
            else -> listClientAccountsResponse {}
          }
        }
    }

    val eventGroupsMock: EventGroupsCoroutineImplBase = mockService {
      onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup }
      onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation -> invocation.getArgument<CreateEventGroupRequest>(0).eventGroup }
      onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
        .thenAnswer { invocation ->
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups +=
              listOf(
                cmmsEventGroup {
                  name = "dataProviders/data-provider-1/eventGroups/resource-id-100"
                  measurementConsumer = "measurementConsumers/measurement-consumer-1"
                  eventGroupReferenceId = "reference-id-reduced"
                  mediaTypes += listOf(CmmsMediaType.OTHER)
                  eventGroupMetadata = cmmsEventGroupMetadata {
                    this.adMetadata = cmmsAdMetadata {
                      this.campaignMetadata = cmmsCampaignMetadata {
                        brandName = "brand-reduced"
                        campaignName = "campaign-reduced"
                      }
                    }
                  }
                  dataAvailabilityInterval = interval {
                    startTime = timestamp { seconds = 200 }
                    endTime = timestamp { seconds = 300 }
                  }
                },
                cmmsEventGroup {
                  name = "dataProviders/data-provider-1/eventGroups/resource-id-101"
                  measurementConsumer = "measurementConsumers/measurement-consumer-2"
                  eventGroupReferenceId = "reference-id-reduced"
                  mediaTypes += listOf(CmmsMediaType.OTHER)
                  eventGroupMetadata = cmmsEventGroupMetadata {
                    this.adMetadata = cmmsAdMetadata {
                      this.campaignMetadata = cmmsCampaignMetadata {
                        brandName = "brand-reduced"
                        campaignName = "campaign-reduced"
                      }
                    }
                  }
                  dataAvailabilityInterval = interval {
                    startTime = timestamp { seconds = 200 }
                    endTime = timestamp { seconds = 300 }
                  }
                },
              )
          }
        }
    }

    val testRule = GrpcTestServerRule {
      addService(eventGroupsMock)
      addService(clientAccountsMock)
      addService(unlinkedClientAccountsServiceMock)
    }

    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          val eventGroupWithReducedMapping = eventGroup {
            eventGroupReferenceId = "reference-id-reduced"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand-reduced"
                  campaign = "campaign-reduced"
                }
              }
            }
            clientAccountReferenceId = "client-ref-reduced"
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.OTHER)
          }

          val eventGroupSync =
            EventGroupSync(
              "edp-name",
              EventGroupsCoroutineStub(testRule.channel),
              ClientAccountsCoroutineStub(testRule.channel),
              UnlinkedClientAccountsCoroutineStub(testRule.channel),
              listOf(eventGroupWithReducedMapping).asFlow(),
              MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
              100,
              entityKeyTypes = emptyList(),
              eventGroupReferenceIdEntityKeyMapping = null,
            )

          runBlocking { eventGroupSync.sync().collect() }

          verifyBlocking(eventGroupsMock, times(0)) { batchUpdateEventGroups(any()) }
          verifyBlocking(eventGroupsMock, times(0)) { deleteEventGroup(any()) }
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `sync skips delete and records metric when DELETED event group has no entity key`() {
    runBlocking {
      val deletedEventGroup = eventGroup {
        eventGroupReferenceId = "reference-id-1"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        state = State.DELETED
      }
      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(deletedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().collect()

      verifyBlocking(eventGroupsServiceMock, times(0)) { deleteEventGroup(any()) }

      val metrics = getMetrics()
      val invalidMetric =
        metrics.firstOrNull { it.name == "edpa.event_group.invalid_event_group_failure" }
      assertThat(invalidMetric).isNotNull()
    }
  }

  @Test
  fun `sync matches by entity key when reference ID changes`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/eg-creative-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "old-ref-id"
            mediaTypes += CmmsMediaType.VIDEO
            eventGroupMetadata = cmmsEventGroupMetadata {
              this.adMetadata = cmmsAdMetadata {
                this.campaignMetadata = cmmsCampaignMetadata {
                  brandName = "brand-1"
                  campaignName = "campaign-1"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            this.entityKey = cmmsEntityKey {
              entityType = "creative-id"
              entityId = "edpa-eg-creative-id-1"
            }
          }
        }
      }

    val sourceEventGroup = eventGroup {
      eventGroupReferenceId = "new-ref-id"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-1"
            campaign = "campaign-1"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative-id"
        entityId = "edpa-eg-creative-id-1"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(sourceEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative-id"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val results = runBlocking { eventGroupSync.sync().toList() }

    assertThat(results).hasSize(1)

    val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchUpdateEventGroups(updateCaptor.capture())
    }
    val updated = updateCaptor.firstValue.requestsList.single().eventGroup
    assertThat(updated.eventGroupReferenceId).isEqualTo("new-ref-id")
    assertThat(updated.entityKey.entityType).isEqualTo("creative-id")
    assertThat(updated.entityKey.entityId).isEqualTo("edpa-eg-creative-id-1")

    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }

    val listCaptor = argumentCaptor<ListEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) { listEventGroups(listCaptor.capture()) }
    assertThat(listCaptor.firstValue.filter.entityTypeInList)
      .containsExactly("campaign", "creative-id")

    val failureMetric = getMetrics().firstOrNull { it.name == "edpa.event_group.sync_failure" }
    assertThat(failureMetric).isNull()
  }

  @Test
  fun `sync matches by event group reference id when entity key not present`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/eg-ref-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "ref-id-1"
            mediaTypes += CmmsMediaType.VIDEO
            eventGroupMetadata = cmmsEventGroupMetadata {
              this.adMetadata = cmmsAdMetadata {
                this.campaignMetadata = cmmsCampaignMetadata {
                  brandName = "brand-1"
                  campaignName = "campaign-1"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
          }
        }
      }

    val sourceEventGroup = eventGroup {
      eventGroupReferenceId = "ref-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-1"
            campaign = "campaign-updated"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(sourceEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val results = runBlocking { eventGroupSync.sync().toList() }

    assertThat(results).hasSize(1)

    val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchUpdateEventGroups(updateCaptor.capture())
    }
    val updated = updateCaptor.firstValue.requestsList.single().eventGroup
    assertThat(updated.eventGroupReferenceId).isEqualTo("ref-id-1")

    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }

    val failureMetric = getMetrics().firstOrNull { it.name == "edpa.event_group.sync_failure" }
    assertThat(failureMetric).isNull()
  }

  @Test
  fun `mapping upgrades existing EventGroup once across repeated syncs`() {
    var kingdomRow = cmmsEventGroup {
      name = "dataProviders/data-provider-1/eventGroups/legacy"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      eventGroupReferenceId = "123"
      mediaTypes += CmmsMediaType.VIDEO
      eventGroupMetadata = cmmsEventGroupMetadata {
        this.adMetadata = cmmsAdMetadata {
          this.campaignMetadata = cmmsCampaignMetadata {
            brandName = "old-brand"
            campaignName = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
    }
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer { listEventGroupsResponse { eventGroups += kingdomRow } }
    wheneverBlocking { eventGroupsServiceMock.batchUpdateEventGroups(any()) }
      .thenAnswer { invocation ->
        val updated =
          invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.single().eventGroup
        kingdomRow = updated
        batchUpdateEventGroupsResponse { eventGroups += updated }
      }
    val source = eventGroup {
      eventGroupReferenceId = "123"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_123"
      }
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "new-brand"
            campaign = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    fun runSync(): List<MappedEventGroup> = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    val firstResults = runSync()
    assertThat(kingdomRow.name).isEqualTo("dataProviders/data-provider-1/eventGroups/legacy")
    assertThat(kingdomRow.eventGroupReferenceId).isEqualTo("123")
    assertThat(kingdomRow.entityKey.entityType).isEqualTo("campaign")
    assertThat(kingdomRow.entityKey.entityId).isEqualTo("cp_123")
    assertThat(firstResults.single().eventGroupResource).isEqualTo(kingdomRow.name)
    assertThat(firstResults.single().eventGroupReferenceId).isEqualTo("123")
    assertThat(firstResults.single().entityKey.entityType).isEqualTo("campaign")
    assertThat(firstResults.single().entityKey.entityId).isEqualTo("cp_123")

    val secondResults = runSync()
    assertThat(secondResults.single()).isEqualTo(firstResults.single())
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }

    val listCaptor = argumentCaptor<ListEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(2)) { listEventGroups(listCaptor.capture()) }
    assertThat(listCaptor.allValues.map { it.filter.entityTypeInList })
      .containsExactly(listOf("campaign"), listOf("campaign"))
  }

  @Test
  fun `mapping deletes reference-ID-only EventGroup using supplied equivalent IDs`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/legacy"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "legacy_123"
          }
        }
      }
    val deletedEventGroup = eventGroup {
      eventGroupReferenceId = "legacy_123"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      state = State.DELETED
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_123"
      }
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(deletedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "legacy_",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    val deleteCaptor = argumentCaptor<DeleteEventGroupRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) { deleteEventGroup(deleteCaptor.capture()) }
    assertThat(deleteCaptor.firstValue.name)
      .isEqualTo("dataProviders/data-provider-1/eventGroups/legacy")
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
  }

  @Test
  fun `mapping upgrades existing EventGroups for every prefix combination`() {
    data class PrefixScenario(
      val eventGroupReferenceIdPrefix: String,
      val entityIdPrefix: String,
      val eventGroupReferenceId: String,
      val entityId: String,
    )

    val scenarios =
      listOf(
        PrefixScenario("", "", "plain-123", "plain-123"),
        PrefixScenario("ref_", "", "ref_plain-123", "plain-123"),
        PrefixScenario("", "entity_", "plain-123", "entity_plain-123"),
        PrefixScenario("ref_", "entity_", "ref_plain-123", "entity_plain-123"),
      )
    var kingdomRow: CmmsEventGroup = CmmsEventGroup.getDefaultInstance()
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer { listEventGroupsResponse { eventGroups += kingdomRow } }
    wheneverBlocking { eventGroupsServiceMock.batchUpdateEventGroups(any()) }
      .thenAnswer { invocation ->
        val updated =
          invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.single().eventGroup
        kingdomRow = updated
        batchUpdateEventGroupsResponse { eventGroups += updated }
      }

    for ((index, scenario) in scenarios.withIndex()) {
      val resourceName = "dataProviders/data-provider-1/eventGroups/prefix-$index"
      kingdomRow = cmmsEventGroup {
        name = resourceName
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        eventGroupReferenceId = scenario.eventGroupReferenceId
        mediaTypes += CmmsMediaType.VIDEO
        eventGroupMetadata = cmmsEventGroupMetadata {}
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
      }
      val source = eventGroup {
        eventGroupReferenceId = scenario.eventGroupReferenceId
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        entityKey = entityKey {
          entityType = "campaign"
          entityId = scenario.entityId
        }
        this.eventGroupMetadata = validEventGroupMetadata()
        dataAvailabilityInterval = kingdomRow.dataAvailabilityInterval
        mediaTypes += MediaType.VIDEO
      }

      val result = runBlocking {
        EventGroupSync(
            "edp-name",
            eventGroupsStub,
            clientAccountsStub,
            unlinkedClientAccountsStub,
            listOf(source).asFlow(),
            MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
            100,
            entityKeyTypes = emptyList(),
            eventGroupReferenceIdEntityKeyMapping =
              EventGroupReferenceIdEntityKeyMapping(
                entityType = "campaign",
                eventGroupReferenceIdPrefix = scenario.eventGroupReferenceIdPrefix,
                entityIdPrefix = scenario.entityIdPrefix,
              ),
          )
          .sync()
          .toList()
          .single()
      }

      assertThat(kingdomRow.name).isEqualTo(resourceName)
      assertThat(kingdomRow.eventGroupReferenceId).isEqualTo(scenario.eventGroupReferenceId)
      assertThat(kingdomRow.entityKey.entityId).isEqualTo(scenario.entityId)
      assertThat(result.eventGroupResource).isEqualTo(resourceName)
      assertThat(result.eventGroupReferenceId).isEqualTo(scenario.eventGroupReferenceId)
      assertThat(result.entityKey.entityId).isEqualTo(scenario.entityId)
    }

    verifyBlocking(eventGroupsServiceMock, times(scenarios.size)) { batchUpdateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `sync does not derive reference ID when mapping is absent`() {
    val source = eventGroup {
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_reference-id-1"
      }
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-1"
            campaign = "campaign-1"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
    }

    runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
        .sync()
        .collect()
    }

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val created = createCaptor.firstValue.requestsList.single().eventGroup
    assertThat(created.eventGroupReferenceId).isEmpty()
    assertThat(created.entityKey.entityId).isEqualTo("cp_reference-id-1")
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
  }

  @Test
  fun `mapping does not derive reference ID for another entity type`() {
    val source = eventGroup {
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "placement"
        entityId = "pl_123"
      }
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = listOf("placement"),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .collect()
    }

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val created = createCaptor.firstValue.requestsList.single().eventGroup
    assertThat(created.eventGroupReferenceId).isEmpty()
    assertThat(created.entityKey.entityType).isEqualTo("placement")
    assertThat(created.entityKey.entityId).isEqualTo("pl_123")
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
  }

  @Test
  fun `mapping rejects entity-key-only input when entity prefix is empty`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/legacy"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "123"
          }
        }
      }
    val source = eventGroup {
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_123"
      }
      this.eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    val invalidMetric =
      getMetrics().single { it.name == "edpa.event_group.invalid_event_group_failure" }
    val invalidPoint = invalidMetric.longSumData.points.single()
    assertThat(invalidPoint.value).isEqualTo(1)
    assertThat(invalidPoint.attributes.get(AttributeKey.stringKey("failure_reason")))
      .isEqualTo("reference_id_missing")
  }

  @Test
  fun `mapping rejects mapped entity ID without configured prefix`() {
    val source = eventGroup {
      eventGroupReferenceId = "123"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "123"
      }
      this.eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    val invalidMetric =
      getMetrics().single { it.name == "edpa.event_group.invalid_event_group_failure" }
    val invalidPoint = invalidMetric.longSumData.points.single()
    assertThat(invalidPoint.value).isEqualTo(1)
    assertThat(invalidPoint.attributes.get(AttributeKey.stringKey("failure_reason")))
      .isEqualTo("entity_id_prefix_mismatch")
  }

  @Test
  fun `mapping rejects entity ID that maps to blank reference ID`() {
    val source = eventGroup {
      eventGroupReferenceId = "123"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_"
      }
      this.eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    val invalidMetric =
      getMetrics().single { it.name == "edpa.event_group.invalid_event_group_failure" }
    val invalidPoint = invalidMetric.longSumData.points.single()
    assertThat(invalidPoint.value).isEqualTo(1)
    assertThat(invalidPoint.attributes.get(AttributeKey.stringKey("failure_reason")))
      .isEqualTo("mapped_reference_id_blank")
  }

  @Test
  fun `mapping rejects source identifiers that do not exactly match`() {
    val source = eventGroup {
      eventGroupReferenceId = "124"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_123"
      }
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    val invalidMetric =
      getMetrics().single { it.name == "edpa.event_group.invalid_event_group_failure" }
    val invalidPoint = invalidMetric.longSumData.points.single()
    assertThat(invalidPoint.value).isEqualTo(1)
    assertThat(invalidPoint.attributes.get(AttributeKey.stringKey("failure_reason")))
      .isEqualTo("reference_id_mismatch")
  }

  @Test
  fun `mapping rejects identifiers that resolve to different existing EventGroups`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/by-entity"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            entityKey = cmmsEntityKey {
              entityType = "campaign"
              entityId = "cp_123"
            }
          }
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/by-reference"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "123"
          }
        }
      }
    val source = eventGroup {
      eventGroupReferenceId = "123"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_123"
      }
      this.eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
  }

  @Test
  fun `mapping rejects conflicting identifiers on existing EventGroups`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/conflicting-reference"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "999"
            entityKey = cmmsEntityKey {
              entityType = "campaign"
              entityId = "cp_123"
            }
          }
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/conflicting-entity"
            measurementConsumer = "measurementConsumers/measurement-consumer-2"
            eventGroupReferenceId = "123"
            entityKey = cmmsEntityKey {
              entityType = "campaign"
              entityId = "cp_999"
            }
          }
        }
      }
    fun source(measurementConsumer: String): EdpaEventGroup = eventGroup {
      eventGroupReferenceId = "123"
      this.measurementConsumer = measurementConsumer
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "cp_123"
      }
      this.eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val results = runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(
              source("measurementConsumers/measurement-consumer-1"),
              source("measurementConsumers/measurement-consumer-2"),
            )
            .asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "campaign",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "cp_",
            ),
        )
        .sync()
        .toList()
    }

    assertThat(results).isEmpty()
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    val metrics = getMetrics()
    val failureMetric = metrics.single { it.name == "edpa.event_group.sync_failure" }
    assertThat(failureMetric.longSumData.points.sumOf { it.value }).isEqualTo(2)
    assertThat(metrics.map { it.name }).doesNotContain(RUN_OPERATION_RATIO_METRIC)
  }

  @Test
  fun `mapping lists both legacy and mapped entity types`() {
    runBlocking {
      EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          emptyList<EdpaEventGroup>().asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping =
            EventGroupReferenceIdEntityKeyMapping(
              entityType = "placement",
              eventGroupReferenceIdPrefix = "",
              entityIdPrefix = "pl_",
            ),
        )
        .sync()
        .collect()
    }

    val listCaptor = argumentCaptor<ListEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) { listEventGroups(listCaptor.capture()) }
    assertThat(listCaptor.firstValue.filter.entityTypeInList)
      .containsExactly("campaign", "placement")
      .inOrder()
  }

  @Test
  fun `sync records an individual create failure after a batch conflict`() {
    wheneverBlocking {
        eventGroupsServiceMock.batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
      }
      .thenAnswer {
        throw StatusException(
          Status.ALREADY_EXISTS.withDescription(
            "EventGroup already exists with entity key (creative-id, edpa-eg-creative-id-1)"
          )
        )
      }
    // The batch failure falls back to a per-item create, which fails the same way.
    wheneverBlocking { eventGroupsServiceMock.createEventGroup(any<CreateEventGroupRequest>()) }
      .thenAnswer {
        throw StatusException(
          Status.ALREADY_EXISTS.withDescription(
            "EventGroup already exists with entity key (creative-id, edpa-eg-creative-id-1)"
          )
        )
      }

    val sourceEventGroup = eventGroup {
      eventGroupReferenceId = "creative-id-edpa-eg-creative-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-1"
            campaign = "campaign-1"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative-id"
        entityId = "edpa-eg-creative-id-1"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(sourceEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative-id"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val results = runBlocking { eventGroupSync.sync().toList() }
    val ratio =
      getMetrics().single { it.name == RUN_OPERATION_RATIO_METRIC }.histogramData.points.single()
    assertThat(ratio.count).isEqualTo(1)
    assertThat(ratio.sum).isEqualTo(1.0)
    assertThat(ratio.boundaries).contains(0.05)
    assertThat(ratio.attributes.get(AttributeKey.stringKey("operation"))).isEqualTo("create")
    assertThat(ratio.attributes.get(AttributeKey.stringKey("data_provider_name")))
      .isEqualTo("edp-name")

    assertThat(results).isEmpty()

    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }

    val listCaptor = argumentCaptor<ListEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) { listEventGroups(listCaptor.capture()) }
    assertThat(listCaptor.firstValue.filter.entityTypeInList)
      .containsExactly("campaign", "creative-id")

    val metrics = getMetrics()
    val failureMetric = metrics.firstOrNull { it.name == "edpa.event_group.sync_failure" }
    assertThat(failureMetric).isNotNull()
    assertThat(failureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)

    val point = failureMetric.longSumData.points.first()
    assertThat(point.attributes.get(AttributeKey.stringKey("error_type")))
      .isEqualTo("ALREADY_EXISTS")
    assertThat(point.attributes.get(AttributeKey.stringKey("event_group_reference_id")))
      .isEqualTo("creative-id-edpa-eg-creative-id-1")
    assertThat(point.attributes.get(AttributeKey.stringKey("entity_type"))).isEqualTo("creative-id")
    assertThat(point.attributes.get(AttributeKey.stringKey("entity_id")))
      .isEqualTo("edpa-eg-creative-id-1")
  }

  private fun operationRatios() =
    getMetrics()
      .singleOrNull { it.name == RUN_OPERATION_RATIO_METRIC }
      ?.histogramData
      ?.points
      .orEmpty()
      .associateBy { it.attributes.get(AttributeKey.stringKey("operation")) }

  @Test
  fun `sync reports a failed create separately from successful updates`() = runBlocking {
    val provider = "dataProviders/test-edp-operation-ratios"
    val consumer = "measurementConsumers/measurement-consumer-1"
    val availability = interval {
      startTime = timestamp { seconds = 200 }
      endTime = timestamp { seconds = 300 }
    }
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups +=
            (1..99).map { index ->
              cmmsEventGroup {
                name = "$provider/eventGroups/resource-$index"
                measurementConsumer = consumer
                eventGroupReferenceId = "existing-$index"
                dataAvailabilityInterval = availability
                mediaTypes += CmmsMediaType.VIDEO
              }
            }
        }
      }
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
    wheneverBlocking { eventGroupsServiceMock.createEventGroup(any()) }
      .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
    wheneverBlocking {
        eventGroupsServiceMock.batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>())
      }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<BatchUpdateEventGroupsRequest>(0)
        batchUpdateEventGroupsResponse { eventGroups += request.requestsList.map { it.eventGroup } }
      }

    fun changedGroup(referenceId: String) = eventGroup {
      eventGroupReferenceId = referenceId
      measurementConsumer = consumer
      eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = availability
      mediaTypes += MediaType.VIDEO
    }

    val inputs = listOf(changedGroup("new")) + (1..99).map { changedGroup("existing-$it") }
    val eventGroupSync =
      EventGroupSync(
        provider,
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        inputs.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    assertThat(eventGroupSync.sync().toList()).hasSize(99)
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(1)) { createEventGroup(any()) }
    verifyBlocking(eventGroupsServiceMock, times(2)) { batchUpdateEventGroups(any()) }

    val ratios = operationRatios()
    assertThat(ratios.keys).containsExactly("create", "update")
    assertThat(ratios.getValue("create").sum).isEqualTo(1.0)
    assertThat(ratios.getValue("update").sum).isEqualTo(0.0)
    for (ratio in ratios.values) {
      assertThat(ratio.count).isEqualTo(1L)
      assertThat(ratio.attributes.get(AttributeKey.stringKey("data_provider_name")))
        .isEqualTo(provider)
    }
  }

  @Test
  fun `sync records successful and failed deletes once before propagating the delete error`() =
    runBlocking {
      val provider = "dataProviders/test-edp-aborted-delete"
      val consumer = "measurementConsumers/measurement-consumer-1"
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups +=
              listOf("first", "broken", "not-reached").map { id ->
                cmmsEventGroup {
                  name = "$provider/eventGroups/$id"
                  measurementConsumer = consumer
                  eventGroupReferenceId = id
                  entityKey = cmmsEntityKey {
                    entityType = "campaign"
                    entityId = id
                  }
                }
              }
          }
        }
      wheneverBlocking { eventGroupsServiceMock.deleteEventGroup(any<DeleteEventGroupRequest>()) }
        .thenAnswer { invocation ->
          if (invocation.getArgument<DeleteEventGroupRequest>(0).name.endsWith("/broken")) {
            throw StatusException(Status.PERMISSION_DENIED)
          }
          cmmsEventGroup {}
        }

      fun deleted(id: String) = eventGroup {
        eventGroupReferenceId = id
        measurementConsumer = consumer
        state = State.DELETED
        entityKey = entityKey {
          entityType = "campaign"
          entityId = id
        }
      }
      val bufferedCreate = eventGroup {
        eventGroupReferenceId = "would-be-created"
        measurementConsumer = consumer
        eventGroupMetadata = validEventGroupMetadata()
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += MediaType.VIDEO
      }
      val eventGroupSync =
        EventGroupSync(
          provider,
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(
              bufferedCreate,
              deleted("no-match"),
              deleted("first"),
              deleted("broken"),
              deleted("not-reached"),
            )
            .asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      val error = assertFailsWith<StatusException> { eventGroupSync.sync().collect() }
      assertThat(error.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
      verifyBlocking(eventGroupsServiceMock, times(2)) { deleteEventGroup(any()) }
      verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
      val ratios = operationRatios()
      assertThat(ratios.keys).containsExactly("delete")
      val ratio = ratios.getValue("delete")
      assertThat(ratio.count).isEqualTo(1L)
      assertThat(ratio.sum).isEqualTo(0.5)
      assertThat(ratio.attributes.get(AttributeKey.stringKey("data_provider_name")))
        .isEqualTo(provider)
    }

  @Test
  fun `sync does not count writes rejected by the guard before the RPC`() = runBlocking {
    val provider = "dataProviders/test-edp-write-guard"
    val consumer = "measurementConsumers/measurement-consumer-1"
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenReturn(
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "$provider/eventGroups/existing"
            measurementConsumer = consumer
            eventGroupReferenceId = "existing"
            entityKey = cmmsEntityKey {
              entityType = "campaign"
              entityId = "existing"
            }
          }
        }
      )

    fun input(id: String) = eventGroup {
      eventGroupReferenceId = id
      measurementConsumer = consumer
      entityKey = entityKey {
        entityType = "campaign"
        entityId = id
      }
      eventGroupMetadata = validEventGroupMetadata()
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.VIDEO
    }

    val guardError = IllegalArgumentException("Source generation changed before publishing")
    for (item in
      listOf(input("new"), input("existing"), input("existing").copy { state = State.DELETED })) {
      var sourceGenerationChanged = false
      val guardedThrottler =
        object : Throttler {
          override suspend fun <T> onReady(block: suspend () -> T): T {
            if (sourceGenerationChanged) throw guardError
            return block()
          }
        }
      val source = flow {
        sourceGenerationChanged = true
        emit(item)
      }
      val eventGroupSync =
        EventGroupSync(
          provider,
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          source,
          guardedThrottler,
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )

      val error = assertFailsWith<RuntimeException> { eventGroupSync.sync().collect() }
      assertThat(error.cause ?: error).isSameInstanceAs(guardError)
      assertThat(operationRatios()).isEmpty()
    }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchUpdateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { deleteEventGroup(any()) }
  }

  @Test
  fun `sync retains failed batch outcomes when the guard blocks individual retries`() =
    runBlocking {
      val provider = "dataProviders/test-edp-guarded-fallback"
      val consumer = "measurementConsumers/measurement-consumer-1"
      val oldIds = listOf("update-one", "update-two")
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
        .thenReturn(
          listEventGroupsResponse {
            eventGroups +=
              oldIds.map { id ->
                cmmsEventGroup {
                  name = "$provider/eventGroups/$id"
                  measurementConsumer = consumer
                  eventGroupReferenceId = id
                }
              }
          }
        )

      var sourceGenerationChanged = false
      val guardedThrottler =
        object : Throttler {
          override suspend fun <T> onReady(block: suspend () -> T): T {
            require(!sourceGenerationChanged) { "Source generation changed before publishing" }
            return block()
          }
        }
      wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
        .thenThrow(Status.INVALID_ARGUMENT.asRuntimeException())
      wheneverBlocking { eventGroupsServiceMock.createEventGroup(any<CreateEventGroupRequest>()) }
        .thenAnswer { invocation ->
          sourceGenerationChanged = true
          invocation.getArgument<CreateEventGroupRequest>(0).eventGroup
        }
      wheneverBlocking { eventGroupsServiceMock.batchUpdateEventGroups(any()) }
        .thenAnswer {
          sourceGenerationChanged = true
          throw Status.INVALID_ARGUMENT.asRuntimeException()
        }

      suspend fun sync(ids: List<String>) {
        sourceGenerationChanged = false
        val items =
          ids.map { id ->
            eventGroup {
              eventGroupReferenceId = id
              measurementConsumer = consumer
              eventGroupMetadata = validEventGroupMetadata()
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              mediaTypes += MediaType.VIDEO
            }
          }
        EventGroupSync(
            provider,
            eventGroupsStub,
            clientAccountsStub,
            unlinkedClientAccountsStub,
            items.asFlow(),
            guardedThrottler,
            100,
            entityKeyTypes = emptyList(),
            eventGroupReferenceIdEntityKeyMapping = null,
          )
          .sync()
          .collect()
      }

      sync(listOf("create-one", "create-two"))
      sync(oldIds)

      verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
      verifyBlocking(eventGroupsServiceMock, times(1)) { createEventGroup(any()) }
      verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
      verifyBlocking(eventGroupsServiceMock, times(0)) { updateEventGroup(any()) }
      val ratios = operationRatios()
      assertThat(ratios.keys).containsExactly("create", "update")
      assertThat(ratios.getValue("create").count).isEqualTo(1L)
      assertThat(ratios.getValue("create").sum).isEqualTo(0.5)
      assertThat(ratios.getValue("update").count).isEqualTo(1L)
      assertThat(ratios.getValue("update").sum).isEqualTo(1.0)
    }

  @Test
  fun `sync preserves the strict failure boundary for each run independently`() = runBlocking {
    wheneverBlocking {
        eventGroupsServiceMock.batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
      }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<BatchCreateEventGroupsRequest>(0)
        if (request.requestsList.any { it.eventGroup.eventGroupReferenceId == "bad" }) {
          throw Status.INVALID_ARGUMENT.asException()
        }
        batchCreateEventGroupsResponse { eventGroups += request.requestsList.map { it.eventGroup } }
      }
    wheneverBlocking { eventGroupsServiceMock.createEventGroup(any<CreateEventGroupRequest>()) }
      .thenAnswer { invocation ->
        val group = invocation.getArgument<CreateEventGroupRequest>(0).eventGroup
        if (group.eventGroupReferenceId == "bad") throw Status.INVALID_ARGUMENT.asException()
        group
      }

    fun input(referenceId: String) = eventGroup {
      eventGroupReferenceId = referenceId
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += MediaType.OTHER
    }

    suspend fun syncRun(inputs: List<EventGroup>) {
      EventGroupSync(
          "one-provider",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          inputs.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
        .syncWithCompleteEventGroupMap()
        .collect()
    }

    val good = (1..40).map { input("good-$it") }
    syncRun(listOf(input("bad"), good.first()) + good.take(18)) // 1/19 and one rejected duplicate.
    syncRun(listOf(input("bad")) + good.take(19)) // Exactly 5%.
    syncRun(good) // Larger clean run for the same provider.

    val point =
      getMetrics().single { it.name == RUN_OPERATION_RATIO_METRIC }.histogramData.points.single()
    assertThat(point.count).isEqualTo(3L)
    assertThat(point.attributes.get(AttributeKey.stringKey("operation"))).isEqualTo("create")
    assertThat(point.sum).isWithin(1e-9).of(1.0 / 19 + 1.0 / 20)
    val thresholdIndex = point.boundaries.indexOf(0.05)
    assertThat(thresholdIndex).isAtLeast(0)
    assertThat(point.counts.drop(thresholdIndex + 1).sum()).isEqualTo(1L)
    assertThat(point.attributes.get(AttributeKey.stringKey("data_provider_name")))
      .isEqualTo("one-provider")
  }

  @Test
  fun `sync fails when a full create batch fails transiently`() {
    // A transient/infra failure affects the whole batch, so the fallback must NOT fire 50 doomed
    // unary retries; it records one batched failure and fails the run instead.
    wheneverBlocking {
        eventGroupsServiceMock.batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
      }
      .thenAnswer {
        throw StatusException(Status.UNAVAILABLE.withDescription("kingdom unavailable"))
      }

    val sourceEventGroups =
      (1..50).map { index ->
        eventGroup {
          eventGroupReferenceId = "transient-create-$index"
          measurementConsumer = "measurementConsumers/measurement-consumer-1"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand"
                campaign = "campaign-$index"
              }
            }
          }
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        }
      }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        sourceEventGroups.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val exception =
      assertFailsWith<RuntimeException> { runBlocking { eventGroupSync.sync().toList() } }

    assertThat(exception.cause).isInstanceOf(StatusException::class.java)
    val statusException = exception.cause as StatusException
    assertThat(statusException.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    // No per-item fan-out on a transient failure.
    verifyBlocking(eventGroupsServiceMock, times(0)) { createEventGroup(any()) }

    val ratio = operationRatios().getValue("create")
    assertThat(ratio.count).isEqualTo(1L)
    assertThat(ratio.sum).isEqualTo(1.0)

    val failureMetric = getMetrics().firstOrNull { it.name == "edpa.event_group.sync_failure" }
    assertThat(failureMetric).isNotNull()
    // One batched failure counting all affected items, recorded as a single batch-level point.
    assertThat(failureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(50)
    assertThat(failureMetric.longSumData.points).hasSize(1)
    val point = failureMetric.longSumData.points.first()
    assertThat(point.attributes.get(AttributeKey.stringKey("error_type"))).isEqualTo("UNAVAILABLE")
    // Batch-level failure carries no per-item reference id.
    assertThat(point.attributes.get(AttributeKey.stringKey("event_group_reference_id"))).isNull()
  }

  @Test
  fun `sync fails when a full update batch fails transiently`() {
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups +=
            (1..50).map { index ->
              cmmsEventGroup {
                name = "dataProviders/data-provider-1/eventGroups/resource-$index"
                measurementConsumer = "measurementConsumers/measurement-consumer-1"
                eventGroupReferenceId = "transient-update-$index"
                mediaTypes += listOf(CmmsMediaType.OTHER)
                eventGroupMetadata = cmmsEventGroupMetadata {
                  this.adMetadata = cmmsAdMetadata {
                    this.campaignMetadata = cmmsCampaignMetadata {
                      brandName = "old-brand"
                      campaignName = "campaign-$index"
                    }
                  }
                }
                dataAvailabilityInterval = interval {
                  startTime = timestamp { seconds = 200 }
                  endTime = timestamp { seconds = 300 }
                }
              }
            }
        }
      }
    wheneverBlocking {
        eventGroupsServiceMock.batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>())
      }
      .thenAnswer {
        throw StatusException(Status.UNAVAILABLE.withDescription("kingdom unavailable"))
      }

    val sourceEventGroups =
      (1..50).map { index ->
        eventGroup {
          eventGroupReferenceId = "transient-update-$index"
          measurementConsumer = "measurementConsumers/measurement-consumer-1"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "new-brand"
                campaign = "campaign-$index"
              }
            }
          }
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        }
      }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        sourceEventGroups.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    val exception =
      assertFailsWith<RuntimeException> { runBlocking { eventGroupSync.sync().toList() } }

    assertThat(exception.cause).isInstanceOf(StatusException::class.java)
    val statusException = exception.cause as StatusException
    assertThat(statusException.status.code).isEqualTo(Status.Code.UNAVAILABLE)
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { updateEventGroup(any()) }

    val ratio = operationRatios().getValue("update")
    assertThat(ratio.count).isEqualTo(1L)
    assertThat(ratio.sum).isEqualTo(1.0)

    val failureMetric = getMetrics().firstOrNull { it.name == "edpa.event_group.sync_failure" }
    assertThat(failureMetric).isNotNull()
    assertThat(failureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(50)
    assertThat(failureMetric.longSumData.points).hasSize(1)
    val point = failureMetric.longSumData.points.first()
    assertThat(point.attributes.get(AttributeKey.stringKey("error_type"))).isEqualTo("UNAVAILABLE")
    assertThat(point.attributes.get(AttributeKey.stringKey("event_group_reference_id"))).isNull()
  }

  @Test
  fun `flushes creates in multiple batches when exceeding MAX_BATCH_SIZE`() {
    runBlocking {
      // 51 new EventGroups -> two batchCreateEventGroups calls of 50 and 1.
      val manyEventGroups =
        (1..51).map { i ->
          eventGroup {
            eventGroupReferenceId = "batch-ref-$i"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand"
                  campaign = "campaign"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.OTHER)
          }
        }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          manyEventGroups.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().toList()

      val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
      verifyBlocking(eventGroupsServiceMock, times(2)) {
        batchCreateEventGroups(createCaptor.capture())
      }
      assertThat(createCaptor.allValues.map { it.requestsList.size })
        .containsExactly(50, 1)
        .inOrder()
    }
  }

  @Test
  fun `flushes updates in multiple batches when exceeding MAX_BATCH_SIZE`() {
    runBlocking {
      // 51 existing EventGroups, all changed -> two batchUpdateEventGroups calls of 50 and 1.
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups +=
              (1..51).map { i ->
                cmmsEventGroup {
                  name = "dataProviders/data-provider-1/eventGroups/resource-$i"
                  measurementConsumer = "measurementConsumers/measurement-consumer-1"
                  eventGroupReferenceId = "update-ref-$i"
                  mediaTypes += listOf(CmmsMediaType.OTHER)
                  eventGroupMetadata = cmmsEventGroupMetadata {
                    this.adMetadata = cmmsAdMetadata {
                      this.campaignMetadata = cmmsCampaignMetadata {
                        brandName = "old-brand"
                        campaignName = "campaign-$i"
                      }
                    }
                  }
                  dataAvailabilityInterval = interval {
                    startTime = timestamp { seconds = 200 }
                    endTime = timestamp { seconds = 300 }
                  }
                }
              }
          }
        }

      val changedEventGroups =
        (1..51).map { i ->
          eventGroup {
            eventGroupReferenceId = "update-ref-$i"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "new-brand" // changed -> triggers an update
                  campaign = "campaign-$i"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.OTHER)
          }
        }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          changedEventGroups.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().toList()

      val updateCaptor = argumentCaptor<BatchUpdateEventGroupsRequest>()
      verifyBlocking(eventGroupsServiceMock, times(2)) {
        batchUpdateEventGroups(updateCaptor.capture())
      }
      assertThat(updateCaptor.allValues.map { it.requestsList.size })
        .containsExactly(50, 1)
        .inOrder()
    }
  }

  @Test
  fun `flushes pending writes before a delete that targets a buffered EventGroup`() {
    runBlocking {
      val callOrder = mutableListOf<String>()
      // Existing EG matched by entity key; the update below mutates it and the DELETED row targets
      // the same entity key, so the buffered update must flush before the delete executes.
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/to-update"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "keep-ref"
              mediaTypes += listOf(CmmsMediaType.OTHER)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "old-brand"
                    campaignName = "campaign"
                  }
                }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "keep-1"
              }
            }
          }
        }
      wheneverBlocking {
          eventGroupsServiceMock.batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>())
        }
        .thenAnswer { invocation ->
          callOrder.add("update")
          batchUpdateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      wheneverBlocking { eventGroupsServiceMock.deleteEventGroup(any<DeleteEventGroupRequest>()) }
        .thenAnswer { invocation ->
          callOrder.add("delete")
          cmmsEventGroup { name = invocation.getArgument<DeleteEventGroupRequest>(0).name }
        }

      val updateSource = eventGroup {
        eventGroupReferenceId = "keep-ref"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        entityKey = entityKey {
          entityType = "creative"
          entityId = "keep-1"
        }
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "new-brand" // changed -> triggers an update
              campaign = "campaign"
            }
          }
        }
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.OTHER)
      }
      val deletedEventGroup = eventGroup {
        eventGroupReferenceId = "keep-ref"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        state = State.DELETED
        entityKey = entityKey {
          entityType = "creative"
          entityId = "keep-1"
        }
      }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(updateSource, deletedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = listOf("campaign", "creative"),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      assertThat(eventGroupSync.syncWithCompleteEventGroupMap().toList()).isEmpty()

      // The delete targets the same EventGroup as the buffered update, so the update flushes first.
      assertThat(callOrder).containsExactly("update", "delete").inOrder()
    }
  }

  @Test
  fun `does not flush unrelated buffered writes on a delete`() {
    runBlocking {
      val callOrder = mutableListOf<String>()
      // Existing EG matched by entity key so the DELETED row resolves to a delete RPC. It targets a
      // different EventGroup than the buffered create, so the delete must NOT force an early flush.
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups += cmmsEventGroup {
              name = "dataProviders/data-provider-1/eventGroups/to-delete"
              measurementConsumer = "measurementConsumers/measurement-consumer-1"
              eventGroupReferenceId = "delete-ref"
              mediaTypes += listOf(CmmsMediaType.OTHER)
              eventGroupMetadata = cmmsEventGroupMetadata {
                this.adMetadata = cmmsAdMetadata {
                  this.campaignMetadata = cmmsCampaignMetadata {
                    brandName = "brand"
                    campaignName = "campaign"
                  }
                }
              }
              dataAvailabilityInterval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              this.entityKey = cmmsEntityKey {
                entityType = "creative"
                entityId = "del-1"
              }
            }
          }
        }
      wheneverBlocking {
          eventGroupsServiceMock.batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
        }
        .thenAnswer { invocation ->
          callOrder.add("create")
          batchCreateEventGroupsResponse {
            eventGroups +=
              invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                it.eventGroup
              }
          }
        }
      wheneverBlocking { eventGroupsServiceMock.deleteEventGroup(any<DeleteEventGroupRequest>()) }
        .thenAnswer { invocation ->
          callOrder.add("delete")
          cmmsEventGroup { name = invocation.getArgument<DeleteEventGroupRequest>(0).name }
        }

      val newCreate = eventGroup {
        eventGroupReferenceId = "create-ref"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "brand"
              campaign = "campaign"
            }
          }
        }
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.OTHER)
      }
      val deletedEventGroup = eventGroup {
        eventGroupReferenceId = "delete-ref"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        state = State.DELETED
        entityKey = entityKey {
          entityType = "creative"
          entityId = "del-1"
        }
      }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(newCreate, deletedEventGroup).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = listOf("campaign", "creative"),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().toList()

      // The delete runs immediately (no buffered write targets it); the create flushes at stream
      // end.
      assertThat(callOrder).containsExactly("delete", "create").inOrder()
    }
  }

  @Test
  fun `sync skips an identical duplicate input row and records invalid_event_group_failure`() {
    runBlocking {
      // Two identical input rows share every identifier (refId, entity_key). Under the unified
      // identity rule (any-shared-identifier-with-a-buffered-row = malformed input), the second is
      // logged SEVERE + counted in invalid_event_group_failure + skipped; only one batchCreate
      // request goes out.
      val duplicated = eventGroup {
        eventGroupReferenceId = "dup-ref"
        measurementConsumer = "measurementConsumers/measurement-consumer-1"
        this.eventGroupMetadata = eventGroupMetadata {
          this.adMetadata = adMetadata {
            this.campaignMetadata = campaignMetadata {
              brand = "brand"
              campaign = "campaign"
            }
          }
        }
        dataAvailabilityInterval = interval {
          startTime = timestamp { seconds = 200 }
          endTime = timestamp { seconds = 300 }
        }
        mediaTypes += listOf(MediaType.OTHER)
      }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(duplicated, duplicated).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      eventGroupSync.sync().toList()

      val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
      verifyBlocking(eventGroupsServiceMock, times(1)) {
        batchCreateEventGroups(createCaptor.capture())
      }
      assertThat(createCaptor.firstValue.requestsList).hasSize(1)

      val invalidEventGroupFailureMetric =
        getMetrics().find { it.name == "edpa.event_group.invalid_event_group_failure" }
      assertThat(invalidEventGroupFailureMetric).isNotNull()
      assertThat(invalidEventGroupFailureMetric!!.longSumData.points.sumOf { it.value })
        .isEqualTo(1)
    }
  }

  @Test
  fun `pairs created EventGroups to mappings by key when batch response is reordered`() {
    runBlocking {
      // Return the batch response in REVERSED order, with a resource name derived from the
      // reference id, to prove the fetcher pairs by key rather than by list position.
      wheneverBlocking {
          eventGroupsServiceMock.batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<BatchCreateEventGroupsRequest>(0)
          batchCreateEventGroupsResponse {
            eventGroups +=
              request.requestsList.reversed().map { subRequest ->
                cmmsEventGroup {
                  name = "resource-for-${subRequest.eventGroup.eventGroupReferenceId}"
                  eventGroupReferenceId = subRequest.eventGroup.eventGroupReferenceId
                  measurementConsumer = subRequest.eventGroup.measurementConsumer
                }
              }
          }
        }

      val newGroups =
        listOf("ng-a", "ng-b", "ng-c").map { refId ->
          eventGroup {
            eventGroupReferenceId = refId
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "brand"
                  campaign = "campaign"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.OTHER)
          }
        }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          newGroups.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      val result =
        eventGroupSync.sync().toList().map { it.eventGroupReferenceId to it.eventGroupResource }

      assertThat(result)
        .containsExactly(
          "ng-a" to "resource-for-ng-a",
          "ng-b" to "resource-for-ng-b",
          "ng-c" to "resource-for-ng-c",
        )
    }
  }

  @Test
  fun `pairs updated EventGroups to mappings by name when batch response is reordered`() {
    runBlocking {
      wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
        .thenAnswer {
          listEventGroupsResponse {
            eventGroups +=
              listOf("ua", "ub", "uc").map { refId ->
                cmmsEventGroup {
                  name = "dataProviders/data-provider-1/eventGroups/res-$refId"
                  measurementConsumer = "measurementConsumers/measurement-consumer-1"
                  eventGroupReferenceId = refId
                  mediaTypes += listOf(CmmsMediaType.OTHER)
                  eventGroupMetadata = cmmsEventGroupMetadata {
                    this.adMetadata = cmmsAdMetadata {
                      this.campaignMetadata = cmmsCampaignMetadata {
                        brandName = "old-brand"
                        campaignName = "campaign"
                      }
                    }
                  }
                  dataAvailabilityInterval = interval {
                    startTime = timestamp { seconds = 200 }
                    endTime = timestamp { seconds = 300 }
                  }
                }
              }
          }
        }
      // Reversed response; request eventGroups carry their resource name, so by-name pairing holds.
      wheneverBlocking {
          eventGroupsServiceMock.batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<BatchUpdateEventGroupsRequest>(0)
          batchUpdateEventGroupsResponse {
            eventGroups += request.requestsList.reversed().map { it.eventGroup }
          }
        }

      val changedGroups =
        listOf("ua", "ub", "uc").map { refId ->
          eventGroup {
            eventGroupReferenceId = refId
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            this.eventGroupMetadata = eventGroupMetadata {
              this.adMetadata = adMetadata {
                this.campaignMetadata = campaignMetadata {
                  brand = "new-brand" // changed -> triggers an update
                  campaign = "campaign"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            mediaTypes += listOf(MediaType.OTHER)
          }
        }

      val eventGroupSync =
        EventGroupSync(
          "edp-name",
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          changedGroups.asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = emptyList(),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
      val result =
        eventGroupSync.sync().toList().map { it.eventGroupReferenceId to it.eventGroupResource }

      assertThat(result)
        .containsExactly(
          "ua" to "dataProviders/data-provider-1/eventGroups/res-ua",
          "ub" to "dataProviders/data-provider-1/eventGroups/res-ub",
          "uc" to "dataProviders/data-provider-1/eventGroups/res-uc",
        )
    }
  }

  @Test
  fun `sync pairs entity-key-only creates correctly when batch response is out of order`() {
    // Two entity-key-only creates for the same MC. Prior pairing keyed on
    // (event_group_reference_id, measurement_consumer), which collapses to ("", mc) here — the
    // regression #4195 addresses. With shuffled response order, each MappedEventGroup must still
    // map to its own EventGroup resource.
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList
        batchCreateEventGroupsResponse {
          eventGroups +=
            requests.reversed().mapIndexed { index, req ->
              cmmsEventGroup {
                name = "dataProviders/edp/eventGroups/synced-$index"
                measurementConsumer = req.eventGroup.measurementConsumer
                eventGroupReferenceId = req.eventGroup.eventGroupReferenceId
                entityKey = req.eventGroup.entityKey
                eventGroupMetadata = req.eventGroup.eventGroupMetadata
                dataAvailabilityInterval = req.eventGroup.dataAvailabilityInterval
                mediaTypes += req.eventGroup.mediaTypesList
              }
            }
        }
      }

    val sourceA = eventGroup {
      eventGroupReferenceId = ""
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-A"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }
    val sourceB = eventGroup {
      eventGroupReferenceId = ""
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-B"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(sourceA, sourceB).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val mappings = runBlocking { eventGroupSync.sync().toList() }

    // Each MappedEventGroup must carry its own entity_key alongside the matching resource name —
    // the collision bug produced the same resource name for every row.
    val byEntityId = mappings.associateBy { it.entityKey.entityId }
    assertThat(byEntityId.keys).containsExactly("cr-A", "cr-B")
    assertThat(byEntityId.getValue("cr-A").eventGroupResource)
      .isNotEqualTo(byEntityId.getValue("cr-B").eventGroupResource)
  }

  @Test
  fun `sync pairs mixed refId-only and entity-key-only creates correctly in one batch`() {
    // Same batch mixes a legacy (refId-only) create with an entity-key-only create. Pairing must
    // pick the right identifier per row on both request and response sides.
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList
        batchCreateEventGroupsResponse {
          eventGroups +=
            requests.reversed().mapIndexed { index, req ->
              cmmsEventGroup {
                name = "dataProviders/edp/eventGroups/synced-mixed-$index"
                measurementConsumer = req.eventGroup.measurementConsumer
                eventGroupReferenceId = req.eventGroup.eventGroupReferenceId
                entityKey = req.eventGroup.entityKey
                eventGroupMetadata = req.eventGroup.eventGroupMetadata
                dataAvailabilityInterval = req.eventGroup.dataAvailabilityInterval
                mediaTypes += req.eventGroup.mediaTypesList
              }
            }
        }
      }

    val refIdOnly = eventGroup {
      eventGroupReferenceId = "legacy-ref-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val entityKeyOnly = eventGroup {
      eventGroupReferenceId = ""
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-mixed"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(refIdOnly, entityKeyOnly).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val mappings = runBlocking { eventGroupSync.sync().toList() }

    assertThat(mappings).hasSize(2)
    val legacy = mappings.single { it.eventGroupReferenceId == "legacy-ref-1" }
    val entityKeyed = mappings.single { it.entityKey.entityId == "cr-mixed" }
    assertThat(legacy.eventGroupResource).isNotEqualTo(entityKeyed.eventGroupResource)
    assertThat(legacy.entityKey.entityId).isEmpty()
    assertThat(entityKeyed.eventGroupReferenceId).isEmpty()
  }

  @Test
  fun `sync distinguishes a legacy refId of shape 'type-id' from a same-shaped entity_key`() {
    // Regression: a legacy reference id `creative-cr-1` and an entity-keyed row with
    // (entityType="creative", entityId="cr-1") under the same MC used to collide on request_id
    // because both flattened to "creative-cr-1-<mc>" — the kingdom then dedup'd them as one,
    // silently dropping the second create. Namespacing with `ref:` / `ek:` prefixes prevents this.
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList
        batchCreateEventGroupsResponse {
          eventGroups +=
            requests.mapIndexed { index, req ->
              cmmsEventGroup {
                name = "dataProviders/edp/eventGroups/collide-$index"
                measurementConsumer = req.eventGroup.measurementConsumer
                eventGroupReferenceId = req.eventGroup.eventGroupReferenceId
                entityKey = req.eventGroup.entityKey
                eventGroupMetadata = req.eventGroup.eventGroupMetadata
                dataAvailabilityInterval = req.eventGroup.dataAvailabilityInterval
                mediaTypes += req.eventGroup.mediaTypesList
              }
            }
        }
      }

    val legacyRefIdOfShapedName = eventGroup {
      eventGroupReferenceId = "creative-cr-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val entityKeyOfSameShape = eventGroup {
      eventGroupReferenceId = ""
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-1"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(legacyRefIdOfShapedName, entityKeyOfSameShape).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val mappings = runBlocking { eventGroupSync.sync().toList() }

    // Both must be created and mapped to distinct resources.
    assertThat(mappings).hasSize(2)
    val legacy = mappings.single { it.eventGroupReferenceId == "creative-cr-1" }
    val entityKeyed = mappings.single { it.entityKey.entityId == "cr-1" }
    assertThat(legacy.eventGroupResource).isNotEqualTo(entityKeyed.eventGroupResource)

    // Cross-check the request_ids the labeler generated: they must be different despite the
    // flattened forms sharing the same "creative-cr-1-mc" root.
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, atLeastOnce()) {
      batchCreateEventGroups(createCaptor.capture())
    }
    val requestIds = createCaptor.allValues.flatMap { it.requestsList.map { r -> r.requestId } }
    assertThat(requestIds.distinct().size).isEqualTo(requestIds.size)
  }

  @Test
  fun `sync skips a duplicate-pairing-key input and records invalid_event_group_failure`() {
    // Two source EventGroups share the SAME entity_key but have different reference_ids: same
    // pairing key, different request_ids. Kingdom enforces entity_key uniqueness per (DataProvider,
    // MeasurementConsumer), so this is malformed EDP input. queueEventGroupItem must skip the
    // second row (SEVERE log + invalidEventGroupFailure metric + continue) instead of taking down
    // the whole sync or silently splitting into two batches — mirroring the EventGroup validation
    // failure path.
    val duplicateEntityKeyA = eventGroup {
      eventGroupReferenceId = "ref-A"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-shared"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }
    val duplicateEntityKeyB = eventGroup {
      eventGroupReferenceId = "ref-B"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-shared"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(duplicateEntityKeyA, duplicateEntityKeyB).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val mappings = runBlocking { eventGroupSync.sync().toList() }

    // Only the first row is created; the second is skipped as invalid input.
    assertThat(mappings).hasSize(1)
    assertThat(mappings.single().eventGroupReferenceId).isEqualTo("ref-A")
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    assertThat(createCaptor.firstValue.requestsList).hasSize(1)

    // Invalid-input metric ticks by 1 for the skipped duplicate.
    val invalidEventGroupFailureMetric =
      getMetrics().find { it.name == "edpa.event_group.invalid_event_group_failure" }
    assertThat(invalidEventGroupFailureMetric).isNotNull()
    assertThat(invalidEventGroupFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)
  }

  @Test
  fun `sync does not re-create an existing EventGroup found by entity_key even if refId changed`() {
    // Migration case: an EventGroup was previously created (with any request_id shape) and is now
    // in cmms with (entity_key=(creative,cr-legacy), refId="ref-old"). The sync stream then submits
    // a row with the SAME entity_key but a DIFFERENT refId "ref-new". findExistingEventGroup must
    // find the existing row by entity_key and route to update — no batchCreate call.
    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer {
        listEventGroupsResponse {
          eventGroups += cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/existing-1"
            measurementConsumer = "measurementConsumers/measurement-consumer-1"
            eventGroupReferenceId = "ref-old"
            mediaTypes += listOf(CmmsMediaType.VIDEO)
            eventGroupMetadata = cmmsEventGroupMetadata {
              this.adMetadata = cmmsAdMetadata {
                this.campaignMetadata = cmmsCampaignMetadata {
                  brandName = "brand"
                  campaignName = "campaign"
                }
              }
            }
            dataAvailabilityInterval = interval {
              startTime = timestamp { seconds = 200 }
              endTime = timestamp { seconds = 300 }
            }
            this.entityKey = cmmsEntityKey {
              entityType = "creative"
              entityId = "cr-legacy"
            }
          }
        }
      }

    val newSourceRow = eventGroup {
      eventGroupReferenceId = "ref-new"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-legacy"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(newSourceRow).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // No create call at all — the existing row was matched by entity_key and treated as no-change
    // (this test's source row is byte-equal to the existing one apart from the refId, which the
    // sync path is expected to reconcile via update or no-op, not by creating a duplicate).
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(0)) { createEventGroup(any()) }
  }

  @Test
  fun `sync skips a row that shares an event_group_reference_id with a different entity_key`() {
    // Two rows in one sync stream share a refId but carry DIFFERENT entity_keys. Under the
    // any-shared-identifier rule this is malformed input on the refId keyspace; skip the second.
    val rowA = eventGroup {
      eventGroupReferenceId = "shared-ref"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-A"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }
    val rowB = eventGroup {
      eventGroupReferenceId = "shared-ref"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand"
            campaign = "campaign"
          }
        }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-B"
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(rowA, rowB).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = listOf("campaign", "creative"),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    val mappings = runBlocking { eventGroupSync.sync().toList() }

    // Only the first row is created (its entity_key differs from B's, so they collide only on the
    // refId keyspace; the any-shared-identifier check catches it).
    assertThat(mappings).hasSize(1)
    assertThat(mappings.single().entityKey.entityId).isEqualTo("cr-A")

    val invalidEventGroupFailureMetric =
      getMetrics().find { it.name == "edpa.event_group.invalid_event_group_failure" }
    assertThat(invalidEventGroupFailureMetric).isNotNull()
    assertThat(invalidEventGroupFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)
  }

  @Test
  fun `EDP migration from refId-only to entity_key-only preserves identity and applies updates across three syncs`() {
    // Walks the #4175 migration end-to-end from an EDP's perspective, mutating the EventGroup at
    // each phase so the update path is exercised as well as the create path:
    //
    //   Phase 1: EDP syncs with event_group_reference_id only (pre-#4195 behavior).
    //            Kingdom creates the EventGroup with entity_key unset.
    //   Phase 1b: EDP re-syncs the same refId with a MUTATED metadata field.
    //            findExistingEventGroup matches on refId, routes to update; kingdom row's
    //            metadata is updated in place. No new row created.
    //   Phase 2: EDP adds entity_key alongside refId (dual-keyed).
    //            findExistingEventGroup matches on refId, update path backfills entity_key.
    //            No new row created.
    //   Phase 2b: EDP re-syncs with the entity_key AND mutates the availability interval.
    //            findExistingEventGroup now matches on entity_key (primary lookup); update path
    //            forwards the new interval. Same row, updated.
    //   Phase 3: EDP drops refId entirely — sends only entity_key + another mutation.
    //            findExistingEventGroup matches on entity_key; update path forwards the change.
    //            Same row, updated. refId on the kingdom row keeps its historical value.
    //
    // The invariants that matter: one logical EventGroup, one kingdom resource name across all
    // phases (never duplicated), every mutation from source is reflected on the kingdom row, and
    // exactly one create call is made across all five syncs.
    val edpName = "edp-migration"
    val mcName = "measurementConsumers/mc-migration"
    val kingdomResourceName = "dataProviders/$edpName/eventGroups/eg-migration"
    val edpRefId = "creative-42"
    val edpEntityType = "creative"
    val edpEntityId = "cr-42"

    // Kingdom state, mutated by each sync's create/update. Starts empty (fresh EDP).
    var kingdomRow: CmmsEventGroup? = null

    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer { listEventGroupsResponse { kingdomRow?.let { eventGroups += it } } }
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList
        batchCreateEventGroupsResponse {
          eventGroups +=
            requests.map { req ->
              val created = cmmsEventGroup {
                name = kingdomResourceName
                measurementConsumer = req.eventGroup.measurementConsumer
                eventGroupReferenceId = req.eventGroup.eventGroupReferenceId
                if (req.eventGroup.hasEntityKey()) entityKey = req.eventGroup.entityKey
                eventGroupMetadata = req.eventGroup.eventGroupMetadata
                dataAvailabilityInterval = req.eventGroup.dataAvailabilityInterval
                mediaTypes += req.eventGroup.mediaTypesList
              }
              kingdomRow = created
              created
            }
        }
      }
    wheneverBlocking { eventGroupsServiceMock.batchUpdateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList
        batchUpdateEventGroupsResponse {
          eventGroups +=
            requests.map { req ->
              // Kingdom applies the update: keep the resource name and refId (immutable on update
              // in
              // practice — refId is set at create; we preserve whatever the request carries), and
              // overwrite mutable fields from the request.
              val updated = req.eventGroup
              kingdomRow = updated
              updated
            }
        }
      }

    fun metadataWithCampaign(campaign: String) = eventGroupMetadata {
      this.adMetadata = adMetadata {
        this.campaignMetadata = campaignMetadata {
          brand = "brand"
          this.campaign = campaign
        }
      }
    }
    fun availabilityEnding(endSeconds: Long) = interval {
      startTime = timestamp { seconds = 200 }
      endTime = timestamp { seconds = endSeconds }
    }

    fun runPhase(source: EdpaEventGroup): List<MappedEventGroup> = runBlocking {
      EventGroupSync(
          edpName,
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          listOf(source).asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = listOf("campaign", edpEntityType),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
        .sync()
        .toList()
    }

    // Phase 1: refId-only sync — CREATE.
    val phase1Mappings =
      runPhase(
        eventGroup {
          eventGroupReferenceId = edpRefId
          measurementConsumer = mcName
          eventGroupMetadata = metadataWithCampaign("c1")
          dataAvailabilityInterval = availabilityEnding(300)
          mediaTypes += listOf(MediaType.VIDEO)
        }
      )
    assertThat(phase1Mappings).hasSize(1)
    assertThat(phase1Mappings.single().eventGroupResource).isEqualTo(kingdomResourceName)
    assertThat(phase1Mappings.single().eventGroupReferenceId).isEqualTo(edpRefId)
    assertThat(phase1Mappings.single().entityKey.entityId).isEmpty()
    val phase1Row = checkNotNull(kingdomRow)
    assertThat(phase1Row.eventGroupReferenceId).isEqualTo(edpRefId)
    assertThat(phase1Row.hasEntityKey()).isFalse()
    assertThat(phase1Row.eventGroupMetadata.adMetadata.campaignMetadata.campaignName)
      .isEqualTo("c1")

    // Phase 1b: same refId, mutated metadata (campaign renamed) — UPDATE.
    runPhase(
      eventGroup {
        eventGroupReferenceId = edpRefId
        measurementConsumer = mcName
        eventGroupMetadata = metadataWithCampaign("c1-renamed")
        dataAvailabilityInterval = availabilityEnding(300)
        mediaTypes += listOf(MediaType.VIDEO)
      }
    )
    val phase1bRow = checkNotNull(kingdomRow)
    assertThat(phase1bRow.name).isEqualTo(kingdomResourceName) // same resource
    assertThat(phase1bRow.eventGroupMetadata.adMetadata.campaignMetadata.campaignName)
      .isEqualTo("c1-renamed") // metadata update landed

    // Phase 2: refId + entity_key — UPDATE (matched by refId, backfills entity_key).
    runPhase(
      eventGroup {
        eventGroupReferenceId = edpRefId
        measurementConsumer = mcName
        eventGroupMetadata = metadataWithCampaign("c1-renamed")
        entityKey = entityKey {
          entityType = edpEntityType
          entityId = edpEntityId
        }
        dataAvailabilityInterval = availabilityEnding(300)
        mediaTypes += listOf(MediaType.VIDEO)
      }
    )
    val phase2Row = checkNotNull(kingdomRow)
    assertThat(phase2Row.name).isEqualTo(kingdomResourceName)
    assertThat(phase2Row.eventGroupReferenceId).isEqualTo(edpRefId)
    assertThat(phase2Row.hasEntityKey()).isTrue()
    assertThat(phase2Row.entityKey.entityType).isEqualTo(edpEntityType)
    val phase2EntityId: String = phase2Row.entityKey.entityId
    assertThat(phase2EntityId).isEqualTo(edpEntityId)

    // Phase 2b: entity_key present, availability window extended — UPDATE (matched by entity_key
    // primary lookup now that the row is dual-keyed).
    runPhase(
      eventGroup {
        eventGroupReferenceId = edpRefId
        measurementConsumer = mcName
        eventGroupMetadata = metadataWithCampaign("c1-renamed")
        entityKey = entityKey {
          entityType = edpEntityType
          entityId = edpEntityId
        }
        dataAvailabilityInterval = availabilityEnding(400)
        mediaTypes += listOf(MediaType.VIDEO)
      }
    )
    val phase2bRow = checkNotNull(kingdomRow)
    assertThat(phase2bRow.name).isEqualTo(kingdomResourceName)
    assertThat(phase2bRow.dataAvailabilityInterval.endTime.seconds)
      .isEqualTo(400L) // window updated

    // Phase 3: EDP drops refId entirely — entity_key only, with a further metadata mutation.
    // findExistingEventGroup matches on entity_key; update path forwards the change.
    runPhase(
      eventGroup {
        // No eventGroupReferenceId set.
        measurementConsumer = mcName
        eventGroupMetadata = metadataWithCampaign("c1-final")
        entityKey = entityKey {
          entityType = edpEntityType
          entityId = edpEntityId
        }
        dataAvailabilityInterval = availabilityEnding(400)
        mediaTypes += listOf(MediaType.VIDEO)
      }
    )
    val phase3Row = checkNotNull(kingdomRow)
    assertThat(phase3Row.name).isEqualTo(kingdomResourceName)
    assertThat(phase3Row.hasEntityKey()).isTrue()
    val phase3EntityId: String = phase3Row.entityKey.entityId
    assertThat(phase3EntityId).isEqualTo(edpEntityId)
    assertThat(phase3Row.eventGroupMetadata.adMetadata.campaignMetadata.campaignName)
      .isEqualTo("c1-final") // metadata update landed

    // Assert no duplicate EventGroup was ever created. Exactly one create call across all five
    // syncs; the other four all took the update path.
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `EDP fleet migration keeps kingdom row count static as EventGroups migrate at different paces`() {
    // Fleet-wide partial-migration scenario across five syncs. Three EventGroups (eg-A, eg-B, eg-C)
    // start refId-only. Each migrates independently to entity_key at a different pace: eg-A
    // migrates
    // first, then eg-B, then eg-C. The invariant across every sync is: the kingdom row count is
    // exactly the number of distinct EventGroups (3), and each EDP's identifier evolves without
    // touching the others.
    val edpName = "edp-fleet"
    val mcName = "measurementConsumers/mc-fleet"

    // Kingdom state, keyed by resource name so we can detect duplicates by count.
    val kingdom = mutableMapOf<String, CmmsEventGroup>()

    wheneverBlocking { eventGroupsServiceMock.listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer { listEventGroupsResponse { eventGroups += kingdom.values } }
    wheneverBlocking { eventGroupsServiceMock.batchCreateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList
        batchCreateEventGroupsResponse {
          eventGroups +=
            requests.map { req ->
              // Deterministic resource name per (refId or entityKey) so a duplicate-create would be
              // detectable — same input identifier maps to same resource name here.
              val identityKey =
                if (req.eventGroup.hasEntityKey() && req.eventGroup.entityKey.entityId.isNotBlank())
                  "ek-${req.eventGroup.entityKey.entityType}-${req.eventGroup.entityKey.entityId}"
                else "ref-${req.eventGroup.eventGroupReferenceId}"
              val resourceName = "dataProviders/$edpName/eventGroups/$identityKey"
              val created = cmmsEventGroup {
                name = resourceName
                measurementConsumer = req.eventGroup.measurementConsumer
                eventGroupReferenceId = req.eventGroup.eventGroupReferenceId
                if (req.eventGroup.hasEntityKey()) entityKey = req.eventGroup.entityKey
                eventGroupMetadata = req.eventGroup.eventGroupMetadata
                dataAvailabilityInterval = req.eventGroup.dataAvailabilityInterval
                mediaTypes += req.eventGroup.mediaTypesList
              }
              kingdom[resourceName] = created
              created
            }
        }
      }
    wheneverBlocking { eventGroupsServiceMock.batchUpdateEventGroups(any()) }
      .thenAnswer { invocation ->
        val requests = invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList
        batchUpdateEventGroupsResponse {
          eventGroups +=
            requests.map { req ->
              kingdom[req.eventGroup.name] = req.eventGroup
              req.eventGroup
            }
        }
      }

    fun basicMetadata() = eventGroupMetadata {
      this.adMetadata = adMetadata {
        this.campaignMetadata = campaignMetadata {
          brand = "brand"
          campaign = "campaign"
        }
      }
    }
    val availability = interval {
      startTime = timestamp { seconds = 200 }
      endTime = timestamp { seconds = 300 }
    }

    fun sourceRow(refId: String, entityId: String?): EdpaEventGroup = eventGroup {
      if (refId.isNotEmpty()) eventGroupReferenceId = refId
      measurementConsumer = mcName
      eventGroupMetadata = basicMetadata()
      if (entityId != null) {
        entityKey = entityKey {
          entityType = "creative"
          this.entityId = entityId
        }
      }
      dataAvailabilityInterval = availability
      mediaTypes += listOf(MediaType.VIDEO)
    }

    fun runSync(vararg sources: EdpaEventGroup): List<MappedEventGroup> = runBlocking {
      EventGroupSync(
          edpName,
          eventGroupsStub,
          clientAccountsStub,
          unlinkedClientAccountsStub,
          sources.toList().asFlow(),
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          100,
          entityKeyTypes = listOf("campaign", "creative"),
          eventGroupReferenceIdEntityKeyMapping = null,
        )
        .sync()
        .toList()
    }

    // Sync 1: three refId-only EventGroups. All new -> 3 creates.
    val sync1 =
      runSync(
        sourceRow("ref-A", entityId = null),
        sourceRow("ref-B", entityId = null),
        sourceRow("ref-C", entityId = null),
      )
    assertThat(sync1).hasSize(3)
    assertThat(kingdom.keys.size).isEqualTo(3)
    val initialResourceNames = kingdom.keys.toSet()

    // Sync 2: eg-A migrates (adds entity_key). eg-B and eg-C stay refId-only.
    // eg-A: findExistingEventGroup matches by refId -> update path backfills entity_key. Same row.
    // eg-B, eg-C: matched by refId, no change -> no-op (WriteAction.None emits mapping without
    // any RPC).
    runSync(
      sourceRow("ref-A", entityId = "id-A"),
      sourceRow("ref-B", entityId = null),
      sourceRow("ref-C", entityId = null),
    )
    assertThat(kingdom.keys).isEqualTo(initialResourceNames) // no duplicates
    assertThat(kingdom.values.count { it.hasEntityKey() }).isEqualTo(1) // only eg-A migrated

    // Sync 3: eg-B migrates too. eg-C still refId-only.
    runSync(
      sourceRow("ref-A", entityId = "id-A"),
      sourceRow("ref-B", entityId = "id-B"),
      sourceRow("ref-C", entityId = null),
    )
    assertThat(kingdom.keys).isEqualTo(initialResourceNames)
    assertThat(kingdom.values.count { it.hasEntityKey() }).isEqualTo(2)

    // Sync 4: eg-C migrates. Now all three are dual-keyed.
    runSync(
      sourceRow("ref-A", entityId = "id-A"),
      sourceRow("ref-B", entityId = "id-B"),
      sourceRow("ref-C", entityId = "id-C"),
    )
    assertThat(kingdom.keys).isEqualTo(initialResourceNames)
    assertThat(kingdom.values.count { it.hasEntityKey() }).isEqualTo(3)

    // Sync 5: eg-A and eg-B drop refId (entity_key only). eg-C keeps refId.
    runSync(
      sourceRow("", entityId = "id-A"),
      sourceRow("", entityId = "id-B"),
      sourceRow("ref-C", entityId = "id-C"),
    )
    // Kingdom row count still 3 — no duplicate created because findExistingEventGroup matched by
    // entity_key on eg-A / eg-B (they're already dual-keyed from sync 3-4).
    assertThat(kingdom.keys).isEqualTo(initialResourceNames)
    assertThat(kingdom.values.count { it.hasEntityKey() }).isEqualTo(3)

    // Total creates across all five syncs = 3 (only sync 1). All later syncs took the update or
    // no-op path.
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `sync captures unlinked client account and creates it via BatchCreateUnlinkedClientAccounts`() {
    val unlinkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-unlinked"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-unlinked"
            campaign = "campaign-unlinked"
          }
        }
        this.entityMetadata = struct {
          fields["brand_name"] = value { stringValue = "brand-unlinked" }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(unlinkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val request = createCaptor.firstValue
    assertThat(request.parent).isEqualTo("edp-name")
    val account = request.requestsList.single().unlinkedClientAccount
    assertThat(account.clientAccountReferenceId).isEqualTo("client-ref-nonexistent")
    assertThat(account.entityMetadata.fieldsMap.getValue("brand_name").stringValue)
      .isEqualTo("brand-unlinked")
    assertThat(account.eventGroupReferenceId).isEqualTo("reference-id-unlinked")
    // Nothing was stored before, so there is nothing to delete.
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
  }

  @Test
  fun `sync does not record unlinked account when ClientAccounts lookup fails`() {
    wheneverBlocking { clientAccountsServiceMock.listClientAccounts(any()) }
      .thenThrow(StatusRuntimeException(Status.INTERNAL.withDescription("transient outage")))

    val eventGroupWithFailingLookup = eventGroup {
      eventGroupReferenceId = "reference-id-failing"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-failing"
            campaign = "campaign-failing"
          }
        }
      }
      clientAccountReferenceId = "client-ref-failing"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithFailingLookup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    // A transient lookup failure must propagate as its gRPC StatusException rather than
    // mislabel the account as unlinked.
    assertFailsWith<StatusException> { runBlocking { eventGroupSync.sync().collect() } }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
  }

  @Test
  fun `sync excludes linked client accounts from the unlinked set`() {
    val linkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-linked"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-linked"
            campaign = "campaign-linked"
          }
        }
      }
      clientAccountReferenceId = "client-ref-1"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val unlinkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-unlinked"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-unlinked"
            campaign = "campaign-unlinked"
          }
        }
        this.entityMetadata = struct {
          fields["brand_name"] = value { stringValue = "brand-unlinked" }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(linkedEventGroup, unlinkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val refIds =
      createCaptor.firstValue.requestsList.map { it.unlinkedClientAccount.clientAccountReferenceId }
    assertThat(refIds).containsExactly("client-ref-nonexistent")
  }

  @Test
  fun `sync does not capture unlinked account when event group has a direct measurement consumer`() {
    val eventGroupWithDirectMc = eventGroup {
      eventGroupReferenceId = "reference-id-direct"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-direct"
            campaign = "campaign-direct"
          }
        }
      }
      measurementConsumer = "measurementConsumers/direct-consumer"
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(eventGroupWithDirectMc).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // The event group is linked via its direct measurement_consumer, so the empty client-account
    // lookup does not record it as unlinked. The reconcile still lists the stored set (empty here),
    // but has nothing to create or delete.
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      listUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
  }

  @Test
  fun `sync captures unlinked account with no entity_metadata when the EventGroup has none`() {
    val unlinkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-no-entity-metadata"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-no-entity-metadata"
            campaign = "campaign-no-entity-metadata"
          }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(unlinkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val account = createCaptor.firstValue.requestsList.single().unlinkedClientAccount
    assertThat(account.clientAccountReferenceId).isEqualTo("client-ref-nonexistent")
    assertThat(account.hasEntityMetadata()).isFalse()
    assertThat(account.eventGroupReferenceId).isEqualTo("reference-id-no-entity-metadata")
  }

  @Test
  fun `sync captures a separate entry per distinct client_account_reference_id`() {
    val firstUnlinked = eventGroup {
      eventGroupReferenceId = "reference-id-first"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-first"
            campaign = "campaign-first"
          }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val secondUnlinked = eventGroup {
      eventGroupReferenceId = "reference-id-second"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-second"
            campaign = "campaign-second"
          }
        }
      }
      clientAccountReferenceId = "client-ref-also-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(firstUnlinked, secondUnlinked).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val refIds =
      createCaptor.firstValue.requestsList.map { it.unlinkedClientAccount.clientAccountReferenceId }
    assertThat(refIds).containsExactly("client-ref-nonexistent", "client-ref-also-nonexistent")
  }

  @Test
  fun `sync captures unlinked account with entity_key when observed via entity-key event group`() {
    val unlinkedEventGroup = eventGroup {
      // No event_group_reference_id; identified by entity_key so it still validates.
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-entity-key"
            campaign = "campaign-entity-key"
          }
        }
        this.entityMetadata = struct {
          fields["brand_name"] = value { stringValue = "brand-entity-key" }
        }
      }
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "entity-observed"
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(unlinkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val account = createCaptor.firstValue.requestsList.single().unlinkedClientAccount
    assertThat(account.clientAccountReferenceId).isEqualTo("client-ref-nonexistent")
    assertThat(account.entityMetadata.fieldsMap.getValue("brand_name").stringValue)
      .isEqualTo("brand-entity-key")
    assertThat(account.entityKey)
      .isEqualTo(
        cmmsEntityKey {
          entityType = "campaign"
          entityId = "entity-observed"
        }
      )
    assertThat(account.eventGroupReferenceId).isEmpty()
  }

  @Test
  fun `sync prefers entity_key over reference id and selects the lexicographically smallest`() {
    // Observed via a ref-id-only EventGroup.
    val refIdEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-observed"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-ref"
            campaign = "campaign-ref"
          }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    // Two entity-key EventGroups observed out of sorted order; the smaller key must win regardless.
    val higherEntityKeyEventGroup = eventGroup {
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-z"
            campaign = "campaign-z"
          }
        }
      }
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "entity-z"
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val lowerEntityKeyEventGroup = eventGroup {
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-a"
            campaign = "campaign-a"
          }
        }
      }
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "entity-a"
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(refIdEventGroup, higherEntityKeyEventGroup, lowerEntityKeyEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val account = createCaptor.firstValue.requestsList.single().unlinkedClientAccount
    assertThat(account.clientAccountReferenceId).isEqualTo("client-ref-nonexistent")
    // entity_key wins over the observed reference id, and the smallest key is chosen.
    assertThat(account.entityKey)
      .isEqualTo(
        cmmsEntityKey {
          entityType = "campaign"
          entityId = "entity-a"
        }
      )
    assertThat(account.eventGroupReferenceId).isEmpty()
  }

  @Test
  fun `sync carries the winning observed EventGroup entity_metadata`() {
    val firstEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-a"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-b"
            campaign = "campaign-a"
          }
        }
        this.entityMetadata = struct { fields["brand_name"] = value { stringValue = "meta-a" } }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val secondEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-b"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-a"
            campaign = "campaign-b"
          }
        }
        this.entityMetadata = struct { fields["brand_name"] = value { stringValue = "meta-b" } }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(firstEventGroup, secondEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // The lookup is cached, so the Kingdom is queried only once for the shared reference ID.
    verifyBlocking(clientAccountsServiceMock, times(1)) { listClientAccounts(any()) }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val request = createCaptor.firstValue
    assertThat(request.parent).isEqualTo("edp-name")
    val account = request.requestsList.single().unlinkedClientAccount
    assertThat(account.clientAccountReferenceId).isEqualTo("client-ref-nonexistent")
    // entity_metadata is forwarded verbatim from the winning (smallest reference_id) EventGroup.
    assertThat(account.entityMetadata.fieldsMap.keys).containsExactly("brand_name")
    assertThat(account.entityMetadata.fieldsMap.getValue("brand_name").stringValue)
      .isEqualTo("meta-a")
    assertThat(account.eventGroupReferenceId).isEqualTo("reference-id-a")
  }

  @Test
  fun `sync deletes a stale stored account that is no longer observed`() {
    // The stored set already contains an overlap account (still observed this run) and a stale
    // account (no longer observed). Only the stale one should be deleted; the overlap is left
    // untouched to preserve its create_time, and the newly-observed account is created.
    wheneverBlocking {
        unlinkedClientAccountsServiceMock.listUnlinkedClientAccounts(
          any<ListUnlinkedClientAccountsRequest>()
        )
      }
      .thenAnswer {
        listUnlinkedClientAccountsResponse {
          unlinkedClientAccounts +=
            listOf(
              unlinkedClientAccount {
                name = "dataProviders/edp-name/unlinkedClientAccounts/client-ref-overlap"
                clientAccountReferenceId = "client-ref-overlap"
              },
              unlinkedClientAccount {
                name = "dataProviders/edp-name/unlinkedClientAccounts/client-ref-stale"
                clientAccountReferenceId = "client-ref-stale"
              },
            )
        }
      }

    fun unlinkedEventGroup(refId: String, clientRef: String) = eventGroup {
      eventGroupReferenceId = refId
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-$refId"
            campaign = "campaign-$refId"
          }
        }
      }
      clientAccountReferenceId = clientRef
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }

    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(
            unlinkedEventGroup("reference-id-overlap", "client-ref-overlap"),
            unlinkedEventGroup("reference-id-new", "client-ref-nonexistent"),
          )
          .asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // Only the newly-observed account is created; the overlap is left untouched.
    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val createdRefIds =
      createCaptor.firstValue.requestsList.map { it.unlinkedClientAccount.clientAccountReferenceId }
    assertThat(createdRefIds).containsExactly("client-ref-nonexistent")

    // Only the stale stored account is deleted, by resource name.
    val deleteCaptor = argumentCaptor<BatchDeleteUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchDeleteUnlinkedClientAccounts(deleteCaptor.capture())
    }
    assertThat(deleteCaptor.firstValue.parent).isEqualTo("edp-name")
    assertThat(deleteCaptor.firstValue.namesList)
      .containsExactly("dataProviders/edp-name/unlinkedClientAccounts/client-ref-stale")
  }

  @Test
  fun `sync issues no reconcile writes when the observed and stored sets match`() {
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        CAMPAIGNS.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // The reconcile lists the stored set (empty) and observes no unlinked accounts, so no
    // create/delete RPC is issued.
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      listUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
  }

  @Test
  fun `sync skips reconcile when no event groups are observed`() {
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        emptyList<EdpaEventGroup>().asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // A run that streams zero event groups must not reconcile, so a transient empty read never
    // wipes the stored unlinked accounts from a prior run.
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      listUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
  }

  @Test
  fun `sync does not reconcile unlinked accounts on a delete-only run`() {
    val deletedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-1"
      measurementConsumer = "measurementConsumers/measurement-consumer-1"
      state = State.DELETED
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "reference-id-1"
      }
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(deletedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    // Deletions never resolve an account, so observedEventGroupCount stays 0 and the reconcile is
    // skipped: a delete-only run must not wipe the stored unlinked set.
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      listUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
  }

  @Test
  fun `sync creates unlinked accounts in multiple batches when exceeding MAX_UNLINKED_BATCH_SIZE`() {
    // 1001 distinct unlinked client accounts must be split into two BatchCreate RPCs (1000 + 1).
    val unlinkedEventGroups =
      (0 until 1001).map { i ->
        eventGroup {
          eventGroupReferenceId = "reference-id-bulk-%04d".format(i)
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-bulk-%04d".format(i)
                campaign = "campaign-bulk-%04d".format(i)
              }
            }
          }
          clientAccountReferenceId = "bulk-ref-%04d".format(i)
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        }
      }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        unlinkedEventGroups.asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val createCaptor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(2)) {
      batchCreateUnlinkedClientAccounts(createCaptor.capture())
    }
    val chunkSizes = createCaptor.allValues.map { it.requestsList.size }
    assertThat(chunkSizes).containsExactly(1000, 1).inOrder()
    assertThat(chunkSizes.sum()).isEqualTo(1001)
  }

  @Test
  fun `sync deletes all stored accounts when a run observes only linked event groups`() {
    // A run that resolves event groups but observes zero unlinked accounts (all linked) still
    // reconciles: every stored account is now linked, so all are deleted. This is the core reason
    // the reconcile runs whenever observedEventGroupCount > 0, even with an empty observed set.
    wheneverBlocking {
        unlinkedClientAccountsServiceMock.listUnlinkedClientAccounts(
          any<ListUnlinkedClientAccountsRequest>()
        )
      }
      .thenAnswer {
        listUnlinkedClientAccountsResponse {
          unlinkedClientAccounts +=
            listOf(
              unlinkedClientAccount {
                name = "dataProviders/edp-name/unlinkedClientAccounts/client-ref-1"
                clientAccountReferenceId = "client-ref-1"
              },
              unlinkedClientAccount {
                name = "dataProviders/edp-name/unlinkedClientAccounts/client-ref-2"
                clientAccountReferenceId = "client-ref-2"
              },
            )
        }
      }
    val linkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-linked"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-linked"
            campaign = "campaign-linked"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(linkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    val deleteCaptor = argumentCaptor<BatchDeleteUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchDeleteUnlinkedClientAccounts(deleteCaptor.capture())
    }
    assertThat(deleteCaptor.firstValue.namesList)
      .containsExactly(
        "dataProviders/edp-name/unlinkedClientAccounts/client-ref-1",
        "dataProviders/edp-name/unlinkedClientAccounts/client-ref-2",
      )
  }

  @Test
  fun `sync deletes stale accounts in multiple batches when exceeding MAX_UNLINKED_BATCH_SIZE`() {
    // 1001 stored accounts, all now linked (empty observed set), must be deleted across two
    // BatchDelete RPCs (1000 + 1) - symmetric with the create-side chunking.
    wheneverBlocking {
        unlinkedClientAccountsServiceMock.listUnlinkedClientAccounts(
          any<ListUnlinkedClientAccountsRequest>()
        )
      }
      .thenAnswer {
        listUnlinkedClientAccountsResponse {
          unlinkedClientAccounts +=
            (0 until 1001).map { i ->
              unlinkedClientAccount {
                name = "dataProviders/edp-name/unlinkedClientAccounts/stored-%04d".format(i)
                clientAccountReferenceId = "stored-%04d".format(i)
              }
            }
        }
      }
    val linkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-linked"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-linked"
            campaign = "campaign-linked"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(linkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().collect() }

    val deleteCaptor = argumentCaptor<BatchDeleteUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(2)) {
      batchDeleteUnlinkedClientAccounts(deleteCaptor.capture())
    }
    assertThat(deleteCaptor.allValues.map { it.namesList.size }).containsExactly(1000, 1).inOrder()
  }

  @Test
  fun `sync does not fail the run when BatchDeleteUnlinkedClientAccounts fails`() {
    wheneverBlocking { unlinkedClientAccountsServiceMock.batchDeleteUnlinkedClientAccounts(any()) }
      .thenThrow(
        StatusRuntimeException(io.grpc.Status.UNAVAILABLE.withDescription("transient outage"))
      )
    wheneverBlocking {
        unlinkedClientAccountsServiceMock.listUnlinkedClientAccounts(
          any<ListUnlinkedClientAccountsRequest>()
        )
      }
      .thenAnswer {
        listUnlinkedClientAccountsResponse {
          unlinkedClientAccounts += unlinkedClientAccount {
            name = "dataProviders/edp-name/unlinkedClientAccounts/client-ref-stale"
            clientAccountReferenceId = "client-ref-stale"
          }
        }
      }
    val linkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-linked"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-linked"
            campaign = "campaign-linked"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(linkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    // The run completes despite the failing delete.
    runBlocking { eventGroupSync.sync().toList() }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
    val metrics = getMetrics()
    val reconcileFailureMetric =
      metrics.find { it.name == "edpa.event_group.unlinked_reconcile_failure" }
    assertThat(reconcileFailureMetric).isNotNull()
    assertThat(reconcileFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)
  }

  @Test
  fun `sync skips reconcile writes when ListUnlinkedClientAccounts fails`() {
    wheneverBlocking {
        unlinkedClientAccountsServiceMock.listUnlinkedClientAccounts(
          any<ListUnlinkedClientAccountsRequest>()
        )
      }
      .thenThrow(
        StatusRuntimeException(io.grpc.Status.UNAVAILABLE.withDescription("transient outage"))
      )
    val unlinkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-unlinked"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-unlinked"
            campaign = "campaign-unlinked"
          }
        }
        this.entityMetadata = struct {
          fields["brand_name"] = value { stringValue = "brand-unlinked" }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(unlinkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )
    runBlocking { eventGroupSync.sync().toList() }

    // List failed, so neither create nor delete is attempted, and the failure is metered.
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchCreateUnlinkedClientAccounts(any())
    }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(0)) {
      batchDeleteUnlinkedClientAccounts(any())
    }
    val metrics = getMetrics()
    val reconcileFailureMetric =
      metrics.find { it.name == "edpa.event_group.unlinked_reconcile_failure" }
    assertThat(reconcileFailureMetric).isNotNull()
    assertThat(reconcileFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)
  }

  @Test
  fun `sync does not fail the run when BatchCreateUnlinkedClientAccounts fails`() {
    wheneverBlocking { unlinkedClientAccountsServiceMock.batchCreateUnlinkedClientAccounts(any()) }
      .thenThrow(
        StatusRuntimeException(io.grpc.Status.UNAVAILABLE.withDescription("transient outage"))
      )

    val unlinkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-unlinked"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-unlinked"
            campaign = "campaign-unlinked"
          }
        }
        this.entityMetadata = struct {
          fields["brand_name"] = value { stringValue = "brand-unlinked" }
        }
      }
      clientAccountReferenceId = "client-ref-nonexistent"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    // A linked, directly-mapped event group in the same run that syncs successfully. Its sync must
    // not be undone by the failing secondary reconcile.
    val linkedEventGroup = eventGroup {
      eventGroupReferenceId = "reference-id-linked"
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-linked"
            campaign = "campaign-linked"
          }
        }
      }
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val eventGroupSync =
      EventGroupSync(
        "edp-name",
        eventGroupsStub,
        clientAccountsStub,
        unlinkedClientAccountsStub,
        listOf(unlinkedEventGroup, linkedEventGroup).asFlow(),
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        100,
        entityKeyTypes = emptyList(),
        eventGroupReferenceIdEntityKeyMapping = null,
      )

    // The secondary reconcile failing must not abort a run whose event groups already synced; the
    // run completes and the next reconcile catches up.
    val result = runBlocking { eventGroupSync.sync().toList() }
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(any())
    }

    // Despite the reconcile failure, the linked event group in the same run still synced: its
    // create RPC was issued and its MappedEventGroup was emitted.
    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    assertThat(
        createCaptor.allValues
          .flatMap { it.requestsList }
          .map { it.eventGroup.eventGroupReferenceId }
      )
      .contains("reference-id-linked")
    assertThat(result.map { it.eventGroupReferenceId }).contains("reference-id-linked")

    // The failed secondary reconcile increments its dedicated counter.
    val metrics = getMetrics()
    val reconcileFailureMetric =
      metrics.find { it.name == "edpa.event_group.unlinked_reconcile_failure" }
    assertThat(reconcileFailureMetric).isNotNull()
    assertThat(reconcileFailureMetric!!.longSumData.points.sumOf { it.value }).isEqualTo(1)
  }

  companion object {
    private val CAMPAIGNS =
      listOf(
        eventGroup {
          eventGroupReferenceId = "reference-id-1"
          measurementConsumer = "measurementConsumers/measurement-consumer-1"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-1"
                campaign = "campaign-1"
              }
            }
          }
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
        },
        eventGroup {
          eventGroupReferenceId = "reference-id-2"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-2"
                campaign = "campaign-2"
              }
            }
          }
          measurementConsumer = "measurementConsumers/measurement-consumer-2"
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        },
        eventGroup {
          eventGroupReferenceId = "reference-id-3"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-2"
                campaign = "campaign-3"
              }
            }
          }
          measurementConsumer = "measurementConsumers/measurement-consumer-2"
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        },
        eventGroup {
          eventGroupReferenceId = "reference-id-1"
          measurementConsumer = "measurementConsumers/measurement-consumer-other"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-1"
                campaign = "campaign-1"
              }
            }
          }
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.VIDEO, MediaType.DISPLAY)
        },
      )
  }
}
