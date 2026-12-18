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

package org.wfanet.measurement.integration.common

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.type.Date
import com.google.type.date
import io.grpc.StatusException
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.wfanet.measurement.api.v2alpha.AccountsGrpcKt.AccountsCoroutineStub as PublicAccountsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ApiKeysGrpcKt.ApiKeysCoroutineStub as PublicApiKeysCoroutineStub
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupActivitiesGrpcKt.EventGroupActivitiesCoroutineStub as PublicEventGroupActivitiesCoroutineStub
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub as PublicEventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt.filter
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt.orderBy
import org.wfanet.measurement.api.v2alpha.ListEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.MeasurementConsumersGrpcKt.MeasurementConsumersCoroutineStub as PublicMeasurementConsumersCoroutineStub
import org.wfanet.measurement.api.v2alpha.batchDeleteEventGroupActivitiesRequest
import org.wfanet.measurement.api.v2alpha.batchUpdateEventGroupActivitiesRequest
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.dateInterval
import org.wfanet.measurement.api.v2alpha.deleteEventGroupActivityRequest
import org.wfanet.measurement.api.v2alpha.deleteEventGroupRequest
import org.wfanet.measurement.api.v2alpha.eventGroup
import org.wfanet.measurement.api.v2alpha.eventGroupActivity
import org.wfanet.measurement.api.v2alpha.getEventGroupRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.listEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.updateEventGroupActivityRequest
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.identity.withPrincipalName
import org.wfanet.measurement.common.testing.ProviderRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.kingdom.deploy.common.service.DataServices
import org.wfanet.measurement.loadtest.resourcesetup.EntityContent
import org.wfanet.measurement.loadtest.resourcesetup.ResourceSetup

private const val REDIRECT_URI = "https://localhost:2050"

/**
 * Test that everything is wired up properly.
 *
 * This is abstract so that different implementations of dependencies can all run the same tests
 * easily.
 */
abstract class InProcessLifeOfAnEventGroupIntegrationTest {
  abstract val kingdomDataServicesRule: ProviderRule<DataServices>

  private val kingdomDataServices: DataServices
    get() = kingdomDataServicesRule.value

  private val kingdom: InProcessKingdom =
    InProcessKingdom(
      dataServicesProvider = { kingdomDataServices },
      REDIRECT_URI,
      verboseGrpcLogging = false,
      hmssEnabled = false,
      trusTeeEnabled = false,
    )

  @get:Rule
  val ruleChain: TestRule by lazy { chainRulesSequentially(kingdomDataServicesRule, kingdom) }

  private val publicMeasurementConsumersClient by lazy {
    PublicMeasurementConsumersCoroutineStub(kingdom.publicApiChannel)
  }
  private val publicEventGroupsClient by lazy {
    PublicEventGroupsCoroutineStub(kingdom.publicApiChannel).withPrincipalName(edpResourceName)
  }
  private val publicEventGroupActivitiesClient by lazy {
    PublicEventGroupActivitiesCoroutineStub(kingdom.publicApiChannel)
      .withPrincipalName(edpResourceName)
  }
  private val publicAccountsClient by lazy { PublicAccountsCoroutineStub(kingdom.publicApiChannel) }
  private val publicApiKeysClient by lazy { PublicApiKeysCoroutineStub(kingdom.publicApiChannel) }

  private lateinit var mcResourceName: String
  private lateinit var edpDisplayName: String
  private lateinit var edpResourceName: String

  @Before
  fun createAllResources() = runBlocking {
    val resourceSetup =
      ResourceSetup(
        internalAccountsClient = kingdom.internalAccountsClient,
        internalDataProvidersClient = kingdom.internalDataProvidersClient,
        internalCertificatesClient = kingdom.internalCertificatesClient,
        accountsClient = publicAccountsClient,
        apiKeysClient = publicApiKeysClient,
        measurementConsumersClient = publicMeasurementConsumersClient,
        runId = "67890",
        requiredDuchies = listOf(),
      )
    // Create the MC.
    val measurementConsumer =
      resourceSetup
        .createMeasurementConsumer(MC_ENTITY_CONTENT, resourceSetup.createAccountWithRetries())
        .measurementConsumer

    mcResourceName = measurementConsumer.name
    // Create EDP Resource
    edpDisplayName = ALL_EDP_DISPLAY_NAMES[0]
    val internalDataProvider =
      resourceSetup.createInternalDataProvider(createEntityContent(edpDisplayName))
    val dataProviderId = externalIdToApiId(internalDataProvider.externalDataProviderId)
    edpResourceName = DataProviderKey(dataProviderId).toName()
  }

  @Test
  fun `get with default view returns no aggregated activities`() = runBlocking {
    val eventGroup = createEventGroup("eg-view-default")

    createActivities(eventGroup.name, listOf(DATE_0))

    val response: EventGroup = getEventGroup(eventGroup.name)
    assertThat(response).isEqualTo(eventGroup)
    assertThat(response.aggregatedActivitiesList).isEmpty()
  }

  @Test
  fun `get with view BASIC returns no aggregated activities`() = runBlocking {
    val eventGroup = createEventGroup("eg-view-basic")

    createActivities(eventGroup.name, listOf(DATE_0))

    val response: EventGroup =
      publicEventGroupsClient.getEventGroup(
        getEventGroupRequest {
          name = eventGroup.name
          view = EventGroup.View.BASIC
        }
      )

    assertThat(response).isEqualTo(eventGroup)
    assertThat(response.aggregatedActivitiesList).isEmpty()
  }

  @Test
  fun `get with view WITH_ACTIVITY_SUMMARY returns aggregated activities`() = runBlocking {
    val eventGroup = createEventGroup("eg-view-summary")

    createActivities(eventGroup.name, listOf(DATE_1, DATE_2))

    val response: EventGroup =
      publicEventGroupsClient.getEventGroup(
        getEventGroupRequest {
          name = eventGroup.name
          view = EventGroup.View.WITH_ACTIVITY_SUMMARY
        }
      )

    assertThat(response)
      .isEqualTo(
        eventGroup.copy {
          aggregatedActivities +=
            EventGroupKt.aggregatedActivity {
              interval = dateInterval {
                startDate = DATE_1
                endDate = DATE_2
              }
            }
        }
      )
  }

  @Test
  fun `delete preserves the assigned entity key and allows its reuse`(): Unit = runBlocking {
    val original = createEventGroupWithEntityKey("first", entityType = "creative", entityId = "1")
    val deleted = deleteEventGroup(original.name)
    assertThat(deleted.hasUpdateTime()).isTrue()
    assertThat(deleted)
      .isEqualTo(
        eventGroup {
          name = original.name
          measurementConsumer = original.measurementConsumer
          state = EventGroup.State.DELETED
          entityKey = original.entityKey
          updateTime = deleted.updateTime
        }
      )
    val replacement =
      createEventGroupWithEntityKey("replacement", entityType = "creative", entityId = "1")

    assertThat(replacement.name).isNotEqualTo(original.name)
    assertThat(replacement.entityKey).isEqualTo(original.entityKey)
    assertThat(getEventGroup(original.name)).isEqualTo(deleted)
  }

  @Test
  fun `list does not return deleted EventGroups`(): Unit = runBlocking {
    val createdEventGroup1 = createEventGroup("1")
    deleteEventGroup(createdEventGroup1.name)
    val createdEventGroup2 = createEventGroup("2")

    val activeEventGroups =
      publicEventGroupsClient
        .listEventGroups(listEventGroupsRequest { parent = edpResourceName })
        .eventGroupsList
        .toList()

    assertThat(activeEventGroups).containsExactly(createdEventGroup2)
  }

  @Test
  fun `list returns deleted EventGroups when show_deleted is true`(): Unit = runBlocking {
    val deletedCampaign = deleteEventGroup(createEventGroup("1").name)
    val activeCampaign = createEventGroup("2")
    val activeCreative =
      createEventGroupWithEntityKey("creative", entityType = "creative", entityId = "1")
    val creative =
      createEventGroupWithEntityKey("deleted-creative", entityType = "creative", entityId = "2")
    val deletedCreative = deleteEventGroup(creative.name)

    val request = listEventGroupsRequest {
      parent = edpResourceName
      showDeleted = true
    }

    val defaultTypeEventGroups = publicEventGroupsClient.listEventGroups(request).eventGroupsList
    assertThat(defaultTypeEventGroups).containsExactly(activeCampaign, deletedCampaign)

    val creativeRequest = request.copy { filter = filter { entityTypeIn += "creative" } }
    val creativesWithDeleted = publicEventGroupsClient.listEventGroups(creativeRequest)
    assertThat(creativesWithDeleted.eventGroupsList)
      .containsExactly(activeCreative, deletedCreative)

    val activeCreatives =
      publicEventGroupsClient.listEventGroups(creativeRequest.copy { showDeleted = false })
    assertThat(activeCreatives.eventGroupsList.map { it.name }).containsExactly(activeCreative.name)
  }

  @Test
  fun `list paginates by availability when a deleted EventGroup has no start time`(): Unit =
    runBlocking {
      val deleted = deleteEventGroup(createEventGroup("1").name)
      val active = createEventGroup("2")
      val request = listEventGroupsRequest {
        parent = edpResourceName
        showDeleted = true
        pageSize = 1
        orderBy = orderBy {
          field = ListEventGroupsRequest.OrderBy.Field.DATA_AVAILABILITY_START_TIME
        }
      }

      val firstPage = publicEventGroupsClient.listEventGroups(request)
      val secondPage =
        publicEventGroupsClient.listEventGroups(
          request.copy { pageToken = firstPage.nextPageToken }
        )

      assertThat(firstPage.nextPageToken).isNotEmpty()
      assertThat(firstPage.eventGroupsList + secondPage.eventGroupsList)
        .containsExactly(active, deleted)
      assertThat(secondPage.nextPageToken).isEmpty()
    }

  @Test
  fun `list with activity_contains filter returns matched EventGroups in the default view`() =
    runBlocking {
      val eventGroupWithSameInterval = createEventGroup("eg-equal-interval")
      val eventGroupWithContainingInterval = createEventGroup("eg-containing-interval")
      val eventGroupWithLeftPartInterval = createEventGroup("eg-left-part-interval")
      val eventGroupWithRightPartInterval = createEventGroup("eg-right-part-interval")

      createActivities(eventGroupWithSameInterval.name, listOf(DATE_1, DATE_2, DATE_3))
      createActivities(
        eventGroupWithContainingInterval.name,
        listOf(DATE_0, DATE_1, DATE_2, DATE_3, DATE_4),
      )
      createActivities(eventGroupWithLeftPartInterval.name, listOf(DATE_1, DATE_2))
      createActivities(eventGroupWithRightPartInterval.name, listOf(DATE_2, DATE_3))

      val response: ListEventGroupsResponse =
        publicEventGroupsClient.listEventGroups(
          listEventGroupsRequest {
            parent = edpResourceName
            filter = filter {
              activityContains = dateInterval {
                startDate = DATE_1
                endDate = DATE_3
              }
            }
          }
        )
      assertThat(response)
        .ignoringRepeatedFieldOrder()
        .isEqualTo(
          listEventGroupsResponse {
            eventGroups += eventGroupWithSameInterval
            eventGroups += eventGroupWithContainingInterval
          }
        )
    }

  @Test
  fun `list with activity_contains filter returns matched EventGroups in the BASIC view`() =
    runBlocking {
      val eventGroupWithSameInterval = createEventGroup("eg-equal-interval")
      val eventGroupWithContainingInterval = createEventGroup("eg-containing-interval")
      val eventGroupWithLeftPartInterval = createEventGroup("eg-left-part-interval")
      val eventGroupWithRightPartInterval = createEventGroup("eg-right-part-interval")

      createActivities(eventGroupWithSameInterval.name, listOf(DATE_1, DATE_2, DATE_3))
      createActivities(
        eventGroupWithContainingInterval.name,
        listOf(DATE_0, DATE_1, DATE_2, DATE_3, DATE_4),
      )
      createActivities(eventGroupWithLeftPartInterval.name, listOf(DATE_1, DATE_2))
      createActivities(eventGroupWithRightPartInterval.name, listOf(DATE_2, DATE_3))

      val response: ListEventGroupsResponse =
        publicEventGroupsClient.listEventGroups(
          listEventGroupsRequest {
            parent = edpResourceName
            view = EventGroup.View.BASIC
            filter = filter {
              activityContains = dateInterval {
                startDate = DATE_1
                endDate = DATE_3
              }
            }
          }
        )
      assertThat(response)
        .ignoringRepeatedFieldOrder()
        .isEqualTo(
          listEventGroupsResponse {
            eventGroups += eventGroupWithSameInterval
            eventGroups += eventGroupWithContainingInterval
          }
        )
    }

  @Test
  fun `list with activity_contains filter returns matched EventGroups in the WITH_SUMMARY view`() =
    runBlocking {
      val eventGroupWithSameInterval = createEventGroup("eg-equal-interval")
      val eventGroupWithContainingInterval = createEventGroup("eg-containing-interval")
      val eventGroupWithLeftPartInterval = createEventGroup("eg-left-part-interval")
      val eventGroupWithRightPartInterval = createEventGroup("eg-right-part-interval")

      createActivities(eventGroupWithSameInterval.name, listOf(DATE_1, DATE_2, DATE_3))
      createActivities(
        eventGroupWithContainingInterval.name,
        listOf(DATE_0, DATE_1, DATE_2, DATE_3, DATE_4),
      )
      createActivities(eventGroupWithLeftPartInterval.name, listOf(DATE_1, DATE_2))
      createActivities(eventGroupWithRightPartInterval.name, listOf(DATE_2, DATE_3))

      val response: ListEventGroupsResponse =
        publicEventGroupsClient.listEventGroups(
          listEventGroupsRequest {
            parent = edpResourceName
            view = EventGroup.View.WITH_ACTIVITY_SUMMARY
            filter = filter {
              activityContains = dateInterval {
                startDate = DATE_1
                endDate = DATE_3
              }
            }
          }
        )
      assertThat(response)
        .ignoringRepeatedFieldOrder()
        .isEqualTo(
          listEventGroupsResponse {
            eventGroups +=
              eventGroupWithSameInterval.copy {
                aggregatedActivities +=
                  EventGroupKt.aggregatedActivity {
                    interval = dateInterval {
                      startDate = DATE_1
                      endDate = DATE_3
                    }
                  }
              }
            eventGroups +=
              eventGroupWithContainingInterval.copy {
                aggregatedActivities +=
                  EventGroupKt.aggregatedActivity {
                    interval = dateInterval {
                      startDate = DATE_0
                      endDate = DATE_4
                    }
                  }
              }
          }
        )
    }

  @Test
  fun `deleteEventGroupActivity updates aggregated activities`() = runBlocking {
    val eventGroup = createEventGroup("eg-delete-activity")

    createActivities(eventGroup.name, listOf(DATE_1, DATE_2))

    publicEventGroupActivitiesClient.deleteEventGroupActivity(
      deleteEventGroupActivityRequest {
        name = "${eventGroup.name}/eventGroupActivities/${DATE_1.toLocalDate()}"
      }
    )

    val response: EventGroup =
      publicEventGroupsClient.getEventGroup(
        getEventGroupRequest {
          name = eventGroup.name
          view = EventGroup.View.WITH_ACTIVITY_SUMMARY
        }
      )
    assertThat(response)
      .isEqualTo(
        eventGroup.copy {
          aggregatedActivities +=
            EventGroupKt.aggregatedActivity {
              interval = dateInterval {
                startDate = DATE_2
                endDate = DATE_2
              }
            }
        }
      )
  }

  @Test
  fun `batchDeleteEventGroupActivities updates aggregated activities`() = runBlocking {
    val eventGroup = createEventGroup("eg-batch-delete-activity")
    val eventGroupName = eventGroup.name

    createActivities(eventGroupName, listOf(DATE_1, DATE_2))

    publicEventGroupActivitiesClient.batchDeleteEventGroupActivities(
      batchDeleteEventGroupActivitiesRequest {
        parent = eventGroupName
        names += "$eventGroupName/eventGroupActivities/${DATE_1.toLocalDate()}"
        names += "$eventGroupName/eventGroupActivities/${DATE_2.toLocalDate()}"
      }
    )

    val response: EventGroup =
      publicEventGroupsClient.getEventGroup(
        getEventGroupRequest {
          name = eventGroupName
          view = EventGroup.View.WITH_ACTIVITY_SUMMARY
        }
      )
    assertThat(response).isEqualTo(eventGroup)
  }

  @Test
  fun `list with entity_type_in returns only EventGroups of that type`(): Unit = runBlocking {
    val legacyEventGroup = createEventGroup("eg-legacy")
    val creativeEventGroup =
      createEventGroupWithEntityKey("eg-creative", entityType = "creative", entityId = "cr-1")
    val adGroupEventGroup =
      createEventGroupWithEntityKey("eg-ad-group", entityType = "ad_group", entityId = "ag-1")

    val creativesOnly =
      publicEventGroupsClient
        .listEventGroups(
          listEventGroupsRequest {
            parent = edpResourceName
            filter = filter { entityTypeIn += "creative" }
          }
        )
        .eventGroupsList
    assertThat(creativesOnly.map { it.name }).containsExactly(creativeEventGroup.name)

    val multiple =
      publicEventGroupsClient
        .listEventGroups(
          listEventGroupsRequest {
            parent = edpResourceName
            filter = filter {
              entityTypeIn += "creative"
              entityTypeIn += "ad_group"
            }
          }
        )
        .eventGroupsList
    assertThat(multiple.map { it.name })
      .containsExactly(creativeEventGroup.name, adGroupEventGroup.name)

    // Sanity: legacyEventGroup is not in either list above.
    assertThat(creativesOnly.map { it.name }).doesNotContain(legacyEventGroup.name)
    assertThat(multiple.map { it.name }).doesNotContain(legacyEventGroup.name)
  }

  @Test
  fun `list without entity_type_in defaults to legacy EventGroups only`(): Unit = runBlocking {
    val legacyEventGroup = createEventGroup("eg-legacy-default")
    val creativeEventGroup =
      createEventGroupWithEntityKey(
        "eg-creative-default",
        entityType = "creative",
        entityId = "cr-default",
      )

    val response =
      publicEventGroupsClient
        .listEventGroups(listEventGroupsRequest { parent = edpResourceName })
        .eventGroupsList

    assertThat(response.map { it.name }).contains(legacyEventGroup.name)
    assertThat(response.map { it.name }).doesNotContain(creativeEventGroup.name)
  }

  @Test
  fun `creating duplicate entity_key under same DataProvider and MeasurementConsumer fails`():
    Unit = runBlocking {
    createEventGroupWithEntityKey("eg-dup-1", entityType = "creative", entityId = "dup-1")

    // Second create with the same entity_key under the same (DP, MC) must fail. We don't pin the
    // specific gRPC status code: the underlying Spanner ALREADY_EXISTS propagates uncaught
    // through the internal service and is wrapped by the gRPC framework, so the surfaced code is
    // framework-dependent (typically UNKNOWN/INTERNAL).
    assertFailsWith<StatusException> {
      createEventGroupWithEntityKey("eg-dup-2", entityType = "creative", entityId = "dup-1")
    }
  }

  private suspend fun createEventGroupWithEntityKey(
    name: String,
    entityType: String,
    entityId: String,
  ): EventGroup {
    return publicEventGroupsClient.createEventGroup(
      createEventGroupRequest {
        parent = edpResourceName
        eventGroup = eventGroup {
          this.measurementConsumer = mcResourceName
          this.name = name
          this.entityKey =
            EventGroupKt.entityKey {
              this.entityType = entityType
              this.entityId = entityId
            }
        }
      }
    )
  }

  private suspend fun createActivities(eventGroupName: String, dates: List<Date>) {
    publicEventGroupActivitiesClient.batchUpdateEventGroupActivities(
      batchUpdateEventGroupActivitiesRequest {
        parent = eventGroupName
        requests +=
          dates.map { date ->
            updateEventGroupActivityRequest {
              eventGroupActivity = eventGroupActivity {
                name = "$eventGroupName/eventGroupActivities/${date.toLocalDate()}"
                this.date = date
              }
              allowMissing = true
            }
          }
      }
    )
  }

  private suspend fun createEventGroup(name: String): EventGroup {
    return publicEventGroupsClient.createEventGroup(
      createEventGroupRequest {
        parent = edpResourceName
        eventGroup = eventGroup {
          this.measurementConsumer = mcResourceName
          this.name = name
        }
      }
    )
  }

  private suspend fun deleteEventGroup(name: String): EventGroup {
    return publicEventGroupsClient.deleteEventGroup(deleteEventGroupRequest { this.name = name })
  }

  private suspend fun getEventGroup(name: String): EventGroup {
    return publicEventGroupsClient.getEventGroup(getEventGroupRequest { this.name = name })
  }

  companion object {
    private val MC_ENTITY_CONTENT: EntityContent = createEntityContent(MC_DISPLAY_NAME)

    private val DATE_0 = date {
      year = 2022
      month = 12
      day = 31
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
    private val DATE_3 = date {
      year = 2023
      month = 1
      day = 3
    }
    private val DATE_4 = date {
      year = 2023
      month = 1
      day = 4
    }
  }
}
