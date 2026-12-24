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

import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.TimestampBound
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Struct
import java.time.Clock
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyNoMoreInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.identity.ExternalId
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.EventGroupHierarchyDetailsKt.level
import org.wfanet.measurement.internal.kingdom.eventGroupHierarchy
import org.wfanet.measurement.internal.kingdom.eventGroupHierarchyDetails
import org.wfanet.measurement.internal.kingdom.streamEventGroupsRequest
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.DataProviderReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.readers.EventGroupHierarchyReader
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.kingdom.service.internal.testing.EventGroupAndHelperServices
import org.wfanet.measurement.kingdom.service.internal.testing.EventGroupsServiceTest
import org.wfanet.measurement.kingdom.service.internal.testing.Population

@RunWith(JUnit4::class)
class SpannerEventGroupsServiceTest : EventGroupsServiceTest<SpannerEventGroupsService>() {

  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.KINGDOM_CHANGELOG_PATH)
  private val clock = Clock.systemUTC()

  override fun newServices(
    idGenerator: IdGenerator
  ): EventGroupAndHelperServices<SpannerEventGroupsService> {
    val spannerServices =
      SpannerDataServices(
          clock,
          idGenerator,
          spannerDatabase.databaseClient,
          maxEventGroupReadStaleness = Duration.ZERO,
        )
        .buildDataServices()

    return EventGroupAndHelperServices(
      spannerServices.eventGroupsService as SpannerEventGroupsService,
      spannerServices.measurementConsumersService,
      spannerServices.dataProvidersService,
      spannerServices.accountsService,
      spannerServices.eventGroupActivitiesService,
    )
  }

  @Test
  fun `streamEventGroups reads at the timestamp chosen within the staleness bound`() = runBlocking {
    val client = mock<AsyncDatabaseClient>()
    val bound = TimestampBound.ofMaxStaleness(1500, TimeUnit.MILLISECONDS)
    val snapshot = spannerDatabase.databaseClient.singleUseReadOnlyTransaction()
    whenever(client.singleUseReadOnlyTransaction(bound)).thenReturn(snapshot)
    whenever(client.readOnlyTransaction(any())).thenAnswer {
      spannerDatabase.databaseClient.readOnlyTransaction(it.getArgument(0))
    }
    val service =
      SpannerDataServices(
          clock,
          idGenerator,
          client,
          maxEventGroupReadStaleness = Duration.ofMillis(1500),
        )
        .buildDataServices()
        .eventGroupsService

    service.streamEventGroups(streamEventGroupsRequest { allowStaleReads = true }).toList()

    verify(client).singleUseReadOnlyTransaction(bound)
    verify(client).readOnlyTransaction(TimestampBound.ofReadTimestamp(snapshot.readTimestamp))
    verifyNoMoreInteractions(client)
  }

  @Test
  fun `streamEventGroups uses a strong snapshot by default`() {
    assertStrongRead(maxStaleness = Duration.ofSeconds(2), allowStaleReads = false)
  }

  @Test
  fun `streamEventGroups uses a strong snapshot when staleness is zero`() {
    assertStrongRead(maxStaleness = Duration.ZERO, allowStaleReads = true)
  }

  private fun assertStrongRead(maxStaleness: Duration, allowStaleReads: Boolean) = runBlocking {
    val client = mock<AsyncDatabaseClient>()
    whenever(client.readOnlyTransaction(any())).thenAnswer {
      spannerDatabase.databaseClient.readOnlyTransaction(it.getArgument(0))
    }
    val service =
      SpannerDataServices(clock, idGenerator, client, maxEventGroupReadStaleness = maxStaleness)
        .buildDataServices()
        .eventGroupsService

    service
      .streamEventGroups(streamEventGroupsRequest { this.allowStaleReads = allowStaleReads })
      .toList()

    verify(client).readOnlyTransaction(TimestampBound.strong())
    verifyNoMoreInteractions(client)
  }

  @Test
  fun `readByDataProviderIds returns hierarchy identity, details and timestamps`() = runBlocking {
    val provider = Population(clock, idGenerator).createDataProvider(dataProvidersService)
    val providerId = readDataProviderId(provider.externalDataProviderId)
    val hierarchyDetails = eventGroupHierarchyDetails {
      levels += level {
        entityType = "campaign"
        idEntityMetadataKey = "campaign_id"
        state = EventGroupHierarchyDetails.Level.State.ACTIVE
      }
    }
    setHierarchyDetails(provider.externalDataProviderId, hierarchyDetails)
    val databaseClient = spannerDatabase.databaseClient

    suspend fun readHierarchy() =
      databaseClient.singleUse().use { context ->
        EventGroupHierarchyReader().readByDataProviderIds(context, setOf(providerId)).single()
      }

    val created = readHierarchy()
    assertThat(created.internalDataProviderId).isEqualTo(providerId)
    assertThat(created.internalEventGroupHierarchyId).isEqualTo(InternalId(1L))
    assertThat(created.eventGroupHierarchy.hasCreateTime()).isTrue()
    assertThat(created.eventGroupHierarchy.hasUpdateTime()).isFalse()

    val update =
      Mutation.newUpdateBuilder("EventGroupHierarchies")
        .set("DataProviderId")
        .to(providerId.value)
        .set("EventGroupHierarchyId")
        .to(1L)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    val updatedAt =
      databaseClient.readWriteTransaction().use { runner ->
        runner.run { it.buffer(update) }
        runner.getCommitTimestamp()
      }
    assertThat(readHierarchy().eventGroupHierarchy)
      .isEqualTo(
        eventGroupHierarchy {
          externalDataProviderId = provider.externalDataProviderId
          externalEventGroupHierarchyId = "test-hierarchy"
          details = hierarchyDetails
          createTime = created.eventGroupHierarchy.createTime
          updateTime = updatedAt.toProto()
        }
      )
  }

  private suspend fun readDataProviderId(externalDataProviderId: Long): InternalId =
    spannerDatabase.databaseClient.singleUse().use { context ->
      checkNotNull(
        DataProviderReader.readDataProviderId(context, ExternalId(externalDataProviderId))
      )
    }

  override suspend fun setHierarchyDetails(
    externalDataProviderId: Long,
    details: EventGroupHierarchyDetails,
  ) {
    val databaseClient = spannerDatabase.databaseClient
    val dataProviderId = readDataProviderId(externalDataProviderId)
    val hierarchy =
      Mutation.newInsertOrUpdateBuilder("EventGroupHierarchies")
        .set("DataProviderId")
        .to(dataProviderId.value)
        .set("EventGroupHierarchyId")
        .to(1L)
        .set("ExternalEventGroupHierarchyId")
        .to("test-hierarchy")
        .set("EventGroupHierarchyDetails")
        .to(Value.protoMessage(details))
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    databaseClient.write(hierarchy)
  }

  override suspend fun setLegacyTombstoneStartTime(
    externalDataProviderId: Long,
    externalEventGroupId: Long,
  ) {
    val statement =
      Statement.newBuilder(
          """
          UPDATE EventGroups SET DataAvailabilityStartTime = CreateTime
          WHERE ExternalEventGroupId = @groupId
            AND DataProviderId = (
              SELECT DataProviderId FROM DataProviders WHERE ExternalDataProviderId = @providerId
            )
          """
            .trimIndent()
        )
        .bind("groupId")
        .to(externalEventGroupId)
        .bind("providerId")
        .to(externalDataProviderId)
        .build()
    val rows =
      spannerDatabase.databaseClient.readWriteTransaction().run { it.executeUpdate(statement) }
    check(rows == 1L)
  }

  override suspend fun readStoredHierarchyRows(
    externalDataProviderId: Long
  ): Map<Long, StoredHierarchyRow> {
    val statement =
      Statement.newBuilder(
          """
          SELECT ExternalEventGroupId, EntityPath, EntityMetadata, IsLeaf
          FROM EventGroups
          JOIN DataProviders USING (DataProviderId)
          WHERE ExternalDataProviderId = @externalId
          """
            .trimIndent()
        )
        .bind("externalId")
        .to(externalDataProviderId)
        .build()
    return spannerDatabase.databaseClient.singleUse().use { context ->
      context.executeQuery(statement).toList().associate { row ->
        val path = if (row.isNull("EntityPath")) null else row.getString("EntityPath")
        val metadata =
          if (row.isNull("EntityMetadata")) {
            Struct.getDefaultInstance()
          } else {
            row.getProtoMessage("EntityMetadata", Struct.getDefaultInstance())
          }
        row.getLong("ExternalEventGroupId") to
          StoredHierarchyRow(path, metadata, row.getBoolean("IsLeaf"))
      }
    }
  }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()
  }
}
