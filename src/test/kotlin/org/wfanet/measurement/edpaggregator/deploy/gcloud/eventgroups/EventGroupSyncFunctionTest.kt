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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.eventgroups

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.Empty
import com.google.protobuf.TextFormat
import com.google.protobuf.TypeRegistry
import com.google.protobuf.kotlin.toByteString
import com.google.protobuf.struct
import com.google.protobuf.timestamp
import com.google.protobuf.util.JsonFormat
import com.google.protobuf.value
import com.google.type.interval
import io.grpc.Status
import io.netty.handler.ssl.ClientAuth
import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.stub
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.wfanet.measurement.api.v2alpha.BatchCreateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.BatchCreateUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.BatchDeleteUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.BatchUpdateEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ClientAccountsGrpcKt.ClientAccountsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.CreateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.DeleteEventGroupRequest
import org.wfanet.measurement.api.v2alpha.EventGroup as CmmsEventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt.entityKey as cmmsEntityKey
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt.AdMetadataKt.campaignMetadata as cmmsCampaignMetadata
import org.wfanet.measurement.api.v2alpha.EventGroupMetadataKt.adMetadata as cmmsAdMetadata
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.ListClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequest
import org.wfanet.measurement.api.v2alpha.ListUnlinkedClientAccountsRequest
import org.wfanet.measurement.api.v2alpha.MediaType as CmmsMediaType
import org.wfanet.measurement.api.v2alpha.UnlinkedClientAccountsGrpcKt.UnlinkedClientAccountsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.UpdateEventGroupRequest
import org.wfanet.measurement.api.v2alpha.batchCreateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.batchCreateUnlinkedClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.batchUpdateEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.eventGroup as cmmsEventGroup
import org.wfanet.measurement.api.v2alpha.eventGroupMetadata as cmmsEventGroupMetadata
import org.wfanet.measurement.api.v2alpha.listClientAccountsResponse
import org.wfanet.measurement.api.v2alpha.listEventGroupsResponse
import org.wfanet.measurement.api.v2alpha.listUnlinkedClientAccountsResponse
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.CommonServer
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.toJson
import org.wfanet.measurement.config.edpaggregator.StorageParamsKt.fileSystemStorage
import org.wfanet.measurement.config.edpaggregator.eventGroupSyncConfig
import org.wfanet.measurement.config.edpaggregator.eventGroupSyncConfigs
import org.wfanet.measurement.config.edpaggregator.storageParams
import org.wfanet.measurement.config.edpaggregator.transportLayerSecurityParams
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroup.MediaType
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.MetadataKt.AdMetadataKt.campaignMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.MetadataKt.adMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.entityKey
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.EventGroupKt.metadata as eventGroupMetadata
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.MappedEventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.copy
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.eventGroup
import org.wfanet.measurement.edpaggregator.eventgroups.v1alpha.mappedEventGroup
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.EventGroupSyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.dataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.eventGroupSyncParams
import org.wfanet.measurement.gcloud.testing.FunctionsFrameworkInvokerProcess
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CompleteWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.RenewWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttempt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.WorkItemParamsKt.dataPathParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItemAttempt
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

@RunWith(JUnit4::class)
class EventGroupSyncFunctionTest() {
  private lateinit var grpcServer: CommonServer
  private lateinit var controlPlaneServer: CommonServer
  private lateinit var functionProcess: FunctionsFrameworkInvokerProcess
  private var workItemCompleted = false
  @Volatile private var workItemLeaseLost = false
  @Volatile private var failedWorkItem: WorkItem? = null
  private val workItemsService =
    object : WorkItemsCoroutineImplBase() {
      override suspend fun failWorkItem(request: FailWorkItemRequest): WorkItem =
        workItem {
            name = request.name
            generation = request.expectedWorkItemGeneration
            state = WorkItem.State.FAILED
          }
          .also { failedWorkItem = it }
    }
  private val workItemAttemptsService =
    object : WorkItemAttemptsCoroutineImplBase() {
      override suspend fun createWorkItemAttempt(
        request: CreateWorkItemAttemptRequest
      ): WorkItemAttempt {
        check(request.supportsAttemptLease)
        check(request.expectedWorkItemGeneration == 1L)
        return workItemAttempt {
          name = "${request.parent}/workItemAttempts/${request.workItemAttemptId}"
          state = WorkItemAttempt.State.ACTIVE
          leaseExpirationTime = timestamp { seconds = 1_900_000_000L }
        }
      }

      override suspend fun renewWorkItemAttempt(
        request: RenewWorkItemAttemptRequest
      ): WorkItemAttempt {
        if (workItemLeaseLost) {
          throw Status.FAILED_PRECONDITION.withDescription("Attempt lease lost")
            .asRuntimeException()
        }
        return workItemAttempt {
          name = request.name
          state = WorkItemAttempt.State.ACTIVE
        }
      }

      override suspend fun completeWorkItemAttempt(
        request: CompleteWorkItemAttemptRequest
      ): WorkItemAttempt {
        workItemCompleted = true
        return workItemAttempt {
          name = request.name
          state = WorkItemAttempt.State.SUCCEEDED
        }
      }

      override suspend fun failWorkItemAttempt(
        request: FailWorkItemAttemptRequest
      ): WorkItemAttempt = workItemAttempt {
        name = request.name
        state = WorkItemAttempt.State.FAILED
      }
    }
  private var firstBatchCreateStarted: CountDownLatch? = null
  private var firstBatchCreateMayComplete: CountDownLatch? = null

  private val kingdomEventGroups =
    ConcurrentHashMap<String, CmmsEventGroup>(
      listOf(
          cmmsEventGroup {
            name = "dataProviders/data-provider-1/eventGroups/reference-id-1"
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
            name = "dataProviders/data-provider-2/eventGroups/reference-id-2"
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
            name = "dataProviders/data-provider-3/eventGroups/reference-id-3"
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
        )
        .associateBy { it.name }
    )

  private val eventGroupsServiceMock: EventGroupsCoroutineImplBase = mockService {
    onBlocking { updateEventGroup(any<UpdateEventGroupRequest>()) }
      .thenAnswer { invocation ->
        val eventGroup = invocation.getArgument<UpdateEventGroupRequest>(0).eventGroup
        kingdomEventGroups[eventGroup.name] = eventGroup
        eventGroup
      }
    onBlocking { deleteEventGroup(any<DeleteEventGroupRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<DeleteEventGroupRequest>(0)
        checkNotNull(kingdomEventGroups.remove(request.name)).copy {
          state = CmmsEventGroup.State.DELETED
        }
      }
    onBlocking { createEventGroup(any<CreateEventGroupRequest>()) }
      .thenAnswer { invocation ->
        val eventGroup = invocation.getArgument<CreateEventGroupRequest>(0).eventGroup
        eventGroup
          .copy { name = "resource-name-for-${eventGroup.eventGroupReferenceId}" }
          .also { kingdomEventGroups[it.name] = it }
      }
    onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
      .thenAnswer { invocation ->
        val started = firstBatchCreateStarted
        if (started != null && started.count > 0) {
          started.countDown()
          checkNotNull(firstBatchCreateMayComplete).await()
        }
        batchCreateEventGroupsResponse {
          eventGroups +=
            invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map { subRequest
              ->
              subRequest.eventGroup
                .copy { name = "resource-name-for-${subRequest.eventGroup.eventGroupReferenceId}" }
                .also { kingdomEventGroups[it.name] = it }
            }
        }
      }
    onBlocking { batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>()) }
      .thenAnswer { invocation ->
        batchUpdateEventGroupsResponse {
          eventGroups +=
            invocation.getArgument<BatchUpdateEventGroupsRequest>(0).requestsList.map {
              it.eventGroup.also { eventGroup -> kingdomEventGroups[eventGroup.name] = eventGroup }
            }
        }
      }
    onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ListEventGroupsRequest>(0)
        val entityTypes = request.filter.entityTypeInList.ifEmpty { listOf("campaign") }
        listEventGroupsResponse {
          eventGroups +=
            kingdomEventGroups.values.filter {
              val entityType = if (it.hasEntityKey()) it.entityKey.entityType else "campaign"
              entityType in entityTypes
            }
        }
      }
  }

  private val clientAccountsServiceMock: ClientAccountsCoroutineImplBase = mockService {
    onBlocking { listClientAccounts(any<ListClientAccountsRequest>()) }
      .thenReturn(listClientAccountsResponse {})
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

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(eventGroupsServiceMock)
    addService(clientAccountsServiceMock)
    addService(unlinkedClientAccountsServiceMock)
  }

  @get:Rule val tempFolder = TemporaryFolder()

  @Before
  fun startInfra() {
    /** Start gRPC server with mock EventGroups service */
    grpcServer =
      CommonServer.fromParameters(
          verboseGrpcLogging = true,
          certs = serverCerts,
          clientAuth = ClientAuth.REQUIRE,
          nameForLogging = "EventGroupsServer",
          services =
            listOf(
              eventGroupsServiceMock.bindService(),
              clientAccountsServiceMock.bindService(),
              unlinkedClientAccountsServiceMock.bindService(),
              workItemAttemptsService.bindService(),
            ),
        )
        .start()
    controlPlaneServer =
      CommonServer.fromParameters(
          verboseGrpcLogging = true,
          certs = controlPlaneServerCerts,
          clientAuth = ClientAuth.REQUIRE,
          nameForLogging = "SecureComputationServer",
          services = listOf(workItemAttemptsService.bindService(), workItemsService.bindService()),
        )
        .start()
    functionProcess =
      FunctionsFrameworkInvokerProcess(
        javaBinaryPath = FUNCTION_BINARY_PATH,
        classTarget = GCG_TARGET,
      )
    logger.info("Started gRPC server on port ${grpcServer.port}")
  }

  @After
  fun cleanUp() {
    grpcServer.shutdown()
    controlPlaneServer.shutdown()
  }

  private suspend fun startFunction(envOverrides: Map<String, String> = emptyMap()): Int {
    val defaultEnv =
      mapOf(
        "FILE_STORAGE_ROOT" to tempFolder.root.toString(),
        "KINGDOM_TARGET" to "localhost:${grpcServer.port}",
        "KINGDOM_CERT_HOST" to "localhost",
        "KINGDOM_SHUTDOWN_DURATION_SECONDS" to "3",
        "OTEL_METRICS_EXPORTER" to "logging",
        "OTEL_TRACES_EXPORTER" to "logging",
        "OTEL_LOGS_EXPORTER" to "logging",
      )
    return functionProcess.start(defaultEnv + envOverrides)
  }

  @Test
  fun `binary push WorkItem publishes mapping and records completion`(): Unit = runBlocking {
    val response = invokeBinaryWorkItem(listOf(buildConcurrentEventGroup("work-item-reference")))
    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(workItemCompleted).isTrue()
    val mapping =
      checkNotNull(
          MesosRecordIoStorageClient(FileSystemStorageClient(tempFolder.root))
            .getBlob("mapped/event-groups.binpb")
        )
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
    assertThat(mapping.map { it.eventGroupReferenceId })
      .containsExactly("reference-id-1", "reference-id-2", "reference-id-3", "work-item-reference")
    verifyBlocking(eventGroupsServiceMock, times(1)) { listEventGroups(any()) }
  }

  @Test
  fun `binary push WorkItem records one failure and preserves the map for an unconfigured type`() =
    runBlocking {
      val mapKey = "mapped/event-groups.binpb"
      val previousMapping = mappedEventGroup {
        eventGroupReferenceId = "previous-reference"
        eventGroupResource = "dataProviders/example/eventGroups/previous"
      }
      File(tempFolder.root, "mapped").mkdirs()
      val storage = MesosRecordIoStorageClient(FileSystemStorageClient(tempFolder.root))
      storage.writeBlob(mapKey, flowOf(previousMapping.toByteString()))
      val eventGroup =
        buildConcurrentEventGroup("unconfigured-adset").copy {
          clearEventGroupReferenceId()
          entityKey = entityKey {
            entityType = "adset"
            entityId = "test-adset"
          }
        }

      val result =
        captureFunctionFailure("dataProviders/example") { invokeBinaryWorkItem(listOf(eventGroup)) }

      assertThat(result.statusCode).isEqualTo(200)
      assertThat(failedWorkItem?.state).isEqualTo(WorkItem.State.FAILED)
      assertThat(workItemCompleted).isFalse()
      val mapping =
        checkNotNull(storage.getBlob(mapKey)).read().map { MappedEventGroup.parseFrom(it) }.toList()
      assertThat(mapping).containsExactly(previousMapping)
      val failureMetric =
        checkNotNull(result.failureMetricLog) {
          "No EventGroupSync function failure metric for dataProviders/example"
        }
      assertThat(failureMetric).contains("value=1,")
    }

  @Test
  fun `binary push WorkItem mapping reflects updates and deletes`() = runBlocking {
    val updatedResource = "dataProviders/data-provider-1/eventGroups/updated"
    val deletedResource = "dataProviders/data-provider-1/eventGroups/deleted"
    val updatedEventGroup =
      buildConcurrentEventGroup("updated-reference").copy {
        entityKey = entityKey {
          entityType = "campaign"
          entityId = "updated-entity"
        }
      }
    val deletedEventGroup = eventGroup {
      eventGroupReferenceId = "deleted-reference"
      measurementConsumer = updatedEventGroup.measurementConsumer
      state = EventGroup.State.DELETED
      entityKey = entityKey {
        entityType = "campaign"
        entityId = "deleted-entity"
      }
    }
    kingdomEventGroups[updatedResource] = cmmsEventGroup {
      name = updatedResource
      measurementConsumer = updatedEventGroup.measurementConsumer
      eventGroupReferenceId = updatedEventGroup.eventGroupReferenceId
    }
    kingdomEventGroups[deletedResource] = cmmsEventGroup {
      name = deletedResource
      measurementConsumer = deletedEventGroup.measurementConsumer
      eventGroupReferenceId = deletedEventGroup.eventGroupReferenceId
      entityKey = cmmsEntityKey {
        entityType = "campaign"
        entityId = "deleted-entity"
      }
    }

    assertThat(invokeBinaryWorkItem(listOf(updatedEventGroup, deletedEventGroup)).statusCode())
      .isEqualTo(200)
    val mapping =
      checkNotNull(
          MesosRecordIoStorageClient(FileSystemStorageClient(tempFolder.root))
            .getBlob("mapped/event-groups.binpb")
        )
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()

    assertThat(mapping)
      .contains(
        mappedEventGroup {
          eventGroupReferenceId = updatedEventGroup.eventGroupReferenceId
          eventGroupResource = updatedResource
          entityKey = updatedEventGroup.entityKey
        }
      )
    assertThat(mapping.map { it.eventGroupResource }).doesNotContain(deletedResource)
    assertThat(mapping).hasSize(4)
    verifyBlocking(eventGroupsServiceMock) { batchUpdateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock) { deleteEventGroup(any()) }
  }

  @Test
  fun `binary push WorkItem stops before Kingdom mutations when the attempt lease is lost`() =
    runBlocking {
      eventGroupsServiceMock.stub {
        onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
          .thenAnswer {
            workItemLeaseLost = true
            listEventGroupsResponse {}
          }
      }

      assertThat(
          invokeBinaryWorkItem(listOf(buildConcurrentEventGroup("work-item-reference")))
            .statusCode()
        )
        .isEqualTo(500)
      verifyBlocking(eventGroupsServiceMock, times(0)) {
        batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
      }
      verifyBlocking(eventGroupsServiceMock, times(0)) {
        batchUpdateEventGroups(any<BatchUpdateEventGroupsRequest>())
      }
      verifyBlocking(eventGroupsServiceMock, times(0)) {
        deleteEventGroup(any<DeleteEventGroupRequest>())
      }
      assertThat(workItemCompleted).isFalse()
      assertThat(File(tempFolder.root, "mapped/event-groups.binpb").exists()).isFalse()
    }

  @Test
  fun `binary push WorkItem stops subsequent mutations when the attempt lease is lost`() =
    runBlocking {
      eventGroupsServiceMock.stub {
        onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) }
          .thenAnswer { invocation ->
            workItemLeaseLost = true
            batchCreateEventGroupsResponse {
              eventGroups +=
                invocation.getArgument<BatchCreateEventGroupsRequest>(0).requestsList.map {
                  it.eventGroup.copy {
                    name = "resource-name-for-" + it.eventGroup.eventGroupReferenceId
                  }
                }
            }
          }
      }

      val eventGroups = List(51) { buildConcurrentEventGroup("work-item-reference-" + it) }
      assertThat(invokeBinaryWorkItem(eventGroups).statusCode()).isEqualTo(500)
      verifyBlocking(eventGroupsServiceMock) {
        batchCreateEventGroups(any<BatchCreateEventGroupsRequest>())
      }
      verifyBlocking(eventGroupsServiceMock, times(0)) {
        deleteEventGroup(any<DeleteEventGroupRequest>())
      }
      assertThat(workItemCompleted).isFalse()
      assertThat(File(tempFolder.root, "mapped/event-groups.binpb").exists()).isFalse()
    }

  private suspend fun invokeBinaryWorkItem(eventGroups: List<EventGroup>): HttpResponse<String> {
    val config = eventGroupSyncConfig {
      dataProvider = "dataProviders/example"
      eventGroupsBlobUri = "file:///source/event-groups.binpb"
      eventGroupMapBlobUri = "file:///mapped/event-groups.binpb"
      cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    File(tempFolder.root, "mapped").mkdirs()
    val configDir = File(tempFolder.root, "configbucket").apply { mkdirs() }
    File(configDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(eventGroupSyncConfigs { configs += config }))
    MesosRecordIoStorageClient(FileSystemStorageClient(tempFolder.root))
      .writeBlob("source/event-groups.binpb", eventGroups.asFlow().map { it.toByteString() })
    val port =
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
          "SECURE_COMPUTATION_CONTROL_PLANE_TARGET" to "localhost:${controlPlaneServer.port}",
          "SECURE_COMPUTATION_CERT_HOST" to "localhost",
          "SECURE_COMPUTATION_CERT_FILE" to SECRETS_DIR.resolve("data_watcher_tls.pem").toString(),
          "SECURE_COMPUTATION_PRIVATE_KEY_FILE" to
            SECRETS_DIR.resolve("data_watcher_tls.key").toString(),
          "SECURE_COMPUTATION_CERT_COLLECTION_FILE" to
            SECRETS_DIR.resolve("secure_computation_root.pem").toString(),
        )
      )
    val task = workItem {
      name = "workItems/egs-http-test"
      queue = "event-group-sync-queue"
      generation = 1L
      workItemParams =
        Any.pack(
          workItemParams {
            appParams = Any.pack(eventGroupSyncParams { dataProvider = config.dataProvider })
            dataPathParams = dataPathParams {
              dataPath = config.eventGroupsBlobUri
              generation = 7L
            }
          }
        )
    }
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("x-goog-pubsub-message-id", "synthetic-message-id")
        .POST(HttpRequest.BodyPublishers.ofByteArray(task.toByteArray()))
        .build()
    return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
  }

  private data class FailedInvocation(val statusCode: Int, val failureMetricLog: String?)

  private fun invokeFunctionWithKingdomFailure(
    status: Status,
    previousMappedEventGroup: MappedEventGroup?,
    failListing: Boolean,
  ): FailedInvocation {
    eventGroupsServiceMock.stub {
      if (failListing) {
        onBlocking { listEventGroups(any<ListEventGroupsRequest>()) }
          .thenReturn(
            listEventGroupsResponse {
              eventGroups += cmmsEventGroup {
                name = "dataProviders/data-provider-1/eventGroups/partial-map"
                eventGroupReferenceId = "partial-map-reference"
              }
              nextPageToken = "next-page"
            }
          )
          .thenThrow(status.asRuntimeException())
      } else {
        onBlocking { batchCreateEventGroups(any<BatchCreateEventGroupsRequest>()) } doThrow
          status.asRuntimeException()
      }
    }
    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))
    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/path/campaigns-blob-uri.binpb",
          flowOf(buildConcurrentEventGroup("failure-reference-id").toByteString()),
        )
      if (previousMappedEventGroup != null) {
        MesosRecordIoStorageClient(storageClient)
          .writeBlob(
            "some/other/path/event-groups-map-uri",
            flowOf(previousMappedEventGroup.toByteString()),
          )
      }
    }
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .header("X-DataWatcher-Path", "file:///some/path/campaigns-blob-uri.binpb")
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()

    return captureFunctionFailure(config.dataProvider) {
      HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
    }
  }

  private inline fun captureFunctionFailure(
    dataProvider: String,
    invoke: () -> HttpResponse<String>,
  ): FailedInvocation {
    val providerPoint = "attributes={data_provider_name=\"$dataProvider\"}, value="
    val failureMetricLogs = LinkedBlockingQueue<String>()
    val metricLogHandler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          if (
            record.message.contains(FUNCTION_FAILURE_METRIC_NAME) &&
              record.message.contains(providerPoint) &&
              !record.message.contains("${providerPoint}0,")
          ) {
            failureMetricLogs.offer(record.message)
          }
        }

        override fun flush() {}

        override fun close() {}
      }
    val rootLogger = Logger.getLogger("")
    rootLogger.addHandler(metricLogHandler)
    return try {
      val response = invoke()
      FailedInvocation(response.statusCode(), failureMetricLogs.poll(5, TimeUnit.SECONDS))
    } finally {
      rootLogger.removeHandler(metricLogHandler)
    }
  }

  @Test
  fun `sync preserves map and records failure for retryable Kingdom failure`() {
    val previousMappedEventGroup: MappedEventGroup = mappedEventGroup {
      eventGroupReferenceId = "previous-reference-id"
      eventGroupResource = "dataProviders/data-provider-1/eventGroups/previous-event-group"
    }

    val result =
      invokeFunctionWithKingdomFailure(
        Status.DEADLINE_EXCEEDED,
        previousMappedEventGroup,
        failListing = false,
      )

    assertThat(result.statusCode).isEqualTo(503)
    assertThat(checkNotNull(result.failureMetricLog)).contains("value=1")
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(FileSystemStorageClient(tempFolder.root))
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
    }
    assertThat(mappedData).containsExactly(previousMappedEventGroup)
  }

  @Test
  fun `sync preserves map when Kingdom listing fails after a partial page`() {
    val previousMappedEventGroup = mappedEventGroup {
      eventGroupReferenceId = "previous-reference-id"
      eventGroupResource = "dataProviders/data-provider-1/eventGroups/previous-event-group"
    }

    val result =
      invokeFunctionWithKingdomFailure(
        Status.DEADLINE_EXCEEDED,
        previousMappedEventGroup,
        failListing = true,
      )

    assertThat(result.statusCode).isEqualTo(503)
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    val mappedData = runBlocking {
      checkNotNull(
          MesosRecordIoStorageClient(FileSystemStorageClient(tempFolder.root))
            .getBlob("some/other/path/event-groups-map-uri")
        )
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
    }
    assertThat(mappedData).containsExactly(previousMappedEventGroup)
  }

  @Test
  fun `sync returns internal server error for permanent Kingdom failure`() {
    assertThat(
        invokeFunctionWithKingdomFailure(
            Status.PERMISSION_DENIED,
            previousMappedEventGroup = null,
            failListing = false,
          )
          .statusCode
      )
      .isEqualTo(500)
  }

  private fun assertStaleInvocationDoesNotOverwriteDestination(
    previousMappedEventGroup: MappedEventGroup?
  ) {
    val staleEventGroup = buildConcurrentEventGroup("stale-reference-id")
    val winningEventGroup = buildConcurrentEventGroup("winning-reference-id")
    val winningMappedEventGroup: MappedEventGroup = mappedEventGroup {
      eventGroupReferenceId = winningEventGroup.eventGroupReferenceId
      eventGroupResource = "resource-name-for-${winningEventGroup.eventGroupReferenceId}"
    }
    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/stale-event-groups.binpb"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val recordIoStorageClient = MesosRecordIoStorageClient(storageClient)
    runBlocking {
      recordIoStorageClient.writeBlob(
        "some/path/stale-event-groups.binpb",
        flowOf(staleEventGroup.toByteString()),
      )
      recordIoStorageClient.writeBlob(
        "some/path/winning-event-groups.binpb",
        flowOf(winningEventGroup.toByteString()),
      )
      if (previousMappedEventGroup != null) {
        recordIoStorageClient.writeBlob(
          "some/other/path/event-groups-map-uri",
          flowOf(previousMappedEventGroup.toByteString()),
        )
      }
    }

    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }
    val url = "http://localhost:$port"
    val client = HttpClient.newHttpClient()
    val firstRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("X-DataWatcher-Path", "file:///some/path/stale-event-groups.binpb")
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val secondRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("X-DataWatcher-Path", "file:///some/path/winning-event-groups.binpb")
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()

    val firstInvocationStarted = CountDownLatch(1)
    val firstInvocationMayComplete = CountDownLatch(1)
    firstBatchCreateStarted = firstInvocationStarted
    firstBatchCreateMayComplete = firstInvocationMayComplete
    val firstResponseFuture = client.sendAsync(firstRequest, HttpResponse.BodyHandlers.ofString())
    check(firstInvocationStarted.await(10, TimeUnit.SECONDS)) {
      "Timed out waiting for the first invocation to reach BatchCreateEventGroups"
    }

    val secondResponseFuture = client.sendAsync(secondRequest, HttpResponse.BodyHandlers.ofString())
    val (secondResponse, winningFreshnessToken) =
      try {
        val response = secondResponseFuture.get(10, TimeUnit.SECONDS)
        val freshnessToken = runBlocking {
          checkNotNull(storageClient.getFreshnessToken("some/other/path/event-groups-map-uri"))
        }
        response to freshnessToken
      } finally {
        firstInvocationMayComplete.countDown()
      }
    val firstResponse = firstResponseFuture.get(10, TimeUnit.SECONDS)

    assertThat(secondResponse.statusCode()).isEqualTo(200)
    assertThat(firstResponse.statusCode()).isEqualTo(500)
    verifyBlocking(eventGroupsServiceMock, times(2)) { batchCreateEventGroups(any()) }
    val mappedData = runBlocking {
      recordIoStorageClient
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
    }
    assertThat(mappedData.map { it.eventGroupReferenceId })
      .containsExactly("reference-id-1", "reference-id-2", "reference-id-3", "winning-reference-id")
    assertThat(mappedData).contains(winningMappedEventGroup)
    assertThat(
        runBlocking { storageClient.getFreshnessToken("some/other/path/event-groups-map-uri") }
      )
      .isEqualTo(winningFreshnessToken)
  }

  private fun buildConcurrentEventGroup(referenceId: String) = eventGroup {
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
    mediaTypes += MediaType.VIDEO
  }

  @Test
  fun `sync registersUnregisteredEventGroups with legacy config sent over the wire as params`() {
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
      mediaTypes += listOf(MediaType.OTHER)
    }
    val testCampaigns = CAMPAIGNS + newCampaign
    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.binpb"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))

    runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/path/campaigns-blob-uri.binpb",
          testCampaigns.map { it.toByteString() }.asFlow(),
        )
    }

    // In practice, the DataWatcher makes this HTTP call
    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    assertThat(getResponse.statusCode()).isEqualTo(200)

    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
        .map { it.eventGroupReferenceId to it.eventGroupResource }
    }
    assertThat(mappedData)
      .containsExactlyElementsIn(
        listOf(
          "reference-id-1" to "dataProviders/data-provider-1/eventGroups/reference-id-1",
          "reference-id-2" to "dataProviders/data-provider-2/eventGroups/reference-id-2",
          "reference-id-3" to "dataProviders/data-provider-3/eventGroups/reference-id-3",
          "reference-id-4" to "resource-name-for-reference-id-4",
        )
      )
  }

  @Test
  fun `sync writes unlinked client accounts`() {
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
      clientAccountReferenceId = "client-ref-unlinked"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val config = eventGroupSyncConfig {
      dataProvider = "dataProviders/some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.binpb"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/path/campaigns-blob-uri.binpb",
          listOf(unlinkedEventGroup).map { it.toByteString() }.asFlow(),
        )
    }

    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    assertThat(getResponse.statusCode()).isEqualTo(200)

    val captor = argumentCaptor<BatchCreateUnlinkedClientAccountsRequest>()
    verifyBlocking(unlinkedClientAccountsServiceMock, times(1)) {
      batchCreateUnlinkedClientAccounts(captor.capture())
    }
    val request = captor.firstValue
    assertThat(request.parent).isEqualTo("dataProviders/some-data-provider")
    val account = request.requestsList.single().unlinkedClientAccount
    assertThat(account.clientAccountReferenceId).isEqualTo("client-ref-unlinked")
    assertThat(account.entityMetadata.fieldsMap["brand_name"]?.stringValue)
      .isEqualTo("brand-unlinked")
    assertThat(account.eventGroupReferenceId).isEqualTo("reference-id-unlinked")
  }

  @Test
  fun `sync registersUnregisteredEventGroups using JSON format`() {
    val newCampaign =
      """
        {
          "eventGroups": [
            {
              "eventGroupReferenceId": "reference-id-4",
              "eventGroupMetadata": {
                "adMetadata": {
                  "campaignMetadata": {
                    "brand": "brand-2",
                    "campaign": "campaign-2"
                  }
                }
              },
              "dataAvailabilityInterval": {
                "startTime": "1970-01-01T00:03:20Z",
                "endTime": "1970-01-01T00:05:00Z"
              },
              "measurementConsumer": "measurementConsumers/measurement-consumer-2",
              "mediaTypes": ["OTHER"]
            },
            {
              "eventGroupReferenceId": "reference-id-5",
              "eventGroupMetadata": {
                "adMetadata": {
                  "campaignMetadata": {
                    "brand": "brand-2",
                    "campaign": "campaign-3"
                  }
                }
              },
              "dataAvailabilityInterval": {
                "startTime": "1970-01-01T00:03:20Z",
                "endTime": "1970-01-01T00:05:00Z"
              },
              "measurementConsumer": "measurementConsumers/measurement-consumer-2",
              "mediaTypes": ["OTHER"]
            }
           ]
          }
    """
        .trimIndent()

    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.json"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))

    runBlocking {
      storageClient.writeBlob(
        "some/path/campaigns-blob-uri.json",
        flowOf(ByteString.copyFromUtf8(newCampaign)),
      )
    }

    // In practice, the DataWatcher makes this HTTP call
    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    assertThat(getResponse.statusCode()).isEqualTo(200)
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
        .map { it.eventGroupReferenceId to it.eventGroupResource }
    }
    assertThat(mappedData)
      .containsExactlyElementsIn(
        listOf(
          "reference-id-1" to "dataProviders/data-provider-1/eventGroups/reference-id-1",
          "reference-id-2" to "dataProviders/data-provider-2/eventGroups/reference-id-2",
          "reference-id-3" to "dataProviders/data-provider-3/eventGroups/reference-id-3",
          "reference-id-4" to "resource-name-for-reference-id-4",
          "reference-id-5" to "resource-name-for-reference-id-5",
        )
      )
  }

  @Test
  fun `sync preserves event group map when JSON parsing fails after partial output`() {
    val previousMappedEventGroup: MappedEventGroup = mappedEventGroup {
      eventGroupReferenceId = "previous-reference-id"
      eventGroupResource = "previous-resource-name"
    }
    val firstEventGroupJson = JsonFormat.printer().print(CAMPAIGNS.first())
    val newCampaign =
      """
        {
          "eventGroups": [
            $firstEventGroupJson,
            {
    """
        .trimIndent()

    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.json"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))

    val previousFreshnessToken = runBlocking {
      storageClient.writeBlob(
        "some/path/campaigns-blob-uri.json",
        flowOf(ByteString.copyFromUtf8(newCampaign)),
      )
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/other/path/event-groups-map-uri",
          flowOf(previousMappedEventGroup.toByteString()),
        )
      checkNotNull(storageClient.getFreshnessToken("some/other/path/event-groups-map-uri"))
    }

    // In practice, the DataWatcher makes this HTTP call
    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("X-DataWatcher-Path", "")
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val failureMetricLogs = LinkedBlockingQueue<String>()
    val metricLogHandler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          if (record.message.contains(FUNCTION_FAILURE_METRIC_NAME)) {
            failureMetricLogs.offer(record.message)
          }
        }

        override fun flush() {}

        override fun close() {}
      }
    val rootLogger = Logger.getLogger("")
    rootLogger.addHandler(metricLogHandler)
    val (getResponse, failureMetricLog) =
      try {
        client.send(getRequest, HttpResponse.BodyHandlers.ofString()) to
          failureMetricLogs.poll(5, TimeUnit.SECONDS)
      } finally {
        rootLogger.removeHandler(metricLogHandler)
      }
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    assertThat(getResponse.statusCode()).isEqualTo(500)
    assertThat(checkNotNull(failureMetricLog)).contains("value=1")
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
    }
    assertThat(mappedData).containsExactly(previousMappedEventGroup)
    assertThat(
        runBlocking { storageClient.getFreshnessToken("some/other/path/event-groups-map-uri") }
      )
      .isEqualTo(previousFreshnessToken)
  }

  @Test
  fun `sync does not overwrite a newer event group map generation`() {
    val previousMappedEventGroup: MappedEventGroup = mappedEventGroup {
      eventGroupReferenceId = "previous-reference-id"
      eventGroupResource = "previous-resource-name"
    }

    assertStaleInvocationDoesNotOverwriteDestination(previousMappedEventGroup)
  }

  @Test
  fun `sync does not overwrite a concurrent first event group map publication`() {
    assertStaleInvocationDoesNotOverwriteDestination(previousMappedEventGroup = null)
  }

  @Test
  fun `sync registersUnregisteredEventGroups using JSON format with snake_case field name`() {
    // Production writes the top-level repeated field as snake_case `event_groups` (the format that
    // triggered the OOM). Ensure it is parsed the same as the camelCase `eventGroups` spelling.
    val newCampaign =
      """
        {
          "event_groups": [
            {
              "eventGroupReferenceId": "reference-id-4",
              "eventGroupMetadata": {
                "adMetadata": {
                  "campaignMetadata": {
                    "brand": "brand-2",
                    "campaign": "campaign-2"
                  }
                }
              },
              "dataAvailabilityInterval": {
                "startTime": "1970-01-01T00:03:20Z",
                "endTime": "1970-01-01T00:05:00Z"
              },
              "measurementConsumer": "measurementConsumers/measurement-consumer-2",
              "mediaTypes": ["OTHER"]
            },
            {
              "eventGroupReferenceId": "reference-id-5",
              "eventGroupMetadata": {
                "adMetadata": {
                  "campaignMetadata": {
                    "brand": "brand-2",
                    "campaign": "campaign-3"
                  }
                }
              },
              "dataAvailabilityInterval": {
                "startTime": "1970-01-01T00:03:20Z",
                "endTime": "1970-01-01T00:05:00Z"
              },
              "measurementConsumer": "measurementConsumers/measurement-consumer-2",
              "mediaTypes": ["OTHER"]
            }
           ]
          }
    """
        .trimIndent()

    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.json"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      storageClient.writeBlob(
        "some/path/campaigns-blob-uri.json",
        flowOf(ByteString.copyFromUtf8(newCampaign)),
      )
    }

    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())

    assertThat(getResponse.statusCode()).isEqualTo(200)
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
        .map { it.eventGroupReferenceId to it.eventGroupResource }
    }
    assertThat(mappedData)
      .containsExactlyElementsIn(
        listOf(
          "reference-id-1" to "dataProviders/data-provider-1/eventGroups/reference-id-1",
          "reference-id-2" to "dataProviders/data-provider-2/eventGroups/reference-id-2",
          "reference-id-3" to "dataProviders/data-provider-3/eventGroups/reference-id-3",
          "reference-id-4" to "resource-name-for-reference-id-4",
          "reference-id-5" to "resource-name-for-reference-id-5",
        )
      )
  }

  @Test
  fun `sync throws for JSON with zero event groups`() {
    val newCampaign =
      """
        {
          "event_groups": []
        }
    """
        .trimIndent()

    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.json"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      storageClient.writeBlob(
        "some/path/campaigns-blob-uri.json",
        flowOf(ByteString.copyFromUtf8(newCampaign)),
      )
    }

    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())

    assertThat(getResponse.statusCode()).isEqualTo(500)
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
    assertThat(runBlocking { storageClient.getBlob("some/other/path/event-groups-map-uri") })
      .isNull()
  }

  @Test
  fun `sync ignores unknown top-level fields in JSON`() {
    // Unknown top-level fields are skipped rather than causing the whole upload to fail.
    val newCampaign =
      """
        {
          "unexpectedTopLevelField": "ignored",
          "event_groups": [
            {
              "eventGroupReferenceId": "reference-id-4",
              "eventGroupMetadata": {
                "adMetadata": {
                  "campaignMetadata": {
                    "brand": "brand-2",
                    "campaign": "campaign-2"
                  }
                }
              },
              "dataAvailabilityInterval": {
                "startTime": "1970-01-01T00:03:20Z",
                "endTime": "1970-01-01T00:05:00Z"
              },
              "measurementConsumer": "measurementConsumers/measurement-consumer-2",
              "mediaTypes": ["OTHER"]
            }
           ]
          }
    """
        .trimIndent()

    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.json"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    runBlocking {
      storageClient.writeBlob(
        "some/path/campaigns-blob-uri.json",
        flowOf(ByteString.copyFromUtf8(newCampaign)),
      )
    }

    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())

    assertThat(getResponse.statusCode()).isEqualTo(200)
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchCreateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
        .map { it.eventGroupReferenceId to it.eventGroupResource }
    }
    assertThat(mappedData)
      .containsExactly(
        "reference-id-1" to "dataProviders/data-provider-1/eventGroups/reference-id-1",
        "reference-id-2" to "dataProviders/data-provider-2/eventGroups/reference-id-2",
        "reference-id-3" to "dataProviders/data-provider-3/eventGroups/reference-id-3",
        "reference-id-4" to "resource-name-for-reference-id-4",
      )
  }

  @Test
  fun `sync registersUnregisteredEventGroups with path from data watcher with legacy config sent over the wire as params`() {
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
      mediaTypes += listOf(MediaType.OTHER)
    }
    val testCampaigns = CAMPAIGNS + newCampaign
    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      eventGroupsBlobUri = "file:///some/path/that/does/not/exist"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))

    runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/path/campaigns-blob-uri.binpb",
          testCampaigns.map { it.toByteString() }.asFlow(),
        )
    }

    // In practice, the DataWatcher makes this HTTP call
    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("X-DataWatcher-Path", "file:///some/path/campaigns-blob-uri.binpb")
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    assertThat(getResponse.statusCode()).isEqualTo(200)

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    assertThat(createCaptor.firstValue.parent).isEqualTo("some-data-provider")
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
        .map { it.eventGroupReferenceId to it.eventGroupResource }
    }
    assertThat(mappedData)
      .containsExactlyElementsIn(
        listOf(
          "reference-id-1" to "dataProviders/data-provider-1/eventGroups/reference-id-1",
          "reference-id-2" to "dataProviders/data-provider-2/eventGroups/reference-id-2",
          "reference-id-3" to "dataProviders/data-provider-3/eventGroups/reference-id-3",
          "reference-id-4" to "resource-name-for-reference-id-4",
        )
      )
  }

  @Test
  fun `sync registersUnregisteredEventGroups with Any-wrapped v1alpha params`() {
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
      mediaTypes += listOf(MediaType.OTHER)
    }
    val testCampaigns = CAMPAIGNS + newCampaign

    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs {
      configs += eventGroupSyncConfig {
        dataProvider = "some-data-provider"
        eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.binpb"
        eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
        this.cmmsConnection = transportLayerSecurityParams {
          certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
          privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
          certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
        }
        eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
        eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
      }
      configs += eventGroupSyncConfig {
        dataProvider = "other-data-provider"
        eventGroupsBlobUri = "file:///other/path/campaigns-blob-uri.binpb"
        eventGroupMapBlobUri = "file:///other/path/event-groups-map-uri"
        this.cmmsConnection = transportLayerSecurityParams {
          certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
          privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
          certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
        }
        eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
        eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
      }
    }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Build the Any-wrapped params JSON
    val params = eventGroupSyncParams { dataProvider = "some-data-provider" }
    val any = Any.pack(params)
    val anyTypeRegistry =
      TypeRegistry.newBuilder().add(EventGroupSyncParams.getDescriptor()).build()
    val anyJson = JsonFormat.printer().usingTypeRegistry(anyTypeRegistry).print(any)

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))

    runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/path/campaigns-blob-uri.binpb",
          testCampaigns.map { it.toByteString() }.asFlow(),
        )
    }

    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(anyJson))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    assertThat(getResponse.statusCode()).isEqualTo(200)

    val createCaptor = argumentCaptor<BatchCreateEventGroupsRequest>()
    verifyBlocking(eventGroupsServiceMock, times(1)) {
      batchCreateEventGroups(createCaptor.capture())
    }
    assertThat(createCaptor.firstValue.parent).isEqualTo("some-data-provider")
    verifyBlocking(eventGroupsServiceMock, times(1)) { batchUpdateEventGroups(any()) }
    val mappedData = runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .getBlob("some/other/path/event-groups-map-uri")!!
        .read()
        .map { MappedEventGroup.parseFrom(it) }
        .toList()
        .map { it.eventGroupReferenceId to it.eventGroupResource }
    }
    assertThat(mappedData)
      .containsExactlyElementsIn(
        listOf(
          "reference-id-1" to "dataProviders/data-provider-1/eventGroups/reference-id-1",
          "reference-id-2" to "dataProviders/data-provider-2/eventGroups/reference-id-2",
          "reference-id-3" to "dataProviders/data-provider-3/eventGroups/reference-id-3",
          "reference-id-4" to "resource-name-for-reference-id-4",
        )
      )
  }

  @Test
  fun `sync returns error for Any-wrapped params with invalid data provider`() {
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs {
      configs += eventGroupSyncConfig {
        dataProvider = "some-data-provider"
        eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.binpb"
        eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
        this.cmmsConnection = transportLayerSecurityParams {
          certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
          privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
          certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
        }
        eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
        eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
      }
    }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Build Any-wrapped params with a data provider that doesn't match any config
    val params = eventGroupSyncParams { dataProvider = "nonexistent-data-provider" }
    val any = Any.pack(params)
    val anyTypeRegistry =
      TypeRegistry.newBuilder().add(EventGroupSyncParams.getDescriptor()).build()
    val anyJson = JsonFormat.printer().usingTypeRegistry(anyTypeRegistry).print(any)

    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val client = HttpClient.newHttpClient()
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .POST(HttpRequest.BodyPublishers.ofString(anyJson))
        .build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())

    assertThat(response.statusCode()).isEqualTo(500)
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `sync returns error for Any-wrapped params with unsupported type`() {
    // Write runtime config to the config bucket
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs {
      configs += eventGroupSyncConfig {
        dataProvider = "some-data-provider"
        eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.binpb"
        eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
        this.cmmsConnection = transportLayerSecurityParams {
          certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
          privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
          certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
        }
        eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
        eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
      }
    }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    // Build Any-wrapped params with a type that is not EventGroupSyncParams
    val params = dataAvailabilitySyncParams { dataProvider = "some-data-provider" }
    val any = Any.pack(params)
    val anyTypeRegistry =
      TypeRegistry.newBuilder().add(DataAvailabilitySyncParams.getDescriptor()).build()
    val invalidAnyJson = JsonFormat.printer().usingTypeRegistry(anyTypeRegistry).print(any)

    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val client = HttpClient.newHttpClient()
    val request =
      HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:$port"))
        .POST(HttpRequest.BodyPublishers.ofString(invalidAnyJson))
        .build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())

    assertThat(response.statusCode()).isEqualTo(500)
    verifyBlocking(eventGroupsServiceMock, times(0)) { batchCreateEventGroups(any()) }
  }

  @Test
  fun `sync mixed blob forwards entity_key and entity_metadata for new-style EGs only`() {
    val legacyCampaign = eventGroup {
      eventGroupReferenceId = "reference-id-mixed-legacy"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-legacy"
            campaign = "campaign-legacy"
          }
        }
      }
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.OTHER)
    }
    val newStyleCampaign = eventGroup {
      eventGroupReferenceId = "reference-id-mixed-new"
      this.eventGroupMetadata = eventGroupMetadata {
        this.adMetadata = adMetadata {
          this.campaignMetadata = campaignMetadata {
            brand = "brand-new"
            campaign = "campaign-new"
          }
        }
        entityMetadata = struct { fields["ad_group"] = value { stringValue = "ag-fn-1" } }
      }
      entityKey = entityKey {
        entityType = "creative"
        entityId = "cr-fn-1"
      }
      measurementConsumer = "measurementConsumers/measurement-consumer-2"
      dataAvailabilityInterval = interval {
        startTime = timestamp { seconds = 200 }
        endTime = timestamp { seconds = 300 }
      }
      mediaTypes += listOf(MediaType.VIDEO)
    }
    val testCampaigns = listOf(legacyCampaign, newStyleCampaign)

    val config = eventGroupSyncConfig {
      dataProvider = "some-data-provider"
      entityKeyTypes += listOf("campaign", "creative")
      eventGroupsBlobUri = "file:///some/path/campaigns-blob-uri.binpb"
      eventGroupMapBlobUri = "file:///some/other/path/event-groups-map-uri"
      this.cmmsConnection = transportLayerSecurityParams {
        certFilePath = SECRETS_DIR.resolve("edp7_tls.pem").toString()
        privateKeyFilePath = SECRETS_DIR.resolve("edp7_tls.key").toString()
        certCollectionFilePath = SECRETS_DIR.resolve("kingdom_root.pem").toString()
      }
      eventGroupStorage = storageParams { fileSystem = fileSystemStorage {} }
      eventGroupMapStorage = storageParams { fileSystem = fileSystemStorage {} }
    }
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    val runtimeConfig = eventGroupSyncConfigs { configs += config }
    File(configBucketDir, "config.textproto")
      .writeText(TextFormat.printer().printToString(runtimeConfig))

    File("${tempFolder.root}/some/path").mkdirs()
    File("${tempFolder.root}/some/other/path").mkdirs()
    val port = runBlocking {
      startFunction(
        mapOf(
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "config.textproto",
        )
      )
    }

    val url = "http://localhost:$port"
    logger.info("Testing Cloud Function at: $url")

    val storageClient = FileSystemStorageClient(File(tempFolder.root.toString()))

    runBlocking {
      MesosRecordIoStorageClient(storageClient)
        .writeBlob(
          "some/path/campaigns-blob-uri.binpb",
          testCampaigns.map { it.toByteString() }.asFlow(),
        )
    }

    val client = HttpClient.newHttpClient()
    val getRequest =
      HttpRequest.newBuilder()
        .uri(URI.create(url))
        .POST(HttpRequest.BodyPublishers.ofString(config.toJson()))
        .build()
    val getResponse = client.send(getRequest, HttpResponse.BodyHandlers.ofString())
    logger.info("Response status: ${getResponse.statusCode()}")
    logger.info("Response body: ${getResponse.body()}")

    assertThat(getResponse.statusCode()).isEqualTo(200)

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
    assertThat(newStyle.entityKey.entityId).isEqualTo("cr-fn-1")
    assertThat(newStyle.eventGroupMetadata.entityMetadata.fieldsMap["ad_group"])
      .isEqualTo(value { stringValue = "ag-fn-1" })
  }

  companion object {
    private val SECRETS_DIR: Path =
      getRuntimePath(
        Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
      )!!
    private val serverCerts =
      SigningCerts.fromPemFiles(
        certificateFile = SECRETS_DIR.resolve("kingdom_tls.pem").toFile(),
        privateKeyFile = SECRETS_DIR.resolve("kingdom_tls.key").toFile(),
        trustedCertCollectionFile = SECRETS_DIR.resolve("edp7_root.pem").toFile(),
      )
    private val controlPlaneServerCerts =
      SigningCerts.fromPemFiles(
        certificateFile = SECRETS_DIR.resolve("secure_computation_tls.pem").toFile(),
        privateKeyFile = SECRETS_DIR.resolve("secure_computation_tls.key").toFile(),
        trustedCertCollectionFile = SECRETS_DIR.resolve("secure_computation_root.pem").toFile(),
      )
    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private val FUNCTION_BINARY_PATH =
      Paths.get(
        "wfa_measurement_system",
        "src",
        "main",
        "kotlin",
        "org",
        "wfanet",
        "measurement",
        "edpaggregator",
        "deploy",
        "gcloud",
        "eventgroups",
        "testing",
        "InvokeEventGroupSyncFunction",
      )
    private const val GCG_TARGET =
      "org.wfanet.measurement.edpaggregator.deploy.gcloud.eventgroups.EventGroupSyncFunction"
    private const val FUNCTION_FAILURE_METRIC_NAME = "edpa.event_group.sync_function_failure"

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
          measurementConsumer = "measurementConsumers/measurement-consumer-2"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-2"
                campaign = "campaign-2"
              }
            }
          }
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        },
        eventGroup {
          eventGroupReferenceId = "reference-id-3"
          measurementConsumer = "measurementConsumers/measurement-consumer-2"
          this.eventGroupMetadata = eventGroupMetadata {
            this.adMetadata = adMetadata {
              this.campaignMetadata = campaignMetadata {
                brand = "brand-2"
                campaign = "campaign-3"
              }
            }
          }
          dataAvailabilityInterval = interval {
            startTime = timestamp { seconds = 200 }
            endTime = timestamp { seconds = 300 }
          }
          mediaTypes += listOf(MediaType.OTHER)
        },
      )
  }
}
