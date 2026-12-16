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

package org.wfanet.measurement.securecomputation.deploy.gcloud.spanner

import com.google.cloud.Timestamp
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Any
import com.google.protobuf.Message
import io.grpc.Status
import io.grpc.StatusRuntimeException
import java.time.Instant
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.wfa.measurement.queue.testing.testWork
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingDispatchWorkItemParamsKt.recoveryParams
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelingDispatchWorkItemParams
import org.wfanet.measurement.gcloud.spanner.bufferInsertMutation
import org.wfanet.measurement.gcloud.spanner.bufferUpdateMutation
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItemAttempt
import org.wfanet.measurement.internal.securecomputation.controlplane.copy
import org.wfanet.measurement.internal.securecomputation.controlplane.createWorkItemAttemptRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.createWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.ensureWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.failWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.getWorkItemAttemptRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.processWorkItemDeadLetterRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.retryWorkItemRequest
import org.wfanet.measurement.internal.securecomputation.controlplane.workItem
import org.wfanet.measurement.internal.securecomputation.controlplane.workItemAttempt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem as PublicWorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.WorkItemParamsKt.dataPathParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.QueueWorkItemState
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.getWorkItemByResourceId
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.insertWorkItemPublication
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.readQueueOldestActiveWorkItems
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.readQueueWorkItemStates
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.workItemPublicationExists
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping
import org.wfanet.measurement.securecomputation.service.internal.WorkItemPublisher
import org.wfanet.measurement.securecomputation.service.internal.testing.TestConfig
import org.wfanet.measurement.securecomputation.service.internal.testing.WorkItemsServiceTest

class SpannerWorkItemsServiceTest : WorkItemsServiceTest() {

  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.SECURECOMPUTATION_CHANGELOG_PATH)

  override fun initServices(
    queueMapping: QueueMapping,
    idGenerator: IdGenerator,
    workItemPublisher: WorkItemPublisher,
  ): Services {
    val serviceDispatcher = Dispatchers.Default
    val workItemPublicationRunner =
      WorkItemPublicationRunner(spannerDatabase.databaseClient, queueMapping, workItemPublisher)
    return Services(
      SpannerWorkItemsService(
        spannerDatabase.databaseClient,
        queueMapping,
        idGenerator,
        workItemPublicationRunner,
      ),
      SpannerWorkItemAttemptsService(
        spannerDatabase.databaseClient,
        queueMapping,
        idGenerator,
        serviceDispatcher,
      ),
    )
  }

  @Test
  fun `independent snapshots return active ages and counts for requested queues`(): Unit =
    runBlocking {
      val older = Instant.parse("2026-01-01T01:00:00Z")
      val newer = older.plusSeconds(30)
      data class Fixture(val queue: Long, val state: WorkItem.State, val createTime: Instant)
      val rows =
        listOf(
          Fixture(11, WorkItem.State.QUEUED, newer),
          Fixture(11, WorkItem.State.QUEUED, older),
          Fixture(11, WorkItem.State.RUNNING, newer),
          Fixture(12, WorkItem.State.FAILED, older),
          Fixture(12, WorkItem.State.SUCCEEDED, older.minusSeconds(30)),
          Fixture(11, WorkItem.State.SUCCEEDED, older.minusSeconds(60)),
          Fixture(14, WorkItem.State.QUEUED, older),
          Fixture(15, WorkItem.State.RUNNING, newer),
          Fixture(16, WorkItem.State.QUEUED, newer),
          Fixture(16, WorkItem.State.RUNNING, older),
        )
      spannerDatabase.databaseClient.readWriteTransaction().run { txn ->
        rows.forEachIndexed { index, row ->
          txn.bufferInsertMutation("WorkItems") {
            set("WorkItemId").to(index.toLong() + 1)
            set("WorkItemResourceId").to("snapshot-test-$index")
            set("QueueId").to(row.queue)
            set("State").to(row.state)
            set("CreateTime").to(Timestamp.ofTimeSecondsAndNanos(row.createTime.epochSecond, 0))
            set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
          }
        }
      }
      val queueIds = listOf(11L, 12L, 13L, 15L, 16L)
      val counts = spannerDatabase.databaseClient.readQueueWorkItemStates(queueIds)
      assertThat(counts.readTime).isGreaterThan(newer)
      assertThat(counts.rows)
        .containsExactly(
          QueueWorkItemState(11, WorkItem.State.QUEUED, 2),
          QueueWorkItemState(11, WorkItem.State.RUNNING, 1),
          QueueWorkItemState(11, WorkItem.State.SUCCEEDED, 1),
          QueueWorkItemState(12, WorkItem.State.FAILED, 1),
          QueueWorkItemState(12, WorkItem.State.SUCCEEDED, 1),
          QueueWorkItemState(15, WorkItem.State.RUNNING, 1),
          QueueWorkItemState(16, WorkItem.State.QUEUED, 1),
          QueueWorkItemState(16, WorkItem.State.RUNNING, 1),
        )

      val ages = spannerDatabase.databaseClient.readQueueOldestActiveWorkItems(queueIds)
      assertThat(ages.readTime).isGreaterThan(newer)
      assertThat(ages.rows).containsExactly(11L, older, 15L, newer, 16L, older)
    }

  @Test
  fun `later-version-first creation supersedes delayed older version`() =
    runBlocking<Unit> {
      val publisher = RecordingPublisher()
      val services = initServices(TestConfig.QUEUE_MAPPING, IdGenerator.Default, publisher)

      val newer =
        services.service.createWorkItem(
          sourceWorkItemRequest(
            resourceId = "newer-work-item",
            generation = 200L,
            createTime = SOURCE_CREATE_TIME.plusSeconds(1),
          )
        )
      val older =
        services.service.createWorkItem(
          sourceWorkItemRequest(
            resourceId = "older-work-item",
            generation = 100L,
            createTime = SOURCE_CREATE_TIME,
          )
        )

      assertThat(newer.state).isEqualTo(WorkItem.State.QUEUED)
      assertThat(older.state).isEqualTo(WorkItem.State.SUCCEEDED)
      assertThat(publisher.workItemNames).containsExactly("workItems/newer-work-item")
    }

  @Test
  fun `receiver rejects a published WorkItem superseded by a newer source version`() =
    runBlocking<Unit> {
      val services =
        initServices(TestConfig.QUEUE_MAPPING, IdGenerator.Default, RecordingPublisher())
      val older =
        services.service.createWorkItem(
          sourceWorkItemRequest(
            resourceId = "older-work-item",
            generation = 100L,
            createTime = SOURCE_CREATE_TIME,
          )
        )
      services.service.createWorkItem(
        sourceWorkItemRequest(
          resourceId = "newer-work-item",
          generation = 200L,
          createTime = SOURCE_CREATE_TIME.plusSeconds(1),
        )
      )

      val exception =
        assertFailsWith<StatusRuntimeException> {
          services.workItemAttemptsService.createWorkItemAttempt(
            createWorkItemAttemptRequest {
              expectedWorkItemGeneration = older.generation
              workItemAttempt = workItemAttempt {
                workItemResourceId = older.workItemResourceId
                workItemAttemptResourceId = "stale-delivery-attempt"
              }
            }
          )
        }
      val persisted =
        services.service.getWorkItem(
          org.wfanet.measurement.internal.securecomputation.controlplane.getWorkItemRequest {
            workItemResourceId = older.workItemResourceId
          }
        )

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(persisted.state).isEqualTo(WorkItem.State.SUCCEEDED)
    }

  @Test
  fun `ordinary dispatch source is indexed while historical recovery is admitted`() =
    runBlocking<Unit> {
      val publisher = RecordingPublisher()
      val services = initServices(TestConfig.QUEUE_MAPPING, IdGenerator.Default, publisher)
      val newer =
        services.service.createWorkItem(
          dispatchSourceRequest("ordinary-new", 200L, SOURCE_CREATE_TIME.plusSeconds(1))
        )
      val older =
        services.service.createWorkItem(
          dispatchSourceRequest("ordinary-old", 100L, SOURCE_CREATE_TIME)
        )
      val recovery =
        services.service.createWorkItem(
          dispatchSourceRequest("recovery-old", 100L, SOURCE_CREATE_TIME, recoveryReplay = true)
        )
      assertThat(newer.state).isEqualTo(WorkItem.State.QUEUED)
      assertThat(older.state).isEqualTo(WorkItem.State.SUCCEEDED)
      assertThat(recovery.state).isEqualTo(WorkItem.State.QUEUED)
      assertThat(publisher.workItemNames)
        .containsExactly("workItems/ordinary-new", "workItems/recovery-old")
      val columns =
        spannerDatabase.databaseClient
          .singleUse()
          .executeQuery(
            com.google.cloud.spanner.Statement.newBuilder(
                "SELECT SourceDataPath, SourceObjectGeneration, SourceObjectCreateTime FROM WorkItems WHERE WorkItemResourceId = @id"
              )
              .bind("id")
              .to("ordinary-new")
              .build()
          )
          .single()
      assertThat(columns.getString("SourceDataPath")).isEqualTo(SOURCE_DATA_PATH)
      assertThat(columns.getLong("SourceObjectGeneration")).isEqualTo(200L)
      assertThat(columns.isNull("SourceObjectCreateTime")).isFalse()
    }

  private fun dispatchSourceRequest(
    resourceId: String,
    generation: Long,
    createTime: Instant,
    recoveryReplay: Boolean = false,
  ): org.wfanet.measurement.internal.securecomputation.controlplane.CreateWorkItemRequest {
    val original = sourceWorkItemRequest(resourceId, generation, createTime)
    val source =
      original.workItem.workItemParams
        .unpack(PublicWorkItem.WorkItemParams::class.java)
        .dataPathParams
    return original.copy {
      workItem =
        original.workItem.copy {
          serializationKey = ""
          workItemParams =
            workItemParams {
                appParams =
                  vidLabelingDispatchWorkItemParams {
                      dataProvider = "dataProviders/provider"
                      if (recoveryReplay)
                        recovery = recoveryParams {
                          this.source = source
                          sourceUpload = "dataProviders/provider/rawImpressionUploads/source"
                          uploadHealingOperation =
                            "dataProviders/provider/uploadHealingOperations/operation"
                        }
                    }
                    .pack()
                if (!recoveryReplay) dataPathParams = source
              }
              .pack()
        }
    }
  }

  private fun sourceWorkItemRequest(resourceId: String, generation: Long, createTime: Instant) =
    createWorkItemRequest {
      workItem = workItem {
        workItemResourceId = resourceId
        queueResourceId = "test-topid-id"
        serializationKey = SERIALIZATION_KEY
        workItemParams =
          workItemParams {
              dataPathParams = dataPathParams {
                dataPath = SOURCE_DATA_PATH
                this.generation = generation
                this.createTime = createTime.toProtoTime()
              }
            }
            .pack()
      }
    }

  private class RecordingPublisher : WorkItemPublisher {
    val workItemNames = mutableListOf<String>()

    override suspend fun publishMessage(queueName: String, message: Message) {
      workItemNames += (message as PublicWorkItem).name
    }
  }

  @Test
  fun `legacy DLQ terminalization removes outbox without publishing`() = runBlocking {
    var publicationCount = 0
    val services =
      initServices(
        TestConfig.QUEUE_MAPPING,
        IdGenerator.Default,
        object : WorkItemPublisher {
          override suspend fun publishMessage(queueName: String, message: Message) {
            publicationCount++
            if (publicationCount == 2) error("publication unavailable")
          }
        },
      )
    val created =
      services.service.createWorkItem(
        createWorkItemRequest {
          workItem = workItem {
            workItemResourceId = "legacy-dlq-work-item"
            queueResourceId = "test-topid-id"
            workItemParams = Any.pack(testWork { userName = "UserName" })
          }
        }
      )
    services.workItemAttemptsService.createWorkItemAttempt(
      createWorkItemAttemptRequest {
        expectedWorkItemGeneration = created.generation
        workItemAttempt = workItemAttempt {
          workItemResourceId = created.workItemResourceId
          workItemAttemptResourceId = "legacy-attempt"
        }
      }
    )

    val failed =
      services.service.processWorkItemDeadLetter(
        processWorkItemDeadLetterRequest {
          workItemResourceId = created.workItemResourceId
          expectedWorkItemGeneration = created.generation
        }
      )
    val workItemId =
      spannerDatabase.databaseClient.singleUse().use { transaction ->
        transaction
          .getWorkItemByResourceId(TestConfig.QUEUE_MAPPING, created.workItemResourceId)
          .workItemId
      }
    val publicationExists =
      spannerDatabase.databaseClient.singleUse().use { transaction ->
        transaction.workItemPublicationExists(workItemId)
      }

    assertThat(failed.state).isEqualTo(WorkItem.State.FAILED)
    assertThat(failed.generation).isEqualTo(created.generation)
    assertThat(publicationExists).isFalse()
    assertThat(publicationCount).isEqualTo(1)
  }

  @Test
  fun `failWorkItem fails active attempt after more than one page of attempts`() = runBlocking {
    val services =
      initServices(
        TestConfig.QUEUE_MAPPING,
        IdGenerator.Default,
        object : WorkItemPublisher {
          override suspend fun publishMessage(queueName: String, message: Message) {}
        },
      )
    val created =
      services.service.createWorkItem(
        createWorkItemRequest {
          workItem = workItem {
            workItemResourceId = "many-attempts-work-item"
            queueResourceId = "test-topid-id"
            workItemParams = Any.pack(testWork { userName = "UserName" })
          }
        }
      )
    val workItemId =
      spannerDatabase.databaseClient.singleUse().use { readContext ->
        readContext
          .getWorkItemByResourceId(TestConfig.QUEUE_MAPPING, created.workItemResourceId)
          .workItemId
      }
    spannerDatabase.databaseClient.readWriteTransaction().run { transaction ->
      repeat(102) { index ->
        transaction.bufferInsertMutation("WorkItemAttempts") {
          set("WorkItemId").to(workItemId)
          set("WorkItemAttemptId").to(index.toLong() + 1L)
          set("WorkItemAttemptResourceId").to("attempt-$index")
          set("State")
            .to(
              if (index == 101) {
                WorkItemAttempt.State.ACTIVE
              } else {
                WorkItemAttempt.State.FAILED
              }
            )
          set("CreateTime").to(Value.COMMIT_TIMESTAMP)
          set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
        }
      }
      transaction.bufferUpdateMutation("WorkItems") {
        set("WorkItemId").to(workItemId)
        set("State").to(WorkItem.State.RUNNING)
        set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
      }
    }

    services.service.failWorkItem(
      failWorkItemRequest {
        workItemResourceId = created.workItemResourceId
        expectedWorkItemGeneration = created.generation
      }
    )

    val updatedAttempt =
      services.workItemAttemptsService.getWorkItemAttempt(
        getWorkItemAttemptRequest {
          workItemResourceId = created.workItemResourceId
          workItemAttemptResourceId = "attempt-101"
        }
      )
    assertThat(updatedAttempt.state).isEqualTo(WorkItemAttempt.State.FAILED)
  }

  @Test
  fun `queued dead letter removes existing publication`() = runBlocking {
    val services =
      initServices(
        TestConfig.QUEUE_MAPPING,
        IdGenerator.Default,
        object : WorkItemPublisher {
          override suspend fun publishMessage(queueName: String, message: Message) {}
        },
      )
    val created =
      services.service.createWorkItem(
        createWorkItemRequest {
          workItem = workItem {
            workItemResourceId = "queued-dead-letter-work-item"
            queueResourceId = "test-topid-id"
            workItemParams = Any.pack(testWork { userName = "UserName" })
          }
        }
      )
    val workItemId =
      spannerDatabase.databaseClient.singleUse().use { transaction ->
        transaction
          .getWorkItemByResourceId(TestConfig.QUEUE_MAPPING, created.workItemResourceId)
          .workItemId
      }
    spannerDatabase.databaseClient.readWriteTransaction().run { transaction ->
      transaction.insertWorkItemPublication(workItemId, Instant.now().plusSeconds(3600))
    }

    val failed =
      services.service.processWorkItemDeadLetter(
        processWorkItemDeadLetterRequest {
          workItemResourceId = created.workItemResourceId
          expectedWorkItemGeneration = created.generation
        }
      )

    assertThat(failed.state).isEqualTo(WorkItem.State.FAILED)
    assertThat(failed.generation).isEqualTo(created.generation)
    val publicationExists =
      spannerDatabase.databaseClient.singleUse().use { transaction ->
        transaction.workItemPublicationExists(workItemId)
      }
    assertThat(publicationExists).isFalse()
  }

  @Test
  fun `retry queued WorkItem immediately publishes deferred row`() = runBlocking {
    var publicationCount = 0
    val services =
      initServices(
        TestConfig.QUEUE_MAPPING,
        IdGenerator.Default,
        object : WorkItemPublisher {
          override suspend fun publishMessage(queueName: String, message: Message) {
            publicationCount++
          }
        },
      )
    val created =
      services.service.createWorkItem(
        createWorkItemRequest {
          workItem = workItem {
            workItemResourceId = "deferred-work-item"
            queueResourceId = "test-topid-id"
            workItemParams = Any.pack(testWork { userName = "UserName" })
          }
        }
      )
    val workItemId =
      spannerDatabase.databaseClient.singleUse().use { transaction ->
        transaction
          .getWorkItemByResourceId(TestConfig.QUEUE_MAPPING, created.workItemResourceId)
          .workItemId
      }
    spannerDatabase.databaseClient.readWriteTransaction().run { transaction ->
      transaction.insertWorkItemPublication(workItemId, Instant.now().plusSeconds(3600))
    }
    spannerDatabase.databaseClient.readWriteTransaction().run { transaction ->
      transaction.bufferUpdateMutation("WorkItemPublications") {
        set("WorkItemId").to(workItemId)
        set("QueueResolutionFailed").to(true)
        set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
      }
    }

    val retried =
      services.service.retryWorkItem(
        retryWorkItemRequest {
          workItemResourceId = created.workItemResourceId
          expectedWorkItemGeneration = created.generation
        }
      )

    assertThat(retried.generation).isEqualTo(created.generation)
    assertThat(publicationCount).isEqualTo(2)
    val publicationExists =
      spannerDatabase.databaseClient.singleUse().use { transaction ->
        transaction.workItemPublicationExists(workItemId)
      }
    assertThat(publicationExists).isFalse()
  }

  @Test
  fun `concurrent EnsureWorkItem calls return the same WorkItem`() = runBlocking {
    val services =
      initServices(
        TestConfig.QUEUE_MAPPING,
        IdGenerator.Default,
        object : WorkItemPublisher {
          override suspend fun publishMessage(queueName: String, message: Message) {}
        },
      )
    val request = ensureWorkItemRequest {
      workItem = workItem {
        workItemResourceId = "concurrent-ensure-work-item"
        queueResourceId = "test-topid-id"
        workItemParams = Any.pack(testWork { userName = "UserName" })
      }
    }

    val results =
      (1..8)
        .map { async(Dispatchers.Default) { services.service.ensureWorkItem(request) } }
        .awaitAll()

    assertThat(results.map { it.workItemResourceId }.distinct())
      .containsExactly(request.workItem.workItemResourceId)
    assertThat(results.map { it.generation }.distinct()).containsExactly(1L)
    Unit
  }

  companion object {
    private const val SOURCE_DATA_PATH = "gs://bucket/model-line/model-line-1/2026-08-15/done"
    private const val SERIALIZATION_KEY =
      "data-availability:dataProviders/provider-1:modelLines/model-line-1"
    private val SOURCE_CREATE_TIME = Instant.parse("2026-08-15T10:15:30Z")
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()
  }
}
