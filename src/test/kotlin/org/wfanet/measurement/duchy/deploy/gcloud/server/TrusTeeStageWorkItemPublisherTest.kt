// Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.deploy.gcloud.server

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import io.grpc.ManagedChannel
import io.grpc.Status
import java.io.FileNotFoundException
import java.io.IOException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.kotlin.any
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyNoInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.crypto.testing.TestData
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseReader
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseReader.ReadyTrusTeeStage
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeStageWorkItems
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.EnsureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.GetWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.copy
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import picocli.CommandLine

class TrusTeeStageWorkItemPublisherTest {
  private val computations: GcpSpannerComputationsDatabaseReader = mock()
  private val workItems: WorkItemsCoroutineImplBase = mockService()

  @get:Rule val temporaryFolder = TemporaryFolder()
  @get:Rule val grpc = GrpcTestServerRule { addService(workItems) }

  @Test
  fun `a lost postcommit reply cannot block another page`() = runBlocking {
    assertEnsureRecovery(commitBeforeTimeout = true)
  }

  @Test
  fun `a precommit timeout is retried with the same routing`() = runBlocking {
    assertEnsureRecovery(commitBeforeTimeout = false)
  }

  private suspend fun assertEnsureRecovery(commitBeforeTimeout: Boolean) {
    val first = stage("first", Stage.INITIALIZED, 1)
    val second = stage("second", Stage.COMPUTING, 2)
    whenever(computations.readReadyTrusTeeStages(NOW, null, 1)).thenReturn(listOf(first))
    whenever(computations.readReadyTrusTeeStages(NOW, first, 1)).thenReturn(listOf(second))
    whenever(computations.readReadyTrusTeeStages(NOW, second, 1)).thenReturn(emptyList())
    val attemptedRequests = mutableListOf<EnsureWorkItemRequest>()
    val committedItems = mutableMapOf<String, WorkItem>()
    whenever(workItems.ensureWorkItem(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<EnsureWorkItemRequest>(0)
      attemptedRequests += request
      if (attemptedRequests.size == 1) {
        if (commitBeforeTimeout) committedItems[request.workItemId] = ensured(request)
        throw Status.DEADLINE_EXCEEDED.asException()
      }
      committedItems.getOrPut(request.workItemId) { ensured(request) }
    }
    val subject = publisher(pageSize = 1)

    subject.reconcilePage()
    assertThat(committedItems.containsKey(id(first))).isEqualTo(commitBeforeTimeout)
    repeat(3) { subject.reconcilePage() }

    assertThat(attemptedRequests.map { it.workItemId })
      .containsExactly(id(first), id(second), id(first))
      .inOrder()
    assertThat(attemptedRequests.first()).isEqualTo(attemptedRequests.last())
    assertThat(committedItems.keys).containsExactly(id(first), id(second))
    assertThat(
        TrusTeeStageWorkItems.unpack(committedItems.getValue(id(second)).workItemParams).stage
      )
      .isEqualTo(Stage.COMPUTING)
    verify(workItems, never()).getWorkItem(any())
  }

  @Test
  fun `an unavailable verification read cannot block later candidates`() =
    runBlocking<Unit> {
      val first = stage("first", Stage.INITIALIZED, 1)
      val second = stage("second", Stage.COMPUTING, 2)
      whenever(computations.readReadyTrusTeeStages(NOW, null, 1)).thenReturn(listOf(first))
      whenever(computations.readReadyTrusTeeStages(NOW, first, 1)).thenReturn(listOf(second))
      whenever(computations.readReadyTrusTeeStages(NOW, second, 1)).thenReturn(emptyList())
      whenever(computations.readRunnableTrusTeeStage(first.globalComputationId))
        .thenThrow(IllegalArgumentException("database read failed"))
        .thenReturn(Stage.COMPUTING)
      whenever(workItems.ensureWorkItem(any())).thenAnswer {
        val request = it.getArgument<EnsureWorkItemRequest>(0)
        val item = ensured(request)
        if (request.workItemId == id(first)) item.copy { state = WorkItem.State.SUCCEEDED }
        else item
      }
      val publisher = publisher(pageSize = 1)
      val log = captureLogs { repeat(4) { publisher.reconcilePage() } }

      assertThat(log).contains("Could not verify TrusTEE WorkItem ${id(first)}")
      val requests = argumentCaptor<EnsureWorkItemRequest>()
      verify(workItems, times(3)).ensureWorkItem(requests.capture())
      assertThat(requests.allValues.map { it.workItemId })
        .containsExactly(id(first), id(second), id(first))
        .inOrder()
      assertThat(requests.firstValue).isEqualTo(requests.lastValue)
    }

  @Test
  fun `failed collision and false success are reported without replacing existing items`() =
    runBlocking<Unit> {
      val failed = stage("failed", Stage.INITIALIZED, 1)
      val collision = stage("collision", Stage.INITIALIZED, 2)
      val falseSuccess = stage("false-success", Stage.COMPUTING, 3)
      val advanced = stage("advanced", Stage.INITIALIZED, 4)
      val rows = listOf(failed, collision, falseSuccess, advanced)
      whenever(computations.readReadyTrusTeeStages(NOW, null, 5)).thenReturn(rows)
      whenever(computations.readRunnableTrusTeeStage(falseSuccess.globalComputationId))
        .thenReturn(Stage.COMPUTING)
      whenever(computations.readRunnableTrusTeeStage(advanced.globalComputationId))
        .thenReturn(Stage.COMPUTING)
      val saved = mutableMapOf<String, WorkItem>()
      whenever(workItems.ensureWorkItem(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<EnsureWorkItemRequest>(0)
        val name = "workItems/${request.workItemId}"
        val original =
          saved.getOrPut(name) {
            ensured(request).copy {
              state =
                if (request.workItemId == id(failed)) WorkItem.State.FAILED
                else WorkItem.State.SUCCEEDED
              if (request.workItemId == id(collision)) queue = "unrelated"
            }
          }
        if (original.queue == "unrelated") throw Status.ALREADY_EXISTS.asException()
        throw Status.FAILED_PRECONDITION.asException()
      }
      whenever(workItems.getWorkItem(any())).thenAnswer { invocation ->
        val name = invocation.getArgument<GetWorkItemRequest>(0).name
        saved.getValue(name)
      }
      val log = captureLogs { publisher(pageSize = 5).reconcilePage() }

      assertThat(log).contains("WorkItem ${id(failed)} is failed")
      assertThat(log)
        .contains("WorkItem ${id(collision)}: existing item has different routing fields")
      assertThat(log)
        .contains(
          "WorkItem ${id(falseSuccess)}: item succeeded while its Duchy stage is still runnable"
        )
      assertThat(log).doesNotContain(id(advanced))
      verify(workItems, times(4)).ensureWorkItem(any())
      verify(workItems).getWorkItem(getWorkItemRequest { name = "workItems/${id(advanced)}" })
      verify(workItems, never()).retryWorkItem(any())
    }

  @Test
  fun `publisher repeats a failed scan until cancelled`() = runTest {
    val ready = stage("ready", Stage.INITIALIZED, 1)
    whenever(workItems.ensureWorkItem(any())).thenAnswer { invocation ->
      ensured(invocation.getArgument(0))
    }
    var scanCount = 0
    val subject =
      TrusTeeStageWorkItemPublisher(
        readReadyPage = { _, _, _ ->
          when (++scanCount) {
            1 -> throw IOException("transient test read failure")
            2 -> listOf(ready)
            else -> throw CancellationException("test shut down the publisher")
          }
        },
        readRunnableStage = { error("a queued item does not require a stage reread") },
        workItems = WorkItemsCoroutineStub(grpc.channel),
        duchyId = DUCHY,
        queue = QUEUE,
      )
    val logs = captureLogs { assertFailsWith<CancellationException> { subject.run() } }
    assertThat(scanCount).isEqualTo(3)
    assertThat(logs).contains("Unable to scan ready TrusTEE stages: IOException")
    verify(workItems).ensureWorkItem(any())
  }

  @Test
  fun `precondition from publication remains retryable when the existing item is still queued`() =
    runBlocking<Unit> {
      val ready = stage("ready", Stage.COMPUTING, 1)
      whenever(computations.readReadyTrusTeeStages(NOW, null, 2)).thenReturn(listOf(ready))
      val itemName = "workItems/${id(ready)}"
      whenever(workItems.ensureWorkItem(any()))
        .thenThrow(Status.FAILED_PRECONDITION.asRuntimeException())
      whenever(workItems.getWorkItem(any()))
        .thenReturn(WorkItem.newBuilder().setName(itemName).setState(WorkItem.State.QUEUED).build())

      val logs = captureLogs { publisher(pageSize = 2).reconcilePage() }

      assertThat(logs)
        .contains("Could not ensure TrusTEE WorkItem ${id(ready)}: FAILED_PRECONDITION")
      verify(workItems).getWorkItem(getWorkItemRequest { name = itemName })
      verify(workItems, never()).retryWorkItem(any())
    }

  @Test
  fun `a corrupt ready row does not block a later page`() =
    runBlocking<Unit> {
      val bad = stage(" ", Stage.INITIALIZED, 1)
      val good = stage("next", Stage.COMPUTING, 2)
      whenever(computations.readReadyTrusTeeStages(NOW, null, 1)).thenReturn(listOf(bad))
      whenever(computations.readReadyTrusTeeStages(NOW, bad, 1)).thenReturn(listOf(good))
      whenever(workItems.ensureWorkItem(any())).thenAnswer { ensured(it.getArgument(0)) }
      val subject = publisher(pageSize = 1)

      val logs = captureLogs { repeat(2) { subject.reconcilePage() } }

      assertThat(logs).contains("Skipping ready TrusTEE stage without a global computation ID")
      val requests = argumentCaptor<EnsureWorkItemRequest>()
      verify(workItems).ensureWorkItem(requests.capture())
      assertThat(requests.firstValue.workItemId).isEqualTo(id(good))
    }

  @Test
  fun `an inconsistent WorkItem response cannot confirm another stage`() =
    runBlocking<Unit> {
      val rows =
        listOf("name", "params", "ordering", "unknown", "running").mapIndexed { index, id ->
          stage(id, Stage.COMPUTING, index.toLong())
        }
      whenever(computations.readReadyTrusTeeStages(NOW, null, 10)).thenReturn(rows)
      val mismatched = rows.associateBy({ id(it) }, { it.globalComputationId })
      whenever(workItems.ensureWorkItem(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<EnsureWorkItemRequest>(0)
        ensured(request).copy {
          when (mismatched.getValue(request.workItemId)) {
            "name" -> name = "workItems/unrelated"
            "params" -> workItemParams = TrusTeeStageWorkItems.params("other", Stage.COMPUTING)
            "ordering" -> serializationKey = "unrelated"
            "unknown" -> state = WorkItem.State.STATE_UNSPECIFIED
            else -> state = WorkItem.State.RUNNING
          }
        }
      }

      val logs = captureLogs { publisher(pageSize = 10).reconcilePage() }

      for (row in rows.take(3)) {
        assertThat(logs).contains("WorkItem ${id(row)}: existing item has different routing fields")
      }
      assertThat(logs).contains("WorkItem ${id(rows[3])}: unexpected state STATE_UNSPECIFIED")
      assertThat(logs).doesNotContain(id(rows[4]))
      verify(computations, never()).readRunnableTrusTeeStage(any())
    }

  @Test
  fun `legacy server flags do not construct a publisher channel`() {
    assertThat(server().openWorkItemPublisherChannel()).isNull()
  }

  @Test
  fun `legacy server lifecycle never scans or calls WorkItems`(): Unit = runBlocking {
    val command = server()
    command.withWorkItemPublisher(computations, command.openWorkItemPublisherChannel()) {}
    verifyNoInteractions(computations)
    verify(workItems, never()).ensureWorkItem(any())
    verify(workItems, never()).getWorkItem(any())
  }

  @Test
  fun `enabled server stops publishing before its caller closes the channel`() = runBlocking {
    val channel = grpc.channel as ManagedChannel
    val ready = stage("backlog", Stage.INITIALIZED, 1)
    whenever(computations.readReadyTrusTeeStages(any(), anyOrNull(), any()))
      .thenReturn(listOf(ready))
    val submitted = CompletableDeferred<EnsureWorkItemRequest>()
    whenever(workItems.ensureWorkItem(any())).thenAnswer {
      val request = it.getArgument<EnsureWorkItemRequest>(0)
      submitted.complete(request)
      ensured(request)
    }
    server(*publisherFlags("AGGREGATOR")).withWorkItemPublisher(computations, channel) {
      val request = withTimeout(10_000) { submitted.await() }
      assertThat(request.workItemId).isEqualTo(id(ready))
      assertThat(request.workItem.queue).isEqualTo(QUEUE)
      assertThat(channel.isShutdown).isFalse()
    }
    // The scope has joined the publisher; Spanner and the channel still belong to its caller.
    assertThat(channel.isShutdown).isFalse()
  }

  @Test
  fun `publisher rejects a nonaggregator before reading TLS material`() {
    val error =
      assertFailsWith<IllegalArgumentException> {
        server(*publisherFlags("NON_AGGREGATOR")).openWorkItemPublisherChannel()
      }
    assertThat(error.message).contains("Only a TrusTEE aggregator can publish WorkItems")
  }

  @Test
  fun `publisher rejects missing TLS material during startup`() {
    assertFailsWith<FileNotFoundException> {
      server(*publisherFlags("AGGREGATOR")).openWorkItemPublisherChannel()
    }
  }

  @Test
  fun `publisher requires the whole flag group when enabled`() {
    assertFailsWith<CommandLine.MissingParameterException> {
      server("--trustee-work-item-queue=trus-tee-v1")
    }
  }

  @Test
  fun `publisher cancellation is not swallowed while checking an existing success`() = runTest {
    val stage = stage("ready", Stage.COMPUTING, 1)
    whenever(workItems.ensureWorkItem(any())).thenAnswer {
      ensured(it.getArgument(0)).copy { state = WorkItem.State.SUCCEEDED }
    }
    val publisher =
      TrusTeeStageWorkItemPublisher(
        readReadyPage = { _, _, _ -> listOf(stage) },
        readRunnableStage = { throw CancellationException("test stopped the publisher") },
        workItems = WorkItemsCoroutineStub(grpc.channel),
        duchyId = DUCHY,
        queue = QUEUE,
      )

    assertFailsWith<CancellationException> { publisher.reconcilePage() }
    verify(workItems).ensureWorkItem(any())
  }

  @Test
  fun `publisher rejects empty routing flags before TLS startup`() {
    val flags = publisherFlags("AGGREGATOR")
    for ((index, flag) in flags.withIndex()) {
      if (
        !flag.startsWith("--trustee-work-item-queue=") &&
          !flag.startsWith("--trustee-work-item-api-target=")
      )
        continue
      val invalid = flags.clone()
      invalid[index] = flag.substringBefore("=") + "="
      val error =
        assertFailsWith<IllegalArgumentException> {
          server(*invalid).openWorkItemPublisherChannel()
        }
      assertThat(error.message).contains("queue and API target are required")
    }
  }

  @Test
  fun `enabled aggregator can construct the mTLS channel`() {
    val flags =
      publisherFlags("AGGREGATOR").map { flag ->
        when (flag.substringBefore("=")) {
          "--trustee-work-item-tls-cert-file" ->
            "--trustee-work-item-tls-cert-file=${TestData.FIXED_SERVER_CERT_PEM_FILE}"
          "--trustee-work-item-tls-key-file" ->
            "--trustee-work-item-tls-key-file=${TestData.FIXED_SERVER_KEY_FILE}"
          "--trustee-work-item-cert-collection-file" ->
            "--trustee-work-item-cert-collection-file=${TestData.FIXED_CA_CERT_PEM_FILE}"
          else -> flag
        }
      }
    val channel = checkNotNull(server(*flags.toTypedArray()).openWorkItemPublisherChannel())
    try {
      assertThat(channel.authority()).isEqualTo("localhost:8443")
    } finally {
      channel.shutdownNow()
    }
  }

  private fun server(vararg publisherFlags: String): GcsSpannerComputationsServer {
    val server = GcsSpannerComputationsServer()
    CommandLine(server)
      .registerConverter(Duration::class.java) { it.toDuration() }
      .parseArgs(
        "--duchy-name=aggregator",
        "--tls-cert-file=cert.pem",
        "--tls-key-file=key.pem",
        "--cert-collection-file=roots.pem",
        "--kingdom-system-api-target=localhost:8888",
        "--port=8443",
        "--health-port=8080",
        "--spanner-project=project",
        "--spanner-instance=instance",
        "--spanner-database=database",
        "--google-cloud-storage-project=project",
        "--google-cloud-storage-bucket=bucket",
        *publisherFlags,
      )
    return server
  }

  private fun publisherFlags(role: String): Array<String> {
    val config = temporaryFolder.newFile("protocols_setup_config.textproto")
    config.writeText("trus_tee { role: $role }")
    val missing = config.resolveSibling("missing.pem")
    return arrayOf(
      "--protocols-setup-config=$config",
      "--trustee-work-item-queue=trus-tee-v1",
      "--trustee-work-item-api-target=localhost:8443",
      "--trustee-work-item-tls-cert-file=$missing",
      "--trustee-work-item-tls-key-file=$missing",
      "--trustee-work-item-cert-collection-file=$missing",
    )
  }

  private fun publisher(pageSize: Int) =
    TrusTeeStageWorkItemPublisher(
      computations,
      WorkItemsCoroutineStub(grpc.channel),
      DUCHY,
      QUEUE,
      clock = Clock.fixed(NOW, ZoneOffset.UTC),
      pageSize = pageSize,
    )

  private fun stage(id: String, stage: Stage, localId: Long) =
    ReadyTrusTeeStage(id, stage, NOW, NOW, localId)

  private fun id(stage: ReadyTrusTeeStage) =
    TrusTeeStageWorkItems.id(DUCHY, stage.globalComputationId, stage.stage)

  private fun ensured(request: EnsureWorkItemRequest) =
    request.workItem.copy {
      name = "workItems/${request.workItemId}"
      state = WorkItem.State.QUEUED
    }

  private suspend fun captureLogs(action: suspend () -> Unit): String {
    val messages = mutableListOf<String>()
    val handler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          messages += record.message
        }

        override fun flush() {}

        override fun close() {}
      }
    val logger = Logger.getLogger(TrusTeeStageWorkItemPublisher::class.java.name)
    logger.addHandler(handler)
    try {
      action()
      return messages.joinToString("\n")
    } finally {
      logger.removeHandler(handler)
    }
  }

  companion object {
    private const val DUCHY = "aggregator"
    private const val QUEUE = "trus-tee-v1"
    private val NOW = Instant.parse("2026-01-01T00:00:00Z")
  }
}
