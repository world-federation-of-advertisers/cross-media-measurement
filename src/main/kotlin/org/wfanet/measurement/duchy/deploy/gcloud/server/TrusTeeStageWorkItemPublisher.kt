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

import io.grpc.Status
import io.grpc.StatusException
import java.time.Clock
import java.time.Instant
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseReader
import org.wfanet.measurement.duchy.deploy.gcloud.spanner.computation.GcpSpannerComputationsDatabaseReader.ReadyTrusTeeStage
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeStageWorkItems
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams.Stage
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.EnsureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.ensureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem

/** Reconciles committed runnable TrusTEE stages with the existing WorkItem outbox. */
class TrusTeeStageWorkItemPublisher(
  private val readReadyPage: suspend (Instant, ReadyTrusTeeStage?, Int) -> List<ReadyTrusTeeStage>,
  private val readRunnableStage: suspend (String) -> Stage?,
  private val workItems: WorkItemsCoroutineStub,
  private val duchyId: String,
  private val queue: String,
  private val clock: Clock = Clock.systemUTC(),
  private val pageSize: Int = 100,
) {
  constructor(
    computations: GcpSpannerComputationsDatabaseReader,
    workItems: WorkItemsCoroutineStub,
    duchyId: String,
    queue: String,
    clock: Clock = Clock.systemUTC(),
    pageSize: Int = 100,
  ) : this(
    computations::readReadyTrusTeeStages,
    computations::readRunnableTrusTeeStage,
    workItems,
    duchyId,
    queue,
    clock,
    pageSize,
  )

  private var cutoff: Instant? = null
  private var cursor: ReadyTrusTeeStage? = null

  /** Repeats bounded scans until cancelled. */
  suspend fun run() {
    while (true) {
      try {
        reconcilePage()
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        logger.warning { "Unable to scan ready TrusTEE stages: ${e.javaClass.simpleName}" }
      }
      delay(1_000)
    }
  }

  /** Processes a single page. Each scan uses one cutoff and restarts after its last page. */
  suspend fun reconcilePage() {
    val scanCutoff = cutoff ?: clock.instant().also { cutoff = it }
    val stages = readReadyPage(scanCutoff, cursor, pageSize)
    for (stage in stages) {
      if (stage.globalComputationId.isBlank()) {
        logger.severe {
          "Skipping ready TrusTEE stage without a global computation ID: local ID ${stage.computationId}"
        }
        continue
      }
      val id = TrusTeeStageWorkItems.id(duchyId, stage.globalComputationId, stage.stage)
      try {
        ensureStage(id, stage)
      } catch (e: CancellationException) {
        throw e
      } catch (e: StatusException) {
        logger.warning { "Could not ensure TrusTEE WorkItem $id: ${e.status.code}" }
      } catch (e: IllegalStateException) {
        logger.severe { "Unexpected TrusTEE WorkItem $id: ${e.message}" }
      }
    }
    if (stages.size < pageSize) {
      cutoff = null
      cursor = null
    } else {
      cursor = stages.last()
    }
  }

  private suspend fun ensureStage(id: String, stage: ReadyTrusTeeStage) {
    val expected = workItem {
      queue = this@TrusTeeStageWorkItemPublisher.queue
      workItemParams = TrusTeeStageWorkItems.params(stage.globalComputationId, stage.stage)
    }
    val request = ensureWorkItemRequest {
      workItemId = id
      workItem = expected
    }
    val item = ensureOrRead(request)
    check(
      item.name == "workItems/$id" &&
        item.queue == expected.queue &&
        item.workItemParams == expected.workItemParams &&
        item.serializationKey.isEmpty()
    ) {
      "existing item has different routing fields"
    }

    when (item.state) {
      WorkItem.State.QUEUED,
      WorkItem.State.RUNNING -> Unit
      WorkItem.State.SUCCEEDED -> {
        val currentStage =
          try {
            readRunnableStage(stage.globalComputationId)
          } catch (e: CancellationException) {
            throw e
          } catch (e: Exception) {
            logger.warning { "Could not verify TrusTEE WorkItem $id: ${e.javaClass.simpleName}" }
            return
          }
        check(currentStage != stage.stage) {
          "item succeeded while its Duchy stage is still runnable"
        }
      }
      WorkItem.State.FAILED ->
        logger.severe {
          "TrusTEE WorkItem $id is failed; use the control-plane retry operation after recovery"
        }
      else -> error("unexpected state ${item.state}")
    }
  }

  private suspend fun ensureOrRead(request: EnsureWorkItemRequest): WorkItem {
    return try {
      client().ensureWorkItem(request)
    } catch (e: StatusException) {
      if (e.status.code !in setOf(Status.Code.ALREADY_EXISTS, Status.Code.FAILED_PRECONDITION)) {
        throw e
      }
      val existing =
        client().getWorkItem(getWorkItemRequest { name = "workItems/${request.workItemId}" })
      // A precondition failure on a nonterminal item can mean publication is still pending.
      // Revisit it on the next pass using the same Ensure request.
      if (
        e.status.code == Status.Code.FAILED_PRECONDITION &&
          existing.state != WorkItem.State.SUCCEEDED &&
          existing.state != WorkItem.State.FAILED
      ) {
        throw e
      }
      existing
    }
  }

  private fun client() = workItems.withDeadlineAfter(10, TimeUnit.SECONDS)

  private companion object {
    val logger: Logger = Logger.getLogger(TrusTeeStageWorkItemPublisher::class.java.name)
  }
}
