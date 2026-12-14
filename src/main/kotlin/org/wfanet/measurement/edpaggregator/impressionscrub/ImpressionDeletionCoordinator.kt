// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.protobuf.Any
import io.grpc.Status
import io.grpc.StatusException
import java.security.MessageDigest
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.ensureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication.WorkItemExecutionContext

/** Dispatches a bounded number of independent batches for one durable EDPA deletion. */
class ImpressionDeletionCoordinator(
  private val requests: Requests,
  private val tasks: Tasks,
  private val batches: Batches,
) {
  interface Requests {
    suspend fun get(name: String): ImpressionDeletion

    suspend fun advance(
      current: ImpressionDeletion,
      state: State,
      workItemAttemptNumber: Int? = null,
    ): ImpressionDeletion
  }

  fun interface Tasks {
    /** Creates the same WorkItem on replay, including if the first acknowledgement was lost. */
    suspend fun ensure(task: ImpressionDeletionTask)
  }

  interface Batches {
    /** Validates and seals a plan. A retry must return the already sealed plan. */
    suspend fun plan(deletion: ImpressionDeletion, attemptNumber: Int): Plan

    suspend fun getPlan(deletion: ImpressionDeletion): Plan

    /**
     * Stages one batch and durably records its result, including no-match results. A retry must
     * reuse the recorded result. Returns whether all batches in the sealed plan have completed.
     */
    suspend fun stage(
      deletion: ImpressionDeletion,
      plan: Plan,
      index: Int,
      attemptNumber: Int,
    ): Boolean

    suspend fun allStaged(deletion: ImpressionDeletion, plan: Plan): Boolean

    /** Validates one batch of Parquet footers and reports whether every batch has passed. */
    suspend fun validateSchema(deletion: ImpressionDeletion, plan: Plan, index: Int): Boolean

    /** Verifies cleanup and records completion while holding the drained rank fence. */
    suspend fun cleanRanks(
      deletion: ImpressionDeletion,
      plan: Plan,
      attemptNumber: Int,
      progress: RankCleanupProgress,
    )

    /**
     * Reconciles and publishes the verified plan, then verifies cleanup. Record progress under the
     * publication fence.
     */
    suspend fun apply(
      deletion: ImpressionDeletion,
      plan: Plan,
      attemptNumber: Int,
      progress: PublicationProgress,
    )
  }

  fun interface PublicationProgress {
    /** Call with the drained fence held and before changing any registered files. */
    suspend fun beginApplying()
  }

  interface RankCleanupProgress : PublicationProgress {
    /** Call after verifying rank cleanup and with the drained fence still held. */
    suspend fun markRanksCleaned()
  }

  /**
   * The result of a sealed inventory. The concurrency limit is captured in the plan so changing a
   * deployment setting does not skip batches or schedule a second copy after an interrupted run.
   */
  data class Plan(val batchCount: Int, val maxConcurrentBatches: Int) {
    init {
      require(batchCount >= 0)
      require(maxConcurrentBatches > 0)
    }
  }

  /** A permanent validation error that prevents publication. */
  class InvalidInput(message: String) : Exception(message)

  suspend fun run(task: ImpressionDeletionTask, attemptNumber: Int) {
    require(task.assignmentCase != ImpressionDeletionTask.AssignmentCase.ASSIGNMENT_NOT_SET)
    val deletion = requests.get(task.deletion)
    check(deletion.name == task.deletion)
    if (deletion.state == State.REJECTED || deletion.state == State.SUCCEEDED) return
    check(deletion.state in setOf(State.PREPARING, State.APPLYING, State.RANKS_CLEANED))
    when (task.assignmentCase) {
      ImpressionDeletionTask.AssignmentCase.PLAN -> plan(deletion, attemptNumber)
      ImpressionDeletionTask.AssignmentCase.BATCH ->
        stage(deletion, task.batch.requireIndex(), attemptNumber)
      ImpressionDeletionTask.AssignmentCase.APPLY -> apply(deletion, attemptNumber)
      ImpressionDeletionTask.AssignmentCase.CLEAN_RANKS -> cleanRanks(deletion, attemptNumber)
      ImpressionDeletionTask.AssignmentCase.VALIDATE_SCHEMA ->
        validateSchema(deletion, task.validateSchema.requireIndex())
      else -> error("An impression deletion task is required")
    }
  }

  private suspend fun plan(deletion: ImpressionDeletion, attemptNumber: Int) {
    if (deletion.state != State.PREPARING) return
    val plan =
      try {
        batches.plan(deletion, attemptNumber)
      } catch (e: InvalidInput) {
        requests.advance(deletion, State.REJECTED)
        throw e
      }

    dispatchBatches(deletion, plan, validateSchema = deletion.purgeRankMaps)
  }

  private suspend fun dispatchBatches(
    deletion: ImpressionDeletion,
    plan: Plan,
    validateSchema: Boolean = false,
  ) {
    if (plan.batchCount == 0) {
      tasks.ensure(
        if (validateSchema) ImpressionDeletionTasks.cleanRanks(deletion.name)
        else ImpressionDeletionTasks.apply(deletion.name)
      )
      return
    }
    // Each batch dispatches the next one in its lane after saving its receipt.
    repeat(minOf(plan.batchCount, plan.maxConcurrentBatches)) { index ->
      tasks.ensure(
        if (validateSchema) ImpressionDeletionTasks.validateSchema(deletion.name, index)
        else ImpressionDeletionTasks.batch(deletion.name, index)
      )
    }
  }

  private suspend fun validateSchema(deletion: ImpressionDeletion, index: Int) {
    check(deletion.purgeRankMaps)
    if (deletion.state != State.PREPARING) return
    val plan = batches.getPlan(deletion)
    require(index in 0 until plan.batchCount)
    val ready =
      try {
        batches.validateSchema(deletion, plan, index)
      } catch (e: InvalidInput) {
        requests.advance(deletion, State.REJECTED)
        throw e
      }
    val next = index.toLong() + plan.maxConcurrentBatches
    if (next < plan.batchCount) {
      tasks.ensure(ImpressionDeletionTasks.validateSchema(deletion.name, next.toInt()))
    }
    if (ready) tasks.ensure(ImpressionDeletionTasks.cleanRanks(deletion.name))
  }

  private suspend fun cleanRanks(deletion: ImpressionDeletion, attemptNumber: Int) {
    check(deletion.purgeRankMaps)
    val plan = batches.getPlan(deletion)
    var current = deletion
    if (current.state != State.RANKS_CLEANED) {
      try {
        batches.cleanRanks(
          deletion,
          plan,
          attemptNumber,
          object : RankCleanupProgress {
            override suspend fun beginApplying() {
              if (current.state == State.PREPARING) {
                current = requests.advance(current, State.APPLYING, attemptNumber)
              }
            }

            override suspend fun markRanksCleaned() {
              check(current.state == State.APPLYING)
              current = requests.advance(current, State.RANKS_CLEANED, attemptNumber)
            }
          },
        )
      } catch (e: InvalidInput) {
        if (current.state == State.PREPARING) requests.advance(current, State.REJECTED)
        throw e
      }
      check(current.state == State.RANKS_CLEANED)
    }
    // Retry dispatch idempotently if recording RANKS_CLEANED succeeded before dispatch finished.
    dispatchBatches(current, plan)
  }

  private suspend fun stage(deletion: ImpressionDeletion, index: Int, attemptNumber: Int) {
    if (deletion.purgeRankMaps) {
      check(deletion.state == State.RANKS_CLEANED) { "Rank cleanup has not completed" }
    } else if (deletion.state != State.PREPARING) {
      return
    }
    val plan = batches.getPlan(deletion)
    require(index in 0 until plan.batchCount)
    val ready = batches.stage(deletion, plan, index, attemptNumber)

    val next = index.toLong() + plan.maxConcurrentBatches
    if (next < plan.batchCount) {
      tasks.ensure(ImpressionDeletionTasks.batch(deletion.name, next.toInt()))
    }
    if (ready) tasks.ensure(ImpressionDeletionTasks.apply(deletion.name))
  }

  private suspend fun apply(deletion: ImpressionDeletion, attemptNumber: Int) {
    val plan = batches.getPlan(deletion)
    check(!deletion.purgeRankMaps || deletion.state == State.RANKS_CLEANED) {
      "Rank cleanup has not completed"
    }
    check(batches.allStaged(deletion, plan)) { "Deletion batches are still pending" }
    var current = deletion
    var confirmedUnderFence = false
    batches.apply(deletion, plan, attemptNumber) {
      if (current.state == State.PREPARING) {
        current = requests.advance(current, State.APPLYING, attemptNumber)
      }
      confirmedUnderFence = true
    }
    val expected = if (deletion.purgeRankMaps) State.RANKS_CLEANED else State.APPLYING
    check(confirmedUnderFence && current.state == expected) {
      "Deletion did not finish publication under the fence"
    }
    requests.advance(current, State.SUCCEEDED, attemptNumber)
  }
}

private fun ImpressionDeletionTask.Batch.requireIndex(): Int {
  require(hasIndex() && index >= 0) { "A non-negative batch index is required" }
  return index
}

object ImpressionDeletionTasks {
  const val QUEUE = "impression-deletion-queue"

  fun plan(deletion: String): ImpressionDeletionTask =
    ImpressionDeletionTask.newBuilder()
      .setDeletion(deletion)
      .setPlan(ImpressionDeletionTask.Plan.getDefaultInstance())
      .build()

  fun batch(deletion: String, index: Int): ImpressionDeletionTask =
    ImpressionDeletionTask.newBuilder()
      .setDeletion(deletion)
      .setBatch(ImpressionDeletionTask.Batch.newBuilder().setIndex(index))
      .build()

  fun validateSchema(deletion: String, index: Int): ImpressionDeletionTask =
    ImpressionDeletionTask.newBuilder()
      .setDeletion(deletion)
      .setValidateSchema(ImpressionDeletionTask.Batch.newBuilder().setIndex(index))
      .build()

  fun cleanRanks(deletion: String): ImpressionDeletionTask =
    ImpressionDeletionTask.newBuilder()
      .setDeletion(deletion)
      .setCleanRanks(ImpressionDeletionTask.CleanRanks.getDefaultInstance())
      .build()

  fun apply(deletion: String): ImpressionDeletionTask =
    ImpressionDeletionTask.newBuilder()
      .setDeletion(deletion)
      .setApply(ImpressionDeletionTask.Apply.getDefaultInstance())
      .build()

  fun id(task: ImpressionDeletionTask): String {
    require(DELETION_NAME.matches(task.deletion)) { "An impression deletion resource is required" }
    val hash = MessageDigest.getInstance("SHA-256").digest(task.deletion.encodeToByteArray())
    val key = hash.toHexString(startIndex = 0, endIndex = 16)
    val suffix =
      when (task.assignmentCase) {
        ImpressionDeletionTask.AssignmentCase.PLAN -> "plan"
        ImpressionDeletionTask.AssignmentCase.BATCH -> "batch-" + task.batch.requireIndex()
        ImpressionDeletionTask.AssignmentCase.APPLY -> "apply"
        ImpressionDeletionTask.AssignmentCase.CLEAN_RANKS -> "clean-ranks"
        ImpressionDeletionTask.AssignmentCase.VALIDATE_SCHEMA ->
          "schema-" + task.validateSchema.requireIndex()
        else -> error("An impression deletion task is required")
      }
    return "del-$key-$suffix"
  }

  fun toWorkItem(task: ImpressionDeletionTask): WorkItem = workItem {
    queue = QUEUE
    serializationKey = id(task)
    workItemParams = Any.pack(workItemParams { appParams = Any.pack(task) })
  }

  fun parse(message: Any, workItemName: String, queue: String): ImpressionDeletionTask {
    val params = message.unpack(WorkItem.WorkItemParams::class.java)
    val task = params.appParams.unpack(ImpressionDeletionTask::class.java)
    check(workItemName == "workItems/" + id(task) && queue == QUEUE) {
      "WorkItem does not match its deletion task"
    }
    return task
  }

  private val DELETION_NAME =
    Regex("dataProviders/[A-Za-z0-9_-]{1,63}/impressionDeletions/[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?")
}

class GrpcImpressionDeletionRequests(private val client: ImpressionDeletionServiceCoroutineStub) :
  ImpressionDeletionCoordinator.Requests {
  override suspend fun get(name: String): ImpressionDeletion =
    client
      .withDeadlineAfter(30, TimeUnit.SECONDS)
      .getImpressionDeletion(GetImpressionDeletionRequest.newBuilder().setName(name).build())

  override suspend fun advance(
    current: ImpressionDeletion,
    state: State,
    workItemAttemptNumber: Int?,
  ): ImpressionDeletion =
    client
      .withDeadlineAfter(30, TimeUnit.SECONDS)
      .advanceImpressionDeletion(
        AdvanceImpressionDeletionRequest.newBuilder()
          .setName(current.name)
          .setEtag(current.etag)
          .setTargetState(state)
          .apply { workItemAttemptNumber?.let { setWorkItemAttemptNumber(it) } }
          .build()
      )
}

class GrpcImpressionDeletionTaskQueue(private val client: WorkItemsCoroutineStub) :
  ImpressionDeletionCoordinator.Tasks {
  override suspend fun ensure(task: ImpressionDeletionTask) {
    val id = ImpressionDeletionTasks.id(task)
    val expected = ImpressionDeletionTasks.toWorkItem(task)
    val work =
      try {
        client
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .ensureWorkItem(
            ensureWorkItemRequest {
              workItemId = id
              workItem = expected
            }
          )
      } catch (e: StatusException) {
        if (e.status.code != Status.Code.FAILED_PRECONDITION) throw e
        client
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .getWorkItem(getWorkItemRequest { name = "workItems/$id" })
      }
    check(
      work.name == "workItems/$id" &&
        work.queue == expected.queue &&
        work.serializationKey == expected.serializationKey &&
        work.workItemParams == expected.workItemParams
    ) {
      "An existing WorkItem has a different deletion task"
    }
    if (work.state == WorkItem.State.FAILED) {
      check(task.assignmentCase == ImpressionDeletionTask.AssignmentCase.BATCH) {
        "The deletion WorkItem must be retried: " + work.name
      }
      // The child was dispatched. Other lanes can proceed, but apply still requires its receipt.
      logger.warning("The deletion batch WorkItem must be retried: " + work.name)
    }
  }

  private companion object {
    val logger: Logger = Logger.getLogger(GrpcImpressionDeletionTaskQueue::class.java.name)
  }
}

/** Applies the standard renewable WorkItem attempt lifecycle to deletion tasks. */
class ImpressionDeletionBatchApp(
  subscriptionId: String,
  queueSubscriber: QueueSubscriber,
  workItems: WorkItemsCoroutineStub,
  workItemAttempts: WorkItemAttemptsCoroutineStub,
  private val coordinator: ImpressionDeletionCoordinator,
) :
  BaseTeeApplication(
    subscriptionId = subscriptionId,
    queueSubscriber = queueSubscriber,
    parser = WorkItem.parser(),
    workItemsStub = workItems,
    workItemAttemptsStub = workItemAttempts,
  ) {
  override suspend fun runWork(message: Any): Unit =
    error("An impression deletion task requires a WorkItem")

  public override suspend fun runWorkForAttempt(message: Any, context: WorkItemExecutionContext) {
    coordinator.run(
      ImpressionDeletionTasks.parse(message, context.workItemName, context.queue),
      context.attemptNumber,
    )
  }
}
