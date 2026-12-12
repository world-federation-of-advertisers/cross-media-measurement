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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Any
import io.grpc.Status
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionCoordinator.Plan
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionTask
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.EnsureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.GetWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineImplBase
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub

class ImpressionDeletionCoordinatorTest {
  @Test
  fun `rejects a deletion task delivered under a different WorkItem name or queue`() {
    val task = Fixture().planTask
    val work = ImpressionDeletionTasks.toWorkItem(task)
    val workItemName = "workItems/" + ImpressionDeletionTasks.id(task)

    assertThat(ImpressionDeletionTasks.parse(work.workItemParams, workItemName, work.queue))
      .isEqualTo(task)
    assertFailsWith<IllegalStateException> {
      ImpressionDeletionTasks.parse(work.workItemParams, "workItems/other-job", work.queue)
    }
    assertFailsWith<IllegalStateException> {
      ImpressionDeletionTasks.parse(work.workItemParams, workItemName, "other-queue")
    }
  }

  @Test
  fun `batch zero survives WorkItem serialization and an omitted index is rejected`() {
    val task = Fixture().batchTask(0)
    val work = ImpressionDeletionTasks.toWorkItem(task)
    val name = "workItems/" + ImpressionDeletionTasks.id(task)
    assertThat(ImpressionDeletionTasks.parse(work.workItemParams, name, work.queue).batch.index)
      .isEqualTo(0)

    val missingIndex = task.toBuilder().setBatch(ImpressionDeletionTask.Batch.getDefaultInstance())
    val invalidParams =
      work.workItemParams
        .unpack(WorkItem.WorkItemParams::class.java)
        .toBuilder()
        .setAppParams(Any.pack(missingIndex.build()))
        .build()
    assertFailsWith<IllegalArgumentException> {
      ImpressionDeletionTasks.parse(Any.pack(invalidParams), name, work.queue)
    }
  }

  @Test
  fun `completed batches dispatch their successors and finish only after cleanup`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.run(fixture.planTask)
      assertThat(fixture.tasks).containsExactly(fixture.batchTask(0), fixture.batchTask(1))
      assertThat(fixture.deletion.state).isEqualTo(State.PREPARING)

      fixture.run(fixture.batchTask(1))
      fixture.run(fixture.batchTask(3))
      fixture.run(fixture.batchTask(0))
      fixture.run(fixture.batchTask(2))
      assertThat(fixture.tasks).doesNotContain(fixture.applyTask)
      assertThat(fixture.tasks).contains(fixture.batchTask(4))

      fixture.run(fixture.batchTask(4))
      assertThat(fixture.tasks).contains(fixture.applyTask)
      assertThat(fixture.deletion.state).isEqualTo(State.PREPARING)

      fixture.failCleanup = true
      assertFailsWith<IllegalStateException> { fixture.run(fixture.applyTask) }
      assertThat(fixture.deletion.state).isEqualTo(State.APPLYING)
      assertThat(fixture.startedBy).isEqualTo(1)

      fixture.failCleanup = false
      fixture.run(fixture.applyTask, attempt = 2)
      assertThat(fixture.deletion.state).isEqualTo(State.SUCCEEDED)
      assertThat(fixture.completedBy).isEqualTo(2)
      assertThat(fixture.finished).containsExactly(0, 1, 2, 3, 4)
    }

  @Test
  fun `retry dispatches a successor after a lost ensure response without staging again`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.run(fixture.planTask)
      fixture.loseAckFor = fixture.batchTask(2)

      assertFailsWith<IllegalStateException> { fixture.run(fixture.batchTask(0)) }
      assertThat(fixture.tasks).contains(fixture.batchTask(2))
      fixture.run(fixture.batchTask(0), attempt = 2)

      assertThat(fixture.stageWrites).containsExactly(0)
      assertThat(fixture.tasks)
        .containsExactly(fixture.batchTask(0), fixture.batchTask(1), fixture.batchTask(2))
    }

  @Test
  fun `a failed child on planner retry does not stop other lanes or bypass their receipts`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      val failedTask = fixture.batchTask(0)
      val failedId = ImpressionDeletionTasks.id(failedTask)
      val failedName = "workItems/$failedId"
      val dispatched = mutableSetOf<String>()
      val backend =
        object : WorkItemsCoroutineImplBase() {
          override suspend fun ensureWorkItem(request: EnsureWorkItemRequest): WorkItem {
            if (request.workItemId == failedId) throw Status.FAILED_PRECONDITION.asException()
            dispatched += request.workItemId
            return request.workItem
              .toBuilder()
              .setName("workItems/${request.workItemId}")
              .setState(WorkItem.State.QUEUED)
              .build()
          }

          override suspend fun getWorkItem(request: GetWorkItemRequest): WorkItem {
            assertThat(request.name).isEqualTo(failedName)
            return ImpressionDeletionTasks.toWorkItem(failedTask)
              .toBuilder()
              .setName(failedName)
              .setState(WorkItem.State.FAILED)
              .build()
          }
        }
      val name = InProcessServerBuilder.generateName()
      val server = InProcessServerBuilder.forName(name).addService(backend).build().start()
      val channel = InProcessChannelBuilder.forName(name).build()
      try {
        val queue = GrpcImpressionDeletionTaskQueue(WorkItemsCoroutineStub(channel))
        val coordinator = ImpressionDeletionCoordinator(fixture, queue, fixture)
        coordinator.run(fixture.planTask, attemptNumber = 2)
        assertThat(dispatched).containsExactly(ImpressionDeletionTasks.id(fixture.batchTask(1)))
        coordinator.run(fixture.batchTask(1), attemptNumber = 1)
        coordinator.run(fixture.batchTask(3), attemptNumber = 1)
        assertThat(dispatched).doesNotContain(ImpressionDeletionTasks.id(fixture.applyTask))
        assertThat(fixture.deletion.state).isEqualTo(State.PREPARING)
      } finally {
        channel.shutdownNow()
        server.shutdownNow()
      }
    }

  @Test
  fun `a permanent validation rejection releases the request before any batches are scheduled`() =
    runBlocking<Unit> {
      val fixture = Fixture()
      fixture.invalidInput = true

      assertFailsWith<ImpressionDeletionCoordinator.InvalidInput> { fixture.run(fixture.planTask) }
      assertThat(fixture.deletion.state).isEqualTo(State.REJECTED)
      assertThat(fixture.tasks).isEmpty()
    }

  private class Fixture :
    ImpressionDeletionCoordinator.Requests,
    ImpressionDeletionCoordinator.Tasks,
    ImpressionDeletionCoordinator.Batches {
    var deletion =
      ImpressionDeletion.newBuilder().setName(NAME).setState(State.PREPARING).setEtag("1").build()
      private set

    val planTask: ImpressionDeletionTask = ImpressionDeletionTasks.plan(NAME)
    val applyTask: ImpressionDeletionTask = ImpressionDeletionTasks.apply(NAME)

    fun batchTask(index: Int) = ImpressionDeletionTasks.batch(NAME, index)

    val tasks = mutableSetOf<ImpressionDeletionTask>()
    val finished = mutableSetOf<Int>()
    val stageWrites = mutableListOf<Int>()
    var startedBy: Int? = null
      private set

    var completedBy: Int? = null
      private set

    var loseAckFor: ImpressionDeletionTask? = null
    var failCleanup = false
    var invalidInput = false
    private var sealedPlan: Plan? = null
    private val coordinator = ImpressionDeletionCoordinator(this, this, this)

    suspend fun run(task: ImpressionDeletionTask, attempt: Int = 1) = coordinator.run(task, attempt)

    override suspend fun get(name: String): ImpressionDeletion {
      check(name == deletion.name)
      return deletion
    }

    override suspend fun advance(
      current: ImpressionDeletion,
      state: State,
      workItemAttemptNumber: Int?,
    ): ImpressionDeletion {
      check((workItemAttemptNumber != null) == (state != State.REJECTED))
      check(current.etag == deletion.etag)
      if (state == State.APPLYING) startedBy = workItemAttemptNumber
      if (state == State.SUCCEEDED) completedBy = workItemAttemptNumber
      deletion =
        deletion.toBuilder().setState(state).setEtag((deletion.etag.toInt() + 1).toString()).build()
      return deletion
    }

    override suspend fun ensure(task: ImpressionDeletionTask) {
      tasks.add(task)
      if (loseAckFor == task) {
        loseAckFor = null
        error("WorkItem created but acknowledgement lost")
      }
    }

    override suspend fun plan(deletion: ImpressionDeletion, attemptNumber: Int): Plan {
      if (invalidInput) throw ImpressionDeletionCoordinator.InvalidInput("Invalid ID file")
      return sealedPlan ?: Plan(batchCount = 5, maxConcurrentBatches = 2).also { sealedPlan = it }
    }

    override suspend fun getPlan(deletion: ImpressionDeletion): Plan = checkNotNull(sealedPlan)

    override suspend fun stage(
      deletion: ImpressionDeletion,
      plan: Plan,
      index: Int,
      attemptNumber: Int,
    ): Boolean {
      if (finished.add(index)) stageWrites += index
      return allStaged(deletion, plan)
    }

    override suspend fun allStaged(deletion: ImpressionDeletion, plan: Plan): Boolean =
      finished.size == plan.batchCount

    override suspend fun scanForRanks(
      deletion: ImpressionDeletion,
      plan: Plan,
      index: Int,
    ): Boolean = error("Fixture submits a raw-only deletion")

    override suspend fun allRankScansComplete(deletion: ImpressionDeletion, plan: Plan): Boolean =
      error("Fixture submits a raw-only deletion")

    override suspend fun cleanRanks(
      deletion: ImpressionDeletion,
      plan: Plan,
      attemptNumber: Int,
      progress: ImpressionDeletionCoordinator.PublicationProgress,
    ) {
      error("Fixture submits a raw-only deletion")
    }

    override suspend fun apply(
      deletion: ImpressionDeletion,
      plan: Plan,
      attemptNumber: Int,
      progress: ImpressionDeletionCoordinator.PublicationProgress,
    ) {
      progress.beginApplying()
      assertThat(this.deletion.state).isEqualTo(State.APPLYING)
      check(!failCleanup) { "Archived files remain recoverable" }
    }

    private companion object {
      private const val NAME = "dataProviders/test/impressionDeletions/delete-one"
    }
  }
}
