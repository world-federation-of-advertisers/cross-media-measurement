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

import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.Meter
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.random.Random
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeout
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.QueueWorkItemState
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping

/** Keeps a bounded, best-effort snapshot independent of requests and work publication. */
internal class WorkItemQueueMetrics(
  private val queues: List<QueueMapping.Queue>,
  private val read: suspend () -> List<QueueWorkItemState>,
  private val clock: Clock = Clock.systemUTC(),
  meter: Meter = Instrumentation.meter,
  private val awaitNextPoll: suspend () -> Unit = { delay(Random.nextLong(45_000, 75_001)) },
) : AutoCloseable {
  private data class Snapshot(val sampledAt: Instant, val rows: List<QueueWorkItemState>)

  @Volatile private var snapshot: Snapshot? = null

  private val counts =
    meter
      .gaugeBuilder("edpa.secure_computation.work_items_by_state")
      .setDescription("WorkItems by queue and state in a Spanner read snapshot")
      .setUnit("{item}")
      .ofLongs()
      .buildObserver()
  private val oldestAge =
    meter
      .gaugeBuilder("edpa.secure_computation.oldest_active_work_item_age")
      .setDescription(
        "Age of the oldest queued or running WorkItem in a read snapshot (zero when empty)"
      )
      .setUnit("s")
      .ofLongs()
      .buildObserver()
  private val sampledAt =
    meter
      .gaugeBuilder("edpa.secure_computation.work_item_snapshot_time")
      .setDescription("Unix time of the work item snapshot; select the newest reporting replica")
      .setUnit("ms")
      .ofLongs()
      .buildObserver()

  private val callback =
    meter.batchCallback(
      {
        val current = snapshot
        if (
          current != null &&
            Duration.between(current.sampledAt, clock.instant()) <= MAX_SNAPSHOT_AGE
        ) {
          val byQueue = current.rows.groupBy { it.queueId }
          for (queue in queues) {
            val rows = byQueue[queue.queueId].orEmpty()
            val queueLabels = Attributes.of(QUEUE, queue.queueResourceId)
            sampledAt.record(current.sampledAt.toEpochMilli(), queueLabels)
            for (state in STATES) {
              counts.record(
                rows.firstOrNull { it.state == state }?.count ?: 0L,
                queueLabels.toBuilder().put(STATE, state.name.lowercase()).build(),
              )
            }
            val oldestCreateTime =
              rows.filter { it.state != WorkItem.State.FAILED }.minOfOrNull { it.oldestCreateTime }
            // An explicit empty reading supersedes the previous point from this replica.
            oldestAge.record(
              oldestCreateTime?.let {
                Duration.between(it, current.sampledAt).seconds.coerceAtLeast(0)
              } ?: 0L,
              queueLabels,
            )
          }
        } else {
          // Publish invalidation so a backend lookback cannot treat the last read as current.
          for (queue in queues) {
            sampledAt.record(0L, Attributes.of(QUEUE, queue.queueResourceId))
          }
        }
      },
      counts,
      oldestAge,
      sampledAt,
    )

  suspend fun run() {
    while (true) {
      awaitNextPoll()
      val startedAt = clock.instant()
      try {
        snapshot = Snapshot(startedAt, withTimeout(5_000) { read() })
      } catch (e: TimeoutCancellationException) {
        currentCoroutineContext().ensureActive()
        pollFailed(e)
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        pollFailed(e)
      }
    }
  }

  private fun pollFailed(e: Exception) {
    snapshot = null
    logger.log(Level.WARNING, "Could not read WorkItem metrics snapshot", e)
  }

  override fun close() = callback.close()

  companion object {
    private val logger = Logger.getLogger(WorkItemQueueMetrics::class.java.name)
    private val QUEUE = AttributeKey.stringKey("edpa.secure_computation.queue")
    private val STATE = AttributeKey.stringKey("edpa.secure_computation.work_item_state")
    private val MAX_SNAPSHOT_AGE = Duration.ofMinutes(2)
    private val STATES =
      listOf(WorkItem.State.QUEUED, WorkItem.State.RUNNING, WorkItem.State.FAILED)
  }
}
