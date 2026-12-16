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
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.internal.securecomputation.controlplane.WorkItem
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.QueueWorkItemSnapshot
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.QueueWorkItemState
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping

/** Keeps a bounded, best-effort snapshot independent of requests and work publication. */
internal class WorkItemQueueMetrics(
  private val queues: List<QueueMapping.Queue>,
  private val readCounts: suspend () -> QueueWorkItemSnapshot<List<QueueWorkItemState>>,
  private val readAge: suspend () -> QueueWorkItemSnapshot<Map<Long, Instant>>,
  private val clock: Clock = Clock.systemUTC(),
  meter: Meter = Instrumentation.meter,
  private val awaitNextPoll: suspend () -> Unit = { delay(Random.nextLong(270_000, 330_001)) },
) : AutoCloseable {
  private data class Snapshot<T>(val sampledAt: Instant, val rows: T?) {
    val epochMicros: Long
      get() = sampledAt.epochSecond * 1_000_000 + sampledAt.nano / 1_000L

    fun isValid(now: Instant): Boolean =
      rows != null && Duration.between(sampledAt, now) <= MAX_SNAPSHOT_AGE
  }

  @Volatile private var countSnapshot: Snapshot<List<QueueWorkItemState>>? = null
  @Volatile private var ageSnapshot: Snapshot<Map<Long, Instant>>? = null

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
      .setDescription(
        "Unix time of the Spanner read or start of a failed poll; select the newest observation"
      )
      .setUnit("us")
      .ofLongs()
      .buildObserver()

  private val snapshotValid =
    meter
      .gaugeBuilder("edpa.secure_computation.work_item_snapshot_valid")
      .setDescription("Whether the latest queue observation contains a current Spanner snapshot")
      .ofLongs()
      .buildObserver()

  private val ageSampledAt =
    meter
      .gaugeBuilder("edpa.secure_computation.work_item_age_snapshot_time")
      .setDescription("Unix time of the age read or start of a failed age poll")
      .setUnit("us")
      .ofLongs()
      .buildObserver()

  private val ageSnapshotValid =
    meter
      .gaugeBuilder("edpa.secure_computation.work_item_age_snapshot_valid")
      .setDescription("Whether the latest WorkItem age observation is current and successful")
      .ofLongs()
      .buildObserver()

  private val callback =
    meter.batchCallback(
      {
        val now = clock.instant()
        val currentCounts = countSnapshot
        val currentAge = ageSnapshot
        val countsValid = currentCounts?.isValid(now) == true
        val ageValid = currentAge?.isValid(now) == true
        val rowsByQueue = if (countsValid) currentCounts?.rows?.groupBy { it.queueId } else null

        for (queue in queues) {
          val queueLabels = Attributes.of(QUEUE, queue.queueResourceId)
          if (currentCounts != null) {
            sampledAt.record(currentCounts.epochMicros, queueLabels)
            snapshotValid.record(if (countsValid) 1L else 0L, queueLabels)
            if (rowsByQueue != null) {
              val rows = rowsByQueue[queue.queueId].orEmpty()
              for (state in STATES) {
                counts.record(
                  rows.firstOrNull { it.state == state }?.count ?: 0L,
                  queueLabels.toBuilder().put(STATE, state.name.lowercase()).build(),
                )
              }
            }
          }
          if (currentAge != null) {
            ageSampledAt.record(currentAge.epochMicros, queueLabels)
            ageSnapshotValid.record(if (ageValid) 1L else 0L, queueLabels)
            if (ageValid) {
              val created = currentAge.rows?.get(queue.queueId)
              val age =
                created?.let { Duration.between(it, currentAge.sampledAt).seconds.coerceAtLeast(0) }
                  ?: 0L
              oldestAge.record(age, queueLabels)
            }
          }
        }
      },
      counts,
      sampledAt,
      snapshotValid,
      oldestAge,
      ageSampledAt,
      ageSnapshotValid,
    )

  suspend fun run() {
    while (true) {
      awaitNextPoll()
      coroutineScope {
        launch { ageSnapshot = poll("age", readAge) }
        launch { countSnapshot = poll("count", readCounts) }
      }
    }
  }

  private suspend fun <T> poll(
    kind: String,
    read: suspend () -> QueueWorkItemSnapshot<T>,
  ): Snapshot<T> {
    val startedAt = clock.instant()
    try {
      val result = withTimeout(5_000) { read() }
      return Snapshot(result.readTime, result.rows)
    } catch (e: TimeoutCancellationException) {
      currentCoroutineContext().ensureActive()
      logger.log(Level.WARNING, "Timed out reading WorkItem $kind snapshot", e)
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      logger.log(Level.WARNING, "Could not read WorkItem $kind snapshot", e)
    }
    return Snapshot(startedAt, null)
  }

  override fun close() = callback.close()

  companion object {
    private val logger = Logger.getLogger(WorkItemQueueMetrics::class.java.name)
    private val QUEUE = AttributeKey.stringKey("edpa.secure_computation.queue")
    private val STATE = AttributeKey.stringKey("edpa.secure_computation.work_item_state")
    private val MAX_SNAPSHOT_AGE = Duration.ofMinutes(10)
    private val STATES =
      listOf(
        WorkItem.State.QUEUED,
        WorkItem.State.RUNNING,
        WorkItem.State.FAILED,
        WorkItem.State.SUCCEEDED,
      )
  }
}
