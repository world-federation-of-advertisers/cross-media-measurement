/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

import com.google.common.truth.Truth.assertThat
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.io.IOException
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.CountDownLatch
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.securecomputation.deploy.gcloud.spanner.db.QueueWorkItemSnapshot
import org.wfanet.measurement.securecomputation.service.internal.QueueMapping
import picocli.CommandLine

@RunWith(JUnit4::class)
class InternalApiServerTest {
  @Test
  fun `command line rejects zero WorkItem publication interval`() {
    val exception =
      assertFailsWith<CommandLine.ParameterException> {
        CommandLine(InternalApiServer()).parseArgs("--work-item-publication-poll-interval=0s")
      }

    assertThat(exception).hasMessageThat().contains("positive human-readable duration")
  }

  @Test
  fun `publication runner executes while server wait blocks`() = runBlocking {
    val stopServer = CountDownLatch(1)
    val serverStarted = CompletableDeferred<Unit>()
    var publicationRunnerExecuted = false

    withTimeout(5_000) {
      runInternalApiServerJobs(
        blockingServer = {
          serverStarted.complete(Unit)
          stopServer.await()
        },
        shutdownServer = { stopServer.countDown() },
        backgroundJobs =
          listOf {
            serverStarted.await()
            publicationRunnerExecuted = true
            stopServer.countDown()
          },
      )
    }

    assertThat(publicationRunnerExecuted).isTrue()
  }

  @Test
  fun `failed state poll does not stop the server or its other jobs`() = runBlocking {
    val stopServer = CountDownLatch(1)
    val firstPollEnded = CompletableDeferred<Unit>()
    val publicationContinued = CompletableDeferred<Unit>()
    val listenerContinued = CompletableDeferred<Unit>()
    WorkItemQueueMetrics(
        listOf(QueueMapping.Queue(11, "example")),
        readCounts = { throw IOException("failed count poll") },
        readAge = { throw IOException("failed age poll") },
        awaitNextPoll = {
          firstPollEnded.complete(Unit)
          awaitCancellation()
        },
      )
      .use { metrics ->
        withTimeout(5_000) {
          runInternalApiServerJobs(
            blockingServer = { stopServer.await() },
            shutdownServer = { stopServer.countDown() },
            backgroundJobs =
              listOf(
                { metrics.run() },
                {
                  firstPollEnded.await()
                  publicationContinued.complete(Unit)
                  listenerContinued.await()
                  stopServer.countDown()
                },
                {
                  firstPollEnded.await()
                  listenerContinued.complete(Unit)
                  awaitCancellation()
                },
              ),
          )
        }
      }
    assertThat(publicationContinued.isCompleted).isTrue()
    assertThat(listenerContinued.isCompleted).isTrue()
  }

  @Test
  fun `age is exported while counts are pending and after they time out`() =
    checkIndependentSnapshots(countTimesOut = true)

  @Test
  fun `counts are exported while age is pending and after it times out`() =
    checkIndependentSnapshots(countTimesOut = false)

  @OptIn(ExperimentalCoroutinesApi::class)
  private fun checkIndependentSnapshots(countTimesOut: Boolean) = runTest {
    val now = Instant.parse("2026-01-01T00:00:00.123456Z")
    val readAt = now.minusSeconds(1)
    val reader = InMemoryMetricReader.create()
    SdkMeterProvider.builder().registerMetricReader(reader).build().use { provider ->
      var countReads = 0
      var ageReads = 0
      WorkItemQueueMetrics(
          listOf(QueueMapping.Queue(11, "active"), QueueMapping.Queue(12, "idle")),
          readCounts = {
            countReads++
            if (countTimesOut) awaitCancellation()
            QueueWorkItemSnapshot(readAt, emptyList())
          },
          readAge = {
            ageReads++
            if (!countTimesOut) awaitCancellation()
            QueueWorkItemSnapshot(readAt, mapOf(11L to readAt.minusSeconds(14_400)))
          },
          clock = Clock.fixed(now, ZoneOffset.UTC),
          meter = provider.get("test"),
          awaitNextPoll = { delay(300_000) },
        )
        .use { metrics ->
          val poll = backgroundScope.launch { metrics.run() }
          val prefix = "edpa.secure_computation."
          fun values(suffix: String): List<Long> =
            reader
              .collectAllMetrics()
              .singleOrNull { it.name == prefix + suffix }
              ?.longGaugeData
              ?.points
              ?.map { it.value }
              .orEmpty()

          runCurrent()
          val age = "oldest_active_work_item_age"
          val ageValid = "work_item_age_snapshot_valid"
          val ageTime = "work_item_age_snapshot_time"
          val counts = "work_items_by_state"
          val countsValid = "work_item_snapshot_valid"
          val countsTime = "work_item_snapshot_time"
          val goodTime = readAt.epochSecond * 1_000_000 + 123_456
          val badTime = now.epochSecond * 1_000_000 + 123_456
          if (countTimesOut) {
            assertThat(values(age)).containsExactly(14_400L, 0L)
            assertThat(values(countsValid)).isEmpty()
          } else {
            assertThat(values(counts)).containsExactlyElementsIn(List(8) { 0L })
            assertThat(values(ageValid)).isEmpty()
          }
          advanceTimeBy(5_001)
          runCurrent()
          assertThat(values(ageValid))
            .containsExactly(if (countTimesOut) 1L else 0L, if (countTimesOut) 1L else 0L)
          assertThat(values(countsValid))
            .containsExactly(if (countTimesOut) 0L else 1L, if (countTimesOut) 0L else 1L)
          val expectedAgeTime = if (countTimesOut) goodTime else badTime
          val expectedCountsTime = if (countTimesOut) badTime else goodTime
          assertThat(values(ageTime)).containsExactly(expectedAgeTime, expectedAgeTime)
          assertThat(values(countsTime)).containsExactly(expectedCountsTime, expectedCountsTime)
          if (countTimesOut) {
            assertThat(values(age)).containsExactly(14_400L, 0L)
            assertThat(values(counts)).isEmpty()
          } else {
            assertThat(values(age)).isEmpty()
            assertThat(values(counts)).containsExactlyElementsIn(List(8) { 0L })
          }
          // The slower read timed out at 5,000 ms. The next poll waits from that point.
          advanceTimeBy(299_998)
          runCurrent()
          assertThat(countReads).isEqualTo(1)
          assertThat(ageReads).isEqualTo(1)
          advanceTimeBy(1)
          runCurrent()
          assertThat(countReads).isEqualTo(2)
          assertThat(ageReads).isEqualTo(2)
          poll.cancel()
        }
    }
  }

  @Test
  fun `server termination cancels background jobs`() = runBlocking {
    val backgroundStarted = CountDownLatch(1)
    val serverMayExit = CountDownLatch(1)
    val backgroundCancelled = CompletableDeferred<Unit>()

    withTimeout(5_000) {
      runInternalApiServerJobs(
        blockingServer = {
          backgroundStarted.await()
          serverMayExit.countDown()
        },
        shutdownServer = {},
        backgroundJobs =
          listOf {
            backgroundStarted.countDown()
            try {
              awaitCancellation()
            } finally {
              backgroundCancelled.complete(Unit)
            }
          },
      )
    }

    assertThat(serverMayExit.count).isEqualTo(0L)
    assertThat(backgroundCancelled.isCompleted).isTrue()
  }

  @Test
  fun `background job failure shuts down blocking server`() = runBlocking {
    val stopServer = CountDownLatch(1)
    val serverStarted = CompletableDeferred<Unit>()
    var shutdownCalled = false

    val exception =
      assertFailsWith<IllegalStateException> {
        withTimeout(5_000) {
          runInternalApiServerJobs(
            blockingServer = {
              serverStarted.complete(Unit)
              stopServer.await()
            },
            shutdownServer = {
              shutdownCalled = true
              stopServer.countDown()
            },
            backgroundJobs =
              listOf {
                serverStarted.await()
                error("publication runner failed")
              },
          )
        }
      }

    assertThat(exception).hasMessageThat().isEqualTo("publication runner failed")
    assertThat(shutdownCalled).isTrue()
  }
}
