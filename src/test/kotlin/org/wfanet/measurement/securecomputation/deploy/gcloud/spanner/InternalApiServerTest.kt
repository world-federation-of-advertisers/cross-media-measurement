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
import java.io.IOException
import java.util.concurrent.CountDownLatch
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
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
    var polling = false

    WorkItemQueueMetrics(
        listOf(QueueMapping.Queue(11, "example")),
        { throw IOException("failed poll") },
        awaitNextPoll = {
          if (polling) {
            firstPollEnded.complete(Unit)
            awaitCancellation()
          }
          polling = true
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
