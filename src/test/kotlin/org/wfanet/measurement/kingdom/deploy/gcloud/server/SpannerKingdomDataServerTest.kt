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

package org.wfanet.measurement.kingdom.deploy.gcloud.server

import com.google.common.truth.Truth.assertThat
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.spanner.serveWithSpanner

@RunWith(JUnit4::class)
class SpannerKingdomDataServerTest {
  @Test
  fun `shutdown keeps Spanner open until the server finishes draining`() {
    val serverRunning = CountDownLatch(1)
    val finishDrain = CountDownLatch(1)
    val spannerClosing = CountDownLatch(1)
    val finishClose = CountDownLatch(1)
    val waitStartedBeforeClose = CompletableFuture<Boolean>()
    val spannerClosed =
      object : CountDownLatch(1) {
        override fun await(timeout: Long, unit: TimeUnit): Boolean {
          waitStartedBeforeClose.complete(true)
          return super.await(timeout, unit)
        }
      }
    val shutdownHook = CompletableFuture<Thread>()
    val servingExecutor = Executors.newSingleThreadExecutor()
    val serving =
      servingExecutor.submit {
        runBlocking {
          serveWithSpanner(
            shutdownGracePeriod = Duration.ofMinutes(1),
            openSpanner = {
              AutoCloseable {
                waitStartedBeforeClose.complete(false)
                spannerClosing.countDown()
                check(finishClose.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
              }
            },
            addShutdownHook = { shutdownHook.complete(it.apply { isDaemon = true }) },
            removeShutdownHook = { true },
            spannerClosed = spannerClosed,
          ) {
            serverRunning.countDown()
            check(finishDrain.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
          }
        }
      }

    try {
      assertThat(serverRunning.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue()
      val hook = shutdownHook.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      hook.start()
      assertThat(waitStartedBeforeClose.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue()
      assertThat(spannerClosing.count).isEqualTo(1L)

      finishDrain.countDown()
      assertThat(spannerClosing.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue()
      assertThat(spannerClosed.count).isEqualTo(1L)
      finishClose.countDown()
      serving.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      hook.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS))
      assertThat(hook.isAlive).isFalse()
    } finally {
      finishDrain.countDown()
      finishClose.countDown()
      servingExecutor.shutdownNow()
    }
  }

  companion object {
    private const val TEST_TIMEOUT_SECONDS = 10L
  }
}
