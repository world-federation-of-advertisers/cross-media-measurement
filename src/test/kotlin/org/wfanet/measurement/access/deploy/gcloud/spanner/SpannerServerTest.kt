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

package org.wfanet.measurement.access.deploy.gcloud.spanner

import com.google.common.truth.Truth.assertThat
import io.grpc.ManagedChannelBuilder
import io.netty.handler.ssl.ClientAuth
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.LockSupport
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.grpc.CommonServer
import org.wfanet.measurement.common.spanner.serveWithSpanner
import org.wfanet.measurement.internal.access.CheckPermissionsRequest
import org.wfanet.measurement.internal.access.CheckPermissionsResponse
import org.wfanet.measurement.internal.access.PermissionsGrpcKt.PermissionsCoroutineImplBase
import org.wfanet.measurement.internal.access.PermissionsGrpcKt.PermissionsCoroutineStub
import org.wfanet.measurement.internal.access.checkPermissionsRequest
import org.wfanet.measurement.internal.access.checkPermissionsResponse

@RunWith(JUnit4::class)
class SpannerServerTest {
  @Test
  fun `shutdown drains an in-flight permission check before closing Spanner`() = runBlocking {
    val rpcStarted = CompletableDeferred<Unit>()
    val finishRpc = CompletableDeferred<Unit>()
    val closeCount = AtomicInteger()
    val spannerClosing = CountDownLatch(1)
    val finishClose = CountDownLatch(1)
    val service =
      object : PermissionsCoroutineImplBase() {
        override suspend fun checkPermissions(
          request: CheckPermissionsRequest
        ): CheckPermissionsResponse {
          rpcStarted.complete(Unit)
          finishRpc.await()
          check(closeCount.get() == 0) { "Spanner closed during permission check" }
          return checkPermissionsResponse {
            permissionResourceIds += request.permissionResourceIdsList
          }
        }
      }
    val server =
      CommonServer.fromParameters(
        verboseGrpcLogging = false,
        certs = null,
        clientAuth = ClientAuth.OPTIONAL,
        nameForLogging = "test-access-internal-api",
        services = listOf(service.bindService()),
      )
    val serverPort = CompletableFuture<Int>()
    val shutdownHook = CompletableFuture<Thread>()
    val servingExecutor = Executors.newSingleThreadExecutor()
    val serving =
      servingExecutor.submit {
        runBlocking {
          serveWithSpanner(
            shutdownGracePeriod =
              Duration.ofSeconds(CommonServer.DEFAULT_SHUTDOWN_GRACE_PERIOD_SECONDS.toLong()),
            openSpanner = {
              AutoCloseable {
                closeCount.incrementAndGet()
                spannerClosing.countDown()
                check(finishClose.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
              }
            },
            addShutdownHook = { shutdownHook.complete(it.apply { isDaemon = true }) },
            removeShutdownHook = { true },
          ) {
            server.start()
            serverPort.complete(server.port)
            server.blockUntilShutdown()
          }
        }
      }

    try {
      val port = serverPort.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      val hook = shutdownHook.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      val channel = ManagedChannelBuilder.forAddress("localhost", port).usePlaintext().build()
      try {
        withTimeout(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS)) {
          val stub = PermissionsCoroutineStub(channel)
          val request = checkPermissionsRequest {
            principalResourceId = "test-principal"
            protectedResourceName = "testResources/test-resource"
            permissionResourceIds += "testResources.get"
          }
          val response = async { stub.checkPermissions(request) }
          rpcStarted.await()

          server.shutdown()
          hook.start()
          awaitWaitingHook(hook)
          assertThat(closeCount.get()).isEqualTo(0)

          finishRpc.complete(Unit)
          assertThat(response.await().permissionResourceIdsList)
            .containsExactly("testResources.get")
        }
      } finally {
        channel.shutdownNow()
      }

      assertThat(spannerClosing.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue()
      awaitWaitingHook(hook)
      finishClose.countDown()
      serving.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
      hook.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS))
      assertThat(hook.isAlive).isFalse()
      assertThat(closeCount.get()).isEqualTo(1)
    } finally {
      finishRpc.complete(Unit)
      finishClose.countDown()
      server.close()
      servingExecutor.shutdownNow()
    }
  }

  private fun awaitWaitingHook(hook: Thread) {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS)
    while (
      hook.isAlive && hook.state != Thread.State.TIMED_WAITING && System.nanoTime() < deadline
    ) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1))
    }
    assertThat(hook.state).isEqualTo(Thread.State.TIMED_WAITING)
  }

  companion object {
    private const val TEST_TIMEOUT_SECONDS = 10L
  }
}
