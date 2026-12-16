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

package org.wfanet.measurement.common.spanner

import com.google.cloud.spanner.DatabaseId
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlinx.coroutines.TimeoutCancellationException
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.SpannerParams
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient

private val logger = Logger.getLogger("org.wfanet.measurement.common.spanner.SpannerServer")
private val SPANNER_CLOSE_GRACE_PERIOD = Duration.ofSeconds(5)

/** Runs [serve] with a ready database client, keeping Spanner open until the server stops. */
suspend fun SpannerParams.serveWithSpanner(
  shutdownGracePeriod: Duration,
  serve: suspend (AsyncDatabaseClient) -> Unit,
) {
  val databaseId = DatabaseId.of(projectName, instanceName, databaseName)
  serveWithSpanner(
    shutdownGracePeriod,
    openSpanner = { buildSpanner(projectName, emulatorHost, asyncThreadPoolSize) },
  ) { spanner ->
    val client = spanner.getAsyncDatabaseClient(databaseId)
    try {
      logger.info { "Waiting for Spanner connection to $databaseId to be ready..." }
      client.waitUntilReady(readyTimeout)
      logger.info { "Spanner connection to $databaseId ready" }
    } catch (e: TimeoutCancellationException) {
      logger.severe { "Timed out waiting for Spanner to be ready" }
      throw e
    }

    serve(client)
  }
}

/** Keeps Spanner available until [serve] returns and the gRPC server has stopped. */
internal suspend fun <T : AutoCloseable> serveWithSpanner(
  shutdownGracePeriod: Duration,
  openSpanner: () -> T,
  addShutdownHook: (Thread) -> Unit = Runtime.getRuntime()::addShutdownHook,
  removeShutdownHook: (Thread) -> Boolean = Runtime.getRuntime()::removeShutdownHook,
  serve: suspend (T) -> Unit,
) {
  val spannerClosed = CountDownLatch(1)
  // CommonServer drains gRPC in its own JVM hook. Keep the JVM alive while the serving
  // thread waits for the server to stop and closes Spanner.
  val shutdownHook =
    Thread(
      {
        spannerClosed.await(
          shutdownGracePeriod.plus(SPANNER_CLOSE_GRACE_PERIOD).toMillis(),
          TimeUnit.MILLISECONDS,
        )
      },
      "wait-for-spanner-close",
    )
  addShutdownHook(shutdownHook)
  try {
    openSpanner().use { spanner -> serve(spanner) }
  } finally {
    spannerClosed.countDown()
    try {
      removeShutdownHook(shutdownHook)
    } catch (_: IllegalStateException) {
      // JVM shutdown is already in progress.
    }
  }
}
