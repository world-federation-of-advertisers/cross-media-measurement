// Copyright 2020 The Cross-Media Measurement Authors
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

import com.google.cloud.spanner.DatabaseId
import java.time.Clock
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.runBlocking
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.identity.RandomIdGenerator
import org.wfanet.measurement.gcloud.spanner.SpannerFlags
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient
import org.wfanet.measurement.kingdom.deploy.common.server.KingdomDataServer
import org.wfanet.measurement.kingdom.deploy.gcloud.spanner.SpannerDataServices
import picocli.CommandLine

/** Implementation of [KingdomDataServer] using Google Cloud Spanner. */
@CommandLine.Command(
  name = "SpannerKingdomDataServer",
  description = ["Start the internal Kingdom data-layer services in a single blocking server."],
  mixinStandardHelpOptions = true,
  showDefaultValues = true,
)
class SpannerKingdomDataServer : KingdomDataServer() {
  @CommandLine.Mixin private lateinit var spannerFlags: SpannerFlags

  @CommandLine.Option(
    names = ["--max-event-group-read-staleness"],
    description = ["Maximum staleness allowed for stale reads of EventGroups"],
    required = false,
    defaultValue = "30s",
  )
  protected lateinit var maxEventGroupReadStaleness: Duration
    private set

  override fun run() {
    val spannerClosed = CountDownLatch(1)
    // CommonServer already has a JVM hook to drain gRPC. Keep the JVM alive so this thread
    // can close Spanner after the server has stopped, without a separate hook closing it early.
    val shutdownHook =
      Thread(
        {
          spannerClosed.await(
            shutdownGracePeriod.plus(SPANNER_CLOSE_GRACE_PERIOD).toMillis(),
            TimeUnit.MILLISECONDS,
          )
        },
        "wait-for-kingdom-spanner",
      )
    val runtime = Runtime.getRuntime()
    runtime.addShutdownHook(shutdownHook)
    try {
      runBlocking { runWithSpanner() }
    } finally {
      spannerClosed.countDown()
      try {
        runtime.removeShutdownHook(shutdownHook)
      } catch (_: IllegalStateException) {
        // JVM shutdown is already in progress.
      }
    }
  }

  private suspend fun runWithSpanner() {
    val databaseId =
      DatabaseId.of(spannerFlags.projectName, spannerFlags.instanceName, spannerFlags.databaseName)
    buildSpanner(
        spannerFlags.projectName,
        spannerFlags.emulatorHost,
        spannerFlags.asyncThreadPoolSize,
      )
      .use { spanner ->
        val client = spanner.getAsyncDatabaseClient(databaseId)
        try {
          logger.info { "Waiting for Spanner connection to $databaseId to be ready..." }
          client.waitUntilReady(spannerFlags.readyTimeout)
          logger.info { "Spanner connection to $databaseId ready" }
        } catch (e: TimeoutCancellationException) {
          logger.severe { "Timed out waiting for Spanner to be ready" }
          throw e
        }

        val clock = Clock.systemUTC()
        run(
          SpannerDataServices(
            clock,
            RandomIdGenerator(clock),
            client,
            knownEventGroupMetadataTypes,
            maxEventGroupReadStaleness,
          )
        )
      }
  }

  companion object {
    private val SPANNER_CLOSE_GRACE_PERIOD = Duration.ofSeconds(5)
    private val logger = Logger.getLogger(SpannerKingdomDataServer::class.java.name)
  }
}

fun main(args: Array<String>) = commandLineMain(SpannerKingdomDataServer(), args)
