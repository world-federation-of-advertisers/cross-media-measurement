/*
 * Copyright 2023 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.reporting.deploy.v2.gcloud.server

import io.r2dbc.pool.ConnectionPool
import io.r2dbc.pool.ConnectionPoolConfiguration
import java.time.Duration
import kotlin.properties.Delegates
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.reactive.awaitFirstOrNull
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.wfanet.measurement.common.RandomIdGenerator
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import org.wfanet.measurement.common.grpc.ServiceFlags
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.reporting.ImpressionQualificationFilterConfig
import org.wfanet.measurement.gcloud.postgres.PostgresConnectionFactories
import org.wfanet.measurement.gcloud.postgres.PostgresFlags as GCloudPostgresFlags
import org.wfanet.measurement.gcloud.spanner.SpannerDatabaseConnector
import org.wfanet.measurement.gcloud.spanner.usingSpanner
import org.wfanet.measurement.reporting.deploy.v2.common.server.AbstractInternalReportingServer
import org.wfanet.measurement.reporting.deploy.v2.common.service.DataServices
import org.wfanet.measurement.reporting.service.internal.ImpressionQualificationFilterMapping
import picocli.CommandLine

/** Implementation of [AbstractInternalReportingServer] using Google Cloud Postgres. */
@CommandLine.Command(
  name = "GCloudInternalReportingServer",
  description = ["Start the internal Reporting data-layer services in a single blocking server."],
  mixinStandardHelpOptions = true,
  showDefaultValues = true,
)
class GCloudInternalReportingServer : AbstractInternalReportingServer() {
  @CommandLine.Mixin private lateinit var serviceFlags: ServiceFlags
  @CommandLine.Mixin private lateinit var gCloudPostgresFlags: GCloudPostgresFlags

  @set:CommandLine.Option(
    names = ["--postgres-connection-pool-size"],
    description = ["Maximum pooled PostgreSQL connections; zero disables pooling."],
    defaultValue = "0",
  )
  private var postgresConnectionPoolSize: Int by Delegates.notNull()

  @CommandLine.Option(
    names = ["--postgres-connection-pool-max-acquire-time"],
    description = ["Maximum wait for a pooled connection (for example, 30s or 5m)."],
    defaultValue = "30s",
  )
  private lateinit var postgresPoolMaxAcquireTime: Duration

  @CommandLine.Option(
    names = ["--postgres-connection-pool-max-idle-time"],
    description =
      ["Maximum idle time before a pooled connection is evicted (for example, 30s or 5m)."],
    defaultValue = "5m",
  )
  private lateinit var postgresPoolMaxIdleTime: Duration

  override fun run() = runBlocking {
    validateCommandLine()
    require(postgresConnectionPoolSize >= 0) { "PostgreSQL pool size must be nonnegative" }
    require(!postgresPoolMaxAcquireTime.isNegative && !postgresPoolMaxAcquireTime.isZero) {
      "PostgreSQL pool acquisition timeout must be positive"
    }
    require(!postgresPoolMaxIdleTime.isNegative && !postgresPoolMaxIdleTime.isZero) {
      "PostgreSQL pool idle timeout must be positive"
    }
    val idGenerator = RandomIdGenerator()
    val serviceDispatcher: CoroutineDispatcher = serviceFlags.executor.asCoroutineDispatcher()

    val factory = PostgresConnectionFactories.buildConnectionFactory(gCloudPostgresFlags)
    val connectionPool =
      if (postgresConnectionPoolSize > 0) {
        ConnectionPool(
          ConnectionPoolConfiguration.builder(factory)
            .initialSize(0)
            .maxSize(postgresConnectionPoolSize)
            .maxIdleTime(postgresPoolMaxIdleTime)
            // Each retry gets a fresh acquisition timeout. Keep queueing bounded by one attempt.
            .acquireRetry(0)
            .maxAcquireTime(postgresPoolMaxAcquireTime)
            .build()
        )
      } else {
        null
      }
    val postgresClient = PostgresDatabaseClient.fromConnectionFactory(connectionPool ?: factory)

    try {
      if (basicReportsEnabled) {
        val impressionQualificationFilterConfig =
          parseTextProto(
            impressionQualificationFilterConfigFile,
            ImpressionQualificationFilterConfig.getDefaultInstance(),
          )

        val eventMessageDescriptor = getEventMessageDescriptor()

        val impressionQualificationFilterMapping =
          ImpressionQualificationFilterMapping(
            impressionQualificationFilterConfig,
            eventMessageDescriptor,
          )

        spannerFlags.usingSpanner { spanner: SpannerDatabaseConnector ->
          val spannerClient = spanner.databaseClient
          run(
            DataServices.create(
              idGenerator,
              postgresClient,
              spannerClient,
              impressionQualificationFilterMapping,
              eventMessageDescriptor,
              disableMetricsReuse,
              validateInsertBasicReport,
              validateCreateReportingSet,
              serviceDispatcher,
            )
          )
        }
      } else {
        run(
          DataServices.create(
            idGenerator,
            postgresClient,
            spannerClient = null,
            impressionQualificationFilterMapping = null,
            eventMessageDescriptor = null,
            disableMetricsReuse,
            validateInsertBasicReport,
            validateCreateReportingSet,
            serviceDispatcher,
          )
        )
      }
    } finally {
      withContext(NonCancellable) { connectionPool?.disposeLater()?.awaitFirstOrNull() }
    }
  }
}

fun main(args: Array<String>) = commandLineMain(GCloudInternalReportingServer(), args)
