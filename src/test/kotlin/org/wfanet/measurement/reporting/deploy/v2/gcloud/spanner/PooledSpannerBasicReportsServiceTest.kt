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

package org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner

import com.google.common.truth.Truth.assertThat
import io.r2dbc.pool.ConnectionPool
import io.r2dbc.pool.ConnectionPoolConfiguration
import io.r2dbc.spi.Connection
import io.r2dbc.spi.ConnectionFactories
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ConnectionFactoryMetadata
import io.r2dbc.spi.ConnectionFactoryOptions
import java.time.Clock
import java.time.Duration
import java.util.UUID
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactive.awaitFirstOrNull
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.reactivestreams.Publisher
import org.testcontainers.postgresql.PostgreSQLContainer
import org.wfanet.measurement.common.db.liquibase.Liquibase
import org.wfanet.measurement.common.db.r2dbc.boundStatement
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.basicReport
import org.wfanet.measurement.internal.reporting.v2.basicReportDetails
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.createBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.createReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.getBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.measurementConsumer
import org.wfanet.measurement.internal.reporting.v2.reportingSet
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresMeasurementConsumersService
import org.wfanet.measurement.reporting.deploy.v2.postgres.PostgresReportingSetsService
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata as PostgresSchemata
import org.wfanet.measurement.reporting.service.internal.testing.v2.BasicReportsServiceTest
import reactor.core.publisher.Mono
import reactor.core.publisher.MonoSink

class PooledSpannerBasicReportsServiceTest : BasicReportsServiceTest<SpannerBasicReportsService>() {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.REPORTING_CHANGELOG_PATH)

  private val pools = mutableListOf<ConnectionPool>()
  private var closingConnection: CompletableDeferred<MonoSink<Void>>? = null
  private val postgresDatabaseClient by lazy { createPostgresClient() }

  private fun createPostgresClient(): PostgresDatabaseClient {
    val databaseName = "pooled_report_" + UUID.randomUUID().toString().replace("-", "")
    postgres.createConnection("").use { connection ->
      connection.createStatement().use { it.execute("CREATE DATABASE $databaseName") }
    }
    val factory =
      ConnectionFactories.get(
        ConnectionFactoryOptions.builder()
          .option(ConnectionFactoryOptions.DRIVER, "postgresql")
          .option(ConnectionFactoryOptions.HOST, postgres.host)
          .option(
            ConnectionFactoryOptions.PORT,
            postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT),
          )
          .option(ConnectionFactoryOptions.USER, postgres.username)
          .option(ConnectionFactoryOptions.PASSWORD, postgres.password)
          .option(ConnectionFactoryOptions.DATABASE, databaseName)
          .build()
      )
    val pool =
      ConnectionPool(
        ConnectionPoolConfiguration.builder(factory)
          .initialSize(0)
          .maxSize(4)
          .maxAcquireTime(Duration.ofSeconds(5))
          .build()
      )
    pools.add(pool)
    // Gate the return of a borrowed connection for the cancellation regression below.
    val connectionFactory =
      object : ConnectionFactory {
        override fun getMetadata(): ConnectionFactoryMetadata = pool.metadata

        override fun create(): Publisher<out Connection> =
          Mono.from(pool.create()).map { connection ->
            object : Connection by connection {
              override fun close(): Publisher<Void> {
                val closing = closingConnection ?: return connection.close()
                closingConnection = null
                return Mono.create<Void> { closing.complete(it) }
                  .then(Mono.from(connection.close()))
              }
            }
          }
      }
    val postgresClient = PostgresDatabaseClient.fromConnectionFactory(connectionFactory)
    return postgresClient
  }

  override fun newServices(
    idGenerator: IdGenerator,
    validateInsertBasicReport: Boolean,
    validateCreateReportingSet: Boolean,
  ): Services<SpannerBasicReportsService> {
    val postgresClient = postgresDatabaseClient
    val spannerClient = spannerDatabase.databaseClient
    return Services(
      basicReportsService =
        SpannerBasicReportsService(
          spannerClient = spannerClient,
          postgresClient = postgresClient,
          impressionQualificationFilterMapping = impressionQualificationFilterMapping,
          validateInsertBasicReport = validateInsertBasicReport,
        ),
      PostgresMeasurementConsumersService(idGenerator, postgresClient),
      PostgresReportingSetsService(
        idGenerator,
        postgresClient,
        validateCreateReportingSet = validateCreateReportingSet,
      ),
      SpannerReportResultsService(
        spannerClient = spannerClient,
        impressionQualificationFilterMapping = impressionQualificationFilterMapping,
        clock = Clock.systemUTC(),
      ),
    )
  }

  override suspend fun removeReportingSetEventGroups(
    cmmsMeasurementConsumerId: String,
    externalReportingSetId: String,
  ) {
    removeReportingSetRows(
      "ReportingSetEventGroups",
      cmmsMeasurementConsumerId,
      externalReportingSetId,
    )
  }

  override suspend fun removeReportingSetCompilation(
    cmmsMeasurementConsumerId: String,
    externalReportingSetId: String,
  ) {
    removeReportingSetRows(
      "WeightedSubsetUnions",
      cmmsMeasurementConsumerId,
      externalReportingSetId,
    )
  }

  private suspend fun removeReportingSetRows(
    table: String,
    cmmsMeasurementConsumerId: String,
    externalReportingSetId: String,
  ) {
    val transaction = postgresDatabaseClient.readWriteTransaction()
    try {
      transaction.executeStatement(
        boundStatement(
          """
          DELETE FROM $table
          WHERE (MeasurementConsumerId, ReportingSetId) = (
            SELECT MeasurementConsumerId, ReportingSetId
            FROM ReportingSets
              JOIN MeasurementConsumers USING (MeasurementConsumerId)
            WHERE CmmsMeasurementConsumerId = $1 AND ExternalReportingSetId = $2
          )
          """
            .trimIndent()
        ) {
          bind("$1", cmmsMeasurementConsumerId)
          bind("$2", externalReportingSetId)
        }
      )
      transaction.commit()
    } finally {
      transaction.close()
    }
  }

  @Test
  fun `cancelling a BasicReport lookup during cleanup returns its acquired connection`(): Unit =
    runBlocking {
      val services = newServices(idGenerator, false, false)
      services.measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { cmmsMeasurementConsumerId = "pool-mc" }
      )
      services.reportingSetsService.createReportingSet(
        createReportingSetRequest {
          externalReportingSetId = "pool-campaign"
          reportingSet = reportingSet {
            cmmsMeasurementConsumerId = "pool-mc"
            primitive =
              ReportingSetKt.primitive {
                eventGroupKeys +=
                  ReportingSetKt.PrimitiveKt.eventGroupKey {
                    cmmsDataProviderId = "pool-edp"
                    cmmsEventGroupId = "pool-event-group"
                  }
              }
          }
        }
      )
      val report =
        services.basicReportsService.createBasicReport(
          createBasicReportRequest {
            requestId = UUID.randomUUID().toString()
            basicReport = basicReport {
              cmmsMeasurementConsumerId = "pool-mc"
              externalBasicReportId = "pool-report"
              externalCampaignGroupId = "pool-campaign"
              details = basicReportDetails { title = "Pool cancellation test" }
            }
          }
        )
      val request = getBasicReportRequest {
        cmmsMeasurementConsumerId = report.cmmsMeasurementConsumerId
        externalBasicReportId = report.externalBasicReportId
      }
      val expected = services.basicReportsService.getBasicReport(request)
      val closing = CompletableDeferred<MonoSink<Void>>()
      closingConnection = closing
      val lookup = launch {
        services.basicReportsService.getBasicReport(
          getBasicReportRequest {
            cmmsMeasurementConsumerId = report.cmmsMeasurementConsumerId
            externalBasicReportId = report.externalBasicReportId
          }
        )
      }
      // The real reporting-set query has acquired a connection and reached its suspending close.
      val close = closing.await()
      assertThat(pools.single().metrics.orElseThrow().acquiredSize()).isEqualTo(1)
      lookup.cancel()
      close.success()
      lookup.cancelAndJoin()
      assertThat(lookup.isCancelled).isTrue()
      assertThat(pools.single().metrics.orElseThrow().acquiredSize()).isEqualTo(0)
      assertThat(
          services.basicReportsService.getBasicReport(
            getBasicReportRequest {
              cmmsMeasurementConsumerId = report.cmmsMeasurementConsumerId
              externalBasicReportId = report.externalBasicReportId
            }
          )
        )
        .isEqualTo(expected)
    }

  @Test
  fun `cancelling a ReportingSets lookup during cleanup returns its acquired connection`(): Unit =
    runBlocking {
      val services = newServices(idGenerator, false, false)
      services.measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { cmmsMeasurementConsumerId = "pool-mc" }
      )
      services.reportingSetsService.createReportingSet(campaignRequest())
      val request = batchGetReportingSetsRequest {
        cmmsMeasurementConsumerId = "pool-mc"
        externalReportingSetIds += "pool-campaign"
      }
      val expected = services.reportingSetsService.batchGetReportingSets(request)
      val closing = CompletableDeferred<MonoSink<Void>>()
      closingConnection = closing
      val lookup = launch { services.reportingSetsService.batchGetReportingSets(request) }
      val close = closing.await()
      assertThat(pools.single().metrics.orElseThrow().acquiredSize()).isEqualTo(1)
      lookup.cancel()
      close.success()
      lookup.cancelAndJoin()
      assertThat(lookup.isCancelled).isTrue()
      assertThat(pools.single().metrics.orElseThrow().acquiredSize()).isEqualTo(0)
      assertThat(services.reportingSetsService.batchGetReportingSets(request)).isEqualTo(expected)
    }

  @Test
  fun `cancelling a ReportingSet writer during cleanup returns its acquired connection`(): Unit =
    runBlocking {
      val services = newServices(idGenerator, false, false)
      services.measurementConsumersService.createMeasurementConsumer(
        measurementConsumer { cmmsMeasurementConsumerId = "pool-mc" }
      )
      val closing = CompletableDeferred<MonoSink<Void>>()
      closingConnection = closing
      val creation = launch { services.reportingSetsService.createReportingSet(campaignRequest()) }
      val close = closing.await()
      // The shared writer has committed; cancellation must still return its connection.
      assertThat(pools.single().metrics.orElseThrow().acquiredSize()).isEqualTo(1)
      creation.cancel()
      close.success()
      creation.cancelAndJoin()
      assertThat(creation.isCancelled).isTrue()
      assertThat(pools.single().metrics.orElseThrow().acquiredSize()).isEqualTo(0)
      val response =
        services.reportingSetsService.batchGetReportingSets(
          batchGetReportingSetsRequest {
            cmmsMeasurementConsumerId = "pool-mc"
            externalReportingSetIds += "pool-campaign"
          }
        )
      assertThat(response.reportingSetsList).hasSize(1)
      assertThat(response.reportingSetsList.single().externalReportingSetId)
        .isEqualTo("pool-campaign")
    }

  private fun campaignRequest() = createReportingSetRequest {
    externalReportingSetId = "pool-campaign"
    reportingSet = reportingSet {
      cmmsMeasurementConsumerId = "pool-mc"
      primitive =
        ReportingSetKt.primitive {
          eventGroupKeys +=
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = "pool-edp"
              cmmsEventGroupId = "pool-event-group"
            }
        }
    }
  }

  @After
  fun disposePools(): Unit = runBlocking {
    for (pool in pools) {
      pool.disposeLater().awaitFirstOrNull()
    }
  }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()
    private val postgres = PostgreSQLContainer("postgres:16").withDatabaseName("template1")

    @JvmStatic
    @BeforeClass
    fun startPostgres() {
      postgres.start()
      postgres.createConnection("").use { connection ->
        Liquibase.update(connection, PostgresSchemata.REPORTING_CHANGELOG_PATH)
      }
    }

    @JvmStatic
    @AfterClass
    fun stopPostgres() {
      postgres.stop()
    }
  }
}
