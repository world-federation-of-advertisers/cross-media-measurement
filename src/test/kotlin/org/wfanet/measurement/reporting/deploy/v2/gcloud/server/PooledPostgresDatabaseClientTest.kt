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

package org.wfanet.measurement.reporting.deploy.v2.gcloud.server

import com.google.common.truth.Truth.assertThat
import io.r2dbc.pool.ConnectionPool
import io.r2dbc.pool.ConnectionPoolConfiguration
import io.r2dbc.spi.Connection
import io.r2dbc.spi.ConnectionFactories
import io.r2dbc.spi.ConnectionFactoryOptions
import io.r2dbc.spi.TransactionDefinition
import java.time.Duration
import java.util.UUID
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactive.awaitFirstOrNull
import kotlinx.coroutines.reactive.awaitSingle
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.AfterClass
import org.junit.Before
import org.junit.BeforeClass
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.testcontainers.postgresql.PostgreSQLContainer
import org.wfanet.measurement.common.db.r2dbc.boundStatement
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import reactor.core.publisher.Mono

@RunWith(JUnit4::class)
class PooledPostgresDatabaseClientTest {
  private lateinit var pool: ConnectionPool
  private lateinit var client: PostgresDatabaseClient
  private lateinit var table: String

  @Before
  fun setUp(): Unit = runBlocking {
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
          .option(ConnectionFactoryOptions.DATABASE, postgres.databaseName)
          .build()
      )
    pool =
      ConnectionPool(
        ConnectionPoolConfiguration.builder(factory)
          .initialSize(0)
          .maxSize(1)
          .maxAcquireTime(Duration.ofSeconds(5))
          .build()
      )
    client = PostgresDatabaseClient.fromConnectionFactory(pool)
    table = "pool_test_" + UUID.randomUUID().toString().replace("-", "")
    write("CREATE TABLE $table (value INTEGER PRIMARY KEY)")
  }

  @After fun tearDown(): Unit = runBlocking { pool.disposeLater().awaitFirstOrNull() }

  @Test
  fun `read and write transactions reuse a connection without retaining read only state`(): Unit =
    runBlocking {
      val firstPid = readInt("SELECT pg_backend_pid() AS value")
      write("INSERT INTO $table VALUES (1)")
      assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(1)
      assertThat(readInt("SELECT pg_backend_pid() AS value")).isEqualTo(firstPid)
    }

  @Test
  fun `closing an uncommitted write rolls it back before the next borrower`(): Unit = runBlocking {
    val transaction = client.readWriteTransaction()
    try {
      transaction.executeStatement(boundStatement("INSERT INTO $table VALUES (1)"))
    } finally {
      transaction.close()
    }
    assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(0)
    write("INSERT INTO $table VALUES (1)")
    assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(1)
  }

  @Test
  fun `a failed transaction does not poison the next borrower`(): Unit = runBlocking {
    write("INSERT INTO $table VALUES (1)")
    val transaction = client.readWriteTransaction()
    var failed = false
    try {
      transaction.executeStatement(boundStatement("INSERT INTO $table VALUES (1)"))
    } catch (_: io.r2dbc.spi.R2dbcException) {
      failed = true
    } finally {
      transaction.close()
    }
    assertThat(failed).isTrue()
    write("INSERT INTO $table VALUES (2)")
    assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(2)
  }

  @Test
  fun `cancelling a waiting borrower does not leak the next available connection`(): Unit =
    runBlocking {
      val held = client.readTransaction()
      // UNDISPATCHED starts the borrower until it suspends waiting for the held connection.
      val borrower = launch(start = CoroutineStart.UNDISPATCHED) { client.singleUse() }
      try {
        assertThat(pool.metrics.orElseThrow().pendingAcquireSize()).isEqualTo(1)
        borrower.cancelAndJoin()
      } finally {
        withContext(NonCancellable) { held.close() }
      }
      assertThat(borrower.isCancelled).isTrue()
      withTimeout(5.seconds) { write("INSERT INTO $table VALUES (1)") }
      assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(1)
    }

  @Test
  fun `failed BEGIN returns the size-one pool lease once and preserves its error`(): Unit =
    runBlocking {
      val connection = pool.create().awaitSingle()
      val failure = IllegalStateException("BEGIN failed")
      var closeCount = 0
      val guarded =
        object : Connection by connection {
          override fun beginTransaction(definition: TransactionDefinition): Mono<Void> {
            return Mono.error(failure)
          }

          override fun close(): Mono<Void> {
            closeCount++
            return Mono.from(connection.close())
          }
        }
      val startupClient = PostgresDatabaseClient { guarded }

      val error =
        runCatching { startupClient.singleUse().executeQuery(boundStatement("SELECT 1")) }
          .exceptionOrNull()

      // Coroutine stack-trace recovery can copy the exception; its root cause
      // must still be the BEGIN failure, not a duplicate-close error.
      assertThat(error).hasMessageThat().isEqualTo(failure.message)
      assertThat(generateSequence(error) { it.cause }.last()).isSameInstanceAs(failure)
      assertThat(closeCount).isEqualTo(1)
      assertThat(pool.metrics.orElseThrow().acquiredSize()).isEqualTo(0)
      // The same one-slot pool must still serve real writes and reads.
      withTimeout(5.seconds) { write("INSERT INTO $table VALUES (1)") }
      assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(1)
    }

  @Test
  fun `cancelled BEGIN returns the size-one pool lease once for the next borrower`(): Unit =
    runBlocking {
      val connection = pool.create().awaitSingle()
      val beginning = CompletableDeferred<Unit>()
      var closeCount = 0
      val guarded =
        object : Connection by connection {
          override fun beginTransaction(definition: TransactionDefinition): Mono<Void> {
            return Mono.create { beginning.complete(Unit) }
          }

          override fun close(): Mono<Void> {
            closeCount++
            return Mono.from(connection.close())
          }
        }
      val startupClient = PostgresDatabaseClient { guarded }
      val request = launch { startupClient.singleUse().executeQuery(boundStatement("SELECT 1")) }
      withTimeout(5.seconds) { beginning.await() }
      withTimeout(5.seconds) { request.cancelAndJoin() }

      assertThat(request.isCancelled).isTrue()
      assertThat(closeCount).isEqualTo(1)
      assertThat(pool.metrics.orElseThrow().acquiredSize()).isEqualTo(0)
      withTimeout(5.seconds) { write("INSERT INTO $table VALUES (1)") }
      assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(1)
    }

  @Test
  fun `queued concurrent reads and writes return every lease`(): Unit = runBlocking {
    val held = client.readTransaction()
    val work = mutableListOf<Job>()
    try {
      for (value in 1..4) {
        work +=
          launch(start = CoroutineStart.UNDISPATCHED) {
            write("INSERT INTO $table VALUES ($value)")
          }
        work +=
          launch(start = CoroutineStart.UNDISPATCHED) {
            readInt("SELECT pg_backend_pid() AS value")
          }
      }
      // All eight requests must queue behind the deliberately held single lease.
      assertThat(pool.metrics.orElseThrow().pendingAcquireSize()).isEqualTo(8)
    } finally {
      withContext(NonCancellable) { held.close() }
    }
    withTimeout(10.seconds) { work.joinAll() }

    assertThat(pool.metrics.orElseThrow().acquiredSize()).isEqualTo(0)
    assertThat(pool.metrics.orElseThrow().pendingAcquireSize()).isEqualTo(0)
    assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(4)
  }

  private suspend fun write(sql: String) {
    val transaction = client.readWriteTransaction()
    try {
      transaction.executeStatement(boundStatement(sql))
      transaction.commit()
    } finally {
      transaction.close()
    }
  }

  private suspend fun readInt(sql: String): Int {
    return client
      .singleUse()
      .executeQuery(boundStatement(sql))
      .consume { row -> row.get<Int>("value") }
      .single()
  }

  companion object {
    private val postgres = PostgreSQLContainer("postgres:16")

    @JvmStatic
    @BeforeClass
    fun startPostgres() {
      postgres.start()
    }

    @JvmStatic
    @AfterClass
    fun stopPostgres() {
      postgres.stop()
    }
  }
}
