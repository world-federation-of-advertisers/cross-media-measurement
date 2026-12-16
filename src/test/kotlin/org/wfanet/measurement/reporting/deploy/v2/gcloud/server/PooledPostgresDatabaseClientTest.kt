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
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration.Companion.milliseconds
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
import kotlinx.coroutines.withTimeoutOrNull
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
  fun `cancelled real BEGIN is acknowledged before returning the lease`(): Unit = runBlocking {
    pool.disposeLater().awaitFirstOrNull()
    DelayedBeginProxy(postgres.host, postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT))
      .use { proxy ->
        val factory =
          ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
              .option(ConnectionFactoryOptions.DRIVER, "postgresql")
              .option(ConnectionFactoryOptions.HOST, InetAddress.getLoopbackAddress().hostAddress)
              .option(ConnectionFactoryOptions.PORT, proxy.port)
              .option(ConnectionFactoryOptions.SSL, false)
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
        val firstPid = readInt("SELECT pg_backend_pid() AS value")
        val connection = pool.create().awaitSingle()
        val closeCount = AtomicInteger()
        val queryCount = AtomicInteger()
        val guarded =
          object : Connection by connection {
            override fun createStatement(sql: String): io.r2dbc.spi.Statement {
              queryCount.incrementAndGet()
              return connection.createStatement(sql)
            }

            override fun close(): Mono<Void> {
              closeCount.incrementAndGet()
              return Mono.from(connection.close())
            }
          }
        val startupClient = PostgresDatabaseClient { guarded }
        proxy.delayNextBegin()
        val request = launch { startupClient.singleUse().executeQuery(boundStatement("SELECT 1")) }
        try {
          // The real server has started BEGIN READ ONLY, but its ReadyForQuery(T) reply is held
          // before the driver can update its cached transaction state.
          withTimeout(5.seconds) { proxy.beginReceived.await() }
          request.cancel()
          assertThat(withTimeoutOrNull(100.milliseconds) { request.join() }).isNull()
          assertThat(closeCount.get()).isEqualTo(0)
          assertThat(pool.metrics.orElseThrow().acquiredSize()).isEqualTo(1)

          proxy.releaseBegin()
          withTimeout(5.seconds) { request.join() }
          assertThat(request.isCancelled).isTrue()
          assertThat(queryCount.get()).isEqualTo(0)
          assertThat(closeCount.get()).isEqualTo(1)
          assertThat(pool.metrics.orElseThrow().acquiredSize()).isEqualTo(0)
          // Reuse the same physical connection: a write must not inherit the cancelled read's
          // transaction, and it must commit normally rather than disappear in pool rollback.
          withTimeout(5.seconds) { write("INSERT INTO $table VALUES (1)") }
          assertThat(readInt("SELECT COUNT(*)::INTEGER AS value FROM $table")).isEqualTo(1)
          assertThat(readInt("SELECT pg_backend_pid() AS value")).isEqualTo(firstPid)
          proxy.checkHealthy()
        } finally {
          proxy.releaseBegin()
          withContext(NonCancellable) {
            withTimeout(5.seconds) { request.cancelAndJoin() }
            pool.disposeLater().awaitFirstOrNull()
          }
        }
      }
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

  /**
   * Delays only the next transaction-start acknowledgement on a real PostgreSQL connection.
   * Startup/authentication and every other response pass through unchanged. Keeping the reply below
   * the driver reproduces the server/client state mismatch that a mocked BEGIN misses.
   */
  private class DelayedBeginProxy(host: String, upstreamPort: Int) : AutoCloseable {
    private val server = ServerSocket(0, 1, InetAddress.getLoopbackAddress())
    private val executor =
      Executors.newCachedThreadPool { task ->
        Thread(task, "postgres-begin-proxy").apply { isDaemon = true }
      }
    private val armed = AtomicBoolean()
    private val released = CountDownLatch(1)
    private val closed = AtomicBoolean()
    private val failure = AtomicReference<Throwable?>()
    private var downstream: Socket? = null
    private var upstream: Socket? = null
    val beginReceived = CompletableDeferred<Unit>()
    val port: Int
      get() = server.localPort

    init {
      executor.execute {
        try {
          val clientSocket = server.accept()
          downstream = clientSocket
          val databaseSocket = Socket(host, upstreamPort)
          upstream = databaseSocket
          executor.execute {
            try {
              clientSocket.getInputStream().copyTo(databaseSocket.getOutputStream())
            } catch (error: Exception) {
              if (!closed.get()) failure.compareAndSet(null, error)
            }
          }
          val input = DataInputStream(databaseSocket.getInputStream())
          val output = DataOutputStream(clientSocket.getOutputStream())
          while (!closed.get()) {
            val type = input.readUnsignedByte()
            val length = input.readInt()
            val payload = ByteArray(length - 4)
            input.readFully(payload)
            // ReadyForQuery's single-byte 'T' status confirms an open transaction.
            if (
              type == 'Z'.code &&
                payload.contentEquals(byteArrayOf('T'.code.toByte())) &&
                armed.compareAndSet(true, false)
            ) {
              beginReceived.complete(Unit)
              check(released.await(10, TimeUnit.SECONDS)) { "BEGIN acknowledgement not released" }
            }
            output.writeByte(type)
            output.writeInt(length)
            output.write(payload)
            output.flush()
          }
        } catch (_: EOFException) {
          // Normal connection disposal ends the PostgreSQL response stream.
        } catch (error: Exception) {
          if (!closed.get()) {
            failure.compareAndSet(null, error)
            beginReceived.completeExceptionally(error)
          }
        }
      }
    }

    fun delayNextBegin() {
      armed.set(true)
    }

    fun releaseBegin() {
      released.countDown()
    }

    fun checkHealthy() {
      failure.get()?.let { throw AssertionError("PostgreSQL proxy failed", it) }
    }

    override fun close() {
      closed.set(true)
      releaseBegin()
      server.close()
      downstream?.close()
      upstream?.close()
      executor.shutdownNow()
    }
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
