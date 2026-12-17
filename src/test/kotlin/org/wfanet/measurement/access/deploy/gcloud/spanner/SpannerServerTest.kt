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

import com.google.cloud.spanner.DatabaseClient
import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.ReadOnlyTransaction
import com.google.cloud.spanner.Spanner
import com.google.cloud.spanner.TimestampBound
import com.google.cloud.spanner.Value
import com.google.cloud.spanner.connection.SpannerPool
import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import java.nio.file.Paths
import java.sql.DriverManager
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.access.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.db.liquibase.Liquibase
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.CommonServer
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.spanner.SpannerServer
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulator
import org.wfanet.measurement.internal.access.PermissionsGrpcKt.PermissionsCoroutineStub
import org.wfanet.measurement.internal.access.checkPermissionsRequest
import picocli.CommandLine

@RunWith(JUnit4::class)
class SpannerServerTest {
  @get:Rule val temporaryFolder = TemporaryFolder()

  @Test
  fun `Access drains an in-flight permission check before closing Spanner`() = runBlocking {
    SpannerEmulator().use { emulator ->
      val emulatorHost = emulator.start()
      prepareDatabase(emulatorHost)

      val rpcStarted = CompletableDeferred<Unit>()
      val finishRpc = CountDownLatch(1)
      val closeCount = AtomicInteger()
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
      val spannerServer =
        SpannerServer(
          openSpanner = { params ->
            val spanner =
              buildSpanner(params.projectName, params.emulatorHost, params.asyncThreadPoolSize)
            object : Spanner by spanner {
              override fun getDatabaseClient(databaseId: DatabaseId): DatabaseClient {
                val client = spanner.getDatabaseClient(databaseId)
                return object : DatabaseClient by client {
                  override fun readOnlyTransaction(bound: TimestampBound): ReadOnlyTransaction {
                    rpcStarted.complete(Unit)
                    check(finishRpc.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                    check(closeCount.get() == 0) { "Spanner closed during the permission check" }
                    return client.readOnlyTransaction(bound)
                  }
                }
              }

              override fun close() {
                waitStartedBeforeClose.complete(false)
                closeCount.incrementAndGet()
                spannerClosing.countDown()
                try {
                  if (rpcStarted.isCompleted) {
                    check(finishClose.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                  }
                } finally {
                  spanner.close()
                }
              }
            }
          },
          addShutdownHook = { shutdownHook.complete(it.apply { isDaemon = true }) },
          removeShutdownHook = { true },
          closeLatch = { spannerClosed },
        )

      val serverStarted = CompletableFuture<CommonServer>()
      val serverCommand =
        CommandLine(
            InternalApiServer(spannerServer, onServerStarted = { serverStarted.complete(it) })
          )
          .registerConverter(Duration::class.java, Duration::parse)
      val args = serverArgs(emulatorHost)
      val servingExecutor = Executors.newSingleThreadExecutor()
      val serving =
        servingExecutor.submit {
          try {
            check(serverCommand.execute(*args) == 0) { "Access server command failed" }
          } catch (e: Throwable) {
            serverStarted.completeExceptionally(e)
            throw e
          }
        }

      try {
        val server = serverStarted.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        // The shutdown hook is registered before Access starts accepting requests.
        val hook =
          checkNotNull(shutdownHook.getNow(null)) {
            "Access did not install its Spanner drain hook"
          }
        val channel =
          buildMutualTlsChannel(
            "localhost:" + server.port,
            SigningCerts.fromPemFiles(
              SECRETS_DIR.resolve("reporting_tls.pem").toFile(),
              SECRETS_DIR.resolve("reporting_tls.key").toFile(),
              SECRETS_DIR.resolve("reporting_root.pem").toFile(),
            ),
          )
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
            assertThat(waitStartedBeforeClose.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue()
            assertThat(closeCount.get()).isEqualTo(0)

            finishRpc.countDown()
            assertThat(response.await().permissionResourceIdsList).isEmpty()
          }
        } finally {
          channel.shutdownNow()
        }

        assertThat(spannerClosing.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue()
        assertThat(spannerClosed.count).isEqualTo(1L)
        finishClose.countDown()
        serving.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        hook.join(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS))
        assertThat(hook.isAlive).isFalse()
        assertThat(closeCount.get()).isEqualTo(1)
      } finally {
        finishRpc.countDown()
        finishClose.countDown()
        if (!serverStarted.isCompletedExceptionally) {
          serverStarted.getNow(null)?.close()
        }
        servingExecutor.shutdownNow()
      }
    }
  }

  private suspend fun prepareDatabase(emulatorHost: String) {
    val connectionString =
      SpannerEmulator.buildJdbcConnectionString(emulatorHost, PROJECT, INSTANCE, DATABASE)
    try {
      DriverManager.getConnection(connectionString).use {
        Liquibase.update(it, Schemata.ACCESS_CHANGELOG_PATH)
      }
    } finally {
      SpannerPool.closeSpannerPool()
    }

    buildSpanner(PROJECT, emulatorHost).use { spanner ->
      spanner
        .getAsyncDatabaseClient(DatabaseId.of(PROJECT, INSTANCE, DATABASE))
        .write(
          Mutation.newInsertBuilder("Principals")
            .set("PrincipalId")
            .to(1L)
            .set("PrincipalResourceId")
            .to("test-principal")
            .set("CreateTime")
            .to(Value.COMMIT_TIMESTAMP)
            .set("UpdateTime")
            .to(Value.COMMIT_TIMESTAMP)
            .build()
        )
    }
  }

  private fun serverArgs(emulatorHost: String): Array<String> {
    val principalMap = temporaryFolder.newFile("principals.textproto")
    val permissions = temporaryFolder.newFile("permissions.textproto")
    permissions.writeText(
      """
      permissions {
        key: "testResources.get"
        value { protected_resource_types: "testResources" }
      }
      """
        .trimIndent()
    )
    return arrayOf(
      "--port=0",
      "--health-port=0",
      "--grpc-thread-pool-size=2",
      "--tls-cert-file=" + SECRETS_DIR.resolve("access_tls.pem"),
      "--tls-key-file=" + SECRETS_DIR.resolve("access_tls.key"),
      "--cert-collection-file=" + SECRETS_DIR.resolve("reporting_root.pem"),
      "--authority-key-identifier-to-principal-map-file=" + principalMap.path,
      "--permissions-config=" + permissions.path,
      "--spanner-project=$PROJECT",
      "--spanner-instance=$INSTANCE",
      "--spanner-database=$DATABASE",
      "--spanner-emulator-host=$emulatorHost",
      "--spanner-ready-timeout=PT10S",
    )
  }

  companion object {
    private const val TEST_TIMEOUT_SECONDS = 20L
    private const val PROJECT = "test-project"
    private const val INSTANCE = "test-instance"
    private const val DATABASE = "access-drain-test"
    private val SECRETS_DIR =
      requireNotNull(
        Runfiles.preload()
          .withSourceRepository("")
          .getRuntimePath(Paths.get("wfa_measurement_system/src/main/k8s/testing/secretfiles"))
      )
  }
}
