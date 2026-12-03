/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.common.api.grpc

import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.ByteString
import io.grpc.ManagedChannel
import io.grpc.Metadata
import io.grpc.Server
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.ServerInterceptors
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.netty.GrpcSslContexts
import io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.NettyServerBuilder
import io.netty.handler.ssl.ClientAuth
import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.file.Paths
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.BatchCreateMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.BatchCreateMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.BatchGetMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.BatchGetMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.api.v2alpha.MeasurementKt.dataProviderEntry
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.api.v2alpha.batchCreateMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.batchCreateMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.batchGetMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.batchGetMeasurementsResponse
import org.wfanet.measurement.api.v2alpha.createMeasurementRequest
import org.wfanet.measurement.api.v2alpha.encryptedMessage
import org.wfanet.measurement.api.v2alpha.measurement
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.ProtobufServiceConfig

/**
 * Exercises Netty receive limits over mTLS using the production executor and channel retry policy.
 */
@RunWith(JUnit4::class)
class BatchResourcesTransportTest {
  private var server: Server? = null
  private var channel: ManagedChannel? = null

  @After
  fun shutDown() {
    channel?.shutdownNow()?.awaitTermination(5, TimeUnit.SECONDS)
    server?.shutdownNow()?.awaitTermination(5, TimeUnit.SECONDS)
  }

  @Test
  fun `oversized requests are rejected before dispatch and smaller batches succeed`() =
    runBlocking {
      val dispatched = linkedSetOf<String>()
      val stub =
        startServer(
          object : MeasurementsCoroutineImplBase() {
            override suspend fun batchCreateMeasurements(
              request: BatchCreateMeasurementsRequest
            ): BatchCreateMeasurementsResponse {
              dispatched += request.requestsList.map { it.requestId }
              return batchCreateMeasurementsResponse {
                measurements +=
                  request.requestsList.map { row ->
                    measurement { name = "$PARENT/measurements/${row.requestId}" }
                  }
              }
            }
          }
        )
      val items =
        (1..35).map { id ->
          createMeasurementRequest {
            parent = PARENT
            requestId = "00000000-0000-4000-8000-${id.toString().padStart(12, '0')}"
            measurement = largeMeasurement(payload = REQUEST_PAYLOAD)
          }
        }
      val oversized = batchCreateMeasurementsRequest {
        parent = PARENT
        requests += items
      }
      assertThat(oversized.serializedSize).isGreaterThan(MESSAGE_LIMIT)
      val sizes = mutableListOf<Int>()
      val responses =
        stub
          .withDeadlineAfter(20, TimeUnit.SECONDS)
          .batchResourcesWithAdaptiveBatchSize(
            items,
            startingBatchSize = 35,
            onBatchSizeReduced = { _, _ -> assertThat(dispatched).isEmpty() },
          ) { batch ->
            sizes += batch.size
            batch.forEach { row -> assertThat(row).isSameInstanceAs(items.single { it == row }) }
            batchCreateMeasurements(
                batchCreateMeasurementsRequest {
                  parent = PARENT
                  requests += batch
                }
              )
              .measurementsList
          }
          .toList()
      assertThat(sizes.first()).isEqualTo(35)
      assertThat(sizes.last()).isAtMost(8)
      assertThat(sizes.zipWithNext().all { (old, new) -> new <= old }).isTrue()
      assertThat(dispatched).containsExactlyElementsIn(items.map { it.requestId }).inOrder()
      assertThat(responses.flatten().all { it.serializedSize < 1_024 }).isTrue()
      assertThat(responses.flatten().map { it.name })
        .containsExactlyElementsIn(items.map { "$PARENT/measurements/${it.requestId}" })
        .inOrder()
    }

  @Test
  fun `oversized retry with a cancelled stream falls back to individual requests`(): Unit =
    runBlocking {
      val dispatched = mutableListOf<String>()
      val calls = AtomicInteger()
      val stub =
        startServer(
          object : MeasurementsCoroutineImplBase() {
            override suspend fun batchCreateMeasurements(
              request: BatchCreateMeasurementsRequest
            ): BatchCreateMeasurementsResponse {
              dispatched += request.requestsList.map { it.requestId }
              return batchCreateMeasurementsResponse {
                measurements +=
                  request.requestsList.map { row ->
                    measurement { name = "$PARENT/measurements/${row.requestId}" }
                  }
              }
            }
          },
          object : ServerInterceptor {
            override fun <ReqT, RespT> interceptCall(
              call: ServerCall<ReqT, RespT>,
              headers: Metadata,
              next: ServerCallHandler<ReqT, RespT>,
            ): ServerCall.Listener<ReqT> {
              // Inject the lost-size-status case before dispatch, over the real mTLS channel.
              val status =
                when (calls.getAndIncrement()) {
                  0 ->
                    Status.RESOURCE_EXHAUSTED.withDescription(
                      "gRPC message exceeds maximum size 4194304: 12000000"
                    )
                  1 -> Status.CANCELLED.withDescription("RST_STREAM closed stream")
                  else -> return next.startCall(call, headers)
                }
              call.close(status, Metadata())
              return object : ServerCall.Listener<ReqT>() {}
            }
          },
        )
      val items =
        (1..35).map { id ->
          createMeasurementRequest {
            parent = PARENT
            requestId = "00000000-0000-4000-8000-${id.toString().padStart(12, '0')}"
            measurement = largeMeasurement(payload = REQUEST_PAYLOAD)
          }
        }
      val sizes = mutableListOf<Int>()
      val errors = mutableListOf<Status.Code>()
      val responses =
        stub
          .withDeadlineAfter(20, TimeUnit.SECONDS)
          .batchResourcesWithAdaptiveBatchSize(items, startingBatchSize = 35) { batch ->
            sizes += batch.size
            val request = batchCreateMeasurementsRequest {
              parent = PARENT
              requests += batch
            }
            if (batch.size > 1) {
              assertThat(request.serializedSize).isGreaterThan(MESSAGE_LIMIT)
            }
            batch.forEach { row -> assertThat(row).isSameInstanceAs(items.single { it == row }) }
            try {
              batchCreateMeasurements(request).measurementsList
            } catch (e: StatusException) {
              errors += e.status.code
              throw e
            }
          }
          .toList()
      assertThat(errors)
        .containsExactly(Status.Code.RESOURCE_EXHAUSTED, Status.Code.CANCELLED)
        .inOrder()
      assertThat(sizes).containsExactlyElementsIn(listOf(35, 17) + List(35) { 1 }).inOrder()
      assertThat(dispatched).containsExactlyElementsIn(items.map { it.requestId }).inOrder()
      assertThat(responses.flatten().map { it.name })
        .containsExactlyElementsIn(items.map { "$PARENT/measurements/${it.requestId}" })
        .inOrder()
    }

  @Test
  fun `oversized responses are rejected by the client and smaller batches succeed`() = runBlocking {
    val dispatchedSizes = mutableListOf<Int>()
    val responseSizes = mutableListOf<Int>()
    val stub =
      startServer(
        object : MeasurementsCoroutineImplBase() {
          override suspend fun batchGetMeasurements(
            request: BatchGetMeasurementsRequest
          ): BatchGetMeasurementsResponse {
            dispatchedSizes += request.namesCount
            val response = batchGetMeasurementsResponse {
              measurements += request.namesList.map { name -> largeMeasurement(name) }
            }
            responseSizes += response.serializedSize
            return response
          }
        }
      )
    val names = (1..2).map { "$PARENT/measurements/$it" }
    val request = batchGetMeasurementsRequest {
      parent = PARENT
      this.names += names
    }
    assertThat(request.serializedSize).isLessThan(1_024)
    val failure =
      assertFailsWith<StatusException> { runBlocking { stub.batchGetMeasurements(request) } }
    assertThat(failure.status.code).isEqualTo(Status.Code.RESOURCE_EXHAUSTED)
    assertThat(dispatchedSizes).containsExactly(2)
    assertThat(responseSizes.single()).isGreaterThan(MESSAGE_LIMIT)

    val sizes = mutableListOf<Int>()
    val responses =
      stub
        .batchResourcesWithAdaptiveBatchSize(names, startingBatchSize = 2) { batch ->
          sizes += batch.size
          batchGetMeasurements(
              batchGetMeasurementsRequest {
                parent = PARENT
                this.names += batch
              }
            )
            .measurementsList
        }
        .toList()
    assertThat(sizes).containsExactly(2, 1, 1).inOrder()
    assertThat(dispatchedSizes).containsExactly(2, 2, 1, 1).inOrder()
    assertThat(responseSizes.takeLast(2).all { it < MESSAGE_LIMIT }).isTrue()
    assertThat(responses.flatten().map { it.name }).containsExactlyElementsIn(names).inOrder()
  }

  @Test
  fun `INTERNAL GOAWAY before a size status recovers creates with original payloads and request IDs`() =
    runBlocking {
      val dispatched = mutableListOf<String>()
      val calls = AtomicInteger()
      val stub =
        startServer(
          object : MeasurementsCoroutineImplBase() {
            override suspend fun batchCreateMeasurements(
              request: BatchCreateMeasurementsRequest
            ): BatchCreateMeasurementsResponse {
              for (row in request.requestsList) {
                dispatched += row.requestId
                assertThat(row.measurement).isEqualTo(largeMeasurement(payload = REQUEST_PAYLOAD))
              }
              return batchCreateMeasurementsResponse {
                measurements +=
                  request.requestsList.map { row ->
                    measurement { name = "$PARENT/measurements/${row.requestId}" }
                  }
              }
            }
          },
          object : ServerInterceptor {
            override fun <ReqT, RespT> interceptCall(
              call: ServerCall<ReqT, RespT>,
              headers: Metadata,
              next: ServerCallHandler<ReqT, RespT>,
            ): ServerCall.Listener<ReqT> {
              if (calls.getAndIncrement() != 0) return next.startCall(call, headers)
              // Deliver the observed lost-size-status failure over the real mTLS channel.
              call.close(
                Status.INTERNAL.withDescription(
                  "Connection closed after GOAWAY. HTTP/2 error code: INTERNAL_ERROR, " +
                    "debug data: Stream 51 in unexpected state HALF_CLOSED_LOCAL"
                ),
                Metadata(),
              )
              return object : ServerCall.Listener<ReqT>() {}
            }
          },
        )
      val items =
        (1..35).map { id ->
          createMeasurementRequest {
            parent = PARENT
            requestId = "00000000-0000-4000-8000-${id.toString().padStart(12, '0')}"
            measurement = largeMeasurement(payload = REQUEST_PAYLOAD)
          }
        }
      val sizes = mutableListOf<Int>()
      val responses =
        stub
          .withDeadlineAfter(20, TimeUnit.SECONDS)
          .batchResourcesWithAdaptiveBatchSize(
            items,
            startingBatchSize = 35,
            onBatchSizeReduced = { _, _ -> error("A GOAWAY reset is not an identified size error") },
          ) { batch ->
            sizes += batch.size
            batch.forEach { row -> assertThat(row).isSameInstanceAs(items.single { it == row }) }
            val request = batchCreateMeasurementsRequest {
              parent = PARENT
              requests += batch
            }
            if (batch.size == 35) assertThat(request.serializedSize).isGreaterThan(MESSAGE_LIMIT)
            batchCreateMeasurements(request).measurementsList
          }
          .toList()
      assertThat(sizes).containsExactlyElementsIn(listOf(35) + List(35) { 1 }).inOrder()
      assertThat(dispatched).containsExactlyElementsIn(items.map { it.requestId }).inOrder()
      assertThat(responses.flatten().map { it.name })
        .containsExactlyElementsIn(items.map { "$PARENT/measurements/${it.requestId}" })
        .inOrder()
    }

  private fun startServer(
    service: MeasurementsCoroutineImplBase,
    vararg interceptors: ServerInterceptor,
  ): MeasurementsCoroutineStub {
    val address = InetAddress.getLoopbackAddress()
    val files =
      checkNotNull(
        Runfiles.preload()
          .withSourceRepository("")
          .getRuntimePath(Paths.get("wfa_measurement_system/src/main/k8s/testing/secretfiles"))
      )
    val startedServer =
      NettyServerBuilder.forAddress(InetSocketAddress(address, 0))
        .maxInboundMessageSize(MESSAGE_LIMIT)
        .sslContext(
          GrpcSslContexts.forServer(
              files.resolve("kingdom_tls.pem").toFile(),
              files.resolve("kingdom_tls.key").toFile(),
            )
            .trustManager(files.resolve("mc_root.pem").toFile())
            .clientAuth(ClientAuth.REQUIRE)
            .build()
        )
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, *interceptors))
        .build()
        .start()
    server = startedServer
    val startedChannel =
      NettyChannelBuilder.forAddress(address.hostAddress, startedServer.port)
        .sslContext(
          GrpcSslContexts.forClient()
            .trustManager(files.resolve("kingdom_root.pem").toFile())
            .keyManager(files.resolve("mc_tls.pem").toFile(), files.resolve("mc_tls.key").toFile())
            .build()
        )
        .overrideAuthority("localhost")
        .directExecutor()
        .defaultServiceConfig(ProtobufServiceConfig.DEFAULT.asMap())
        .maxInboundMessageSize(MESSAGE_LIMIT)
        .build()
    channel = startedChannel
    return MeasurementsCoroutineStub(startedChannel)
  }

  private fun largeMeasurement(name: String = "", payload: ByteString = PAYLOAD): Measurement =
    measurement {
      this.name = name
      dataProviders += dataProviderEntry {
        key = "dataProviders/provider"
        value =
          MeasurementKt.DataProviderEntryKt.value {
            encryptedRequisitionSpec = encryptedMessage {
              ciphertext = payload
              typeUrl = "type.googleapis.com/wfa.measurement.api.v2alpha.SignedMessage"
            }
          }
      }
    }

  companion object {
    private const val MESSAGE_LIMIT = 4 * 1_024 * 1_024
    private const val PARENT = "measurementConsumers/consumer"
    private val REQUEST_PAYLOAD = ByteString.copyFrom(ByteArray(338 * 1_024) { 1 })
    private val PAYLOAD: ByteString = ByteString.copyFrom(ByteArray(3 * 1_024 * 1_024) { 1 })
  }
}
