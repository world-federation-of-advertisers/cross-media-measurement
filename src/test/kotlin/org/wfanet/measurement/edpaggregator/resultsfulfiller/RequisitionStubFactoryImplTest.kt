/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.common.truth.Truth.assertThat
import io.grpc.Context
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.ServerInterceptors
import io.netty.handler.ssl.ClientAuth
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionResponse
import org.wfanet.measurement.api.v2alpha.GetRequisitionRequest
import org.wfanet.measurement.api.v2alpha.Requisition
import org.wfanet.measurement.api.v2alpha.RequisitionFulfillmentGrpcKt.RequisitionFulfillmentCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineImplBase
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.CommonServer
import org.wfanet.measurement.edpaggregator.v1alpha.resultsFulfillerParams
import org.wfanet.measurement.edpaggregator.v1alpha.transportLayerSecurityParams

@RunWith(JUnit4::class)
class RequisitionStubFactoryImplTest {
  /** Seconds until the deadline of the last call received, by bare method name. */
  private val deadlineSecondsByMethod = ConcurrentHashMap<String, Long>()

  private val deadlineCapturingInterceptor =
    object : ServerInterceptor {
      override fun <ReqT, RespT> interceptCall(
        call: ServerCall<ReqT, RespT>,
        headers: Metadata,
        next: ServerCallHandler<ReqT, RespT>,
      ): ServerCall.Listener<ReqT> {
        val deadline = Context.current().deadline
        if (deadline != null) {
          deadlineSecondsByMethod[call.methodDescriptor.bareMethodName!!] =
            deadline.timeRemaining(TimeUnit.SECONDS)
        }
        return next.startCall(call, headers)
      }
    }

  private lateinit var server: CommonServer
  private lateinit var factory: RequisitionStubFactoryImpl

  @Before
  fun startServer() {
    server =
      CommonServer.fromParameters(
          verboseGrpcLogging = true,
          certs = SERVER_CERTS,
          clientAuth = ClientAuth.REQUIRE,
          nameForLogging = "RequisitionStubFactoryImplTest",
          services =
            listOf(
              ServerInterceptors.intercept(FakeFulfillmentService(), deadlineCapturingInterceptor),
              ServerInterceptors.intercept(FakeRequisitionsService(), deadlineCapturingInterceptor),
            ),
        )
        .start()
    val target = "localhost:${server.port}"
    factory =
      RequisitionStubFactoryImpl(
        cmmsCertHost = null,
        cmmsTarget = target,
        duchies = mapOf(DUCHY_NAME to DuchyInfo(target, certHost = null)),
        trustedCertCollection = SECRETS_DIR.resolve("kingdom_root.pem").toFile(),
        grpcTelemetry = GrpcTelemetry.create(OpenTelemetry.noop()),
      )
  }

  @After
  fun stopServer() {
    server.close()
  }

  @Test
  fun `fulfillRequisition call has five minute deadline`() {
    val stub = factory.buildRequisitionFulfillmentStubs(FULFILLER_PARAMS).getValue(DUCHY_NAME)

    runBlocking { stub.fulfillRequisition(flowOf(FulfillRequisitionRequest.getDefaultInstance())) }

    val deadlineSeconds = deadlineSecondsByMethod.getValue("FulfillRequisition")
    assertThat(deadlineSeconds).isGreaterThan(240L)
    assertThat(deadlineSeconds).isAtMost(300L)
  }

  @Test
  fun `getRequisition call has default deadline`() {
    val stub = factory.buildRequisitionsStub(FULFILLER_PARAMS)

    runBlocking { stub.getRequisition(GetRequisitionRequest.getDefaultInstance()) }

    assertThat(deadlineSecondsByMethod.getValue("GetRequisition")).isAtMost(30L)
  }

  private class FakeFulfillmentService : RequisitionFulfillmentCoroutineImplBase() {
    override suspend fun fulfillRequisition(
      requests: Flow<FulfillRequisitionRequest>
    ): FulfillRequisitionResponse {
      requests.collect()
      return FulfillRequisitionResponse.getDefaultInstance()
    }
  }

  private class FakeRequisitionsService : RequisitionsCoroutineImplBase() {
    override suspend fun getRequisition(request: GetRequisitionRequest): Requisition =
      Requisition.getDefaultInstance()
  }

  companion object {
    private const val DUCHY_NAME = "duchies/aggregator"

    private val SECRETS_DIR: Path =
      checkNotNull(
        getRuntimePath(
          Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
        )
      )

    private val SERVER_CERTS =
      SigningCerts.fromPemFiles(
        certificateFile = SECRETS_DIR.resolve("kingdom_tls.pem").toFile(),
        privateKeyFile = SECRETS_DIR.resolve("kingdom_tls.key").toFile(),
        trustedCertCollectionFile = SECRETS_DIR.resolve("edp1_root.pem").toFile(),
      )

    private val FULFILLER_PARAMS = resultsFulfillerParams {
      cmmsConnection = transportLayerSecurityParams {
        clientCertResourcePath = SECRETS_DIR.resolve("edp1_tls.pem").toString()
        clientPrivateKeyResourcePath = SECRETS_DIR.resolve("edp1_tls.key").toString()
      }
    }
  }
}
