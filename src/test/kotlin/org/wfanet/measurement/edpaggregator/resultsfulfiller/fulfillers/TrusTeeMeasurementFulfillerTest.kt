/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers

import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth
import io.grpc.Status
import io.grpc.StatusException
import java.nio.file.Path
import java.nio.file.Paths
import java.security.SecureRandom
import kotlin.random.Random
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.frequencycount.FrequencyVector
import org.wfanet.frequencycount.frequencyVector
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequestKt
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionResponse
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.reachAndFrequency
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.vidSamplingInterval
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.Requisition
import org.wfanet.measurement.api.v2alpha.RequisitionFulfillmentGrpcKt.RequisitionFulfillmentCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.RequisitionFulfillmentGrpcKt.RequisitionFulfillmentCoroutineStub
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.differentialPrivacyParams
import org.wfanet.measurement.api.v2alpha.fulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.api.v2alpha.requisition
import org.wfanet.measurement.common.crypto.Hashing
import org.wfanet.measurement.common.crypto.tink.loadPublicKey
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.throttler.testing.FakeThrottler
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.consent.client.common.toEncryptionPublicKey
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.FrequencyVectorBuilder
import org.wfanet.measurement.testing.Requisitions.TRUSTEE_REQUISITION
import org.wfanet.measurement.testing.Requisitions.TRUSTEE_V2_REQUISITION

@RunWith(JUnit4::class)
class TrusTeeMeasurementFulfillerTest {

  private class FakeRequisitionFulfillmentService : RequisitionFulfillmentCoroutineImplBase() {
    data class FulfillRequisitionInvocation(val requests: List<FulfillRequisitionRequest>)

    private val _fullfillRequisitionInvocations = mutableListOf<FulfillRequisitionInvocation>()
    val fullfillRequisitionInvocations: List<FulfillRequisitionInvocation>
      get() = _fullfillRequisitionInvocations

    var beforeReply: (suspend () -> Unit)? = null

    override suspend fun fulfillRequisition(
      requests: Flow<FulfillRequisitionRequest>
    ): FulfillRequisitionResponse {
      // Consume flow before returning.
      _fullfillRequisitionInvocations.add(FulfillRequisitionInvocation(requests.toList()))
      beforeReply?.invoke()
      return FulfillRequisitionResponse.getDefaultInstance()
    }
  }

  /** [Throttler] that is always ready but records how many times it was invoked. */
  private class RecordingThrottler : Throttler {
    var invocationCount = 0
      private set

    override suspend fun <T> onReady(block: suspend () -> T): T {
      invocationCount++
      return block()
    }
  }

  private val requisitionFulfillmentMock = FakeRequisitionFulfillmentService()

  @get:Rule val grpcTestServerRule = GrpcTestServerRule { addService(requisitionFulfillmentMock) }

  private val unfulfilledRequisitionsServiceMock: RequisitionsCoroutineImplBase = mockService {
    onBlocking { getRequisition(any()) }
      .thenReturn(requisition { state = Requisition.State.UNFULFILLED })
  }
  private val terminalRequisitionsServiceMock: RequisitionsCoroutineImplBase = mockService {
    onBlocking { getRequisition(any()) }
      .thenReturn(requisition { state = Requisition.State.WITHDRAWN })
  }

  @get:Rule
  val unfulfilledGrpcTestServerRule = GrpcTestServerRule {
    addService(unfulfilledRequisitionsServiceMock)
  }

  @get:Rule
  val terminalGrpcTestServerRule = GrpcTestServerRule {
    addService(terminalRequisitionsServiceMock)
  }

  private val unfulfilledRequisitionsStub: RequisitionsCoroutineStub by lazy {
    RequisitionsCoroutineStub(unfulfilledGrpcTestServerRule.channel)
  }
  private val terminalRequisitionsStub: RequisitionsCoroutineStub by lazy {
    RequisitionsCoroutineStub(terminalGrpcTestServerRule.channel)
  }

  @Test
  fun `fulfillRequisition calls stub with correct parameters`() = runBlocking {
    val requisitionNonce = Random.Default.nextLong()
    val sampledFrequencyVector = frequencyVector { data += listOf(4, 5, 6) }
    val requisition = TRUSTEE_REQUISITION.copy { this.nonce = requisitionNonce }
    val requisitionsThrottler = RecordingThrottler()
    val fulfiller =
      TrusTeeMeasurementFulfiller(
        requisition = requisition,
        requisitionNonce = requisitionNonce,
        sampledFrequencyVector = sampledFrequencyVector,
        requisitionFulfillmentStubMap =
          mapOf(
            "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
          ),
        requisitionsStub = unfulfilledRequisitionsStub,
        requisitionsThrottler = requisitionsThrottler,
        encryptionParams = null,
      )
    fulfiller.fulfillRequisition()
    assertThat(requisitionsThrottler.invocationCount).isEqualTo(1)
    val fulfilledRequisitions =
      requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
    assertThat(fulfilledRequisitions).hasSize(2)
    ProtoTruth.assertThat(fulfilledRequisitions[0])
      .comparingExpectedFieldsOnly()
      .isEqualTo(
        fulfillRequisitionRequest {
          header =
            FulfillRequisitionRequestKt.header {
              name = requisition.name
              nonce = requisitionNonce
            }
        }
      )
    assertThat(fulfilledRequisitions[0].header.hasTrusTee()).isTrue()
    assertThat(fulfilledRequisitions[1].bodyChunk.data).isNotEmpty()
  }

  @Test
  fun `fulfillRequisition sends a TrusTeeV2 header and runs callback once after the reply`() =
    runBlocking {
      val requisitionNonce = Random.Default.nextLong()
      val sampledFrequencyVector = byteArrayOf(4, 5, 6)
      val requisition = TRUSTEE_V2_REQUISITION.copy { this.nonce = requisitionNonce }
      val readyToReply = CompletableDeferred<Unit>()
      val releaseReply = CompletableDeferred<Unit>()
      requisitionFulfillmentMock.beforeReply = {
        readyToReply.complete(Unit)
        releaseReply.await()
      }
      var callbacks = 0
      val fulfiller =
        TrusTeeMeasurementFulfiller(
          requisition = requisition,
          requisitionNonce = requisitionNonce,
          sampledFrequencyVector = sampledFrequencyVector,
          requisitionFulfillmentStubMap =
            mapOf(
              "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
            ),
          requisitionsStub = unfulfilledRequisitionsStub,
          requisitionsThrottler = RecordingThrottler(),
          encryptionParams = null,
          onFulfilled = { callbacks++ },
        )

      withTimeout(10_000) {
        val fulfillment = async { fulfiller.fulfillRequisition() }
        readyToReply.await()
        assertThat(callbacks).isEqualTo(0)
        releaseReply.complete(Unit)
        fulfillment.await()
      }
      assertThat(callbacks).isEqualTo(1)

      val fulfilledRequisitions =
        requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
      assertThat(fulfilledRequisitions).hasSize(2)
      val header = fulfilledRequisitions[0].header
      assertThat(header.hasTrusTeeV2()).isTrue()
      assertThat(header.hasTrusTee()).isFalse()
      assertThat(header.trusTeeV2.hasFulfillmentDetails()).isFalse()
      assertThat(fulfilledRequisitions[1].bodyChunk.data).isNotEmpty()
    }

  @Test
  fun `fulfillRequisition throws on RPC failure without running the callback`() {
    runBlocking {
      val requisitionNonce = Random.Default.nextLong()
      val sampledFrequencyVector = byteArrayOf(4, 5, 6)
      val stubWithError: RequisitionFulfillmentCoroutineStub = mock()

      whenever(stubWithError.fulfillRequisition(any(), any())).thenAnswer {
        throw StatusException(Status.INTERNAL)
      }

      val requisition = TRUSTEE_V2_REQUISITION.copy { this.nonce = requisitionNonce }
      var callbacks = 0
      val fulfiller =
        TrusTeeMeasurementFulfiller(
          requisition = requisition,
          requisitionNonce = requisitionNonce,
          sampledFrequencyVector = sampledFrequencyVector,
          requisitionFulfillmentStubMap = mapOf("duchies/worker1" to stubWithError),
          requisitionsStub = unfulfilledRequisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          encryptionParams = null,
          onFulfilled = { callbacks++ },
        )
      val error = assertFailsWith<StatusException> { fulfiller.fulfillRequisition() }
      assertThat(error.status.code).isEqualTo(Status.Code.INTERNAL)
      assertThat(callbacks).isEqualTo(0)
    }
  }

  @Test
  fun `fulfillRequisition does not run the callback for an already fulfilled requisition`() =
    runBlocking {
      whenever(terminalRequisitionsServiceMock.getRequisition(any()))
        .thenReturn(requisition { state = Requisition.State.FULFILLED })
      var callbacks = 0
      val fulfiller =
        TrusTeeMeasurementFulfiller(
          requisition = TRUSTEE_V2_REQUISITION,
          requisitionNonce = NONCE,
          sampledFrequencyVector = byteArrayOf(4, 5, 6),
          requisitionFulfillmentStubMap =
            mapOf(
              "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
            ),
          requisitionsStub = terminalRequisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          encryptionParams = null,
          onFulfilled = { callbacks++ },
        )

      fulfiller.fulfillRequisition()

      assertThat(requisitionFulfillmentMock.fullfillRequisitionInvocations).isEmpty()
      assertThat(callbacks).isEqualTo(0)
    }

  @Test
  fun `fulfillRequisition does not throw on gRPC error for terminal state requisitions`() {
    runBlocking {
      val requisitionNonce = Random.Default.nextLong()
      val sampledFrequencyVector = frequencyVector { data += listOf(4, 5, 6) }
      val stubWithError: RequisitionFulfillmentCoroutineStub = mock()
      whenever(stubWithError.fulfillRequisition(any(), any())).thenAnswer {
        throw StatusException(Status.INTERNAL)
      }

      val requisition = TRUSTEE_REQUISITION.copy { this.nonce = requisitionNonce }
      val fulfiller =
        TrusTeeMeasurementFulfiller(
          requisition = requisition,
          requisitionNonce = requisitionNonce,
          sampledFrequencyVector = sampledFrequencyVector,
          requisitionFulfillmentStubMap = mapOf("duchies/worker1" to stubWithError),
          requisitionsStub = terminalRequisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          encryptionParams = null,
        )
      fulfiller.fulfillRequisition()
    }
  }

  @Test
  fun `fulfillRequisition with non-empty frequency vector with sufficient thresholds`() {
    runBlocking {
      val requisitionNonce = Random.Default.nextLong()
      val frequencyVectorBuilder =
        FrequencyVectorBuilder(
          measurementSpec = MEASUREMENT_SPEC,
          populationSpec = POPULATION_SPEC,
          overrideImpressionMaxFrequencyPerUser = null,
          strict = false,
        )
      listOf(4, 5, 6).forEach { frequencyVectorBuilder.increment(it) }
      val requisition = TRUSTEE_REQUISITION.copy { this.nonce = requisitionNonce }
      val fulfiller =
        TrusTeeMeasurementFulfiller.buildThresholded(
          requisition,
          requisitionNonce,
          MEASUREMENT_SPEC,
          POPULATION_SPEC,
          frequencyVectorBuilder,
          requisitionFulfillmentStubMap =
            mapOf(
              "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
            ),
          requisitionsStub = unfulfilledRequisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          resultMinimumThresholds = ResultMinimumThresholds(minImpressions = 1, minUsers = 1),
          protocolMinUsers = 0,
          protocolMinImpressions = 0,
          maxPopulation = null,
          encryptionParams = null,
        )
      fulfiller.fulfillRequisition()
      val fulfilledRequisitions =
        requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
      assertThat(fulfilledRequisitions).hasSize(2)
      ProtoTruth.assertThat(fulfilledRequisitions[0])
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          fulfillRequisitionRequest {
            header =
              FulfillRequisitionRequestKt.header {
                name = requisition.name
                nonce = requisitionNonce
              }
          }
        )
      assertThat(fulfilledRequisitions[0].header.hasTrusTee()).isTrue()
      val bodyData = fulfilledRequisitions[1].bodyChunk.data
      assertThat(bodyData.size()).isGreaterThan(0)
    }
  }

  @Test
  fun `fulfillRequisition with empty frequency vector with insufficient thresholds`() {
    runBlocking {
      val requisitionNonce = Random.Default.nextLong()
      val frequencyVectorBuilder =
        FrequencyVectorBuilder(
          measurementSpec = MEASUREMENT_SPEC,
          populationSpec = POPULATION_SPEC,
          overrideImpressionMaxFrequencyPerUser = null,
          strict = false,
        )
      listOf(4, 5, 6).forEach { frequencyVectorBuilder.increment(it) }
      val requisition = TRUSTEE_REQUISITION.copy { this.nonce = requisitionNonce }
      val fulfiller =
        TrusTeeMeasurementFulfiller.buildThresholded(
          requisition,
          requisitionNonce,
          MEASUREMENT_SPEC,
          POPULATION_SPEC,
          frequencyVectorBuilder,
          requisitionFulfillmentStubMap =
            mapOf(
              "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
            ),
          requisitionsStub = unfulfilledRequisitionsStub,
          requisitionsThrottler = FakeThrottler(),
          resultMinimumThresholds = ResultMinimumThresholds(minImpressions = 1000, minUsers = 1000),
          protocolMinUsers = 0,
          protocolMinImpressions = 0,
          maxPopulation = null,
          encryptionParams = null,
        )
      fulfiller.fulfillRequisition()
      val fulfilledRequisitions =
        requisitionFulfillmentMock.fullfillRequisitionInvocations.single().requests
      assertThat(fulfilledRequisitions).hasSize(2)
      ProtoTruth.assertThat(fulfilledRequisitions[0])
        .comparingExpectedFieldsOnly()
        .isEqualTo(
          fulfillRequisitionRequest {
            header =
              FulfillRequisitionRequestKt.header {
                name = requisition.name
                nonce = requisitionNonce
              }
          }
        )
      assertThat(fulfilledRequisitions[0].header.hasTrusTee()).isTrue()
      val bodyData = fulfilledRequisitions[1].bodyChunk.data
      assertThat(bodyData.size()).isEqualTo(EMPTY_FREQUENCY_VECTOR.dataCount)
    }
  }

  @Test
  fun `byte and proto constructors fulfill with identical requests for both versions`() =
    runBlocking {
      val bytes = byteArrayOf(0, 1, 127, 128.toByte(), 200.toByte(), 255.toByte())
      val vector = frequencyVector { data += bytes.map { it.toInt() and 0xFF } }
      for (requisition in listOf(TRUSTEE_REQUISITION, TRUSTEE_V2_REQUISITION)) {
        val stubs =
          mapOf(
            "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
          )
        TrusTeeMeasurementFulfiller(
            requisition,
            NONCE,
            vector,
            stubs,
            unfulfilledRequisitionsStub,
            FakeThrottler(),
            null,
          )
          .fulfillRequisition()
        val expected = requisitionFulfillmentMock.fullfillRequisitionInvocations.last().requests
        TrusTeeMeasurementFulfiller(
            requisition,
            NONCE,
            bytes,
            stubs,
            unfulfilledRequisitionsStub,
            FakeThrottler(),
            null,
            onFulfilled = null,
          )
          .fulfillRequisition()
        assertThat(requisitionFulfillmentMock.fullfillRequisitionInvocations.last().requests)
          .isEqualTo(expected)
      }
    }

  @Test
  fun `byte threshold factory preserves or suppresses the contribution without changing input`() =
    runBlocking {
      val bytes = byteArrayOf(0, 1, 2, 3)
      for (minimum in listOf(1, 1000)) {
        TrusTeeMeasurementFulfiller.buildThresholded(
            TRUSTEE_REQUISITION,
            NONCE,
            MEASUREMENT_SPEC,
            bytes,
            mapOf(
              "duchies/worker1" to RequisitionFulfillmentCoroutineStub(grpcTestServerRule.channel)
            ),
            unfulfilledRequisitionsStub,
            FakeThrottler(),
            ResultMinimumThresholds(minUsers = minimum, minImpressions = minimum),
            0,
            0,
            null,
            null,
          )
          .fulfillRequisition()
        val requests = requisitionFulfillmentMock.fullfillRequisitionInvocations.last().requests
        val actual = requests.single { it.hasBodyChunk() }.bodyChunk.data.toByteArray()
        assertThat(actual).isEqualTo(if (minimum == 1) bytes else ByteArray(bytes.size))
        assertThat(bytes).isEqualTo(byteArrayOf(0, 1, 2, 3))
      }
    }

  companion object {
    private val SECRET_FILES_PATH: Path =
      checkNotNull(
        getRuntimePath(
          Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
        )
      )
    private val POPULATION_SPEC = populationSpec {
      subpopulations +=
        PopulationSpecKt.subPopulation {
          vidRanges +=
            PopulationSpecKt.vidRange {
              startVid = 1
              endVidInclusive = 1000
            }
        }
    }
    private val NONCE = SecureRandom.getInstance("SHA1PRNG").nextLong()
    private val MC_PUBLIC_KEY: EncryptionPublicKey =
      loadPublicKey(SECRET_FILES_PATH.resolve("mc_enc_public.tink").toFile())
        .toEncryptionPublicKey()

    private val OUTPUT_DP_PARAMS = differentialPrivacyParams {
      epsilon = 1.0
      delta = 1E-12
    }
    private val MEASUREMENT_SPEC = measurementSpec {
      measurementPublicKey = MC_PUBLIC_KEY.pack()
      reachAndFrequency = reachAndFrequency {
        reachPrivacyParams = OUTPUT_DP_PARAMS
        frequencyPrivacyParams = OUTPUT_DP_PARAMS
        maximumFrequency = 10
      }
      vidSamplingInterval = vidSamplingInterval {
        start = 0.0f
        width = 1.0f
      }
      nonceHashes += Hashing.hashSha256(NONCE)
      modelLine = "some-model-line"
    }
  }

  private val EMPTY_FREQUENCY_VECTOR: FrequencyVector =
    FrequencyVectorBuilder(
        measurementSpec = MEASUREMENT_SPEC,
        populationSpec = POPULATION_SPEC,
        overrideImpressionMaxFrequencyPerUser = null,
        strict = false,
      )
      .build()
}
