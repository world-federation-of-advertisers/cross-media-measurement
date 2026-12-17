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

package org.wfanet.measurement.integration.testing

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.UnknownFieldSet
import io.grpc.Status
import io.grpc.StatusException
import kotlin.test.assertFailsWith
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.junit.Rule
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.doSuspendableAnswer
import org.mockito.kotlin.mock
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProviderKt
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.GetDataProviderRequest
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.api.v2alpha.ReplaceDataProviderCapabilitiesRequest
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.dataProvider
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule

class ReportProtocolTestContextTest {
  private val original =
    DataProviderKt.capabilities {
        honestMajorityShareShuffleSupported = true
        trusTeeSupported = true
        trusTeeV2Supported = true
        noiseMechanismDeterministicTruncatedLaplaceSupported = true
      }
      .toBuilder()
      .setUnknownFields(
        UnknownFieldSet.newBuilder()
          .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(7).build())
          .build()
      )
      .build()
  private val values = (1..3).associate { "dataProviders/edp$it" to original }.toMutableMap()
  private val writes = mutableListOf<ReplaceDataProviderCapabilitiesRequest>()
  private var beforeWrite: (ReplaceDataProviderCapabilitiesRequest) -> Unit = {}
  private var afterWrite: (ReplaceDataProviderCapabilitiesRequest) -> Unit = {}
  private var beforeRead: (GetDataProviderRequest) -> Unit = {}

  @get:Rule
  val server = GrpcTestServerRule {
    addService(
      object : DataProvidersCoroutineImplBase(Dispatchers.Unconfined) {
        override suspend fun getDataProvider(request: GetDataProviderRequest): DataProvider {
          beforeRead(request)
          return dataProvider {
            name = request.name
            capabilities = values.getValue(request.name)
          }
        }

        override suspend fun replaceDataProviderCapabilities(
          request: ReplaceDataProviderCapabilitiesRequest
        ): DataProvider {
          writes += request
          beforeWrite(request)
          values[request.name] = request.capabilities
          afterWrite(request)
          return dataProvider {
            name = request.name
            capabilities = values.getValue(request.name)
          }
        }
      }
    )
  }

  private fun context() =
    ReportProtocolTestContext(
      values.keys.associateWith { DataProvidersCoroutineStub(server.channel) }
    )

  @Test
  fun `HMSS disables TrusTEE on every participant and restores all fields`() = runTest {
    val result =
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) {
        for (value in values.values) {
          assertThat(value)
            .isEqualTo(
              original.copy {
                trusTeeSupported = false
                trusTeeV2Supported = false
              }
            )
        }
        42
      }
    assertThat(result).isEqualTo(42)
    assertThat(values.values).containsExactly(original, original, original)
    assertThat(writes).hasSize(6)
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  @Test
  fun `slow restoration still restores every participant`() = runTest {
    var restoring = false
    val clients =
      values.keys.associateWith { name ->
        mock<DataProvidersCoroutineStub> {
          onBlocking { getDataProvider(any(), any()) } doSuspendableAnswer
            {
              if (restoring) delay(19.seconds)
              dataProvider {
                this.name = name
                capabilities = values.getValue(name)
              }
            }
          onBlocking { replaceDataProviderCapabilities(any(), any()) } doSuspendableAnswer
            { invocation ->
              if (restoring) delay(19.seconds)
              val request = invocation.getArgument<ReplaceDataProviderCapabilitiesRequest>(0)
              values[name] = request.capabilities
              dataProvider {
                this.name = name
                capabilities = values.getValue(name)
              }
            }
        }
      }
    ReportProtocolTestContext(clients).run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) {
      restoring = true
    }
    assertThat(testScheduler.currentTime).isEqualTo(114_000L)
    assertThat(values.values).containsExactly(original, original, original)
  }

  @Test
  fun `TrusTEE v2 leaves capabilities unchanged`() = runTest {
    val result = context().run(ProtocolCase.TRUS_TEE_V2) { 42 }
    assertThat(result).isEqualTo(42)
    assertThat(values.values).containsExactly(original, original, original)
    assertThat(writes).isEmpty()
  }

  @Test
  fun `TrusTEE leaves capabilities unchanged`() = runTest {
    context().run(ProtocolCase.TRUS_TEE) {
      assertThat(values.values).containsExactly(original, original, original)
    }
    assertThat(writes).isEmpty()
  }

  @Test
  fun `unsupported participant prevents all updates`() = runTest {
    values["dataProviders/edp3"] = original.copy { honestMajorityShareShuffleSupported = false }
    assertFailsWith<IllegalStateException> {
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { error("must not run") }
    }
    assertThat(writes).isEmpty()
  }

  @Test
  fun `report failure is retained after restoration`() = runTest {
    val failure = IllegalStateException("report failed")
    val actual =
      assertFailsWith<IllegalStateException> {
        context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { throw failure }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(values.values).containsExactly(original, original, original)
  }

  @Test
  fun `cancellation restores capabilities`() = runTest {
    val ready = CompletableDeferred<Unit>()
    val job = launch {
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) {
        ready.complete(Unit)
        awaitCancellation()
      }
    }
    ready.await()
    job.cancelAndJoin()
    assertThat(values.values).containsExactly(original, original, original)
  }

  @Test
  fun `lost setup acknowledgement restores committed updates`() = runTest {
    afterWrite = { if (writes.size == 2) throw Status.UNAVAILABLE.asException() }
    assertFailsWith<StatusException> {
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { error("must not run") }
    }
    assertThat(values.values).containsExactly(original, original, original)
    assertThat(writes.map { it.name })
      .containsExactly(
        "dataProviders/edp1",
        "dataProviders/edp2",
        "dataProviders/edp2",
        "dataProviders/edp1",
      )
      .inOrder()
  }

  @Test
  fun `concurrent capability change is preserved while other participants restore`() = runTest {
    val ownerUpdate = original.copy { honestMajorityShareShuffleSupported = false }
    assertFailsWith<IllegalStateException> {
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) {
        values["dataProviders/edp1"] = ownerUpdate
      }
    }
    assertThat(values["dataProviders/edp1"]).isEqualTo(ownerUpdate)
    assertThat(values["dataProviders/edp2"]).isEqualTo(original)
    assertThat(values["dataProviders/edp3"]).isEqualTo(original)
  }

  @Test
  fun `lost restoration acknowledgement is confirmed without masking report failure`() = runTest {
    val reportFailure = IllegalStateException("report failed")
    afterWrite = { if (writes.size == 4) throw Status.UNAVAILABLE.asException() }
    val actual =
      assertFailsWith<IllegalStateException> {
        context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { throw reportFailure }
      }
    assertThat(actual).isSameInstanceAs(reportFailure)
    assertThat(actual.suppressedExceptions).isEmpty()
    assertThat(writes).hasSize(6)
    assertThat(values.values).containsExactly(original, original, original)
  }

  @Test
  fun `transient restore write failure before commit is retried`() = runTest {
    beforeWrite = { if (writes.size == 4) throw Status.UNAVAILABLE.asException() }
    context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) {}
    assertThat(values.values).containsExactly(original, original, original)
    assertThat(writes).hasSize(7)
    assertThat(writes.filter { it.capabilities == original }.map { it.name })
      .containsExactly(
        "dataProviders/edp3",
        "dataProviders/edp3",
        "dataProviders/edp2",
        "dataProviders/edp1",
      )
      .inOrder()
  }

  @Test
  fun `transient restore read failure is retried`() = runTest {
    var restoring = false
    var restoreReads = 0
    beforeRead = {
      if (restoring && it.name.endsWith("edp3") && restoreReads++ == 0) {
        throw Status.UNAVAILABLE.asException()
      }
    }
    context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { restoring = true }
    assertThat(restoreReads).isEqualTo(2)
    assertThat(values.values).containsExactly(original, original, original)
    assertThat(writes).hasSize(6)
  }

  @Test
  fun `permanent restore failure preserves report failure and restores other participants`() =
    runTest {
      val reportFailure = IllegalStateException("report failed")
      beforeWrite = { if (writes.size == 4) throw Status.PERMISSION_DENIED.asException() }
      val actual =
        assertFailsWith<IllegalStateException> {
          context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { throw reportFailure }
        }
      assertThat(actual).isSameInstanceAs(reportFailure)
      assertThat(actual.suppressedExceptions).hasSize(1)
      assertThat(writes).hasSize(6)
      assertThat(values["dataProviders/edp1"]).isEqualTo(original)
      assertThat(values["dataProviders/edp2"]).isEqualTo(original)
      assertThat(values["dataProviders/edp3"]?.trusTeeSupported).isFalse()
    }

  @OptIn(ExperimentalCoroutinesApi::class)
  @Test
  fun `persistent restore failures cannot consume the other participants budget`() = runTest {
    var restoring = false
    var failedReads = 0
    val clients =
      values.keys.associateWith { name ->
        mock<DataProvidersCoroutineStub> {
          onBlocking { getDataProvider(any(), any()) } doSuspendableAnswer
            {
              if (restoring && name.endsWith("edp3")) {
                failedReads++
                delay(20.seconds)
                throw Status.UNAVAILABLE.asException()
              }
              dataProvider {
                this.name = name
                capabilities = values.getValue(name)
              }
            }
          onBlocking { replaceDataProviderCapabilities(any(), any()) } doSuspendableAnswer
            { invocation ->
              val request = invocation.getArgument<ReplaceDataProviderCapabilitiesRequest>(0)
              values[name] = request.capabilities
              dataProvider {
                this.name = name
                capabilities = values.getValue(name)
              }
            }
        }
      }
    assertFailsWith<IllegalStateException> {
      ReportProtocolTestContext(clients).run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) {
        restoring = true
      }
    }
    assertThat(failedReads).isEqualTo(3)
    assertThat(testScheduler.currentTime).isAtMost(60_000L)
    assertThat(values["dataProviders/edp1"]).isEqualTo(original)
    assertThat(values["dataProviders/edp2"]).isEqualTo(original)
    assertThat(values["dataProviders/edp3"]?.trusTeeSupported).isFalse()
  }

  @Test
  fun `ignored capability change prevents report creation`() = runTest {
    afterWrite = { values[it.name] = original }
    assertFailsWith<IllegalStateException> {
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { error("must not run") }
    }
    assertThat(writes).hasSize(1)
    assertThat(values.values).containsExactly(original, original, original)
  }

  @Test
  fun `snapshot read failure leaves capabilities unchanged`() = runTest {
    beforeRead = { if (it.name.endsWith("edp2")) throw Status.UNAVAILABLE.asException() }
    assertFailsWith<StatusException> {
      context().run(ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE) { error("must not run") }
    }
    assertThat(writes).isEmpty()
    assertThat(values.values).containsExactly(original, original, original)
  }
}
