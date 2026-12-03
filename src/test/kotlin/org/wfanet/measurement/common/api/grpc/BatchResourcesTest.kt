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
import com.google.protobuf.StringValue
import com.google.rpc.ErrorInfo
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.MethodDescriptor
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.kotlin.AbstractCoroutineStub
import kotlin.coroutines.coroutineContext
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo

@RunWith(JUnit4::class)
class BatchResourcesTest {
  @Test
  fun `batches return every resource in input order`() = runTest {
    val calls = mutableListOf<List<Int>>()
    val results =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize((1..7).toList(), startingBatchSize = 3) { items ->
          calls += items.toList()
          items.map { StringValue.of(it.toString()) }
        }
        .toList()
    assertThat(calls).containsExactly(listOf(1, 2, 3), listOf(4, 5, 6), listOf(7)).inOrder()
    assertThat(results.flatten().map { it.value })
      .containsExactlyElementsIn((1..7).map { it.toString() })
      .inOrder()
  }

  @Test
  fun `successful callback runs before cancellation at response emission`() {
    val responses = listOf(StringValue.of("1"), StringValue.of("2"))
    val saved = mutableListOf<StringValue>()
    val calls = mutableListOf<List<Int>>()
    assertFailsWith<CancellationException> {
      runTest {
        FakeStub()
          .batchResourcesWithAdaptiveBatchSize(
            items = listOf(1, 2, 3),
            startingBatchSize = 2,
            onBatchSucceeded = { resources -> withContext(NonCancellable) { saved += resources } },
          ) { items ->
            calls += items.toList()
            currentCoroutineContext().cancel()
            responses
          }
          .toList()
      }
    }
    assertThat(saved).containsExactlyElementsIn(responses).inOrder()
    assertThat(calls).containsExactly(listOf(1, 2))
  }

  @Test
  fun `successful callback failures never retry an acknowledged RPC`() {
    for (failure in listOf(oversized(), Status.UNAVAILABLE.asException(), goaway().asException())) {
      val calls = mutableListOf<List<Int>>()
      val actual =
        assertFailsWith<StatusException> {
          runTest {
            FakeStub()
              .batchResourcesWithAdaptiveBatchSize(
                items = listOf(1, 2, 3, 4),
                startingBatchSize = 2,
                onBatchSucceeded = { _: List<StringValue> -> throw failure },
              ) { items ->
                calls += items.toList()
                items.map { StringValue.of(it.toString()) }
              }
              .toList()
          }
        }
      assertThat(actual).isSameInstanceAs(failure)
      assertThat(calls).containsExactly(listOf(1, 2))
    }
  }

  @Test
  fun `oversized batches halve and retain the successful size`() = runTest {
    val items = (1..10).map { StringValue.of(it.toString()) }
    val sizes = mutableListOf<Int>()
    val reductions = mutableListOf<Pair<Int, Int>>()
    val results =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize(
          items,
          startingBatchSize = 8,
          onBatchSizeReduced = { old, new -> reductions += old to new },
        ) { batch ->
          sizes += batch.size
          batch.forEach { assertThat(it).isSameInstanceAs(items[it.value.toInt() - 1]) }
          if (batch.size > 2) throw oversized()
          batch
        }
        .toList()
    assertThat(sizes).containsExactly(8, 4, 2, 2, 2, 2, 2).inOrder()
    assertThat(reductions).containsExactly(8 to 4, 4 to 2).inOrder()
    assertThat(results.flatten()).containsExactlyElementsIn(items).inOrder()
  }

  @Test
  fun `failure in a later batch does not replay successful items`() = runTest {
    val calls = mutableListOf<List<Int>>()
    val results =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize((1..6).toList(), startingBatchSize = 3) { items ->
          calls += items.toList()
          if (items.first() == 4 && items.size > 1) throw oversized()
          items.map { StringValue.of(it.toString()) }
        }
        .toList()
    assertThat(calls)
      .containsExactly(listOf(1, 2, 3), listOf(4, 5, 6), listOf(4), listOf(5), listOf(6))
      .inOrder()
    assertThat(results.flatten().map { it.value })
      .containsExactlyElementsIn((1..6).map { it.toString() })
      .inOrder()
  }

  @Test
  fun `a size retry retains the caller deadline and waits for connection readiness`() = runTest {
    val stub = FakeStub().withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
    val deadlines = mutableListOf<io.grpc.Deadline?>()
    val readiness = mutableListOf<Boolean>()
    stub
      .batchResourcesWithAdaptiveBatchSize(listOf(1, 2), startingBatchSize = 2) { items ->
        deadlines += callOptions.deadline
        readiness += callOptions.isWaitForReady
        if (items.size > 1) throw oversized()
        items.map { StringValue.of(it.toString()) }
      }
      .toList()
    assertThat(deadlines)
      .containsExactly(
        stub.callOptions.deadline,
        stub.callOptions.deadline,
        stub.callOptions.deadline,
      )
      .inOrder()
    assertThat(readiness).containsExactly(false, true, true).inOrder()
  }

  @Test
  fun `non-size failure after a reduction is propagated unchanged`() {
    val failure = Status.UNAVAILABLE.asException()
    val sizes = mutableListOf<Int>()
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              listOf(1, 2),
              startingBatchSize = 2,
            ) { items ->
              sizes += items.size
              if (items.size > 1) throw oversized()
              throw failure
            }
            .toList()
        }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(sizes).containsExactly(2, 1).inOrder()
  }

  @Test
  fun `empty input makes no calls`() = runTest {
    val result =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
          emptyList(),
          startingBatchSize = 8,
        ) {
          error("Unexpected call")
        }
        .toList()
    assertThat(result).isEmpty()
  }

  @Test
  fun `public size errors halve batches without parsing the public description`() = runTest {
    val publicFailure = BatchSizeErrors.asPublicException(Status.RESOURCE_EXHAUSTED.asException())
    val sizes = mutableListOf<Int>()
    val results =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize(listOf(1, 2, 3, 4), startingBatchSize = 4) { items ->
          sizes += items.size
          if (items.size > 2) {
            throw StatusException(publicFailure.status, publicFailure.trailers)
          }
          items.map { StringValue.of(it.toString()) }
        }
        .toList()
    assertThat(sizes).containsExactly(4, 2, 2).inOrder()
    assertThat(results.flatten().map { it.value }).containsExactly("1", "2", "3", "4").inOrder()
  }

  @Test
  fun `public size error for one resource terminates retries`() {
    val publicFailure = BatchSizeErrors.asPublicException(Status.RESOURCE_EXHAUSTED.asException())
    val failure = StatusException(publicFailure.status, publicFailure.trailers)
    val sizes = mutableListOf<Int>()
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              listOf(1, 2),
              startingBatchSize = 2,
            ) {
              sizes += it.size
              throw failure
            }
            .toList()
        }
      }
    assertThat(sizes).containsExactly(2, 1).inOrder()
    assertThat(actual).isSameInstanceAs(failure)
  }

  @Test
  fun `wrong domain reason or status does not trigger size retries`() {
    val cases =
      listOf(
        Triple(Status.RESOURCE_EXHAUSTED, "other.example", BatchSizeErrors.REASON),
        Triple(Status.RESOURCE_EXHAUSTED, BatchSizeErrors.DOMAIN, "QUOTA_EXCEEDED"),
        Triple(Status.INVALID_ARGUMENT, BatchSizeErrors.DOMAIN, BatchSizeErrors.REASON),
      )
    for ((status, domain, reason) in cases) {
      val publicFailure =
        status
          .withDescription("gRPC message exceeds maximum size 4194304: 6000000")
          .asRuntimeException(ErrorInfo.newBuilder().setDomain(domain).setReason(reason).build())
      val failure = StatusException(publicFailure.status, publicFailure.trailers)
      var calls = 0
      val actual =
        assertFailsWith<StatusException> {
          runTest {
            FakeStub()
              .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
                listOf(1, 2),
                startingBatchSize = 2,
              ) {
                calls++
                throw failure
              }
              .toList()
          }
        }
      assertThat(actual).isSameInstanceAs(failure)
      assertThat(calls).isEqualTo(1)
    }
  }

  @Test
  fun `public size error contains only the stable public reason`() {
    val internal =
      Status.RESOURCE_EXHAUSTED.withDescription("Internal storage secret")
        .asRuntimeException(
          ErrorInfo.newBuilder()
            .setDomain("internal.example")
            .setReason("INTERNAL_SIZE")
            .putMetadata("private", "secret")
            .build()
        )
    val result =
      BatchSizeErrors.asPublicException(StatusException(internal.status, internal.trailers))
    assertThat(result.status.code).isEqualTo(Status.Code.RESOURCE_EXHAUSTED)
    assertThat(result.status.description)
      .isEqualTo("Batch request or response is too large. Retry with fewer resources.")
    assertThat(result.errorInfo?.domain).isEqualTo(BatchSizeErrors.DOMAIN)
    assertThat(result.errorInfo?.reason).isEqualTo(BatchSizeErrors.REASON)
    assertThat(result.errorInfo?.metadataMap).isEmpty()
  }

  @Test
  fun `quota exhaustion is rethrown without retrying`() {
    val failure = Status.RESOURCE_EXHAUSTED.withDescription("Rate limit exceeded").asException()
    var calls = 0
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              listOf(1, 2),
              startingBatchSize = 2,
            ) {
              calls++
              throw failure
            }
            .toList()
        }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `unclassified resource exhaustion is rethrown without retrying`() {
    var calls = 0
    assertFailsWith<StatusException> {
      runTest {
        FakeStub()
          .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
            listOf(1, 2),
            startingBatchSize = 2,
          ) {
            calls++
            throw Status.RESOURCE_EXHAUSTED.asException()
          }
          .toList()
      }
    }
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `non-transport status is rethrown without retrying`() {
    var calls = 0
    val failure = Status.INVALID_ARGUMENT.asException()
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              listOf(1, 2),
              startingBatchSize = 2,
            ) {
              calls++
              throw failure
            }
            .toList()
        }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `a single oversized resource terminates retries`() {
    val sizes = mutableListOf<Int>()
    val failure = oversized()
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              listOf(1, 2),
              startingBatchSize = 2,
            ) {
              sizes += it.size
              throw failure
            }
            .toList()
        }
      }
    assertThat(sizes).containsExactly(2, 1).inOrder()
    assertThat(actual).isSameInstanceAs(failure)
  }

  @Test
  fun `decompressed size failures also halve batches`() = runTest {
    val sizes = mutableListOf<Int>()
    val results =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize(listOf(1, 2), startingBatchSize = 2) { items ->
          sizes += items.size
          if (items.size > 1) {
            throw Status.RESOURCE_EXHAUSTED.withDescription(
                "Decompressed gRPC message exceeds maximum size 4194304"
              )
              .asException()
          }
          items.map { StringValue.of(it.toString()) }
        }
        .toList()
    assertThat(sizes).containsExactly(2, 1, 1).inOrder()
    assertThat(results.flatten().map { it.value }).containsExactly("1", "2").inOrder()
  }

  @Test
  fun `minimum batch size bounds reductions`() {
    val sizes = mutableListOf<Int>()
    assertFailsWith<StatusException> {
      runTest {
        FakeStub()
          .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
            (1..8).toList(),
            startingBatchSize = 8,
            minBatchSize = 3,
          ) {
            sizes += it.size
            throw oversized()
          }
          .toList()
      }
    }
    assertThat(sizes).containsExactly(8, 4, 3).inOrder()
  }

  @Test
  fun `cancellation is preserved without retrying`() {
    var calls = 0
    val failure = CancellationException("Cancelled")
    val actual =
      assertFailsWith<CancellationException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              listOf(1, 2),
              startingBatchSize = 2,
            ) {
              calls++
              throw failure
            }
            .toList()
        }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `invalid batch sizes are rejected`() {
    for ((starting, minimum) in listOf(0 to 1, 4 to 0, 2 to 3)) {
      assertFailsWith<IllegalArgumentException> {
        FakeStub().batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
          listOf(1),
          startingBatchSize = starting,
          minBatchSize = minimum,
        ) {
          error("Unexpected call")
        }
      }
    }
  }

  @Test
  fun `transport failures fall back to individual batches with unchanged items and deadline`() =
    runTest {
      for (failure in listOf(Status.CANCELLED, Status.UNAVAILABLE, goaway())) {
        val items = listOf(StringValue.of("one"), StringValue.of("two"))
        val stub = FakeStub().withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
        val sizes = mutableListOf<Int>()
        val readiness = mutableListOf<Boolean>()
        val results =
          stub
            .batchResourcesWithAdaptiveBatchSize(
              items,
              startingBatchSize = 2,
              onBatchSizeReduced = { _, _ -> error("Transport failure is not a size error") },
            ) { batch ->
              sizes += batch.size
              readiness += callOptions.isWaitForReady
              assertThat(callOptions.deadline).isSameInstanceAs(stub.callOptions.deadline)
              batch.forEach { item ->
                assertThat(item).isSameInstanceAs(items.single { it == item })
              }
              if (batch.size > 1) throw failure.asException()
              batch
            }
            .toList()
        assertThat(sizes).containsExactly(2, 1, 1).inOrder()
        assertThat(readiness).containsExactly(false, true, true).inOrder()
        assertThat(results.flatten()).containsExactlyElementsIn(items).inOrder()
      }
    }

  @Test
  fun `transport fallback after a size reduction skips completed items`() = runTest {
    val calls = mutableListOf<List<Int>>()
    val reductions = mutableListOf<Pair<Int, Int>>()
    val results =
      FakeStub()
        .batchResourcesWithAdaptiveBatchSize(
          (1..8).toList(),
          startingBatchSize = 4,
          onBatchSizeReduced = { old, new -> reductions += old to new },
        ) { batch ->
          calls += batch.toList()
          if (batch.first() == 5) {
            if (batch.size == 4) throw oversized()
            if (batch.size == 2) throw Status.CANCELLED.asException()
          }
          batch.map { StringValue.of(it.toString()) }
        }
        .toList()
    assertThat(calls)
      .containsExactly(
        listOf(1, 2, 3, 4),
        listOf(5, 6, 7, 8),
        listOf(5, 6),
        listOf(5),
        listOf(6),
        listOf(7),
        listOf(8),
      )
      .inOrder()
    assertThat(reductions).containsExactly(4 to 2)
    assertThat(results.flatten().map { it.value })
      .containsExactlyElementsIn((1..8).map { it.toString() })
      .inOrder()
  }

  @Test
  fun `transport failure at the minimum size terminates fallback`() {
    val failure = Status.CANCELLED.asException()
    val sizes = mutableListOf<Int>()
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
              (1..8).toList(),
              startingBatchSize = 4,
              minBatchSize = 2,
            ) {
              sizes += it.size
              throw failure
            }
            .toList()
        }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(sizes).containsExactly(4, 2).inOrder()
  }

  @Test
  fun `cancelled caller does not trigger transport fallback`() {
    var calls = 0
    assertFailsWith<CancellationException> {
      runTest {
        FakeStub()
          .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
            listOf(1, 2),
            startingBatchSize = 2,
          ) {
            calls++
            coroutineContext[Job]!!.cancel()
            throw Status.CANCELLED.asException()
          }
          .toList()
      }
    }
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `INTERNAL failures outside the GOAWAY transport prefix are not retried`() {
    for (status in
      listOf(
        Status.INTERNAL,
        Status.INTERNAL.withDescription("Connection closed after GOAWAYish"),
      )) {
      val failure = status.asException()
      val sizes = mutableListOf<Int>()
      val actual =
        assertFailsWith<StatusException> {
          runTest {
            FakeStub()
              .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
                listOf(1, 2, 3, 4),
                startingBatchSize = 4,
              ) { items ->
                sizes += items.size
                if (items.size == 4) throw oversized()
                throw failure
              }
              .toList()
          }
        }
      assertThat(actual).isSameInstanceAs(failure)
      assertThat(sizes).containsExactly(4, 2).inOrder()
    }
  }

  @Test
  fun `GOAWAY failure at minimum size preserves acknowledged items and stops the operation`() {
    val failure = goaway().asException()
    val calls = mutableListOf<List<Int>>()
    val acknowledged = mutableListOf<StringValue>()
    val actual =
      assertFailsWith<StatusException> {
        runTest {
          FakeStub()
            .batchResourcesWithAdaptiveBatchSize(
              (1..6).toList(),
              startingBatchSize = 3,
              onBatchSucceeded = { resources: List<StringValue> -> acknowledged += resources },
            ) { items ->
              calls += items.toList()
              if (items.first() == 4) throw failure
              items.map { StringValue.of(it.toString()) }
            }
            .toList()
        }
      }
    assertThat(actual).isSameInstanceAs(failure)
    assertThat(calls).containsExactly(listOf(1, 2, 3), listOf(4, 5, 6), listOf(4)).inOrder()
    assertThat(acknowledged.map { it.value }).containsExactly("1", "2", "3").inOrder()
  }

  @Test
  fun `cancelled caller does not retry an INTERNAL GOAWAY`() {
    var calls = 0
    assertFailsWith<CancellationException> {
      runTest {
        FakeStub()
          .batchResourcesWithAdaptiveBatchSize<Int, StringValue, FakeStub>(
            listOf(1, 2),
            startingBatchSize = 2,
          ) {
            calls++
            coroutineContext[Job]!!.cancel()
            throw goaway().asException()
          }
          .toList()
      }
    }
    assertThat(calls).isEqualTo(1)
  }

  private fun goaway(): Status =
    Status.INTERNAL.withDescription(
      "Connection closed after GOAWAY. HTTP/2 error code: INTERNAL_ERROR, " +
        "debug data: Stream 51 in unexpected state HALF_CLOSED_LOCAL"
    )

  private fun oversized(): StatusException =
    Status.RESOURCE_EXHAUSTED.withDescription("gRPC message exceeds maximum size 4194304: 11825848")
      .asException()

  private class FakeStub(
    channel: Channel = NoopChannel,
    callOptions: CallOptions = CallOptions.DEFAULT,
  ) : AbstractCoroutineStub<FakeStub>(channel, callOptions) {
    override fun build(channel: Channel, callOptions: CallOptions): FakeStub =
      FakeStub(channel, callOptions)
  }

  private object NoopChannel : Channel() {
    override fun <RequestT : Any, ResponseT : Any> newCall(
      methodDescriptor: MethodDescriptor<RequestT, ResponseT>,
      callOptions: CallOptions,
    ): ClientCall<RequestT, ResponseT> = throw UnsupportedOperationException()

    override fun authority(): String = "fake"
  }
}
