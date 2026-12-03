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

import com.google.protobuf.Message
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.kotlin.AbstractCoroutineStub
import java.util.logging.Logger
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/**
 * Calls a batch method, halving batches on identified request/response size errors.
 *
 * Successful reduced sizes are retained for subsequent batches in this flow. Retries pause briefly
 * and wait for connection readiness under the caller's existing RPC deadline; this helper never
 * extends that deadline or increases the message limit.
 *
 * An oversized request can reset its stream before gRPC delivers RESOURCE_EXHAUSTED. Even the first
 * failure can therefore be CANCELLED, UNAVAILABLE, or INTERNAL with Netty's GOAWAY transport
 * description. Requiring an earlier size error could leave the same oversized batch failing on
 * every retry. These ambiguous transport failures instead fall back to [minBatchSize] for the
 * remaining items, without claiming that the failure was caused by size. This deliberately also
 * retries unrelated RPC cancellations or outages and can make extra calls. [onBatchSizeReduced]
 * reports identified size errors only, not this ambiguous transport fallback.
 *
 * Use this helper only for reads or mutations that are safe to replay. A create may have committed
 * before its response was lost, so [batch] must reuse the original payloads and idempotency request
 * IDs. Reporting's measurement reads and request-ID-backed creates satisfy this requirement.
 *
 * Caller coroutine cancellation is propagated, even when gRPC reports it as CANCELLED. An active
 * caller can still receive a server-side CANCELLED status; the fallback above intentionally retries
 * that ambiguous status. Other errors and failures at [minBatchSize] are rethrown. Successful
 * batches are emitted once, and a minimum-size failure stops the operation without skipping an
 * item.
 *
 * [onBatchSucceeded] runs after an acknowledged RPC and before Flow checks cancellation at
 * emission. A caller that must save acknowledged mutation results can protect that callback with
 * its own bounded cancellation handling. The callback is outside RPC retry handling: its failure
 * never replays a successful mutation.
 */
fun <I, R : Message, S : AbstractCoroutineStub<S>> S.batchResourcesWithAdaptiveBatchSize(
  items: List<I>,
  startingBatchSize: Int,
  minBatchSize: Int = 1,
  onBatchSizeReduced: (oldSize: Int, newSize: Int) -> Unit = { _, _ -> },
  onBatchSucceeded: suspend (resources: List<R>) -> Unit = {},
  batch: suspend S.(items: List<I>) -> List<R>,
): Flow<List<R>> {
  require(startingBatchSize >= minBatchSize) {
    "startingBatchSize ($startingBatchSize) must be >= minBatchSize ($minBatchSize)"
  }
  require(minBatchSize >= 1) { "minBatchSize must be at least 1" }
  val stub = this
  return flow {
    var offset = 0
    var batchSize = startingBatchSize
    var sizeReduced = false
    var pauseBeforeRetry = false
    while (offset < items.size) {
      val remaining = items.size - offset
      var requestSize = minOf(batchSize, remaining)
      val result =
        try {
          AdaptiveRequestSize.call(
            startingSize = minOf(batchSize, remaining),
            minimumSize = minOf(minBatchSize, remaining),
            shouldReduceSize = BatchSizeErrors::isMessageSizeError,
            onSizeReduced = { oldSize, newSize ->
              sizeReduced = true
              pauseBeforeRetry = true
              onBatchSizeReduced(oldSize, newSize)
            },
          ) { size ->
            requestSize = size
            if (pauseBeforeRetry) {
              delay(100)
              pauseBeforeRetry = false
            }
            batch(
              if (sizeReduced) stub.withWaitForReady() else stub,
              items.subList(offset, offset + size),
            )
          }
        } catch (e: StatusException) {
          // Do not mistake caller cancellation for a recoverable stream reset.
          coroutineContext.ensureActive()
          // Netty can lose the size status while closing the connection. Only its transport
          // prefix makes INTERNAL eligible for fallback; application INTERNAL errors still fail.
          val transportFailure =
            e.status.code == Status.Code.CANCELLED ||
              e.status.code == Status.Code.UNAVAILABLE ||
              (e.status.code == Status.Code.INTERNAL &&
                e.status.description?.startsWith("Connection closed after GOAWAY.") == true)
          if (!transportFailure || requestSize <= minBatchSize) {
            throw e
          }
          // The first size status may be lost, so no preceding RESOURCE_EXHAUSTED is required.
          // Status alone cannot distinguish that reset from an ordinary cancellation or outage.
          // Prefer bounded exact replay over a batch that could otherwise fail on every retry:
          // retain the original pending items, fall back once, and stop if minimum-size calls fail.
          logger.info(
            "Falling back from batch of $requestSize to $minBatchSize after transport ${e.status.code}"
          )
          batchSize = minBatchSize
          sizeReduced = true
          pauseBeforeRetry = true
          continue
        }
      onBatchSucceeded(result.response)
      emit(result.response)
      offset += result.requestSize
      batchSize = result.requestSize
    }
  }
}

private val logger = Logger.getLogger("BatchResources")
