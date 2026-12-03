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
import io.grpc.kotlin.AbstractCoroutineStub
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/**
 * Calls a batch method, halving batches on identified request/response size errors.
 *
 * Reduced sizes are retained for subsequent batches. Size failures can close the connection, so
 * retries pause briefly and wait for readiness under the existing RPC deadline. Other errors and
 * failures at [minBatchSize] are rethrown. Calls may have committed before their response was
 * rejected: [batch] must replay the original items and request IDs without generating new payloads.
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
      val result =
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
          if (pauseBeforeRetry) {
            delay(100)
            pauseBeforeRetry = false
          }
          batch(
            if (sizeReduced) stub.withWaitForReady() else stub,
            items.subList(offset, offset + size),
          )
        }
      onBatchSucceeded(result.response)
      emit(result.response)
      offset += result.requestSize
      batchSize = result.requestSize
    }
  }
}
