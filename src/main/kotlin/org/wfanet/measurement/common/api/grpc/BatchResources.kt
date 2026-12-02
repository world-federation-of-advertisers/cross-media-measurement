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
 * Calls a batch method, halving batches on gRPC transport message-size errors.
 *
 * Reduced sizes are retained for subsequent batches. Size failures can close the connection, so
 * retries pause briefly and wait for readiness under the existing RPC deadline. A transport
 * cancellation or unavailability falls back to [minBatchSize] without classifying it as a size
 * error. Coroutine cancellation, other errors and failures at [minBatchSize] are rethrown. Calls
 * may have committed before their response was rejected: [batch] must replay the original items and
 * request IDs without generating new payloads.
 */
fun <I, R : Message, S : AbstractCoroutineStub<S>> S.batchResourcesWithAdaptiveBatchSize(
  items: List<I>,
  startingBatchSize: Int,
  minBatchSize: Int = 1,
  onBatchSizeReduced: (oldSize: Int, newSize: Int) -> Unit = { _, _ -> },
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
            shouldReduceSize = { e ->
              val description = e.status.description.orEmpty()
              e.status.code == Status.Code.RESOURCE_EXHAUSTED &&
                (description.startsWith("gRPC message exceeds maximum size ") ||
                  description.startsWith("Decompressed gRPC message exceeds maximum size "))
            },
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
          coroutineContext.ensureActive()
          if (
            (e.status.code != Status.Code.CANCELLED && e.status.code != Status.Code.UNAVAILABLE) ||
              requestSize <= minBatchSize
          ) {
            throw e
          }
          // An oversized request can reset the stream before its size status reaches the client.
          // Replay the same items in minimum-size batches; do not classify the transport error.
          logger.info(
            "Falling back from batch of $requestSize to $minBatchSize after transport ${e.status.code}"
          )
          batchSize = minBatchSize
          sizeReduced = true
          pauseBeforeRetry = true
          continue
        }
      emit(result.response)
      offset += result.requestSize
      batchSize = result.requestSize
    }
  }
}

private val logger = Logger.getLogger("org.wfanet.measurement.common.api.grpc.BatchResources")
