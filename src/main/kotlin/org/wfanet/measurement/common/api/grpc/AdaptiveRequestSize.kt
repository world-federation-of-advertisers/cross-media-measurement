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

import io.grpc.StatusException
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.ensureActive

/** Calls an RPC with progressively smaller requests on classified size errors. */
object AdaptiveRequestSize {
  data class Result<T>(val response: T, val requestSize: Int)

  suspend fun <T> call(
    startingSize: Int,
    minimumSize: Int,
    shouldReduceSize: (StatusException) -> Boolean,
    onSizeReduced: (oldSize: Int, newSize: Int) -> Unit,
    sizeReductionFactor: Int = 2,
    callRpc: suspend (size: Int) -> T,
  ): Result<T> {
    require(minimumSize >= 1) { "minimumSize must be at least 1" }
    require(startingSize >= minimumSize) { "startingSize must be >= minimumSize" }
    require(sizeReductionFactor >= 2) { "sizeReductionFactor must be at least 2" }
    var size = startingSize
    while (true) {
      coroutineContext.ensureActive()
      try {
        return Result(callRpc(size), size)
      } catch (e: StatusException) {
        if (!shouldReduceSize(e) || size <= minimumSize) throw e
        val reducedSize = (size / sizeReductionFactor).coerceAtLeast(minimumSize)
        onSizeReduced(size, reducedSize)
        size = reducedSize
      }
    }
  }
}
