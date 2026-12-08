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

package org.wfanet.measurement.common.grpc

import io.grpc.Status
import io.grpc.StatusException
import java.time.Duration
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import org.wfanet.measurement.common.ExponentialBackoff

/** Bounded retries for read-only unary RPCs. */
class GrpcReadRetries(private val maxAttempts: Int, private val backoff: ExponentialBackoff) {
  init {
    require(maxAttempts > 0) { "maxAttempts must be positive" }
  }

  /**
   * Replays [read] on DEADLINE_EXCEEDED or UNAVAILABLE, up to [maxAttempts] total attempts.
   *
   * Each attempt must read the same request and include outbound throttling. The caller supplies
   * per-attempt deadlines; cancellation and other errors propagate without retry. Do not use this
   * for mutations, whose lost-response recovery requires operation-specific idempotency.
   */
  suspend fun <T> call(read: suspend () -> T): T {
    var attempt = 1
    while (true) {
      coroutineContext.ensureActive()
      try {
        return read()
      } catch (e: StatusException) {
        coroutineContext.ensureActive()
        if (
          attempt >= maxAttempts ||
            (e.status.code != Status.Code.DEADLINE_EXCEEDED &&
              e.status.code != Status.Code.UNAVAILABLE)
        ) {
          throw e
        }
        delay(backoff.durationForAttempt(attempt).toMillis())
        attempt++
      }
    }
  }

  companion object {
    val Default =
      GrpcReadRetries(
        maxAttempts = 3,
        backoff = ExponentialBackoff(initialDelay = Duration.ofSeconds(1), multiplier = 2.0),
      )
  }
}
