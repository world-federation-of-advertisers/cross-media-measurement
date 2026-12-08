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

import com.google.common.truth.Truth.assertThat
import io.grpc.Status
import io.grpc.StatusException
import java.time.Duration
import kotlin.test.assertFailsWith
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Test
import org.wfanet.measurement.common.ExponentialBackoff

@OptIn(ExperimentalCoroutinesApi::class)
class GrpcReadRetriesTest {
  private val backoff =
    ExponentialBackoff(
      initialDelay = Duration.ofSeconds(1),
      multiplier = 2.0,
      randomnessFactor = 0.0,
    )

  private val retries = GrpcReadRetries(maxAttempts = 3, backoff = backoff)

  @Test
  fun `call returns successful read without retry`() = runTest {
    var calls = 0
    val result =
      retries.call {
        calls++
        "result"
      }
    assertThat(result).isEqualTo("result")
    assertThat(calls).isEqualTo(1)
    assertThat(testScheduler.currentTime).isEqualTo(0L)
  }

  @Test
  fun `call retries deadline and unavailable failures with backoff`() = runTest {
    var calls = 0
    val result =
      retries.call {
        when (++calls) {
          1 -> throw Status.DEADLINE_EXCEEDED.asException()
          2 -> throw Status.UNAVAILABLE.asException()
          else -> "result"
        }
      }
    assertThat(result).isEqualTo("result")
    assertThat(calls).isEqualTo(3)
    assertThat(testScheduler.currentTime).isEqualTo(3000L)
  }

  @Test
  fun `call propagates final failure after bounded attempts`() = runTest {
    val failure = Status.DEADLINE_EXCEEDED.asException()
    var calls = 0
    val exception =
      assertFailsWith<StatusException> {
        retries.call {
          calls++
          throw failure
        }
      }
    assertThat(exception).isSameInstanceAs(failure)
    assertThat(calls).isEqualTo(3)
    assertThat(testScheduler.currentTime).isEqualTo(3000L)
  }

  @Test
  fun `call does not retry other statuses`() = runTest {
    for (status in
      listOf(
        Status.PERMISSION_DENIED,
        Status.INVALID_ARGUMENT,
        Status.NOT_FOUND,
        Status.RESOURCE_EXHAUSTED,
        Status.INTERNAL,
        Status.CANCELLED,
      )) {
      val failure = status.asException()
      var calls = 0
      val exception =
        assertFailsWith<StatusException> {
          retries.call {
            calls++
            throw failure
          }
        }
      assertThat(exception).isSameInstanceAs(failure)
      assertThat(calls).isEqualTo(1)
    }
    assertThat(testScheduler.currentTime).isEqualTo(0L)
  }

  @Test
  fun `call does not retry application exceptions`() = runTest {
    var calls = 0
    assertFailsWith<IllegalStateException> {
      retries.call {
        calls++
        error("application failure")
      }
    }
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `call stops when cancelled during backoff`() = runTest {
    var calls = 0
    val read =
      backgroundScope.async {
        retries.call {
          calls++
          throw Status.UNAVAILABLE.asException()
        }
      }
    runCurrent()
    read.cancelAndJoin()
    advanceUntilIdle()
    assertThat(calls).isEqualTo(1)
  }

  @Test
  fun `construction rejects nonpositive attempt limit`() {
    assertFailsWith<IllegalArgumentException> {
      GrpcReadRetries(maxAttempts = 0, backoff = backoff)
    }
  }

  @Test
  fun `call keeps retry budgets independent across concurrent reads`() = runTest {
    var firstCalls = 0
    var secondCalls = 0
    val first = async {
      retries.call {
        if (++firstCalls < 3) throw Status.DEADLINE_EXCEEDED.asException()
        "first"
      }
    }
    val second = async {
      retries.call {
        if (++secondCalls < 2) throw Status.UNAVAILABLE.asException()
        "second"
      }
    }
    assertThat(first.await()).isEqualTo("first")
    assertThat(second.await()).isEqualTo("second")
    assertThat(firstCalls).isEqualTo(3)
    assertThat(secondCalls).isEqualTo(2)
  }
}
