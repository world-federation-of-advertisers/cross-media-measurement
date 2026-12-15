// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.common.truth.Truth.assertThat
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Test
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber.QueueMessage
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem

@OptIn(ExperimentalCoroutinesApi::class)
class IdleScaleInWorkItemReceiverTest {
  @Test
  fun `an idle worker keeps polling until selected and finishes an arriving delivery`() = runTest {
    val clock = TestTimeSource()
    val finishPull = CompletableDeferred<Unit>()
    val finishWork = CompletableDeferred<Unit>()
    val idleReports = mutableListOf<Boolean>()
    val drainReports = mutableListOf<String>()
    var request: String? = null
    var pulls = 0
    val receiver =
      IdleScaleInWorkItemReceiver(
        poll = { process ->
          pulls++
          when (pulls) {
            1 -> {
              clock += 2.seconds
              false
            }
            2 -> {
              finishPull.await()
              process(MESSAGE)
              true
            }
            else -> false
          }
        },
        readDrainRequest = { request },
        reportIdle = { idleReports.add(it) },
        markDrained = { drainReports.add(it) },
        idleTimeout = 1.seconds,
        timeSource = clock,
      )
    backgroundScope.launch { receiver.receive { finishWork.await() } }

    advanceTimeBy(2_001)
    assertThat(idleReports).containsExactly(true)
    assertThat(pulls).isEqualTo(2)
    assertThat(drainReports).isEmpty()

    request = "vm:first"
    finishPull.complete(Unit)
    runCurrent()
    assertThat(idleReports).containsExactly(true, false).inOrder()
    assertThat(drainReports).isEmpty()

    finishWork.complete(Unit)
    runCurrent()
    assertThat(drainReports).containsExactly("vm:first")
    advanceTimeBy(5_000)
    assertThat(pulls).isEqualTo(2)

    request = null
    advanceTimeBy(2_001)
    assertThat(pulls).isGreaterThan(2)
  }

  @Test
  fun `a restarted VM verifies its drain request before it starts a pull`() = runTest {
    var request: String? = "vm:previous"
    var pulls = 0
    val drainReports = mutableListOf<String>()
    val receiver =
      IdleScaleInWorkItemReceiver(
        poll = {
          pulls++
          false
        },
        readDrainRequest = { request },
        reportIdle = { true },
        markDrained = {
          drainReports.add(it)
          drainReports.size > 1
        },
      )
    backgroundScope.launch { receiver.receive { error("the worker unexpectedly ran a message") } }
    advanceTimeBy(5_000)
    assertThat(pulls).isEqualTo(0)
    assertThat(drainReports).containsExactly("vm:previous", "vm:previous")
    request = null
    advanceTimeBy(2_001)
    assertThat(pulls).isEqualTo(1)
  }

  companion object {
    private val MESSAGE =
      QueueMessage(
        WorkItem.getDefaultInstance(),
        "ack-id",
        object : MessageConsumer {
          override fun ack() = Unit

          override fun nack() = Unit
        },
      )
  }
}
