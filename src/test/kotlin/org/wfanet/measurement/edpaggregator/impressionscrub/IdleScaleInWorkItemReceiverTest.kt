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
  fun `an arriving delivery completes before the VM can drain`() = runTest {
    val clock = TestTimeSource()
    val finishPull = CompletableDeferred<Unit>()
    val finishWork = CompletableDeferred<Unit>()
    var pulls = 0
    var drainReports = 0
    val receiver =
      IdleScaleInWorkItemReceiver(
        poll = { process ->
          pulls++
          if (pulls == 1) {
            finishPull.await()
            process(MESSAGE)
            true
          } else {
            false
          }
        },
        isDrained = { false },
        markDrained = { drainReports++ },
        idleTimeout = 1.seconds,
        timeSource = clock,
      )
    backgroundScope.launch { receiver.receive { finishWork.await() } }

    runCurrent()
    clock += 2.seconds
    finishPull.complete(Unit)
    runCurrent()
    assertThat(pulls).isEqualTo(1)
    assertThat(drainReports).isEqualTo(0)

    finishWork.complete(Unit)
    runCurrent()
    assertThat(drainReports).isEqualTo(0)

    clock += 1.seconds
    advanceTimeBy(2_001)
    assertThat(drainReports).isEqualTo(1)
    val pullsAtDrain = pulls
    advanceTimeBy(5_000)
    assertThat(pulls).isEqualTo(pullsAtDrain)
  }

  @Test
  fun `an already drained VM cannot start pulling after restart`() = runTest {
    val receiver =
      IdleScaleInWorkItemReceiver(
        poll = { error("a drained worker started a pull") },
        isDrained = { true },
        markDrained = { error("a drained worker tried to publish again") },
      )
    backgroundScope.launch { receiver.receive { error("a drained worker ran a message") } }
    runCurrent()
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
