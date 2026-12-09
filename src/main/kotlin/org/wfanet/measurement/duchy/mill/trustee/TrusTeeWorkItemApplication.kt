// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.duchy.mill.trustee

import com.google.protobuf.Any
import com.google.protobuf.InvalidProtocolBufferException
import java.time.Duration
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication

/** Receives TrusTEE stage work in the signed mill. */
class TrusTeeWorkItemApplication(
  subscriptionId: String,
  queueSubscriber: QueueSubscriber,
  workItems: WorkItemsCoroutineStub,
  workItemAttempts: WorkItemAttemptsCoroutineStub,
  private val mill: TrusTeeMill,
  private val lockDuration: Duration,
  maxAttemptRuntime: Duration,
  attemptStopGracePeriod: Duration,
) :
  BaseTeeApplication(
    subscriptionId = subscriptionId,
    queueSubscriber = queueSubscriber,
    parser = WorkItem.parser(),
    workItemsStub = workItems,
    workItemAttemptsStub = workItemAttempts,
    maxAttemptRuntime = maxAttemptRuntime,
    attemptStopGracePeriod = attemptStopGracePeriod,
  ) {

  init {
    require(lockDuration <= Duration.ofHours(1)) {
      "TrusTEE stage lock duration cannot exceed one hour"
    }
    require(lockDuration > maxAttemptRuntime.plus(attemptStopGracePeriod).plusSeconds(10)) {
      "TrusTEE lock duration must exceed the attempt runtime and stop grace by ten seconds"
    }
  }

  override suspend fun runWork(message: Any) {
    error("TrusTEE work requires a WorkItem attempt name")
  }

  override suspend fun runWork(message: Any, workItemAttemptName: String) {
    val params =
      try {
        TrusTeeStageWorkItems.unpack(message)
      } catch (e: InvalidProtocolBufferException) {
        // Let the SDK fail this attempt and use the bounded queue DLQ policy.
        throw IllegalArgumentException("Invalid TrusTEE WorkItem routing", e)
      }
    mill.runWorkItem(params, lockDuration, workItemAttemptName)
  }
}
