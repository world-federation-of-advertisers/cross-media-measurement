/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.tools

import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.wfanet.measurement.common.edpaggregator.VidLabelingDispatchWorkItems
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.VidLabelingRpcDurationConverter
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingDispatchWorkItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.retryWorkItemRequest
import picocli.CommandLine.Command
import picocli.CommandLine.Mixin
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters

/** Connection options for operator commands using the control plane. */
abstract class DispatchWorkItemCommand : Runnable {
  @Mixin protected lateinit var controlPlaneTlsFlags: ControlPlaneTlsFlags

  @Option(names = ["--control-plane-api-target"], required = true)
  protected lateinit var controlPlaneApiTarget: String

  @Option(names = ["--control-plane-api-cert-host"])
  protected var controlPlaneApiCertHost: String? = null

  @Option(
    names = ["--rpc-timeout"],
    defaultValue = "30s",
    converter = [VidLabelingRpcDurationConverter::class],
  )
  protected lateinit var rpcTimeout: Duration

  protected fun runWithClient(block: suspend (WorkItemsCoroutineStub) -> Unit) {
    require(!rpcTimeout.isZero && !rpcTimeout.isNegative) { "RPC timeout must be positive" }
    val channel =
      buildMutualTlsChannel(
        controlPlaneApiTarget,
        controlPlaneTlsFlags.signingCerts,
        controlPlaneApiCertHost,
      )
    try {
      runBlocking {
        block(
          WorkItemsCoroutineStub(channel)
            .withDeadlineAfter(rpcTimeout.toMillis(), TimeUnit.MILLISECONDS)
        )
      }
    } finally {
      channel.shutdown()
      channel.awaitTermination(EdpaApiCommand.SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }
  }
}

/** Inspects a dispatch execution and its original source. */
@Command(
  name = "get-dispatch-work-item",
  mixinStandardHelpOptions = true,
  description = ["Inspects a VID dispatch WorkItem, including its execution generation and source."],
)
class GetDispatchWorkItemCommand : DispatchWorkItemCommand() {
  @Parameters(index = "0", description = ["WorkItem resource name."])
  private lateinit var name: String

  override fun run() {
    runWithClient { items ->
      val item =
        items.getWorkItem(getWorkItemRequest { this.name = this@GetDispatchWorkItemCommand.name })
      check(item.name == name) { "WorkItem response does not match the requested name" }
      require(item.queue == VidLabelingDispatchWorkItems.QUEUE) { "Not a VID dispatch WorkItem" }
      println("name: ${item.name}\nstate: ${item.state}\nexecution_generation: ${item.generation}")
      val frame =
        runCatching { item.workItemParams.unpack(WorkItem.WorkItemParams::class.java) }.getOrNull()
      val app =
        frame?.let {
          runCatching { it.appParams.unpack(VidLabelingDispatchWorkItemParams::class.java) }
            .getOrNull()
        }
      val source = if (app?.hasRecovery() == true) app.recovery.source else frame?.dataPathParams
      if (source != null) println("source:\n$source")
      if (app != null) println("application_parameters:\n$app")
      else println("work_item_params:\n${item.workItemParams}")
    }
  }
}

/** Retries only the failed execution the operator inspected. */
@Command(
  name = "retry-dispatch-work-item",
  mixinStandardHelpOptions = true,
  description =
    ["Retries a failed VID dispatch WorkItem at the explicitly inspected execution generation."],
)
class RetryDispatchWorkItemCommand : DispatchWorkItemCommand() {
  @Parameters(index = "0", description = ["WorkItem resource name."])
  private lateinit var name: String

  @Option(names = ["--expected-work-item-generation"], required = true)
  private var expectedGeneration: Long = 0L

  override fun run() {
    require(expectedGeneration > 0L) { "Expected execution generation must be positive" }
    runWithClient { items ->
      val item =
        items.getWorkItem(getWorkItemRequest { this.name = this@RetryDispatchWorkItemCommand.name })
      check(item.name == name) { "WorkItem response does not match the requested name" }
      check(item.queue == VidLabelingDispatchWorkItems.QUEUE) { "Not a VID dispatch WorkItem" }
      check(item.generation == expectedGeneration) {
        "Execution generation changed: inspected $expectedGeneration, current ${item.generation}"
      }
      check(item.state == WorkItem.State.FAILED) {
        "Retry requires FAILED; current state is ${item.state}. RUNNING work must be inspected separately."
      }
      val retried =
        items.retryWorkItem(
          retryWorkItemRequest {
            this.name = this@RetryDispatchWorkItemCommand.name
            expectedWorkItemGeneration = expectedGeneration
          }
        )
      println(
        "name: ${retried.name}\nstate: ${retried.state}\nexecution_generation: ${retried.generation}"
      )
    }
  }
}
