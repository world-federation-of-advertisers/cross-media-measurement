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

import com.google.api.gax.rpc.ApiException
import com.google.protobuf.InvalidProtocolBufferException
import com.google.pubsub.v1.AcknowledgeRequest
import com.google.pubsub.v1.ProjectSubscriptionName
import com.google.pubsub.v1.PullRequest
import com.google.pubsub.v1.ReceivedMessage
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration as JavaDuration
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import org.wfanet.measurement.gcloud.common.await
import org.wfanet.measurement.gcloud.pubsub.GooglePubSubClient
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber.QueueMessage
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem

/** Uses one synchronous pull at a time so retirement cannot strand a prefetched delivery. */
class IdleScaleInWorkItemReceiver(
  private val poll: suspend (suspend (QueueMessage<WorkItem>) -> Unit) -> Boolean,
  private val isDrained: suspend () -> Boolean,
  private val markDrained: suspend () -> Unit,
  private val idleTimeout: Duration = 2.minutes,
  private val timeSource: TimeSource = TimeSource.Monotonic,
) {
  suspend fun receive(process: suspend (QueueMessage<WorkItem>) -> Unit) {
    // A process restart on a VM that has already drained must not reopen the subscription.
    if (isDrained()) awaitCancellation()
    var startOfIdle = timeSource.markNow()
    while (true) {
      val received = poll(process)
      if (received) {
        startOfIdle = timeSource.markNow()
      } else if (startOfIdle.elapsedNow() >= idleTimeout) {
        // This empty pull has finished, and we do not start another one after this point.
        markDrained()
        awaitCancellation()
      } else {
        delay(2_000)
      }
    }
  }

  companion object {
    fun create(
      client: GooglePubSubClient,
      projectId: String,
      subscriptionId: String,
    ): IdleScaleInWorkItemReceiver {
      val drainState = VmDrainState()
      return IdleScaleInWorkItemReceiver(
        SingleWorkItemPoller(client, projectId, subscriptionId)::poll,
        drainState::isDrained,
        drainState::markDrained,
      )
    }
  }
}

/**
 * Pulls a single delivery and keeps its Pub/Sub lease until the work and writeback are complete.
 */
internal class SingleWorkItemPoller(
  private val client: GooglePubSubClient,
  private val projectId: String,
  private val subscriptionId: String,
) {
  private val subscription = ProjectSubscriptionName.format(projectId, subscriptionId)
  private val request =
    PullRequest.newBuilder()
      .setSubscription(subscription)
      .setMaxMessages(1)
      // An idle worker must receive a completed empty reply before it can leave the queue.
      .setReturnImmediately(true)
      .build()

  /**
   * Returns true after handling a delivery or if this pull could not establish that the queue was
   * empty.
   */
  suspend fun poll(process: suspend (QueueMessage<WorkItem>) -> Unit): Boolean {
    val subscriber = client.subscriptionAdminClient.value
    val delivery =
      try {
        subscriber.pullCallable().futureCall(request).await().receivedMessagesList.singleOrNull()
      } catch (e: ApiException) {
        logger.log(Level.WARNING, "Unable to pull work from $subscription", e)
        delay(1_000)
        return true
      } ?: return false

    val item =
      try {
        WorkItem.parseFrom(delivery.message.data)
      } catch (e: InvalidProtocolBufferException) {
        logger.log(Level.WARNING, "Unable to parse a WorkItem from $subscription", e)
        extend(delivery, 0)
        return true
      }

    coroutineScope {
      val renewal =
        launch(Dispatchers.IO) {
          while (true) {
            delay(60_000)
            try {
              extend(delivery, 600)
            } catch (e: CancellationException) {
              throw e
            } catch (e: Exception) {
              logger.log(Level.WARNING, "Unable to extend the Pub/Sub delivery deadline", e)
            }
          }
        }
      val consumer =
        object : MessageConsumer {
          override fun ack() {
            renewal.cancel()
            subscriber
              .acknowledgeCallable()
              .call(
                AcknowledgeRequest.newBuilder()
                  .setSubscription(subscription)
                  .addAckIds(delivery.ackId)
                  .build(),
              )
          }

          override fun nack() {
            runBlocking {
              renewal.cancelAndJoin()
              extend(delivery, 0)
            }
          }
        }
      try {
        process(QueueMessage(item, delivery.ackId, consumer))
      } finally {
        renewal.cancelAndJoin()
      }
    }
    return true
  }

  private suspend fun extend(delivery: ReceivedMessage, seconds: Int) {
    client.modifyAckDeadline(projectId, subscriptionId, listOf(delivery.ackId), seconds)
  }

  private companion object {
    val logger: Logger = Logger.getLogger(SingleWorkItemPoller::class.java.name)
  }
}

/** Publishes only a local VM's drain state through the Compute Engine metadata server. */
internal class VmDrainState {
  private val client = HttpClient.newBuilder().connectTimeout(JavaDuration.ofSeconds(5)).build()

  suspend fun isDrained(): Boolean {
    val response = request(DRAIN_URI, "GET", HttpRequest.BodyPublishers.noBody())
    return when (response.statusCode()) {
      200 -> true
      404 -> false
      else -> error("Unable to read the VM drain state (HTTP ${response.statusCode()})")
    }
  }

  suspend fun markDrained() {
    val instance = request(INSTANCE_ID_URI, "GET", HttpRequest.BodyPublishers.noBody())
    check(instance.statusCode() == 200 && instance.body().trim().toULongOrNull() != null) {
      "Unable to read the VM instance ID"
    }
    val marker = HttpRequest.BodyPublishers.ofString(instance.body().trim())
    while (true) {
      try {
        val response = request(DRAIN_URI, "PUT", marker)
        if (response.statusCode() in 200..299) {
          logger.info("Stopped receiving WorkItems and marked the VM ready for scale-in")
          return
        }
        logger.warning("Unable to publish the VM drain state (HTTP ${response.statusCode()})")
      } catch (e: IOException) {
        logger.log(Level.WARNING, "Unable to publish the VM drain state", e)
      }
      // Once a write has been attempted, stay drained even if the response was lost.
      delay(5_000)
    }
  }

  private suspend fun request(
    uri: URI,
    method: String,
    body: HttpRequest.BodyPublisher,
  ): HttpResponse<String> =
    runInterruptible(Dispatchers.IO) {
      client.send(
        HttpRequest.newBuilder(uri)
          .header("Metadata-Flavor", "Google")
          .timeout(JavaDuration.ofSeconds(5))
          .method(method, body)
          .build(),
        HttpResponse.BodyHandlers.ofString(),
      )
    }

  private companion object {
    val logger: Logger = Logger.getLogger(VmDrainState::class.java.name)
    const val INSTANCE_METADATA = "http://metadata.google.internal/computeMetadata/v1/instance"
    val INSTANCE_ID_URI: URI = URI.create("$INSTANCE_METADATA/id")
    val DRAIN_URI: URI = URI.create("$INSTANCE_METADATA/guest-attributes/edpa-worker/drained")
  }
}
