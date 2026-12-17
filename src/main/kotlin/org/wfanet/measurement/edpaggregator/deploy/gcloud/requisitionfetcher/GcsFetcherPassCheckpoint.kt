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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.requisitionfetcher

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import java.time.Clock
import java.time.Instant
import java.util.UUID
import java.util.concurrent.FutureTask
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeoutOrNull
import org.wfanet.measurement.edpaggregator.requisitionfetcher.FetcherPassCheckpointState

/** Stores one provider's last two completed passes in GCS object metadata. */
internal class GcsFetcherPassCheckpoint(
  private val getStorage: () -> Storage,
  bucketName: String,
  dataProviderName: String,
  private val clock: Clock = Clock.systemUTC(),
) {
  private val blobId =
    BlobId.of(
      bucketName,
      // A zero-byte checkpoint must not look like a Data Watcher delivery completion marker.
      "fetcher-monitoring/pass-outcomes/${dataProviderName.removePrefix("dataProviders/")}.checkpoint",
    )

  suspend fun record(completedAt: Instant, hadReportFailures: Boolean): FetcherPassCheckpointState =
    withTimeoutOrNull(CHECKPOINT_TIMEOUT_MILLIS) {
      // Do not wait for a monitoring RPC after its budget, even if the SDK ignores interruption.
      suspendCancellableCoroutine { continuation ->
        val task = FutureTask {
          continuation.resumeWith(runCatching { update(completedAt, hadReportFailures) })
        }
        continuation.invokeOnCancellation { task.cancel(true) }
        Dispatchers.IO.dispatch(continuation.context, task)
      }
    } ?: error("Fetcher pass checkpoint timed out")

  private fun update(completedAt: Instant, hadReportFailures: Boolean): FetcherPassCheckpointState {
    val storage = getStorage()
    // Keep the ID for the whole operation, including retries after a conditional write conflict.
    val outcome = PassOutcome(completedAt, UUID.randomUUID(), hadReportFailures)
    for (attempt in 1..MAX_ATTEMPTS) {
      val current = storage.get(blobId)
      if (Thread.currentThread().isInterrupted) throw InterruptedException()
      val previous = current?.let { Snapshot.fromMetadata(it.metadata.orEmpty()) }
      val outcomes =
        (previous?.outcomes.orEmpty() + outcome)
          .distinctBy { it.id }
          // A timed-out handler can complete out of order. Use the logical completion order.
          .sortedWith(compareBy(PassOutcome::completedAt, PassOutcome::id))
          .takeLast(2)
      if (previous != null && previous.outcomes == outcomes) {
        return previous.state
      }
      val updated = Snapshot(maxOf(clock.millis(), (previous?.versionMillis ?: 0) + 1), outcomes)
      val info = BlobInfo.newBuilder(blobId).setMetadata(updated.metadata()).build()
      try {
        if (current == null) {
          storage.create(info, ByteArray(0), Storage.BlobTargetOption.doesNotExist())
        } else {
          // Metadata-only update: preserves the object generation and needs no delete access.
          storage.update(
            info,
            Storage.BlobTargetOption.generationMatch(current.generation),
            Storage.BlobTargetOption.metagenerationMatch(current.metageneration),
          )
        }
        return updated.state
      } catch (e: StorageException) {
        if (e.code != HTTP_PRECONDITION_FAILED || attempt == MAX_ATTEMPTS) throw e
      }
    }
    error("Checkpoint write did not finish")
  }

  private data class PassOutcome(
    val completedAt: Instant,
    val id: UUID,
    val hadReportFailures: Boolean,
  ) {
    fun encode(): String = "$completedAt|$id|$hadReportFailures"

    companion object {
      fun decode(value: String): PassOutcome {
        val (completedAt, id, failed) = value.split('|')
        return PassOutcome(
          Instant.parse(completedAt),
          UUID.fromString(id),
          failed.toBooleanStrict(),
        )
      }
    }
  }

  private data class Snapshot(val versionMillis: Long, val outcomes: List<PassOutcome>) {
    val state: FetcherPassCheckpointState
      get() =
        FetcherPassCheckpointState(
          versionMillis,
          outcomes.first().completedAt.takeIf {
            outcomes.size == 2 && outcomes.all { it.hadReportFailures }
          },
        )

    fun metadata(): Map<String, String> = buildMap {
      put("version-ms", versionMillis.toString())
      put("latest-pass", outcomes.last().encode())
      if (outcomes.size == 2) put("previous-pass", outcomes.first().encode())
    }

    companion object {
      fun fromMetadata(metadata: Map<String, String?>): Snapshot =
        Snapshot(
          checkNotNull(metadata["version-ms"]).toLong(),
          listOfNotNull(metadata["previous-pass"], checkNotNull(metadata["latest-pass"]))
            .map(PassOutcome::decode),
        )
    }
  }

  private companion object {
    const val HTTP_PRECONDITION_FAILED = 412
    const val MAX_ATTEMPTS = 3
    const val CHECKPOINT_TIMEOUT_MILLIS = 2_000L
  }
}
