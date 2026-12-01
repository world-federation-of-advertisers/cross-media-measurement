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

import com.google.protobuf.Any
import kotlinx.coroutines.flow.Flow
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication

/** The authoritative catalog and fencing boundary for a scrub scope. */
interface ImpressionScrubCatalog {
  /** Holds the scope fence until [block] returns or throws. */
  suspend fun withScope(request: ImpressionScrubRequest, block: suspend (Session) -> Unit)

  interface Session {
    /** All raw columns whose original value is needed for event-ID fingerprinting. */
    val eventIdColumns: Set<String>

    /** Active files in this scope, including any successfully published by an earlier attempt. */
    fun activeFiles(): Flow<ScrubObjectVersion>

    /** Compare-and-set the original generation to a verified replacement. */
    suspend fun publish(original: ScrubObjectVersion, replacement: ScrubObjectVersion)

    /** Purge retired versions in this scope; return how many are still recoverable. */
    suspend fun purgeRetiredVersions(): Long
  }
}

/** Enclave-only access to exact input generations and encrypted staging writes. */
interface ImpressionScrubFiles {
  /**
   * Reads and optionally decrypts the staged request using only this DataProvider's credentials.
   */
  suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray

  /** Returns a verified encrypted replacement, or null when no rows matched. */
  suspend fun stageParquet(
    original: ScrubObjectVersion,
    scope: ImpressionScrubScope.ReferenceBuckets,
    buckets: Set<String>,
  ): ScrubObjectVersion?

  /** Prepares a VID scrub; the returned operation stages one file or returns null for no match. */
  fun prepareLabeledScrub(
    scope: ImpressionScrubScope.Vids,
    vids: Set<Long>,
  ): suspend (ScrubObjectVersion) -> ScrubObjectVersion?
}

/** Runs a scoped, leased impression scrub from a staged ID file. */
class ImpressionScrubApp(
  subscriptionId: String,
  queueSubscriber: QueueSubscriber,
  workItems: WorkItemsCoroutineStub,
  workItemAttempts: WorkItemAttemptsCoroutineStub,
  private val catalog: ImpressionScrubCatalog,
  private val files: ImpressionScrubFiles,
) :
  BaseTeeApplication(
    subscriptionId = subscriptionId,
    queueSubscriber = queueSubscriber,
    parser = WorkItem.parser(),
    workItemsStub = workItems,
    workItemAttemptsStub = workItemAttempts,
  ) {

  override suspend fun runWork(message: Any) {
    val request = ImpressionScrubWorkItems.parse(message)
    val idFile = files.readIdFile(request)
    when (val scope = request.scope) {
      is ImpressionScrubScope.ReferenceBuckets -> {
        val buckets = ImpressionScrubIdList.read(idFile, "reference_bucket")
        execute(request) { session ->
          require(scope.column !in session.eventIdColumns) {
            "Cannot scrub a column mapped to event_id.id"
          }
          session.scrubFiles { files.stageParquet(it, scope, buckets) }
        }
      }
      is ImpressionScrubScope.Vids -> {
        val vids = ImpressionScrubIdList.vids(ImpressionScrubIdList.read(idFile, "vid"))
        val stage = files.prepareLabeledScrub(scope, vids)
        execute(request) { session -> session.scrubFiles(stage) }
      }
    }
  }

  private suspend fun execute(
    request: ImpressionScrubRequest,
    scrub: suspend (ImpressionScrubCatalog.Session) -> Unit,
  ) {
    catalog.withScope(request) { session ->
      scrub(session)
      check(session.purgeRetiredVersions() == 0L) {
        "Purge pending: older versions remain recoverable"
      }
    }
  }

  private suspend fun ImpressionScrubCatalog.Session.scrubFiles(
    stage: suspend (ScrubObjectVersion) -> ScrubObjectVersion?
  ) {
    activeFiles().collect { original ->
      val replacement = stage(original)
      if (replacement != null) {
        check(original != replacement) { "A scrub replacement must be a new generation" }
        publish(original, replacement)
      }
    }
  }
}
