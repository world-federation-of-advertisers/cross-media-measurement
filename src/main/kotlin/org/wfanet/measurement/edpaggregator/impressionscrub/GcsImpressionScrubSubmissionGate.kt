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

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.protobuf.Any
import java.security.MessageDigest
import java.util.Base64
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem

/**
 * One durable submission reservation per EDP, separate from the staged request input and the
 * worker's temporary replacements. A failed or lost submission must be resumed with the same ID.
 */
class GcsImpressionScrubSubmissionGate(
  private val storage: Storage,
  private val bucket: String,
  inputPrefix: String,
) {
  val controlPrefix = inputPrefix.trimEnd('/') + "-deletion-control"

  /** Reserves the provider before the WorkItem is submitted to the public Control Plane API. */
  suspend fun reserve(
    submission: CreateWorkItemRequest,
    getWorkItem: suspend (String) -> WorkItem?,
  ): Unit =
    withContext(Dispatchers.IO) {
      val params = submission.workItem.workItemParams
      val scope = ImpressionScrubWorkItems.parse(params).scope
      val objectId = objectId(scope)
      val claim = Claim("workItems/" + submission.workItemId, digest(params))
      repeat(MAX_CAS_ATTEMPTS) {
        ensureActive()
        val current = storage.get(objectId)
        val previous = current?.let { Claim.from(it.metadata.orEmpty()) }
        if (previous == claim) return@withContext
        if (previous != null) {
          require(previous.name != claim.name) {
            "This request ID is already associated with different options or input"
          }
          val work = getWorkItem(previous.name)
          check(
            work != null &&
              work.name == previous.name &&
              work.state == WorkItem.State.SUCCEEDED &&
              work.queue == ImpressionScrubWorkItems.QUEUE &&
              work.serializationKey == submission.workItem.serializationKey &&
              digest(work.workItemParams) == previous.paramsDigest
          ) {
            "Deletion request ${previous.name} must succeed before submitting another for this EDP"
          }
        }
        try {
          if (current == null) {
            storage.create(
              BlobInfo.newBuilder(objectId).setMetadata(claim.metadata()).build(),
              ByteArray(0),
              Storage.BlobTargetOption.doesNotExist(),
            )
          } else {
            val generation = requireNotNull(current.generation)
            val metageneration = requireNotNull(current.metageneration)
            storage.update(
              BlobInfo.newBuilder(current.blobId).setMetadata(claim.metadata()).build(),
              Storage.BlobTargetOption.generationMatch(generation),
              Storage.BlobTargetOption.metagenerationMatch(metageneration),
            )
          }
          return@withContext
        } catch (e: StorageException) {
          if (e.code != 412) throw e
          // Another submission won the compare-and-set. Check its status and payload before
          // retrying.
        }
      }
      error("Concurrent deletion submissions are still changing this EDP's reservation")
    }

  /**
   * Workers also check the reservation so direct or obsolete queue submissions cannot bypass it.
   */
  suspend fun checkActive(
    workItemName: String,
    request: ImpressionScrubRequest,
    params: Any,
  ): Unit =
    withContext(Dispatchers.IO) {
      val info =
        checkNotNull(storage.get(objectId(request.scope))) {
          "Deletion request has no active reservation for this EDP"
        }
      val claim = Claim.from(info.metadata.orEmpty())
      check(workItemName == claim.name && digest(params) == claim.paramsDigest) {
        "Deletion request does not match the active reservation for this EDP"
      }
    }

  private fun objectId(scope: ImpressionScrubScope.ReferenceBuckets): BlobId =
    BlobId.of(bucket, controlPrefix + "/" + scope.dataProvider.substringAfterLast('/'))

  private data class Claim(val name: String, val paramsDigest: String) {
    fun metadata() = mapOf(WORK_ITEM to name, PARAMS_DIGEST to paramsDigest)

    companion object {
      fun from(metadata: Map<String, String?>) =
        Claim(
          checkNotNull(metadata[WORK_ITEM]) { "Deletion reservation has no WorkItem name" },
          checkNotNull(metadata[PARAMS_DIGEST]) { "Deletion reservation has no payload digest" },
        )
    }
  }

  companion object {
    private const val WORK_ITEM = "edpa-deletion-work-item"
    private const val PARAMS_DIGEST = "edpa-deletion-params-sha256"
    private const val MAX_CAS_ATTEMPTS = 8

    private fun digest(params: Any): String =
      Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(MessageDigest.getInstance("SHA-256").digest(params.toByteArray()))
  }
}
