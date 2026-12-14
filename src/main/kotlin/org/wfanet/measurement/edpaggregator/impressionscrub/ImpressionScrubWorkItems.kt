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
import com.google.protobuf.Timestamp
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubRequestParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.WorkItemParamsKt.dataPathParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.createWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.storage.SelectedStorageClient

/** Exact version of a GCS object. */
data class ScrubObjectVersion(val uri: String, val generation: Long) {
  init {
    val parsed = SelectedStorageClient.parseBlobUri(uri)
    require(parsed.scheme == "gs" && parsed.bucket.isNotEmpty() && parsed.key.isNotEmpty()) {
      "A GCS object URI is required"
    }
    require(generation > 0L) { "An exact object generation is required" }
  }
}

sealed interface ImpressionScrubScope {
  val dataProvider: String

  data class ReferenceBuckets(
    override val dataProvider: String,
    val column: String,
    val purgeRankMaps: Boolean,
    val archiveAction: ArchivedFilesAction? = null,
  ) : ImpressionScrubScope
}

data class ImpressionScrubRequest(
  val scope: ImpressionScrubScope.ReferenceBuckets,
  val idFile: ScrubObjectVersion,
  val inputFormat: ImpressionScrubParams.InputFormat,
  // Set only from a deletion resource loaded from public Metadata Storage.
  val publicationOperationId: String? = null,
  val rawVersionCutoff: Instant? = null,
)

object ImpressionScrubWorkItems {
  const val QUEUE = "impression-scrub-queue"

  fun createRequest(
    workItemId: String,
    params: ImpressionScrubParams,
    idFile: ScrubObjectVersion,
    createTime: Timestamp,
    archiveAction: ArchivedFilesAction,
  ): CreateWorkItemRequest {
    val payload =
      Any.pack(
        workItemParams {
          appParams =
            Any.pack(
              impressionScrubRequestParams {
                target = params
                archivedFilesAction = archiveAction
              }
            )
          dataPathParams = dataPathParams {
            dataPath = idFile.uri
            generation = idFile.generation
            this.createTime = createTime
          }
        }
      )
    val request = parse(payload)
    return createWorkItemRequest {
      this.workItemId = workItemId
      workItem = workItem {
        queue = QUEUE
        serializationKey = "impression-scrub:" + request.scope.dataProvider
        workItemParams = payload
      }
    }
  }

  fun parse(payload: Any): ImpressionScrubRequest {
    val wrapper = payload.unpack(WorkItem.WorkItemParams::class.java)
    require(wrapper.appParams.`is`(ImpressionScrubRequestParams::class.java)) {
      "An archived files action is required"
    }
    val options = wrapper.appParams.unpack(ImpressionScrubRequestParams::class.java)
    val params = options.target
    val archiveAction = options.archivedFilesAction
    require(
      archiveAction != ArchivedFilesAction.ARCHIVED_FILES_ACTION_UNSPECIFIED &&
        archiveAction != ArchivedFilesAction.UNRECOGNIZED
    ) {
      "An archived files action is required"
    }
    require(DataProviderKey.fromName(params.dataProvider) != null) { "A DataProvider is required" }
    require(
      params.inputFormat == ImpressionScrubParams.InputFormat.PLAINTEXT ||
        params.inputFormat == ImpressionScrubParams.InputFormat.EDP_KMS
    ) {
      "An ID file format is required"
    }
    require(params.referenceBucketColumn.isNotBlank()) { "A Parquet column is required" }
    val scope =
      ImpressionScrubScope.ReferenceBuckets(
        params.dataProvider,
        params.referenceBucketColumn,
        params.purgeRankMaps,
        archiveAction,
      )
    val file = wrapper.dataPathParams
    require(wrapper.hasDataPathParams() && file.hasCreateTime()) { "A staged ID file is required" }
    return ImpressionScrubRequest(
      scope,
      ScrubObjectVersion(file.dataPath, file.generation),
      params.inputFormat,
    )
  }
}

/** The private storage session for one exact staging destination. */
class StagingUploadSession(val destinationUri: String, val sessionUri: String) {
  init {
    require(destinationUri.startsWith("gs://") && sessionUri.isNotEmpty())
    require('\n' !in destinationUri && '\n' !in sessionUri)
  }

  // A session URI grants writes to one object. Never include it in logs or errors.
  override fun toString(): String = "StagingUploadSession"
}

/** Stable journal identity and the attempt's ordered ownership of that journal. */
class ImpressionScrubAttempt(
  request: ImpressionScrubRequest,
  val number: Int,
  val batch: Batch? = null,
  val stagingUploads: StagingUploads? = null,
) {
  val operationId = request.operationId()

  /** Tracks writes until storage acknowledges them, independently of coroutine cancellation. */
  class StagingUploads(
    private val checkpoint: (suspend (StagingUploadSession) -> suspend () -> Unit)? = null
  ) {
    private val pending = AtomicInteger()

    val isSettled: Boolean
      get() = pending.get() == 0

    val usesRecoverableSessions: Boolean
      get() = checkpoint != null

    /** Must finish before storage receives the first byte of this upload. */
    suspend fun register(session: StagingUploadSession): suspend () -> Unit {
      val acknowledged = begin()
      val finish = checkNotNull(checkpoint)(session)
      return {
        finish()
        acknowledged()
      }
    }

    fun begin(): () -> Unit {
      pending.incrementAndGet()
      val acknowledged = AtomicBoolean()
      return {
        check(acknowledged.compareAndSet(false, true)) { "Staging upload already acknowledged" }
        pending.decrementAndGet()
      }
    }
  }

  data class Batch(val planId: String, val index: Int) {
    init {
      require(Regex("del-[a-f0-9]{32}-plan").matches(planId) && index >= 0)
    }
  }

  val rawStagingPath: List<String>
    get() =
      if (batch == null) listOf(operationId, number.toString())
      else listOf("batched", batch.planId, batch.index.toString(), number.toString())

  init {
    require(number > 0) { "Impression deletion requires a real WorkItem attempt" }
  }

  companion object {
    /** A name reserved for raw replacements staged under the all-identity policy. */
    const val RAW_REPLACEMENT_NAME_PREFIX = "all-identities-v1-"
  }
}

/** Stable across all WorkItem attempts; also namespaces the temporary files. */
fun ImpressionScrubRequest.operationId(): String {
  publicationOperationId?.let {
    return it
  }
  val material = listOf(scope, idFile, inputFormat).joinToString("\u0000").encodeToByteArray()
  val digest = MessageDigest.getInstance("SHA-256").digest(material)
  // Format the deterministic identifier as a UUID4 for the common fence API.
  digest[6] = ((digest[6].toInt() and 0x0f) or 0x40).toByte()
  digest[8] = ((digest[8].toInt() and 0x3f) or 0x80).toByte()
  val uuid = ByteBuffer.wrap(digest)
  return UUID(uuid.long, uuid.long).toString()
}
