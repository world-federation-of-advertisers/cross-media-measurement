/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.dataavailability

import java.time.Instant
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient

class ExternalDataAvailabilitySnapshotChangedException(
  message: String = "External labeled-output snapshot changed during synchronization",
  cause: Throwable? = null,
) : IllegalStateException(message, cause)

data class CapturedBlob(val blob: StorageClient.Blob, val generation: Long)

/** The exact marker and file versions covered by one external finalization event. */
class ExternalLabeledUploadSnapshot
private constructor(
  val marker: CapturedBlob,
  private val folderPrefix: String,
  private val folderBlobs: Map<String, CapturedBlob>,
  private val finalizedAt: Instant,
  val storageClient: ConditionalOperationStorageClient,
) {
  private val referencedBlobs = mutableMapOf<String, CapturedBlob>()

  val folderGenerations: Map<String, Long> =
    folderBlobs.mapValues { (_, captured) -> captured.generation }

  val allGenerations: Map<String, Long>
    get() = folderGenerations + referencedBlobs.mapValues { (_, captured) -> captured.generation }

  val metadataBlobs: List<CapturedBlob>
    get() = folderBlobs.values.filter { DataAvailabilityBlobs.isMetadataBlob(it.blob) }

  val listedBlobs: List<StorageClient.Blob>
    get() = folderBlobs.values.map { it.blob }

  suspend fun getReferencedBlob(blobKey: String): CapturedBlob? {
    referencedBlobs[blobKey]?.let {
      return it
    }
    val captured =
      folderBlobs[blobKey] ?: storageClient.getBlob(blobKey)?.let { captureBlob(it) } ?: return null
    validateCreationTime(captured)
    referencedBlobs[blobKey] = captured
    return captured
  }

  /** Ensures every object pinned by a previously certified upload is still current. */
  suspend fun matches(generations: Map<String, Long>): Boolean {
    if (folderGenerations.any { (key, generation) -> generations[key] != generation }) return false
    if (generations.keys.filter { it.startsWith(folderPrefix) }.toSet() != folderGenerations.keys)
      return false
    return generations.all { (key, generation) ->
      key in folderGenerations || getReferencedBlob(key)?.generation == generation
    }
  }

  suspend fun validate() {
    val currentFolderVersions =
      storageClient.listBlobs(folderPrefix).toList().associate { blob ->
        blob.blobKey to captureBlob(blob).generation
      }
    val capturedFolderVersions = folderBlobs.mapValues { it.value.generation }
    if (currentFolderVersions != capturedFolderVersions) {
      throw ExternalDataAvailabilitySnapshotChangedException()
    }
    for ((blobKey, captured) in referencedBlobs) {
      if (blobKey in folderBlobs) continue
      val currentGeneration = storageClient.getFreshnessToken(blobKey)?.toLongOrNull()
      if (currentGeneration != captured.generation) {
        throw ExternalDataAvailabilitySnapshotChangedException()
      }
    }
  }

  private fun validateCreationTime(captured: CapturedBlob) {
    if (captured.blob.createTime.isAfter(finalizedAt)) {
      throw ExternalDataAvailabilitySnapshotChangedException(
        "External labeled-output object was created after its completion marker"
      )
    }
  }

  companion object {
    suspend fun capture(
      storageClient: ConditionalOperationStorageClient,
      doneBlobKey: String,
      doneBlobGeneration: Long,
      doneBlobCreateTime: Instant,
    ): ExternalLabeledUploadSnapshot {
      require(doneBlobKey.substringAfterLast('/') == "done")
      val folderPrefix = doneBlobKey.substringBeforeLast('/') + "/"
      val doneBlob =
        storageClient.getBlob(doneBlobKey)?.let { captureBlob(it) }
          ?: throw ExternalDataAvailabilitySnapshotChangedException(
            "External labeled-output completion marker is missing"
          )
      if (
        doneBlob.generation != doneBlobGeneration || doneBlob.blob.createTime != doneBlobCreateTime
      ) {
        throw ExternalDataAvailabilitySnapshotChangedException(
          "External labeled-output completion marker changed before discovery"
        )
      }
      val folderBlobs =
        storageClient.listBlobs(folderPrefix).toList().associate { blob ->
          blob.blobKey to captureBlob(blob)
        }
      if (folderBlobs[doneBlobKey]?.generation != doneBlobGeneration) {
        throw ExternalDataAvailabilitySnapshotChangedException(
          "External labeled-output completion marker changed during discovery"
        )
      }
      if (
        folderBlobs.values.any { captured ->
          captured.blob.blobKey != doneBlobKey &&
            captured.blob.createTime.isAfter(doneBlobCreateTime)
        }
      ) {
        throw ExternalDataAvailabilitySnapshotChangedException(
          "External labeled-output object was created after its completion marker"
        )
      }
      return ExternalLabeledUploadSnapshot(
        marker = doneBlob,
        folderPrefix,
        folderBlobs,
        doneBlobCreateTime,
        storageClient,
      )
    }

    private fun captureBlob(blob: StorageClient.Blob): CapturedBlob {
      val generation =
        (blob as? ConditionalOperationStorageClient.Blob)?.freshnessToken?.toLongOrNull()
          ?: throw IllegalStateException("Storage blob does not expose a numeric generation")
      check(generation > 0) { "External generation must be positive" }
      return CapturedBlob(blob, generation)
    }
  }
}
