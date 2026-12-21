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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import java.security.MessageDigest
import java.util.HexFormat

class GcsVidIntermediateCleanupStore(
  private val storage: Storage,
  private val checkpointBucket: String,
  private val reportOnly: Boolean,
) : VidIntermediateCleanupStore {
  override fun loadCursor(id: String): IntermediateCursor {
    val head = storage.get(cursorId(id)) ?: return IntermediateCursor("")
    return IntermediateCursor(
      storage.readAllBytes(head.blobId).toString(Charsets.UTF_8),
      head.generation,
    )
  }

  override fun saveCursor(id: String, old: IntermediateCursor, token: String) {
    val precondition =
      old.generation?.let { Storage.BlobTargetOption.generationMatch(it) }
        ?: Storage.BlobTargetOption.doesNotExist()
    try {
      storage.create(
        BlobInfo.newBuilder(cursorId(id)).build(),
        token.toByteArray(Charsets.UTF_8),
        precondition,
      )
    } catch (e: StorageException) {
      if (e.code != 412) throw e
    }
  }

  override fun list(
    partition: IntermediatePartition,
    token: String,
    pageSize: Int,
  ): IntermediatePage {
    val options =
      mutableListOf(
        Storage.BlobListOption.prefix(partition.prefix + "upload/"),
        Storage.BlobListOption.startOffset(partition.start),
        Storage.BlobListOption.endOffset(partition.end),
        Storage.BlobListOption.versions(true),
        Storage.BlobListOption.pageSize(pageSize.toLong()),
      )
    if (token.isNotEmpty()) options += Storage.BlobListOption.pageToken(token)
    val page =
      try {
        storage.list(partition.bucket, *options.toTypedArray())
      } catch (e: StorageException) {
        if (e.code == 400 && token.isNotEmpty()) throw InvalidIntermediateCursor()
        throw e
      }
    val objects =
      page.values.mapNotNull {
        val generation = it.generation ?: return@mapNotNull null
        val createdAt = it.createTimeOffsetDateTime?.toInstant() ?: return@mapNotNull null
        IntermediateGeneration(it.name, generation, createdAt)
      }
    return IntermediatePage(objects, page.nextPageToken.orEmpty())
  }

  override fun findGeneration(bucket: String, key: String): IntermediateGeneration? {
    // GCS orders exact names before any longer name with the same prefix. One result
    // per sweep keeps lookup bounded, including for an object with many archived versions.
    val page =
      storage.list(
        bucket,
        Storage.BlobListOption.prefix(key),
        Storage.BlobListOption.versions(true),
        Storage.BlobListOption.pageSize(1),
      )
    val first =
      page.values.firstOrNull() ?: if (page.hasNextPage()) page.iterateAll().firstOrNull() else null
    val blob = first?.takeIf { it.name == key } ?: return null
    val generation = checkNotNull(blob.generation)
    val createdAt = checkNotNull(blob.createTimeOffsetDateTime).toInstant()
    return IntermediateGeneration(key, generation, createdAt)
  }

  override fun delete(bucket: String, candidate: IntermediateGeneration): Boolean =
    try {
      storage.delete(
        BlobId.of(bucket, candidate.name, candidate.generation),
        Storage.BlobSourceOption.generationMatch(candidate.generation),
      )
    } catch (e: StorageException) {
      if (e.code == 404 || e.code == 412) false else throw e
    }

  override fun deleteBatch(
    bucket: String,
    candidates: List<IntermediateGeneration>,
  ): Map<IntermediateGeneration, Boolean> {
    if (candidates.isEmpty()) return emptyMap()
    val batch = storage.batch()
    val results =
      candidates.associateWith { candidate ->
        batch.delete(
          BlobId.of(bucket, candidate.name, candidate.generation),
          Storage.BlobSourceOption.generationMatch(candidate.generation),
        )
      }
    batch.submit()
    return buildMap {
      for ((candidate, result) in results) {
        try {
          put(candidate, result.get())
        } catch (e: StorageException) {
          if (e.code == 404 || e.code == 412) put(candidate, false)
        }
      }
    }
  }

  private fun cursorId(id: String): BlobId {
    val digest =
      HexFormat.of()
        .formatHex(MessageDigest.getInstance("SHA-256").digest(id.toByteArray(Charsets.UTF_8)))
    val mode = if (reportOnly) "report" else "delete"
    return BlobId.of(checkpointBucket, "vid-intermediate-cleanup/$mode/$digest")
  }
}
