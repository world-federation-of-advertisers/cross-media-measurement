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

import java.util.Properties
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow

/** Budget for the files assigned to one deletion WorkItem. */
data class ImpressionScrubBatchLimits(
  val maxFilesPerBatch: Int = 500,
  val maxBytesPerBatch: Long = 64L * 1024 * 1024 * 1024,
) {
  init {
    require(maxFilesPerBatch > 0) { "max-files-per-batch must be a positive integer" }
    require(maxBytesPerBatch > 0) { "max-bytes-per-batch must be a positive integer" }
  }

  companion object {
    fun fromProperties(properties: Properties): ImpressionScrubBatchLimits {
      val defaults = ImpressionScrubBatchLimits()
      val maxFiles =
        properties.getProperty("max-files-per-batch")?.let {
          requireNotNull(it.trim().toIntOrNull()) {
            "max-files-per-batch must be a positive integer"
          }
        } ?: defaults.maxFilesPerBatch
      val maxBytes =
        properties.getProperty("max-bytes-per-batch")?.let {
          requireNotNull(it.trim().toLongOrNull()) {
            "max-bytes-per-batch must be a positive integer"
          }
        } ?: defaults.maxBytesPerBatch
      return ImpressionScrubBatchLimits(maxFiles, maxBytes)
    }
  }
}

/** One exact generation stored in Metadata Storage, with its size for batch packing. */
data class RegisteredImpressionFile(val version: ScrubObjectVersion, val sizeBytes: Long) {
  init {
    require(sizeBytes >= 0) { "The object size cannot be negative" }
  }

  private fun Generation.planningSizeBytes(): Long =
    checkNotNull(sizeBytes) { "A file size is required to plan a deletion batch" }
}

data class ImpressionScrubBatch(val index: Long, val files: List<ScrubObjectVersion>)

/** Packs registered generations in inventory order up to the configured file and byte limits. */
class ImpressionScrubBatchPlanner(private val limits: ImpressionScrubBatchLimits) {
  fun plan(inventory: Flow<RegisteredImpressionFile>): Flow<ImpressionScrubBatch> = flow {
    var batchIndex = 0L
    var files = mutableListOf<ScrubObjectVersion>()
    var sizeBytes = 0L

    suspend fun flush() {
      if (files.isEmpty()) return
      emit(ImpressionScrubBatch(batchIndex, files))
      batchIndex = Math.incrementExact(batchIndex)
      files = mutableListOf()
      sizeBytes = 0L
    }

    inventory.collect { file ->
      if (files.isNotEmpty() && file.sizeBytes > limits.maxBytesPerBatch - sizeBytes) {
        flush()
      }
      files += file.version
      sizeBytes = Math.addExact(sizeBytes, file.sizeBytes)
      if (files.size == limits.maxFilesPerBatch || sizeBytes >= limits.maxBytesPerBatch) {
        flush()
      }
    }
    flush()
  }
}
