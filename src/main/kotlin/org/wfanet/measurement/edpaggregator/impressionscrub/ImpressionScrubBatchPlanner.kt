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

import java.time.LocalDate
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

/** The exact generations of one GCS object. The inventory emits each family once. */
data class ImpressionScrubFileFamily(
  val uri: String,
  val eventDate: LocalDate?,
  val live: Generation?,
  val archived: List<Generation>,
  val pinnedArchivedGenerations: Set<Long> = emptySet(),
) {
  /** [sizeBytes] is supplied by the listing for planning and omitted in sealed plans. */
  data class Generation(
    val number: Long,
    val sizeBytes: Long?,
    val isSoftDeleted: Boolean = false,
  ) {
    init {
      require(number > 0) { "An exact object generation is required" }
      require(sizeBytes == null || sizeBytes >= 0) { "The object size cannot be negative" }
    }
  }

  init {
    require(live != null || archived.isNotEmpty()) { "Empty raw impression file family" }
    require(live?.isSoftDeleted != true) { "A live object cannot be soft-deleted" }
    val generations = archived.mapTo(mutableSetOf()) { it.number }
    require(generations.size == archived.size && (live == null || live.number !in generations)) {
      "A file family cannot contain duplicate generations"
    }
    ScrubObjectVersion(uri, live?.number ?: archived.first().number)
  }

  fun stagingBytes(keepArchives: Boolean): Long {
    val liveBytes = live?.let { it.planningSizeBytes() } ?: 0L
    return if (keepArchives) {
      archived.fold(liveBytes) { size, version ->
        if (version.isSoftDeleted) size else Math.addExact(size, version.planningSizeBytes())
      }
    } else {
      liveBytes
    }
  }

  private fun Generation.planningSizeBytes(): Long =
    checkNotNull(sizeBytes) { "A file size is required to plan a deletion batch" }
}

data class ImpressionScrubBatch(val index: Long, val families: List<ImpressionScrubFileFamily>)

/**
 * Packs object families in inventory order up to the configured file and byte limits. An object
 * family is indivisible, so a family over the byte budget gets its own batch. Impression dates do
 * not affect grouping or the deletion cutoff.
 */
class ImpressionScrubBatchPlanner(
  private val limits: ImpressionScrubBatchLimits,
  private val keepArchives: Boolean = true,
) {
  fun plan(
    inventory: Flow<ImpressionScrubFileFamily>,
    onAssigned: suspend (ImpressionScrubFileFamily, Long) -> Unit = { _, _ -> },
  ): Flow<ImpressionScrubBatch> = flow {
    var batchIndex = 0L
    var families = mutableListOf<ImpressionScrubFileFamily>()
    var sizeBytes = 0L

    suspend fun flush() {
      if (families.isEmpty()) return
      emit(ImpressionScrubBatch(batchIndex, families))
      batchIndex = Math.incrementExact(batchIndex)
      families = mutableListOf()
      sizeBytes = 0L
    }

    inventory.collect { family ->
      val stagingBytes = family.stagingBytes(keepArchives)
      if (families.isNotEmpty() && stagingBytes > limits.maxBytesPerBatch - sizeBytes) {
        flush()
      }
      onAssigned(family, batchIndex)
      families += family
      sizeBytes = Math.addExact(sizeBytes, stagingBytes)
      if (families.size == limits.maxFilesPerBatch || sizeBytes >= limits.maxBytesPerBatch) {
        flush()
      }
    }
    flush()
  }
}
