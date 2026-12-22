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

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage

/** Records fixture objects before their first upload. Callers serialize fixture runs. */
internal class ImpressionScrubFixtureRawSeeds(
  private val storage: Storage,
  private val bucket: String,
) {
  data class Plan(val marker: BlobId, val rawNames: List<String>, val doneName: String) {
    val ownershipMetadata: Map<String, String>
      get() = mapOf("edpa-seed-marker-generation" to checkNotNull(marker.generation).toString())

    fun rawUri(rawName: String): String = "gs://${marker.bucket}/$rawName"

    val doneUri: String
      get() = "gs://${marker.bucket}/$doneName"
  }

  data class Cleanup(val plan: Plan, val unregistered: Map<String, List<BlobId>>)

  fun begin(rawName: String): Plan {
    val suffix = rawName.removePrefix(RAW_PREFIX).removeSuffix(".parquet")
    check(rawName == "$RAW_PREFIX$suffix.parquet" && SEED_SUFFIX.matches(suffix))
    return beginRecord(suffix)
  }

  fun beginScale(runId: String, batch: Int, files: Int): Plan {
    check(RUN_ID.matches(runId))
    check(batch in 0 until MAX_SCALE_BATCHES && files in 1..SCALE_BATCH_SIZE)
    return beginRecord("scale/$runId/$batch-$files")
  }

  private fun beginRecord(suffix: String): Plan {
    val marker =
      storage.create(
        BlobInfo.newBuilder(bucket, "$PLAN_PREFIX$suffix").build(),
        byteArrayOf(),
        Storage.BlobTargetOption.doesNotExist(),
      )
    return plan(marker.blobId)
  }

  fun pending(): List<Plan> =
    storage.list(bucket, Storage.BlobListOption.prefix(PLAN_PREFIX)).iterateAll().map {
      plan(it.blobId)
    }

  fun requireOwnedDone(plan: Plan, generation: Long) {
    check(generation > 0)
    val id = BlobId.of(bucket, plan.doneName, generation)
    val done = checkNotNull(storage.get(id)) { "The seed's exact completion marker is missing" }
    check(done.blobId == id && isOwned(done, plan)) {
      "Incomplete upload does not belong to the recorded fixture seed"
    }
  }

  /** Build the complete cleanup plan before deleting any versions. */
  fun inspect(plans: List<Plan>, registered: Map<String, Set<Long>>): List<Cleanup> {
    val live =
      storage
        .list(bucket, Storage.BlobListOption.prefix(RAW_PREFIX))
        .iterateAll()
        .filter { it.name.endsWith(".parquet") }
        .associateBy { it.name }
    val byRawName = plans.flatMap { plan -> plan.rawNames.map { it to plan } }.toMap()
    for ((name, blob) in live) {
      val pins = registered["gs://$bucket/$name"].orEmpty()
      if (pins.isEmpty()) {
        val pending =
          checkNotNull(byRawName[name]) { "Unregistered synthetic file has no seed record: $name" }
        check(isOwned(blob, pending)) {
          "Unregistered synthetic file does not match its seed record: $name"
        }
      } else {
        check(blob.generation in pins) { "Live synthetic file generation is not registered: $name" }
      }
    }
    return plans.map { plan ->
      val unregistered = buildMap {
        for (name in plan.rawNames) {
          if (!registered[plan.rawUri(name)].isNullOrEmpty()) {
            check(name in live) { "Registered synthetic seed has no live generation: $name" }
            continue
          }
          val versions = listVersions(name)
          check(versions.all { it.generation > 0 && isOwned(it, plan) }) {
            "Unregistered raw generations cannot be attributed to the interrupted fixture seed: $name"
          }
          live[name]?.let { active ->
            check(versions.any { it.blobId == active.blobId }) {
              "Synthetic raw inventory changed during recovery: $name"
            }
          }
          put(name, versions.map { it.blobId })
        }
      }
      Cleanup(plan, unregistered)
    }
  }

  fun finish(plan: Plan) {
    deleteExact(plan.marker)
  }

  fun apply(cleanup: List<Cleanup>) {
    for ((plan, unregistered) in cleanup) {
      for ((name, versions) in unregistered) {
        for (version in versions) deleteExact(version)
        check(listVersions(name).isEmpty()) {
          "Interrupted synthetic file remains recoverable: $name"
        }
      }
      finish(plan)
    }
  }

  private fun plan(marker: BlobId): Plan {
    val suffix = marker.name.removePrefix(PLAN_PREFIX)
    check(
      marker.bucket == bucket &&
        marker.name == "$PLAN_PREFIX$suffix" &&
        (marker.generation ?: 0L) > 0
    ) {
      "Unrecognized synthetic seed record"
    }
    if (SEED_SUFFIX.matches(suffix)) {
      return Plan(marker, listOf("$RAW_PREFIX$suffix.parquet"), "fixture-done/$suffix")
    }
    val (runId, batchNumber, batchSize) =
      checkNotNull(SCALE_SUFFIX.matchEntire(suffix)) { "Unrecognized synthetic seed record" }
        .destructured
    val batch = batchNumber.toInt()
    val fileCount = batchSize.toInt()
    check(batch < MAX_SCALE_BATCHES && fileCount in 1..SCALE_BATCH_SIZE)
    val first = batch * SCALE_BATCH_SIZE
    val names =
      (first until first + fileCount).map { index ->
        "${RAW_PREFIX}$SCALE_DATE/scale/$runId/" + index.toString().padStart(5, '0') + ".parquet"
      }
    return Plan(marker, names, "fixture-done/scale/$runId/$batch")
  }

  private fun isOwned(blob: Blob, plan: Plan): Boolean =
    blob.bucket == bucket &&
      plan.ownershipMetadata.all { (name, value) -> blob.metadata?.get(name) == value }

  private fun listVersions(rawName: String): List<Blob> =
    storage
      .list(bucket, Storage.BlobListOption.prefix(rawName), Storage.BlobListOption.versions(true))
      .iterateAll()
      .filter { it.name == rawName }

  private fun deleteExact(id: BlobId) {
    check(id.bucket == bucket && (id.generation ?: 0L) > 0)
    storage.delete(id, Storage.BlobSourceOption.generationMatch(checkNotNull(id.generation)))
  }

  companion object {
    private const val RAW_PREFIX = "raw/"
    private const val PLAN_PREFIX = "fixture-raw-seeds/"
    const val SCALE_DATE = "2026-01-03"
    const val SCALE_BATCH_SIZE = 100
    private const val MAX_SCALE_BATCHES = 200
    private val RUN_ID = Regex("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    private val SEED_SUFFIX = Regex("2026-01-0[12]/$RUN_ID")
    private val SCALE_SUFFIX = Regex("scale/($RUN_ID)/(0|[1-9][0-9]{0,2})-([1-9][0-9]{0,2})")
  }
}
