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
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.BUCKET

/** Records fixture objects before their first upload. Callers serialize fixture runs. */
internal class ImpressionScrubFixtureRawSeeds(private val storage: Storage) {
  data class Plan(val marker: BlobId, val rawName: String, val doneName: String) {
    val ownershipMetadata: Map<String, String>
      get() = mapOf("edpa-seed-marker-generation" to checkNotNull(marker.generation).toString())

    val rawUri: String
      get() = "gs://$BUCKET/$rawName"

    val doneUri: String
      get() = "gs://$BUCKET/$doneName"
  }

  data class Cleanup(val plan: Plan, val unregistered: List<BlobId>?)

  fun begin(rawName: String): Plan {
    val suffix = rawName.removePrefix(RAW_PREFIX).removeSuffix(".parquet")
    check(rawName == "$RAW_PREFIX$suffix.parquet" && SEED_SUFFIX.matches(suffix))
    val marker =
      storage.create(
        BlobInfo.newBuilder(BUCKET, "$PLAN_PREFIX$suffix").build(),
        byteArrayOf(),
        Storage.BlobTargetOption.doesNotExist(),
      )
    return plan(marker.blobId)
  }

  fun pending(): List<Plan> =
    storage.list(BUCKET, Storage.BlobListOption.prefix(PLAN_PREFIX)).iterateAll().map {
      plan(it.blobId)
    }

  fun requireOwnedDone(plan: Plan, generation: Long) {
    check(generation > 0)
    val id = BlobId.of(BUCKET, plan.doneName, generation)
    val done = checkNotNull(storage.get(id)) { "The seed's exact completion marker is missing" }
    check(done.blobId == id && isOwned(done, plan)) {
      "Incomplete upload does not belong to the recorded fixture seed"
    }
  }

  /** Build the complete cleanup plan before deleting any versions. */
  fun inspect(plans: List<Plan>, registered: Map<String, Set<Long>>): List<Cleanup> {
    val live =
      storage
        .list(BUCKET, Storage.BlobListOption.prefix(RAW_PREFIX))
        .iterateAll()
        .filter { it.name.endsWith(".parquet") }
        .associateBy { it.name }
    val byRawName = plans.associateBy { it.rawName }
    for ((name, blob) in live) {
      val pins = registered["gs://$BUCKET/$name"].orEmpty()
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
      if (!registered[plan.rawUri].isNullOrEmpty()) {
        check(plan.rawName in live) { "Registered synthetic seed has no live generation" }
        Cleanup(plan, null)
      } else {
        val versions = listVersions(plan)
        check(versions.all { it.generation > 0 && isOwned(it, plan) }) {
          "Unregistered raw generations cannot be attributed to the interrupted fixture seed"
        }
        live[plan.rawName]?.let { active ->
          check(versions.any { it.blobId == active.blobId }) {
            "Synthetic raw inventory changed during recovery"
          }
        }
        Cleanup(plan, versions.map { it.blobId })
      }
    }
  }

  fun finish(plan: Plan) {
    deleteExact(plan.marker)
  }

  fun apply(cleanup: List<Cleanup>) {
    for ((plan, unregistered) in cleanup) {
      if (unregistered != null) {
        for (version in unregistered) deleteExact(version)
        check(listVersions(plan).isEmpty()) { "Interrupted synthetic files remain recoverable" }
      }
      finish(plan)
    }
  }

  private fun plan(marker: BlobId): Plan {
    val suffix = marker.name.removePrefix(PLAN_PREFIX)
    check(
      marker.bucket == BUCKET &&
        marker.name == "$PLAN_PREFIX$suffix" &&
        SEED_SUFFIX.matches(suffix) &&
        (marker.generation ?: 0L) > 0
    ) {
      "Unrecognized synthetic seed record"
    }
    return Plan(marker, "$RAW_PREFIX$suffix.parquet", "fixture-done/$suffix")
  }

  private fun isOwned(blob: Blob, plan: Plan): Boolean =
    blob.bucket == BUCKET &&
      plan.ownershipMetadata.all { (name, value) -> blob.metadata?.get(name) == value }

  private fun listVersions(plan: Plan): List<Blob> =
    storage
      .list(
        BUCKET,
        Storage.BlobListOption.prefix(plan.rawName),
        Storage.BlobListOption.versions(true),
      )
      .iterateAll()
      .filter { it.name == plan.rawName }

  private fun deleteExact(id: BlobId) {
    check(id.bucket == BUCKET && (id.generation ?: 0L) > 0)
    storage.delete(id, Storage.BlobSourceOption.generationMatch(checkNotNull(id.generation)))
  }

  companion object {
    private const val RAW_PREFIX = "raw/"
    private const val PLAN_PREFIX = "fixture-raw-seeds/"
    private val SEED_SUFFIX =
      Regex("2026-01-0[12]/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
  }
}
