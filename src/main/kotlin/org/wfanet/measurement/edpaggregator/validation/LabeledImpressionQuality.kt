/*
 * Copyright 2026 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.validation

import kotlin.math.abs

/** Bounded, diagnostic-only counters. A baseline is tied to a provider and exact model binding. */
class LabeledImpressionQuality(private val baseline: Baseline?) {
  data class Baseline(
    val minVid: Long,
    val maxVid: Long,
    val impressions: Long,
    val maxHashBucketShare: Double,
    val rangeShares: List<Double>,
  ) {
    init {
      require(minVid > 0 && maxVid >= minVid)
      require(impressions >= 0 && maxHashBucketShare in 0.0..1.0)
      require(rangeShares.size == RANGE_BUCKETS && rangeShares.all { it in 0.0..1.0 })
      require(abs(rangeShares.sum() - 1.0) < 1e-6)
    }
  }

  data class Signals(val concentration: Boolean = false, val shift: Boolean = false)

  private val hashCounts = LongArray(1024)
  private val ranges = LongArray(RANGE_BUCKETS)
  private var total = 0L

  fun add(vid: Long) {
    val baseline = baseline ?: return
    val hash = (vid xor (vid ushr 32)) * -7046029254386353131L
    hashCounts[(hash ushr 54).toInt()]++
    val fraction =
      (vid.toDouble() - baseline.minVid) / (baseline.maxVid.toDouble() - baseline.minVid + 1)
    ranges[(fraction * RANGE_BUCKETS).toInt().coerceIn(ranges.indices)]++
    total++
  }

  fun compare(): Signals {
    val baseline = baseline ?: return Signals()
    if (total < MIN_IMPRESSIONS || baseline.impressions < MIN_IMPRESSIONS) return Signals()
    val concentration = hashCounts.max().toDouble() / total
    val distance =
      ranges.indices.sumOf { abs(ranges[it].toDouble() / total - baseline.rangeShares[it]) } / 2
    return Signals(concentration > baseline.maxHashBucketShare + 0.10, distance > 0.25)
  }

  companion object {
    const val RANGE_BUCKETS = 16
    private const val MIN_IMPRESSIONS = 1000
  }
}
