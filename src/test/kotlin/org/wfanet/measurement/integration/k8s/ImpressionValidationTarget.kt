/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.k8s

import com.google.protobuf.ByteString
import com.google.type.Interval
import com.google.type.date
import com.google.type.dateTime
import com.google.type.interval
import com.google.type.timeZone
import java.io.File
import java.io.StringReader
import java.io.StringWriter
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.Properties
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.integration.testing.ImpressionValidationCases
import org.wfanet.measurement.integration.testing.ImpressionValidationCases.Verdict
import org.wfanet.measurement.reporting.v2alpha.ReportingInterval
import org.wfanet.measurement.reporting.v2alpha.reportingInterval

/**
 * Fields of the impression validation target, a properties file the workflow writes from the
 * `META_IMPRESSION_QUERY_CONFIG_CONTENT` secret's `test` object.
 *
 * The values name a real campaign and its impression count, so errors name the field, never the
 * value.
 */
class ImpressionValidationTarget(file: File) {
  private val properties = Properties().apply { file.reader().use { load(it) } }

  fun string(name: String): String =
    checkNotNull(properties.getProperty(name)?.trim()?.takeIf { it.isNotEmpty() }) {
      "$name is missing from the impression validation target"
    }

  fun long(name: String): Long =
    string(name).toLongOrNull()
      ?: throw IllegalStateException("$name in the impression validation target is not an integer")

  /** The campaign's interval, from `start_epoch_seconds` to `end_epoch_seconds`. */
  fun interval(): Interval {
    val start = long("start_epoch_seconds")
    val end = long("end_epoch_seconds")
    check(start < end) { "The impression validation interval is empty" }
    return interval {
      startTime = Instant.ofEpochSecond(start).toProtoTime()
      endTime = Instant.ofEpochSecond(end).toProtoTime()
    }
  }
}

/**
 * The Meta campaign whose impressions the deployed impression-query function counts, over the
 * interval its EventGroup declares.
 *
 * Never log [entityId]: it is advertiser data and the test log is public.
 *
 * @property digest stable, non-reversible name for the campaign and interval in resource IDs
 */
class ImpressionValidationCampaign(val entityId: String, val interval: Interval) {
  private val identity =
    "$ENTITY_TYPE/$entityId/${interval.startTime.seconds}/${interval.endTime.seconds}"
  val digest: String = digestOf(identity)

  /**
   * Digest of the campaign and [suffix], which keeps a small value such as a count from being
   * recovered by trying each candidate.
   */
  fun digestWith(suffix: String): String = digestOf("$identity/$suffix")

  /**
   * The campaign's interval as a BasicReport interval, which starts on a whole UTC hour and ends at
   * that hour on its end date.
   */
  fun reportingInterval(): ReportingInterval {
    val start = interval.startTime.toInstant().atZone(ZoneOffset.UTC)
    val end = interval.endTime.toInstant().atZone(ZoneOffset.UTC)
    check(
      start.minute == 0 &&
        start.second == 0 &&
        end.minute == 0 &&
        end.second == 0 &&
        start.hour == end.hour
    ) {
      "The impression validation interval must start and end at the same whole UTC hour"
    }
    return reportingInterval {
      reportStart = dateTime {
        year = start.year
        month = start.monthValue
        day = start.dayOfMonth
        hours = start.hour
        timeZone = timeZone { id = "UTC" }
      }
      reportEnd = date {
        year = end.year
        month = end.monthValue
        day = end.dayOfMonth
      }
    }
  }

  companion object {
    /** Entity type of the campaign's EventGroup; the target maps a Halo entity to a campaign. */
    const val ENTITY_TYPE = "campaign"

    private fun digestOf(value: String): String =
      MessageDigest.getInstance("SHA-256").digest(value.toByteArray()).take(8).joinToString("") {
        "%02x".format(it)
      }
  }
}

/**
 * The tolerance bands that [ImpressionValidationCases.fulfilledCounts] places the fixture counts
 * around.
 */
data class ImpressionValidationBands(
  val warningThresholdFraction: Double,
  val warningMinimumAbsoluteDeviation: Long,
  val failureThresholdFraction: Double,
  val failureMinimumAbsoluteDeviation: Long,
) {
  companion object {
    fun of(params: ImpressionValidationParams): ImpressionValidationBands =
      ImpressionValidationBands(
        warningThresholdFraction = params.warning.thresholdFraction,
        warningMinimumAbsoluteDeviation = params.warning.minimumAbsoluteDeviation,
        failureThresholdFraction = params.failure.thresholdFraction,
        failureMinimumAbsoluteDeviation = params.failure.minimumAbsoluteDeviation,
      )
  }
}

/**
 * Where the seeded fixture of each verdict lives, relative to the storage bucket, and the tolerance
 * bands its counts were placed around.
 *
 * The seeding job writes it only after every fixture is complete, so the cloud test never reads a
 * partial fixture. A fixture's path is a digest of its count, so the manifest reveals no count.
 *
 * @property version the [CURRENT_VERSION] of the fixture format the fixtures were written in
 */
data class ImpressionValidationManifest(
  val prefixes: Map<Verdict, String>,
  val bands: ImpressionValidationBands,
  val version: Int = CURRENT_VERSION,
) {
  init {
    require(prefixes.keys == Verdict.entries.toSet()) {
      "The manifest needs a fixture for each of ${Verdict.entries}"
    }
  }

  /** Fails unless the fixtures were seeded for the [current] bands. */
  fun checkBands(current: ImpressionValidationBands) {
    check(bands == current) { BANDS_CHANGED }
  }

  /** Fails unless the fixtures are in the current format and were seeded for [bands]. */
  fun checkCurrent(bands: ImpressionValidationBands) {
    check(version == CURRENT_VERSION) { FORMAT_CHANGED }
    checkBands(bands)
  }

  fun toByteString(): ByteString {
    val properties = Properties()
    properties.setProperty(VERSION, version.toString())
    for ((verdict, prefix) in prefixes) {
      properties.setProperty(verdict.slug, prefix)
    }
    properties.setProperty(WARNING_FRACTION, bands.warningThresholdFraction.toString())
    properties.setProperty(WARNING_MINIMUM, bands.warningMinimumAbsoluteDeviation.toString())
    properties.setProperty(FAILURE_FRACTION, bands.failureThresholdFraction.toString())
    properties.setProperty(FAILURE_MINIMUM, bands.failureMinimumAbsoluteDeviation.toString())
    val writer = StringWriter()
    properties.store(writer, null)
    return ByteString.copyFromUtf8(writer.toString())
  }

  companion object {
    /**
     * Version of how the fixtures are written, such as their events, VIDs and layout. Increment it
     * whenever that changes, so existing fixtures are seeded again.
     */
    const val CURRENT_VERSION = 1
    const val BANDS_CHANGED =
      "The tolerance bands changed since the fixtures were seeded. Rerun the Seed Impression " +
        "Validation Fixtures workflow."
    const val FORMAT_CHANGED =
      "The fixtures were seeded in an older format. Rerun the Seed Impression Validation " +
        "Fixtures workflow."
    private const val VERSION = "version"
    private const val WARNING_FRACTION = "warning_threshold_fraction"
    private const val WARNING_MINIMUM = "warning_minimum_absolute_deviation"
    private const val FAILURE_FRACTION = "failure_threshold_fraction"
    private const val FAILURE_MINIMUM = "failure_minimum_absolute_deviation"

    fun parse(content: ByteString): ImpressionValidationManifest {
      val properties = Properties().apply { load(StringReader(content.toStringUtf8())) }
      fun property(name: String): String =
        checkNotNull(properties.getProperty(name)?.takeIf { it.isNotBlank() }) {
          "The impression validation manifest has no $name"
        }
      // A manifest from before bands were recorded cannot show which bands its counts used.
      fun number(name: String): String =
        checkNotNull(properties.getProperty(name)?.takeIf { it.isNotBlank() }) { BANDS_CHANGED }
      return ImpressionValidationManifest(
        Verdict.entries.associateWith { verdict -> property(verdict.slug) },
        ImpressionValidationBands(
          warningThresholdFraction = number(WARNING_FRACTION).toDouble(),
          warningMinimumAbsoluteDeviation = number(WARNING_MINIMUM).toLong(),
          failureThresholdFraction = number(FAILURE_FRACTION).toDouble(),
          failureMinimumAbsoluteDeviation = number(FAILURE_MINIMUM).toLong(),
        ),
        // A manifest without a valid version is older than any current format.
        version = properties.getProperty(VERSION)?.trim()?.toIntOrNull() ?: 0,
      )
    }
  }
}

val Verdict.slug: String
  get() = name.lowercase()

/**
 * Returns the EventGroup in [groups] with the campaign's entity key, or null if there is none.
 *
 * @throws IllegalStateException if more than one EventGroup has that key
 */
fun campaignEventGroup(groups: List<EventGroup>, entityId: String): EventGroup? {
  val matches =
    groups.filter {
      it.entityKey.entityType == ImpressionValidationCampaign.ENTITY_TYPE &&
        it.entityKey.entityId == entityId
    }
  check(matches.size <= 1) { "${matches.size} EventGroups have the campaign's entity key" }
  return matches.singleOrNull()
}

/**
 * Returns the times of [count] impressions spread evenly over [interval], grouped by UTC date in
 * date order.
 *
 * Impression i is at `start + floor(i * span / count)` seconds, so every time lies in `[start,
 * end)`. Dates without an impression are omitted.
 */
fun impressionTimes(interval: Interval, count: Long): Map<LocalDate, List<Instant>> {
  require(count > 0) { "The impression count must be positive" }
  val start = interval.startTime.toInstant()
  val span = Duration.between(start, interval.endTime.toInstant()).seconds
  require(span > 0) { "The interval must span at least one second" }
  val times = LinkedHashMap<LocalDate, MutableList<Instant>>()
  for (index in 0 until count) {
    val time = start.plusSeconds(Math.floorDiv(Math.multiplyExact(index, span), count))
    times.getOrPut(time.atZone(ZoneOffset.UTC).toLocalDate()) { mutableListOf() } += time
  }
  return times
}
