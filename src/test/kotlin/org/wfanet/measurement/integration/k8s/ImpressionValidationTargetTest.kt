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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.type.interval
import java.io.File
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import kotlin.test.assertFailsWith
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.eventGroup
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.integration.testing.ImpressionValidationCases.Verdict

@RunWith(JUnit4::class)
class ImpressionValidationTargetTest {
  @get:Rule val temporaryFolder = TemporaryFolder()

  private fun target(vararg lines: String): ImpressionValidationTarget {
    val file: File = temporaryFolder.newFile()
    file.writeText(lines.joinToString("\n"))
    return ImpressionValidationTarget(file)
  }

  @Test
  fun `target reads fields and the interval`() {
    val target =
      target("entity_id=123", "start_epoch_seconds=3600", "end_epoch_seconds=90000", "extra=x")

    assertThat(target.string("entity_id")).isEqualTo("123")
    assertThat(target.interval())
      .isEqualTo(
        interval {
          startTime = Instant.ofEpochSecond(3600).toProtoTime()
          endTime = Instant.ofEpochSecond(90000).toProtoTime()
        }
      )
  }

  @Test
  fun `target error names the field but not its value`() {
    val target = target("expected_impressions=not-a-number")

    val missing = assertFailsWith<IllegalStateException> { target.string("entity_id") }
    val malformed = assertFailsWith<IllegalStateException> { target.long("expected_impressions") }

    assertThat(missing).hasMessageThat().contains("entity_id")
    assertThat(malformed).hasMessageThat().contains("expected_impressions")
    assertThat(malformed).hasMessageThat().doesNotContain("not-a-number")
  }

  @Test
  fun `target rejects an empty interval`() {
    val target = target("start_epoch_seconds=10", "end_epoch_seconds=10")

    assertFailsWith<IllegalStateException> { target.interval() }
  }

  @Test
  fun `campaign digest depends on the entity and interval`() {
    val campaign = campaign("123", start = 0, end = DAY)

    assertThat(campaign.digest).hasLength(16)
    assertThat(campaign("123", start = 0, end = DAY).digest).isEqualTo(campaign.digest)
    assertThat(campaign("124", start = 0, end = DAY).digest).isNotEqualTo(campaign.digest)
    assertThat(campaign("123", start = 0, end = 2 * DAY).digest).isNotEqualTo(campaign.digest)
    assertThat(campaign.digestWith("a")).isNotEqualTo(campaign.digestWith("b"))
  }

  @Test
  fun `campaign reporting interval spans whole days from a whole hour`() {
    val interval = campaign("123", start = 18 * HOUR, end = 3 * DAY + 18 * HOUR).reportingInterval()

    assertThat(interval.reportStart.year).isEqualTo(1970)
    assertThat(interval.reportStart.day).isEqualTo(1)
    assertThat(interval.reportStart.hours).isEqualTo(18)
    assertThat(interval.reportStart.timeZone.id).isEqualTo("UTC")
    assertThat(interval.reportEnd.day).isEqualTo(4)
  }

  @Test
  fun `campaign reporting interval rejects partial days`() {
    assertFailsWith<IllegalStateException> {
      campaign("123", start = 18 * HOUR, end = 3 * DAY + 20 * HOUR).reportingInterval()
    }
  }

  @Test
  fun `manifest round trips with its bands`() {
    assertThat(ImpressionValidationManifest.parse(MANIFEST.toByteString())).isEqualTo(MANIFEST)
  }

  @Test
  fun `manifest needs every verdict`() {
    assertFailsWith<IllegalArgumentException> {
      ImpressionValidationManifest(mapOf(Verdict.PASS to "a/pass-1"), BANDS)
    }
  }

  @Test
  fun `bands come from the impression validation params`() {
    val params =
      ImpressionValidationParams.newBuilder()
        .apply {
          warningBuilder.thresholdFraction = 0.02
          warningBuilder.minimumAbsoluteDeviation = 100
          failureBuilder.thresholdFraction = 0.1
          failureBuilder.minimumAbsoluteDeviation = 100
        }
        .build()

    assertThat(ImpressionValidationBands.of(params)).isEqualTo(BANDS)
  }

  @Test
  fun `checkBands passes for the seeded bands`() {
    ImpressionValidationManifest.parse(MANIFEST.toByteString()).checkBands(BANDS)
  }

  @Test
  fun `checkBands fails when any band changed`() {
    val changed =
      listOf(
        BANDS.copy(warningThresholdFraction = 0.03),
        BANDS.copy(warningMinimumAbsoluteDeviation = 101),
        BANDS.copy(failureThresholdFraction = 0.2),
        BANDS.copy(failureMinimumAbsoluteDeviation = 0),
      )

    for (bands in changed) {
      val exception = assertFailsWith<IllegalStateException> { MANIFEST.checkBands(bands) }
      assertThat(exception).hasMessageThat().isEqualTo(ImpressionValidationManifest.BANDS_CHANGED)
    }
  }

  @Test
  fun `manifest without bands asks to reseed`() {
    val exception =
      assertFailsWith<IllegalStateException> {
        ImpressionValidationManifest.parse(
          ByteString.copyFromUtf8("pass=a/pass-1\nwarning=a/warning-2\nfail=a/fail-3\n")
        )
      }

    assertThat(exception).hasMessageThat().isEqualTo(ImpressionValidationManifest.BANDS_CHANGED)
  }

  @Test
  fun `manifest records the current fixture version`() {
    assertThat(ImpressionValidationManifest.parse(MANIFEST.toByteString()).version)
      .isEqualTo(ImpressionValidationManifest.CURRENT_VERSION)
  }

  @Test
  fun `checkCurrent passes for current fixtures and the seeded bands`() {
    ImpressionValidationManifest.parse(MANIFEST.toByteString()).checkCurrent(BANDS)
  }

  @Test
  fun `checkCurrent fails for a manifest without a version`() {
    val unversioned =
      ImpressionValidationManifest.parse(
        ByteString.copyFromUtf8(
          MANIFEST.toByteString()
            .toStringUtf8()
            .lines()
            .filterNot { it.startsWith("version=") }
            .joinToString("\n")
        )
      )

    assertThat(unversioned).isNotEqualTo(MANIFEST)
    val exception = assertFailsWith<IllegalStateException> { unversioned.checkCurrent(BANDS) }
    assertThat(exception).hasMessageThat().isEqualTo(ImpressionValidationManifest.FORMAT_CHANGED)
  }

  @Test
  fun `checkCurrent fails when the bands changed`() {
    val exception =
      assertFailsWith<IllegalStateException> {
        MANIFEST.checkCurrent(BANDS.copy(failureThresholdFraction = 0.2))
      }

    assertThat(exception).hasMessageThat().isEqualTo(ImpressionValidationManifest.BANDS_CHANGED)
  }

  @Test
  fun `impressionTimes spreads the count over the interval`() {
    val interval = interval(start = 18 * HOUR, end = 2 * DAY + 6 * HOUR)

    val times = impressionTimes(interval, 1000)

    val all = times.values.flatten()
    assertThat(all).hasSize(1000)
    assertThat(all).isInOrder()
    assertThat(all.first()).isEqualTo(Instant.ofEpochSecond(18 * HOUR))
    assertThat(
        all.all {
          it >= Instant.ofEpochSecond(18 * HOUR) && it < Instant.ofEpochSecond(2 * DAY + 6 * HOUR)
        }
      )
      .isTrue()
  }

  @Test
  fun `impressionTimes groups partial first and last days by UTC date`() {
    // 6 hours on Jan 1, all of Jan 2 and 6 hours on Jan 3: 36 hours in total.
    val times = impressionTimes(interval(start = 18 * HOUR, end = 2 * DAY + 6 * HOUR), 36)

    assertThat(times.keys)
      .containsExactly(LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2), LocalDate.of(1970, 1, 3))
      .inOrder()
    assertThat(times.mapValues { it.value.size })
      .containsExactly(
        LocalDate.of(1970, 1, 1),
        6,
        LocalDate.of(1970, 1, 2),
        24,
        LocalDate.of(1970, 1, 3),
        6,
      )
    for ((date, dayTimes) in times) {
      assertThat(dayTimes.map { it.atZone(ZoneOffset.UTC).toLocalDate() }.toSet())
        .containsExactly(date)
    }
  }

  @Test
  fun `impressionTimes keeps a single-day interval on one date`() {
    val times = impressionTimes(interval(start = 2 * HOUR, end = 5 * HOUR), 7)

    assertThat(times.keys).containsExactly(LocalDate.of(1970, 1, 1))
    assertThat(times.getValue(LocalDate.of(1970, 1, 1))).hasSize(7)
  }

  @Test
  fun `impressionTimes omits days without an impression when the count is smaller than the days`() {
    val times = impressionTimes(interval(start = 0, end = 10 * DAY), 3)

    assertThat(times.values.flatten())
      .containsExactly(
        Instant.ofEpochSecond(0),
        Instant.ofEpochSecond(10 * DAY / 3),
        Instant.ofEpochSecond(2 * 10 * DAY / 3),
      )
      .inOrder()
    assertThat(times).hasSize(3)
  }

  @Test
  fun `impressionTimes rejects a non-positive count`() {
    assertFailsWith<IllegalArgumentException> { impressionTimes(interval(start = 0, end = DAY), 0) }
  }

  @Test
  fun `campaignEventGroup finds the EventGroup with the campaign's entity key`() {
    val campaign = eventGroup("campaign", "123", "a")
    val groups = listOf(eventGroup("ad", "123", "b"), eventGroup("campaign", "456", "c"), campaign)

    assertThat(campaignEventGroup(groups, "123")).isEqualTo(campaign)
  }

  @Test
  fun `campaignEventGroup returns null without a match`() {
    assertThat(campaignEventGroup(listOf(eventGroup("ad", "123", "a")), "123")).isNull()
  }

  @Test
  fun `campaignEventGroup fails when the entity key is duplicated`() {
    val groups = listOf(eventGroup("campaign", "123", "a"), eventGroup("campaign", "123", "b"))

    assertFailsWith<IllegalStateException> { campaignEventGroup(groups, "123") }
  }

  private fun eventGroup(entityType: String, entityId: String, id: String): EventGroup =
    eventGroup {
      name = "dataProviders/p/eventGroups/$id"
      entityKey =
        EventGroupKt.entityKey {
          this.entityType = entityType
          this.entityId = entityId
        }
    }

  private fun interval(start: Long, end: Long) = interval {
    startTime = Instant.ofEpochSecond(start).toProtoTime()
    endTime = Instant.ofEpochSecond(end).toProtoTime()
  }

  private fun campaign(entityId: String, start: Long, end: Long) =
    ImpressionValidationCampaign(
      entityId,
      interval {
        startTime = Instant.ofEpochSecond(start).toProtoTime()
        endTime = Instant.ofEpochSecond(end).toProtoTime()
      },
    )

  companion object {
    private val BANDS =
      ImpressionValidationBands(
        warningThresholdFraction = 0.02,
        warningMinimumAbsoluteDeviation = 100,
        failureThresholdFraction = 0.1,
        failureMinimumAbsoluteDeviation = 100,
      )
    private val MANIFEST =
      ImpressionValidationManifest(
        mapOf(
          Verdict.PASS to "a/pass-1",
          Verdict.WARNING to "a/warning-2",
          Verdict.FAIL to "a/fail-3",
        ),
        BANDS,
      )
    private const val HOUR = 3600L
    private const val DAY = 24 * HOUR
  }
}
