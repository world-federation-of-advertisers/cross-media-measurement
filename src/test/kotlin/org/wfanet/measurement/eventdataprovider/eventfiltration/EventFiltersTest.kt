// Copyright 2022 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.eventdataprovider.eventfiltration

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Message
import java.time.Duration
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Banner
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestingOnly
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.VersionedEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.testEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.versionedCommon
import org.wfanet.measurement.api.v2alpha.event_templates.testing.versionedEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.video
import org.wfanet.measurement.common.toProtoDuration
import org.wfanet.measurement.eventdataprovider.eventfiltration.EventFilters.compilePopulationProgram
import org.wfanet.measurement.eventdataprovider.eventfiltration.EventFilters.compileProgram
import org.wfanet.measurement.eventdataprovider.eventfiltration.EventFilters.compileVersionedProgram
import org.wfanet.measurement.eventdataprovider.eventfiltration.validation.EventFilterValidationException

@RunWith(JUnit4::class)
class EventFiltersTest {
  private fun exampleEventWithAge(): Message {
    return testEvent {
      person = person { ageGroup = Person.AgeGroup.YEARS_18_TO_34 }
      videoAd = video { length = Duration.ofMinutes(5).withSeconds(11).toProtoDuration() }
    }
  }

  @Test
  fun `matches returns true when filter expression matches event`() {
    val program = compileProgram(TestEvent.getDescriptor(), "person.age_group == 1")
    val event = exampleEventWithAge()
    assertThat(EventFilters.matches(event, program)).isTrue()
  }

  @Test
  fun `matches returns false when filter expression does not match event`() {
    val program = compileProgram(TestEvent.getDescriptor(), "person.age_group == 2")
    val event = exampleEventWithAge()
    assertThat(EventFilters.matches(event, program)).isFalse()
  }

  @Test
  fun `matches returns true for default value when evaluated field is not set`() {
    val program = compileProgram(TestEvent.getDescriptor(), "person.age_group == 0")
    val event = TestEvent.getDefaultInstance()
    assertThat(EventFilters.matches(event, program)).isTrue()
  }

  @Test
  fun `matches returns true for has macro when evaluated field is set`() {
    val program = compileProgram(TestEvent.getDescriptor(), "has(person.age_group)")
    val event = exampleEventWithAge()
    assertThat(EventFilters.matches(event, program)).isTrue()
  }

  @Test
  fun `matches returns true when expression is empty`() {
    val program = compileProgram(TestEvent.getDescriptor(), "")
    val event = exampleEventWithAge()
    assertThat(EventFilters.matches(event, program)).isTrue()
  }

  @Test
  fun `compileProgram throws error when expression is not a conditional`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileProgram(TestEvent.getDescriptor(), "person.age_group")
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.EXPRESSION_IS_NOT_CONDITIONAL)
  }

  @Test
  fun `compileVersionedProgram throws when expression references removed population field`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileVersionedProgram(VersionedEvent.getDescriptor(), "versioned_common.retired == 2", 3)
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
    assertThat(e).hasMessageThat().contains("versioned_common.retired")
  }

  @Test
  fun `compileVersionedProgram throws when expression references later population field`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileVersionedProgram(VersionedEvent.getDescriptor(), "versioned_common.later == 2", 1)
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
    assertThat(e).hasMessageThat().contains("versioned_common.later")
  }

  @Test
  fun `compileVersionedProgram matches population fields present in version`() {
    val program =
      compileVersionedProgram(
        VersionedEvent.getDescriptor(),
        "versioned_common.later == 2 && versioned_common.retired == 2",
        2,
      )
    val event = versionedEvent {
      versionedCommon = versionedCommon {
        later = VersionedCommon.Segment.SEGMENT_B
        retired = VersionedCommon.Segment.SEGMENT_B
      }
    }
    assertThat(EventFilters.matches(event, program)).isTrue()
  }

  @Test
  fun `compileVersionedProgram evaluates conditions on non-population fields`() {
    val program =
      compileVersionedProgram(TestEvent.getDescriptor(), "video_ad.viewed_fraction > 0.5", 1)
    val event = testEvent { videoAd = video { viewedFraction = 0.1 } }
    assertThat(EventFilters.matches(event, program)).isFalse()
  }

  @Test
  fun `matches evaluates template presence checks from the templates the event sets`() {
    val event = testEvent {
      person = person { ageGroup = Person.AgeGroup.YEARS_18_TO_34 }
      bannerAd = Banner.getDefaultInstance()
    }

    assertThat(matches(event, "banner_ad != null")).isTrue()
    assertThat(matches(event, "person != null")).isTrue()
    assertThat(matches(event, "video_ad != null")).isFalse()
    assertThat(matches(event, "testing_only != null")).isFalse()
    assertThat(matches(event, "null != video_ad")).isFalse()
  }

  @Test
  fun `matches evaluates template null comparisons as absence checks`() {
    val event = testEvent { videoAd = video { viewedFraction = 0.75 } }

    assertThat(matches(event, "banner_ad == null")).isTrue()
    assertThat(matches(event, "video_ad == null")).isFalse()
    assertThat(matches(event, "!(banner_ad != null)")).isTrue()
  }

  @Test
  fun `matches selects only events with a declared media template for an all-media filter`() {
    val allMedia = "(banner_ad != null) || (testing_only != null) || (video_ad != null)"

    assertThat(matches(testEvent { bannerAd = Banner.getDefaultInstance() }, allMedia)).isTrue()
    assertThat(matches(testEvent { testingOnly = TestingOnly.getDefaultInstance() }, allMedia))
      .isTrue()
    assertThat(
        matches(
          testEvent { person = person { ageGroup = Person.AgeGroup.YEARS_18_TO_34 } },
          allMedia,
        )
      )
      .isFalse()
  }

  @Test
  fun `matches combines presence checks with field conditions`() {
    val filter = "(video_ad != null && video_ad.viewed_fraction > 0.5) || banner_ad != null"

    assertThat(matches(testEvent { videoAd = video { viewedFraction = 0.75 } }, filter)).isTrue()
    assertThat(matches(testEvent { videoAd = video { viewedFraction = 0.25 } }, filter)).isFalse()
    assertThat(matches(testEvent { bannerAd = Banner.getDefaultInstance() }, filter)).isTrue()
  }

  @Test
  fun `matches reads fields of an unset template as default values`() {
    val event = testEvent { bannerAd = Banner.getDefaultInstance() }

    assertThat(matches(event, "video_ad.viewed_fraction < 0.5")).isTrue()
    assertThat(matches(event, "video_ad.viewed_fraction > 0.5")).isFalse()
  }

  @Test
  fun `compileVersionedProgram evaluates template presence checks`() {
    val program = compileVersionedProgram(TestEvent.getDescriptor(), "video_ad != null", 1)

    assertThat(
        EventFilters.matches(testEvent { videoAd = video { viewedFraction = 0.1 } }, program)
      )
      .isTrue()
    assertThat(EventFilters.matches(testEvent { bannerAd = Banner.getDefaultInstance() }, program))
      .isFalse()
  }

  @Test
  fun `compileProgram with operative fields treats template presence checks as true`() {
    // A privacy bucket event sets only population fields, so it must still match a filter that
    // checks template presence for the bucket to be charged.
    val bucketEvent = testEvent { person = person { ageGroup = Person.AgeGroup.YEARS_18_TO_34 } }
    val operativeFields = setOf("person.age_group", "person.gender")

    for (filter in
      listOf(
        "video_ad != null && person.age_group == 1",
        "video_ad == null && person.age_group == 1",
        "!(banner_ad != null) && person.age_group == 1",
        "(banner_ad != null || video_ad != null) && person.age_group == 1",
        "null != video_ad && person.age_group == 1",
      )) {
      val program = compileProgram(TestEvent.getDescriptor(), filter, operativeFields)
      assertThat(EventFilters.matches(bucketEvent, program)).isTrue()
    }
    val otherAge =
      compileProgram(
        TestEvent.getDescriptor(),
        "video_ad != null && person.age_group == 2",
        operativeFields,
      )
    assertThat(EventFilters.matches(bucketEvent, otherAge)).isFalse()
  }

  @Test
  fun `compilePopulationProgram treats template presence checks as true`() {
    val bucketEvent = testEvent { person = person { ageGroup = Person.AgeGroup.YEARS_18_TO_34 } }
    val program =
      compilePopulationProgram(
        TestEvent.getDescriptor(),
        "video_ad != null && person.age_group == 1",
        1,
      )

    assertThat(EventFilters.matches(bucketEvent, program)).isTrue()
  }

  @Test
  fun `compileProgram throws when expression references the hidden event variable`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileProgram(TestEvent.getDescriptor(), "has(__halo_event__.video_ad)")
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
  }

  @Test
  fun `compileProgram with operative fields throws when expression references the hidden event variable`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileProgram(
          TestEvent.getDescriptor(),
          "has(__halo_event__.video_ad) && person.age_group == 1",
          setOf("person.age_group", "person.gender"),
        )
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
  }

  @Test
  fun `compileProgram throws when a macro contains a template presence check`() {
    for (filter in
      listOf("[1].exists(x, video_ad != null)", "person != null && [1].all(x, video_ad != null)")) {
      val e =
        assertFailsWith(EventFilterValidationException::class) {
          compileProgram(TestEvent.getDescriptor(), filter)
        }
      assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
    }
  }

  @Test
  fun `compileProgram throws when a macro references the hidden event variable`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileProgram(
          TestEvent.getDescriptor(),
          "person != null && [1].exists(x, has(__halo_event__.video_ad))",
        )
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
  }

  @Test
  fun `compileVersionedProgram throws for presence check on template with unsupported field`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compileVersionedProgram(VersionedEvent.getDescriptor(), "versioned_common != null", 1)
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
  }

  @Test
  fun `compilePopulationProgram throws for presence check on template with unsupported field`() {
    val e =
      assertFailsWith(EventFilterValidationException::class) {
        compilePopulationProgram(VersionedEvent.getDescriptor(), "versioned_common != null", 1)
      }
    assertThat(e.code).isEqualTo(EventFilterValidationException.Code.INVALID_CEL_EXPRESSION)
  }

  private fun matches(event: Message, filter: String): Boolean =
    EventFilters.matches(event, compileProgram(TestEvent.getDescriptor(), filter))
}
