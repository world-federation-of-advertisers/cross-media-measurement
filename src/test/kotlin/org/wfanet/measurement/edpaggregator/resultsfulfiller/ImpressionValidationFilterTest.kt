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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Descriptors
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent

@RunWith(JUnit4::class)
class ImpressionValidationFilterTest {
  @Test
  fun `validationFilter returns unfiltered for an all-media filter over mixed-media EventGroups`() {
    val filter =
      ImpressionValidationFilter.validationFilter(
        ALL_MEDIA,
        listOf(setOf(MediaType.VIDEO, MediaType.DISPLAY), setOf(MediaType.OTHER)),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo(ImpressionValidationFilter.UNFILTERED)
  }

  @Test
  fun `validationFilter returns unfiltered when a video filter covers a video-only EventGroup`() {
    val filter =
      ImpressionValidationFilter.validationFilter(
        "video != null",
        listOf(setOf(MediaType.VIDEO)),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo(ImpressionValidationFilter.UNFILTERED)
  }

  @Test
  fun `validationFilter returns unfiltered for display over a display-only EventGroup`() {
    val filter =
      ImpressionValidationFilter.validationFilter(
        "display != null",
        listOf(setOf(MediaType.DISPLAY)),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo(ImpressionValidationFilter.UNFILTERED)
  }

  @Test
  fun `validationFilter returns unfiltered for all media over single-media EventGroups`() {
    for (mediaType in listOf(MediaType.DISPLAY, MediaType.OTHER, MediaType.VIDEO)) {
      val filter =
        ImpressionValidationFilter.validationFilter(
          ALL_MEDIA,
          listOf(setOf(mediaType)),
          EVENT_DESCRIPTOR,
        )

      assertThat(filter).isEqualTo(ImpressionValidationFilter.UNFILTERED)
    }
  }

  @Test
  fun `validationFilter keeps the filter when it accepts none of the declared media types`() {
    val filter =
      ImpressionValidationFilter.validationFilter(
        "display != null",
        listOf(setOf(MediaType.OTHER)),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo("display != null")
  }

  @Test
  fun `validationFilter keeps the filter when it misses a declared media type`() {
    val filter =
      ImpressionValidationFilter.validationFilter(
        "video != null",
        listOf(setOf(MediaType.VIDEO, MediaType.DISPLAY)),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo("video != null")
  }

  @Test
  fun `validationFilter keeps the filter when an EventGroup declares no media types`() {
    val filter =
      ImpressionValidationFilter.validationFilter(
        ALL_MEDIA,
        listOf(setOf(MediaType.VIDEO), emptySet()),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo(ALL_MEDIA)
  }

  @Test
  fun `validationFilter keeps the filter when there are no EventGroups`() {
    val filter =
      ImpressionValidationFilter.validationFilter(ALL_MEDIA, emptyList(), EVENT_DESCRIPTOR)

    assertThat(filter).isEqualTo(ALL_MEDIA)
  }

  @Test
  fun `validationFilter keeps an MRC filter`() {
    val mrc = "display != null && display.viewable_fraction == 1.0"

    val filter =
      ImpressionValidationFilter.validationFilter(
        mrc,
        listOf(setOf(MediaType.DISPLAY)),
        EVENT_DESCRIPTOR,
      )

    assertThat(filter).isEqualTo(mrc)
  }

  @Test
  fun `presenceOnlyMediaTypes accepts nested disjunctions`() {
    val mediaTypes =
      ImpressionValidationFilter.presenceOnlyMediaTypes(
        "(display != null || (other != null || video != null))",
        EVENT_DESCRIPTOR,
      )

    assertThat(mediaTypes).containsExactly(MediaType.DISPLAY, MediaType.OTHER, MediaType.VIDEO)
  }

  @Test
  fun `presenceOnlyMediaTypes accepts null on the left`() {
    val mediaTypes =
      ImpressionValidationFilter.presenceOnlyMediaTypes("null != video", EVENT_DESCRIPTOR)

    assertThat(mediaTypes).containsExactly(MediaType.VIDEO)
  }

  @Test
  fun `presenceOnlyMediaTypes returns null for a demographic term`() {
    val mediaTypes =
      ImpressionValidationFilter.presenceOnlyMediaTypes(
        "(video != null) || (common.sex == 1)",
        EVENT_DESCRIPTOR,
      )

    assertThat(mediaTypes).isNull()
  }

  @Test
  fun `presenceOnlyMediaTypes returns null for a conjunction`() {
    val mediaTypes =
      ImpressionValidationFilter.presenceOnlyMediaTypes(
        "video != null && display != null",
        EVENT_DESCRIPTOR,
      )

    assertThat(mediaTypes).isNull()
  }

  @Test
  fun `presenceOnlyMediaTypes returns null for an unknown template`() {
    val mediaTypes =
      ImpressionValidationFilter.presenceOnlyMediaTypes(
        "video != null || audio != null",
        EVENT_DESCRIPTOR,
      )

    assertThat(mediaTypes).isNull()
  }

  @Test
  fun `presenceOnlyMediaTypes returns null for a template without a media type`() {
    val mediaTypes =
      ImpressionValidationFilter.presenceOnlyMediaTypes(
        "video != null || common != null",
        EVENT_DESCRIPTOR,
      )

    assertThat(mediaTypes).isNull()
  }

  @Test
  fun `presenceOnlyMediaTypes returns null for an empty or invalid expression`() {
    assertThat(ImpressionValidationFilter.presenceOnlyMediaTypes("", EVENT_DESCRIPTOR)).isNull()
    assertThat(ImpressionValidationFilter.presenceOnlyMediaTypes("true", EVENT_DESCRIPTOR)).isNull()
    assertThat(ImpressionValidationFilter.presenceOnlyMediaTypes("video !=", EVENT_DESCRIPTOR))
      .isNull()
  }

  companion object {
    private const val ALL_MEDIA = "(display != null) || (other != null) || (video != null)"
    private val EVENT_DESCRIPTOR: Descriptors.Descriptor = TestEvent.getDescriptor()
  }
}
