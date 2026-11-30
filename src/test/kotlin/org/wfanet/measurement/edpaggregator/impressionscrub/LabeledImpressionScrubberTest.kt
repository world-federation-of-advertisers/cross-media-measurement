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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Timestamp
import com.google.protobuf.UnknownFieldSet
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression

class LabeledImpressionScrubberTest {
  @Test
  fun `clears every matching VID preserves all other fields and omits tag on wire`() = runBlocking {
    val first = impression(32, 1)
    val untouched = impression(43, 2)
    val third = impression(32, 3)
    val records = listOf(first, untouched, third).map { it.toByteString() }
    val output = LabeledImpressionScrubber.scrub(records.asFlow(), setOf(32L)).toList()
    assertThat(output)
      .containsExactly(
        first.toBuilder().clearVid().build().toByteString(),
        records[1],
        third.toBuilder().clearVid().build().toByteString(),
      )
      .inOrder()
    assertThat(LabeledImpression.parseFrom(output.first()).allFields.keys.map { it.number })
      .doesNotContain(LabeledImpression.VID_FIELD_NUMBER)
    assertThat(LabeledImpression.parseFrom(output.first()).unknownFields)
      .isEqualTo(first.unknownFields)
  }

  private fun impression(vid: Long, time: Long): LabeledImpression =
    LabeledImpression.newBuilder()
      .setVid(vid)
      .setEventTime(Timestamp.newBuilder().setSeconds(time))
      .setEventGroupReferenceId("legacy")
      .setUnknownFields(
        UnknownFieldSet.newBuilder()
          .addField(123, UnknownFieldSet.Field.newBuilder().addVarint(10).build())
          .build()
      )
      .build()
}
