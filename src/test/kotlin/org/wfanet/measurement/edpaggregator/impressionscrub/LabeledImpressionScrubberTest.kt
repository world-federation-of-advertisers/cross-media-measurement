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
import kotlin.random.Random
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression

class LabeledImpressionScrubberTest {
  @Test
  fun `replaces each matching record independently within the exact subpopulation`() = runBlocking {
    val untouched = impression(100, 2)
    val originals = listOf(untouched) + List(32) { index -> impression(32, index + 3L) }
    val records = originals.map { it.toByteString() }
    val population =
      VidReplacementPopulation(spec(listOf(31L..33L, 90L..91L), listOf(100L..110L)), Random(0))
    val output =
      LabeledImpressionScrubber.scrub(records.asFlow(), population.excluding(setOf(32L, 90L)))
        .toList()
    assertThat(output.first()).isEqualTo(records.first())
    val replacements = output.drop(1).map { LabeledImpression.parseFrom(it) }
    assertThat(replacements.map { it.vid }.toSet()).containsExactly(31L, 33L, 91L)
    for ((original, replacement) in originals.drop(1).zip(replacements)) {
      assertThat(replacement).isEqualTo(original.toBuilder().setVid(replacement.vid).build())
    }
  }

  @Test
  fun `clears the wire field when the entire exact subpopulation is deleted`() = runBlocking {
    val original = impression(32, 1)
    val population = VidReplacementPopulation(spec(listOf(32L..33L), listOf(100L..110L)))
    val output =
      LabeledImpressionScrubber.scrub(
          listOf(original.toByteString()).asFlow(),
          population.excluding(setOf(32L, 33L)),
        )
        .toList()
        .single()
    val actual = LabeledImpression.parseFrom(output)
    assertThat(actual).isEqualTo(original.toBuilder().clearVid().build())
    assertThat(actual.allFields.keys.map { it.number })
      .doesNotContain(LabeledImpression.VID_FIELD_NUMBER)
  }

  @Test
  fun `handles the last positive VID without overflow or sampling a deleted endpoint`() {
    val last = Long.MAX_VALUE
    val population = VidReplacementPopulation(spec(listOf(last - 1..last), listOf(1L..1L)))
    assertThat(population.excluding(setOf(last)).forMatch(last)).isEqualTo(last - 1)
    assertThat(population.excluding(setOf(last - 1)).forMatch(last - 1)).isEqualTo(last)
  }

  @Test
  fun `an unknown matching VID cannot be assigned to another subpopulation`() {
    val population = VidReplacementPopulation(spec(listOf(1L..10L)))
    assertThrows(IllegalStateException::class.java) {
      runBlocking {
        LabeledImpressionScrubber.scrub(
            listOf(impression(32, 1).toByteString()).asFlow(),
            population.excluding(setOf(32L)),
          )
          .toList()
      }
    }
  }

  private fun spec(vararg groups: List<LongRange>): PopulationSpec = populationSpec {
    for (group in groups) {
      subpopulations +=
        PopulationSpecKt.subPopulation {
          for (range in group) {
            vidRanges +=
              PopulationSpecKt.vidRange {
                startVid = range.first
                endVidInclusive = range.last
              }
          }
        }
    }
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
