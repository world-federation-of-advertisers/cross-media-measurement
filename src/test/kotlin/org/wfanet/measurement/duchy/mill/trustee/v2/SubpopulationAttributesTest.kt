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

package org.wfanet.measurement.duchy.mill.trustee.v2

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.Message
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.person
import org.wfanet.measurement.internal.duchy.PopulationSpec
import org.wfanet.measurement.internal.duchy.PopulationSpecKt
import org.wfanet.measurement.internal.duchy.populationSpec

@RunWith(JUnit4::class)
class SubpopulationAttributesTest {
  @Test
  fun `build resolves the enum symbols of each subpopulation`() {
    val attributes =
      SubpopulationAttributes.build(
        populationSpecOf(
          person {
            ageGroup = Person.AgeGroup.YEARS_18_TO_34
            gender = Person.Gender.MALE
          },
          person { ageGroup = Person.AgeGroup.YEARS_35_TO_54 },
        ),
        EVENT_DESCRIPTOR,
      )

    assertThat(attributes.subpopulationCount).isEqualTo(2)
    assertThat(attributes.attributeValue(0, "person.age_group")).isEqualTo("YEARS_18_TO_34")
    assertThat(attributes.attributeValue(0, "person.gender")).isEqualTo("MALE")
    assertThat(attributes.attributeValue(1, "person.age_group")).isEqualTo("YEARS_35_TO_54")
  }

  @Test
  fun `attributeValue returns null for a field left at its default`() {
    val attributes =
      SubpopulationAttributes.build(
        populationSpecOf(person { ageGroup = Person.AgeGroup.YEARS_55_PLUS }),
        EVENT_DESCRIPTOR,
      )

    assertThat(attributes.attributeValue(0, "person.gender")).isNull()
  }

  @Test
  fun `attributeValue returns null for a path that is not a population attribute`() {
    val attributes =
      SubpopulationAttributes.build(
        populationSpecOf(person { ageGroup = Person.AgeGroup.YEARS_55_PLUS }),
        EVENT_DESCRIPTOR,
      )

    assertThat(attributes.attributeValue(0, "video_ad.viewed_fraction")).isNull()
  }

  @Test
  fun `attributeSymbols returns the values of an enum population attribute but its default`() {
    val attributes =
      SubpopulationAttributes.build(
        populationSpecOf(person { ageGroup = Person.AgeGroup.YEARS_55_PLUS }),
        EVENT_DESCRIPTOR,
      )

    assertThat(attributes.attributeSymbols("person.gender"))
      .containsExactlyElementsIn(
        Person.Gender.getDescriptor().values.filter { it.number != 0 }.map { it.name }
      )
  }

  @Test
  fun `attributeSymbols returns null for a path that is not a population attribute`() {
    val attributes =
      SubpopulationAttributes.build(
        populationSpecOf(person { ageGroup = Person.AgeGroup.YEARS_55_PLUS }),
        EVENT_DESCRIPTOR,
      )

    assertThat(attributes.attributeSymbols("video_ad.viewed_fraction")).isNull()
    assertThat(attributes.attributeSymbols("person.gendr")).isNull()
  }

  @Test
  fun `build throws when an attribute is not an event template`() {
    assertFailsWith<IllegalArgumentException> {
      SubpopulationAttributes.build(
        populationSpecOf(TestEvent.getDefaultInstance()),
        EVENT_DESCRIPTOR,
      )
    }
  }

  @Test
  fun `build throws when a subpopulation has two attributes of the same type`() {
    val populationSpec = populationSpec {
      subpopulations +=
        PopulationSpecKt.subPopulation {
          attributes += ProtoAny.pack(person { gender = Person.Gender.MALE }).toByteString()
          attributes +=
            ProtoAny.pack(person { ageGroup = Person.AgeGroup.YEARS_18_TO_34 }).toByteString()
        }
    }

    assertFailsWith<IllegalArgumentException> {
      SubpopulationAttributes.build(populationSpec, EVENT_DESCRIPTOR)
    }
  }

  companion object {
    private val EVENT_DESCRIPTOR = TestEvent.getDescriptor()

    /** Returns a [PopulationSpec] with one subpopulation per attribute in [attributes]. */
    private fun populationSpecOf(vararg attributes: Message): PopulationSpec = populationSpec {
      for (attribute in attributes) {
        subpopulations +=
          PopulationSpecKt.subPopulation {
            this.attributes += ProtoAny.pack(attribute).toByteString()
          }
      }
    }
  }
}
