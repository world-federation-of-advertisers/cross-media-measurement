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

package org.wfanet.measurement.edpaggregator.vidlabeler

import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.Descriptors
import com.google.protobuf.Message
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.api.v2alpha.PopulationSpec

/**
 * Writes the population attributes of an assigned VID onto that impression's EventTemplate event.
 *
 * A VID model may assign an impression a different demo than the `DataProvider` uploaded (its
 * demographic-correction matrix), and it draws the VID from the pool of the demo it assigned.
 * `ResultsFulfiller` filters and groups reports on the event's population-attribute fields, so
 * those fields have to describe the VID; otherwise an impression is counted in the bucket its VID
 * came from but filtered by the bucket the `DataProvider` uploaded.
 *
 * The mapping is taken from the model line's [PopulationSpec] rather than from the model's
 * `LabelerOutput`: a `SubPopulation` already pairs its VID ranges with the fully-populated event
 * template attributes for that demo, and it is the same artifact `ResultsFulfiller` builds its VID
 * index map from, so the two cannot drift. It also avoids inventing a translation from the model's
 * numeric `[min_age, max_age]` to the market's age-group enum, which nothing declares.
 *
 * Only fields annotated `population_attribute` are written, so event properties that share a
 * template with them (e.g. `media_type` alongside `sex`/`age_group`) keep the value projected from
 * the raw row.
 *
 * Ranges are flattened and sorted at construction, so [apply] is a binary search and no descriptor
 * lookups. Stateless after construction and therefore safe to share across threads.
 */
class PopulationAttributeWriter(
  eventDescriptor: Descriptors.Descriptor,
  populationSpec: PopulationSpec,
  eventTemplateVersion: Int,
) {
  constructor(
    eventDescriptor: Descriptors.Descriptor,
    populationSpec: PopulationSpec,
  ) : this(
    eventDescriptor,
    populationSpec,
    EventTemplates.getEventDescriptor(eventDescriptor).currentVersion,
  )

  private val eventTypeUrl: String = TYPE_URL_PREFIX + eventDescriptor.fullName
  private val population =
    PopulationAttributeLookup(eventDescriptor, populationSpec, eventTemplateVersion)

  /**
   * Returns [eventMessage] packed into a `google.protobuf.Any`, with the population attributes of
   * [vid]'s subpopulation written onto it.
   *
   * Takes the built message rather than a packed `Any` so the event is serialized once here instead
   * of being packed by the converter and re-parsed by this method for every impression.
   *
   * Throws when [vid] falls outside every range in the [PopulationSpec]: the model assigned a VID
   * the spec does not describe, which is a model/spec mismatch. Writing nothing would leave the
   * `DataProvider`'s uploaded demographics on the event and report the wrong bucket.
   */
  fun apply(eventMessage: Message, vid: Long): ProtoAny {
    val values =
      requireNotNull(population.valuesFor(vid)) {
        "VID $vid is outside every VidRange in the model line's PopulationSpec"
      }
    val builder = eventMessage.toBuilder()
    for (attributeValue in values) {
      builder
        .getFieldBuilder(attributeValue.templateField)
        .setField(attributeValue.populationField, attributeValue.value)
    }
    // Byte-identical to ProtoAny.pack(message); the type_url is fixed by the event descriptor.
    return ProtoAny.newBuilder()
      .setTypeUrl(eventTypeUrl)
      .setValue(builder.build().toByteString())
      .build()
  }

  private companion object {
    private const val TYPE_URL_PREFIX = "type.googleapis.com/"
  }
}
