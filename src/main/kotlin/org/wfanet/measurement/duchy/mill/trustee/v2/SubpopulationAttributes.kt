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

import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.Descriptors
import com.google.protobuf.DynamicMessage
import com.google.protobuf.TypeRegistry
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.internal.duchy.PopulationSpec

/**
 * The enum-valued population attributes of each subpopulation of a [PopulationSpec].
 *
 * Subpopulations are numbered by their index in [PopulationSpec.getSubpopulationsList]. Attributes
 * are keyed by `<event template name>.<field name>`, e.g. `person.age_group`, and valued by enum
 * symbol. A field left at its default value is not set.
 */
class SubpopulationAttributes private constructor(private val values: List<Map<String, String>>) {
  /** Number of subpopulations. */
  val subpopulationCount: Int
    get() = values.size

  /** Returns the enum symbol at [path] for [subpopulation], or `null` if it does not set it. */
  fun attributeValue(subpopulation: Int, path: String): String? = values[subpopulation][path]

  companion object {
    /**
     * Resolves the attributes of every subpopulation of [populationSpec], each attribute being a
     * packed event template message of [eventMessageDescriptor].
     *
     * @param eventMessageDescriptor the event message type, whose options carry the event
     *   annotations as extensions rather than unknown fields
     * @throws IllegalArgumentException if an attribute is not one of the event templates of
     *   [eventMessageDescriptor]
     */
    fun build(
      populationSpec: PopulationSpec,
      eventMessageDescriptor: Descriptors.Descriptor,
    ): SubpopulationAttributes {
      val typeRegistry: TypeRegistry = TypeRegistry.newBuilder().add(eventMessageDescriptor).build()
      val populationFieldsByTemplate: Map<String, List<Descriptors.FieldDescriptor>> =
        EventTemplates.getPopulationFieldsByTemplateType(eventMessageDescriptor).mapKeys {
          it.key.fullName
        }

      val values: List<Map<String, String>> =
        populationSpec.subpopulationsList.map { subpopulation ->
          buildMap {
            for (serializedAttribute in subpopulation.attributesList) {
              val attribute: ProtoAny = ProtoAny.parseFrom(serializedAttribute)
              val templateType: Descriptors.Descriptor =
                requireNotNull(typeRegistry.getDescriptorForTypeUrl(attribute.typeUrl)) {
                  "Attribute type ${attribute.typeUrl} is not an event template type"
                }
              val populationFields: List<Descriptors.FieldDescriptor> =
                requireNotNull(populationFieldsByTemplate[templateType.fullName]) {
                  "${templateType.fullName} is not an event template of " +
                    eventMessageDescriptor.fullName
                }
              val templateName: String = EventTemplates.getTemplateDescriptor(templateType).name
              val message = DynamicMessage.parseFrom(templateType, attribute.value)
              for (field in populationFields) {
                val isSetEnum =
                  field.type == Descriptors.FieldDescriptor.Type.ENUM && message.hasField(field)
                if (!isSetEnum) continue
                val value = message.getField(field) as Descriptors.EnumValueDescriptor
                put("$templateName.${field.name}", value.name)
              }
            }
          }
        }
      return SubpopulationAttributes(values)
    }
  }
}
