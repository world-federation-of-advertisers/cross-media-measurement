/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.integration.common

import com.google.protobuf.Descriptors
import java.time.ZoneOffset
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.event_group_metadata.testing.SyntheticEventGroupSpec
import org.wfanet.measurement.api.v2alpha.event_templates.testing.v1.TestEvent
import org.wfanet.measurement.loadtest.dataprovider.SyntheticGeneratorEventQuery

/**
 * [SyntheticGeneratorEventQuery] for a test environment with EDP simulators.
 *
 * Uses [TestEvent] by default.
 */
class EventQuery(
  populationSpec: PopulationSpec,
  val eventGroupSpecByDataProvider: Map<DataProviderKey, SyntheticEventGroupSpec>,
  eventMessageDescriptor: Descriptors.Descriptor = TestEvent.getDescriptor(),
) : SyntheticGeneratorEventQuery(populationSpec, eventMessageDescriptor, ZoneOffset.UTC) {
  /**
   * @param populationSpec v2alpha [PopulationSpec] used by the EDP simulators.
   * @param syntheticEventGroupSpecs Synthetic event group specs used by the EDP simulators, in
   *   order.
   * @param dataProviderNames DataProvider resource names of the EDP simulators, in order.
   */
  constructor(
    populationSpec: PopulationSpec,
    syntheticEventGroupSpecs: List<SyntheticEventGroupSpec>,
    dataProviderNames: Iterable<String>,
    eventMessageDescriptor: Descriptors.Descriptor = TestEvent.getDescriptor(),
  ) : this(
    populationSpec,
    buildEventGroupSpecsByDataProvider(syntheticEventGroupSpecs, dataProviderNames),
    eventMessageDescriptor,
  )

  override fun getSyntheticDataSpec(eventGroup: EventGroup): SyntheticEventGroupSpec {
    val eventGroupKey =
      requireNotNull(EventGroupKey.fromName(eventGroup.name)) {
        "Invalid EventGroup resource name ${eventGroup.name}"
      }
    return eventGroupSpecByDataProvider.getValue(eventGroupKey.parentKey)
  }

  companion object {
    private fun buildEventGroupSpecsByDataProvider(
      syntheticEventGroupSpecs: List<SyntheticEventGroupSpec>,
      dataProviderNames: Iterable<String>,
    ): Map<DataProviderKey, SyntheticEventGroupSpec> {
      return buildMap {
        dataProviderNames.forEachIndexed { index, dataProviderName ->
          val key =
            requireNotNull(DataProviderKey.fromName(dataProviderName)) {
              "Invalid DataProvider resource name $dataProviderName"
            }
          val specIndex = index % syntheticEventGroupSpecs.size
          put(key, syntheticEventGroupSpecs[specIndex])
        }
      }
    }
  }
}
