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

package org.wfanet.measurement.integration.testing

import com.google.common.truth.Truth.assertThat
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase

/**
 * Verifies each public Measurement uses the expected protocol for its type and participant count.
 */
object ReportProtocolChecks {
  fun verify(measurements: List<Measurement>, crossPublisherProtocol: ProtocolCase) {
    for (measurement in measurements) {
      assertThat(measurement.state).isEqualTo(Measurement.State.SUCCEEDED)
      val spec = measurement.measurementSpec.message.unpack(MeasurementSpec::class.java)
      val multiParty =
        measurement.dataProvidersCount > 1 && (spec.hasReach() || spec.hasReachAndFrequency())
      val expected = if (multiParty) crossPublisherProtocol else ProtocolCase.DIRECT
      assertThat(measurement.protocolConfig.protocolsList.map { it.protocolCase })
        .containsExactly(expected)
    }
  }
}
