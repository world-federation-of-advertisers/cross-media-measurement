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

import com.google.protobuf.Any
import kotlin.test.assertFailsWith
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.api.v2alpha.ProtocolConfigKt
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.measurement
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.protocolConfig
import org.wfanet.measurement.api.v2alpha.signedMessage

class ReportProtocolChecksTest {
  @Test
  fun `HMSS and TrusTEE both cover cross-publisher reach and frequency plus DIRECT`() {
    for (protocol in listOf(ProtocolCase.TRUS_TEE, ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE)) {
      ReportProtocolChecks.verify(
        listOf(
          value(3, protocol, measurementSpec { reach = MeasurementSpecKt.reach {} }),
          value(
            2,
            protocol,
            measurementSpec { reachAndFrequency = MeasurementSpecKt.reachAndFrequency {} },
          ),
          value(1, ProtocolCase.DIRECT, measurementSpec { reach = MeasurementSpecKt.reach {} }),
          value(
            3,
            ProtocolCase.DIRECT,
            measurementSpec { impression = MeasurementSpecKt.impression {} },
          ),
        ),
        protocol,
      )
    }
  }

  @Test
  fun `unexpected cross-publisher protocol fails`() {
    assertFailsWith<AssertionError> {
      ReportProtocolChecks.verify(
        listOf(
          value(3, ProtocolCase.TRUS_TEE, measurementSpec { reach = MeasurementSpecKt.reach {} })
        ),
        ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE,
      )
    }
  }

  @Test
  fun `single publisher using an MPC protocol fails`() {
    assertFailsWith<AssertionError> {
      ReportProtocolChecks.verify(
        listOf(
          value(1, ProtocolCase.TRUS_TEE, measurementSpec { reach = MeasurementSpecKt.reach {} })
        ),
        ProtocolCase.TRUS_TEE,
      )
    }
  }

  @Test
  fun `failed Measurement cannot pass protocol validation`() {
    assertFailsWith<AssertionError> {
      ReportProtocolChecks.verify(
        listOf(
          value(3, ProtocolCase.TRUS_TEE, measurementSpec { reach = MeasurementSpecKt.reach {} })
            .copy { state = Measurement.State.FAILED }
        ),
        ProtocolCase.TRUS_TEE,
      )
    }
  }

  private fun value(count: Int, protocol: ProtocolCase, spec: MeasurementSpec): Measurement =
    measurement {
      name = "measurementConsumers/mc/measurements/m"
      state = Measurement.State.SUCCEEDED
      measurementSpec = signedMessage { message = Any.pack(spec) }
      dataProviders +=
        (1..count).map { MeasurementKt.dataProviderEntry { key = "dataProviders/edp$it" } }
      protocolConfig = protocolConfig {
        protocols +=
          ProtocolConfigKt.protocol {
            when (protocol) {
              ProtocolCase.DIRECT -> direct = ProtocolConfig.Direct.getDefaultInstance()
              ProtocolCase.TRUS_TEE -> trusTee = ProtocolConfig.TrusTee.getDefaultInstance()
              ProtocolCase.HONEST_MAJORITY_SHARE_SHUFFLE ->
                honestMajorityShareShuffle =
                  ProtocolConfig.HonestMajorityShareShuffle.getDefaultInstance()
              else -> error("unsupported protocol")
            }
          }
      }
    }
}
