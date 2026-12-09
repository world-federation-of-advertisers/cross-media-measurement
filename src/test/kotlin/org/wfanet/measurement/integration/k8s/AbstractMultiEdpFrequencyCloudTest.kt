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

package org.wfanet.measurement.integration.k8s

import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.integration.testing.EntityKeyReportTest

/** Weekly and total R&F across six demographic cells under AMI and MRC. */
abstract class AbstractMultiEdpFrequencyCloudTest(private val protocol: ProtocolCase) {
  @Test
  fun `weekly and total frequency across age and gender succeeds`(): Unit = runBlocking {
    EntityKeyReportTest(
        loadMultiEdpEntityKeyReportScenario(),
        includeFrequencyBreakdowns = true,
        expectedProtocol = protocol,
      )
      .run()
  }
}
