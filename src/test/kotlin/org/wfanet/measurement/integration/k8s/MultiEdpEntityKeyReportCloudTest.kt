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

import com.google.devtools.build.runfiles.Runfiles
import java.nio.file.Paths
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.Protocol.ProtocolCase
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.edpaggregator.EventDataProviderConfigs
import org.wfanet.measurement.integration.testing.EntityKeyReportTest
import org.wfanet.measurement.integration.testing.EntityKeyReportTestScenario

/** Three aggregator DataProviders, each with 500 ads in 25 campaign files per day over 90 days. */
class MultiEdpEntityKeyReportCloudTest {
  @Test
  fun `report over 500 ads from each of three DataProviders succeeds`(): Unit = runBlocking {
    EntityKeyReportTest(
        loadMultiEdpEntityKeyReportScenario(),
        expectedProtocol = ProtocolCase.TRUS_TEE_V2,
      )
      .run()
  }
}

internal fun loadMultiEdpEntityKeyReportScenario(): EntityKeyReportTestScenario {
  val environment = checkNotNull(System.getenv("MULTI_EDP_ENTITY_KEY_REPORT_ENVIRONMENT"))
  require(environment in setOf("dev", "head", "qa"))
  val config =
    parseTextProto(
      checkNotNull(
          Runfiles.preload()
            .withSourceRepository("")
            .getRuntimePath(
              Paths.get(
                "wfa_measurement_system/src/main/terraform/gcloud/cmms/envs/$environment/event-data-provider-configs.textproto"
              )
            )
        )
        .toFile(),
      EventDataProviderConfigs.getDefaultInstance(),
    )
  return EntityKeyReportTestScenario.multiEdp(config)
}
