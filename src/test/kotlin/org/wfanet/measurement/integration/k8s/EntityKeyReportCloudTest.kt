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
import org.wfanet.measurement.integration.testing.EntityKeyReportTest
import org.wfanet.measurement.integration.testing.EntityKeyReportTestScenario

/** Reports on 1,000 ad entity keys in 50 encrypted campaign files per day over 90 days. */
class EntityKeyReportCloudTest {
  @Test
  fun `report over all 1000 ads in 4500 campaign files succeeds`(): Unit = runBlocking {
    EntityKeyReportTest(
        EntityKeyReportTestScenario.singleEdp(
          checkNotNull(System.getenv("ENTITY_KEY_REPORT_DATA_PROVIDER")),
          checkNotNull(System.getenv("ENTITY_KEY_REPORT_KEK_URI")),
        )
      )
      .run()
  }
}
