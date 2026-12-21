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

import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.TextFormat
import io.grpc.Context
import java.io.File
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TestTimeSource
import org.junit.Test
import org.wfanet.measurement.common.grpc.RateLimiterProvider
import org.wfanet.measurement.config.RateLimitConfig

class KingdomRateLimitConfigTest {
  @Test
  fun `parallel fixture pages leave certificate reads available`() {
    val configPath =
      checkNotNull(
        Runfiles.preload()
          .withSourceRepository("")
          .rlocation(
            "wfa_measurement_system/src/main/k8s/testing/secretfiles/kingdom_rate_limit_config.textproto"
          )
      )
    val config = RateLimitConfig.newBuilder()
    TextFormat.merge(File(configPath).readText(), config)
    val timeSource = TestTimeSource()
    val provider = RateLimiterProvider(config.build(), timeSource) { null }
    val pages =
      provider.getRateLimiter(
        Context.current(),
        "wfa.measurement.api.v2alpha.EventGroups/ListEventGroups",
      )
    val certificates =
      provider.getRateLimiter(
        Context.current(),
        "wfa.measurement.api.v2alpha.Certificates/GetCertificate",
      )

    // Three parallel fixture scans each issue four pages per second. Certificate reads
    // continue throughout the scan, rather than exhausting the shared setup-call bucket.
    repeat(240) { tick ->
      repeat(3) { assertThat(pages.tryAcquire()).isTrue() }
      if (tick % 4 == 0) assertThat(certificates.tryAcquire()).isTrue()
      timeSource += 250.milliseconds
    }
  }
}
