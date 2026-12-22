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
package org.wfanet.measurement.reporting.deploy.v2.gcloud.server

import com.google.common.truth.Truth.assertThat
import java.time.Duration
import org.junit.Test
import org.wfanet.measurement.common.toDuration
import picocli.CommandLine

class GCloudInternalReportingServerFlagsTest {
  private fun parse(vararg args: String): CommandLine =
    CommandLine(GCloudInternalReportingServer()).apply {
      // Match the converter installed by commandLineMain, including annotation defaults.
      registerConverter(Duration::class.java) { it.toDuration() }
      parseArgs("--help", *args)
    }

  @Test
  fun `pool defaults use the shared duration parser and preserve the disabled size`() {
    val commandLine = parse()
    assertThat(
        commandLine.commandSpec.findOption("--postgres-connection-pool-size").getValue<Int>()
      )
      .isEqualTo(0)
    assertThat(
        commandLine.commandSpec
          .findOption("--postgres-connection-pool-max-acquire-time")
          .getValue<Duration>()
      )
      .isEqualTo(Duration.ofSeconds(30))
    assertThat(
        commandLine.commandSpec
          .findOption("--postgres-connection-pool-max-idle-time")
          .getValue<Duration>()
      )
      .isEqualTo(Duration.ofMinutes(5))
  }

  @Test
  fun `pool size and duration overrides reach the server properties`() {
    val commandLine =
      parse(
        "--postgres-connection-pool-size=32",
        "--postgres-connection-pool-max-acquire-time=2s",
        "--postgres-connection-pool-max-idle-time=90s",
      )
    assertThat(
        commandLine.commandSpec.findOption("--postgres-connection-pool-size").getValue<Int>()
      )
      .isEqualTo(32)
    assertThat(
        commandLine.commandSpec
          .findOption("--postgres-connection-pool-max-acquire-time")
          .getValue<Duration>()
      )
      .isEqualTo(Duration.ofSeconds(2))
    assertThat(
        commandLine.commandSpec
          .findOption("--postgres-connection-pool-max-idle-time")
          .getValue<Duration>()
      )
      .isEqualTo(Duration.ofSeconds(90))
  }
}
