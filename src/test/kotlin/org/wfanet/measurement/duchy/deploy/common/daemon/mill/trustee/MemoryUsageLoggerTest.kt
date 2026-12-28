// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.duchy.deploy.common.daemon.mill.trustee

import com.google.common.truth.Truth.assertThat
import java.io.File
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(JUnit4::class)
class MemoryUsageLoggerTest {
  @get:Rule val tempFolder = TemporaryFolder()

  @Test
  fun `usage reports the memory of the process and the VM`() {
    val status: File = tempFolder.newFile()
    status.writeText("Name:\tjava\nVmHWM:\t 4194304 kB\nVmRSS:\t 2097152 kB\nThreads:\t72\n")
    val memInfo: File = tempFolder.newFile()
    memInfo.writeText("MemTotal:       16777216 kB\nMemAvailable:    1048576 kB\n")

    val usage: String = MemoryUsageLogger(status, memInfo).usage()

    assertThat(usage).contains("process_resident=2048 process_resident_peak=4096 ")
    assertThat(usage).contains("vm_available=1024 vm_total=16384")
    assertThat(usage).containsMatch("heap_used=\\d+ heap_committed=\\d+ buffers=\\d+")
  }

  @Test
  fun `usage reports unknown for a file that cannot be read`() {
    val missing = File(tempFolder.root, "missing")

    val usage: String = MemoryUsageLogger(missing, missing).usage()

    assertThat(usage).contains("process_resident=unknown")
    assertThat(usage).contains("vm_available=unknown")
  }
}
