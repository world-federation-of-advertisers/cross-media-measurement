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

import java.io.File
import java.io.IOException
import java.lang.management.BufferPoolMXBean
import java.lang.management.ManagementFactory
import java.time.Duration
import java.util.logging.Logger
import kotlin.concurrent.thread

/**
 * Logs the memory of this process and of the VM periodically.
 *
 * Confidential Space reports neither the exit status of a workload nor its memory, so a process
 * killed for lack of memory leaves only these records. Resident memory beyond the committed heap is
 * memory outside the Java heap.
 *
 * @param statusFile the `/proc` status file of this process
 * @param memInfoFile the `/proc` memory information file of the VM
 */
class MemoryUsageLogger(
  private val statusFile: File = File("/proc/self/status"),
  private val memInfoFile: File = File("/proc/meminfo"),
) {
  /** Starts a daemon thread that logs [usage] every [interval]. */
  fun start(interval: Duration): Thread =
    thread(isDaemon = true, name = "memory-usage-logger") {
      try {
        while (true) {
          logger.info(usage())
          Thread.sleep(interval.toMillis())
        }
      } catch (e: InterruptedException) {
        Thread.currentThread().interrupt()
      }
    }

  /** Returns the current memory usage, in MiB, as space-separated `name=value` pairs. */
  fun usage(): String {
    val status: Map<String, Long> = readKibibytes(statusFile)
    val memInfo: Map<String, Long> = readKibibytes(memInfoFile)
    val heap = ManagementFactory.getMemoryMXBean().heapMemoryUsage
    val bufferBytes: Long =
      ManagementFactory.getPlatformMXBeans(BufferPoolMXBean::class.java).sumOf { it.memoryUsed }
    val values: List<Pair<String, Long?>> =
      listOf(
        "process_resident" to status["VmRSS"]?.div(KIB_PER_MIB),
        "process_resident_peak" to status["VmHWM"]?.div(KIB_PER_MIB),
        "heap_used" to heap.used / BYTES_PER_MIB,
        "heap_committed" to heap.committed / BYTES_PER_MIB,
        "buffers" to bufferBytes / BYTES_PER_MIB,
        "vm_available" to memInfo["MemAvailable"]?.div(KIB_PER_MIB),
        "vm_total" to memInfo["MemTotal"]?.div(KIB_PER_MIB),
      )
    return values.joinToString(separator = " ", prefix = "Memory usage in MiB: ") { (name, value) ->
      "$name=${value ?: "unknown"}"
    }
  }

  /** Returns the `name: value kB` lines of [file], or nothing if it cannot be read. */
  private fun readKibibytes(file: File): Map<String, Long> {
    val lines: List<String> =
      try {
        file.readLines()
      } catch (e: IOException) {
        return emptyMap()
      }
    return lines
      .mapNotNull { KIBIBYTES_LINE.matchEntire(it) }
      .associate { it.groupValues[1] to it.groupValues[2].toLong() }
  }

  companion object {
    private const val KIB_PER_MIB = 1024L
    private const val BYTES_PER_MIB = 1024L * 1024L
    private val KIBIBYTES_LINE = Regex("""(\w+):\s+(\d+) kB""")
    private val logger: Logger = Logger.getLogger(MemoryUsageLogger::class.java.name)
  }
}
