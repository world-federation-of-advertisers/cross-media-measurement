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

package org.wfanet.measurement.reporting.deploy.v2.common

import java.io.File
import java.util.concurrent.Callable
import kotlin.system.exitProcess
import org.wfanet.measurement.reporting.service.internal.GroupingDimensions
import picocli.CommandLine

/** Compares the historical grouping keys Reporting can decode with two descriptor sets. */
@CommandLine.Command(name = "CheckGroupingDescriptorCompatibility", mixinStandardHelpOptions = true)
class CheckGroupingDescriptorCompatibility : Callable<Int> {
  @CommandLine.Option(names = ["--event-message-type-url"], required = true)
  private lateinit var eventMessageTypeUrl: String

  @CommandLine.Option(names = ["--old-descriptor"], required = true)
  private lateinit var oldDescriptor: File

  @CommandLine.Option(names = ["--new-descriptor"], required = true)
  private lateinit var newDescriptor: File

  @CommandLine.Option(
    names = ["--stored-fingerprints"],
    description =
      ["Optional input file: one signed decimal fingerprint per line, without a header."],
  )
  private var storedFingerprints: File? = null

  override fun call(): Int {
    val previous =
      GroupingDimensions(
        loadEventMessageDescriptor(eventMessageTypeUrl, listOf(oldDescriptor)).descriptor
      )
    val candidate =
      GroupingDimensions(
        loadEventMessageDescriptor(eventMessageTypeUrl, listOf(newDescriptor)).descriptor
      )
    val stored = storedFingerprints
    val incompatible =
      if (stored == null) {
        previous.groupingByFingerprint.keys
          .filter { previous.groupingByFingerprint[it] != candidate.groupingByFingerprint[it] }
          .sorted()
      } else {
        // Check every actual key, even when it was already unreadable under the old descriptor.
        stored.useLines { lines ->
          lines
            .filter { it.isNotBlank() }
            .map { it.trim().toLong() }
            .distinct()
            .filter {
              val decoded = candidate.groupingByFingerprint[it]
              val oldGrouping = previous.groupingByFingerprint[it]
              decoded == null || (oldGrouping != null && oldGrouping != decoded)
            }
            .sorted()
            .toList()
        }
      }
    incompatible.forEach { println(it) }
    return if (incompatible.isEmpty()) 0 else 1
  }

  companion object {
    @JvmStatic
    fun main(args: Array<String>) {
      exitProcess(CommandLine(CheckGroupingDescriptorCompatibility()).execute(*args))
    }
  }
}
