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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.requisitionfetcher

import java.io.File
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.edpaggregator.DataWatcherConfigTypes
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.edpaggregator.RequisitionFetcherConfig
import org.wfanet.measurement.config.securecomputation.DataWatcherConfig
import picocli.CommandLine

/** Validates the deployed RequisitionFetcher and DataWatcher configs before direct dispatch. */
@CommandLine.Command(name = "ValidateRequisitionFetcherConfig")
class ValidateRequisitionFetcherConfig : Runnable {
  @CommandLine.Option(
    names = ["--requisition-fetcher-config"],
    description = ["Path to the RequisitionFetcher config textproto."],
    required = true,
  )
  private lateinit var requisitionFetcherConfigFile: File

  @CommandLine.Option(
    names = ["--data-watcher-config"],
    description = ["Path to the deployed DataWatcher config textproto."],
    required = true,
  )
  private lateinit var dataWatcherConfigFile: File

  @CommandLine.Option(
    names = ["--control-plane-target"],
    description = ["Secure Computation public API target."],
    required = true,
  )
  private lateinit var controlPlaneTarget: String

  @CommandLine.Option(
    names = ["--data-providers-output"],
    description = ["Write the validated Fetcher data provider names, one per line."],
  )
  private var dataProvidersOutput: File? = null

  override fun run() {
    val requisitionFetcherConfig =
      parseTextProto(requisitionFetcherConfigFile, RequisitionFetcherConfig.getDefaultInstance())
    val dataWatcherConfig =
      parseTextProto(
        dataWatcherConfigFile,
        DataWatcherConfig.getDefaultInstance(),
        DataWatcherConfigTypes.registry,
      )
    RequisitionFetcherConfigValidator.validate(
      requisitionFetcherConfig,
      controlPlaneTarget,
      dataWatcherConfig,
    )
    dataProvidersOutput?.bufferedWriter()?.use { writer ->
      for (provider in requisitionFetcherConfig.configsList.map { it.dataProvider }.toSortedSet()) {
        require(provider.none { it == '\n' || it == '\r' }) {
          "Expected a single-line data provider resource name."
        }
        writer.appendLine(provider)
      }
    }
  }

  companion object {
    @JvmStatic
    fun main(args: Array<String>) = commandLineMain(ValidateRequisitionFetcherConfig(), args)
  }
}
