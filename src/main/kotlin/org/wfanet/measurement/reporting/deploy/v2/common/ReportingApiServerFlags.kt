/*
 * Copyright 2023 The Cross-Media Measurement Authors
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

import java.time.Duration
import kotlin.properties.Delegates
import picocli.CommandLine

class ReportingApiServerFlags {
  @CommandLine.Mixin
  lateinit var internalApiFlags: InternalApiFlags
    private set

  @CommandLine.Option(
    names = ["--access-api-target"],
    description = ["gRPC target of the Access public API server"],
    required = true,
  )
  lateinit var accessApiTarget: String
    private set

  @CommandLine.Option(
    names = ["--access-api-cert-host"],
    description =
      [
        "Expected hostname (DNS-ID) in the Access public API server's TLS certificate.",
        "This overrides derivation of the TLS DNS-ID from --access-api-target.",
      ],
    required = false,
    defaultValue = CommandLine.Option.NULL_VALUE,
  )
  var accessApiCertHost: String? = null
    private set

  @set:CommandLine.Option(
    names = ["--debug-verbose-grpc-client-logging"],
    description = ["Enables full gRPC request and response logging for outgoing gRPCs"],
    defaultValue = "false",
  )
  var debugVerboseGrpcClientLogging by Delegates.notNull<Boolean>()
    private set

  @CommandLine.Option(
    names = ["--event-group-metadata-descriptor-cache-duration"],
    description =
      [
        "How long the event group metadata descriptors are cached for before refreshing in format 1d1h1m1s1ms1ns"
      ],
    defaultValue = "1h",
    required = false,
  )
  lateinit var eventGroupMetadataDescriptorCacheDuration: Duration
    private set

  // TODO(world-federation-of-advertisers/cross-media-measurement#1937): Remove these flags as
  // part of determining a better way to set the model line when the VID Model Repo is adopted.
  @CommandLine.Option(
    names = ["--default-vid-model-line"],
    description = ["The default VID model line to be used by EDPs when fulfilling requisitions."],
    defaultValue = "",
    required = false,
  )
  lateinit var defaultVidModelLine: String
    private set

  @CommandLine.Option(
    names = ["--measurement-consumer-model-line"],
    description =
      [
        "Key-value pair of MeasurementConsumer resource name and VID ModelLine resource name. " +
          "This can be specified multiple times. Entries in this map override the default VID " +
          "ModelLine."
      ],
    required = false,
  )
  var measurementConsumerModelLines: Map<String, String> = emptyMap()
    private set

  @CommandLine.Option(
    names = ["--base-impression-qualification-filter"],
    description = ["ImpressionQualificationFilters that are always used in BasicReports"],
    required = false,
  )
  var baseImpressionQualificationFilters: List<String> = emptyList()
    private set

  // TODO(world-federation-of-advertisers/cross-media-measurement#2220): Remove this flag when LLv2
  // is deprecated.
  @set:CommandLine.Option(
    names = ["--allow-sampling-interval-wrapping"],
    description = ["Enable random sampling interval to wrap around 1."],
    defaultValue = "false",
  )
  var allowSamplingIntervalWrapping by Delegates.notNull<Boolean>()
    private set

  @CommandLine.Option(
    names = ["--pdp-name"],
    description = ["The Population DataProvider resource name."],
    required = true,
  )
  lateinit var populationDataProvider: String
    private set

  // TODO(world-federation-of-advertisers/cross-media-measurement#4067): Remove this flag once
  // ReportingSet ReportingUnit components in BasicReports are fully validated and released.
  @set:CommandLine.Option(
    names = ["--enable-reporting-set-reporting-unit-components"],
    description =
      [
        "Enable ReportingSet resource names as BasicReport ReportingUnit components, with a " +
          "server-synthesized campaign_group. When false, BasicReport.campaign_group is required."
      ],
    defaultValue = "false",
  )
  var enableReportingSetReportingUnitComponents by Delegates.notNull<Boolean>()
    private set

  class ReportStart {
    class TimeOffset {
      @CommandLine.Option(
        names = ["--default-report-start-utc-offset"],
        description = ["UTC offset in ISO-8601 format of PnDTnHnMn"],
        required = false,
      )
      var utcOffset: Duration? = null
        private set

      @CommandLine.Option(
        names = ["--default-report-start-time-zone"],
        description = ["IANA Time zone"],
        required = false,
      )
      var timeZone: String? = null
        private set
    }

    @CommandLine.ArgGroup(exclusive = true, multiplicity = "1", heading = "UTC offset or time zone")
    lateinit var timeOffset: TimeOffset
      private set

    @set:CommandLine.Option(
      names = ["--default-report-start-hour"],
      description = ["hour"],
      required = true,
    )
    var hour: Int by Delegates.notNull()
      private set
  }

  @CommandLine.ArgGroup(
    exclusive = false,
    multiplicity = "0..1",
    heading = "Configuration for default report start",
  )
  var defaultReportStart: ReportStart? = null
    private set

  @CommandLine.Option(
    names = ["--system-measurement-consumer"],
    description =
      [
        "Resource name of the CMMS MeasurementConsumer for the Reporting system.",
        "Defaults to an arbitrary MeasurementConsumer.",
        "This is used for CMMS API calls where the MeasurementConsumer is not specified.",
      ],
    required = false,
  )
  var systemMeasurementConsumerName: String? = null
    private set

  // An explicit size continues to apply to both creates and reads.
  @set:CommandLine.Option(
    names = ["--reporting-metric-batch-size"],
    description =
      [
        "Maximum number of Metrics per Reporting batch request (1-1000). Defaults to 1000 for creates and 8 for reads."
      ],
  )
  var reportingMetricBatchSizeOverride: Int? = null
    private set(value) {
      require(value == null || value in 1..1000) {
        "--reporting-metric-batch-size must be between 1 and 1000"
      }
      field = value
    }

  val reportingMetricBatchSize: Int
    get() = reportingMetricBatchSizeOverride ?: 8

  val reportingMetricCreateBatchSize: Int
    get() = reportingMetricBatchSizeOverride ?: 1000

  @set:CommandLine.Option(
    names = ["--reporting-metric-batch-concurrency"],
    description =
      [
        "Maximum concurrent Reporting BatchCreateMetrics or BatchGetMetrics requests per Reports RPC."
      ],
    defaultValue = "16",
  )
  var reportingMetricBatchConcurrency: Int = 16
    private set(value) {
      require(value > 0) { "--reporting-metric-batch-concurrency must be greater than 0" }
      field = value
    }

  // Small Measurements can use the full batch. Large encrypted requisitions trigger size reduction.
  @set:CommandLine.Option(
    names = ["--kingdom-measurement-create-batch-size"],
    description =
      ["Maximum number of Measurements per Kingdom BatchCreateMeasurements request (1-50)."],
    defaultValue = "50",
  )
  var kingdomMeasurementCreateBatchSize: Int = 50
    private set(value) {
      require(value in 1..50) { "--kingdom-measurement-create-batch-size must be between 1 and 50" }
      field = value
    }

  // Get requests contain names only. Responses can still be large, so polling starts with a
  // larger batch and adaptively halves it when the response exceeds the receiver's limit.
  @set:CommandLine.Option(
    names = ["--kingdom-measurement-get-batch-size"],
    description =
      ["Maximum number of Measurements per Kingdom BatchGetMeasurements request (1-50)."],
    defaultValue = "50",
  )
  var kingdomMeasurementGetBatchSize: Int = 50
    private set(value) {
      require(value in 1..50) { "--kingdom-measurement-get-batch-size must be between 1 and 50" }
      field = value
    }

  @set:CommandLine.Option(
    names = ["--kingdom-measurement-batch-concurrency"],
    description =
      [
        "Maximum combined concurrent Kingdom BatchCreateMeasurements and BatchGetMeasurements " +
          "requests across all Reports and Metrics handled by this process."
      ],
    defaultValue = "32",
  )
  var kingdomMeasurementBatchConcurrency: Int = 32
    private set(value) {
      require(value > 0) { "--kingdom-measurement-batch-concurrency must be greater than 0" }
      field = value
    }
}
