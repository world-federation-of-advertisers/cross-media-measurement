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

package org.wfanet.measurement.edpaggregator.validation

import com.google.protobuf.util.Durations
import java.io.Reader
import java.net.URI
import java.net.URISyntaxException
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.edpaggregator.DataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.DataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.ToleranceBand
import org.wfanet.measurement.config.edpaggregator.copy

/**
 * Loads [DataProviderValidationConfigs], enforcing the invariants that the config proto documents
 * as the loader's responsibility and applying the documented defaults for unset optional fields.
 */
object DataProviderValidationConfigsLoader {
  /**
   * Publisher impression count below which validation is skipped when
   * `ToleranceConfig.minimum_impression_count` is unset.
   */
  const val DEFAULT_MINIMUM_IMPRESSION_COUNT = 1000L

  private val LOOPBACK_HOSTS = setOf("localhost", "127.0.0.1", "[::1]")

  /**
   * Parses [reader] as a text-format [DataProviderValidationConfigs] and returns it validated, with
   * defaults applied.
   *
   * @throws com.google.protobuf.TextFormat.ParseException if [reader] is not a text-format
   *   [DataProviderValidationConfigs]
   * @throws IllegalArgumentException if the configuration violates an invariant
   */
  fun load(reader: Reader): DataProviderValidationConfigs =
    validated(parseTextProto(reader, DataProviderValidationConfigs.getDefaultInstance()))

  /**
   * Returns [configs] with defaults applied, after checking that:
   * * each `data_provider` is a `DataProvider` resource name and appears at most once,
   * * each `endpoint.endpoint_uri` is an absolute HTTPS URI, or HTTP on a loopback host for tests,
   * * each tolerance band has a non-negative threshold and absolute deviation, and the failure
   *   band, when set, is no lower than the warning band in either,
   * * `minimum_impression_count`, when set, is non-negative, and
   * * `request_timeout_override`, when set, is a valid positive duration.
   *
   * An unset `minimum_impression_count` becomes [DEFAULT_MINIMUM_IMPRESSION_COUNT]. An explicit 0
   * is kept, since it disables the floor.
   *
   * @throws IllegalArgumentException if [configs] violates an invariant
   */
  fun validated(configs: DataProviderValidationConfigs): DataProviderValidationConfigs {
    val seen = mutableSetOf<String>()
    for (config in configs.configsList) {
      validate(config)
      require(seen.add(config.dataProvider)) {
        "Duplicate validation config for ${config.dataProvider}"
      }
    }
    val configsWithDefaults =
      configs.configsList.map { config ->
        if (config.tolerance.hasMinimumImpressionCount()) {
          config
        } else {
          config.copy {
            tolerance = tolerance.copy { minimumImpressionCount = DEFAULT_MINIMUM_IMPRESSION_COUNT }
          }
        }
      }
    return configs.copy {
      this.configs.clear()
      this.configs += configsWithDefaults
    }
  }

  private fun validate(config: DataProviderValidationConfig) {
    val dataProvider = config.dataProvider
    requireNotNull(DataProviderKey.fromName(dataProvider)) {
      "data_provider must be a DataProvider resource name, got \"$dataProvider\""
    }
    require(config.hasEndpoint()) { "Missing endpoint for $dataProvider" }
    validateEndpointUri(dataProvider, config.endpoint.endpointUri)

    require(config.hasTolerance()) { "Missing tolerance for $dataProvider" }
    val tolerance = config.tolerance
    require(tolerance.hasWarning()) { "Missing tolerance.warning for $dataProvider" }
    validateBand(dataProvider, "warning", tolerance.warning)
    if (tolerance.hasFailure()) {
      validateBand(dataProvider, "failure", tolerance.failure)
      require(tolerance.failure.thresholdFraction >= tolerance.warning.thresholdFraction) {
        "tolerance.failure.threshold_fraction must be >= tolerance.warning.threshold_fraction " +
          "for $dataProvider"
      }
      require(
        tolerance.failure.minimumAbsoluteDeviation >= tolerance.warning.minimumAbsoluteDeviation
      ) {
        "tolerance.failure.minimum_absolute_deviation must be >= " +
          "tolerance.warning.minimum_absolute_deviation for $dataProvider"
      }
    }
    if (tolerance.hasMinimumImpressionCount()) {
      require(tolerance.minimumImpressionCount >= 0) {
        "tolerance.minimum_impression_count must be non-negative for $dataProvider"
      }
    }

    if (config.hasRequestTimeoutOverride()) {
      val timeout = config.requestTimeoutOverride
      require(Durations.isValid(timeout) && Durations.isPositive(timeout)) {
        "request_timeout_override must be a valid positive duration for $dataProvider"
      }
    }
  }

  private fun validateEndpointUri(dataProvider: String, endpointUri: String) {
    val uri =
      try {
        URI(endpointUri)
      } catch (e: URISyntaxException) {
        // The exception message repeats the whole URI, so report only why it is invalid.
        throw IllegalArgumentException(
          "Invalid endpoint.endpoint_uri for $dataProvider: ${e.reason} at index ${e.index}"
        )
      }
    val host = uri.host?.lowercase()
    require(uri.isAbsolute && !host.isNullOrEmpty()) {
      "endpoint.endpoint_uri must be an absolute URI with a host for $dataProvider"
    }
    require(uri.rawUserInfo == null) {
      "endpoint.endpoint_uri must not contain user info for $dataProvider"
    }
    // The client sends an ID token with every request, so only allow plain HTTP for local tests.
    val scheme = uri.scheme.lowercase()
    require(scheme == "https" || (scheme == "http" && host in LOOPBACK_HOSTS)) {
      "endpoint.endpoint_uri must use HTTPS for $dataProvider, got scheme \"$scheme\" and host " +
        "\"$host\""
    }
  }

  private fun validateBand(dataProvider: String, name: String, band: ToleranceBand) {
    require(band.thresholdFraction.isFinite() && band.thresholdFraction >= 0.0) {
      "tolerance.$name.threshold_fraction must be a non-negative number for $dataProvider"
    }
    require(band.minimumAbsoluteDeviation >= 0) {
      "tolerance.$name.minimum_absolute_deviation must be non-negative for $dataProvider"
    }
  }
}
