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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import java.net.URI
import java.net.URISyntaxException
import java.util.Locale
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.DataProviderKey
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionCapMode
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.NoiseParams.NoiseType
import org.wfanet.measurement.storage.SelectedStorageClient

/** Validates configuration carried in a ResultsFulfiller WorkItem. */
object ResultsFulfillerParamsValidator {
  fun validate(params: ResultsFulfillerParams, expectedDataProvider: String? = null) {
    val dataProviderKey =
      requireNotNull(DataProviderKey.fromName(params.dataProvider)) {
        "Invalid 'data_provider' in results_fulfiller_params: ${params.dataProvider}"
      }
    if (expectedDataProvider != null) {
      require(params.dataProvider == expectedDataProvider) {
        "results_fulfiller_params.data_provider must match the enclosing data provider: " +
          "expected $expectedDataProvider, got ${params.dataProvider}"
      }
    }

    require(params.hasStorageParams()) {
      "Missing 'storage_params' in results_fulfiller_params for ${params.dataProvider}."
    }
    require(params.storageParams.labeledImpressionsBlobDetailsUriPrefix.isNotBlank()) {
      "Missing 'labeled_impressions_blob_details_uri_prefix' in " +
        "results_fulfiller_params.storage_params for ${params.dataProvider}."
    }

    require(params.hasConsentParams()) {
      "Missing 'consent_params' in results_fulfiller_params for ${params.dataProvider}."
    }
    val consentParams = params.consentParams
    require(consentParams.resultCsCertDerResourcePath.isNotBlank()) {
      "Missing 'result_cs_cert_der_resource_path' in results_fulfiller_params.consent_params " +
        "for ${params.dataProvider}."
    }
    require(consentParams.resultCsPrivateKeyDerResourcePath.isNotBlank()) {
      "Missing 'result_cs_private_key_der_resource_path' in " +
        "results_fulfiller_params.consent_params for ${params.dataProvider}."
    }
    require(consentParams.privateEncryptionKeyResourcePath.isNotBlank()) {
      "Missing 'private_encryption_key_resource_path' in " +
        "results_fulfiller_params.consent_params for ${params.dataProvider}."
    }
    val certificateKey =
      requireNotNull(DataProviderCertificateKey.fromName(consentParams.edpCertificateName)) {
        "Invalid 'edp_certificate_name' in results_fulfiller_params.consent_params: " +
          consentParams.edpCertificateName
      }
    require(certificateKey.dataProviderId == dataProviderKey.dataProviderId) {
      "results_fulfiller_params.consent_params.edp_certificate_name must belong to " +
        "${params.dataProvider}."
    }

    require(params.hasCmmsConnection()) {
      "Missing 'cmms_connection' in results_fulfiller_params for ${params.dataProvider}."
    }
    require(params.cmmsConnection.clientCertResourcePath.isNotBlank()) {
      "Missing 'client_cert_resource_path' in results_fulfiller_params.cmms_connection for " +
        "${params.dataProvider}."
    }
    require(params.cmmsConnection.clientPrivateKeyResourcePath.isNotBlank()) {
      "Missing 'client_private_key_resource_path' in results_fulfiller_params.cmms_connection " +
        "for ${params.dataProvider}."
    }

    require(params.hasNoiseParams()) {
      "Missing 'noise_params' in results_fulfiller_params for ${params.dataProvider}."
    }
    require(params.noiseParams.noiseType.isSupported()) {
      "Unsupported noise type in results_fulfiller_params: ${params.noiseParams.noiseType}"
    }

    if (params.hasKAnonymityParams()) {
      // TODO(world-federation-of-advertisers/cross-media-measurement#4466): Support Direct results
      // that use both noise and minimum thresholds.
      require(params.noiseParams.noiseType == NoiseType.NONE) {
        "noise_params.noise_type must be NONE when k_anonymity_params is set"
      }
      require(params.kAnonymityParams.minUsers > 0) {
        "Result minimum thresholds minUsers must be greater than 0, got " +
          params.kAnonymityParams.minUsers
      }
      require(params.kAnonymityParams.minImpressions > 0) {
        "Result minimum thresholds minImpressions must be greater than 0, got " +
          params.kAnonymityParams.minImpressions
      }
      require(params.kAnonymityParams.reachMaxFrequencyPerUser > 0) {
        "Result minimum thresholds reachMaxFrequencyPerUser must be greater than 0, got " +
          params.kAnonymityParams.reachMaxFrequencyPerUser
      }
    }

    require(
      params.impressionMaxFrequencyPerUser >= -1 &&
        params.impressionMaxFrequencyPerUser <= Byte.MAX_VALUE
    ) {
      "impressionMaxFrequencyPerUser must be between -1 and ${Byte.MAX_VALUE}, got " +
        params.impressionMaxFrequencyPerUser
    }
    requireCapMatchesMode(params.impressionCapMode, params.impressionMaxFrequencyPerUser)

    for ((modelLine, source) in params.modelLineDataSourcesMap) {
      requireNotNull(ModelLineKey.fromName(modelLine)) {
        "Invalid model line in results_fulfiller_params.model_line_data_sources: $modelLine"
      }
      if (source.hasKingdomModelLine()) {
        requireNotNull(ModelLineKey.fromName(source.kingdomModelLine)) {
          "Invalid kingdom_model_line for data source $modelLine: '${source.kingdomModelLine}'"
        }
      }
      require(source.blobUriPrefix.isNotBlank()) {
        "Missing blob_uri_prefix for model line $modelLine"
      }
      SelectedStorageClient.parseBlobUri(source.blobUriPrefix)
      val start = source.validStartDate.takeIf { source.hasValidStartDate() }?.toLocalDate()
      val end = source.validEndDate.takeIf { source.hasValidEndDate() }?.toLocalDate()
      require(start == null || end == null || start <= end) {
        "Invalid validity window for model line $modelLine"
      }
    }

    require(params.multiPartyConfig.supportedNoiseTypesList.all { it.isSupported() }) {
      "Unsupported multi-party noise type in results_fulfiller_params"
    }

    for ((kekUri, keyName) in params.trusteeParams.kekUriToKeyNameMap) {
      require(TRUSTEE_KEY_NAME_PATTERN.matches(keyName)) {
        "Invalid key name format in results_fulfiller_params.trustee_params: '$keyName' for URI " +
          "'$kekUri'. Key name must match pattern [a-zA-Z0-9_-]{1,63}"
      }
    }

    TrusTeeV2ImpressionCount.validateConfig(
      params.trusTeeV2Config.impressionCountMode,
      params.trusTeeV2Config.maxFrequencyPerUserOrNull,
    )

    if (params.hasEventGroupReferenceIdEntityKeyMapping()) {
      require(params.eventGroupReferenceIdEntityKeyMapping.entityType.isNotBlank()) {
        "Missing 'entity_type' in " +
          "results_fulfiller_params.event_group_reference_id_entity_key_mapping."
      }
    }

    require(params.wholeBlobEntityTypesList.all { it.isNotBlank() }) {
      "Blank value in results_fulfiller_params.whole_blob_entity_types."
    }

    if (params.hasImpressionValidation()) {
      validateImpressionValidation(params.impressionValidation)
    }
  }

  /** Returns the explicit Kingdom names in validated [params], keyed by storage model line. */
  fun kingdomModelLines(params: ResultsFulfillerParams): Map<String, String> =
    params.modelLineDataSourcesMap
      .filterValues { it.hasKingdomModelLine() }
      .mapValues { (_, source) -> source.kingdomModelLine }

  /**
   * Returns the impression validation of [params] with defaults applied, or `null` if it is unset.
   *
   * [params] must have passed [validate].
   */
  fun impressionValidationWithDefaults(
    params: ResultsFulfillerParams
  ): ImpressionValidationParams? {
    if (!params.hasImpressionValidation()) {
      return null
    }
    val impressionValidation = params.impressionValidation
    if (impressionValidation.hasMinimumImpressionCount()) {
      return impressionValidation
    }
    return impressionValidation
      .toBuilder()
      .setMinimumImpressionCount(DEFAULT_MINIMUM_IMPRESSION_COUNT)
      .build()
  }

  private fun validateImpressionValidation(impressionValidation: ImpressionValidationParams) {
    validateEndpointUri(impressionValidation.endpointUri)

    require(impressionValidation.hasWarning()) {
      "Missing 'warning' in results_fulfiller_params.impression_validation."
    }
    validateBand("warning", impressionValidation.warning)
    if (impressionValidation.hasFailure()) {
      val failure = impressionValidation.failure
      validateBand("failure", failure)
      val warning = impressionValidation.warning
      require(failure.thresholdFraction >= warning.thresholdFraction) {
        "impression_validation.failure.threshold_fraction (${failure.thresholdFraction}) must " +
          "be at least warning.threshold_fraction (${warning.thresholdFraction})."
      }
      require(failure.minimumAbsoluteDeviation >= warning.minimumAbsoluteDeviation) {
        "impression_validation.failure.minimum_absolute_deviation " +
          "(${failure.minimumAbsoluteDeviation}) must be at least " +
          "warning.minimum_absolute_deviation (${warning.minimumAbsoluteDeviation})."
      }
    }

    if (impressionValidation.hasMinimumImpressionCount()) {
      require(impressionValidation.minimumImpressionCount >= 0) {
        "impression_validation.minimum_impression_count must be non-negative, got " +
          impressionValidation.minimumImpressionCount
      }
    }

    if (impressionValidation.hasRequestTimeout()) {
      val timeout = impressionValidation.requestTimeout
      require(timeout.nanos in 0 until NANOS_PER_SECOND) {
        "impression_validation.request_timeout is not a valid duration."
      }
      require(!timeout.toDuration().isNegative && !timeout.toDuration().isZero) {
        "impression_validation.request_timeout must be positive."
      }
    }
  }

  private fun validateEndpointUri(endpointUri: String) {
    require(endpointUri.isNotEmpty()) {
      "Missing 'endpoint_uri' in results_fulfiller_params.impression_validation."
    }
    // The URI is not echoed: a malformed one could carry credentials.
    val uri =
      try {
        URI(endpointUri)
      } catch (e: URISyntaxException) {
        throw IllegalArgumentException(
          "impression_validation.endpoint_uri is not a valid URI: ${e.reason}"
        )
      }
    require(uri.isAbsolute && !uri.host.isNullOrEmpty()) {
      "impression_validation.endpoint_uri must be an absolute URI with a host."
    }
    require(uri.rawUserInfo == null) {
      "impression_validation.endpoint_uri must not contain user info."
    }
    when (uri.scheme.lowercase(Locale.ROOT)) {
      "https" -> {}
      "http" ->
        require(uri.host.lowercase(Locale.ROOT) in LOOPBACK_HOSTS) {
          "impression_validation.endpoint_uri must use HTTPS unless its host is loopback."
        }
      else -> throw IllegalArgumentException("impression_validation.endpoint_uri must use HTTPS.")
    }
  }

  private fun validateBand(name: String, band: ImpressionValidationParams.ToleranceBand) {
    require(band.thresholdFraction.isFinite() && band.thresholdFraction >= 0.0) {
      "impression_validation.$name.threshold_fraction must be finite and non-negative, got " +
        band.thresholdFraction
    }
    require(band.minimumAbsoluteDeviation >= 0) {
      "impression_validation.$name.minimum_absolute_deviation must be non-negative, got " +
        band.minimumAbsoluteDeviation
    }
  }

  private fun NoiseType.isSupported(): Boolean {
    return this != NoiseType.UNSPECIFIED && this != NoiseType.UNRECOGNIZED
  }

  private val TRUSTEE_KEY_NAME_PATTERN = Regex("[a-zA-Z0-9_-]{1,63}")

  /** Default of `impression_validation.minimum_impression_count`. */
  const val DEFAULT_MINIMUM_IMPRESSION_COUNT = 1000L

  private const val NANOS_PER_SECOND = 1_000_000_000
  private val LOOPBACK_HOSTS = setOf("localhost", "127.0.0.1", "[::1]")
}

/**
 * Throws if [configuredCap] and [impressionCapMode] disagree.
 *
 * Only [ImpressionCapMode.CUSTOM_CAP] reads `impression_max_frequency_per_user`, and it requires a
 * positive value. Every other explicit mode carries the choice itself, so a configured cap there is
 * an operator setting a value that would be silently ignored. [ImpressionCapMode.UNSPECIFIED] is
 * exempt: reading the field is what it is for.
 */
fun requireCapMatchesMode(impressionCapMode: ImpressionCapMode, configuredCap: Int) {
  when (impressionCapMode) {
    ImpressionCapMode.CUSTOM_CAP ->
      require(configuredCap > 0) {
        "impression_max_frequency_per_user must be greater than zero under CUSTOM_CAP, got " +
          "$configuredCap"
      }
    ImpressionCapMode.UNCAPPED,
    ImpressionCapMode.USE_MEASUREMENT_SPEC_CAP,
    ImpressionCapMode.DYNAMIC ->
      require(configuredCap == 0) {
        "impression_max_frequency_per_user is ignored under $impressionCapMode and must be unset, " +
          "got $configuredCap"
      }
    ImpressionCapMode.UNSPECIFIED -> {}
    ImpressionCapMode.UNRECOGNIZED ->
      throw IllegalArgumentException("Unrecognized impression_cap_mode")
  }
}
