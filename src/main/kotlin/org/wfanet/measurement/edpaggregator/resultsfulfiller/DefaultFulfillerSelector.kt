/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

import com.google.crypto.tink.KmsClient
import com.google.protobuf.kotlin.unpack
import java.util.logging.Logger
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.EncryptionPublicKey
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.ProtocolConfig.NoiseMechanism
import org.wfanet.measurement.api.v2alpha.Requisition
import org.wfanet.measurement.api.v2alpha.RequisitionFulfillmentGrpcKt
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.dataprovider.RequisitionRefusalException
import org.wfanet.measurement.edpaggregator.resultsfulfiller.compute.protocols.direct.DirectMeasurementResultFactory
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.DirectMeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.HMShuffleMeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.MeasurementFulfiller
import org.wfanet.measurement.edpaggregator.resultsfulfiller.fulfillers.TrusTeeMeasurementFulfiller
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionCapMode
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.TrusTeeV2Config
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.FrequencyVectorBuilder
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.common.FrequencyVectorSampling
import org.wfanet.measurement.eventdataprovider.requisition.v2alpha.trustee.FulfillRequisitionRequestBuilder as TrusteeFulfillRequisitionRequestBuilder

/**
 * Configuration for TrusTee protocol envelope encryption.
 *
 * @property kmsClient The KMS client for encryption operations.
 * @property workloadIdentityProvider The workload identity provider URL for GCP WIF.
 * @property impersonatedServiceAccount The service account to impersonate for KMS operations.
 */
data class TrusTeeConfig(
  val kmsClient: KmsClient,
  val workloadIdentityProvider: String,
  val impersonatedServiceAccount: String,
  val awsKmsParams: FulfillRequisitionRequest.Header.TrusTee.EnvelopeEncryption.AwsKmsParams?,
) {
  /**
   * Builds EncryptionParams for the TrusTee protocol using the provided KEK URI.
   *
   * If the kekUri is found in the kekUriToKeyNameMap, the output KEK URI will be constructed by
   * replacing the key name in the original URI with the mapped key name (on the same keyring). If
   * not found in the map, the original kekUri is used unchanged.
   *
   * @param kekUri The KEK URI from BlobDetails.encryptedDek.
   * @param kekUriToKeyNameMap Map from input KEK URI to output key name for re-encryption.
   * @return EncryptionParams for the TrusTee fulfillment request builder.
   */
  fun buildEncryptionParams(
    kekUri: String,
    kekUriToKeyNameMap: Map<String, String>,
  ): TrusteeFulfillRequisitionRequestBuilder.EncryptionParams {
    val remappedKekUri = remapKekUri(kekUri, kekUriToKeyNameMap)
    return TrusteeFulfillRequisitionRequestBuilder.EncryptionParams(
      kmsClient = kmsClient,
      kmsKekUri = remappedKekUri,
      workloadIdentityProvider = workloadIdentityProvider,
      impersonatedServiceAccount = impersonatedServiceAccount,
      awsKmsParams = awsKmsParams,
    )
  }

  /**
   * Remaps the input KEK URI using the provided map.
   *
   * If the kekUri is found in the map, constructs a new KEK URI by replacing the key name/ID
   * component with the mapped value (keeping the same keyring/account). Supports both GCP and AWS
   * KMS URI formats. If not found, returns the original kekUri unchanged.
   */
  private fun remapKekUri(kekUri: String, kekUriToKeyNameMap: Map<String, String>): String {
    val mappedKeyName = kekUriToKeyNameMap[kekUri] ?: return kekUri

    val gcpMatch = KmsConstants.GCP_KMS_KEY_URI_REGEX.matchEntire(kekUri)
    if (gcpMatch != null) {
      val (project, location, keyRing) = gcpMatch.destructured
      return "gcp-kms://projects/$project/locations/$location/keyRings/$keyRing/cryptoKeys/$mappedKeyName"
    }

    val awsMatch = KmsConstants.AWS_KMS_KEY_URI_REGEX.matchEntire(kekUri)
    if (awsMatch != null) {
      val (region, account) = awsMatch.destructured
      return "aws-kms://arn:aws:kms:$region:$account:key/$mappedKeyName"
    }

    return kekUri
  }
}

/**
 * The cap that leaves a vector's per-user frequencies as the source data has them.
 *
 * [FrequencyVectorBuilder] reads -1 as "no override" rather than "no cap", falling back to the
 * `MeasurementSpec`, so it cannot express an uncapped vector. `StripedByteFrequencyVector` already
 * saturates each VID at `Byte.MAX_VALUE`, so capping there changes nothing.
 */
internal const val UNCAPPED = 127

/**
 * Returns the per-user cap to build the frequency vector with, for [impressionCapMode].
 *
 * [ImpressionCapMode.DYNAMIC] derives its clip from the frequency distribution, so it needs the raw
 * per-user frequencies. Capping the vector first hides every frequency above the cap, leaving the
 * search to choose a clip for a distribution the data does not have.
 *
 * The remaining modes cap the vector as before. Null defers to the `MeasurementSpec`, which is what
 * both [ImpressionCapMode.UNCAPPED] and [ImpressionCapMode.USE_MEASUREMENT_SPEC_CAP] want: an
 * uncapped count is summed from the raw vector the EDP Aggregator already holds, so the cap here
 * only bounds reach and frequency.
 */
internal fun frequencyVectorCap(
  impressionCapMode: ImpressionCapMode,
  overrideImpressionMaxFrequencyPerUser: Int?,
): Int? =
  when (impressionCapMode) {
    ImpressionCapMode.DYNAMIC -> UNCAPPED
    ImpressionCapMode.UNCAPPED,
    ImpressionCapMode.USE_MEASUREMENT_SPEC_CAP -> null
    ImpressionCapMode.CUSTOM_CAP,
    ImpressionCapMode.UNSPECIFIED -> overrideImpressionMaxFrequencyPerUser
    ImpressionCapMode.UNRECOGNIZED ->
      throw IllegalArgumentException("Unrecognized impression_cap_mode")
  }

/**
 * Default implementation that routes requisitions to protocol-specific fulfillers.
 *
 * @param requisitionsStub gRPC stub for Direct protocol requisitions
 * @param requisitionsThrottler paces outbound `GetRequisition` calls to Kingdom
 * @param kingdomThrottler paces outbound `FulfillDirectRequisition` calls to Kingdom, which share
 *   Kingdom's default per-principal rate-limit bucket with other Kingdom RPC methods without a
 *   dedicated per-method limit (`GetRequisition` and `ListRequisitions` each have their own)
 * @param requisitionFulfillmentStubMap duchy name → gRPC stub mapping for HM Shuffle and TrusTee
 * @param dataProviderCertificateKey EDP certificate identifier for result signing
 * @param dataProviderSigningKeyHandle cryptographic key for result authentication
 * @param noiserSelector strategy for selecting differential privacy mechanisms
 * @param resultMinimumThresholds optional small-cell suppression thresholds; null disables
 *   suppression
 * @param disableMultiPartyFrequencyVectorSuppression whether to skip result-minimum suppression for
 *   HMSS and TrusTee v1 multi-publisher frequency-vector contributions. Direct and TrusTeeV2
 *   results are unaffected.
 * @param impressionCapMode how the per-user impression cap is chosen.
 * @param overrideImpressionMaxFrequencyPerUser optional frequency cap override; null or -1 means no
 *   capping and uses totalUncappedImpressions instead
 * @param supportedMultiPartyNoiseMechanisms set of [NoiseMechanism] values this EDP supports for
 *   multi-party protocols (HMSS, TrusTee). When non-empty, any HMSS or TrusTee requisition whose
 *   protocol noise mechanism is not in this set will be refused. When empty, no multi-party noise
 *   validation is performed. TrusTeeV2 is not covered: its `ProtocolConfig` carries no mechanism,
 *   because the noise is fixed in the attested image.
 * @param trusTeeConfig configuration for TrusTee protocol; null disables TrusTee
 * @param trusTeeV2ImpressionCountMode how a TrusTeeV2 fulfillment builds the impression count it
 *   carries alongside the frequency vector; UNSPECIFIED sends no count, leaving the TEE to derive
 *   one from the vector
 * @param trusTeeV2MaxFrequencyPerUser the per-user clip under NOISED; null clips dynamically
 * @param omitTrusTeeV2ClippingMetric whether this data provider opts out of raw clipping telemetry
 */
class DefaultFulfillerSelector(
  private val requisitionsStub: RequisitionsGrpcKt.RequisitionsCoroutineStub,
  private val requisitionsThrottler: Throttler,
  private val kingdomThrottler: Throttler,
  private val requisitionFulfillmentStubMap:
    Map<String, RequisitionFulfillmentGrpcKt.RequisitionFulfillmentCoroutineStub>,
  private val dataProviderCertificateKey: DataProviderCertificateKey,
  private val dataProviderSigningKeyHandle: SigningKeyHandle,
  private val noiserSelector: NoiserSelector,
  private val resultMinimumThresholds: ResultMinimumThresholds?,
  private val disableMultiPartyFrequencyVectorSuppression: Boolean,
  private val overrideImpressionMaxFrequencyPerUser: Int?,
  private val impressionCapMode: ImpressionCapMode = ImpressionCapMode.UNSPECIFIED,
  private val supportedMultiPartyNoiseMechanisms: Set<NoiseMechanism>,
  private val trusTeeConfig: TrusTeeConfig? = null,
  private val kekUriToKeyNameMap: Map<String, String> = emptyMap(),
  private val trusTeeV2ImpressionCountMode: TrusTeeV2Config.ImpressionCountMode,
  private val trusTeeV2MaxFrequencyPerUser: Int?,
  private val logMeasurementValues: Boolean,
  private val metrics: ResultsFulfillerMetrics,
  private val omitTrusTeeV2ClippingMetric: Boolean = false,
) : FulfillerSelector {

  override val tracksTrusTeeV2Clipping: Boolean =
    !omitTrusTeeV2ClippingMetric &&
      trusTeeV2ImpressionCountMode == TrusTeeV2Config.ImpressionCountMode.UNNOISED

  init {
    val keyNamePattern = Regex("[a-zA-Z0-9_-]{1,63}")
    for ((kekUri, keyName) in kekUriToKeyNameMap) {
      require(keyNamePattern.matches(keyName)) {
        "Invalid key name format in kekUriToKeyNameMap: '$keyName' for URI '$kekUri'. " +
          "Key name must match pattern [a-zA-Z0-9_-]{1,63}"
      }
    }
  }

  /**
   * Selects the appropriate fulfiller based on requisition protocol configuration.
   *
   * @param requisition requisition containing protocol configuration
   * @param measurementSpec measurement specification including DP parameters
   * @param requisitionSpec decrypted requisition details including nonce
   * @param frequencyVector frequency vector containing per-VID frequency counts
   * @param populationSpec population definition for VID range validation
   * @param kekUri the KEK URI from BlobDetails.encryptedDek for TrusTee encryption. Required if the
   *   frequencyVector is non-empty and the protocol is TrusTee.
   * @return protocol-specific fulfiller ready for execution
   * @throws IllegalArgumentException if no supported protocol is found
   */
  override suspend fun selectFulfiller(
    requisition: Requisition,
    measurementSpec: MeasurementSpec,
    requisitionSpec: RequisitionSpec,
    frequencyVector: StripedByteFrequencyVector,
    populationSpec: PopulationSpec,
    kekUri: String?,
  ): MeasurementFulfiller {

    val frequencyDataBytes = frequencyVector.getByteArray()

    val protocols = requisition.protocolConfig.protocolsList
    // Direct takes precedence over multi-publisher options and retains its threshold behavior.
    val selectedProtocolIsMultiPub = protocols.none { it.hasDirect() }
    val resultMinimumThresholdsForFrequencyVector =
      if (disableMultiPartyFrequencyVectorSuppression && selectedProtocolIsMultiPub) {
        null
      } else {
        resultMinimumThresholds
      }

    fun sampling(): FrequencyVectorSampling =
      FrequencyVectorSampling(
        populationSpec,
        measurementSpec,
        resultMinimumThresholdsForFrequencyVector,
        frequencyVectorCap(impressionCapMode, overrideImpressionMaxFrequencyPerUser),
      )

    fun sampledFrequencyData(): ByteArray = sampling().sample(frequencyDataBytes)

    return if (requisition.protocolConfig.protocolsList.any { it.hasDirect() }) {
      val totalUncappedImpressions = frequencyVector.getTotalUncappedImpressions()
      buildDirectMeasurementFulfiller(
        requisition = requisition,
        measurementSpec = measurementSpec,
        requisitionSpec = requisitionSpec,
        maxPopulation = null,
        frequencyData = sampledFrequencyData(),
        resultMinimumThresholds = resultMinimumThresholds,
        totalUncappedImpressions = totalUncappedImpressions,
      )
    } else if (requisition.protocolConfig.protocolsList.any { it.hasTrusTeeV2() }) {
      // `ProtocolConfig.TrusTeeV2` carries no fields. The noise mechanism and the result minimum
      // thresholds are fixed in the attested image, so there is nothing to validate here and the
      // TEE applies the thresholds after noising rather than this EDP applying them first.
      if (resultMinimumThresholds != null) {
        logger.warning(
          "Configured result minimum thresholds do not apply to ${requisition.name}: a TrusTeeV2 " +
            "fulfillment is thresholded in the attested image, which carries its own values."
        )
      }
      val vectorSampling = sampling()
      // This metric describes only the raw clipped sample, so use the provider's thresholds
      // independently of any thresholds applied to the combined result in TrusTEE v2.
      val clippingStats =
        if (tracksTrusTeeV2Clipping) {
          frequencyVector.clippingStats(vectorSampling.primaryRange, vectorSampling.wrappedRange)
        } else {
          null
        }
      TrusTeeMeasurementFulfiller(
        requisition,
        requisitionSpec.nonce,
        vectorSampling.sample(frequencyDataBytes),
        requisitionFulfillmentStubMap,
        requisitionsStub,
        requisitionsThrottler,
        buildTrusTeeEncryptionParams(kekUri, frequencyVector),
        if (trusTeeV2ImpressionCountMode == TrusTeeV2Config.ImpressionCountMode.UNSPECIFIED) {
          null
        } else {
          TrusTeeV2ImpressionCount.buildFulfillmentDetails(
            trusTeeV2ImpressionCountMode,
            trusTeeV2MaxFrequencyPerUser,
            frequencyDataBytes,
            frequencyVector.getTotalUncappedImpressions(),
          )
        },
        onFulfilled =
          clippingStats
            ?.takeIf {
              it.impressions > 0L &&
                it.vids >= (resultMinimumThresholds?.minUsers ?: 0) &&
                it.impressions >= (resultMinimumThresholds?.minImpressions ?: 0)
            }
            ?.let { stats -> { metrics.frequencyVectorImpressionsClipped.add(stats.impressions) } },
      )
    } else if (requisition.protocolConfig.protocolsList.any { it.hasTrusTee() }) {
      val trusTeeProtocolConfig =
        requisition.protocolConfig.protocolsList.first { it.hasTrusTee() }.trusTee
      validateMultiPartyNoiseMechanism(trusTeeProtocolConfig.noiseMechanism)

      val trusTeeEncryptionParams = buildTrusTeeEncryptionParams(kekUri, frequencyVector)

      if (resultMinimumThresholdsForFrequencyVector == null) {
        TrusTeeMeasurementFulfiller(
          requisition,
          requisitionSpec.nonce,
          sampledFrequencyData(),
          requisitionFulfillmentStubMap,
          requisitionsStub,
          requisitionsThrottler,
          trusTeeEncryptionParams,
          onFulfilled = null,
        )
      } else {
        val protocolThresholds =
          if (trusTeeProtocolConfig.hasResultMinimumThresholds())
            trusTeeProtocolConfig.resultMinimumThresholds
          else null
        val protocolMinUsers = protocolThresholds?.minUsers ?: 0
        val protocolMinImpressions = protocolThresholds?.minImpressions ?: 0
        TrusTeeMeasurementFulfiller.buildThresholded(
          requisition,
          requisitionSpec.nonce,
          measurementSpec,
          sampledFrequencyData(),
          requisitionFulfillmentStubMap,
          requisitionsStub,
          requisitionsThrottler,
          resultMinimumThresholdsForFrequencyVector,
          protocolMinUsers,
          protocolMinImpressions,
          maxPopulation = null,
          trusTeeEncryptionParams,
        )
      }
    } else if (
      requisition.protocolConfig.protocolsList.any { it.hasHonestMajorityShareShuffle() }
    ) {
      val vec =
        FrequencyVectorBuilder(
          populationSpec = populationSpec,
          measurementSpec = measurementSpec,
          frequencyDataBytes = frequencyDataBytes,
          strict = false,
          resultMinimumThresholds = resultMinimumThresholdsForFrequencyVector,
          overrideImpressionMaxFrequencyPerUser =
            frequencyVectorCap(impressionCapMode, overrideImpressionMaxFrequencyPerUser),
        )

      val hmssNoiseMechanism =
        requisition.protocolConfig.protocolsList
          .first { it.hasHonestMajorityShareShuffle() }
          .honestMajorityShareShuffle
          .noiseMechanism
      validateMultiPartyNoiseMechanism(hmssNoiseMechanism)

      if (resultMinimumThresholdsForFrequencyVector == null) {
        HMShuffleMeasurementFulfiller(
          requisition,
          requisitionSpec.nonce,
          vec.build(),
          dataProviderSigningKeyHandle,
          dataProviderCertificateKey,
          requisitionFulfillmentStubMap,
          requisitionsStub,
          requisitionsThrottler,
        )
      } else {
        HMShuffleMeasurementFulfiller.buildThresholded(
          requisition,
          requisitionSpec.nonce,
          measurementSpec,
          populationSpec,
          vec,
          dataProviderSigningKeyHandle,
          dataProviderCertificateKey,
          requisitionFulfillmentStubMap,
          requisitionsStub,
          requisitionsThrottler,
          resultMinimumThresholdsForFrequencyVector,
          maxPopulation = null,
        )
      }
    } else {
      throw IllegalArgumentException("Protocol not supported for ${requisition.name}")
    }
  }

  /**
   * Builds the envelope encryption params for a TrusTEE fulfillment from the [kekUri] on the
   * `BlobDetails`.
   *
   * Returns null when there is no [kekUri], which means there were no input blobs. Only an empty
   * vector can be fulfilled then, since no project is known to encrypt with.
   */
  private fun buildTrusTeeEncryptionParams(
    kekUri: String?,
    frequencyVector: StripedByteFrequencyVector,
  ): TrusteeFulfillRequisitionRequestBuilder.EncryptionParams? {
    if (kekUri == null) {
      val totalUncappedImpressions = frequencyVector.getTotalUncappedImpressions()
      require(totalUncappedImpressions == 0L) {
        "TrusTee or TrusTeeV2 protocol selected with null kekUri but totalUncappedImpressions " +
          "is $totalUncappedImpressions. Expected 0 impressions when no data sources are available."
      }
      return null
    }
    requireNotNull(trusTeeConfig) {
      "TrusTee or TrusTeeV2 protocol selected but trusTeeConfig is null. " +
        "TrusTeeConfig must be provided when impression data sources are available."
    }
    return trusTeeConfig.buildEncryptionParams(kekUri, kekUriToKeyNameMap)
  }

  /**
   * Validates that [noiseMechanism] is in [supportedMultiPartyNoiseMechanisms].
   *
   * No-op when [supportedMultiPartyNoiseMechanisms] is empty.
   */
  private fun validateMultiPartyNoiseMechanism(noiseMechanism: NoiseMechanism) {
    if (
      supportedMultiPartyNoiseMechanisms.isNotEmpty() &&
        noiseMechanism !in supportedMultiPartyNoiseMechanisms
    ) {
      throw RequisitionRefusalException.Default(
        Requisition.Refusal.Justification.SPEC_INVALID,
        "Multi-party noise mechanism $noiseMechanism is not in the supported set: " +
          "$supportedMultiPartyNoiseMechanisms.",
      )
    }
  }

  /** Builds a Direct protocol fulfiller. */
  private suspend fun buildDirectMeasurementFulfiller(
    requisition: Requisition,
    measurementSpec: MeasurementSpec,
    requisitionSpec: RequisitionSpec,
    maxPopulation: Int?,
    frequencyData: ByteArray,
    resultMinimumThresholds: ResultMinimumThresholds?,
    totalUncappedImpressions: Long,
  ): DirectMeasurementFulfiller {
    val measurementEncryptionPublicKey: EncryptionPublicKey =
      measurementSpec.measurementPublicKey.unpack()
    val directProtocolConfig =
      requisition.protocolConfig.protocolsList.first { it.hasDirect() }.direct
    val noiseMechanism =
      noiserSelector.selectNoiseMechanism(directProtocolConfig.noiseMechanismsList)

    val result =
      DirectMeasurementResultFactory.buildMeasurementResult(
        directProtocolConfig,
        noiseMechanism,
        measurementSpec,
        frequencyData,
        maxPopulation,
        resultMinimumThresholds = resultMinimumThresholds,
        impressionMaxFrequencyPerUser = overrideImpressionMaxFrequencyPerUser,
        totalUncappedImpressions = totalUncappedImpressions,
        impressionCapMode = impressionCapMode,
        logMeasurementValues = logMeasurementValues,
      )
    return DirectMeasurementFulfiller(
      requisition.name,
      requisition.dataProviderCertificate,
      result,
      requisitionSpec.nonce,
      measurementEncryptionPublicKey,
      directProtocolConfig,
      noiseMechanism,
      dataProviderSigningKeyHandle,
      dataProviderCertificateKey,
      requisitionsStub,
      requisitionsThrottler,
      kingdomThrottler,
      logMeasurementValues = logMeasurementValues,
    )
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
  }
}
