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
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.Parser
import java.nio.file.Paths
import java.security.cert.X509Certificate
import org.wfanet.measurement.api.v2alpha.DataProviderCertificateKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.readCertificate
import org.wfanet.measurement.common.crypto.readPrivateKey
import org.wfanet.measurement.common.crypto.tink.loadPrivateKey
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.readByteString
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.edpaggregator.EventGroupReferenceIdEntityKeyMapping
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.NoiseParams.NoiseType
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.StorageParams
import org.wfanet.measurement.edpaggregator.validation.EdpValidationMetrics
import org.wfanet.measurement.edpaggregator.validation.ValidationCloudFunctionClient
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem.WorkItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication
import org.wfanet.measurement.storage.BlobUri
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient

/**
 * Application for fulfilling results in the CMMS.
 *
 * This class extends [BaseTeeApplication] and is responsible for processing work items related to
 * results fulfillment. It orchestrates the retrieval of storage configurations, certificate and key
 * loading, and the invocation of the [ResultsFulfiller] to process requisitions.
 *
 * @param subscriptionId The subscription ID for the queue subscriber.
 * @param queueSubscriber The [QueueSubscriber] instance for receiving work items.
 * @param parser The protobuf [Parser] for [WorkItem] messages.
 * @param workItemsClient gRPC client stub for [WorkItemsGrpcKt.WorkItemsCoroutineStub].
 * @param workItemAttemptsClient gRPC client stub for
 *   [WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub].
 * @param requisitionMetadataStub used to sync [Requisition]s with RequisitionMetadataStorage
 * @param impressionMetadataStub used to get impressions metadata from ImpressionMetadataStorage
 * @param requisitionStubFactory Factory for creating requisition stubs.
 * @param kmsClient The Tink [KmsClient] for key management.
 * @param getImpressionsMetadataStorageConfig Lambda to obtain [StorageConfig] for impressions
 *   metadata.
 * @param getImpressionsStorageConfig Lambda to obtain [StorageConfig] for impressions.
 * @param getRequisitionsStorageConfig Lambda to obtain [StorageConfig] for requisitions.
 * @param modelLineInfoMap map of model line to [ModelLineInfo]
 * @param pipelineConfiguration Configuration for the event processing pipeline.
 * @param requisitionsThrottler paces outbound `GetRequisition` calls to Kingdom. Shared across this
 *   app's own pre-check and the fulfillers it dispatches to, so the throttle budget covers all
 *   `GetRequisition` traffic this process makes.
 * @param kingdomThrottler paces outbound `FulfillDirectRequisition`/`RefuseRequisition` calls to
 *   Kingdom, which share Kingdom's default per-principal rate-limit bucket with other Kingdom RPC
 *   methods without a dedicated per-method limit (`GetRequisition` and `ListRequisitions` each have
 *   their own).
 * @param metrics Metrics recorder for telemetry.
 * @param impressionValidationMetrics metrics of impression validation, shared by every WorkItem.
 * @param createImpressionValidationClient creates the client for `DataProvider` impression-query
 *   endpoints, on first use by a WorkItem whose `ResultsFulfillerParams` set
 *   `impression_validation`.
 * @param dataProvidersWithTrusTeeV2ClippingMetric DataProvider resource names that opt in to raw
 *   clipping telemetry.
 * @param modelLineStorageClientFactory builds the client used to read model-line completion
 *   markers.
 * @constructor Initializes the application with all required dependencies for result fulfillment.
 */
class ResultsFulfillerApp(
  subscriptionId: String,
  queueSubscriber: QueueSubscriber,
  parser: Parser<WorkItem>,
  workItemsClient: WorkItemsGrpcKt.WorkItemsCoroutineStub,
  workItemAttemptsClient: WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub,
  private val requisitionMetadataStub: RequisitionMetadataServiceCoroutineStub,
  private val impressionMetadataStub: ImpressionMetadataServiceCoroutineStub,
  private val requisitionStubFactory: RequisitionStubFactory,
  private val kmsClients: Map<String, KmsClient>,
  private val trusTeeConfigs: Map<String, TrusTeeConfig>,
  private val getImpressionsMetadataStorageConfig: (StorageParams) -> StorageConfig,
  private val getImpressionsStorageConfig: (StorageParams) -> StorageConfig,
  private val getRequisitionsStorageConfig: (StorageParams) -> StorageConfig,
  private val modelLineInfoMap: Map<String, ModelLineInfo>,
  private val pipelineConfiguration: PipelineConfiguration = DEFAULT_PIPELINE_CONFIGURATION,
  private val requisitionsThrottler: Throttler,
  private val kingdomThrottler: Throttler,
  private val metrics: ResultsFulfillerMetrics,
  private val logMeasurementValues: Boolean,
  private val impressionValidationMetrics: EdpValidationMetrics = EdpValidationMetrics(),
  private val createImpressionValidationClient: () -> ValidationCloudFunctionClient = {
    ValidationCloudFunctionClient()
  },
  private val dataProvidersWithTrusTeeV2ClippingMetric: Set<String>,
  private val modelLineStorageClientFactory: (BlobUri, StorageConfig) -> StorageClient =
    { uri, config ->
      SelectedStorageClient(uri, config.rootDirectory, config.projectId).underlyingClient
    },
) :
  BaseTeeApplication(
    subscriptionId = subscriptionId,
    queueSubscriber = queueSubscriber,
    parser = parser,
    workItemsStub = workItemsClient,
    workItemAttemptsStub = workItemAttemptsClient,
  ) {

  override suspend fun runWork(message: Any) {
    val workItemParams = message.unpack(WorkItemParams::class.java)
    val fulfillerParams = workItemParams.appParams.unpack(ResultsFulfillerParams::class.java)
    ResultsFulfillerParamsValidator.validate(fulfillerParams)
    val requisitionsBlobUri = workItemParams.dataPathParams.dataPath

    val storageParams = fulfillerParams.storageParams

    val requisitionsStorageConfig = getRequisitionsStorageConfig(storageParams)
    val impressionsMetadataStorageConfig = getImpressionsMetadataStorageConfig(storageParams)
    val impressionsStorageConfig = getImpressionsStorageConfig(storageParams)

    // Load grouped requisitions from storage
    val groupedRequisitions =
      loadGroupedRequisitions(requisitionsBlobUri, requisitionsStorageConfig)
    val requisitionsStub = requisitionStubFactory.buildRequisitionsStub(fulfillerParams)
    // Shares the Requisitions stub's Kingdom channel and caller credentials.
    val modelLinesStub =
      ModelLinesCoroutineStub(requisitionsStub.channel, requisitionsStub.callOptions)

    val requisitionFulfillmentStubsMap =
      requisitionStubFactory.buildRequisitionFulfillmentStubs(fulfillerParams)
    val dataProviderCertificateKey =
      checkNotNull(
        DataProviderCertificateKey.fromName(fulfillerParams.consentParams.edpCertificateName)
      )
    val consentCertificateFile =
      checkNotNull(
          getRuntimePath(Paths.get(fulfillerParams.consentParams.resultCsCertDerResourcePath))
        )
        .toFile()
    val consentPrivateKeyFile =
      checkNotNull(
          getRuntimePath(Paths.get(fulfillerParams.consentParams.resultCsPrivateKeyDerResourcePath))
        )
        .toFile()
    val encryptionPrivateKeyFile =
      checkNotNull(
          getRuntimePath(Paths.get(fulfillerParams.consentParams.privateEncryptionKeyResourcePath))
        )
        .toFile()
    val consentCertificate: X509Certificate =
      consentCertificateFile.inputStream().use { input -> readCertificate(input) }
    val consentPrivateEncryptionKey =
      readPrivateKey(consentPrivateKeyFile.readByteString(), consentCertificate.publicKey.algorithm)
    val dataProviderResultSigningKeyHandle =
      SigningKeyHandle(consentCertificate, consentPrivateEncryptionKey)

    val kmsClient = kmsClients[fulfillerParams.dataProvider]
    requireNotNull(kmsClient) { "KMS client not found for ${fulfillerParams.dataProvider}" }

    val impressionsDataSourceProvider =
      ImpressionDataSourceProvider(
        impressionMetadataStub = impressionMetadataStub,
        dataProvider = fulfillerParams.dataProvider,
        impressionsMetadataStorageConfig = impressionsMetadataStorageConfig,
        modelLineDataSources =
          fulfillerParams.modelLineDataSourcesMap.mapValues { (_, source) ->
            ModelLineDataSource(
              blobUriPrefix = source.blobUriPrefix,
              validStartDate =
                source.validStartDate.takeIf { source.hasValidStartDate() }?.toLocalDate(),
              validEndDate = source.validEndDate.takeIf { source.hasValidEndDate() }?.toLocalDate(),
            )
          },
        modelLineStorageClientFactory = { uri ->
          modelLineStorageClientFactory(uri, impressionsMetadataStorageConfig)
        },
        metadataReadConcurrency = pipelineConfiguration.readConcurrency,
      )
    val noiseSelector =
      when (fulfillerParams.noiseParams.noiseType) {
        NoiseType.NONE -> NoNoiserSelector()
        NoiseType.CONTINUOUS_GAUSSIAN -> ContinuousGaussianNoiseSelector()
        NoiseType.DETERMINISTIC_TRUNCATED_LAPLACE -> DeterministicTruncatedLaplaceNoiseSelector()
        else -> throw Exception("Invalid noise type ${fulfillerParams.noiseParams.noiseType}")
      }

    val resultMinimumThresholds: ResultMinimumThresholds? =
      if (fulfillerParams.hasKAnonymityParams()) {
        ResultMinimumThresholds(
          minUsers = fulfillerParams.kAnonymityParams.minUsers,
          minImpressions = fulfillerParams.kAnonymityParams.minImpressions,
          reachMaxFrequencyPerUser = fulfillerParams.kAnonymityParams.reachMaxFrequencyPerUser,
        )
      } else {
        null
      }

    // Get TrusTeeConfig for this data provider if available
    val trusTeeConfig: TrusTeeConfig? = trusTeeConfigs[fulfillerParams.dataProvider]

    val supportedMultiPartyNoiseMechanisms: Set<ProtocolConfig.NoiseMechanism> =
      fulfillerParams.multiPartyConfig.supportedNoiseTypesList
        .map { noiseType ->
          when (noiseType) {
            NoiseType.NONE -> ProtocolConfig.NoiseMechanism.NONE
            NoiseType.CONTINUOUS_GAUSSIAN -> ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN
            NoiseType.DETERMINISTIC_TRUNCATED_LAPLACE ->
              ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
            NoiseType.UNSPECIFIED,
            NoiseType.UNRECOGNIZED ->
              throw IllegalArgumentException("Unsupported multi-party noise type: $noiseType")
          }
        }
        .toSet()

    val fulfillerSelector =
      DefaultFulfillerSelector(
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = requisitionsThrottler,
        kingdomThrottler = kingdomThrottler,
        requisitionFulfillmentStubMap = requisitionFulfillmentStubsMap,
        dataProviderCertificateKey = dataProviderCertificateKey,
        dataProviderSigningKeyHandle = dataProviderResultSigningKeyHandle,
        noiserSelector = noiseSelector,
        resultMinimumThresholds = resultMinimumThresholds,
        disableMultiPartyFrequencyVectorSuppression =
          fulfillerParams.kAnonymityParams.disableMultiPartyFrequencyVectorSuppression,
        // Read under UNSPECIFIED and CUSTOM_CAP. -1 means no cap, 0 or unset means the
        // MeasurementSpec's value. The explicit modes carry the choice themselves.
        overrideImpressionMaxFrequencyPerUser =
          if (fulfillerParams.impressionMaxFrequencyPerUser == -1) {
            -1
          } else {
            fulfillerParams.impressionMaxFrequencyPerUser.takeIf { it > 0 }
          },
        impressionCapMode = fulfillerParams.impressionCapMode,
        supportedMultiPartyNoiseMechanisms = supportedMultiPartyNoiseMechanisms,
        trusTeeConfig = trusTeeConfig,
        kekUriToKeyNameMap = fulfillerParams.trusteeParams.kekUriToKeyNameMap,
        trusTeeV2ImpressionCountMode = fulfillerParams.trusTeeV2Config.impressionCountMode,
        trusTeeV2MaxFrequencyPerUser = fulfillerParams.trusTeeV2Config.maxFrequencyPerUserOrNull,
        logMeasurementValues = logMeasurementValues,
        metrics = metrics,
        enableTrusTeeV2ClippingMetric =
          fulfillerParams.dataProvider in dataProvidersWithTrusTeeV2ClippingMetric,
      )
    val modelLineInfoMapWithAliases =
      if (fulfillerParams.modelLineMapMap.isEmpty()) {
        modelLineInfoMap
      } else {
        modelLineInfoMap.mapValues { (modelLine, modelLineInfo) ->
          val mappedValue = fulfillerParams.modelLineMapMap[modelLine]
          if (mappedValue == null || mappedValue == modelLineInfo.localAlias) {
            modelLineInfo
          } else {
            modelLineInfo.copy(localAlias = mappedValue)
          }
        }
      }
    val eventGroupReferenceIdEntityKeyMapping: EventGroupReferenceIdEntityKeyMapping? =
      if (fulfillerParams.hasEventGroupReferenceIdEntityKeyMapping()) {
        fulfillerParams.eventGroupReferenceIdEntityKeyMapping.let { params ->
          EventGroupReferenceIdEntityKeyMapping(
            entityType = params.entityType,
            eventGroupReferenceIdPrefix = params.eventGroupReferenceIdPrefix,
            entityIdPrefix = params.entityIdPrefix,
          )
        }
      } else {
        null
      }

    ResultsFulfiller(
        dataProvider = fulfillerParams.dataProvider,
        requisitionMetadataStub = requisitionMetadataStub,
        requisitionsStub = requisitionsStub,
        requisitionsThrottler = requisitionsThrottler,
        kingdomThrottler = kingdomThrottler,
        modelLinesStub = modelLinesStub,
        privateEncryptionKey = loadPrivateKey(encryptionPrivateKeyFile),
        groupedRequisitions = groupedRequisitions,
        modelLineInfoMap = modelLineInfoMapWithAliases,
        pipelineConfiguration = pipelineConfiguration,
        impressionDataSourceProvider = impressionsDataSourceProvider,
        impressionsStorageConfig = impressionsStorageConfig,
        kmsClient = kmsClient,
        fulfillerSelector = fulfillerSelector,
        wholeBlobEntityTypes = fulfillerParams.wholeBlobEntityTypesList.toSet(),
        eventGroupReferenceIdEntityKeyMapping = eventGroupReferenceIdEntityKeyMapping,
        metrics = metrics,
        impressionValidator = impressionValidatorFor(fulfillerParams),
        modelLineMap = fulfillerParams.modelLineMapMap,
      )
      .fulfillRequisitions()
  }

  private val impressionValidationClient: ValidationCloudFunctionClient by lazy {
    createImpressionValidationClient()
  }

  /**
   * Returns the impression validator for a WorkItem, or `null` if its [fulfillerParams] do not set
   * `impression_validation`.
   */
  private fun impressionValidatorFor(
    fulfillerParams: ResultsFulfillerParams
  ): RequisitionImpressionValidator? {
    val impressionValidation =
      ResultsFulfillerParamsValidator.impressionValidationWithDefaults(fulfillerParams)
        ?: return null
    return RequisitionImpressionValidator.fromParams(
      dataProvider = fulfillerParams.dataProvider,
      impressionValidation = impressionValidation,
      client = impressionValidationClient,
      metrics = impressionValidationMetrics,
      logMeasurementValues = logMeasurementValues,
    )
  }

  /**
   * Loads [GroupedRequisitions] from blob storage using the provided URI.
   *
   * Validates that the blob exists and is in the expected serialized `Any` format.
   *
   * @param requisitionsBlobUri The URI of the blob containing grouped requisitions.
   * @param requisitionsStorageConfig Storage configuration for reading grouped requisitions.
   * @return The parsed [GroupedRequisitions] payload.
   * @throws ImpressionReadException If the blob is missing or has an invalid format.
   */
  private suspend fun loadGroupedRequisitions(
    requisitionsBlobUri: String,
    requisitionsStorageConfig: StorageConfig,
  ): GroupedRequisitions {
    val storageClientUri = SelectedStorageClient.parseBlobUri(requisitionsBlobUri)
    val requisitionsStorageClient =
      SelectedStorageClient(
        storageClientUri,
        requisitionsStorageConfig.rootDirectory,
        requisitionsStorageConfig.projectId,
      )

    val requisitionBytes: ByteString =
      requisitionsStorageClient.getBlob(storageClientUri.key)?.read()?.flatten()
        ?: throw ImpressionReadException(
          storageClientUri.key,
          ImpressionReadException.Code.BLOB_NOT_FOUND,
        )

    return try {
      Any.parseFrom(requisitionBytes).unpack(GroupedRequisitions::class.java)
    } catch (e: Exception) {
      throw ImpressionReadException(
        storageClientUri.key,
        ImpressionReadException.Code.INVALID_FORMAT,
        cause = e,
      )
    }
  }

  companion object {
    private val cpuCount = Runtime.getRuntime().availableProcessors()
    private val DEFAULT_PIPELINE_CONFIGURATION =
      PipelineConfiguration(
        batchSize = 256,
        channelCapacity = 64,
        threadPoolSize = cpuCount,
        workers = cpuCount,
        readConcurrency = 16,
      )
  }
}
