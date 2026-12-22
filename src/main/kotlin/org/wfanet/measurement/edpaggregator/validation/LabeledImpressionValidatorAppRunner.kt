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

import com.google.cloud.storage.StorageException
import com.google.cloud.storage.StorageOptions
import com.google.protobuf.Any
import com.google.protobuf.DescriptorProtos
import com.google.protobuf.ExtensionRegistry
import com.google.protobuf.Struct
import com.google.protobuf.TypeRegistry
import com.google.protobuf.util.JsonFormat
import java.io.File
import java.io.IOException
import java.util.logging.Logger
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.ModelLineEventTemplateVersions
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.ProtoReflection
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.edpaggregator.EdpAggregatorConfig.getConfigAsProtoMessage
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.common.telemetry.W3CTraceContext
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfigs
import org.wfanet.measurement.edpaggregator.BaseTeeAppRunner
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalLabeledUploadValidation
import org.wfanet.measurement.edpaggregator.runBlockingWithTelemetry
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.gcloud.pubsub.DefaultGooglePubSubClient
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.securecomputation.teesdk.BaseTeeApplication
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import picocli.CommandLine

/** Entry point for the attested direct upload validation worker. */
@CommandLine.Command(name = "LabeledImpressionValidator", mixinStandardHelpOptions = true)
class LabeledImpressionValidatorAppRunner : BaseTeeAppRunner() {
  @CommandLine.Option(names = ["--availability-config-key"], required = true)
  private lateinit var configKey: String

  @CommandLine.Option(names = ["--kingdom-public-api-target"], required = true)
  private lateinit var kingdomTarget: String

  @CommandLine.Option(names = ["--kingdom-public-api-cert-host"])
  private var kingdomCertHost: String? = null

  @CommandLine.Option(names = ["--kingdom-cert-collection-secret-id"], required = true)
  private lateinit var kingdomCertCollectionSecret: String

  @CommandLine.Option(names = ["--quality-baseline-uri"])
  private var qualityBaselineUri: String? = null

  private val gcs by lazy {
    StorageOptions.newBuilder().setProjectId(googleProjectId).build().service
  }

  override fun run() = runBlockingWithTelemetry {
    saveCommonEdpaCerts()
    val kingdomTrust = kotlin.io.path.createTempFile().toFile().apply { deleteOnExit() }
    saveSecretToFile(kingdomCertCollectionSecret, kingdomTrust.path)
    val configs =
      getConfigAsProtoMessage(configKey, DataAvailabilitySyncConfigs.getDefaultInstance())
    val baselines = qualityBaselineUri?.let { loadBaselines(it) }
    val controlPlane = buildSecureComputationPublicChannel()
    val items = WorkItemsCoroutineStub(controlPlane)
    val attempts = WorkItemAttemptsCoroutineStub(controlPlane)
    val edpConfigs = edpsConfig.eventDataProviderConfigList.associateBy { it.dataProvider }
    val providers =
      configs.configsList
        .filter { it.hasExternalLabeledValidation() }
        .associate { config ->
          val provider = config.dataProvider
          val edp = edpConfigs.getValue(provider)
          for ((secret, file) in
            listOf(
              edp.tlsConfig.tlsPemSecretId to edp.tlsConfig.tlsPemLocalPath,
              edp.tlsConfig.tlsKeySecretId to edp.tlsConfig.tlsKeyLocalPath,
            )) {
            saveSecretToFile(secret, file)
          }
          val kingdom =
            buildMutualTlsChannel(
              kingdomTarget,
              SigningCerts.fromPemFiles(
                File(edp.tlsConfig.tlsPemLocalPath),
                File(edp.tlsConfig.tlsKeyLocalPath),
                kingdomTrust,
              ),
              kingdomCertHost,
            )
          val models = ModelLinesCoroutineStub(kingdom)
          val bucket = config.dataAvailabilityStorage.gcs.bucketName
          require(bucket.isNotBlank())
          val root = config.externalImpressionPath.ifEmpty { config.edpImpressionPath }
          require(root.isNotBlank())
          provider to
            LabeledImpressionValidatorApp.Provider(
              bucket,
              root,
              GcsStorageClient(gcs, bucket),
              checkNotNull(
                ExternalLabeledUploadValidation.fromConfig(config, { GcsStorageClient(gcs, it) }) {
                  modelLine ->
                  ModelLineEventTemplateVersions.resolve(
                    models.getModelLine(getModelLineRequest { name = modelLine })
                  )
                }
              ),
              buildKmsClient(edp),
              modelLineSources =
                config.modelLineDataSourcesMap.mapValues { (modelLine, source) ->
                  if (
                    ExternalLabeledUploadValidation.isManagedModelLineDataSource(config, modelLine)
                  ) {
                    null
                  } else {
                    require(source.storage.hasGcs() && source.storage.gcs.bucketName.isNotBlank())
                    val storage =
                      source.storage.gcs.projectId.takeIf(String::isNotEmpty)?.let { project ->
                        StorageOptions.newBuilder().setProjectId(project).build().service
                      } ?: gcs
                    LabeledImpressionValidatorApp.ModelLineSource(
                      source.storage.gcs.bucketName,
                      source.edpImpressionPath,
                      GcsStorageClient(storage, source.storage.gcs.bucketName),
                    )
                  }
                },
            ) { modelLine, binding ->
              baseline(baselines, provider, modelLine, binding)
            }
        }
    val validator =
      LabeledImpressionValidatorApp(
        providers = providers,
        loadModel = ::loadModel,
        ensureSync = { request ->
          LabeledImpressionValidatorApp.ensureWorkItem(
            request,
            { items.createWorkItem(it) },
            { itemName -> items.getWorkItem(getWorkItemRequest { name = itemName }) },
          )
        },
        meter = Instrumentation.openTelemetry.getMeter("edpa.labeled_upload.validation"),
      )
    val tee =
      object :
        BaseTeeApplication(
          subscriptionId,
          createQueueSubscriber(DefaultGooglePubSubClient()),
          WorkItem.parser(),
          items,
          attempts,
        ) {
        override suspend fun runWork(message: Any) {
          validator.process(
            message.unpack(WorkItem.WorkItemParams::class.java),
            W3CTraceContext.inject(),
          )
        }
      }
    tee.use { it.run() }
  }

  private suspend fun getObject(uri: String): ConditionalOperationStorageClient.Blob? {
    val parsed = SelectedStorageClient.parseBlobUri(uri)
    require(parsed.scheme == "gs")
    return GcsStorageClient(gcs, parsed.bucket).getBlob(parsed.key)
      as? ConditionalOperationStorageClient.Blob
  }

  private suspend fun loadBaselines(uri: String): Struct? {
    try {
      val blob = requireNotNull(getObject(uri))
      require(blob.size in 1..1024L * 1024)
      return Struct.newBuilder()
        .also { JsonFormat.parser().merge(blob.read().flatten().toStringUtf8(), it) }
        .build()
    } catch (_: IllegalArgumentException) {
      logger.warning("Ignoring invalid labeled-upload quality baseline")
    } catch (_: StorageException) {
      logger.warning("Ignoring unavailable labeled-upload quality baseline")
    } catch (_: IOException) {
      logger.warning("Ignoring unreadable labeled-upload quality baseline")
    }
    return null
  }

  private suspend fun loadModel(binding: ModelBinding): LabeledImpressionFileValidator.Model {
    suspend fun readPinned(uri: String, generation: Long): ByteArray {
      val blob = requireNotNull(getObject(uri))
      check(blob.freshnessToken == generation.toString()) {
        "Model artifact changed before validation"
      }
      return blob.read().flatten().toByteArray()
    }
    val registry =
      ExtensionRegistry.newInstance().also { EventAnnotationsProto.registerAllExtensions(it) }
    val descriptors =
      ProtoReflection.buildDescriptors(
        listOf(
          DescriptorProtos.FileDescriptorSet.parseFrom(
            readPinned(binding.eventDescriptorUri, binding.eventDescriptorGeneration),
            registry,
          )
        ),
        ProtoReflection.WELL_KNOWN_TYPES,
      )
    val eventType = descriptors.single { it.fullName == binding.eventType }
    val typeRegistry = TypeRegistry.newBuilder().add(descriptors).build()
    val population =
      readPinned(binding.populationSpecUri, binding.populationSpecGeneration)
        .inputStream()
        .reader(Charsets.UTF_8)
        .use { parseTextProto(it, PopulationSpec.getDefaultInstance(), typeRegistry) }
    return LabeledImpressionFileValidator.Model(eventType, population, binding.eventTemplateVersion)
  }

  private fun baseline(
    baselines: Struct?,
    provider: String,
    modelLine: String,
    binding: ModelBinding,
  ): LabeledImpressionQuality.Baseline? {
    val key =
      "$provider/$modelLine/${binding.eventTemplateVersion}/" +
        "${binding.populationSpecGeneration}/${binding.eventDescriptorGeneration}"
    val entry = baselines?.fieldsMap?.get(key)?.structValue ?: return null
    val fields = entry.fieldsMap
    return try {
      LabeledImpressionQuality.Baseline(
        fields.getValue("minVid").stringValue.toLong(),
        fields.getValue("maxVid").stringValue.toLong(),
        fields.getValue("impressions").stringValue.toLong(),
        fields.getValue("maxHashBucketShare").numberValue,
        fields.getValue("rangeShares").listValue.valuesList.map { it.numberValue },
      )
    } catch (_: IllegalArgumentException) {
      logger.warning("Ignoring invalid labeled-upload quality baseline entry")
      null
    } catch (_: NoSuchElementException) {
      logger.warning("Ignoring incomplete labeled-upload quality baseline entry")
      null
    }
  }

  companion object {
    private val logger = Logger.getLogger(LabeledImpressionValidatorAppRunner::class.java.name)

    @JvmStatic
    fun main(args: Array<String>) = commandLineMain(LabeledImpressionValidatorAppRunner(), args)
  }
}
