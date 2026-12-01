// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.DescriptorProtos.FileDescriptorSet
import com.google.protobuf.TypeRegistry
import java.io.File
import java.util.Properties
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.common.ProtoReflection
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.edpaggregator.BaseTeeAppRunner
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.runBlockingWithTelemetry
import org.wfanet.measurement.gcloud.pubsub.DefaultGooglePubSubClient
import org.wfanet.measurement.internal.edpaggregator.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.storage.SelectedStorageClient
import picocli.CommandLine

@CommandLine.Command(name = "ImpressionScrub")
class ImpressionScrubAppRunner : BaseTeeAppRunner() {
  @CommandLine.Option(
    names = ["--scrub-storage-config"],
    description =
      ["Trusted per-provider impression and staging scopes, as a local path or gs:// URI."],
    required = true,
  )
  private lateinit var configuration: String

  @CommandLine.Option(
    names = ["--metadata-storage-internal-api-target"],
    description = ["Private Metadata Storage server with scrub publications enabled."],
    required = true,
  )
  private lateinit var internalApiTarget: String

  @CommandLine.Option(names = ["--metadata-storage-internal-api-cert-host"])
  private var internalApiCertHost: String? = null

  @CommandLine.Option(
    names = ["--scrub-metadata-client-cert-secret-id"],
    description = ["Separate TLS certificate for the scrub metadata connection."],
  )
  private var metadataClientCertSecretId: String? = null

  @CommandLine.Option(
    names = ["--scrub-metadata-client-key-secret-id"],
    description = ["Private key corresponding to the scrub metadata client certificate."],
  )
  private var metadataClientKeySecretId: String? = null

  override fun run() {
    AeadConfig.register()
    StreamingAeadConfig.register()
    val storage = StorageOptions.newBuilder().setProjectId(googleProjectId).build().service
    val properties = readConfiguration(storage)
    val providers = properties.tokens("providers")
    require(providers.isNotEmpty())
    val input = properties.prefix("input-prefix")
    val verifiedBuckets = properties.tokens("verified-no-soft-delete-buckets")
    saveCommonEdpaCerts()
    val metadataCertId = metadataClientCertSecretId
    val metadataKeyId = metadataClientKeySecretId
    require((metadataCertId == null) == (metadataKeyId == null)) {
      "Specify both scrub metadata TLS secrets together"
    }
    val metadataClientCert = File(edpaCertFilePath + ".scrub")
    val metadataClientKey = File(edpaPrivateKeyFilePath + ".scrub")
    if (metadataCertId != null && metadataKeyId != null) {
      saveSecretToFile(metadataCertId, metadataClientCert.path)
      saveSecretToFile(metadataKeyId, metadataClientKey.path)
    }
    val internalApi =
      buildMutualTlsChannel(
        internalApiTarget,
        SigningCerts.fromPemFiles(
          if (metadataCertId == null) File(edpaCertFilePath) else metadataClientCert,
          if (metadataKeyId == null) File(edpaPrivateKeyFilePath) else metadataClientKey,
          File(metadataStorageCertCollectionFilePath),
        ),
        internalApiCertHost,
      )
    val uploads = RawImpressionUploadServiceCoroutineStub(internalApi)
    val files = RawImpressionUploadFileServiceCoroutineStub(internalApi)
    val metadata = ImpressionMetadataServiceCoroutineStub(internalApi)

    fun inventory(
      scope: ImpressionScrubScope,
      source: ObjectPrefix,
      staging: ObjectPrefix,
      columns: Set<String>,
    ) =
      GcsImpressionScrubInventory(
        scope,
        source,
        staging,
        storage,
        uploads,
        files,
        metadata,
        columns,
        verifiedBuckets,
      )

    val rawInventory = mutableMapOf<String, GcsImpressionScrubInventory>()
    val vidInventory = mutableMapOf<Pair<String, String>, GcsImpressionScrubInventory>()
    val namespaces = mutableListOf(input)
    val syntheticKek = properties.getProperty("synthetic-fixture-kms-key")
    if (syntheticKek != null) {
      require(googleProjectId == "halo-cmm-dev" && providers == setOf("edpa-scrub-cloud-fixture"))
      require(
        syntheticKek ==
          "gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-scrub-fixture/cryptoKeys/impressions"
      )
    }
    val byProvider =
      providers.associate { providerId ->
        val name = "dataProviders/" + providerId
        val (kms, kekUri) =
          if (syntheticKek == null) {
            val edp = edpsConfig.eventDataProviderConfigList.single { it.dataProvider == name }
            buildKmsClient(edp) to edp.kmsConfig.kekUri
          } else {
            // The dev fixture VM service account can use only the synthetic key.
            GcpKmsClient().withDefaultCredentials() to syntheticKek
          }
        require(kekUri.startsWith("gcp-kms://") && kms.doesSupport(kekUri)) {
          "Scrub storage requires an EDP Cloud KMS key"
        }
        val staging = properties.prefix("$providerId.private-stage")
        namespaces += staging
        val raw =
          properties.getProperty("$providerId.raw-prefix")?.let {
            val source = properties.prefix("$providerId.raw-prefix")
            namespaces += source
            val columns = properties.tokens("$providerId.event-id-columns")
            require(columns.isNotEmpty()) { "Raw storage must specify protected event ID columns" }
            rawInventory[name] =
              inventory(ImpressionScrubScope.ReferenceBuckets(name, ""), source, staging, columns)
            GcsImpressionScrubFiles.RawStorage(source, googleProjectId, kms, kekUri)
          }
        val labeled =
          properties.tokens("$providerId.model-lines").associateWith { modelLine ->
            val key = requireNotNull(ModelLineKey.fromName(modelLine))
            val root = properties.prefix("$providerId.labeled-prefix")
            val source = ObjectPrefix(root.bucket, root.key + "/model-line/" + key.modelLineId)
            namespaces += source
            val inventory =
              inventory(ImpressionScrubScope.Vids(name, modelLine), source, staging, emptySet())
            vidInventory[name to modelLine] = inventory
            val configKey = "$providerId.$modelLine"
            val populationSpec = properties.required("$configKey.population-spec")
            val eventDescriptors = properties.getProperty("$configKey.event-descriptors")
            GcsImpressionScrubFiles.LabeledStorage(
              source,
              kms,
              loadPopulation = { loadPopulation(storage, populationSpec, eventDescriptors) },
              readDek = inventory::getDek,
            )
          }
        require(raw != null || labeled.isNotEmpty())
        name to
          GcsImpressionScrubFiles.ProviderStorage(
            StagedImpressionScrubIdFile(storage, input.bucket, input.key, kms, kekUri),
            staging,
            raw,
            labeled,
          )
      }
    for ((index, first) in namespaces.withIndex()) {
      require(
        namespaces.drop(index + 1).none { second ->
          first.bucket == second.bucket &&
            (first.key == second.key ||
              first.key.startsWith(second.key + "/") ||
              second.key.startsWith(first.key + "/"))
        }
      ) {
        "Scrub storage namespaces must be disjoint"
      }
    }

    val store =
      GrpcImpressionScrubPublicationStore(
        ImpressionScrubPublicationServiceCoroutineStub(internalApi),
        uploads,
      ) { scope ->
        checkNotNull(
          when (scope) {
            is ImpressionScrubScope.ReferenceBuckets -> rawInventory[scope.dataProvider]
            is ImpressionScrubScope.Vids -> vidInventory[scope.dataProvider to scope.modelLine]
          }
        ) {
          "The requested storage scope is not configured for scrub"
        }
      }

    val workApi = buildSecureComputationPublicChannel()
    val app =
      ImpressionScrubApp(
        subscriptionId,
        createQueueSubscriber(DefaultGooglePubSubClient()),
        WorkItemsCoroutineStub(workApi),
        WorkItemAttemptsCoroutineStub(workApi),
        GcsImpressionScrubCatalog(
          store,
          GcsImpressionScrubVersions(storage, verifiedNoSoftDeletedCopies = verifiedBuckets),
        ),
        GcsImpressionScrubFiles(storage, byProvider),
      )
    try {
      runBlockingWithTelemetry { app.run() }
    } finally {
      internalApi.shutdownNow()
    }
  }

  private fun readConfiguration(storage: Storage): Properties =
    Properties().apply {
      if (configuration.startsWith("gs://")) {
        readTrustedObject(storage, configuration, 64L * 1024L).inputStream().use { load(it) }
      } else {
        File(configuration).inputStream().use { load(it) }
      }
    }

  private fun loadPopulation(
    storage: Storage,
    populationSpecUri: String,
    eventDescriptorsUri: String?,
  ): VidReplacementPopulation {
    val typeRegistry = TypeRegistry.newBuilder()
    if (eventDescriptorsUri != null) {
      val fileDescriptorSet =
        FileDescriptorSet.parseFrom(
          readTrustedObject(storage, eventDescriptorsUri, MAX_MODEL_CONFIG_BYTES)
        )
      typeRegistry.add(
        ProtoReflection.buildDescriptors(
          listOf(fileDescriptorSet),
          ProtoReflection.WELL_KNOWN_TYPES.asSequence().asIterable(),
        )
      )
    }
    val populationSpec =
      readTrustedObject(storage, populationSpecUri, MAX_MODEL_CONFIG_BYTES)
        .inputStream()
        .reader(Charsets.UTF_8)
        .use { reader ->
          parseTextProto(reader, PopulationSpec.getDefaultInstance(), typeRegistry.build())
        }
    return VidReplacementPopulation(populationSpec)
  }

  private fun readTrustedObject(storage: Storage, uri: String, maximumBytes: Long): ByteArray {
    val location = SelectedStorageClient.parseBlobUri(uri)
    require(location.scheme == "gs" && location.key.isNotEmpty()) {
      "Scrub configuration must name one Cloud Storage object"
    }
    val blob =
      requireNotNull(storage.get(BlobId.of(location.bucket, location.key))) {
        "Scrub configuration could not be read"
      }
    require(blob.size <= maximumBytes) { "Scrub configuration object is too large" }
    return storage.readAllBytes(blob.blobId, Storage.BlobSourceOption.generationMatch())
  }

  private fun Properties.required(key: String): String =
    requireNotNull(getProperty(key)?.takeIf { it.isNotBlank() }) {
      "Required scrub storage setting is missing: $key"
    }

  private fun Properties.tokens(key: String): Set<String> =
    getProperty(key, "").split(Regex("[,\\s]+")).filter { it.isNotBlank() }.toSet()

  private fun Properties.prefix(key: String): ObjectPrefix {
    val uri = SelectedStorageClient.parseBlobUri(required(key))
    require(uri.scheme == "gs")
    return ObjectPrefix(uri.bucket, uri.key.trimEnd('/'))
  }

  companion object {
    private const val MAX_MODEL_CONFIG_BYTES = 32L * 1024 * 1024

    @JvmStatic fun main(args: Array<String>) = commandLineMain(ImpressionScrubAppRunner(), args)
  }
}
