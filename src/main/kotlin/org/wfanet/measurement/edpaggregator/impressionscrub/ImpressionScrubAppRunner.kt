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

import com.google.cloud.storage.StorageOptions
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import java.io.File
import java.util.Properties
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.BaseTeeAppRunner
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.runBlockingWithTelemetry
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.gcloud.pubsub.DefaultGooglePubSubClient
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
    val config = ImpressionScrubConfiguration.load(storage, configuration)
    val properties = config.properties
    val providers = config.eventIdColumnsByProvider.keys.map { it.substringAfterLast('/') }.toSet()
    val input = properties.prefix("input-prefix")
    val submissionGate = GcsImpressionScrubSubmissionGate(storage, input.bucket, input.key)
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
    val metadataApi =
      buildMutualTlsChannel(
        metadataStoragePublicApiTarget,
        SigningCerts.fromPemFiles(
          if (metadataCertId == null) File(edpaCertFilePath) else metadataClientCert,
          if (metadataKeyId == null) File(edpaPrivateKeyFilePath) else metadataClientKey,
          File(metadataStorageCertCollectionFilePath),
        ),
        metadataStoragePublicApiCertHost,
      )
    val uploads = RawImpressionUploadServiceCoroutineStub(metadataApi)
    val files = RawImpressionUploadFileServiceCoroutineStub(metadataApi)
    val ranks = RankIndexBlobServiceCoroutineStub(metadataApi)

    val inventoryFor =
      mutableMapOf<String, (ImpressionScrubScope.ReferenceBuckets) -> GcsImpressionScrubInventory>()
    val namespaces = mutableListOf(input, ObjectPrefix(input.bucket, submissionGate.controlPrefix))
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
        val rawSource = properties.prefix("$providerId.raw-prefix")
        namespaces += rawSource
        val columns = config.eventIdColumnsByProvider.getValue(name)
        val rankSource =
          properties.getProperty("$providerId.rank-prefix")?.let {
            // This worker still reads event IDs. Only the isolated fixture uses that key.
            require(syntheticKek != null) {
              "Production rank deletion requires the account-key rollout (#5089)"
            }
            properties.prefix("$providerId.rank-prefix").also { namespaces += it }
          }
        val archives =
          properties.getProperty("$providerId.archive-prefix")?.let {
            properties.prefix("$providerId.archive-prefix").also { namespaces += it }
          }
        inventoryFor[name] = { scope ->
          GcsImpressionScrubInventory(
            scope,
            rawSource,
            staging,
            storage,
            uploads,
            files,
            ranks,
            rankSource,
            columns,
            verifiedBuckets,
            archives,
          )
        }
        val raw = GcsImpressionScrubFiles.RawStorage(rawSource, googleProjectId, kms, kekUri)
        val rankStorage = rankSource?.let { GcsImpressionScrubFiles.RankStorage(it, kms, kekUri) }
        name to
          GcsImpressionScrubFiles.ProviderStorage(
            StagedImpressionScrubIdFile(storage, input.bucket, input.key, kms, kekUri),
            staging,
            raw,
            rankStorage,
            archives,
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
        ImpressionScrubPublicationServiceCoroutineStub(metadataApi),
        uploads,
      ) { scope ->
        val inventory =
          checkNotNull(inventoryFor[scope.dataProvider]) {
            "No storage scope is configured for the DataProvider"
          }
        inventory(scope)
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
          stagingPrefixFor = { name -> byProvider.getValue(name).privateStagingPrefix.toUri() },
          archivePrefixFor = { name -> byProvider[name]?.archives?.toUri() },
        ),
        GcsImpressionScrubFiles(storage, byProvider),
        referenceBucketColumnsByProvider = config.referenceBucketColumns,
        rankEventIdColumnsByProvider = config.rankEventIdColumns,
        checkSubmission = submissionGate::checkActive,
      )
    try {
      runBlockingWithTelemetry { app.run() }
    } finally {
      metadataApi.shutdownNow()
    }
  }

  private fun Properties.tokens(key: String): Set<String> =
    getProperty(key, "").split(Regex("[,\\s]+")).filter { it.isNotBlank() }.toSet()

  private fun Properties.setting(key: String): String =
    requireNotNull(getProperty(key)?.takeIf { it.isNotBlank() }) {
      "Required scrub storage setting is missing: $key"
    }

  private fun Properties.prefix(key: String): ObjectPrefix {
    val uri = SelectedStorageClient.parseBlobUri(setting(key))
    require(uri.scheme == "gs")
    return ObjectPrefix(uri.bucket, uri.key.trimEnd('/'))
  }

  companion object {
    @JvmStatic fun main(args: Array<String>) = commandLineMain(ImpressionScrubAppRunner(), args)
  }
}
