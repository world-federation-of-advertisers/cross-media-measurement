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
import java.util.Properties
import kotlinx.coroutines.Dispatchers
import org.wfanet.measurement.common.commandLineMain
import org.wfanet.measurement.common.throttler.MaximumRateThrottler
import org.wfanet.measurement.edpaggregator.BaseTeeAppRunner
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.runBlockingWithTelemetry
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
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

  override fun run() {
    AeadConfig.register()
    StreamingAeadConfig.register()
    val storage = StorageOptions.newBuilder().setProjectId(googleProjectId).build().service
    val config = ImpressionScrubConfiguration.load(storage, configuration)
    // Share one bounded dispatcher across providers for blocking Parquet staging.
    val parquetStagingDispatcher = Dispatchers.IO.limitedParallelism(config.maxFilesInParallel)
    val properties = config.properties
    val providers = config.eventIdColumnsByProvider.keys.map { it.substringAfterLast('/') }.toSet()
    val input = config.inputPrefix.let { ObjectPrefix(it.bucket, it.key) }
    val verifiedBuckets = properties.tokens("verified-no-soft-delete-buckets")
    saveCommonEdpaCerts()
    val metadataApi = buildMetadataStoragePublicChannel()
    val uploads = RawImpressionUploadServiceCoroutineStub(metadataApi)
    val files = RawImpressionUploadFileServiceCoroutineStub(metadataApi)
    val ranks = RankIndexBlobServiceCoroutineStub(metadataApi)
    val metadataReadThrottler =
      MaximumRateThrottler(config.metadataInventoryRequestsPerSecond.toDouble())

    val inventoryFor =
      mutableMapOf<String, (ImpressionScrubScope.ReferenceBuckets) -> GcsImpressionScrubInventory>()
    val namespaces = mutableListOf(input)
    val syntheticKek = properties.getProperty("synthetic-fixture-kms-key")
    if (syntheticKek != null) {
      require(googleProjectId == "halo-cmm-dev" && providers == setOf("edpa-scrub-cloud-fixture"))
      require(
        syntheticKek ==
          "gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-impression-deletion-fixture/cryptoKeys/impressions"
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
            properties.prefix("$providerId.rank-prefix").also { namespaces += it }
          }
        val archives =
          properties.getProperty("$providerId.archive-prefix")?.let {
            properties.prefix("$providerId.archive-prefix").also { namespaces += it }
          }
        val managedRaw =
          properties.getProperty("$providerId.managed-raw-prefix")?.let {
            properties.prefix("$providerId.managed-raw-prefix").also { namespaces += it }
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
            metadataReadThrottler = metadataReadThrottler,
            managedRaw = managedRaw,
          )
        }
        val raw =
          GcsImpressionScrubFiles.RawStorage(
            rawSource,
            googleProjectId,
            kms,
            kekUri,
            parquetStagingDispatcher,
          )
        val rankStorage = rankSource?.let { GcsImpressionScrubFiles.RankStorage(it, kms, kekUri) }
        name to
          GcsImpressionScrubFiles.ProviderStorage(
            StagedImpressionScrubIdFile(storage, input.bucket, input.key, kms, kekUri),
            staging,
            raw,
            rankStorage,
            archives,
            managedRaw,
            config.referenceBucketColumns.getValue(name),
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
    val workItems = WorkItemsCoroutineStub(workApi)
    val workItemAttempts = WorkItemAttemptsCoroutineStub(workApi)
    val subscriber = createQueueSubscriber(DefaultGooglePubSubClient())
    val versions =
      GcsImpressionScrubVersions(storage, verifiedNoSoftDeletedCopies = verifiedBuckets)
    val catalog =
      GcsImpressionScrubCatalog(
        store,
        versions,
        stagingPrefixFor = { name -> byProvider.getValue(name).privateStagingPrefix.toUri() },
        archivePrefixFor = { name -> byProvider[name]?.archives?.toUri() },
        managedRawPrefixFor = { name -> byProvider[name]?.managedRaw?.toUri() },
        maxFilesInParallel = config.maxFilesInParallel,
      )
    val stagingUploads = GcsStagingUploads(storage)
    val impressionFiles = GcsImpressionScrubFiles(storage, byProvider, stagingUploads)
    val batchConfig = ImpressionDeletionBatchConfiguration.fromProperties(properties)
    val publisher =
      ImpressionDeletionFinalizer(
        catalog,
        impressionFiles,
        ImpressionDeletionLivePublisher(impressionFiles, config.maxFilesInParallel),
        config.rankUserIdColumns,
        config.maxFilesInParallel,
      )
    val stager =
      ImpressionDeletionBatchStager(
        impressionFiles,
        batchConfig,
        config.maxFilesInParallel,
        contextFor = { deletion, request ->
          val provider = request.scope.dataProvider
          val providerStorage = byProvider.getValue(provider)
          val staging = providerStorage.privateStagingPrefix
          val planId = ImpressionDeletionTasks.id(ImpressionDeletionTasks.plan(deletion.name))
          val manifestPrefix = staging.child("deletion-manifests").child(planId)
          val inventory = inventoryFor.getValue(provider)(request.scope)
          ImpressionDeletionBatchStager.Context(
            manifests =
              ImpressionDeletionManifests(
                GcsImpressionDeletionManifestObjects(storage, manifestPrefix)
              ) { session ->
                stagingUploads.settle(session, staging)
              },
            inventory = inventory.streamRawFileFamilies(request.rawVersionCutoff),
            eligibleColumns = config.referenceBucketColumns.getValue(provider),
            protectedIdentityColumns = config.protectedIdentityColumns.getValue(provider),
            protectedEventIdColumns = config.eventIdColumnsByProvider.getValue(provider),
            canPreserveArchives = providerStorage.archives != null,
            canPurgeRankMaps = providerStorage.ranks != null,
            cleanupStaging = {
              versions.purgeBatchedStaging(staging.child("batched").child(planId).toUri())
            },
            firstUnmappedRankModelLine = {
              inventory.firstUnmappedRankModelLine(
                config.rankUserIdColumns[provider].orEmpty().keys,
                versions,
              )
            },
            savedRawFingerprintSources = inventory.streamSavedRawFingerprintSources(),
            archiveInventory = { alreadyMatched ->
              inventory.streamRawFileFamilies(request.rawVersionCutoff, alreadyMatched)
            },
          )
        },
        publisher = publisher,
      )
    val coordinator =
      ImpressionDeletionCoordinator(
        GrpcImpressionDeletionRequests(ImpressionDeletionServiceCoroutineStub(metadataApi)),
        GrpcImpressionDeletionTaskQueue(workItems),
        stager,
      )
    val app =
      ImpressionDeletionBatchApp(
        subscriptionId,
        subscriber,
        workItems,
        workItemAttempts,
        coordinator,
      )
    runBlockingWithTelemetry { app.run() }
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
