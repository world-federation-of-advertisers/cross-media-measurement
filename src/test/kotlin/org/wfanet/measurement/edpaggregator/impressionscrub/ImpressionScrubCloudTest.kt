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

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageOptions
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import java.io.File
import java.time.Duration
import java.util.Properties
import java.util.UUID
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.crypto.ParquetCryptoRuntimeException
import org.apache.parquet.example.data.Group
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.junit.Assert.assertThrows
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.tools.ImpressionScrubCommand
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadFileRequest
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemRequest
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient
import org.wfanet.measurement.storage.SelectedStorageClient
import picocli.CommandLine

/**
 * Tests the deployed scrub worker against a dedicated, preseeded synthetic DataProvider.
 *
 * The fixture must have one raw object and one labeled object across two dates each, archived
 * generations, an untouched model line and rank artifact, and no retention or soft-delete holds.
 */
class ImpressionScrubCloudTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `real TEE scrubs synthetic data and purges archived generations`() =
    runBlocking<Unit> {
      val fixtureFile =
        checkNotNull(System.getenv("IMPRESSION_SCRUB_CLOUD_FIXTURE")) {
          "Set IMPRESSION_SCRUB_CLOUD_FIXTURE to a dedicated synthetic fixture properties file"
        }
      val fixture = Properties().apply { File(fixtureFile).inputStream().use { load(it) } }
      fun setting(key: String): String =
        checkNotNull(fixture.getProperty(key)) {
          "Missing impression scrub fixture setting: " + key
        }
      // Only the dev deployment provisioned by the next PR is disposable.
      val fixtureBucket = "halo-cmm-dev-edpa-scrub-fixture"
      val target = mapOf(
        "data-provider" to "dataProviders/edpa-scrub-cloud-fixture",
        "secure-computation-target" to "v1alpha.secure-computation.dev.halo-cmm.org:8443",
        "metadata-target" to "system.edp-aggregator.dev.halo-cmm.org:8443",
        "staging-prefix" to "gs://$fixtureBucket/requests",
        "input-kms-key" to
          "gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-scrub-fixture/cryptoKeys/impressions",
      )
      for ((property, expected) in target) {
        require(setting(property) == expected) { "Cloud test fixture has an unexpected $property" }
      }
      require(!fixture.containsKey("cert-host") && !fixture.containsKey("metadata-cert-host")) {
        "Cloud test fixture cannot override server names"
      }
      val storage = StorageOptions.getDefaultInstance().service
      val stagingPrefix = setting("staging-prefix")
      val rawObjects =
        listOf("raw-impressions-first", "raw-impressions-second").map { blobId(setting(it)) }
      require(rawObjects.all { it.bucket == fixtureBucket && it.name.startsWith("raw/") }) {
        "Synthetic raw files must be under the dedicated dev raw prefix"
      }
      val sidecars =
        listOf("labeled-sidecar-first", "labeled-sidecar-second").map { blobId(setting(it)) }
      val untouchedObjects =
        listOf("other-model-impressions", "vid-rank-object").map { blobId(setting(it)) }
      fun requireFixtureBucket(bucket: String) {
        check(bucket == fixtureBucket) { "Cloud test is limited to the dedicated dev bucket" }
        check(storage.get(bucket)?.labels?.get("edpa-scrub-fixture") == "true") {
          "Cloud scrub test may only run against buckets labeled edpa-scrub-fixture=true"
        }
      }
      for (bucket in
        (rawObjects + untouchedObjects + sidecars + blobId(stagingPrefix))
          .map { it.bucket }
          .toSet()) {
        requireFixtureBucket(bucket)
      }
      val modelLine = setting("model-line")
      val dataProvider = setting("data-provider")
      val registrations = listOf("raw-registration-first", "raw-registration-second").map(::setting)
      val metadata =
        listOf("impression-metadata-first", "impression-metadata-second").map(::setting)
      require(registrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
      require(metadata.all { it.startsWith(dataProvider + "/impressionMetadata/") })
      val labeled =
        sidecars.map { sidecar ->
          val details = BlobDetails.parseFrom(storage.readAllBytes(sidecar))
          require(
            sidecar.name.substringAfterLast('/').matches(Regex("[0-9a-f]{64}\\.metadata\\.binpb"))
          ) {
            "Use standard VID Labeler file names for cloud fixture sidecars"
          }
          require(details.modelLine == modelLine)
          val payload = blobId(details.blobUri)
          requireFixtureBucket(payload.bucket)
          payload to details
        }
      val dataObjects = rawObjects + labeled.map { it.first }
      require(dataObjects.toSet().size == 4 && untouchedObjects.toSet().size == 2)
      require(untouchedObjects.none { it in dataObjects || it in sidecars })

      dataObjects.map { it.bucket }.toSet().forEach { checkNoSoftDeletePolicy(storage, it) }
      val allObjects = dataObjects + untouchedObjects + sidecars
      val generations = allObjects.associateWith { live(storage, it).generation }
      for (id in dataObjects) {
        assertThat(versions(storage, id, Storage.BlobListOption.versions(true)).size)
          .isGreaterThan(1)
      }
      val originalSidecars = sidecars.associateWith { storage.readAllBytes(it) }
      val preservedVersions =
        (untouchedObjects + labeled.map { it.first }).associateWith {
          versions(storage, it, Storage.BlobListOption.versions(true))
        }

      AeadConfig.register()
      val kms = GcpKmsClient().withDefaultCredentials()
      val rawConfig =
        Configuration().apply {
          ParquetKmsClient.register(this, ParquetEncryptionConfig(kmsProvider = { kms }))
        }
      val column = setting("reference-bucket-column")
      val selectedBucket = setting("reference-bucket")
      val encryptedBucket = setting("encrypted-reference-bucket")
      require(
        encryptedBucket != selectedBucket && '\r' !in encryptedBucket && '\n' !in encryptedBucket
      )
      require('\r' !in selectedBucket && '\n' !in selectedBucket)
      val eventIdColumn = setting("event-id-column")
      val priorRaw =
        rawObjects.associateWith { id -> rawRows(storage, id, rawConfig, column, eventIdColumn) }
      check(priorRaw.values.all { rows -> rows.any { it.second == selectedBucket } }) {
        "Both synthetic Parquet inputs must contain a matching row"
      }
      check(priorRaw.values.all { rows -> rows.any { it.second == encryptedBucket } }) {
        "Both synthetic Parquet inputs must contain a separate match for the encrypted request"
      }
      val priorLabeled =
        labeled.associate { (id, details) -> id to labeledRecords(storage, kms, id, details) }

      val apiTarget = setting("secure-computation-target")
      val cert = File(setting("cert-file"))
      val key = File(setting("key-file"))
      val roots = File(setting("cert-collection-file"))
      val host = fixture.getProperty("cert-host")
      val channel =
        buildMutualTlsChannel(apiTarget, SigningCerts.fromPemFiles(cert, key, roots), host)
      val catalogChannel =
        buildMutualTlsChannel(
          setting("metadata-target"),
          SigningCerts.fromPemFiles(cert, key, roots),
          fixture.getProperty("metadata-cert-host"),
        )
      val workItems = WorkItemsCoroutineStub(channel)
      val rawCatalog = RawImpressionUploadFileServiceCoroutineStub(catalogChannel)
      val labeledCatalog = ImpressionMetadataServiceCoroutineStub(catalogChannel)

      suspend fun checkRawCatalog() {
        for ((name, id) in registrations.zip(rawObjects)) {
          val registered =
            rawCatalog.getRawImpressionUploadFile(
              getRawImpressionUploadFileRequest { this.name = name }
            )
          val current = live(storage, id)
          assertThat(blobId(registered.blobUri)).isEqualTo(id)
          assertThat(registered.blobGeneration).isEqualTo(current.generation)
          assertThat(registered.sizeBytes).isEqualTo(current.size)
        }
      }

      suspend fun checkLabeledCatalog() {
        for ((index, name) in metadata.withIndex()) {
          val published =
            labeledCatalog.getImpressionMetadata(getImpressionMetadataRequest { this.name = name })
          val sidecar = sidecars[index]
          assertThat(blobId(published.blobUri)).isEqualTo(sidecar)
          assertThat(published.modelLine).isEqualTo(modelLine)
          assertThat(published.metadataBlobGeneration).isEqualTo(live(storage, sidecar).generation)
          assertThat(published.impressionsBlobGeneration)
            .isEqualTo(live(storage, labeled[index].first).generation)
        }
      }
      val options =
        listOf(
          "--secure-computation-public-api-target=" + apiTarget,
          "--tls-cert-file=" + cert,
          "--tls-key-file=" + key,
          "--cert-collection-file=" + roots,
          "--data-provider=" + setting("data-provider"),
          "--staging-prefix=" + stagingPrefix,
        ) + listOfNotNull(host?.let { "--secure-computation-public-api-cert-host=" + it })
      try {
        // Validate the synthetic fixture's own registrations before dispatching destructive work.
        checkRawCatalog()
        checkLabeledCatalog()
        fun csvFor(bucket: String): ByteArray {
          val quoted = "\"" + bucket.replace("\"", "\"\"") + "\""
          return ("reference_bucket\n" + quoted + "\n").encodeToByteArray()
        }
        val rawCsv = temp.newFile().apply { writeBytes(csvFor(selectedBucket)) }
        val rawWork = submit(options, rawCsv, "--reference-bucket-column=" + column, "plaintext")
        awaitSuccess(workItems, rawWork)
        checkRawCatalog()

        for (id in rawObjects) {
          val expected =
            priorRaw.getValue(id).map { (eventId, bucket) ->
              eventId to bucket.takeUnless { it == selectedBucket }
            }
          assertThat(rawRows(storage, id, rawConfig, column, eventIdColumn)).isEqualTo(expected)
          assertOnlyLive(storage, id, generations.getValue(id))
          assertParquetRequiresKeys(storage, live(storage, id))
        }
        for (id in labeled.map { it.first } + untouchedObjects) {
          assertThat(live(storage, id).generation).isEqualTo(generations.getValue(id))
        }

        val rawGenerations = rawObjects.associateWith { id -> live(storage, id).generation }
        val encryptedCsv =
          temp.newFile().apply {
            writeBytes(
              kms.getAead(setting("input-kms-key")).encrypt(csvFor(encryptedBucket), byteArrayOf())
            )
          }
        val repeatWork =
          submit(options, encryptedCsv, "--reference-bucket-column=" + column, "edp-kms")
        awaitSuccess(workItems, repeatWork)
        checkRawCatalog()
        for (id in rawObjects) {
          val expected =
            priorRaw.getValue(id).map { (eventId, bucket) ->
              eventId to bucket.takeUnless { it == selectedBucket || it == encryptedBucket }
            }
          assertThat(rawRows(storage, id, rawConfig, column, eventIdColumn)).isEqualTo(expected)
          assertOnlyLive(storage, id, rawGenerations.getValue(id))
        }
        checkLabeledCatalog()
        for ((id, details) in labeled) {
          assertThat(live(storage, id).generation).isEqualTo(generations.getValue(id))
          assertThat(labeledRecords(storage, kms, id, details)).isEqualTo(priorLabeled.getValue(id))
        }
        for ((id, before) in preservedVersions) {
          assertThat(versions(storage, id, Storage.BlobListOption.versions(true))).isEqualTo(before)
        }
        for (id in untouchedObjects + sidecars) {
          assertThat(live(storage, id).generation).isEqualTo(generations.getValue(id))
        }
        for (id in sidecars) {
          assertThat(storage.readAllBytes(id)).isEqualTo(originalSidecars.getValue(id))
        }
      } finally {
        catalogChannel.shutdownNow()
        channel.shutdownNow()
      }
    }

  private fun submit(options: List<String>, file: File, target: String, encoding: String): String {
    val id = UUID.randomUUID()
    val args =
      options +
        listOf("--request-id=" + id, "--input-file=" + file, "--input-format=" + encoding, target)
    assertThat(CommandLine(ImpressionScrubCommand()).execute(*args.toTypedArray())).isEqualTo(0)
    return "workItems/impression-scrub-" + id
  }

  private suspend fun awaitSuccess(workItems: WorkItemsCoroutineStub, name: String) {
    withTimeout(300_000L) {
      while (true) {
        when (val state = workItems.getWorkItem(getWorkItemRequest { this.name = name }).state) {
          WorkItem.State.SUCCEEDED -> return@withTimeout
          WorkItem.State.FAILED -> error("Synthetic scrub WorkItem failed: " + name)
          WorkItem.State.QUEUED,
          WorkItem.State.RUNNING -> delay(1_000)
          else -> error("Unexpected scrub state: " + state)
        }
      }
    }
  }

  private fun assertOnlyLive(storage: Storage, id: BlobId, oldGeneration: Long) {
    val current = live(storage, id).generation
    assertThat(current).isNotEqualTo(oldGeneration)
    assertThat(versions(storage, id, Storage.BlobListOption.versions(true)))
      .containsExactly(current)
    assertThat(versions(storage, id, Storage.BlobListOption.softDeleted(true))).isEmpty()
  }

  private fun checkNoSoftDeletePolicy(storage: Storage, bucket: String) {
    check(storage.get(bucket)?.softDeletePolicy?.retentionDuration == Duration.ZERO) {
      "Create the synthetic impression bucket with a zero soft delete retention duration"
    }
  }

  private fun versions(storage: Storage, id: BlobId, option: Storage.BlobListOption): Set<Long> =
    storage
      .list(id.bucket, Storage.BlobListOption.prefix(id.name), option)
      .iterateAll()
      .filter { it.name == id.name }
      .map { it.generation }
      .toSet()

  private fun assertParquetRequiresKeys(storage: Storage, objectVersion: Blob) {
    val path = downloadParquet(storage, objectVersion)
    assertThrows(ParquetCryptoRuntimeException::class.java) {
      ParquetReader.builder(GroupReadSupport(), path).withConf(Configuration(false)).build().use {
        it.read()
      }
    }
  }

  private fun downloadParquet(storage: Storage, objectVersion: Blob): Path {
    check(objectVersion.size < 16 * 1024 * 1024) { "Synthetic fixture is too large" }
    val local = temp.newFile()
    local.writeBytes(
      storage.readAllBytes(objectVersion.blobId, Storage.BlobSourceOption.generationMatch())
    )
    return Path(local.toURI())
  }

  private fun rawRows(
    storage: Storage,
    id: BlobId,
    conf: Configuration,
    bucket: String,
    eventId: String,
  ): List<Pair<String, String?>> {
    val path = downloadParquet(storage, live(storage, id))
    return ParquetReader.builder(GroupReadSupport(), path).withConf(conf).build().use { reader ->
      generateSequence { reader.read() }
        .map { row ->
          row.getValueToString(row.type.getFieldIndex(eventId), 0) to row.valueOrNull(bucket)
        }
        .toList()
    }
  }

  private fun Group.valueOrNull(column: String): String? =
    if (getFieldRepetitionCount(column) == 0) null
    else getValueToString(type.getFieldIndex(column), 0)

  private suspend fun labeledRecords(
    storage: Storage,
    kms: KmsClient,
    id: BlobId,
    details: BlobDetails,
  ): List<LabeledImpression> {
    val objectVersion = live(storage, id)
    check(objectVersion.size < 16 * 1024 * 1024) { "Synthetic fixture is too large" }
    val recordIo =
      EncryptedStorage.buildEncryptedMesosStorageClient(
        GcsStorageClient(storage, id.bucket),
        kms,
        details.encryptedDek.kekUri,
        details.encryptedDek,
      )
    return checkNotNull(recordIo.getBlob(id.name)).read().toList().map {
      LabeledImpression.parseFrom(it)
    }
  }

  private fun live(storage: Storage, id: BlobId): Blob =
    checkNotNull(storage.get(id)) { "Synthetic impression object is missing" }

  private fun blobId(uri: String): BlobId {
    val resource = SelectedStorageClient.parseBlobUri(uri)
    require(resource.scheme == "gs" && resource.bucket.isNotBlank() && resource.key.isNotBlank())
    return BlobId.of(resource.bucket, resource.key)
  }
}
