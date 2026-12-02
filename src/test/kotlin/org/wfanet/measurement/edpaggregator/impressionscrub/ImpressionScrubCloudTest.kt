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
import com.google.cloud.storage.StorageException
import com.google.cloud.storage.StorageOptions
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.protobuf.ByteString
import java.io.File
import java.time.Duration
import java.util.Base64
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
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.tools.ImpressionScrubCommand
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.getImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadFileRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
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
 * The fixture has raw, rank, and labeled objects across two dates, archived generations, and
 * unregistered objects as controls. It must have no retention or soft-delete holds.
 */
class ImpressionScrubCloudTest {
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `real TEE clears matching values or deletes whole archives as requested`() =
    runBlocking<Unit> {
      val fixtureFile =
        checkNotNull(System.getenv("IMPRESSION_SCRUB_CLOUD_FIXTURE")) {
          "Set IMPRESSION_SCRUB_CLOUD_FIXTURE to a dedicated synthetic fixture properties file"
        }
      val fixture = Properties().apply { File(fixtureFile).inputStream().use { load(it) } }
      val storage = StorageOptions.getDefaultInstance().service
      val provisionedBucket =
        if (fixture.getProperty("seed-dev-fixture") == "true") {
          ImpressionScrubDevFixture.seed(storage, fixture, temp.newFolder())
        } else {
          null
        }
      fun setting(key: String): String =
        checkNotNull(fixture.getProperty(key)) {
          "Missing impression scrub fixture setting: " + key
        }
      val stagingPrefix = setting("staging-prefix")
      val archivePrefix = blobId(setting("archive-prefix"))
      val privateStaging = blobId(setting("private-staging-prefix"))
      val rawObjects =
        listOf("raw-impressions-first", "raw-impressions-second").map { blobId(setting(it)) }
      val sidecars =
        listOf("labeled-sidecar-first", "labeled-sidecar-second").map { blobId(setting(it)) }
      val rankObjects =
        listOf("rank-object-first", "rank-object-second").map { blobId(setting(it)) }
      val rankRegistrations =
        listOf("rank-registration-first", "rank-registration-second").map(::setting)
      val untouchedObjects =
        listOf("other-model-impressions", "vid-rank-object").map { blobId(setting(it)) }
      fun requireFixtureBucket(bucket: String) {
        check(storage.get(bucket)?.labels?.get("edpa-scrub-fixture") == "true") {
          "Cloud scrub test may only run against buckets labeled edpa-scrub-fixture=true"
        }
      }
      for (bucket in
        (rawObjects +
            rankObjects +
            untouchedObjects +
            sidecars +
            blobId(stagingPrefix) +
            archivePrefix +
            privateStaging)
          .map { it.bucket }
          .toSet()) {
        requireFixtureBucket(bucket)
      }
      fun checkPrivateStagingCleared() {
        val prefix = Storage.BlobListOption.prefix(privateStaging.name.trimEnd('/') + "/")
        assertThat(
            storage
              .list(privateStaging.bucket, prefix, Storage.BlobListOption.versions(true))
              .iterateAll()
          )
          .isEmpty()
        try {
          val recoverable =
            storage.list(privateStaging.bucket, prefix, Storage.BlobListOption.softDeleted(true))
          assertThat(recoverable.iterateAll()).isEmpty()
        } catch (e: StorageException) {
          if (e.code != 400 || privateStaging.bucket != provisionedBucket) throw e
          checkNoSoftDeletePolicy(storage, privateStaging.bucket)
        }
      }
      val modelLine = setting("model-line")
      val dataProvider = setting("data-provider")
      val registrations = listOf("raw-registration-first", "raw-registration-second").map(::setting)
      val metadata =
        listOf("impression-metadata-first", "impression-metadata-second").map(::setting)
      require(registrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
      require(metadata.all { it.startsWith(dataProvider + "/impressionMetadata/") })
      require(rankRegistrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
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
      val labeledObjects = labeled.map { it.first }
      val dataObjects = rawObjects + labeledObjects + rankObjects
      require(dataObjects.toSet().size == 6 && untouchedObjects.toSet().size == 2)
      require(untouchedObjects.none { it in dataObjects || it in sidecars })

      dataObjects.map { it.bucket }.toSet().forEach { checkNoSoftDeletePolicy(storage, it) }
      val allObjects = dataObjects + untouchedObjects + sidecars
      val generations = allObjects.associateWith { live(storage, it).generation }
      for (id in dataObjects) {
        assertThat(versions(storage, id, Storage.BlobListOption.versions(true)).size)
          .isGreaterThan(1)
      }
      val seededRawVersions =
        rawObjects.associateWith { versions(storage, it, Storage.BlobListOption.versions(true)) }
      val seededRankVersions =
        rankObjects.associateWith { versions(storage, it, Storage.BlobListOption.versions(true)) }
      fun origin(id: BlobId, generation: Long): String = "gs://${id.bucket}/${id.name}#$generation"
      fun savedArchives(kind: String, allowedOrigins: Set<String>): Map<String, Blob> =
        storage
          .list(archivePrefix.bucket, Storage.BlobListOption.prefix(archivePrefix.name + "/$kind/"))
          .iterateAll()
          .filter { it.metadata?.get(ARCHIVE_ORIGIN) in allowedOrigins }
          .associateBy { checkNotNull(it.metadata?.get(ARCHIVE_ORIGIN)) }
      fun archiveVersions(kind: String): List<Blob> =
        storage
          .list(
            archivePrefix.bucket,
            Storage.BlobListOption.prefix(archivePrefix.name + "/$kind/"),
            Storage.BlobListOption.versions(true),
          )
          .iterateAll()
          .toList()
      val originalSidecars = sidecars.associateWith { storage.readAllBytes(it) }
      val preservedVersions =
        (untouchedObjects + labeledObjects).associateWith {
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
      require('\r' !in selectedBucket && '\n' !in selectedBucket)
      val eventIdColumn = setting("event-id-column")
      val priorRaw =
        rawObjects.associateWith { id -> rawRows(storage, id, rawConfig, column, eventIdColumn) }
      check(priorRaw.values.all { rows -> rows.any { it.second == selectedBucket } }) {
        "Both synthetic Parquet inputs must contain a matching row"
      }
      val rawOnlyBucket = setting("raw-only-bucket")
      require(
        rawOnlyBucket != selectedBucket &&
          priorRaw.values.all { rows -> rows.any { it.second == rawOnlyBucket } }
      )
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
          SigningCerts.fromPemFiles(
            cert,
            key,
            fixture.getProperty("metadata-cert-collection-file")?.let { File(it) } ?: roots,
          ),
          fixture.getProperty("metadata-cert-host"),
        )
      val workItems = WorkItemsCoroutineStub(channel)
      val rawCatalog = RawImpressionUploadFileServiceCoroutineStub(catalogChannel)
      val labeledCatalog = ImpressionMetadataServiceCoroutineStub(catalogChannel)
      val rankCatalog = RankIndexBlobServiceCoroutineStub(catalogChannel)
      suspend fun readRank(index: Int) =
        rankCatalog.getRankIndexBlob(getRankIndexBlobRequest { name = rankRegistrations[index] })
      fun rankLocation(row: RankIndexBlob, original: BlobId): BlobId =
        if (row.blobUri.startsWith("gs://")) blobId(row.blobUri)
        else BlobId.of(original.bucket, row.blobUri)

      suspend fun readRankMap(row: RankIndexBlob, location: BlobId) =
        RankIndexStore(GcsStorageClient(storage, location.bucket), kms)
          .readBlob(location.name, row.encryptedDek, row.blobChecksum)
          .toList()
          .single()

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
          "--scrub-storage-config=" + setting("scrub-storage-config"),
        ) + listOfNotNull(host?.let { "--secure-computation-public-api-cert-host=" + it })
      try {
        // Validate the synthetic fixture's own registrations before dispatching destructive
        // work.
        checkRawCatalog()
        checkLabeledCatalog()
        val originalRankRows = rankObjects.indices.map { readRank(it) }
        val originalRanks =
          originalRankRows.zip(rankObjects).map { (row, id) ->
            assertThat(rankLocation(row, id)).isEqualTo(id)
            readRankMap(row, id)
          }
        val rawCsv = temp.newFile().apply { writeText(csv(rawOnlyBucket)) }
        val target = "--reference-bucket-column=" + column
        val rawWork = submit(options + "--purge-archived-files", rawCsv, target, "plaintext")
        awaitSuccess(workItems, rawWork)
        checkPrivateStagingCleared()
        checkRawCatalog()
        for (id in rawObjects) {
          val expected =
            priorRaw.getValue(id).map { (eventId, bucket) ->
              eventId to bucket.takeUnless { it == rawOnlyBucket }
            }
          assertThat(rawRows(storage, id, rawConfig, column, eventIdColumn)).isEqualTo(expected)
          assertOnlyLive(storage, id, generations.getValue(id), provisionedBucket)
          assertParquetRequiresKeys(storage, live(storage, id))
          val origins = seededRawVersions.getValue(id).map { origin(id, it) }.toSet()
          val archives = savedArchives("raw", origins)
          assertThat(archives.keys).containsExactlyElementsIn(origins)
          for (copy in archives.values) {
            assertThat(rawRows(storage, copy.blobId, rawConfig, column, eventIdColumn))
              .isEqualTo(expected)
          }
        }
        for (id in rankObjects + labeledObjects + untouchedObjects) {
          assertThat(live(storage, id).generation).isEqualTo(generations.getValue(id))
        }

        val rankCsv =
          temp.newFile().apply {
            writeBytes(
              kms
                .getAead(setting("input-kms-key"))
                .encrypt(csv(selectedBucket).encodeToByteArray(), byteArrayOf())
            )
          }
        val rawGenerations = rawObjects.associateWith { live(storage, it).generation }
        val rankWork =
          submit(
            options + listOf("--purge-rank-maps", "--purge-archived-files"),
            rankCsv,
            target,
            "edp-kms",
          )
        awaitSuccess(workItems, rankWork)
        checkPrivateStagingCleared()
        checkRawCatalog()
        checkLabeledCatalog()
        val expectedRawArchives = mutableMapOf<String, List<Pair<String, String?>>>()
        for (id in rawObjects) {
          val expected =
            priorRaw.getValue(id).map { (eventId, bucket) ->
              eventId to bucket.takeUnless { it == rawOnlyBucket || it == selectedBucket }
            }
          assertThat(rawRows(storage, id, rawConfig, column, eventIdColumn)).isEqualTo(expected)
          assertOnlyLive(storage, id, rawGenerations.getValue(id), provisionedBucket)
          for (generation in seededRawVersions.getValue(id)) {
            expectedRawArchives[origin(id, generation)] = expected
          }
          expectedRawArchives[origin(id, rawGenerations.getValue(id))] = expected
        }
        val rawArchives = savedArchives("raw", expectedRawArchives.keys)
        assertThat(rawArchives.keys).containsExactlyElementsIn(expectedRawArchives.keys)
        for ((original, copy) in rawArchives) {
          assertThat(rawRows(storage, copy.blobId, rawConfig, column, eventIdColumn))
            .isEqualTo(expectedRawArchives.getValue(original))
          assertThat(
              versions(
                storage,
                BlobId.of(copy.bucket, copy.name),
                Storage.BlobListOption.versions(true),
              )
            )
            .containsExactly(copy.generation)
        }

        val rankOrigins =
          seededRankVersions.flatMap { (id, versions) -> versions.map { origin(id, it) } }.toSet()
        val rankArchives = savedArchives("ranks", rankOrigins)
        assertThat(rankArchives.keys).containsExactlyElementsIn(rankOrigins)
        val cleanedRankObjects = mutableListOf<BlobId>()
        for ((index, id) in rankObjects.withIndex()) {
          val original = originalRanks[index]
          val originalRow = originalRankRows[index]
          val rows =
            rankCatalog
              .listRankIndexBlobs(
                listRankIndexBlobsRequest {
                  parent = originalRow.name.substringBeforeLast("/rankIndexBlobs/")
                  showDeleted = true
                }
              )
              .rankIndexBlobsList
          val retired = rows.single { it.name == originalRow.name }
          assertThat(retired.hasDeleteTime()).isTrue()
          assertThat(retired.blobUri).isEqualTo(originalRow.blobUri)
          assertThat(retired.blobChecksum).isEqualTo(originalRow.blobChecksum)
          val replacement =
            rows.single {
              !it.hasDeleteTime() &&
                it.cmmsModelLine == originalRow.cmmsModelLine &&
                it.poolOffset == originalRow.poolOffset &&
                it.blobType == originalRow.blobType
            }
          assertThat(replacement.name).isNotEqualTo(retired.name)
          assertThat(replacement.blobChecksum).isNotEqualTo(retired.blobChecksum)
          assertThat(replacement.maxEventDate).isEqualTo(retired.maxEventDate)
          if (originalRow.blobType == RankIndexBlob.BlobType.SNAPSHOT) {
            assertThat(replacement.snapshotTime).isEqualTo(originalRow.createTime)
          }
          val replacementId = rankLocation(replacement, id)
          assertThat(replacementId).isNotEqualTo(id)
          cleanedRankObjects += replacementId
          val expected =
            original
              .toBuilder()
              .setFingerprints(original.fingerprints.substring(12))
              .clearRanks()
              .addRanks(original.getRanks(1))
              .setLastSeenDays(original.lastSeenDays.substring(2))
              .build()
          assertThat(readRankMap(replacement, replacementId)).isEqualTo(expected)
          assertThat(versions(storage, id, Storage.BlobListOption.versions(true))).isEmpty()
          assertThat(versions(storage, replacementId, Storage.BlobListOption.versions(true)))
            .containsExactly(live(storage, replacementId).generation)
          for (generation in seededRankVersions.getValue(id)) {
            val copy = rankArchives.getValue(origin(id, generation))
            val metadata = checkNotNull(copy.metadata)
            val dek =
              EncryptedDek.parseFrom(
                Base64.getDecoder().decode(metadata.getValue("edpa-archive-encrypted-dek"))
              )
            val checksum =
              ByteString.copyFrom(
                Base64.getDecoder().decode(metadata.getValue("edpa-archive-checksum"))
              )
            assertThat(
                RankIndexStore(GcsStorageClient(storage, copy.bucket), kms)
                  .readBlob(copy.name, dek, checksum)
                  .toList()
              )
              .containsExactly(expected)
          }
        }

        val current =
          (rawObjects + cleanedRankObjects).associateWith { live(storage, it).generation }
        val unmatchedCsv = temp.newFile().apply { writeText(csv("unmatched-" + UUID.randomUUID())) }
        awaitSuccess(
          workItems,
          submit(
            options + listOf("--purge-rank-maps", "--delete-archived-files"),
            unmatchedCsv,
            target,
            "plaintext",
          ),
        )
        assertThat(archiveVersions("raw")).isEmpty()
        assertThat(archiveVersions("ranks")).isEmpty()
        for ((id, generation) in current) {
          assertThat(live(storage, id).generation).isEqualTo(generation)
          assertThat(versions(storage, id, Storage.BlobListOption.versions(true)))
            .containsExactly(generation)
        }
        for ((id, details) in labeled) {
          assertThat(labeledRecords(storage, kms, id, details)).isEqualTo(priorLabeled.getValue(id))
          assertThat(live(storage, id).generation).isEqualTo(generations.getValue(id))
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

  private fun csv(value: String) = "reference_bucket\n\"" + value.replace("\"", "\"\"") + "\"\n"

  private fun submit(options: List<String>, file: File, target: String, encoding: String): String {
    val id = UUID.randomUUID()
    val args =
      options +
        listOf("--request-id=" + id, "--input-file=" + file, "--input-format=" + encoding, target)
    assertThat(CommandLine(ImpressionScrubCommand()).execute(*args.toTypedArray())).isEqualTo(0)
    return "workItems/impression-scrub-" + id
  }

  private suspend fun awaitSuccess(workItems: WorkItemsCoroutineStub, name: String) {
    // A worker scaled to zero waits for the Pub/Sub backlog metric before booting.
    withTimeout(720_000L) {
      while (true) {
        when (val state = workItems.getWorkItem(getWorkItemRequest { this.name = name }).state) {
          WorkItem.State.SUCCEEDED -> {
            println("$name SUCCEEDED")
            return@withTimeout
          }
          WorkItem.State.FAILED -> error("Synthetic scrub WorkItem failed: " + name)
          WorkItem.State.QUEUED,
          WorkItem.State.RUNNING -> delay(1_000)
          else -> error("Unexpected scrub state: " + state)
        }
      }
    }
  }

  private fun assertOnlyLive(
    storage: Storage,
    id: BlobId,
    oldGeneration: Long,
    provisionedBucket: String?,
  ) {
    val current = live(storage, id).generation
    assertThat(current).isNotEqualTo(oldGeneration)
    assertThat(versions(storage, id, Storage.BlobListOption.versions(true)))
      .containsExactly(current)
    try {
      assertThat(versions(storage, id, Storage.BlobListOption.softDeleted(true))).isEmpty()
    } catch (e: StorageException) {
      // A current zero-retention setting does not show the history of a preseeded bucket.
      if (e.code != 400 || id.bucket != provisionedBucket) throw e
      checkNoSoftDeletePolicy(storage, id.bucket)
    }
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

  companion object {
    private const val ARCHIVE_ORIGIN = "edpa-archive-origin"
  }
}
