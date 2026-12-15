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
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.protobuf.ByteString
import java.io.File
import java.time.Duration
import java.util.Base64
import java.util.Properties
import java.util.UUID
import java.util.logging.Logger
import kotlin.test.assertFailsWith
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
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.tools.ImpressionScrubCommand
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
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
 * Tests the deployed scrub worker against the provisioned synthetic dev DataProvider.
 *
 * The fixture has raw and rank data from two dates, archived versions, and an unrelated object. It
 * must have no retention or soft-delete holds.
 */
class ImpressionScrubCloudTest {
  private val logger = Logger.getLogger(javaClass.name)
  @get:Rule val temp = TemporaryFolder()

  @Test
  fun `real TEE clears matching values or deletes whole archives as requested`() =
    runBlocking<Unit> {
      val fixtureFile =
        checkNotNull(System.getenv("IMPRESSION_SCRUB_CLOUD_FIXTURE")) {
          "Set IMPRESSION_SCRUB_CLOUD_FIXTURE to a dedicated synthetic fixture properties file"
        }
      val settings = Properties().apply { File(fixtureFile).inputStream().use { load(it) } }
      val fixture = ImpressionScrubCloudFixtureBinding.seedSettings(settings)
      val storage = StorageOptions.getDefaultInstance().service
      val provisionedBucket = ImpressionScrubDevFixture.seed(storage, fixture, temp.newFolder())
      fun setting(key: String): String =
        checkNotNull(fixture.getProperty(key)) {
          "Missing impression scrub fixture setting: " + key
        }
      val config = ImpressionScrubConfiguration.load(storage, setting("scrub-storage-config"))
      val stagingPrefix = blobId(setting("staging-prefix"))
      val configuredInput = config.inputPrefix
      check(stagingPrefix == BlobId.of(configuredInput.bucket, configuredInput.key)) {
        "The request storage configuration must match the synthetic fixture's staging prefix"
      }
      val archivePrefix = blobId(setting("archive-prefix"))
      val privateStaging = blobId(setting("private-staging-prefix"))
      val rawObjects =
        listOf("raw-impressions-first", "raw-impressions-second").map { blobId(setting(it)) }
      val rankObjects =
        listOf("rank-object-first", "rank-object-second").map { blobId(setting(it)) }
      val rankRegistrations =
        listOf("rank-registration-first", "rank-registration-second").map(::setting)
      val untouchedObject = blobId(setting("unrelated-object"))
      fun requireFixtureBucket(bucket: String) {
        check(storage.get(bucket)?.labels?.get("edpa-scrub-fixture") == "true") {
          "Cloud scrub test may only run against buckets labeled edpa-scrub-fixture=true"
        }
      }
      for (bucket in
        (rawObjects +
            rankObjects +
            untouchedObject +
            stagingPrefix +
            archivePrefix +
            privateStaging)
          .map { it.bucket }
          .toSet()) {
        requireFixtureBucket(bucket)
      }
      fun checkPrivateStagingCleared() {
        val prefix = Storage.BlobListOption.prefix(privateStaging.name.trimEnd('/') + "/")
        fun isReplacement(blob: Blob): Boolean {
          val path = blob.name.removePrefix(privateStaging.name.trimEnd('/') + "/")
          // Batch plans, receipts, and writer registrations are bookkeeping. No
          // impression replacements are ever written to this prefix.
          return !path.startsWith("deletion-manifests/")
        }
        assertThat(
            storage
              .list(privateStaging.bucket, prefix, Storage.BlobListOption.versions(true))
              .iterateAll()
              .filter(::isReplacement)
          )
          .isEmpty()
        try {
          val recoverable =
            storage.list(privateStaging.bucket, prefix, Storage.BlobListOption.softDeleted(true))
          assertThat(recoverable.iterateAll().filter(::isReplacement)).isEmpty()
        } catch (e: StorageException) {
          if (e.code != 400 || privateStaging.bucket != provisionedBucket) throw e
          checkNoSoftDeletePolicy(storage, privateStaging.bucket)
        }
      }
      val dataProvider = setting("data-provider")
      val registrations = listOf("raw-registration-first", "raw-registration-second").map(::setting)
      require(registrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
      require(rankRegistrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
      val dataObjects = rawObjects + rankObjects
      require(dataObjects.toSet().size == dataObjects.size && untouchedObject !in dataObjects)

      dataObjects.map { it.bucket }.toSet().forEach { checkNoSoftDeletePolicy(storage, it) }
      val allObjects = dataObjects + untouchedObject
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
          .groupBy { checkNotNull(it.metadata?.get(ARCHIVE_ORIGIN)) }
          .mapValues { (_, copies) -> copies.single() }
      fun archiveVersions(kind: String): List<Blob> =
        storage
          .list(
            archivePrefix.bucket,
            Storage.BlobListOption.prefix(archivePrefix.name + "/$kind/"),
            Storage.BlobListOption.versions(true),
          )
          .iterateAll()
          .toList()
      val preservedVersions =
        versions(storage, untouchedObject, Storage.BlobListOption.versions(true))
      val preservedBytes = storage.readAllBytes(untouchedObject)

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
      fun readRaw(id: BlobId) = rawRows(storage, id, rawConfig, column, eventIdColumn)
      val priorRaw = rawObjects.associateWith(::readRaw)
      val priorRawVersions = buildMap {
        for ((id, seededVersions) in seededRawVersions) {
          val liveGeneration = generations.getValue(id)
          val liveRows = priorRaw.getValue(id)
          for (generation in seededVersions) {
            val rows =
              if (generation == liveGeneration) liveRows
              else readRaw(BlobId.of(id.bucket, id.name, generation))
            if (generation != liveGeneration) {
              check(rows.any { it !in liveRows }) { "The fixture must have an archive-only row" }
            }
            put(origin(id, generation), rows)
          }
        }
      }
      fun checkRawArchives(expected: Map<String, List<RawRow>>) {
        val copies = savedArchives("raw", expected.keys)
        assertThat(copies.keys).containsExactlyElementsIn(expected.keys)
        for ((source, copy) in copies) {
          assertThat(readRaw(copy.blobId)).isEqualTo(expected.getValue(source))
          assertParquetRequiresKeys(storage, copy)
          assertThat(
              versions(
                storage,
                BlobId.of(copy.bucket, copy.name),
                Storage.BlobListOption.versions(true),
              )
            )
            .containsExactly(copy.generation)
        }
      }

      fun checkLiveGenerations(expected: Map<BlobId, Long>) {
        for ((id, generation) in expected) {
          assertThat(live(storage, id).generation).isEqualTo(generation)
          assertThat(versions(storage, id, Storage.BlobListOption.versions(true)))
            .containsExactly(generation)
        }
      }

      check(priorRaw.values.all { rows -> rows.any { it.referenceBucket == selectedBucket } }) {
        "Both synthetic Parquet inputs must contain a matching row"
      }
      val rawOnlyBucket = setting("raw-only-bucket")
      val plaintextBuckets = setOf(rawOnlyBucket)
      val allDeletedBuckets = setOf(rawOnlyBucket, selectedBucket)
      require(rawOnlyBucket != selectedBucket && '\r' !in rawOnlyBucket && '\n' !in rawOnlyBucket)
      check(
        priorRaw.values.all { rows ->
          rows.any { it.referenceBucket == rawOnlyBucket } &&
            rows.any {
              it.referenceBucket != null &&
                it.referenceBucket != selectedBucket &&
                it.referenceBucket != rawOnlyBucket
            }
        }
      ) {
        "Both inputs must contain a separate match for the plaintext request and an unrelated row"
      }

      val apiTarget = setting("secure-computation-target")
      val cert = File(setting("cert-file"))
      val key = File(setting("key-file"))
      val roots = File(setting("cert-collection-file"))
      val metadataRoots = File(setting("metadata-cert-collection-file"))
      val cliRoots =
        temp.newFile().apply { writeText(roots.readText() + "\n" + metadataRoots.readText()) }
      val submitterCert = File(setting("deletion-submitter-cert-file"))
      val submitterKey = File(setting("deletion-submitter-key-file"))
      val channel = buildMutualTlsChannel(apiTarget, SigningCerts.fromPemFiles(cert, key, roots))
      val catalogChannel =
        buildMutualTlsChannel(
          setting("metadata-target"),
          SigningCerts.fromPemFiles(cert, key, metadataRoots),
        )
      val workItems = WorkItemsCoroutineStub(channel)
      val deletionApi = ImpressionDeletionServiceCoroutineStub(catalogChannel)
      val rawCatalog = RawImpressionUploadFileServiceCoroutineStub(catalogChannel)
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

      val options =
        listOf(
          "--secure-computation-public-api-target=" + apiTarget,
          "--tls-cert-file=" + submitterCert,
          "--tls-key-file=" + submitterKey,
          "--cert-collection-file=" + cliRoots,
          "--data-provider=" + setting("data-provider"),
          "--scrub-storage-config=" + setting("scrub-storage-config"),
          "--metadata-storage-public-api-target=" + setting("metadata-target"),
        )
      suspend fun submitAndWait(flags: List<String>, file: File, target: String, encoding: String) {
        val id =
          submit(ImpressionScrubCommand(storage, config), options + flags, file, target, encoding)
        val name = "$dataProvider/impressionDeletions/$id"
        awaitDeletionSuccess(deletionApi, name)
        val input =
          deletionApi
            .getImpressionDeletion(GetImpressionDeletionRequest.newBuilder().setName(name).build())
            .inputFile
        val location = blobId(input.uri)
        val exact = BlobId.of(location.bucket, location.name, input.generation)
        assertThat(storage.readAllBytes(exact, Storage.BlobSourceOption.generationMatch()))
          .isEqualTo(file.readBytes())
        // In the synthetic worker config, max-files-per-batch=1 forces two WorkItems.
        for (index in 0..1) {
          val batchId = ImpressionDeletionTasks.id(ImpressionDeletionTasks.batch(name, index))
          awaitSuccess(workItems, "workItems/$batchId")
        }
      }
      try {
        // Validate the synthetic fixture's own registrations before dispatching destructive
        // work.
        checkRawCatalog()
        val originalRankRows = rankObjects.indices.map { readRank(it) }
        val originalRanks =
          originalRankRows.zip(rankObjects).map { (row, id) ->
            assertThat(rankLocation(row, id)).isEqualTo(id)
            readRankMap(row, id)
          }
        val rawCsv = temp.newFile().apply { writeText(csv(rawOnlyBucket)) }
        val target = column
        submitAndWait(listOf("--purge-archived-files"), rawCsv, target, "plaintext")
        checkPrivateStagingCleared()
        checkRawCatalog()
        for (id in rawObjects) {
          assertThat(readRaw(id))
            .isEqualTo(priorRaw.getValue(id).map { it.withoutBuckets(plaintextBuckets) })
          assertOnlyLive(storage, id, generations.getValue(id), provisionedBucket)
          assertParquetRequiresKeys(storage, live(storage, id))
        }
        checkRawArchives(
          priorRawVersions.mapValues { (_, rows) ->
            rows.map { it.withoutBuckets(plaintextBuckets) }
          }
        )
        for (id in rankObjects + untouchedObject) {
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
        val purgeRanksAndArchives = listOf("--purge-rank-maps", "--purge-archived-files")
        submitAndWait(purgeRanksAndArchives, rankCsv, target, "edp-kms")
        checkPrivateStagingCleared()
        checkRawCatalog()
        val cleanedLiveRows =
          priorRaw.mapValues { (_, rows) -> rows.map { it.withoutBuckets(allDeletedBuckets) } }
        val expectedRawArchives =
          priorRawVersions.mapValuesTo(mutableMapOf()) { (_, rows) ->
            rows.map { it.withoutBuckets(allDeletedBuckets) }
          }
        for ((id, expected) in cleanedLiveRows) {
          assertThat(readRaw(id)).isEqualTo(expected)
          assertOnlyLive(storage, id, rawGenerations.getValue(id), provisionedBucket)
          assertParquetRequiresKeys(storage, live(storage, id))
          expectedRawArchives[origin(id, rawGenerations.getValue(id))] = expected
        }
        checkRawArchives(expectedRawArchives)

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
        fun savedGenerations() =
          (archiveVersions("raw") + archiveVersions("ranks")).map { it.blobId }
        val savedBeforeRepeat = savedGenerations()
        // Submit the same IDs with a fresh request ID so the worker actually runs again.
        submitAndWait(purgeRanksAndArchives, rankCsv, target, "edp-kms")
        checkPrivateStagingCleared()
        checkRawCatalog()
        checkLiveGenerations(current)
        assertThat(savedGenerations()).containsExactlyElementsIn(savedBeforeRepeat)
        for ((id, expected) in cleanedLiveRows) {
          assertThat(readRaw(id)).isEqualTo(expected)
        }
        checkRawArchives(expectedRawArchives)

        val unmatchedCsv = temp.newFile().apply { writeText(csv("unmatched-" + UUID.randomUUID())) }
        submitAndWait(
          listOf("--purge-rank-maps", "--delete-archived-files"),
          unmatchedCsv,
          target,
          "plaintext",
        )
        checkPrivateStagingCleared()
        assertThat(archiveVersions("raw")).isEmpty()
        assertThat(archiveVersions("ranks")).isEmpty()
        checkLiveGenerations(current)
        assertThat(live(storage, untouchedObject).generation)
          .isEqualTo(generations.getValue(untouchedObject))
        assertThat(versions(storage, untouchedObject, Storage.BlobListOption.versions(true)))
          .isEqualTo(preservedVersions)
        assertThat(storage.readAllBytes(untouchedObject)).isEqualTo(preservedBytes)
      } finally {
        catalogChannel.shutdownNow()
        channel.shutdownNow()
      }
    }

  private fun csv(value: String) = "reference_bucket\n\"" + value.replace("\"", "\"\"") + "\"\n"

  private fun submit(
    command: ImpressionScrubCommand,
    options: List<String>,
    file: File,
    referenceBucketColumn: String,
    encoding: String,
  ): String {
    val id = UUID.randomUUID()
    val args =
      options +
        listOf(
          "--request-id=" + id,
          "--input-file=" + file,
          "--input-format=" + encoding,
          "--reference-bucket-column=" + referenceBucketColumn,
        )
    assertThat(CommandLine(command).execute(*args.toTypedArray())).isEqualTo(0)
    return "impression-scrub-" + id
  }

  private suspend fun awaitDeletionSuccess(
    deletions: ImpressionDeletionServiceCoroutineStub,
    name: String,
  ) {
    withTimeout(CLOUD_WORKER_TIMEOUT.toMillis()) {
      while (true) {
        val state =
          deletions
            .getImpressionDeletion(GetImpressionDeletionRequest.newBuilder().setName(name).build())
            .state
        when (state) {
          ImpressionDeletion.State.SUCCEEDED -> return@withTimeout
          ImpressionDeletion.State.REJECTED ->
            error("Synthetic impression deletion rejected: " + name)
          ImpressionDeletion.State.PREPARING,
          ImpressionDeletion.State.APPLYING,
          ImpressionDeletion.State.RANKS_CLEANED -> delay(1_000)
          else -> error("Unexpected deletion state: " + state)
        }
      }
    }
  }

  private suspend fun awaitSuccess(workItems: WorkItemsCoroutineStub, name: String) {
    // A worker scaled to zero waits for the Pub/Sub backlog metric before booting.
    withTimeout(CLOUD_WORKER_TIMEOUT.toMillis()) {
      while (true) {
        when (val state = workItems.getWorkItem(getWorkItemRequest { this.name = name }).state) {
          WorkItem.State.SUCCEEDED -> {
            logger.info("$name SUCCEEDED")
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
    val metadata = checkNotNull(storage.get(bucket)) { "The synthetic fixture bucket is missing" }
    ImpressionScrubCloudFixtureBinding.requireSoftDeleteDisabled(metadata)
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
    assertFailsWith<ParquetCryptoRuntimeException> {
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
  ): List<RawRow> {
    val path = downloadParquet(storage, live(storage, id))
    return ParquetReader.builder(GroupReadSupport(), path).withConf(conf).build().use { reader ->
      generateSequence { reader.read() }
        .map { row ->
          check(row.type.containsField(eventId) && row.getFieldRepetitionCount(eventId) == 1) {
            "Each fixture row must contain an event ID"
          }
          RawRow(row.valueOrNull(bucket), row.fieldValues(except = bucket))
        }
        .toList()
    }
  }

  private data class RawRow(
    val referenceBucket: String?,
    val preservedFields: Map<String, List<Any>>,
  ) {
    fun withoutBuckets(buckets: Set<String>): RawRow =
      if (referenceBucket != null && referenceBucket in buckets) copy(referenceBucket = null)
      else this
  }

  private fun Group.fieldValues(except: String? = null): Map<String, List<Any>> =
    type.fields
      .withIndex()
      .filter { it.value.name != except }
      .associate { (index, field) ->
        field.name to
          List(getFieldRepetitionCount(index)) { occurrence ->
            if (field.isPrimitive) {
              when (field.asPrimitiveType().primitiveTypeName) {
                PrimitiveTypeName.BINARY,
                PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY -> getBinary(index, occurrence)
                PrimitiveTypeName.INT96 -> getInt96(index, occurrence)
                else -> getValueToString(index, occurrence)
              }
            } else {
              getGroup(index, occurrence).fieldValues()
            }
          }
      }

  private fun Group.valueOrNull(column: String): String? =
    if (getFieldRepetitionCount(column) == 0) null
    else getValueToString(type.getFieldIndex(column), 0)

  private fun live(storage: Storage, id: BlobId): Blob =
    checkNotNull(storage.get(id)) { "Synthetic impression object is missing" }

  private fun blobId(uri: String): BlobId {
    val resource = SelectedStorageClient.parseBlobUri(uri)
    require(resource.scheme == "gs" && resource.bucket.isNotBlank() && resource.key.isNotBlank())
    return BlobId.of(resource.bucket, resource.key)
  }

  companion object {
    private val CLOUD_WORKER_TIMEOUT = Duration.ofMinutes(12)
    private const val ARCHIVE_ORIGIN = "edpa-archive-origin"
  }
}
