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
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.protobuf.ByteString
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest
import java.time.Duration
import java.util.Base64
import java.util.Properties
import java.util.UUID
import java.util.logging.Logger
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.Group
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.tools.ImpressionDeletionFileVerification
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
 * uses Object Versioning and has no object retention or holds.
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
      ImpressionScrubDevFixture.seed(storage, fixture, temp.newFolder())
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
      }
      val dataProvider = setting("data-provider")
      val registrations = listOf("raw-registration-first", "raw-registration-second").map(::setting)
      require(registrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
      require(rankRegistrations.all { it.startsWith(dataProvider + "/rawImpressionUploads/") })
      val dataObjects = rawObjects + rankObjects
      require(dataObjects.toSet().size == dataObjects.size && untouchedObject !in dataObjects)

      val allObjects = dataObjects + untouchedObject
      val generations = allObjects.associateWith { live(storage, it).generation }
      for (id in dataObjects) {
        assertThat(versions(storage, id).size).isGreaterThan(1)
      }
      val seededRankVersions = rankObjects.associateWith { versions(storage, it) }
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
      val preservedVersions = versions(storage, untouchedObject)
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
      val rawOnlyBucket = setting("raw-only-bucket")
      require(rawOnlyBucket != selectedBucket)
      val plaintextBuckets = setOf(rawOnlyBucket)
      val allDeletedBuckets = setOf(rawOnlyBucket, selectedBucket)
      fun readRaw(blob: Blob) = readRaw(storage, blob, rawConfig, column, eventIdColumn)
      val priorRaw = rawObjects.associateWith { readRaw(live(storage, it)) }
      val priorRawVersions = buildMap {
        for ((id, original) in priorRaw) {
          val liveGeneration = generations.getValue(id)
          val date = id.name.removePrefix("raw/").substringBefore('/')
          assertThat(original.eventDate).isEqualTo(date)
          assertThat(original.rows.map { it.referenceBucket })
            .containsAtLeast(rawOnlyBucket, selectedBucket)
          check(
            original.rows.any {
              it.referenceBucket != null && it.referenceBucket !in allDeletedBuckets
            }
          ) {
            "The live fixture must have a row unaffected by both deletions"
          }
          for (version in ImpressionDeletionFileVerification.objectVersions(storage, id)) {
            val source = if (version.generation == liveGeneration) original else readRaw(version)
            assertThat(source.eventDate).isEqualTo(date)
            if (version.generation != liveGeneration) {
              check(
                source.rows.any { it !in original.rows && it.referenceBucket !in allDeletedBuckets }
              ) {
                "Each noncurrent generation must have a distinct row unaffected by deletion"
              }
            }
            put(origin(id, version.generation), source)
          }
        }
      }
      fun checkRaw(actual: RawParquet, source: RawParquet, deletedBuckets: Set<String>) {
        assertThat(actual.eventDate).isEqualTo(source.eventDate)
        ImpressionDeletionFileVerification.checkRewrittenSchema(
          source.schema,
          actual.schema,
          setOf(column, RANK_USER_ID),
        )
        assertThat(actual.rows)
          .isEqualTo(
            source.rows.map { row ->
              if (row.referenceBucket in deletedBuckets) {
                row.copy(referenceBucket = null, rankUserId = null)
              } else {
                row
              }
            }
          )
      }
      fun checkRawArchives(expected: Map<String, RawParquet>, deletedBuckets: Set<String>) {
        val copies = savedArchives("raw", expected.keys)
        assertThat(copies.keys).containsExactlyElementsIn(expected.keys)
        for ((source, copy) in copies) {
          checkRaw(readRaw(copy), expected.getValue(source), deletedBuckets)
          assertThat(versions(storage, copy.blobId)).containsExactly(copy.generation)
        }
      }
      fun checkLiveGenerations(expected: Map<BlobId, Long>) {
        for ((id, generation) in expected) {
          assertThat(live(storage, id).generation).isEqualTo(generation)
          assertThat(versions(storage, id)).containsExactly(generation)
        }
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
        fun rankUserFor(bucket: String): String =
          priorRaw.values
            .flatMap { it.rows }
            .filter { it.referenceBucket == bucket }
            .map { checkNotNull(it.rankUserId) }
            .distinct()
            .single()
        val rawOnlyUser = rankUserFor(rawOnlyBucket)
        val rawOnlyFingerprint =
          ByteString.copyFrom(
            MessageDigest.getInstance("SHA-256").digest(rawOnlyUser.encodeToByteArray()),
            0,
            12,
          )
        for (rankMap in originalRanks) {
          assertThat(rankMap.fingerprints.substring(24)).isEqualTo(rawOnlyFingerprint)
        }
        val rawCsv = temp.newFile().apply { writeText(csv(rawOnlyUser)) }
        val target = column
        submitAndWait(listOf("--purge-archived-files"), rawCsv, RANK_USER_ID, "plaintext")
        checkPrivateStagingCleared()
        checkRawCatalog()
        for ((id, original) in priorRaw) {
          val current = live(storage, id)
          checkRaw(readRaw(current), original, plaintextBuckets)
          assertOnlyLive(storage, current, generations.getValue(id))
        }
        checkRawArchives(priorRawVersions, plaintextBuckets)
        for (id in rankObjects + untouchedObject) {
          assertThat(live(storage, id).generation).isEqualTo(generations.getValue(id))
        }
        for ((index, id) in rankObjects.withIndex()) {
          val row = readRank(index)
          assertThat(row).isEqualTo(originalRankRows[index])
          assertThat(readRankMap(row, id)).isEqualTo(originalRanks[index])
        }

        val rankCsv =
          temp.newFile().apply {
            writeBytes(
              kms
                .getAead(setting("input-kms-key"))
                .encrypt(csv(rankUserFor(selectedBucket)).encodeToByteArray(), byteArrayOf())
            )
          }
        val rawGenerations = rawObjects.associateWith { live(storage, it).generation }
        val purgeRanksAndArchives = listOf("--purge-rank-maps", "--purge-archived-files")
        submitAndWait(purgeRanksAndArchives, rankCsv, RANK_USER_ID, "edp-kms")
        checkPrivateStagingCleared()
        checkRawCatalog()
        val expectedRawArchives = priorRawVersions.toMutableMap()
        for ((id, original) in priorRaw) {
          val current = live(storage, id)
          checkRaw(readRaw(current), original, allDeletedBuckets)
          assertOnlyLive(storage, current, rawGenerations.getValue(id))
          expectedRawArchives[origin(id, rawGenerations.getValue(id))] = original
        }
        checkRawArchives(expectedRawArchives, allDeletedBuckets)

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
              .addAllRanks(original.ranksList.drop(1))
              .setLastSeenDays(original.lastSeenDays.substring(2))
              .build()
          assertThat(readRankMap(replacement, replacementId)).isEqualTo(expected)
          assertThat(versions(storage, id)).isEmpty()
          assertThat(versions(storage, replacementId))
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
        // Use a fresh request ID to exercise the worker again with the same rank key.
        submitAndWait(purgeRanksAndArchives, rankCsv, RANK_USER_ID, "edp-kms")
        checkPrivateStagingCleared()
        checkRawCatalog()
        checkLiveGenerations(current)
        assertThat(savedGenerations()).containsExactlyElementsIn(savedBeforeRepeat)
        for ((id, original) in priorRaw) {
          checkRaw(readRaw(live(storage, id)), original, allDeletedBuckets)
        }
        checkRawArchives(expectedRawArchives, allDeletedBuckets)

        val unmatchedCsv =
          temp.newFile().apply { writeText(csv((selectedBucket.toLong() + 4).toString())) }
        submitAndWait(
          listOf("--purge-rank-maps", "--delete-archived-files"),
          unmatchedCsv,
          RANK_USER_ID,
          "plaintext",
        )
        checkPrivateStagingCleared()
        assertThat(archiveVersions("raw")).isEmpty()
        assertThat(archiveVersions("ranks")).isEmpty()
        checkLiveGenerations(current)
        assertThat(live(storage, untouchedObject).generation)
          .isEqualTo(generations.getValue(untouchedObject))
        assertThat(versions(storage, untouchedObject)).isEqualTo(preservedVersions)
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

  private fun assertOnlyLive(storage: Storage, live: Blob, oldGeneration: Long) {
    assertThat(live.generation).isNotEqualTo(oldGeneration)
    assertThat(versions(storage, live.blobId)).containsExactly(live.generation)
  }

  private fun versions(storage: Storage, id: BlobId): Set<Long> =
    ImpressionDeletionFileVerification.objectVersions(storage, id).map { it.generation }.toSet()

  private fun readRaw(
    storage: Storage,
    version: Blob,
    conf: Configuration,
    bucket: String,
    eventId: String,
  ): RawParquet {
    val local = temp.newFile()
    try {
      ImpressionDeletionFileVerification.downloadParquet(storage, version, local.toPath())
      val path = Path(local.toURI())
      val metadata = ImpressionDeletionFileVerification.encryptedParquetMetadata(path, conf)
      val eventDate = checkNotNull(metadata.keyValueMetaData["event_date"])
      val rows =
        ParquetReader.builder(GroupReadSupport(), path).withConf(conf).build().use { reader ->
          generateSequence { reader.read() }
            .map { row ->
              RawRow(
                row.getString(eventId, 0),
                row.valueOrNull(bucket),
                row.valueOrNull(RANK_USER_ID),
                row.fieldValues(excluding = setOf(bucket, RANK_USER_ID)),
              )
            }
            .toList()
        }
      return RawParquet(metadata.schema, eventDate, rows)
    } finally {
      Files.deleteIfExists(local.toPath())
    }
  }

  private data class RawParquet(
    val schema: MessageType,
    val eventDate: String,
    val rows: List<RawRow>,
  )

  private data class RawRow(
    val eventId: String,
    val referenceBucket: String?,
    val rankUserId: String?,
    val preservedFields: Map<String, List<Any>>,
  )

  private fun Group.fieldValues(excluding: Set<String> = emptySet()): Map<String, List<Any>> =
    type.fields
      .withIndex()
      .filterNot { it.value.name in excluding }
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
    private const val RANK_USER_ID = "rank_user_id"
  }
}
