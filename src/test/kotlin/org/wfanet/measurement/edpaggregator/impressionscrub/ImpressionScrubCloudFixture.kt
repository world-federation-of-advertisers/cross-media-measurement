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

import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.SpannerOptions
import com.google.cloud.spanner.Statement
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.protobuf.ByteString
import com.google.type.Date
import io.grpc.Status
import io.grpc.StatusException
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest
import java.time.Duration
import java.time.LocalDate
import java.util.Properties
import java.util.SplittableRandom
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.Logger
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.withTimeout
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.MessageTypeParser
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.Companion.CONFIG_OBJECT
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.Companion.MODEL_LINE
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.Companion.PROVIDER
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob.BlobType
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine.FailureReason
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.admitRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadFileRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineCompletedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineFailedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLinePoolAssigningRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineRankingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadRegistrationCompleteRequest
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexPublicationAttempt
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient

/**
 * Prepares a new run in the dedicated synthetic bucket and provider, using the real catalog API.
 */
internal class ImpressionScrubCloudFixture(
  private val binding: ImpressionScrubCloudFixtureBinding
) {

  /** Prepares the dedicated Terraform fixture bucket, provisioned with soft delete disabled. */
  data class SeededRun(
    val id: String,
    val scaleFiles: List<ScaleFile>,
    val controlFiles: List<RawImpressionUploadFile>,
  )

  data class ScaleFile(val index: Int, val registration: RawImpressionUploadFile)

  suspend fun seed(
    storage: Storage,
    fixture: Properties,
    directory: File,
    scaleFiles: Int = 0,
  ): SeededRun {
    require(scaleFiles == 0 || binding == ImpressionScrubCloudFixtureBinding.DEV)
    require(scaleFiles == 0 || scaleFiles in 500..20_000)
    require(fixture.getProperty("metadata-target") == binding.catalog)
    require(fixture.getProperty("secure-computation-target") == binding.controlPlane)
    val workerConfig =
      Properties().apply {
        storage.readAllBytes(BlobId.of(binding.configBucket, CONFIG_OBJECT)).inputStream().use {
          load(it)
        }
      }
    binding.verifyWorkerStorageBinding(workerConfig)
    val batchSize = if (scaleFiles == 0) "1" else "50"
    check(workerConfig.getProperty("max-files-per-batch") == batchSize) {
      "Deploy the fixture with the selected test's worker profile"
    }
    if (scaleFiles > 0) {
      check(workerConfig.getProperty("max-files-in-parallel") == "20")
      check(workerConfig.getProperty("max-finalization-files-in-parallel") == "8") {
        "Deploy the benchmark profile with eight finalization files in parallel"
      }
    }
    val bucket = checkNotNull(storage.get(binding.bucket))
    check(bucket.labels?.get("edpa-scrub-fixture") == "true")
    check(bucket.versioningEnabled() == true) { "The synthetic fixture requires Object Versioning" }

    retryVerifiedRunCleanup(storage)

    fun file(key: String) = File(requireNotNull(fixture.getProperty(key)))
    val channel =
      buildMutualTlsChannel(
        binding.catalog,
        SigningCerts.fromPemFiles(
          file("cert-file"),
          file("key-file"),
          file("metadata-cert-collection-file"),
        ),
      )
    val rawUploads = RawImpressionUploadServiceCoroutineStub(channel)
    val rawFiles = RawImpressionUploadFileServiceCoroutineStub(channel)
    val rankBlobs =
      RankIndexBlobServiceCoroutineStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
    val modelLines =
      RawImpressionUploadModelLineServiceCoroutineStub(channel)
        .withDeadlineAfter(30, TimeUnit.SECONDS)
    val runId = id()
    val selectedBucket = (runId.take(8).toLong(16) % 800_000_000L) * 5
    val rawOnlyBucket = selectedBucket + 1
    val erasedUser = "erase-$runId"
    val keptUser = "keep-$runId"
    val rawOnlyUser = "raw-only-$runId"
    fixture.setProperty("data-provider", PROVIDER)
    fixture.setProperty("reference-bucket-column", "reference_bucket")
    fixture.setProperty("event-id-column", "event_id")
    fixture.setProperty("reference-bucket", selectedBucket.toString())
    fixture.setProperty("raw-only-bucket", rawOnlyBucket.toString())
    fixture.setProperty("input-kms-key", binding.kek)
    fixture.setProperty("staging-prefix", uri("requests"))
    fixture.setProperty("private-staging-prefix", uri("private-stage"))

    val kms = GcpKmsClient().withDefaultCredentials()
    val backing = GcsStorageClient(storage, binding.bucket)
    val rankStore = RankIndexStore(backing, kms)
    val dek = rankStore.generateDek(binding.kek)
    val config =
      Configuration().apply {
        set("parquet.encryption.uniform.key", binding.kek)
        setBoolean("parquet.encryption.plaintext.footer", true)
      }
    ParquetKmsClient.register(config, ParquetEncryptionConfig(kmsProvider = { kms }))
    val schema =
      MessageTypeParser.parseMessageType(
        "message impressions { required binary event_id (STRING); required binary rank_user_id (STRING); " +
          "optional int64 reference_bucket (UINT_64); }"
      )
    val liveRows =
      listOf(
        Triple("event-to-erase", erasedUser, selectedBucket),
        Triple("event-raw-only", rawOnlyUser, rawOnlyBucket),
        Triple("event-to-keep", keptUser, selectedBucket + 2),
      )
    fun writeRaw(date: LocalDate, archived: Boolean): ByteArray {
      val version = if (archived) "archive" else "live"
      val rows =
        if (archived)
          liveRows + Triple("archive-only-$date", "archive-only-$runId", selectedBucket + 3)
        else liveRows
      return writeParquet(
        File(directory, "synthetic-$date-$version.parquet"),
        config,
        schema,
        date,
        rows.asSequence(),
      )
    }

    fun create(
      name: String,
      bytes: ByteArray,
      generation: Long? = null,
      seedPlan: ImpressionScrubFixtureRawSeeds.Plan? = null,
    ): Blob =
      storage.create(
        BlobInfo.newBuilder(BlobId.of(binding.bucket, name))
          .apply { seedPlan?.let { setMetadata(it.ownershipMetadata) } }
          .build(),
        bytes,
        if (generation == null) Storage.BlobTargetOption.doesNotExist()
        else Storage.BlobTargetOption.generationMatch(generation),
      )

    try {
      val rawSeeds = ImpressionScrubFixtureRawSeeds(storage, binding.bucket)
      recoverRawSeeds(rawSeeds, rawUploads, rawFiles)
      val controlFiles = mutableListOf<RawImpressionUploadFile>()
      for ((index, date) in DATES.withIndex()) {
        val suffix = if (index == 0) "first" else "second"
        val raw = "raw/$date/$runId.parquet"
        val seedPlan = rawSeeds.begin(raw)
        val archived = create(raw, writeRaw(date, archived = true), seedPlan = seedPlan)
        val published = create(raw, writeRaw(date, archived = false), archived.generation, seedPlan)
        val doneName = seedPlan.doneName
        val done = create(doneName, "synthetic fixture".encodeToByteArray(), seedPlan = seedPlan)
        val upload =
          rawUploads
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .createRawImpressionUpload(
              createRawImpressionUploadRequest {
                parent = PROVIDER
                requestId = id()
                rawImpressionUpload = rawImpressionUpload {
                  doneBlobUri = uri(doneName)
                  doneBlobGeneration = done.generation
                }
              }
            )
        val registration =
          rawFiles
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .createRawImpressionUploadFile(
              createRawImpressionUploadFileRequest {
                parent = upload.name
                requestId = id()
                rawImpressionUploadFile = rawImpressionUploadFile {
                  blobUri = uri(raw)
                  blobGeneration = published.generation
                  sizeBytes = published.size
                  eventDate =
                    Date.newBuilder()
                      .setYear(date.year)
                      .setMonth(date.monthValue)
                      .setDay(date.dayOfMonth)
                      .build()
                }
              }
            )
        rawUploads
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .markRawImpressionUploadRegistrationComplete(
            markRawImpressionUploadRegistrationCompleteRequest {
              name = upload.name
              etag = upload.etag
              requestId = id()
            }
          )
        rawSeeds.finish(seedPlan)
        controlFiles += registration
        fixture.setProperty("raw-impressions-" + suffix, uri(raw))
        fixture.setProperty("raw-registration-" + suffix, registration.name)

        val registeredRank =
          registerRankBlob(
            modelLines,
            rankBlobs,
            upload.name,
            rankIndexBlob {
              blobType = if (index == 0) BlobType.SNAPSHOT else BlobType.DAY_ONLY
              cmmsModelLine =
                if (index == 0) MODEL_LINE else MODEL_LINE.replace("scrub-target", "scrub-other")
              poolOffset = 700
              encryptedDek = dek
              maxEventDate =
                Date.newBuilder()
                  .setYear(date.year)
                  .setMonth(date.monthValue)
                  .setDay(date.dayOfMonth)
                  .build()
            },
            storageRoot = "gs://${binding.bucket}/ranks/$runId/$suffix",
          ) { rank, primary ->
            val checksum =
              rankStore.writeBlob(
                rank,
                dek,
                flowOf(
                  rankIndexMap {
                    poolOffset = 700
                    rankedSize = 100
                    fingerprints =
                      fingerprint(erasedUser)
                        .concat(fingerprint(keptUser))
                        .concat(fingerprint(rawOnlyUser))
                    ranks += listOf(24, 31, 43)
                    lastSeenDays = ByteString.copyFrom(byteArrayOf(0, 1, 0, 2, 0, 3))
                  }
                ),
              )
            if (primary) {
              val oldRank = checkNotNull(storage.get(BlobId.of(binding.bucket, rank)))
              create(
                rank,
                storage.readAllBytes(oldRank.blobId, Storage.BlobSourceOption.generationMatch()),
                oldRank.generation,
              )
            }
            checksum
          }
        fixture.setProperty("rank-registration-$suffix", registeredRank.name)
        fixture.setProperty("rank-object-$suffix", uri(registeredRank.blobUri))
      }
      val control = "controls/$runId"
      val firstControl = create(control, "archived synthetic control".encodeToByteArray())
      create(control, "live synthetic control".encodeToByteArray(), firstControl.generation)
      fixture.setProperty("unrelated-object", uri(control))
      val load =
        if (scaleFiles == 0) emptyList()
        else
          seedScale(
            storage,
            rawSeeds,
            directory,
            runId,
            config,
            schema,
            erasedUser,
            selectedBucket,
            scaleFiles,
            rawUploads,
            rawFiles,
          )
      println("Prepared synthetic impression scrub fixture run $runId")
      return SeededRun(runId, load, controlFiles)
    } finally {
      channel.shutdownNow()
    }
  }

  private fun writeParquet(
    parquet: File,
    config: Configuration,
    schema: MessageType,
    date: LocalDate,
    rows: Sequence<Triple<String, String, Long>>,
  ): ByteArray {
    val groups = SimpleGroupFactory(schema)
    try {
      ExampleParquetWriter.builder(Path(parquet.toURI()))
        .withType(schema)
        .withConf(Configuration(config))
        .withExtraMetaData(mapOf("event_date" to date.toString()))
        .build()
        .use { writer ->
          for ((eventId, userId, bucket) in rows) {
            writer.write(
              groups
                .newGroup()
                .append("event_id", eventId)
                .append("rank_user_id", userId)
                .append("reference_bucket", bucket)
            )
          }
        }
      return parquet.readBytes()
    } finally {
      Files.deleteIfExists(parquet.toPath())
    }
  }

  private suspend fun seedScale(
    storage: Storage,
    rawSeeds: ImpressionScrubFixtureRawSeeds,
    directory: File,
    runId: String,
    config: Configuration,
    schema: MessageType,
    erasedUser: String,
    selectedBucket: Long,
    fileCount: Int,
    uploads: RawImpressionUploadServiceCoroutineStub,
    files: RawImpressionUploadFileServiceCoroutineStub,
  ): List<ScaleFile> {
    val bytesWritten = AtomicLong()
    val writers = Dispatchers.IO.limitedParallelism(4)
    val date = SCALE_DATE
    val eventDate =
      Date.newBuilder().setYear(date.year).setMonth(date.monthValue).setDay(date.dayOfMonth).build()
    return buildList {
      for ((chunk, indexes) in
        (0 until fileCount).chunked(ImpressionScrubFixtureRawSeeds.SCALE_BATCH_SIZE).withIndex()) {
        val seedPlan = rawSeeds.beginScale(runId, chunk, indexes.size)
        val objects = coroutineScope {
          indexes
            .zip(seedPlan.rawNames)
            .map { (index, name) ->
              async(writers) {
                val random = SplittableRandom(index.toLong())
                val matches = scaleMatches(index)
                val rows = sequence {
                  for (row in 0 until SCALE_ROWS) {
                    val id = random.nextLong().toULong().toString(16)
                    yield(
                      if (row < matches) Triple("$index-$row", erasedUser, selectedBucket)
                      else Triple("$index-$row", "keep-$id", random.nextLong(4_000_000_000L))
                    )
                  }
                }
                val bytes =
                  writeParquet(File(directory, "load-$index.parquet"), config, schema, date, rows)
                check(bytesWritten.addAndGet(bytes.size.toLong()) <= 500L * 1024 * 1024 * 1024) {
                  "The synthetic run reached its 500 GiB input limit"
                }
                storage.create(
                  BlobInfo.newBuilder(binding.bucket, name)
                    .setMetadata(seedPlan.ownershipMetadata)
                    .build(),
                  bytes,
                  Storage.BlobTargetOption.doesNotExist(),
                )
              }
            }
            .awaitAll()
        }
        val done =
          storage.create(
            BlobInfo.newBuilder(binding.bucket, seedPlan.doneName)
              .setMetadata(seedPlan.ownershipMetadata)
              .build(),
            byteArrayOf(),
            Storage.BlobTargetOption.doesNotExist(),
          )
        val upload =
          uploads
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .createRawImpressionUpload(
              createRawImpressionUploadRequest {
                parent = PROVIDER
                requestId = id()
                rawImpressionUpload = rawImpressionUpload {
                  doneBlobUri = uri(done.name)
                  doneBlobGeneration = done.generation
                }
              }
            )
        val response =
          files
            .withDeadlineAfter(30, TimeUnit.SECONDS)
            .batchCreateRawImpressionUploadFiles(
              batchCreateRawImpressionUploadFilesRequest {
                parent = upload.name
                for (blob in objects) {
                  requests += createRawImpressionUploadFileRequest {
                    parent = upload.name
                    requestId = id()
                    rawImpressionUploadFile = rawImpressionUploadFile {
                      blobUri = uri(blob.name)
                      blobGeneration = blob.generation
                      sizeBytes = blob.size
                      this.eventDate = eventDate
                    }
                  }
                }
              }
            )
        uploads
          .withDeadlineAfter(30, TimeUnit.SECONDS)
          .markRawImpressionUploadRegistrationComplete(
            markRawImpressionUploadRegistrationCompleteRequest {
              name = upload.name
              etag = upload.etag
              requestId = id()
            }
          )
        rawSeeds.finish(seedPlan)
        val registered = response.rawImpressionUploadFilesList.associateBy { it.blobUri }
        addAll(
          indexes.zip(objects).map { (index, blob) ->
            ScaleFile(index, registered.getValue(uri(blob.name)))
          }
        )
        println("Seeded ${size}/$fileCount benchmark files, ${bytesWritten.get()} bytes")
      }
    }
  }

  /** Retire this run only after every deletion and assertion succeeded. */
  fun cleanupVerifiedRun(storage: Storage, runId: String) {
    val marker =
      storage.create(
        BlobInfo.newBuilder(binding.bucket, "$CLEANUP_PREFIX$runId").build(),
        byteArrayOf(),
        Storage.BlobTargetOption.doesNotExist(),
      )
    cleanup(storage, marker)
  }

  private fun retryVerifiedRunCleanup(storage: Storage) {
    storage
      .list(binding.bucket, Storage.BlobListOption.prefix(CLEANUP_PREFIX))
      .iterateAll()
      .forEach { cleanup(storage, it) }
  }

  private fun cleanup(storage: Storage, marker: Blob) {
    val runId = marker.name.removePrefix(CLEANUP_PREFIX)
    check(marker.bucket == binding.bucket && runId == UUID.fromString(runId).toString())
    val doneNames = DATES.map { "fixture-done/$it/$runId" }
    // Sealed manifests cannot be deleted through the file API. As in the EDPA cloud test,
    // remove only the test's parent uploads, cascading to their file and rank registrations.
    SpannerOptions.newBuilder().setProjectId(binding.project).build().service.use { spanner ->
      val database =
        spanner.getDatabaseClient(
          DatabaseId.of(binding.project, binding.spannerInstance, "edp-aggregator")
        )
      // Attempts are not children of the upload. Remove only this run's attempts before its
      // uploads.
      database.executePartitionedUpdate(
        Statement.newBuilder(
            "DELETE FROM RankIndexPublicationAttempt " +
              "WHERE DataProviderResourceId = @provider AND StorageBucket = @bucket AND " +
              "STARTS_WITH(StoragePrefix, @rankPrefix)"
          )
          .bind("provider")
          .to(PROVIDER.substringAfter('/'))
          .bind("bucket")
          .to(binding.bucket)
          .bind("rankPrefix")
          .to("ranks/$runId/")
          .build()
      )
      database.executePartitionedUpdate(
        Statement.newBuilder(
            "DELETE FROM RawImpressionUpload " +
              "WHERE DataProviderResourceId = @provider AND " +
              "(DoneBlobUri IN UNNEST(@doneUris) OR STARTS_WITH(DoneBlobUri, @scaleDonePrefix))"
          )
          .bind("provider")
          .to(PROVIDER.substringAfter('/'))
          .bind("doneUris")
          .toStringArray(doneNames.map(::uri))
          .bind("scaleDonePrefix")
          .to(uri("fixture-done/scale/$runId/"))
          .build()
      )
    }
    val exactNames =
      (doneNames + DATES.map { "raw/$it/$runId.parquet" } + "controls/$runId").toSet()
    val prefixes =
      setOf("ranks/$runId/", "raw/$SCALE_DATE/scale/$runId/", "fixture-done/scale/$runId/")
    for (prefix in exactNames + prefixes) {
      val blobs =
        storage
          .list(
            binding.bucket,
            Storage.BlobListOption.prefix(prefix),
            Storage.BlobListOption.versions(true),
          )
          .iterateAll()
      for (blob in blobs) {
        if (blob.name == prefix || prefix in prefixes) {
          storage.delete(blob.blobId, Storage.BlobSourceOption.generationMatch(blob.generation))
        }
      }
    }
    storage.delete(marker.blobId, Storage.BlobSourceOption.generationMatch(marker.generation))
  }

  private suspend fun recoverRawSeeds(
    rawSeeds: ImpressionScrubFixtureRawSeeds,
    uploads: RawImpressionUploadServiceCoroutineStub,
    files: RawImpressionUploadFileServiceCoroutineStub,
  ) {
    val plans = rawSeeds.pending()
    val uploadsByProvider =
      buildList<RawImpressionUpload> {
        var token = ""
        do {
          val page =
            uploads
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .listRawImpressionUploads(
                listRawImpressionUploadsRequest {
                  parent = PROVIDER
                  pageSize = 100
                  pageToken = token
                }
              )
          addAll(page.rawImpressionUploadsList)
          token = page.nextPageToken
        } while (token.isNotEmpty())
      }
    val plansByDone = plans.associateBy { it.doneUri }
    val incomplete = uploadsByProvider.filterNot { it.registrationComplete }
    for (upload in incomplete) {
      val plan =
        checkNotNull(plansByDone[upload.doneBlobUri]) {
          "Incomplete synthetic upload has no seed record: " + upload.name
        }
      rawSeeds.requireOwnedDone(plan, upload.doneBlobGeneration)
    }

    suspend fun registeredVersions(): Map<String, Set<Long>> {
      val pins = mutableMapOf<String, MutableSet<Long>>()
      for (upload in uploadsByProvider) {
        var token = ""
        do {
          val page =
            files
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .listRawImpressionUploadFiles(
                listRawImpressionUploadFilesRequest {
                  parent = upload.name
                  pageSize = 100
                  pageToken = token
                  showDeleted = true
                }
              )
          for (file in page.rawImpressionUploadFilesList) {
            pins.getOrPut(file.blobUri) { mutableSetOf() }.add(file.blobGeneration)
          }
          token = page.nextPageToken
        } while (token.isNotEmpty())
      }
      return pins
    }

    val cleanup = rawSeeds.inspect(plans, registeredVersions())
    for (upload in incomplete) {
      // A sealed upload cannot accept a late file registration. The catalog
      // is read again after sealing, before any GCS versions are removed.
      uploads
        .withDeadlineAfter(30, TimeUnit.SECONDS)
        .markRawImpressionUploadRegistrationComplete(
          markRawImpressionUploadRegistrationCompleteRequest {
            name = upload.name
            etag = upload.etag
            requestId = id()
          }
        )
    }
    rawSeeds.apply(
      if (incomplete.isEmpty()) cleanup else rawSeeds.inspect(plans, registeredVersions())
    )
  }

  private suspend fun registerRankBlob(
    modelLines: RawImpressionUploadModelLineServiceCoroutineStub,
    rankBlobs: RankIndexBlobServiceCoroutineStub,
    uploadName: String,
    blob: RankIndexBlob,
    storageRoot: String,
    write: suspend (String, Boolean) -> ByteString,
  ): RankIndexBlob {
    var line =
      modelLines.createRawImpressionUploadModelLine(
        createRawImpressionUploadModelLineRequest {
          parent = uploadName
          requestId = id()
          rawImpressionUploadModelLine = rawImpressionUploadModelLine {
            cmmsModelLine = blob.cmmsModelLine
          }
        }
      )
    try {
      line =
        modelLines.markRawImpressionUploadModelLinePoolAssigning(
          markRawImpressionUploadModelLinePoolAssigningRequest {
            name = line.name
            etag = line.etag
            requestId = id()
          }
        )
      line =
        modelLines.markRawImpressionUploadModelLineRanking(
          markRawImpressionUploadModelLineRankingRequest {
            name = line.name
            etag = line.etag
            requestId = id()
          }
        )
      val attempt =
        rankBlobs.createRankIndexPublicationAttempt(
          createRankIndexPublicationAttemptRequest {
            parent = uploadName
            requestId = id()
            rankIndexPublicationAttempt = rankIndexPublicationAttempt {
              cmmsModelLine = blob.cmmsModelLine
              poolOffset = blob.poolOffset
              this.storageRoot = storageRoot
            }
          }
        )
      rankBlobs.admitRankIndexPublicationAttempt(
        admitRankIndexPublicationAttemptRequest {
          name = attempt.name
          requestId = id()
        }
      )
      val items =
        listOf(BlobType.SNAPSHOT to attempt.snapshotUri, BlobType.DAY_ONLY to attempt.dayOnlyUri)
          .map { (type, uri) ->
            val key = uri.removePrefix("gs://").substringAfter("/")
            val checksum = write(key, type == blob.blobType)
            createRankIndexBlobRequest {
              requestId = id()
              rankIndexBlob =
                blob.copy {
                  blobType = type
                  blobUri = key
                  blobChecksum = checksum
                }
            }
          }
      val registered =
        rankBlobs
          .batchCreateRankIndexBlobs(
            batchCreateRankIndexBlobsRequest {
              parent = uploadName
              publicationAttempt = attempt.name
              requests.addAll(items)
            }
          )
          .rankIndexBlobsList
          .single { it.blobType == blob.blobType }
      line =
        modelLines.markRawImpressionUploadModelLineLabeling(
          markRawImpressionUploadModelLineLabelingRequest {
            name = line.name
            etag = line.etag
            requestId = id()
          }
        )
      modelLines.markRawImpressionUploadModelLineCompleted(
        markRawImpressionUploadModelLineCompletedRequest {
          name = line.name
          etag = line.etag
          requestId = id()
        }
      )
      return registered
    } catch (e: Exception) {
      // Do not leave a synthetic ranking job active and block the provider fence on the next run.
      try {
        modelLines.markRawImpressionUploadModelLineFailed(
          markRawImpressionUploadModelLineFailedRequest {
            name = line.name
            etag = line.etag
            requestId = id()
            failureReason = FailureReason.PROCESSING_FAILURE
            errorMessage = "Synthetic rank fixture setup failed"
          }
        )
      } catch (cleanupFailure: Exception) {
        e.addSuppressed(cleanupFailure)
      }
      throw e
    }
  }

  private fun fingerprint(id: String) =
    ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(id.encodeToByteArray()), 0, 12)

  private fun id() = UUID.randomUUID().toString()

  private fun uri(name: String) = "gs://${binding.bucket}/$name"

  companion object {
    private val DATES = listOf(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 1, 2))
    private val SCALE_DATE = LocalDate.parse(ImpressionScrubFixtureRawSeeds.SCALE_DATE)
    const val SCALE_ROWS = 100_000

    fun scaleMatches(index: Int): Int =
      when (index % 10) {
        in 0..5 -> 0
        in 6..8 -> 1
        else -> 25
      }

    private const val CLEANUP_PREFIX = "fixture-verified-cleanups/"
    private val logger = Logger.getLogger(ImpressionScrubCloudFixture::class.java.name)

    /** Polls a read-only RPC for a result while bounding both retries and normal waits. */
    suspend fun <T : Any> pollCloudFixture(timeout: Duration, read: suspend () -> T?): T =
      withTimeout(timeout.toMillis()) {
        var result: T?
        do {
          result =
            try {
              read()
            } catch (e: StatusException) {
              if (
                e.status.code != Status.Code.DEADLINE_EXCEEDED &&
                  e.status.code != Status.Code.UNAVAILABLE
              ) {
                throw e
              }
              logger.warning("Retrying synthetic deletion status read after ${e.status.code}")
              null
            }
          if (result == null) delay(5_000)
        } while (result == null)
        result
      }
  }
}
