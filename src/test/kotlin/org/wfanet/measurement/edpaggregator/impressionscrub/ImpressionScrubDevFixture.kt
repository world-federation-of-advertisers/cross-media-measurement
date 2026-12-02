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
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.crypto.tink.integration.gcpkms.GcpKmsClient
import com.google.protobuf.ByteString
import com.google.protobuf.Timestamp
import com.google.type.Date
import com.google.type.Interval
import java.io.File
import java.security.MessageDigest
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.flow.flowOf
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.schema.MessageTypeParser
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.BUCKET
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.CATALOG
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.CONFIG_BUCKET
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.CONFIG_OBJECT
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.CONTROL_PLANE
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.KEK
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.MODEL_LINE
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubCloudFixtureBinding.PROVIDER
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob.BlobType
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine.FailureReason
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.acquireDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.createImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadFileRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.labeledImpression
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
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.releaseDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.gcloud.gcs.GcsStorageClient
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetKmsClient

/** Prepares a new run in the dedicated dev bucket and provider, using the real catalog API. */
internal object ImpressionScrubDevFixture {

  /**
   * Prepares the dedicated Terraform fixture bucket, provisioned with soft delete disabled.
   *
   * Its identity is returned for cloud assertions that cannot list soft-deleted versions on a
   * bucket created with soft delete disabled.
   */
  suspend fun seed(storage: Storage, fixture: Properties, directory: File): String {
    require(fixture.getProperty("metadata-target") == CATALOG)
    require(fixture.getProperty("secure-computation-target") == CONTROL_PLANE)
    val workerConfig =
      Properties().apply {
        storage.readAllBytes(BlobId.of(CONFIG_BUCKET, CONFIG_OBJECT)).inputStream().use { load(it) }
      }
    ImpressionScrubCloudFixtureBinding.verifyWorkerStorageBinding(workerConfig)
    val bucket = checkNotNull(storage.get(BUCKET))
    check(bucket.labels?.get("edpa-scrub-fixture") == "true")
    check(
      bucket.versioningEnabled() == true &&
        bucket.softDeletePolicy?.retentionDuration == Duration.ZERO
    )

    fun file(key: String) = File(requireNotNull(fixture.getProperty(key)))
    val channel =
      buildMutualTlsChannel(
        CATALOG,
        SigningCerts.fromPemFiles(
          file("cert-file"),
          file("key-file"),
          file("metadata-cert-collection-file"),
        ),
      )
    val rawUploads =
      RawImpressionUploadServiceCoroutineStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
    val rawFiles =
      RawImpressionUploadFileServiceCoroutineStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
    val metadata =
      ImpressionMetadataServiceCoroutineStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
    val leases =
      DataAvailabilitySyncLeaseServiceCoroutineStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
    val rankBlobs =
      RankIndexBlobServiceCoroutineStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
    val modelLines =
      RawImpressionUploadModelLineServiceCoroutineStub(channel)
        .withDeadlineAfter(30, TimeUnit.SECONDS)
    val runId = id()
    val selectedVid = (UUID.fromString(runId).mostSignificantBits and Long.MAX_VALUE) / 2 + 1
    val selectedBucket = "test-" + runId
    fixture.setProperty("data-provider", PROVIDER)
    fixture.setProperty("model-line", MODEL_LINE)
    fixture.setProperty("reference-bucket-column", "reference_bucket")
    fixture.setProperty("event-id-column", "event_id")
    fixture.setProperty("reference-bucket", selectedBucket)
    fixture.setProperty("raw-only-bucket", "different-bucket")
    fixture.setProperty("input-kms-key", KEK)
    fixture.setProperty("staging-prefix", uri("requests"))
    fixture.setProperty("archive-prefix", uri("archive"))
    fixture.setProperty("private-staging-prefix", uri("private-stage"))

    val kms = GcpKmsClient().withDefaultCredentials()
    val backing = GcsStorageClient(storage, BUCKET)
    val rankStore = RankIndexStore(backing, kms)
    val dek = rankStore.generateDek(KEK)
    val config =
      Configuration().apply {
        set("parquet.encryption.uniform.key", KEK)
        setBoolean("parquet.encryption.plaintext.footer", true)
      }
    ParquetKmsClient.register(config, ParquetEncryptionConfig(kmsProvider = { kms }))
    val schema =
      MessageTypeParser.parseMessageType(
        "message impressions { required binary event_id (STRING); optional binary reference_bucket (STRING); }"
      )
    val groups = SimpleGroupFactory(schema)
    val parquet = File(directory, "synthetic.parquet")
    ExampleParquetWriter.builder(Path(parquet.toURI()))
      .withType(schema)
      .withConf(config)
      .build()
      .use {
        it.write(
          groups
            .newGroup()
            .append("event_id", "erase-me")
            .append("reference_bucket", selectedBucket)
        )
        it.write(
          groups
            .newGroup()
            .append("event_id", "keep-me")
            .append("reference_bucket", "different-bucket")
        )
      }
    val parquetBytes = parquet.readBytes()
    fun create(
      name: String,
      bytes: ByteArray,
      generation: Long? = null,
      seedPlan: ImpressionScrubFixtureRawSeeds.Plan? = null,
    ): Blob =
      storage.create(
        BlobInfo.newBuilder(BlobId.of(BUCKET, name))
          .apply { seedPlan?.let { setMetadata(it.ownershipMetadata) } }
          .build(),
        bytes,
        if (generation == null) Storage.BlobTargetOption.doesNotExist()
        else Storage.BlobTargetOption.generationMatch(generation),
      )

    suspend fun recordIo(name: String): Blob {
      val impressions =
        flowOf(
          labeledImpression { vid = selectedVid }.toByteString(),
          labeledImpression { vid = selectedVid + 1 }.toByteString(),
        )
      EncryptedStorage.buildEncryptedMesosStorageClient(backing, kms, KEK, dek)
        .writeBlob(name, impressions)
      val live = checkNotNull(storage.get(BlobId.of(BUCKET, name)))
      val bytes = storage.readAllBytes(live.blobId, Storage.BlobSourceOption.generationMatch())
      return create(name, bytes, live.generation)
    }

    try {
      val rawSeeds = ImpressionScrubFixtureRawSeeds(storage)
      recoverRawSeeds(rawSeeds, rawUploads, rawFiles)
      for ((day, suffix) in listOf(1 to "first", 2 to "second")) {
        val date = LocalDate.of(2026, 1, day)
        val raw = "raw/$date/$runId.parquet"
        val seedPlan = rawSeeds.begin(raw)
        val archived = create(raw, parquetBytes, seedPlan = seedPlan)
        val published = create(raw, parquetBytes, archived.generation, seedPlan)
        val doneName = seedPlan.doneName
        val done = create(doneName, "synthetic fixture".encodeToByteArray(), seedPlan = seedPlan)
        val upload =
          rawUploads.createRawImpressionUpload(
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
          rawFiles.createRawImpressionUploadFile(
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
        rawUploads.markRawImpressionUploadRegistrationComplete(
          markRawImpressionUploadRegistrationCompleteRequest {
            name = upload.name
            etag = upload.etag
            requestId = id()
          }
        )
        rawSeeds.finish(seedPlan)
        fixture.setProperty("raw-impressions-" + suffix, uri(raw))
        fixture.setProperty("raw-registration-" + suffix, registration.name)

        val rank = "ranks/$runId/$suffix"
        val checksum =
          rankStore.writeBlob(
            rank,
            dek,
            flowOf(
              rankIndexMap {
                poolOffset = 700
                rankedSize = 100
                fingerprints = fingerprint("erase-me").concat(fingerprint("keep-me"))
                ranks += listOf(24, 31)
                lastSeenDays = ByteString.copyFrom(byteArrayOf(0, 1, 0, 2))
              }
            ),
          )
        val oldRank = checkNotNull(storage.get(BlobId.of(BUCKET, rank)))
        create(
          rank,
          storage.readAllBytes(oldRank.blobId, Storage.BlobSourceOption.generationMatch()),
          oldRank.generation,
        )
        val registeredRank =
          registerRankBlob(
            modelLines,
            rankBlobs,
            upload.name,
            rankIndexBlob {
              blobType = if (day == 1) BlobType.SNAPSHOT else BlobType.DAY_ONLY
              cmmsModelLine =
                if (day == 1) MODEL_LINE else MODEL_LINE.replace("scrub-target", "scrub-other")
              poolOffset = 700
              blobUri = rank
              blobChecksum = checksum
              encryptedDek = dek
              maxEventDate =
                Date.newBuilder()
                  .setYear(date.year)
                  .setMonth(date.monthValue)
                  .setDay(date.dayOfMonth)
                  .build()
            },
          )
        fixture.setProperty("rank-registration-$suffix", registeredRank.name)
        fixture.setProperty("rank-object-$suffix", uri(rank))

        val payload = "labeled/model-line/scrub-target/$date/" + hashName()
        val labeled = recordIo(payload)
        val sidecar = "$payload.metadata.binpb"
        val details = blobDetails {
          blobUri = uri(payload)
          modelLine = MODEL_LINE
          encryptedDek = dek
        }
        val sidecarVersion = create(sidecar, details.toByteArray())
        val lease =
          leases.acquireDataAvailabilitySyncLease(
            acquireDataAvailabilitySyncLeaseRequest {
              name = "$PROVIDER/dataAvailabilitySyncLeases/" + id()
              requestId = id()
            }
          )
        try {
          val entry =
            metadata.createImpressionMetadata(
              createImpressionMetadataRequest {
                parent = PROVIDER
                requestId = id()
                dataAvailabilitySyncLease = lease.name
                impressionMetadata = impressionMetadata {
                  blobUri = uri(sidecar)
                  blobTypeUrl =
                    "type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.BlobDetails"
                  modelLine = MODEL_LINE
                  eventGroupReferenceId = "synthetic-fixture"
                  interval =
                    Interval.newBuilder()
                      .setStartTime(date.timestamp())
                      .setEndTime(date.plusDays(1).timestamp())
                      .build()
                  metadataBlobGeneration = sidecarVersion.generation
                  impressionsBlobGeneration = labeled.generation
                }
              }
            )
          fixture.setProperty("impression-metadata-" + suffix, entry.name)
        } finally {
          leases.releaseDataAvailabilitySyncLease(
            releaseDataAvailabilitySyncLeaseRequest {
              name = lease.name
              etag = lease.etag
              requestId = id()
            }
          )
        }
        fixture.setProperty("labeled-sidecar-" + suffix, uri(sidecar))
      }
      val other = "labeled/model-line/scrub-other/2026-01-01/" + hashName()
      recordIo(other)
      fixture.setProperty("other-model-impressions", uri(other))
      val rank = "ranks/$runId"
      val firstRank = create(rank, "synthetic rank".encodeToByteArray())
      create(rank, "synthetic rank".encodeToByteArray(), firstRank.generation)
      fixture.setProperty("vid-rank-object", uri(rank))
      println("Prepared synthetic impression scrub fixture run $runId")
    } finally {
      channel.shutdownNow()
    }
    return BUCKET
  }

  private suspend fun recoverRawSeeds(
    rawSeeds: ImpressionScrubFixtureRawSeeds,
    uploads: RawImpressionUploadServiceCoroutineStub,
    files: RawImpressionUploadFileServiceCoroutineStub,
  ) {
    val plans = rawSeeds.pending()
    val uploadsByProvider = buildList<RawImpressionUpload> {
      var token = ""
      do {
        val page =
          uploads.listRawImpressionUploads(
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
      val plan = checkNotNull(plansByDone[upload.doneBlobUri]) {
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
            files.listRawImpressionUploadFiles(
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
      uploads.markRawImpressionUploadRegistrationComplete(
        markRawImpressionUploadRegistrationCompleteRequest {
          name = upload.name
          etag = upload.etag
          requestId = id()
        }
      )
    }
    rawSeeds.apply(if (incomplete.isEmpty()) cleanup else rawSeeds.inspect(plans, registeredVersions()))
  }

  private suspend fun registerRankBlob(
    modelLines: RawImpressionUploadModelLineServiceCoroutineStub,
    rankBlobs: RankIndexBlobServiceCoroutineStub,
    uploadName: String,
    blob: RankIndexBlob,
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
      val registered =
        rankBlobs.createRankIndexBlob(
          createRankIndexBlobRequest {
            parent = uploadName
            requestId = id()
            rankIndexBlob = blob
          }
        )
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

  private fun hashName() = (id() + id()).replace("-", "")

  private fun uri(name: String) = "gs://$BUCKET/$name"

  private fun LocalDate.timestamp(): Timestamp =
    Timestamp.newBuilder().setSeconds(atStartOfDay().toEpochSecond(ZoneOffset.UTC)).build()
}
