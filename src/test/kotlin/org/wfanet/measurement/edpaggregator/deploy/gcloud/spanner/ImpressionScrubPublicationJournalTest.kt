// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.cloud.ByteArray as CloudByteArray
import com.google.cloud.Date
import com.google.cloud.Timestamp
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.testing.GrpcCleanupRule
import java.util.UUID
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Failure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.ObjectVersion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Publication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.PublicationFailure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Rank
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Raw
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.RelocatedRaw
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadFileByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.impressionscrub.GrpcImpressionScrubPublicationStore
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubAttempt
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubRequest
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubScope
import org.wfanet.measurement.edpaggregator.impressionscrub.ScrubObjectVersion
import org.wfanet.measurement.edpaggregator.service.v1alpha.Services
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubPublicationServiceGrpcKt.ImpressionScrubPublicationServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.gcloud.spanner.insertMutation
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubOperation
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublication as PublicationProto
import org.wfanet.measurement.internal.edpaggregator.ImpressionScrubPublicationKt.rank
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.acquireRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.advanceRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.batchCreateRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.createRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.encryptedDek
import org.wfanet.measurement.internal.edpaggregator.prepareImpressionScrubPublicationRequest
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadFile
import org.wfanet.measurement.internal.edpaggregator.releaseRawImpressionUploadEvictionFenceRequest

class ImpressionScrubPublicationJournalTest {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(emulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  @get:Rule val grpcCleanup = GrpcCleanupRule()

  private val database
    get() = spannerDatabase.databaseClient

  private val operation = UUID.randomUUID().toString()

  @Test
  fun `worker releases the provider fence once through the real service`() = runBlocking {
    val uploadService = SpannerRawImpressionUploadService(database)
    val serverName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(uploadService)
        .build()
        .start()
    )
    val channel =
      grpcCleanup.register(InProcessChannelBuilder.forName(serverName).directExecutor().build())
    val publicServerName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(publicServerName)
        .directExecutor()
        .addService(Services.build(channel).rawImpressionUpload)
        .build()
        .start()
    )
    val publicChannel =
      grpcCleanup.register(
        InProcessChannelBuilder.forName(publicServerName).directExecutor().build()
      )
    val store =
      GrpcImpressionScrubPublicationStore(
        ImpressionScrubPublicationServiceCoroutineStub(publicChannel),
        RawImpressionUploadServiceCoroutineStub(publicChannel),
      ) {
        object : GrpcImpressionScrubPublicationStore.Inventory {
          override val eventIdColumns = setOf("event_id")

          override fun admitsPublication(original: ScrubObjectVersion, staged: ScrubObjectVersion) =
            error("No publications expected")

          override suspend fun exactSizeBytes(published: ScrubObjectVersion) =
            error("No files expected")
        }
      }
    suspend fun readFence() =
      database.readOnlyTransaction().use { it.getVidLabelingEvictionFence(PROVIDER) }
    val request =
      ImpressionScrubRequest(
        ImpressionScrubScope.ReferenceBuckets("dataProviders/$PROVIDER", "reference_bucket", false),
        ScrubObjectVersion("gs://test/ids.csv", 1L),
        InputFormat.PLAINTEXT,
      )
    store.withFencedScope(request, ImpressionScrubAttempt(request, 1)) {
      assertThat(readFence()?.state)
        .isEqualTo(VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
    }
    assertThat(readFence()).isNull()

    assertFailsWith<IllegalStateException> {
      store.withFencedScope(
        request,
        ImpressionScrubAttempt(request, 2),
        releaseOnSuccess = { error("Checkpoint failed") },
      ) {}
    }
    assertThat(readFence()).isNull()

    store.withFencedScope(
      request,
      ImpressionScrubAttempt(request, 3),
      releaseOnSuccess = {
        val fence = checkNotNull(readFence())
        uploadService.releaseRawImpressionUploadEvictionFence(
          releaseRawImpressionUploadEvictionFenceRequest {
            dataProviderResourceId = PROVIDER
            evictionOperationId = fence.evictionOperationId
            requestId = UUID.randomUUID().toString()
            etag = fence.etag
          }
        )
        uploadService.acquireRawImpressionUploadEvictionFence(
          acquireRawImpressionUploadEvictionFenceRequest {
            dataProviderResourceId = PROVIDER
            evictionOperationId = operation
            requestId = UUID.randomUUID().toString()
            state = VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
          }
        )
      },
    ) {}
    assertThat(readFence()?.evictionOperationId).isEqualTo(operation)
  }

  @Test
  fun `retry takes over a pending publication and rejects delayed calls from the old owner`() =
    runBlocking {
      database.write(listOf(rawUpload(), rawFile(id = 4L, uri = RAW_URI, generation = 7L)))
      val service = SpannerRawImpressionUploadService(database)
      val journal = ImpressionScrubPublicationJournal(database)
      fun acquire(number: Int) = acquireRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER
        evictionOperationId = operation
        requestId = UUID.randomUUID().toString()
        state = VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
        workItemAttemptNumber = number
      }
      fun release(fenceEtag: String) = releaseRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER
        evictionOperationId = operation
        requestId = UUID.randomUUID().toString()
        etag = fenceEtag
      }
      suspend fun rejected(block: suspend () -> Unit) {
        val failure = assertFailsWith<StatusRuntimeException> { block() }
        assertThat(failure.status.code).isEqualTo(Status.Code.ABORTED)
      }

      val first = acquire(1)
      val initial = service.acquireRawImpressionUploadEvictionFence(first)
      val advance = advanceRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER
        evictionOperationId = operation
        requestId = UUID.randomUUID().toString()
        state = VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
        etag = initial.etag
      }
      val oldEtag = service.advanceRawImpressionUploadEvictionFence(advance).etag
      val publication = Publication(ObjectVersion(RAW_URI, 7L), STAGED, Raw)
      val token = journal.prepare(PROVIDER, operation, oldEtag, publication)

      val retry = acquire(2)
      val owner = service.acquireRawImpressionUploadEvictionFence(retry)
      assertThat(owner.etag).isNotEqualTo(oldEtag)
      assertThat(owner.newlyAcquired).isFalse()
      assertThat(service.acquireRawImpressionUploadEvictionFence(retry)).isEqualTo(owner)
      assertThat(journal.pending(PROVIDER, operation, owner.etag)).containsExactly(publication)

      rejected { service.acquireRawImpressionUploadEvictionFence(first) }
      rejected { service.acquireRawImpressionUploadEvictionFence(acquire(1)) }
      rejected { service.advanceRawImpressionUploadEvictionFence(advance) }

      val stalePrepare =
        assertFailsWith<PublicationFailure> {
          journal.prepare(PROVIDER, operation, oldEtag, publication)
        }
      assertThat(stalePrepare.reason).isEqualTo(Failure.FENCE_ETAG_MISMATCH)
      val staleLookup =
        assertFailsWith<PublicationFailure> { journal.pending(PROVIDER, operation, oldEtag) }
      assertThat(staleLookup.reason).isEqualTo(Failure.FENCE_ETAG_MISMATCH)
      val staleCommit =
        assertFailsWith<PublicationFailure> {
          journal.commit(PROVIDER, operation, oldEtag, token, 14L, 67L)
        }
      assertThat(staleCommit.reason).isEqualTo(Failure.FENCE_ETAG_MISMATCH)

      journal.commit(PROVIDER, operation, owner.etag, token, 14L, 67L)
      assertThat(journal.pending(PROVIDER, operation, owner.etag)).isEmpty()
      rejected { service.releaseRawImpressionUploadEvictionFence(release(oldEtag)) }
      assertThat(
          database.readOnlyTransaction().use { it.getVidLabelingEvictionFence(PROVIDER) }?.etag
        )
        .isEqualTo(owner.etag)
      service.releaseRawImpressionUploadEvictionFence(release(owner.etag))
      rejected { service.acquireRawImpressionUploadEvictionFence(first) }
      rejected { service.acquireRawImpressionUploadEvictionFence(retry) }
      assertThat(service.acquireRawImpressionUploadEvictionFence(acquire(3)).newlyAcquired).isTrue()
    }

  @Test
  fun `different raw names can be pending and are recovered before releasing the fence`() =
    runBlocking<Unit> {
      seedFence()
      val peerUri = "gs://data/raw/peer.parquet"
      database.write(
        listOf(
          rawUpload(),
          rawUpload(id = 2L, resourceId = "other-upload", doneUri = "gs://data/raw/other-done"),
          rawFile(id = 4L, uri = RAW_URI, generation = 7L),
          rawFile(id = 5L, uri = RAW_URI, generation = 8L, uploadId = 2L),
          rawFile(id = 6L, uri = peerUri, generation = 9L),
        )
      )
      val first = Publication(ObjectVersion(RAW_URI, 7L), STAGED, Raw)
      val peer =
        Publication(ObjectVersion(peerUri, 9L), STAGED.copy(uri = STAGED.uri + "-peer"), Raw)
      val journal = ImpressionScrubPublicationJournal(database)
      val firstToken = journal.prepare(PROVIDER, operation, ETAG, first)
      val peerToken = journal.prepare(PROVIDER, operation, ETAG, peer)
      assertThat(
          assertFailsWith<PublicationFailure> {
              journal.prepare(
                PROVIDER,
                operation,
                ETAG,
                first.copy(original = first.original.copy(generation = 8L)),
              )
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_PENDING)
      val tokens = mapOf(first to firstToken, peer to peerToken)
      val resumed = ImpressionScrubPublicationJournal(database)
      val next = resumed.pending(PROVIDER, operation, ETAG).single()
      resumed.commit(PROVIDER, operation, ETAG, tokens.getValue(next), 14L, 67L)
      val remaining = resumed.pending(PROVIDER, operation, ETAG).single()
      assertThat(listOf(next, remaining)).containsExactly(first, peer)

      val service = SpannerRawImpressionUploadService(database)
      val release = releaseRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER
        evictionOperationId = operation
        requestId = UUID.randomUUID().toString()
        etag = ETAG
      }
      assertThat(
          assertFailsWith<StatusRuntimeException> {
              service.releaseRawImpressionUploadEvictionFence(release)
            }
            .status
            .code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      resumed.commit(PROVIDER, operation, ETAG, tokens.getValue(remaining), 15L, 68L)
      val later = first.copy(original = first.original.copy(generation = 8L))
      val laterToken = resumed.prepare(PROVIDER, operation, ETAG, later)
      assertThat(resumed.pending(PROVIDER, operation, ETAG)).containsExactly(later)
      resumed.commit(PROVIDER, operation, ETAG, laterToken, 16L, 69L)
      assertThat(resumed.pending(PROVIDER, operation, ETAG)).isEmpty()
      service.releaseRawImpressionUploadEvictionFence(release)
    }

  @Test
  fun `raw cutover advances exact registered versions and cannot release a pending fence`(): Unit =
    runBlocking {
      seedFence()
      database.write(
        listOf(
          rawUpload(),
          rawFile(id = 4L, uri = RAW_URI, generation = 7L),
          rawFile(id = 5L, uri = "gs://data/raw/unrelated.parquet", generation = 8L),
        )
      )
      val publication = Publication(ObjectVersion(RAW_URI, 7L), STAGED, Raw)
      val service = SpannerRawImpressionUploadService(database)
      val release = releaseRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER
        evictionOperationId = operation
        requestId = UUID.randomUUID().toString()
        etag = ETAG
      }

      val token =
        ImpressionScrubPublicationJournal(database).prepare(PROVIDER, operation, ETAG, publication)
      val resumed = ImpressionScrubPublicationJournal(database)
      assertThat(resumed.prepare(PROVIDER, operation, ETAG, publication)).isEqualTo(token)
      assertThat(
          assertFailsWith<PublicationFailure> {
              resumed.prepare(
                PROVIDER,
                operation,
                ETAG,
                publication.copy(staged = STAGED.copy(generation = 19L)),
              )
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_REPLAY_MISMATCH)
      assertThat(resumed.pending(PROVIDER, operation, ETAG)).containsExactly(publication)
      assertThat(
          assertFailsWith<StatusRuntimeException> {
              service.releaseRawImpressionUploadEvictionFence(release)
            }
            .status
            .code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)

      resumed.commit(PROVIDER, operation, ETAG, token, 14L, 67L)
      resumed.commit(PROVIDER, operation, ETAG, token, 14L, 67L)
      assertThat(
          assertFailsWith<PublicationFailure> {
              resumed.commit(PROVIDER, operation, ETAG, token, 14L, 68L)
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_REPLAY_MISMATCH)
      assertThat(
          assertFailsWith<PublicationFailure> {
              resumed.commit(PROVIDER, operation, ETAG, "A".repeat(43), 14L, 67L)
            }
            .reason
        )
        .isEqualTo(Failure.PUBLICATION_NOT_PREPARED)
      assertThat(resumed.pending(PROVIDER, operation, ETAG)).isEmpty()
      service.releaseRawImpressionUploadEvictionFence(release)

      val creates = SpannerRawImpressionUploadFileService(database)
      val originalRequest = createRawImpressionUploadFileRequest {
        requestId = RAW_CREATE_REQUEST_ID
        rawImpressionUploadFile = rawImpressionUploadFile {
          dataProviderResourceId = PROVIDER
          rawImpressionUploadResourceId = "upload"
          blobUri = RAW_URI
          blobGeneration = 7L
          sizeBytes = 50L
          eventDate = com.google.type.Date.newBuilder().setYear(2026).setMonth(1).setDay(1).build()
        }
      }
      val single = creates.createRawImpressionUploadFile(originalRequest)
      assertThat(single.fileResourceId).isEqualTo("file-4")
      assertThat(single.blobGeneration).isEqualTo(14L)
      assertThat(single.sizeBytes).isEqualTo(67L)
      val batch =
        creates.batchCreateRawImpressionUploadFiles(
          batchCreateRawImpressionUploadFilesRequest {
            dataProviderResourceId = PROVIDER
            rawImpressionUploadResourceId = "upload"
            requests += originalRequest
          }
        )
      assertThat(batch.rawImpressionUploadFilesList).containsExactly(single)
      val changedRequest =
        originalRequest.copy {
          rawImpressionUploadFile =
            rawImpressionUploadFile.copy {
              blobGeneration = 14L
              sizeBytes = 67L
            }
        }
      assertThat(
          assertFailsWith<StatusRuntimeException> {
              creates.createRawImpressionUploadFile(changedRequest)
            }
            .status
            .code
        )
        .isEqualTo(Status.Code.ALREADY_EXISTS)

      database.readOnlyTransaction().use { txn ->
        val cols = listOf("BlobGeneration", "SizeBytes")
        val scrubbed =
          checkNotNull(txn.readRow("RawImpressionUploadFile", Key.of(PROVIDER, 1L, 4L), cols))
        assertThat(scrubbed.getLong("BlobGeneration")).isEqualTo(14L)
        assertThat(scrubbed.getLong("SizeBytes")).isEqualTo(67L)
        val other =
          checkNotNull(txn.readRow("RawImpressionUploadFile", Key.of(PROVIDER, 1L, 5L), cols))
        assertThat(other.getLong("BlobGeneration")).isEqualTo(8L)
        assertThat(other.getLong("SizeBytes")).isEqualTo(50L)
      }
    }

  @Test
  fun `rank publish swaps immutable registrations atomically and survives retries`() =
    assertRankPublicationSwap(BlobType.BLOB_TYPE_SNAPSHOT)

  @Test
  fun `rank publish transfers the day-only map slot to its replacement`() =
    assertRankPublicationSwap(BlobType.BLOB_TYPE_DAY_ONLY)

  private fun assertRankPublicationSwap(blobType: BlobType): Unit = runBlocking {
    seedFence()
    val selected = "rank/selected"
    val other = "rank/untouched"
    val destination = "rank/scrubbed-rank-" + UUID.randomUUID()
    val oldChecksum = ByteString.copyFrom(ByteArray(32) { 1 })
    val newChecksum = ByteString.copyFrom(ByteArray(32) { 2 })
    database.write(
      listOf(
        rawUpload(),
        rankMap(1L, selected, oldChecksum, blobType),
        rankMap(2L, other, oldChecksum, blobType),
        rawFile(id = 4L, uri = RAW_URI, generation = 7L),
      )
    )
    val original = ObjectVersion("gs://data/$selected", 11L)
    val target = rank {
      rawImpressionUploadResourceId = "upload"
      rankIndexBlobResourceId = "rank-1"
      this.oldChecksum = oldChecksum
      this.newChecksum = newChecksum
      replacementBlobUri = "gs://data/$destination"
    }
    val journal = ImpressionScrubPublicationJournal(database, mapOf(PROVIDER to "gs://data/rank"))
    val publication = Publication(original, STAGED, Rank(target))
    assertFailsWith<IllegalArgumentException> {
      publication.copy(
        target = Rank(target.toBuilder().setReplacementBlobUri(original.uri).build())
      )
    }
    assertFailsWith<IllegalArgumentException> {
      publication.copy(
        target =
          Rank(target.toBuilder().setReplacementBlobUri("gs://wrong-bucket/$destination").build())
      )
    }
    assertFailsWith<IllegalStateException> {
      journal.prepare(
        PROVIDER,
        operation,
        ETAG,
        publication.copy(
          target =
            Rank(
              target.toBuilder().setOldChecksum(ByteString.copyFrom(ByteArray(32) { 3 })).build()
            )
        ),
      )
    }

    journal.prepare(PROVIDER, operation, ETAG, publication)
    val resumed = ImpressionScrubPublicationJournal(database, mapOf(PROVIDER to "gs://data/rank"))
    assertThat(resumed.pending(PROVIDER, operation, ETAG)).containsExactly(publication)
    val raw = Publication(ObjectVersion(RAW_URI, 7L), STAGED.copy(uri = STAGED.uri + "-raw"), Raw)
    assertThat(
        assertFailsWith<PublicationFailure> { resumed.prepare(PROVIDER, operation, ETAG, raw) }
          .reason
      )
      .isEqualTo(Failure.PUBLICATION_PENDING)
    assertFailsWith<IllegalArgumentException> {
      resumed.commit(PROVIDER, operation, ETAG, publication.token, 14L, 67L)
    }
    resumed.commit(PROVIDER, operation, ETAG, publication.token, 14L, null)
    resumed.commit(PROVIDER, operation, ETAG, publication.token, 14L, null)
    assertThat(resumed.pending(PROVIDER, operation, ETAG)).isEmpty()

    database.readOnlyTransaction().use { txn ->
      val cols =
        listOf(
          "BlobUri",
          "BlobChecksum",
          "RankIndexBlobResourceId",
          "ReplacementRankIndexBlobId",
          "DeleteTime",
          "CreateTime",
          "SnapshotTime",
          "SnapshotOrderKey",
          "PoolOffset",
          "UnreplacedDayOnlyPoolOffset",
        )
      val old = checkNotNull(txn.readRow("RankIndexBlob", Key.of(PROVIDER, 1L, 1L), cols))
      assertThat(old.getString("BlobUri")).isEqualTo(selected)
      assertThat(old.getBytes("BlobChecksum").toByteArray()).isEqualTo(oldChecksum.toByteArray())
      assertThat(old.isNull("DeleteTime")).isFalse()
      val replacementId = old.getLong("ReplacementRankIndexBlobId")
      val cleaned =
        checkNotNull(txn.readRow("RankIndexBlob", Key.of(PROVIDER, 1L, replacementId), cols))
      assertThat(cleaned.getString("RankIndexBlobResourceId")).isNotEqualTo("rank-1")
      assertThat(cleaned.getString("BlobUri")).isEqualTo(destination)
      assertThat(cleaned.getBytes("BlobChecksum").toByteArray())
        .isEqualTo(newChecksum.toByteArray())
      assertThat(cleaned.isNull("DeleteTime")).isTrue()
      assertThat(cleaned.getLong("PoolOffset")).isEqualTo(old.getLong("PoolOffset"))
      assertThat(old.isNull("UnreplacedDayOnlyPoolOffset")).isTrue()
      when (blobType) {
        BlobType.BLOB_TYPE_SNAPSHOT -> {
          assertThat(cleaned.getTimestamp("SnapshotTime")).isEqualTo(old.getTimestamp("CreateTime"))
          assertThat(cleaned.getString("SnapshotOrderKey")).isEqualTo("rank-1")
          assertThat(cleaned.isNull("UnreplacedDayOnlyPoolOffset")).isTrue()
        }
        BlobType.BLOB_TYPE_DAY_ONLY -> {
          assertThat(cleaned.isNull("SnapshotTime")).isTrue()
          assertThat(cleaned.isNull("SnapshotOrderKey")).isTrue()
          assertThat(cleaned.getLong("UnreplacedDayOnlyPoolOffset"))
            .isEqualTo(cleaned.getLong("PoolOffset"))
        }
        else -> error("Unexpected rank map type: $blobType")
      }
      val untouched = checkNotNull(txn.readRow("RankIndexBlob", Key.of(PROVIDER, 1L, 2L), cols))
      assertThat(untouched.getBytes("BlobChecksum").toByteArray())
        .isEqualTo(oldChecksum.toByteArray())
    }
  }

  @Test
  fun `an in-place preparation can recover at a managed URI and preserves the original create identity`() =
    runBlocking {
      val prefix = "gs://private/managed"
      val sourceTime = Timestamp.ofTimeSecondsAndNanos(42L, 0)
      var originalReadable = true
      val journal =
        ImpressionScrubPublicationJournal(
          database,
          managedRawStoragePrefixes = mapOf(PROVIDER to prefix),
          originalBlobCreateTimeLookup = { uri, generation ->
            assertThat(uri).isEqualTo(RAW_URI)
            assertThat(generation).isEqualTo(7L)
            sourceTime.takeIf { originalReadable }
          },
        )
      database.write(listOf(rawUpload(), rawFile(4L, RAW_URI, 7L)))
      seedFence()
      val prepared =
        Publication(ObjectVersion(RAW_URI, 7L), ObjectVersion("gs://private/staged", 6L), Raw)
      val token = journal.prepare(PROVIDER, operation, ETAG, prepared)
      originalReadable = false
      val destination = "$prefix/impression-$token.parquet"
      val relocated = prepared.copy(target = RelocatedRaw(destination))
      assertFailsWith<IllegalArgumentException> {
        journal.prepare(
          PROVIDER,
          operation,
          ETAG,
          prepared.copy(target = RelocatedRaw("gs://wrong/file.parquet")),
        )
      }
      val publicationService = SpannerImpressionScrubPublicationService(journal)
      val request = prepareImpressionScrubPublicationRequest {
        operation =
          ImpressionScrubOperation.newBuilder()
            .setDataProviderResourceId(PROVIDER)
            .setOperationId(this@ImpressionScrubPublicationJournalTest.operation)
            .setEtag(ETAG)
            .build()
        publication =
          PublicationProto.newBuilder()
            .setOriginal(
              PublicationProto.ObjectVersion.newBuilder().setUri(RAW_URI).setGeneration(7L)
            )
            .setStaged(
              PublicationProto.ObjectVersion.newBuilder()
                .setUri("gs://private/staged")
                .setGeneration(6L)
            )
            .setRelocatedRaw(PublicationProto.RelocatedRaw.getDefaultInstance())
            .build()
      }
      val response = publicationService.prepareImpressionScrubPublication(request)
      assertThat(response.publicationToken).isEqualTo(token)
      assertThat(response.replacementBlobUri).isEqualTo(destination)
      assertThat(publicationService.prepareImpressionScrubPublication(request)).isEqualTo(response)
      assertThat(journal.pending(PROVIDER, operation, ETAG)).containsExactly(relocated)
      assertFailsWith<PublicationFailure> { journal.prepare(PROVIDER, operation, ETAG, prepared) }
      journal.commit(PROVIDER, operation, ETAG, token, 14L, 49L)
      journal.commit(PROVIDER, operation, ETAG, token, 14L, 49L)
      assertThat(journal.pending(PROVIDER, operation, ETAG)).isEmpty()

      val file =
        database.singleUse().use {
          it.getRawImpressionUploadFileByResourceId(PROVIDER, "upload", "file-4")
        }
      assertThat(file.rawImpressionUploadFile.blobUri).isEqualTo(destination)
      assertThat(file.rawImpressionUploadFile.blobGeneration).isEqualTo(14L)
      assertThat(file.createBlobUri).isEqualTo(RAW_URI)
      assertThat(file.createBlobGeneration).isEqualTo(7L)
      assertThat(file.createSizeBytes).isEqualTo(50L)
      val replacement = file.rawImpressionUploadFile
      assertThat(replacement.replacementSource.blobUri).isEqualTo(RAW_URI)
      assertThat(replacement.replacementSource.blobGeneration).isEqualTo(7L)
      assertThat(replacement.sourceBlobCreateTime.seconds).isEqualTo(sourceTime.seconds)

      // A later healing registration uses the exact managed generation. It inherits proof from
      // Metadata Storage while keeping the managed URI as its own idempotent create identity.
      database.write(listOf(recoveryUpload(2L, "healed", "gs://data/raw/done")))
      val service = SpannerRawImpressionUploadFileService(database)
      val registerRetained = batchCreateRawImpressionUploadFilesRequest {
        dataProviderResourceId = PROVIDER
        rawImpressionUploadResourceId = "healed"
        requests += createRawImpressionUploadFileRequest {
          requestId = UUID.randomUUID().toString()
          rawImpressionUploadFile = rawImpressionUploadFile {
            blobUri = destination
            blobGeneration = 14L
            sizeBytes = 49L
            eventDate = replacement.eventDate
          }
        }
      }
      val healed =
        service
          .batchCreateRawImpressionUploadFiles(registerRetained)
          .rawImpressionUploadFilesList
          .single()
      assertThat(healed.replacementSource).isEqualTo(replacement.replacementSource)
      assertThat(healed.sourceBlobCreateTime).isEqualTo(replacement.sourceBlobCreateTime)
      assertThat(
          service
            .batchCreateRawImpressionUploadFiles(registerRetained)
            .rawImpressionUploadFilesList
            .single()
        )
        .isEqualTo(healed)

      database.write(listOf(recoveryUpload(3L, "other", "gs://data/other/done")))
      val unrelated =
        service
          .batchCreateRawImpressionUploadFiles(
            registerRetained.copy { rawImpressionUploadResourceId = "other" }
          )
          .rawImpressionUploadFilesList
          .single()
      assertThat(unrelated.hasReplacementSource()).isFalse()
      assertThat(unrelated.hasSourceBlobCreateTime()).isFalse()
    }

  private fun recoveryUpload(id: Long, resourceId: String, doneUri: String) =
    insertMutation("RawImpressionUpload") {
      set("DataProviderResourceId").to(PROVIDER)
      set("RawImpressionUploadId").to(id)
      set("RawImpressionUploadResourceId").to(resourceId)
      set("DoneBlobUri").to(doneUri)
      set("RegistrationComplete").to(false)
      set("ReplacesRawImpressionUploadResourceId").to("upload")
      set("EvictionOperationId").to(operation)
      set("State").to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED))
      set("CreateTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }

  private fun rawUpload(
    id: Long = 1L,
    resourceId: String = "upload",
    doneUri: String = "gs://data/raw/done",
  ) =
    insertMutation("RawImpressionUpload") {
      set("DataProviderResourceId").to(PROVIDER)
      set("RawImpressionUploadId").to(id)
      set("RawImpressionUploadResourceId").to(resourceId)
      set("DoneBlobUri").to(doneUri)
      set("RegistrationComplete").to(true)
      set("State").to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE))
      set("CreateTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }

  private suspend fun seedFence() {
    database.write(
      listOf(
        insertMutation("VidLabelingEvictionFence") {
          set("DataProviderResourceId").to(PROVIDER)
          set("EvictionOperationId").to(operation)
          set("State")
            .to(
              Value.protoEnum(
                VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
              )
            )
          set("Etag").to(ETAG)
          set("CreateTime").to(Value.COMMIT_TIMESTAMP)
        }
      )
    )
  }

  private fun rawFile(id: Long, uri: String, generation: Long, uploadId: Long = 1L) =
    insertMutation("RawImpressionUploadFile") {
      set("DataProviderResourceId").to(PROVIDER)
      set("RawImpressionUploadId").to(uploadId)
      set("FileId").to(id)
      if (uri == RAW_URI) set("CreateRequestId").to(RAW_CREATE_REQUEST_ID)
      set("FileResourceId").to("file-$id")
      set("BlobUri").to(uri)
      set("BlobGeneration").to(generation)
      set("SizeBytes").to(50L)
      set("EventDate").to(Date.fromYearMonthDay(2026, 1, 1))
      set("CreateTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }

  private fun rankMap(id: Long, uri: String, checksum: ByteString, blobType: BlobType) =
    insertMutation("RankIndexBlob") {
      set("DataProviderResourceId").to(PROVIDER)
      set("RawImpressionUploadId").to(1L)
      set("RankIndexBlobId").to(id)
      set("RankIndexBlobResourceId").to("rank-$id")
      set("BlobUri").to(uri)
      set("CmmsModelLine").to("modelProviders/testing/modelSuites/test/modelLines/line")
      set("BlobType").to(Value.protoEnum(blobType))
      set("PoolOffset").to(id)
      set("EncryptedDek").to(Value.protoMessage(encryptedDek { kekUri = "gcp-kms://test" }))
      set("MaxEventDate").to(Date.fromYearMonthDay(2026, 1, 1))
      set("BlobChecksum").to(CloudByteArray.copyFrom(checksum.toByteArray()))
      set("CreateTime").to(Value.COMMIT_TIMESTAMP)
      set("UpdateTime").to(Value.COMMIT_TIMESTAMP)
    }

  companion object {
    @get:ClassRule @JvmStatic val emulator = SpannerEmulatorRule()
    private const val PROVIDER = "synthetic-edp"
    private const val ETAG = "test-etag"
    private const val RAW_URI = "gs://data/raw/source.parquet"
    private const val RAW_CREATE_REQUEST_ID = "aa622f5b-40e2-4ef4-ad15-54ccb0d50405"
    private val STAGED = ObjectVersion("gs://stage/verified", 81L)
  }
}
