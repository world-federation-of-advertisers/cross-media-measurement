/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.vidlabeler

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexMap
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.edpaggregator.vidlabeler.utils.Bytes12IntMap
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient
import org.wfanet.virtualpeople.common.LabelerInput

private const val DP = "dataProviders/dp"
private const val UPLOAD = "dataProviders/dp/rawImpressionUploads/up1"
private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml1"

@RunWith(JUnit4::class)
class MemoizedRankIndexTest {
  private val seededPoolOffsets = mutableSetOf<Long>()
  private val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()
  private val metadataReadThrottler = recordingThrottlers.throttlers.metadataRead
  private val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
  private lateinit var kmsClient: FakeKmsClient
  private lateinit var storageClient: InMemoryStorageClient
  private lateinit var rankStore: RankIndexStore
  private lateinit var dek: EncryptedDek

  @Test
  fun `empty preserves the output KEK and appends no rank assignments`() {
    val index = MemoizedRankIndex.empty("fake-kms://output")
    val builder = LabelerInput.newBuilder()
    assertThat(index.kekUri).isEqualTo("fake-kms://output")
    assertThat(index.subpoolCount).isEqualTo(0)
    assertThat(index.lookup(UserIdDigest(1L, 2))).isEmpty()
    assertThat(index.appendRankAssignments(UserIdDigest(1L, 2), builder)).isEqualTo(0)
    assertThat(builder.rankAssignmentsCount).isEqualTo(0)
  }

  @Test
  fun `empty rejects a missing output KEK`() {
    val error = assertFailsWith<IllegalArgumentException> { MemoizedRankIndex.empty("") }
    assertThat(error).hasMessageThat().contains("KEK URI")
  }

  @Before
  fun setUp() {
    seededPoolOffsets.clear()
    AeadConfig.register()
    StreamingAeadConfig.register()
    kmsClient =
      FakeKmsClient().apply {
        setAead(
          kekUri,
          KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM")).getPrimitive(Aead::class.java),
        )
      }
    storageClient = InMemoryStorageClient()
    rankStore = RankIndexStore(storageClient, kmsClient)
    dek = rankStore.generateDek(kekUri)
  }

  /**
   * Writes a DAY_ONLY blob holding one `(fingerprint, rank)` and returns its `RankIndexBlob` row.
   */
  private fun seedDayOnly(
    blobKey: String,
    poolOffset: Long,
    fingerprint: ByteArray,
    rank: Int,
    createTimeSeconds: Long,
  ): RankIndexBlob = runBlocking {
    seededPoolOffsets += poolOffset
    val record: RankIndexMap = rankIndexMap {
      this.poolOffset = poolOffset
      rankedSize = 1000
      fingerprints = ByteString.copyFrom(fingerprint)
      ranks += rank
    }
    val checksum = rankStore.writeBlob(blobKey, dek, flowOf(record))
    rankIndexBlob {
      name = "$UPLOAD/rankIndexBlobs/blob-$poolOffset-$createTimeSeconds"
      this.poolOffset = poolOffset
      blobType = RankIndexBlob.BlobType.DAY_ONLY
      cmmsModelLine = MODEL_LINE
      blobUri = blobKey
      encryptedDek = dek
      blobChecksum = checksum
      createTime = timestamp { seconds = createTimeSeconds }
    }
  }

  private fun stubReturning(rows: List<RankIndexBlob>): RankIndexBlobServiceCoroutineStub = mock {
    onBlocking { listRankIndexBlobs(any(), any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<ListRankIndexBlobsRequest>(0)
        listRankIndexBlobsResponse {
          rankIndexBlobs +=
            rows.filter {
              it.name.startsWith("${request.parent}/rankIndexBlobs/") &&
                it.cmmsModelLine == request.filter.cmmsModelLine &&
                it.blobType == request.filter.blobType &&
                !it.hasDeleteTime()
            }
        }
      }
  }

  @Test
  fun `load builds one map per subpool and looks up ranks`() {
    val fpA = fp(0x11)
    val fpB = fp(0x22)
    val rows =
      listOf(
        seedDayOnly("ranks/pool10/up1", poolOffset = 10L, fpA, rank = 5, createTimeSeconds = 1L),
        seedDayOnly("ranks/pool20/up1", poolOffset = 20L, fpB, rank = 7, createTimeSeconds = 1L),
      )

    val index = runBlocking {
      MemoizedRankIndex.load(
        stubReturning(rows),
        rankStore,
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        rawImpressionUpload = UPLOAD,
        expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
      )
    }

    assertThat(index.subpoolCount).isEqualTo(2)
    assertThat(index.lookup(digestOf(fpA)).map { it.poolOffset to it.localRank })
      .containsExactly(10L to 5L)
    assertThat(index.lookup(digestOf(fpB)).map { it.poolOffset to it.localRank })
      .containsExactly(20L to 7L)
  }

  @Test
  fun `lookup returns all subpool ranks for a multi-subpool fingerprint`() {
    val fpX = fp(0x33)
    // The same fingerprint is ranked in two different subpools (it routed to each across uploads).
    val rows =
      listOf(
        seedDayOnly("ranks/pool10/up1", poolOffset = 10L, fpX, rank = 3, createTimeSeconds = 1L),
        seedDayOnly("ranks/pool20/up1", poolOffset = 20L, fpX, rank = 8, createTimeSeconds = 1L),
      )

    val index = runBlocking {
      MemoizedRankIndex.load(
        stubReturning(rows),
        rankStore,
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        rawImpressionUpload = UPLOAD,
        expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
      )
    }

    assertThat(index.lookup(digestOf(fpX)).map { it.poolOffset to it.localRank })
      .containsExactly(10L to 3L, 20L to 8L)
  }

  @Test
  fun `appendRankAssignments matches lookup and returns the appended count`() {
    val fpX = fp(0x33)
    val digest = digestOf(fpX)
    // The same fingerprint is ranked in two subpools.
    val mapA = Bytes12IntMap().apply { put(digest.high, digest.low, 3) }
    val mapB = Bytes12IntMap().apply { put(digest.high, digest.low, 8) }
    val index = MemoizedRankIndex.fromMaps(linkedMapOf(10L to mapA, 20L to mapB))

    val builder = LabelerInput.newBuilder()
    val appended = index.appendRankAssignments(digest, builder)

    assertThat(appended).isEqualTo(2)
    // Appended assignments match lookup() exactly, in the same order.
    assertThat(builder.rankAssignmentsList.map { it.poolOffset to it.localRank })
      .containsExactlyElementsIn(index.lookup(digest).map { it.poolOffset to it.localRank })
      .inOrder()

    // A miss appends nothing and returns 0.
    val missBuilder = LabelerInput.newBuilder()
    assertThat(index.appendRankAssignments(digestOf(fp(0x99)), missBuilder)).isEqualTo(0)
    assertThat(missBuilder.rankAssignmentsList).isEmpty()
  }

  @Test
  fun `lookup returns empty for an unseen fingerprint`() {
    val rows =
      listOf(seedDayOnly("ranks/pool10/up1", 10L, fp(0x11), rank = 5, createTimeSeconds = 1L))
    val index = runBlocking {
      MemoizedRankIndex.load(
        stubReturning(rows),
        rankStore,
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        rawImpressionUpload = UPLOAD,
        expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
      )
    }

    assertThat(index.lookup(digestOf(fp(0x99)))).isEmpty()
  }

  @Test
  fun `load uses this upload's saved ranks despite newer snapshots and uploads`() = runBlocking {
    val saved = seedDayOnly("ranks/saved", 10L, fp(0x11), 7, 1L)
    val snapshot =
      seedDayOnly("ranks/current", 10L, fp(0x11), 42, 2L).copy {
        blobType = RankIndexBlob.BlobType.SNAPSHOT
      }
    val anotherUpload =
      seedDayOnly("ranks/other", 10L, fp(0x11), 99, 3L).copy {
        name = "dataProviders/dp/rawImpressionUploads/up2/rankIndexBlobs/other"
      }
    val resolved =
      MemoizedRankIndex.resolveUploadBlobs(
        stubReturning(listOf(snapshot, anotherUpload, saved)),
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        UPLOAD,
        setOf(10L),
      )
    val index = MemoizedRankIndex.buildFrom(rankStore, DP, MODEL_LINE, resolved.blobs)
    assertThat(index.lookup(digestOf(fp(0x11))).single().localRank).isEqualTo(7L)
    assertThat(resolved.key.rawImpressionUpload).isEqualTo(UPLOAD)
  }

  @Test
  fun `load merges daily indexes across pages`() {
    val fpA = fp(0x11)
    val fpB = fp(0x22)
    val page1 = listRankIndexBlobsResponse {
      rankIndexBlobs +=
        seedDayOnly("ranks/pool10/up1", poolOffset = 10L, fpA, rank = 5, createTimeSeconds = 1L)
      nextPageToken = "page-2"
    }
    val page2 = listRankIndexBlobsResponse {
      rankIndexBlobs +=
        seedDayOnly("ranks/pool20/up1", poolOffset = 20L, fpB, rank = 7, createTimeSeconds = 1L)
    }
    val stub: RankIndexBlobServiceCoroutineStub = mock {
      onBlocking { listRankIndexBlobs(any(), any()) }.doReturn(page1, page2)
    }

    val index = runBlocking {
      MemoizedRankIndex.load(
        stub,
        rankStore,
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        rawImpressionUpload = UPLOAD,
        expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
      )
    }

    assertThat(index.subpoolCount).isEqualTo(2)
    assertThat(index.lookup(digestOf(fpA)).map { it.poolOffset to it.localRank })
      .containsExactly(10L to 5L)
    assertThat(index.lookup(digestOf(fpB)).map { it.poolOffset to it.localRank })
      .containsExactly(20L to 7L)
    assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(2)
  }

  @Test
  fun `load throws when a memoized model line has no saved rank indexes`() {
    val exception =
      assertFailsWith<IllegalStateException> {
        runBlocking {
          MemoizedRankIndex.load(
            stubReturning(emptyList()),
            rankStore,
            DP,
            MODEL_LINE,
            metadataReadThrottler,
            rawImpressionUpload = UPLOAD,
            expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
          )
        }
      }

    assertThat(exception).hasMessageThat().contains("Missing DAY_ONLY rank-index blobs")
  }

  @Test
  fun `warm cache reloads a replaced rank blob for the same upload and pool`() =
    runBlocking<Unit> {
      val removed = fp(0x11)
      val retained = fp(0x22)
      val original = seedDayOnly("ranks/original", 10L, removed, 5, createTimeSeconds = 1L)
      val replacement = seedDayOnly("ranks/replacement", 10L, retained, 7, createTimeSeconds = 2L)
      val cache = MemoizedRankIndexCache()

      suspend fun index(row: RankIndexBlob): MemoizedRankIndex {
        val resolved =
          MemoizedRankIndex.resolveUploadBlobs(
            stubReturning(listOf(row)),
            DP,
            MODEL_LINE,
            metadataReadThrottler,
            UPLOAD,
            setOf(10L),
          )
        return cache.getOrBuild(resolved.key) {
          MemoizedRankIndex.buildFrom(rankStore, DP, MODEL_LINE, resolved.blobs)
        }
      }

      val warm = index(original)
      assertThat(index(original)).isSameInstanceAs(warm)
      assertThat(warm.lookup(digestOf(removed)).single().localRank).isEqualTo(5L)

      val after = index(replacement)
      assertThat(after.lookup(digestOf(removed))).isEmpty()
      assertThat(after.lookup(digestOf(retained)).single().localRank).isEqualTo(7L)
    }

  @Test
  fun `load rejects duplicate subpool assignments`() = runBlocking {
    val first = seedDayOnly("ranks/first", 10L, fp(0x11), 7, 1L)
    val duplicate = seedDayOnly("ranks/duplicate", 10L, fp(0x22), 42, 2L)
    val stub =
      mock<RankIndexBlobServiceCoroutineStub> {
        onBlocking { listRankIndexBlobs(any(), any()) } doReturn
          listRankIndexBlobsResponse { rankIndexBlobs += listOf(first, duplicate) }
      }
    val error =
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.resolveUploadBlobs(
          stub,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(10L),
        )
      }
    assertThat(error.message).contains("Duplicate DAY_ONLY")
  }

  @Test
  fun `load throws when fingerprints length does not match ranks`() {
    val blobKey = "ranks/pool10/up1"
    // One rank but two fingerprints' worth of bytes (24 = 2 * 12): violates the length invariant.
    val record = rankIndexMap {
      poolOffset = 10L
      rankedSize = 1000
      fingerprints = ByteString.copyFrom(fp(0x11) + fp(0x22))
      ranks += 5
    }
    val checksum = runBlocking { rankStore.writeBlob(blobKey, dek, flowOf(record)) }
    val row = rankIndexBlob {
      name = "$UPLOAD/rankIndexBlobs/blob-10"
      poolOffset = 10L
      blobType = RankIndexBlob.BlobType.DAY_ONLY
      cmmsModelLine = MODEL_LINE
      blobUri = blobKey
      encryptedDek = dek
      blobChecksum = checksum
      createTime = timestamp { seconds = 1L }
    }

    val exception =
      assertFailsWith<IllegalStateException> {
        runBlocking {
          MemoizedRankIndex.load(
            stubReturning(listOf(row)),
            rankStore,
            DP,
            MODEL_LINE,
            metadataReadThrottler,
            rawImpressionUpload = UPLOAD,
            expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
          )
        }
      }
    assertThat(exception).hasMessageThat().contains("Malformed rank index blob")
  }

  @Test
  fun `load throws when a blob checksum does not match`() {
    val corrupted =
      seedDayOnly("ranks/pool10/up1", 10L, fp(0x11), rank = 5, createTimeSeconds = 1L).copy {
        blobChecksum = ByteString.copyFromUtf8("not-the-real-checksum")
      }

    assertFailsWith<IllegalStateException> {
      runBlocking {
        MemoizedRankIndex.load(
          stubReturning(listOf(corrupted)),
          rankStore,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          rawImpressionUpload = UPLOAD,
          expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
        )
      }
    }
  }

  @Test
  fun `load records cold-start metrics keyed by subpool`() {
    val reader = InMemoryMetricReader.create()
    val meter = SdkMeterProvider.builder().registerMetricReader(reader).build().get("test")
    val metrics = MemoizedRankIndexMetrics(meter)
    val rows =
      listOf(
        seedDayOnly(
          "ranks/pool10/up1",
          poolOffset = 10L,
          fp(0x11),
          rank = 5,
          createTimeSeconds = 1L,
        ),
        seedDayOnly(
          "ranks/pool20/up1",
          poolOffset = 20L,
          fp(0x22),
          rank = 7,
          createTimeSeconds = 1L,
        ),
      )

    runBlocking {
      MemoizedRankIndex.load(
        stubReturning(rows),
        rankStore,
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        rawImpressionUpload = UPLOAD,
        expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
        metrics = metrics,
      )
    }

    val collected = reader.collectAllMetrics().associateBy { it.name }
    assertThat(
        collected
          .getValue("edpa.vid_labeler.memoized_index.subpool_count")
          .longGaugeData
          .points
          .map { it.value }
      )
      .containsExactly(2L)
    assertThat(
        collected
          .getValue("edpa.vid_labeler.memoized_index.cold_start_duration")
          .histogramData
          .points
          .sumOf { it.count }
      )
      .isEqualTo(1L)
    assertThat(
        collected.getValue("edpa.vid_labeler.memoized_index.entry_count").longGaugeData.points.map {
          it.value
        }
      )
      .containsExactly(1L, 1L)
    assertThat(
        collected.getValue("edpa.vid_labeler.memoized_index.ranked_size").longGaugeData.points.map {
          it.value
        }
      )
      .containsExactly(1000L, 1000L)
  }

  @Test
  fun `load throws when records in a blob disagree on ranked_size`() {
    val blobKey = "ranks/pool10/up1"
    val record1 = rankIndexMap {
      poolOffset = 10L
      rankedSize = 1000
      fingerprints = ByteString.copyFrom(fp(0x11))
      ranks += 5
    }
    val record2 =
      record1.copy {
        rankedSize = 2000
        fingerprints = ByteString.copyFrom(fp(0x22))
      }
    val checksum = runBlocking { rankStore.writeBlob(blobKey, dek, flowOf(record1, record2)) }
    val row = rankIndexBlob {
      name = "$UPLOAD/rankIndexBlobs/blob-10"
      poolOffset = 10L
      blobType = RankIndexBlob.BlobType.DAY_ONLY
      cmmsModelLine = MODEL_LINE
      blobUri = blobKey
      encryptedDek = dek
      blobChecksum = checksum
      createTime = timestamp { seconds = 1L }
    }

    assertFailsWith<IllegalStateException> {
      runBlocking {
        MemoizedRankIndex.load(
          stubReturning(listOf(row)),
          rankStore,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          rawImpressionUpload = UPLOAD,
          expectedPoolOffsets = seededPoolOffsets.ifEmpty { setOf(10L) },
        )
      }
    }
  }

  @Test
  fun `load accepts a valid empty daily object but rejects an absent one`() = runBlocking {
    val blobKey = "ranks/empty"
    val checksum = rankStore.writeBlob(blobKey, dek, emptyFlow())
    val row = rankIndexBlob {
      name = "$UPLOAD/rankIndexBlobs/empty"
      poolOffset = 10L
      blobType = RankIndexBlob.BlobType.DAY_ONLY
      cmmsModelLine = MODEL_LINE
      blobUri = blobKey
      encryptedDek = dek
      blobChecksum = checksum
    }
    val index =
      MemoizedRankIndex.load(
        stubReturning(listOf(row)),
        rankStore,
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        UPLOAD,
        setOf(10L),
      )
    assertThat(index.lookup(digestOf(fp(0x11)))).isEmpty()
    assertThat(index.kekUri).isEqualTo(kekUri)
    assertThat(index.subpoolCount).isEqualTo(1)

    storageClient.getBlob(blobKey)!!.delete()
    val missing =
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.load(
          stubReturning(listOf(row)),
          rankStore,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(10L),
        )
      }
    assertThat(missing.message).contains("does not exist")
  }

  @Test
  fun `buildFrom loads subpools concurrently off the calling thread`() {
    val rows =
      listOf(
        seedDayOnly(
          "ranks/pool10/up1",
          poolOffset = 10L,
          fp(0x11),
          rank = 5,
          createTimeSeconds = 1L,
        ),
        seedDayOnly(
          "ranks/pool20/up1",
          poolOffset = 20L,
          fp(0x22),
          rank = 7,
          createTimeSeconds = 1L,
        ),
      )
    val bothLoadsStarted = CountDownLatch(rows.size)
    val loadThreads: MutableSet<Thread> = ConcurrentHashMap.newKeySet()
    val recordingStorage =
      object : ConditionalOperationStorageClient by storageClient {
        override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
          loadThreads += Thread.currentThread()
          // Blocks this thread until every subpool load has started, so the build can only finish
          // if the loads run concurrently on separate threads. When loads ran on the caller's
          // runBlocking thread, the first load blocked that only thread and the build never
          // finished.
          bothLoadsStarted.countDown()
          bothLoadsStarted.await()
          return storageClient.getBlob(blobKey)
        }
      }
    val callerThread = Thread.currentThread()

    val index = runBlocking {
      MemoizedRankIndex.buildFrom(RankIndexStore(recordingStorage, kmsClient), DP, MODEL_LINE, rows)
    }

    assertThat(loadThreads).hasSize(rows.size)
    assertThat(loadThreads).doesNotContain(callerThread)
    assertThat(index.lookup(digestOf(fp(0x11))).map { it.poolOffset to it.localRank })
      .containsExactly(10L to 5L)
    assertThat(index.lookup(digestOf(fp(0x22))).map { it.poolOffset to it.localRank })
      .containsExactly(20L to 7L)
  }

  @Test
  fun `buildFrom rejects a load context containing a Job`() {
    val row =
      seedDayOnly("ranks/pool10/up1", poolOffset = 10L, fp(0x11), rank = 5, createTimeSeconds = 1L)

    val exception =
      assertFailsWith<IllegalArgumentException> {
        runBlocking {
          MemoizedRankIndex.buildFrom(
            rankStore,
            DP,
            MODEL_LINE,
            listOf(row),
            loadContext = Dispatchers.Default + Job(),
          )
        }
      }

    assertThat(exception).hasMessageThat().contains("loadContext must not contain a Job")
  }

  @Test
  fun `buildFrom cancels sibling subpool loads when one load fails`() {
    val failingRow =
      seedDayOnly("ranks/pool10/up1", poolOffset = 10L, fp(0x11), rank = 5, createTimeSeconds = 1L)
    val siblingRow =
      seedDayOnly("ranks/pool20/up1", poolOffset = 20L, fp(0x22), rank = 7, createTimeSeconds = 1L)
    val siblingStarted = CompletableDeferred<Unit>()
    val siblingCancelled = CompletableDeferred<Unit>()
    val storage =
      object : ConditionalOperationStorageClient by storageClient {
        override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
          if (blobKey.contains(siblingRow.blobUri)) {
            siblingStarted.complete(Unit)
            try {
              awaitCancellation()
            } finally {
              siblingCancelled.complete(Unit)
            }
          }
          // Fail only once the sibling load is in progress.
          siblingStarted.await()
          throw IllegalStateException("storage failure")
        }
      }

    val exception =
      assertFailsWith<IllegalStateException> {
        runBlocking {
          MemoizedRankIndex.buildFrom(
            RankIndexStore(storage, kmsClient),
            DP,
            MODEL_LINE,
            listOf(failingRow, siblingRow),
          )
        }
      }

    assertThat(exception).hasMessageThat().isEqualTo("storage failure")
    assertThat(siblingCancelled.isCompleted).isTrue()
  }

  @Test
  fun `cancelling the build cancels in-flight subpool loads`() {
    val rows =
      listOf(
        seedDayOnly(
          "ranks/pool10/up1",
          poolOffset = 10L,
          fp(0x11),
          rank = 5,
          createTimeSeconds = 1L,
        ),
        seedDayOnly(
          "ranks/pool20/up1",
          poolOffset = 20L,
          fp(0x22),
          rank = 7,
          createTimeSeconds = 1L,
        ),
      )
    val loadsStarted = CountDownLatch(rows.size)
    val loadsCancelled = CountDownLatch(rows.size)
    val storage =
      object : ConditionalOperationStorageClient by storageClient {
        override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
          loadsStarted.countDown()
          try {
            awaitCancellation()
          } finally {
            loadsCancelled.countDown()
          }
        }
      }

    runBlocking {
      val build = launch {
        MemoizedRankIndex.buildFrom(RankIndexStore(storage, kmsClient), DP, MODEL_LINE, rows)
      }
      // Waits on another thread so this runBlocking thread stays free.
      withContext(Dispatchers.IO) { loadsStarted.await() }
      build.cancelAndJoin()
    }

    assertThat(loadsCancelled.count).isEqualTo(0)
  }

  @Test
  fun `load rejects a missing expected subpool`() = runBlocking {
    val row = seedDayOnly("ranks/only-one", 0L, fp(0x11), 7, 1L)
    val error =
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.resolveUploadBlobs(
          stubReturning(listOf(row)),
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(0L, 10L),
        )
      }
    assertThat(error.message).contains("Missing DAY_ONLY")
  }

  @Test
  fun `selected key is independent of listing order`() = runBlocking {
    val a = seedDayOnly("ranks/a", 0L, fp(0x11), 7, 1L)
    val b = seedDayOnly("ranks/b", 10L, fp(0x22), 8, 1L)
    val first =
      MemoizedRankIndex.resolveUploadBlobs(
        stubReturning(listOf(a, b)),
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        UPLOAD,
        setOf(0L, 10L),
      )
    val reordered =
      MemoizedRankIndex.resolveUploadBlobs(
        stubReturning(listOf(b, a)),
        DP,
        MODEL_LINE,
        metadataReadThrottler,
        UPLOAD,
        setOf(10L, 0L),
      )
    assertThat(reordered.key).isEqualTo(first.key)
  }

  @Test
  fun `load verifies the checksum of an empty daily object`() =
    runBlocking<Unit> {
      val key = "ranks/bad-empty"
      rankStore.writeBlob(key, dek, emptyFlow())
      val row = rankIndexBlob {
        name = "$UPLOAD/rankIndexBlobs/bad-empty"
        poolOffset = 0L
        blobType = RankIndexBlob.BlobType.DAY_ONLY
        cmmsModelLine = MODEL_LINE
        blobUri = key
        encryptedDek = dek
        blobChecksum = ByteString.copyFromUtf8("invalid-checksum")
      }
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.load(
          stubReturning(listOf(row)),
          rankStore,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(0L),
        )
      }
    }

  @Test
  fun `load rejects responses with a wrong owner model type or subpool`() = runBlocking {
    val saved = seedDayOnly("ranks/owned", 0L, fp(0x11), 7, 1L)
    for (wrong in
      listOf(
        saved.copy { name = "dataProviders/dp/rawImpressionUploads/other/rankIndexBlobs/owned" },
        saved.copy { cmmsModelLine = "modelProviders/mp/modelSuites/ms/modelLines/other" },
        saved.copy { blobType = RankIndexBlob.BlobType.SNAPSHOT },
        saved.copy { poolOffset = 10L },
      )) {
      val stub =
        mock<RankIndexBlobServiceCoroutineStub> {
          onBlocking { listRankIndexBlobs(any(), any()) } doReturn
            listRankIndexBlobsResponse { rankIndexBlobs += wrong }
        }
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.resolveUploadBlobs(
          stub,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(0L),
        )
      }
    }
  }

  @Test
  fun `load rejects inconsistent output encryption keys`() = runBlocking {
    val a = seedDayOnly("ranks/key-a", 10L, fp(0x11), 7, 1L)
    val otherKek = FakeKmsClient.KEY_URI_PREFIX + "other"
    kmsClient.setAead(otherKek, kmsClient.getAead(kekUri))
    val otherDek = rankStore.generateDek(otherKek)
    val checksum =
      rankStore.writeBlob(
        "ranks/key-b",
        otherDek,
        flowOf(
          rankIndexMap {
            poolOffset = 20L
            rankedSize = 1000
            fingerprints = ByteString.copyFrom(fp(0x22))
            ranks += 8
          }
        ),
      )
    val b = rankIndexBlob {
      name = "$UPLOAD/rankIndexBlobs/key-b"
      poolOffset = 20L
      blobType = RankIndexBlob.BlobType.DAY_ONLY
      cmmsModelLine = MODEL_LINE
      blobUri = "ranks/key-b"
      blobChecksum = checksum
      encryptedDek = otherDek
    }
    val error =
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.load(
          stubReturning(listOf(a, b)),
          rankStore,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(10L, 20L),
        )
      }
    assertThat(error.message).contains("inconsistent KEK")
  }

  @Test
  fun `load rejects missing integrity metadata`() =
    runBlocking<Unit> {
      val saved = seedDayOnly("ranks/no-checksum", 0L, fp(0x11), 7, 1L).copy { clearBlobChecksum() }
      assertFailsWith<IllegalStateException> {
        MemoizedRankIndex.load(
          stubReturning(listOf(saved)),
          rankStore,
          DP,
          MODEL_LINE,
          metadataReadThrottler,
          UPLOAD,
          setOf(0L),
        )
      }
    }

  companion object {
    /** A 12-byte fingerprint whose every byte is [tag]. */
    private fun fp(tag: Int): ByteArray = ByteArray(12) { tag.toByte() }

    /** The [UserIdDigest] of a 12-byte fingerprint (big-endian high 8 bytes, low 4 bytes). */
    private fun digestOf(bytes: ByteArray): UserIdDigest {
      var high = 0L
      for (i in 0 until 8) high = (high shl 8) or (bytes[i].toLong() and 0xFF)
      var low = 0
      for (i in 8 until 12) low = (low shl 8) or (bytes[i].toInt() and 0xFF)
      return UserIdDigest(high, low)
    }
  }
}
