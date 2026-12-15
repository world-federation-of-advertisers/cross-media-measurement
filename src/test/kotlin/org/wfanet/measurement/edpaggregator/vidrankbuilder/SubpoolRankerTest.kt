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

package org.wfanet.measurement.edpaggregator.vidrankbuilder

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp
import com.google.type.Date
import com.google.type.date
import io.grpc.Status
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.security.GeneralSecurityException
import java.time.LocalDate
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.assertFailsWith
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.mock
import org.mockito.kotlin.verifyNoInteractions
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.rawimpressions.SubpoolFingerprintsStore
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.CreateRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.DeleteRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexMap
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexPublicationAttempt
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

private const val DP = "dataProviders/dp"
private const val UPLOAD = "dataProviders/dp/rawImpressionUploads/up1"
private const val UPLOAD2 = "dataProviders/dp/rawImpressionUploads/up2"
private const val PRIOR_UPLOAD = "dataProviders/dp/rawImpressionUploads/up0"
private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml1"
private const val RANK_ROOT = "gs://rank-test-bucket/operators/nested"
private const val POOL = 7L
private const val RETENTION_DAYS = 30
private val TODAY = LocalDate.ofEpochDay(100)
private const val TODAY_EPOCH_DAY = 100 // == eventDay stamped on touched fingerprints

@RunWith(JUnit4::class)
class SubpoolRankerTest {
  private val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
  private lateinit var kmsClient: FakeKmsClient
  private lateinit var storageClient: InMemoryStorageClient
  private lateinit var subpoolStore: SubpoolFingerprintsStore
  private lateinit var rankStore: RankIndexStore
  private lateinit var subpoolDek: EncryptedDek
  private lateinit var fake: FakeRankIndexBlobs
  private val modelLineStates = mutableMapOf<String, RawImpressionUploadModelLine.State>()

  @Before
  fun setUp() {
    AeadConfig.register()
    // EncryptedRecordIoStore uses the StreamingAead template AES256_GCM_HKDF_1MB (via
    // EncryptedStorage), so the streaming-AEAD key manager must be registered too (peer tests such
    // as EncryptedStorageTest / VidLabelingSinkTest do the same).
    StreamingAeadConfig.register()
    kmsClient =
      FakeKmsClient().apply {
        setAead(
          kekUri,
          KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM")).getPrimitive(Aead::class.java),
        )
      }
    storageClient = InMemoryStorageClient()
    subpoolStore = SubpoolFingerprintsStore(storageClient, kmsClient)
    rankStore = RankIndexStore(storageClient, kmsClient)
    subpoolDek = subpoolStore.generateDek(kekUri)
    fake = FakeRankIndexBlobs()
    modelLineStates.clear()
  }

  private fun ranker(
    maxEventDate: Date = epochDayToDate(TODAY_EPOCH_DAY),
    upload: String = UPLOAD,
    metrics: VidRankBuilderMetrics = VidRankBuilderMetrics(),
    rpcThrottlers: VidLabelingRpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
    allowedPriorSnapshotRawImpressionUploads: Set<String> = emptySet(),
  ): SubpoolRanker {
    return SubpoolRanker(
      subpoolFingerprintsStore = subpoolStore,
      rankIndexStore = rankStore,
      rankIndexBlobsStub = fake.stub,
      rawImpressionUploadModelLinesStub = modelLinesStub(),
      dataProvider = DP,
      rawImpressionUpload = upload,
      modelLine = MODEL_LINE,
      allowedPriorSnapshotRawImpressionUploads = allowedPriorSnapshotRawImpressionUploads,
      vidRankMapStorageRoot = RANK_ROOT,
      kekUri = kekUri,
      encryptedSubpoolMapsDek = subpoolDek,
      maxEventDate = maxEventDate,
      retentionDays = RETENTION_DAYS,
      today = TODAY,
      rpcThrottlers = rpcThrottlers,
      metrics = metrics,
    )
  }

  private fun modelLinesStub(): RawImpressionUploadModelLineServiceCoroutineStub = mock {
    onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = "${request.parent}/rawImpressionUploadModelLines/row"
            cmmsModelLine = MODEL_LINE
            state = modelLineStates[request.parent] ?: RawImpressionUploadModelLine.State.COMPLETED
          }
        }
      }
  }

  /** Writes a Phase-0 merged blob for the subpool at [key] and returns it. */
  private suspend fun writePhase0(
    fps: List<Pair<Long, Int>>,
    key: String = "phase0/merged/$POOL",
  ): String {
    subpoolStore.writeBlob(key, subpoolDek, POOL, flowOf(pack(fps)))
    return key
  }

  /**
   * Seeds a prior SNAPSHOT blob under [uploadName] plus its `RankIndexBlob` row. When
   * [maxEventDate] is non-null it is stamped on the row (the snapshot-selection key that backfill
   * detection reads).
   */
  private suspend fun seedPriorSnapshot(
    entries: List<Triple<Pair<Long, Int>, Int, Int>>,
    uploadName: String = PRIOR_UPLOAD,
    createTimeSeconds: Long = 1L,
    maxEventDate: Date? = null,
    blobKey: String = "ranks/prior/snapshot/$POOL/$createTimeSeconds",
    rowName: String = "$uploadName/rankIndexBlobs/snap-$createTimeSeconds",
    snapshotTimeSeconds: Long? = null,
    snapshotOrderKey: String = "",
  ) {
    val dek = rankStore.generateDek(kekUri)
    val lastSeenBytes = ByteArray(entries.size * LastSeenDayBytes.WIDTH)
    entries.forEachIndexed { i, e ->
      LastSeenDayBytes.write(lastSeenBytes, i * LastSeenDayBytes.WIDTH, e.third)
    }
    val record = rankIndexMap {
      poolOffset = POOL
      rankedSize = 100
      fingerprints = pack(entries.map { it.first })
      entries.forEach { ranks += it.second }
      lastSeenDays = ByteString.copyFrom(lastSeenBytes)
    }
    val checksum = rankStore.writeBlob(blobKey, dek, flowOf(record))
    fake.seed(
      rankIndexBlob {
        name = rowName
        blobType = RankIndexBlob.BlobType.SNAPSHOT
        cmmsModelLine = MODEL_LINE
        poolOffset = POOL
        blobUri = blobKey
        blobChecksum = checksum
        encryptedDek = dek
        createTime = timestamp { seconds = createTimeSeconds }
        if (snapshotTimeSeconds != null) snapshotTime = timestamp { seconds = snapshotTimeSeconds }
        this.snapshotOrderKey = snapshotOrderKey
        if (maxEventDate != null) this.maxEventDate = maxEventDate
      }
    )
  }

  /** Seeds tied snapshots whose upload names sort in the opposite order from their blob IDs. */
  private suspend fun seedTiedSnapshots(
    maxEventDate: Date? = null,
    replaceWinner: Boolean = false,
  ): String {
    val earlierUploadName = "$DP/rawImpressionUploads/a-upload"
    val laterUploadName = "$DP/rawImpressionUploads/z-upload"
    val winningBlobId = if (replaceWinner) "snap-zz" else "snap-a"
    val firstBlobName = "$laterUploadName/rankIndexBlobs/$winningBlobId"
    seedPriorSnapshot(
      listOf(Triple(1L to 0, 4, 75)),
      uploadName = earlierUploadName,
      createTimeSeconds = 1L,
      rowName = "$earlierUploadName/rankIndexBlobs/snap-z",
      maxEventDate = maxEventDate,
    )
    seedPriorSnapshot(
      listOf(Triple(1L to 0, 5, 75)),
      uploadName = laterUploadName,
      createTimeSeconds = 10L,
      rowName = firstBlobName,
      snapshotTimeSeconds = 1L,
      snapshotOrderKey = if (replaceWinner) "snap-a" else "",
      maxEventDate = maxEventDate,
    )
    return firstBlobName
  }

  /** Reads back the SNAPSHOT row's blob under [upload] as `(hi, lo) -> (rank, lastSeen)`. */
  private suspend fun readSnapshot(upload: String = UPLOAD): Map<Pair<Long, Int>, Pair<Int, Int>> {
    val row =
      fake.rows.single {
        it.blobType == RankIndexBlob.BlobType.SNAPSHOT && it.name.startsWith("$upload/")
      }
    return decode(rankStore.readBlob(row.blobUri, row.encryptedDek).toList())
  }

  /** Reads back the DAY_ONLY row's blob under [upload] as `(hi, lo) -> (rank, lastSeen)`. */
  private suspend fun readDayOnly(upload: String = UPLOAD): Map<Pair<Long, Int>, Pair<Int, Int>> {
    val row =
      fake.rows.single {
        it.blobType == RankIndexBlob.BlobType.DAY_ONLY && it.name.startsWith("$upload/")
      }
    return decode(rankStore.readBlob(row.blobUri, row.encryptedDek).toList())
  }

  /** Whether a row of [blobType] exists under [upload]. */
  private fun hasUploadRow(blobType: RankIndexBlob.BlobType, upload: String = UPLOAD): Boolean =
    fake.rows.any { it.blobType == blobType && it.name.startsWith("$upload/") }

  @Test
  fun `failed destination allocation does not write or register rank data`() =
    runBlocking<Unit> {
      val key = writePhase0(listOf(1L to 0))
      fake.beginFailure = Status.UNAVAILABLE
      rankStore = mock()

      val failure =
        assertFailsWith<io.grpc.StatusException> { ranker().rank(POOL, key, rankedSize = 100) }

      assertThat(failure.status.code).isEqualTo(Status.Code.UNAVAILABLE)
      assertThat(fake.attempts).isEmpty()
      assertThat(fake.rows).isEmpty()
      verifyNoInteractions(rankStore)
    }

  @Test
  fun lostAllocationAndAdmissionResponsesReuseTheirRequestIds() =
    runBlocking<Unit> {
      val key = writePhase0(listOf(1L to 0, 2L to 0))
      val uploadEvents = mutableListOf<String>()
      rankStore =
        RankIndexStore(storageClient, kmsClient) { delegate, keys ->
          assertThat(keys).hasSize(2)
          uploadEvents += "open"
          object : ConditionalOperationStorageClient by delegate {
            override suspend fun writeBlobIfNotFound(blobKey: String, content: Flow<ByteString>) =
              delegate.writeBlobIfNotFound(blobKey, content).also { uploadEvents += "write" }
          }
        }
      fake.onAdmission = { uploadEvents += "admit" }
      fake.loseCreateResponse = true
      fake.loseAdmissionResponse = true

      ranker().rank(POOL, key, rankedSize = 100)

      assertThat(fake.createRequestIds).hasSize(2)
      assertThat(fake.createRequestIds.toSet()).hasSize(1)
      assertThat(fake.admissionRequestIds).hasSize(2)
      assertThat(fake.admissionRequestIds.toSet()).hasSize(1)
      assertThat(fake.destinations).hasSize(1)
      assertThat(fake.rows).hasSize(2)
      for (row in fake.rows) {
        assertThat(row.blobUri).startsWith("operators/nested/")
        assertThat(storageClient.getBlob(row.blobUri)).isNotNull()
      }
      assertThat(uploadEvents).containsExactly("open", "admit", "admit", "write", "write").inOrder()
    }

  @Test
  fun `competing rank attempts recover registration mismatch without another attempt`() =
    runBlocking<Unit> {
      val inputKey = writePhase0(listOf(1L to 0, 2L to 0, 3L to 0))
      modelLineStates[UPLOAD] = RawImpressionUploadModelLine.State.RANKING
      fake.initialGate = CountDownLatch(2)
      val results =
        (0 until 2)
          .map {
            async(Dispatchers.IO) {
              try {
                Result.success(ranker().rank(POOL, inputKey, rankedSize = 100))
              } catch (e: io.grpc.StatusException) {
                Result.failure<SubpoolRanker.Result>(e)
              }
            }
          }
          .awaitAll()
      assertThat(fake.attempts).hasSize(2)
      assertThat(fake.attempts.flatten().map { it.blobUri }.toSet()).hasSize(4)
      val snapshot = fake.rows.single { it.blobType == RankIndexBlob.BlobType.SNAPSHOT }
      val dayOnly = fake.rows.single { it.blobType == RankIndexBlob.BlobType.DAY_ONLY }
      assertThat(results.count { it.isSuccess }).isEqualTo(2)
      val winner = results[0].getOrThrow()
      val retry = ranker().rank(POOL, inputKey, rankedSize = 100)
      assertThat(retry.skipped).isTrue()
      assertThat(fake.attempts).hasSize(2)
      for (result in results.map { it.getOrThrow() } + retry) {
        assertThat(result.snapshotRankIndexBlobName).isEqualTo(snapshot.name)
        assertThat(result.dayOnlyRankIndexBlobName).isEqualTo(dayOnly.name)
      }
      val winnerUris = setOf(snapshot.blobUri, dayOnly.blobUri)
      for (uri in fake.attempts.flatten().map { it.blobUri }.filter { it !in winnerUris }) {
        assertThat(storageClient.getBlob(uri)).isNotNull()
      }
      assertThat(snapshot.encryptedDek).isEqualTo(dayOnly.encryptedDek)
      assertThat(
          rankStore
            .readBlob(snapshot.blobUri, snapshot.encryptedDek, snapshot.blobChecksum)
            .toList()
        )
        .isNotEmpty()
      assertThat(
          rankStore.readBlob(dayOnly.blobUri, dayOnly.encryptedDek, dayOnly.blobChecksum).toList()
        )
        .isNotEmpty()
      assertThat(fake.rows).hasSize(2)
    }

  private fun invalidPairVariants(): List<(List<RankIndexBlob>) -> List<RankIndexBlob>> {
    val otherDek = rankStore.generateDek(kekUri)
    return listOf(
      { rows ->
        rows.map {
          if (it.blobType == RankIndexBlob.BlobType.DAY_ONLY)
            it.toBuilder().setEncryptedDek(otherDek).build()
          else it
        }
      },
      { rows ->
        rows.map {
          if (it.blobType == RankIndexBlob.BlobType.DAY_ONLY)
            it.toBuilder().setCreateTime(timestamp { seconds = it.createTime.seconds + 1 }).build()
          else it
        }
      },
      { rows ->
        rows.map {
          if (it.blobType == RankIndexBlob.BlobType.DAY_ONLY)
            it.toBuilder().setMaxEventDate(epochDayToDate(TODAY_EPOCH_DAY + 1)).build()
          else it
        }
      },
      { rows ->
        rows.map {
          if (it.blobType == RankIndexBlob.BlobType.SNAPSHOT)
            it.toBuilder().setMaxEventDate(epochDayToDate(TODAY_EPOCH_DAY - 1)).build()
          else it
        }
      },
      { rows -> rows.map { it.toBuilder().setBlobChecksum(ByteString.EMPTY).build() } },
      { rows -> rows.map { it.toBuilder().clearCreateTime().build() } },
    )
  }

  @Test
  fun `initial and conflicting winner adoption reject invalid pair metadata independently`() =
    runBlocking<Unit> {
      val inputKey = writePhase0(listOf(1L to 0, 2L to 0))
      modelLineStates[UPLOAD] = RawImpressionUploadModelLine.State.RANKING
      for (variant in invalidPairVariants()) {
        fake = FakeRankIndexBlobs()
        ranker().rank(POOL, inputKey, rankedSize = 100)
        val original = fake.rows.toList()
        fake.rows.clear()
        fake.rows.addAll(variant(original))
        assertFailsWith<IllegalStateException> { ranker().rank(POOL, inputKey, rankedSize = 100) }
        assertThat(fake.attempts).hasSize(1)
        fake = FakeRankIndexBlobs()
        fake.initialGate = CountDownLatch(2)
        fake.onReplayConflict = {
          val invalid = variant(fake.rows.toList())
          fake.rows.clear()
          fake.rows.addAll(invalid)
        }
        val results =
          (0 until 2)
            .map {
              async(Dispatchers.IO) {
                runCatching { ranker().rank(POOL, inputKey, rankedSize = 100) }
              }
            }
            .awaitAll()
        assertThat(results.count { it.isSuccess }).isEqualTo(1)
        assertThat(results.single { it.isFailure }.exceptionOrNull())
          .isInstanceOf(IllegalStateException::class.java)
        assertThat(fake.rows).hasSize(2)
      }
    }

  @Test
  fun `registration invalid argument propagates despite a complete committed winner`() =
    runBlocking<Unit> {
      val inputKey = writePhase0(listOf(1L to 0, 2L to 0))
      modelLineStates[UPLOAD] = RawImpressionUploadModelLine.State.RANKING
      fake.initialGate = CountDownLatch(2)
      fake.replayConflictStatus = Status.INVALID_ARGUMENT
      val results =
        (0 until 2)
          .map {
            async(Dispatchers.IO) {
              runCatching { ranker().rank(POOL, inputKey, rankedSize = 100) }
            }
          }
          .awaitAll()
      assertThat(results.count { it.isSuccess }).isEqualTo(1)
      val error = results.single { it.isFailure }.exceptionOrNull()
      assertThat(error).isInstanceOf(io.grpc.StatusException::class.java)
      assertThat((error as io.grpc.StatusException).status.code)
        .isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(fake.rows).hasSize(2)
      val snapshot = fake.rows.single { it.blobType == RankIndexBlob.BlobType.SNAPSHOT }
      val dayOnly = fake.rows.single { it.blobType == RankIndexBlob.BlobType.DAY_ONLY }
      assertThat(snapshot.encryptedDek).isEqualTo(dayOnly.encryptedDek)
      assertThat(
          rankStore
            .readBlob(snapshot.blobUri, snapshot.encryptedDek, snapshot.blobChecksum)
            .toList()
        )
        .isNotEmpty()
    }

  @Test
  fun `initial and conflicting adoption reject a malformed stored winning key`() =
    runBlocking<Unit> {
      val inputKey = writePhase0(listOf(1L to 0, 2L to 0))
      modelLineStates[UPLOAD] = RawImpressionUploadModelLine.State.RANKING
      fun invalid(rows: List<RankIndexBlob>) =
        rows.map {
          it
            .toBuilder()
            .setEncryptedDek(
              it.encryptedDek.toBuilder().setCiphertext(ByteString.copyFromUtf8("invalid-key"))
            )
            .build()
        }
      ranker().rank(POOL, inputKey, rankedSize = 100)
      val badRows = invalid(fake.rows.toList())
      fake.rows.clear()
      fake.rows.addAll(badRows)
      assertFailsWith<GeneralSecurityException> { ranker().rank(POOL, inputKey, rankedSize = 100) }
      fake = FakeRankIndexBlobs()
      fake.initialGate = CountDownLatch(2)
      fake.onReplayConflict = {
        val rows = invalid(fake.rows.toList())
        fake.rows.clear()
        fake.rows.addAll(rows)
      }
      val results =
        (0 until 2)
          .map {
            async(Dispatchers.IO) {
              runCatching { ranker().rank(POOL, inputKey, rankedSize = 100) }
            }
          }
          .awaitAll()
      assertThat(results.count { it.isSuccess }).isEqualTo(1)
      assertThat(results.single { it.isFailure }.exceptionOrNull())
        .isInstanceOf(GeneralSecurityException::class.java)
    }

  @Test
  fun `partial committed pair cannot turn a retry into success`() =
    runBlocking<Unit> {
      val key = writePhase0(listOf(1L to 0))
      ranker().rank(POOL, key, rankedSize = 100)
      fake.rows.removeAll { it.blobType == RankIndexBlob.BlobType.DAY_ONLY }
      assertFailsWith<IllegalStateException> { ranker().rank(POOL, key, rankedSize = 100) }
      assertThat(fake.attempts).hasSize(1)
    }

  @Test
  fun `missing committed data cannot turn a retry into success`() =
    runBlocking<Unit> {
      val key = writePhase0(listOf(1L to 0))
      ranker().rank(POOL, key, rankedSize = 100)
      val snapshot = fake.rows.single { it.blobType == RankIndexBlob.BlobType.SNAPSHOT }
      rankStore.delete(snapshot.blobUri)
      assertFailsWith<IllegalStateException> { ranker().rank(POOL, key, rankedSize = 100) }
      assertThat(fake.attempts).hasSize(1)
    }

  @Test
  fun `cold subpool allocates a dense rank set and stamps last_seen`() = runBlocking {
    val key = writePhase0(listOf(1L to 0, 2L to 0, 3L to 0))
    val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()

    val result =
      ranker(rpcThrottlers = recordingThrottlers.throttlers).rank(POOL, key, rankedSize = 100)

    assertThat(result.skipped).isFalse()
    assertThat(result.allocated).isEqualTo(3)
    val snapshot = readSnapshot()
    // The parallel forward path draws new ranks concurrently from one shared pool, so the specific
    // fingerprint->rank pairing is not ordered. Assert the invariant: every fingerprint is present
    // and the assigned ranks are exactly the dense set {0, 1, 2}.
    assertThat(snapshot.keys).containsExactly(1L to 0, 2L to 0, 3L to 0)
    assertThat(snapshot.values.map { it.first }.toSet()).containsExactly(0, 1, 2)
    assertThat(snapshot.values.map { it.second }.toSet()).containsExactly(TODAY_EPOCH_DAY)
    // A DAY_ONLY row is recorded with the dispatch's max event date.
    assertThat(
        fake.rows.any { it.blobType == RankIndexBlob.BlobType.DAY_ONLY && it.hasMaxEventDate() }
      )
      .isTrue()
    assertThat(recordingThrottlers.kingdom.invocationCount).isEqualTo(0)
    assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(2)
    // Allocate the attempt, admit the opened sessions, then register the pair.
    assertThat(recordingThrottlers.metadataWrite.invocationCount).isEqualTo(3)
    assertThat(recordingThrottlers.controlPlane.invocationCount).isEqualTo(0)
  }

  @Test
  fun `idempotency gate skips a subpool already ranked for this upload`() =
    runBlocking<Unit> {
      val key = writePhase0(listOf(1L to 0))
      ranker().rank(POOL, key, rankedSize = 100)
      val before = fake.rows.toList()
      val result = ranker().rank(POOL, key, rankedSize = 100)
      assertThat(result.skipped).isTrue()
      assertThat(fake.rows).containsExactlyElementsIn(before)
    }

  @Test
  fun `warm subpool renews existing fingerprints and allocates new ones`() = runBlocking {
    seedPriorSnapshot(
      listOf(Triple(10L to 0, 0, 90), Triple(20L to 0, 1, 90)) // both recent (>= cutoff 70)
    )
    val key = writePhase0(listOf(20L to 0, 30L to 0)) // 20 renewed, 30 new

    ranker().rank(POOL, key, rankedSize = 100)

    val snapshot = readSnapshot()
    assertThat(snapshot.keys).containsExactly(10L to 0, 20L to 0, 30L to 0)
    assertThat(snapshot[10L to 0]).isEqualTo(0 to 90) // untouched: rank + old last_seen preserved
    assertThat(snapshot[20L to 0]).isEqualTo(1 to TODAY_EPOCH_DAY) // renewed: last_seen refreshed
    assertThat(snapshot[30L to 0]!!.first).isEqualTo(2) // new rank
  }

  @Test
  fun `retention frees an aged rank and a new fingerprint reuses the freed slot`() = runBlocking {
    seedPriorSnapshot(
      listOf(
        Triple(10L to 0, 0, 50), // aged (last_seen 50 < cutoff 70), not seen today -> freed
        Triple(20L to 0, 1, 90), // recent -> kept
      )
    )
    val key = writePhase0(listOf(30L to 0)) // only a new fingerprint

    val result = ranker().rank(POOL, key, rankedSize = 100)

    assertThat(result.freed).isEqualTo(1)
    val snapshot = readSnapshot()
    assertThat(snapshot.keys).containsExactly(20L to 0, 30L to 0)
    assertThat(snapshot[20L to 0]!!.first).isEqualTo(1)
    assertThat(snapshot[30L to 0]!!.first).isEqualTo(0) // reused the freed rank 0
  }

  @Test
  fun `overflow leaves fingerprints unranked once the subpool is full`() = runBlocking {
    val key = writePhase0(listOf(1L to 0, 2L to 0, 3L to 0))

    val result = ranker().rank(POOL, key, rankedSize = 2)

    assertThat(result.allocated).isEqualTo(2)
    assertThat(result.overflow).isEqualTo(1)
    assertThat(readSnapshot()).hasSize(2)
  }

  @Test
  fun `prior snapshot with a mismatched checksum fails the rank`() =
    runBlocking<Unit> {
      seedPriorSnapshot(listOf(Triple(10L to 0, 0, 90)))
      // Corrupt the seeded snapshot's recorded checksum so it no longer matches the bytes; the
      // integrity guard in RankIndexStore.readBlob must fire when the allocator loads it.
      val idx = fake.rows.indexOfFirst { it.blobType == RankIndexBlob.BlobType.SNAPSHOT }
      fake.rows[idx] =
        fake.rows[idx].copy { blobChecksum = ByteString.copyFromUtf8("not-the-real-checksum") }
      val key = writePhase0(listOf(20L to 0))

      assertFailsWith<IllegalStateException> { ranker().rank(POOL, key, rankedSize = 100) }
    }

  @Test
  fun `a replacement of an older snapshot does not become the newest prior snapshot`() =
    runBlocking<Unit> {
      // The older snapshot was republished after the newer snapshot was created.
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 10L,
        snapshotTimeSeconds = 1L,
      )
      seedPriorSnapshot(
        listOf(Triple(99L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upNew",
        createTimeSeconds = 5L,
      )
      val key = writePhase0(emptyList()) // no new fingerprints; result mirrors the loaded prior

      ranker().rank(POOL, key, rankedSize = 100)

      // The allocator loaded the newer snapshot (99), not the older one (10).
      assertThat(readSnapshot().keys).containsExactly(99L to 0)
    }

  @Test
  fun `prior snapshots with the same ranking time are ordered by blob ID`() =
    runBlocking<Unit> {
      val expectedSnapshot = seedTiedSnapshots()
      val key = writePhase0(emptyList())

      val result = ranker().rank(POOL, key, rankedSize = 100)

      assertThat(result.priorSnapshotName).isEqualTo(expectedSnapshot)
      assertThat(readSnapshot().getValue(1L to 0).first).isEqualTo(5)
    }

  @Test
  fun `replacing a tied prior snapshot keeps it first`() =
    runBlocking<Unit> {
      val expectedSnapshot = seedTiedSnapshots(replaceWinner = true)
      val key = writePhase0(emptyList())

      val result = ranker().rank(POOL, key, rankedSize = 100)

      assertThat(result.priorSnapshotName).isEqualTo(expectedSnapshot)
      assertThat(readSnapshot().getValue(1L to 0).first).isEqualTo(5)
    }

  @Test
  fun `ignores a newer snapshot owned by a failed model line`() =
    runBlocking<Unit> {
      val completedUpload = "dataProviders/dp/rawImpressionUploads/completed"
      val failedUpload = "dataProviders/dp/rawImpressionUploads/failed"
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 90)),
        uploadName = completedUpload,
        createTimeSeconds = 1L,
      )
      seedPriorSnapshot(
        listOf(Triple(99L to 0, 0, 90)),
        uploadName = failedUpload,
        createTimeSeconds = 5L,
      )
      modelLineStates[failedUpload] = RawImpressionUploadModelLine.State.FAILED
      val key = writePhase0(emptyList())

      ranker().rank(POOL, key, rankedSize = 100)

      assertThat(readSnapshot().keys).containsExactly(10L to 0)
    }

  @Test
  fun `ordinary ranking ignores an availability-syncing snapshot`() =
    runBlocking<Unit> {
      val availabilitySyncingUpload = "dataProviders/dp/rawImpressionUploads/healing"
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 90)),
        uploadName = PRIOR_UPLOAD,
        createTimeSeconds = 1L,
      )
      seedPriorSnapshot(
        listOf(Triple(20L to 0, 1, 90)),
        uploadName = availabilitySyncingUpload,
        createTimeSeconds = 2L,
      )
      modelLineStates[availabilitySyncingUpload] =
        RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      val key = writePhase0(listOf(30L to 0))

      ranker().rank(POOL, key, rankedSize = 100)

      assertThat(readSnapshot().keys).containsExactly(10L to 0, 30L to 0)
    }

  @Test
  fun `healing cascade consumes the approved availability-syncing predecessor`() =
    runBlocking<Unit> {
      val correctedUpload = "dataProviders/dp/rawImpressionUploads/corrected-day-2"
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 90)),
        uploadName = PRIOR_UPLOAD,
        createTimeSeconds = 1L,
      )
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 90), Triple(20L to 0, 1, 90)),
        uploadName = correctedUpload,
        createTimeSeconds = 2L,
      )
      modelLineStates[correctedUpload] = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      val key = writePhase0(listOf(30L to 0))

      val result =
        ranker(allowedPriorSnapshotRawImpressionUploads = setOf(correctedUpload))
          .rank(POOL, key, rankedSize = 100)

      assertThat(result.priorSnapshotName).isEqualTo("$correctedUpload/rankIndexBlobs/snap-2")
      val rebuilt = readSnapshot()
      assertThat(rebuilt.keys).containsExactly(10L to 0, 20L to 0, 30L to 0)
      assertThat(rebuilt.getValue(20L to 0).first).isEqualTo(1)
      assertThat(rebuilt.values.map { it.first }.toSet()).hasSize(3)
    }

  @Test
  fun `healing cascade ignores a newer unapproved availability-syncing snapshot`() =
    runBlocking<Unit> {
      val approvedUpload = "dataProviders/dp/rawImpressionUploads/approved-predecessor"
      val unapprovedUpload = "dataProviders/dp/rawImpressionUploads/physical-future"
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 90), Triple(20L to 0, 1, 90)),
        uploadName = approvedUpload,
        createTimeSeconds = 2L,
      )
      seedPriorSnapshot(
        listOf(Triple(99L to 0, 2, 90)),
        uploadName = unapprovedUpload,
        createTimeSeconds = 3L,
      )
      modelLineStates[approvedUpload] = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      modelLineStates[unapprovedUpload] = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      val key = writePhase0(listOf(30L to 0))

      val result =
        ranker(allowedPriorSnapshotRawImpressionUploads = setOf(approvedUpload))
          .rank(POOL, key, rankedSize = 100)

      assertThat(result.priorSnapshotName).isEqualTo("$approvedUpload/rankIndexBlobs/snap-2")
      assertThat(readSnapshot().keys).containsExactly(10L to 0, 20L to 0, 30L to 0)
    }

  @Test
  fun `healing backfill consumes an approved availability-syncing old snapshot`() =
    runBlocking<Unit> {
      val correctedUpload = "dataProviders/dp/rawImpressionUploads/corrected-day-70"
      val latestUpload = "dataProviders/dp/rawImpressionUploads/day-100"
      seedPriorSnapshot(
        listOf(Triple(20L to 0, 1, 70)),
        uploadName = correctedUpload,
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(70),
      )
      seedPriorSnapshot(
        listOf(Triple(10L to 0, 0, 100)),
        uploadName = latestUpload,
        createTimeSeconds = 2L,
        maxEventDate = epochDayToDate(100),
      )
      modelLineStates[correctedUpload] = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
      val key = writePhase0(listOf(20L to 0))

      val result =
        ranker(
            maxEventDate = epochDayToDate(80),
            allowedPriorSnapshotRawImpressionUploads = setOf(correctedUpload),
          )
          .rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillSnapshotName).isEqualTo("$correctedUpload/rankIndexBlobs/snap-1")
      val rebuilt = readSnapshot()
      assertThat(rebuilt.keys).containsExactly(10L to 0, 20L to 0)
      assertThat(rebuilt.getValue(20L to 0).first).isEqualTo(1)
      assertThat(rebuilt.values.map { it.first }.toSet()).hasSize(2)
    }

  @Test
  fun `empty subpool still writes a snapshot carrying the prior cumulative unchanged`() =
    runBlocking<Unit> {
      seedPriorSnapshot(listOf(Triple(10L to 0, 0, 90)))
      val key = writePhase0(emptyList())

      val result = ranker().rank(POOL, key, rankedSize = 100)

      assertThat(result.allocated).isEqualTo(0)
      assertThat(result.renewed).isEqualTo(0)
      assertThat(result.overflow).isEqualTo(0)
      // A SNAPSHOT row is still inserted under this upload, carrying the prior cumulative
      // unchanged.
      assertThat(readSnapshot()).containsExactly(10L to 0, 0 to 90)
    }

  @Test
  fun `rank fails when maxEventDate is unset`() = runBlocking {
    val key = writePhase0(listOf(1L to 0))

    val exception =
      assertFailsWith<IllegalArgumentException> {
        ranker(maxEventDate = Date.getDefaultInstance()).rank(POOL, key, rankedSize = 100)
      }
    assertThat(exception).hasMessageThat().contains("maxEventDate must be set")
  }

  @Test
  fun `backfill takes a free old rank back into both the day-only and the snapshot`() =
    runBlocking<Unit> {
      // Old snapshot (just before the backfilled day) holds F1 at rank 5.
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      // Latest snapshot is newer; F1 has aged out so rank 5 is free there.
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0)) // the backfilled upload contains F1

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(1)
      assertThat(result.backfillRankCollisions).isEqualTo(0)
      // F1 gets its old rank 5 back in the day-only blob (stamped with the backfill date).
      assertThat(readDayOnly()).containsExactly(1L to 0, 5 to 80)
      // The snapshot is the latest cumulative plus F1 at its reclaimed rank.
      assertThat(readSnapshot()).containsExactly(2L to 0, 0 to 90, 1L to 0, 5 to 80)
    }

  @Test
  fun `replacing a tied backfill snapshot keeps it first`() =
    runBlocking<Unit> {
      val expectedSnapshot = seedTiedSnapshots(epochDayToDate(75), replaceWinner = true)
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "$DP/rawImpressionUploads/latest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfillSnapshotName).isEqualTo(expectedSnapshot)
      assertThat(readDayOnly().getValue(1L to 0).first).isEqualTo(5)
    }

  @Test
  fun `backfill counts a collision but keeps the latest rank in the snapshot`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 75)), // old: F1 at rank 5
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 8, 90)), // latest: F1 re-handed a different rank 8
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfillReusedOldRank).isEqualTo(1)
      assertThat(result.backfillRankCollisions).isEqualTo(1)
      // The old rank wins for the backfilled day (one person, one VID for that day)...
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(1L to 0, 5)
      // ...but the snapshot keeps the latest rank so the forward chain is undisturbed.
      assertThat(readSnapshot().mapValues { it.value.first }).containsExactly(1L to 0, 8)
    }

  @Test
  fun `backfill keeps the latest rank for a fingerprint only in the latest snapshot`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(9L to 0, 3, 75)), // old snapshot exists (a different fp)
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(3L to 0, 2, 90)), // latest: F3 at rank 2
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(3L to 0)) // F3 is only in the latest snapshot

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(0)
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(3L to 0, 2)
      assertThat(readSnapshot().mapValues { it.value.first }).containsExactly(3L to 0, 2)
    }

  @Test
  fun `backfill adds a brand-new fingerprint to both the day-only and the snapshot`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(9L to 0, 3, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(8L to 0, 0, 90)), // latest holds rank 0
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(4L to 0)) // F4 is in neither snapshot

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(0)
      // rank 0 is taken in the loaded latest cumulative, so F4 gets the next free rank 1.
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(4L to 0, 1)
      // The new fingerprint is persisted in the snapshot so a later upload will not re-rank it.
      assertThat(readSnapshot().mapValues { it.value.first })
        .containsExactly(8L to 0, 0, 4L to 0, 1)
    }

  @Test
  fun `a fingerprint new in a backfill keeps its rank on a later forward upload`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(9L to 0, 3, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      // Backfill Day 80 introduces a brand-new fingerprint (in neither snapshot).
      val backfillKey = writePhase0(listOf(7L to 0), key = "phase0/backfill")
      val backfillResult =
        ranker(maxEventDate = epochDayToDate(80), upload = UPLOAD)
          .rank(POOL, backfillKey, rankedSize = 100)
      assertThat(backfillResult.backfill).isTrue()
      val backfillRank = readSnapshot(UPLOAD).getValue(7L to 0).first

      // A later forward upload (Day 101) must renew it at the same rank, not re-rank it.
      val forwardKey = writePhase0(listOf(7L to 0), key = "phase0/forward")
      val forwardResult =
        ranker(maxEventDate = epochDayToDate(101), upload = UPLOAD2)
          .rank(POOL, forwardKey, rankedSize = 100)

      assertThat(forwardResult.backfill).isFalse()
      assertThat(forwardResult.renewed).isEqualTo(1) // renewed, not re-allocated
      assertThat(forwardResult.allocated).isEqualTo(0)
      assertThat(readSnapshot(UPLOAD2).getValue(7L to 0).first).isEqualTo(backfillRank)
    }

  @Test
  fun `an upload older than the retention window fails loud instead of silently re-ranking`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(7L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(5L to 0))

      // 100 - 60 = 40 > RETENTION_DAYS (30): the original rank has already aged out (Problem 3), so
      // the dispatch fails loudly rather than silently forward-appending.
      val exception =
        assertFailsWith<OutOfRetentionBackfillException> {
          ranker(maxEventDate = epochDayToDate(60)).rank(POOL, key, rankedSize = 100)
        }
      assertThat(exception).hasMessageThat().contains("out-of-retention backfill")
      // No SNAPSHOT was written for the rejected dispatch.
      assertThat(hasUploadRow(RankIndexBlob.BlobType.SNAPSHOT)).isFalse()
    }

  @Test
  fun `backfill keeps the shared rank when the old and latest snapshots agree`() =
    runBlocking<Unit> {
      // The common case: a stable fingerprint holds the same rank in both snapshots.
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(1)
      assertThat(result.backfillRankCollisions).isEqualTo(0) // old == latest, no divergence
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(1L to 0, 5)
      assertThat(readSnapshot().mapValues { it.value.first }).containsExactly(1L to 0, 5)
    }

  @Test
  fun `backfill labels with the old rank but gives a fresh snapshot rank when the old slot is taken`() =
    runBlocking<Unit> {
      // F1 held rank 5 in the old snapshot, then aged out; rank 5 is now Bob's in the latest.
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 5, 90)), // Bob (2L) holds rank 5 now
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0)) // backfill F1

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(1)
      assertThat(result.backfillRankCollisions).isEqualTo(1)
      // The backfilled day is labeled with the original rank 5 (shared with Bob — accepted
      // undercount)...
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(1L to 0, 5)
      // ...but the cumulative gives F1 a fresh rank so it never shares Bob's rank going forward.
      assertThat(readSnapshot().mapValues { it.value.first })
        .containsExactly(2L to 0, 5, 1L to 0, 0)
    }

  @Test
  fun `backfill is active at exactly the retention-window boundary`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 65)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(65),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      // 100 - 70 == RETENTION_DAYS (30): on the boundary, still a backfill.
      val result = ranker(maxEventDate = epochDayToDate(70)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(1)
    }

  @Test
  fun `a backfill one day past the retention window fails loud`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 60)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(60),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      // 100 - 69 == RETENTION_DAYS + 1 (31): one day past the window — out of retention, fail loud.
      assertFailsWith<OutOfRetentionBackfillException> {
        ranker(maxEventDate = epochDayToDate(69)).rank(POOL, key, rankedSize = 100)
      }
    }

  @Test
  fun `backfill replays the closest older snapshot when several exist`() =
    runBlocking<Unit> {
      // Two snapshots are older than the backfilled day; the closer (Day 60) must win over Day 40.
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 3, 38)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upFar",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(40),
      )
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 7, 58)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upMid",
        createTimeSeconds = 3L,
        maxEventDate = epochDayToDate(60),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      val result = ranker(maxEventDate = epochDayToDate(70)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      // F1's rank comes from the Day-60 snapshot (7), not the Day-40 one (3).
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(1L to 0, 7)
    }

  @Test
  fun `backfill ignores old-snapshot fingerprints absent from today`() =
    runBlocking<Unit> {
      // The old snapshot holds F1 (backfilled today) and F99 (NOT in today). Only the intersection
      // with today is loaded, so F99 must not leak into the day-only delta or the cumulative.
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 75), Triple(99L to 0, 6, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      val result = ranker(maxEventDate = epochDayToDate(80)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isTrue()
      assertThat(result.backfillReusedOldRank).isEqualTo(1)
      // F1 reclaims its old rank 5; F99 (old-snapshot only) appears nowhere.
      assertThat(readDayOnly().mapValues { it.value.first }).containsExactly(1L to 0, 5)
      assertThat(readSnapshot().mapValues { it.value.first })
        .containsExactly(2L to 0, 0, 1L to 0, 5)
    }

  @Test
  fun `backfill records the full old-snapshot entry count though only the intersection is held`() =
    runBlocking<Unit> {
      val metricReader = InMemoryMetricReader.create()
      val meterProvider = SdkMeterProvider.builder().registerMetricReader(metricReader).build()
      val metrics = VidRankBuilderMetrics(meterProvider.get("test"))

      // The old snapshot has three fingerprints; only F1 also appears in today's backfill.
      seedPriorSnapshot(
        listOf(Triple(1L to 0, 5, 75), Triple(98L to 0, 6, 75), Triple(99L to 0, 7, 75)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upOld",
        createTimeSeconds = 1L,
        maxEventDate = epochDayToDate(75),
      )
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      ranker(maxEventDate = epochDayToDate(80), metrics = metrics).rank(POOL, key, rankedSize = 100)

      // The histogram reports the full old-snapshot size (3), not the in-heap intersection (1).
      val metric =
        metricReader.collectAllMetrics().single {
          it.name == "edpa.vid_rank_builder.backfill_old_snapshot_entries"
        }
      val point = metric.histogramData.points.single()
      assertThat(point.count).isEqualTo(1) // recorded once
      assertThat(point.sum).isEqualTo(3.0) // full old-snapshot fingerprint count
    }

  @Test
  fun `an upload on the latest event date is not a backfill`() =
    runBlocking<Unit> {
      seedPriorSnapshot(
        listOf(Triple(2L to 0, 0, 90)),
        uploadName = "dataProviders/dp/rawImpressionUploads/upLatest",
        createTimeSeconds = 5L,
        maxEventDate = epochDayToDate(100),
      )
      val key = writePhase0(listOf(1L to 0))

      // Same event date as the latest snapshot: forward append, not a backfill.
      val result = ranker(maxEventDate = epochDayToDate(100)).rank(POOL, key, rankedSize = 100)

      assertThat(result.backfill).isFalse()
    }

  companion object {
    private fun pack(fps: List<Pair<Long, Int>>): ByteString {
      val bytes = ByteArray(fps.size * 12)
      fps.forEachIndexed { i, (hi, lo) ->
        UserIdDigestBytes.writeHi(bytes, i * 12, hi)
        UserIdDigestBytes.writeLo(bytes, i * 12 + 8, lo)
      }
      return ByteString.copyFrom(bytes)
    }

    private fun decode(records: List<RankIndexMap>): Map<Pair<Long, Int>, Pair<Int, Int>> {
      val out = mutableMapOf<Pair<Long, Int>, Pair<Int, Int>>()
      for (record in records) {
        val fps = record.fingerprints
        for (i in 0 until record.ranksCount) {
          val hi = UserIdDigestBytes.readHi(fps, i * 12)
          val lo = UserIdDigestBytes.readLo(fps, i * 12 + 8)
          out[hi to lo] =
            record.getRanks(i) to
              LastSeenDayBytes.read(record.lastSeenDays, i * LastSeenDayBytes.WIDTH)
        }
      }
      return out
    }

    private fun epochDayToDate(epochDay: Int): Date {
      val d = LocalDate.ofEpochDay(epochDay.toLong())
      return date {
        year = d.year
        month = d.monthValue
        day = d.dayOfMonth
      }
    }

    private fun epochDayOf(d: Date): Long = LocalDate.of(d.year, d.month, d.day).toEpochDay()

    private fun matchesParent(name: String, parent: String): Boolean =
      if (parent.endsWith("/-")) true else name.startsWith("$parent/")
  }

  /** In-memory fake of the `RankIndexBlobService` honoring parent wildcard + filters. */
  private class FakeRankIndexBlobs {
    val rows = mutableListOf<RankIndexBlob>()
    private var clock = 10L
    private val byRequestId = mutableMapOf<String, RankIndexBlob>()
    val attempts = mutableListOf<List<RankIndexBlob>>()
    val destinations = mutableMapOf<String, Pair<String, String>>()
    var beginFailure: Status? = null
    var loseCreateResponse = false
    var loseAdmissionResponse = false
    var onAdmission: (() -> Unit)? = null
    val createRequestIds = mutableListOf<String>()
    val admissionRequestIds = mutableListOf<String>()
    private val allocationIds = mutableMapOf<String, String>()
    var initialGate: CountDownLatch? = null
    var replayConflictStatus: Status = Status.ALREADY_EXISTS
    var onReplayConflict: (() -> Unit)? = null
    private var gateReads = 0

    fun seed(row: RankIndexBlob) {
      rows.add(row)
    }

    val stub: RankIndexBlobServiceCoroutineStub = mock {
      onBlocking { createRankIndexPublicationAttempt(any(), any()) } doAnswer
        { invocation ->
          beginFailure?.let { throw it.asException() }
          val request = invocation.getArgument<CreateRankIndexPublicationAttemptRequest>(0)
          synchronized(this@FakeRankIndexBlobs) {
            check(request.requestId.isNotEmpty())
            val root = request.rankIndexPublicationAttempt.storageRoot
            check(root == RANK_ROOT)
            createRequestIds += request.requestId
            val suffix = allocationIds.getOrPut(request.requestId) { UUID.randomUUID().toString() }
            val snapshot = "$root/snapshot/$suffix"
            val dayOnly = "$root/dayOnly/$suffix"
            destinations[suffix] = snapshot to dayOnly
            if (loseCreateResponse) {
              loseCreateResponse = false
              throw Status.UNAVAILABLE.asException()
            }
            rankIndexPublicationAttempt {
              name = "${request.parent}/rankIndexPublicationAttempts/$suffix"
              snapshotUri = snapshot
              dayOnlyUri = dayOnly
            }
          }
        }
      onBlocking { admitRankIndexPublicationAttempt(any(), any()) } doAnswer
        { invocation ->
          val id =
            invocation
              .getArgument<
                org.wfanet.measurement.edpaggregator.v1alpha.AdmitRankIndexPublicationAttemptRequest
              >(
                0
              )
              .requestId
          synchronized(this@FakeRankIndexBlobs) {
            admissionRequestIds += id
            onAdmission?.invoke()
            if (loseAdmissionResponse) {
              loseAdmissionResponse = false
              throw Status.UNAVAILABLE.asException()
            }
          }
          rankIndexPublicationAttempt {}
        }
      onBlocking { listRankIndexBlobs(any(), any()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<ListRankIndexBlobsRequest>(0)
          val filter = request.filter
          val gate = initialGate
          val wait =
            synchronized(this@FakeRankIndexBlobs) {
              gate != null &&
                request.parent == UPLOAD &&
                filter.blobType == RankIndexBlob.BlobType.SNAPSHOT &&
                gateReads++ < 2
            }
          if (wait) {
            checkNotNull(gate).countDown()
            check(gate.await(10, TimeUnit.SECONDS)) { "Rank attempts did not enter together" }
            return@doAnswer listRankIndexBlobsResponse {}
          }
          val matched =
            synchronized(this@FakeRankIndexBlobs) { rows.toList() }
              .filter { row ->
                matchesParent(row.name, request.parent) &&
                  row.blobType == filter.blobType &&
                  (filter.cmmsModelLine.isEmpty() || row.cmmsModelLine == filter.cmmsModelLine) &&
                  (!filter.hasPoolOffset() || row.poolOffset == filter.poolOffset) &&
                  (!filter.hasMaxEventDateOnOrBefore() ||
                    epochDayOf(row.maxEventDate) <= epochDayOf(filter.maxEventDateOnOrBefore))
              }
          listRankIndexBlobsResponse { rankIndexBlobs += matched }
        }
      onBlocking { batchCreateRankIndexBlobs(any(), any()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<BatchCreateRankIndexBlobsRequest>(0)
          synchronized(this@FakeRankIndexBlobs) {
            val keys = request.requestsList.map { it.rankIndexBlob.blobUri }
            val ids = request.publicationAttempt.substringAfterLast('/')
            val expected = destinations.getValue(ids)
            check(
              keys ==
                listOf(expected.first, expected.second).map {
                  it.removePrefix("gs://rank-test-bucket/")
                }
            )
            attempts += request.requestsList.map { it.rankIndexBlob }
            val pending = mutableMapOf<String, RankIndexBlob>()
            val commitTime = timestamp {
              seconds = maxOf(clock, (rows.maxOfOrNull { it.createTime.seconds } ?: 0L) + 1L)
            }
            clock = commitTime.seconds + 1L
            val created =
              request.requestsList.map { createRequest ->
                val existing = byRequestId[createRequest.requestId]
                if (existing != null) {
                  val blob = createRequest.rankIndexBlob
                  val matches =
                    existing.cmmsModelLine == blob.cmmsModelLine &&
                      existing.blobType == blob.blobType &&
                      existing.poolOffset == blob.poolOffset &&
                      existing.blobUri == blob.blobUri &&
                      existing.blobChecksum == blob.blobChecksum &&
                      existing.encryptedDek == blob.encryptedDek &&
                      existing.maxEventDate == blob.maxEventDate
                  if (!matches) {
                    onReplayConflict?.invoke()
                    throw replayConflictStatus.asException()
                  }
                  existing.copy { clearDeleteTime() }
                } else
                  pending.getOrPut(createRequest.requestId) {
                    val blob = createRequest.rankIndexBlob
                    val conflict =
                      (rows + pending.values).any {
                        matchesParent(it.name, request.parent) &&
                          it.cmmsModelLine == blob.cmmsModelLine &&
                          it.blobType == blob.blobType &&
                          it.poolOffset == blob.poolOffset
                      }
                    if (conflict) throw Status.ALREADY_EXISTS.asException()
                    blob.copy {
                      name =
                        "${request.parent}/rankIndexBlobs/${blobType.name}-$poolOffset-${clock++}"
                      createTime = commitTime
                    }
                  }
              }
            byRequestId.putAll(pending)
            rows.addAll(pending.values)
            batchCreateRankIndexBlobsResponse { rankIndexBlobs += created }
          }
        }
      onBlocking { deleteRankIndexBlob(any(), any()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<DeleteRankIndexBlobRequest>(0)
          rows.removeAll { it.name == request.name }
          rankIndexBlob {}
        }
    }
  }
}
