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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.auth.oauth2.AccessToken
import com.google.auth.oauth2.GoogleCredentials
import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.SpannerOptions
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Value
import com.google.cloud.spanner.connection.SpannerPool
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.type.Date
import io.grpc.Status
import io.grpc.StatusException
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.time.Instant
import java.util.UUID
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.Assert.assertThrows
import org.junit.Assume.assumeNotNull
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.Description
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.db.liquibase.Liquibase
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertRankIndexBlob
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.internal.testing.RankIndexBlobServiceTest
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulator
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlob
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RankIndexPublicationAttempt
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.admitRankIndexPublicationAttemptRequest
import org.wfanet.measurement.internal.edpaggregator.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.createRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.createRankIndexPublicationAttemptRequest
import org.wfanet.measurement.internal.edpaggregator.deleteRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.encryptedDek
import org.wfanet.measurement.internal.edpaggregator.listRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.listRankIndexPublicationAttemptsRequest
import org.wfanet.measurement.internal.edpaggregator.rankIndexBlob

class SpannerRankIndexBlobServiceTest : RankIndexBlobServiceTest() {
  private val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)
  private val managedDatabase = managedInstance?.let(::ManagedRankPublicationDatabaseRule)
  private val databaseClient: AsyncDatabaseClient
    get() = managedDatabase?.databaseClient ?: spannerDatabase.databaseClient

  private val internalServer = GrpcTestServerRule {
    addService(SpannerRankIndexBlobService(databaseClient))
  }
  private lateinit var publisherTime: suspend () -> Instant
  private lateinit var cleanerTime: suspend () -> Instant
  private var publisherLocked: suspend () -> Unit = {}
  private var cleanerLocked: suspend () -> Unit = {}
  private val publisherServer = raceServer({ publisherTime() }, { publisherLocked() })
  private val cleanerServer = raceServer({ cleanerTime() }, { cleanerLocked() })
  private val publisher = RankIndexBlobServiceCoroutineStub(publisherServer.channel)
  private val cleaner = RankIndexBlobServiceCoroutineStub(cleanerServer.channel)

  @get:Rule
  val serviceRules: TestRule =
    chainRulesSequentially(
      managedDatabase ?: spannerDatabase,
      internalServer,
      publisherServer,
      cleanerServer,
    )

  private fun raceServer(time: suspend () -> Instant, locked: suspend () -> Unit) =
    GrpcTestServerRule {
      addService(
        SpannerRankIndexBlobService(
          databaseClient,
          readPublicationTime = { time() },
          onPublicationAttemptLocked = locked,
        )
      )
    }

  private var nextUploadId: Long = 1L
  private var nextModelLineId: Long = 1L
  private val uploadIdsByResourceId = mutableMapOf<String, Long>()
  private val modelLineIdsByUploadAndCmms = mutableMapOf<Pair<String, String>, Long>()

  override fun newService(
    idGenerator: IdGenerator
  ): RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase {
    return SpannerRankIndexBlobService(databaseClient, idGenerator = idGenerator)
  }

  override suspend fun createParentUpload(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
  ) {
    val uploadId = nextUploadId++
    val uploadMutation =
      Mutation.newInsertBuilder("RawImpressionUpload")
        .set("DataProviderResourceId")
        .to(dataProviderResourceId)
        .set("RawImpressionUploadId")
        .to(uploadId)
        .set("RawImpressionUploadResourceId")
        .to(rawImpressionUploadResourceId)
        .set("DoneBlobUri")
        .to("gs://bucket/done")
        .set("State")
        .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED))
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    uploadIdsByResourceId[rawImpressionUploadResourceId] = uploadId
    val modelLineMutations =
      MODEL_LINES.map { cmmsModelLine ->
        val modelLineId = nextModelLineId++
        modelLineIdsByUploadAndCmms[rawImpressionUploadResourceId to cmmsModelLine] = modelLineId
        Mutation.newInsertBuilder("RawImpressionUploadModelLine")
          .set("DataProviderResourceId")
          .to(dataProviderResourceId)
          .set("RawImpressionUploadId")
          .to(uploadId)
          .set("RawImpressionUploadModelLineId")
          .to(modelLineId)
          .set("RawImpressionUploadModelLineResourceId")
          .to("ml-${UUID.randomUUID()}")
          .set("CmmsModelLine")
          .to(cmmsModelLine)
          .set("State")
          .to(
            Value.protoEnum(
              RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING
            )
          )
          .set("PoolOffsets")
          .toInt64Array(emptyList())
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      }
    databaseClient.write(listOf(uploadMutation) + modelLineMutations)
  }

  override suspend fun seedBlobs(
    provider: String,
    upload: String,
    blobs: List<RankIndexBlob>,
  ): List<RankIndexBlob> {
    val transaction = databaseClient.readWriteTransaction()
    val seeded =
      transaction.run { context ->
        blobs.map { blob ->
          val id = "rib-seeded-%08d".format(++nextRankId)
          context.insertRankIndexBlob(
            uploadIdsByResourceId.getValue(upload),
            nextRankId,
            id,
            provider,
            UUID.randomUUID().toString(),
            blob,
          )
          blob.copy {
            dataProviderResourceId = provider
            rawImpressionUploadResourceId = upload
            rankIndexBlobResourceId = id
          }
        }
      }
    val commitTime = transaction.getCommitTimestamp().toProto()
    return seeded.map { it.copy { createTime = commitTime } }
  }

  private var nextRankId = 0L

  @Test
  fun expiredAttemptIsListedAndCannotRegisterEitherFile() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val now = Instant.parse("2026-12-14T10:00:00Z")
    publisherTime = { now }
    cleanerTime = { now }
    val attempt = beginAttempt()
    val deadline =
      Instant.ofEpochSecond(attempt.expireTime.seconds, attempt.expireTime.nanos.toLong())
    assertThat(deadline).isEqualTo(now.plusSeconds(86400))
    val request = batch(attempt)
    assertThat(
        cleaner.listRankIndexPublicationAttempts(expiredRequest()).rankIndexPublicationAttemptsList
      )
      .isEmpty()

    publisherTime = { deadline }
    cleanerTime = publisherTime
    assertThat(
        cleaner.listRankIndexPublicationAttempts(expiredRequest()).rankIndexPublicationAttemptsList
      )
      .containsExactly(attempt.copy { state = RankIndexPublicationAttempt.State.EXPIRED })
    repeat(2) {
      val error =
        assertThrows(StatusException::class.java) {
          runBlocking { publisher.batchCreateRankIndexBlobs(request) }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }
    assertThat(rankBlobUris()).isEmpty()
  }

  @Test
  fun successfulAdmissionReplaysAcrossExpiryWhenFirstResponseIsLost() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    publisherTime = { OPEN_TIME }
    val attempt = createAttempt()
    val unadmittedAttempt = createAttempt()
    val deadline =
      Instant.ofEpochSecond(attempt.expireTime.seconds, attempt.expireTime.nanos.toLong())
    val request = admitRankIndexPublicationAttemptRequest {
      dataProviderResourceId = PROVIDER
      rawImpressionUploadResourceId = UPLOAD
      attemptId = attempt.attemptId
      requestId = UUID.randomUUID().toString()
    }
    val differentRequest = request.copy { requestId = UUID.randomUUID().toString() }

    publisherTime = { deadline.minusNanos(1) }
    val original = publisher.admitRankIndexPublicationAttempt(request)
    assertThat(original).isEqualTo(attempt)
    val differentIdError =
      assertThrows(StatusException::class.java) {
        runBlocking { publisher.admitRankIndexPublicationAttempt(differentRequest) }
      }
    assertThat(differentIdError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    // The first RPC committed, but the worker retries as if it never got its response.
    publisherTime = { deadline }
    assertThat(publisher.admitRankIndexPublicationAttempt(request)).isEqualTo(original)
    for (rejected in
      listOf(differentRequest, request.copy { attemptId = unadmittedAttempt.attemptId })) {
      val error =
        assertThrows(StatusException::class.java) {
          runBlocking { publisher.admitRankIndexPublicationAttempt(rejected) }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }
    val registrationError =
      assertThrows(StatusException::class.java) {
        runBlocking { publisher.batchCreateRankIndexBlobs(batch(attempt)) }
      }
    assertThat(registrationError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    cleanerTime = { deadline }
    assertThat(
        cleaner.listRankIndexPublicationAttempts(expiredRequest()).rankIndexPublicationAttemptsList
      )
      .containsExactly(
        attempt.copy { state = RankIndexPublicationAttempt.State.EXPIRED },
        unadmittedAttempt.copy { state = RankIndexPublicationAttempt.State.EXPIRED },
      )
    assertThat(rankBlobUris()).isEmpty()
  }

  @Test
  fun registeredPairStaysOutOfCleanupEvenWithoutAttemptCommitTime() =
    runBlocking<Unit> {
      createParentUpload(PROVIDER, UPLOAD)
      publisherTime = { OPEN_TIME }
      val attempt = beginAttempt()
      publisher.batchCreateRankIndexBlobs(batch(attempt))
      // Simulate the persisted state left when an old server handles BatchCreate.
      databaseClient.write(
        listOf(
          Mutation.newUpdateBuilder("RankIndexPublicationAttempt")
            .set("DataProviderResourceId")
            .to(PROVIDER)
            .set("AttemptId")
            .to(attempt.attemptId)
            .set("CommitTime")
            .to(Value.timestamp(null))
            .build()
        )
      )
      cleanerTime = { CLOSED_TIME }
      assertThat(
          cleaner
            .listRankIndexPublicationAttempts(expiredRequest())
            .rankIndexPublicationAttemptsList
        )
        .isEmpty()
      assertThat(rankBlobUris()).hasSize(2)
    }

  @Test
  fun managedDestinationsCanOnlyBeRegisteredWithTheExactOpenAttempt() =
    runBlocking<Unit> {
      createParentUpload(PROVIDER, UPLOAD)
      publisherTime = { OPEN_TIME }
      val attempt = beginAttempt()
      val request = batch(attempt)
      val item = request.getRequests(0)
      val rank = item.rankIndexBlob
      createParentUpload(PROVIDER, "other-upload")
      val wrongOwner =
        request.copy {
          rawImpressionUploadResourceId = "other-upload"
          requests.clear()
          requests.addAll(
            request.requestsList.map { it.copy { rawImpressionUploadResourceId = "other-upload" } }
          )
        }
      val wrongOwnerError =
        assertThrows(StatusException::class.java) {
          runBlocking { publisher.batchCreateRankIndexBlobs(wrongOwner) }
        }
      assertThat(wrongOwnerError.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      val altered =
        listOf(
          rank.copy { blobUri += "-wrong" },
          rank.copy { poolOffset++ },
          rank.copy { cmmsModelLine = MODEL_LINES.last() },
        )
      for (wrong in altered) {
        val wrongRequest =
          request.toBuilder().setRequests(0, item.copy { rankIndexBlob = wrong }).build()
        val error =
          assertThrows(StatusException::class.java) {
            runBlocking { publisher.batchCreateRankIndexBlobs(wrongRequest) }
          }
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      }
      val single =
        assertThrows(StatusException::class.java) {
          runBlocking { publisher.createRankIndexBlob(item) }
        }
      assertThat(single.status.code).isEqualTo(Status.Code.UNIMPLEMENTED)
      val legacy =
        assertThrows(StatusException::class.java) {
          runBlocking {
            publisher.batchCreateRankIndexBlobs(request.copy { clearPublicationAttemptId() })
          }
        }
      assertThat(legacy.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(rankBlobUris()).isEmpty()
      cleanerTime = { CLOSED_TIME }
      assertThat(
          cleaner
            .listRankIndexPublicationAttempts(expiredRequest())
            .rankIndexPublicationAttemptsList
        )
        .containsExactly(attempt.copy { state = RankIndexPublicationAttempt.State.EXPIRED })
      publisher.batchCreateRankIndexBlobs(request)
      assertThat(rankBlobUris()).hasSize(2)
    }

  @Test
  fun pendingButUnadmittedAttemptCannotRegister() =
    runBlocking<Unit> {
      createParentUpload(PROVIDER, UPLOAD)
      publisherTime = { OPEN_TIME }
      val attempt = beginAttempt(admit = false)
      assertPublicationClosed { publisher.batchCreateRankIndexBlobs(batch(attempt)) }
      assertThat(rankBlobUris()).isEmpty()
    }

  @Test
  fun committedPairStaysOutOfCleanupAndReplaysAfterExpiry() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val now = Instant.parse("2026-12-14T10:00:00Z")
    publisherTime = { now }
    cleanerTime = { now }
    val attempt = beginAttempt()
    val loser = beginAttempt()
    val request = batch(attempt)
    val response = publisher.batchCreateRankIndexBlobs(request)
    assertThat(response.rankIndexBlobsList.map { it.blobUri })
      .containsExactlyElementsIn(rankBlobUris())

    publisherTime = { now.plusSeconds(86400) }
    cleanerTime = publisherTime
    assertThat(
        cleaner.listRankIndexPublicationAttempts(expiredRequest()).rankIndexPublicationAttemptsList
      )
      .containsExactly(loser.copy { state = RankIndexPublicationAttempt.State.EXPIRED })
    assertThat(publisher.batchCreateRankIndexBlobs(request)).isEqualTo(response)
  }

  @Test
  fun committedPairReplaysOriginalPayloadAfterBothRowsAreSoftDeleted() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    publisherTime = { OPEN_TIME }
    val request = batch(beginAttempt())
    val original = publisher.batchCreateRankIndexBlobs(request)
    for (blob in original.rankIndexBlobsList) {
      publisher.deleteRankIndexBlob(
        deleteRankIndexBlobRequest {
          dataProviderResourceId = PROVIDER
          rawImpressionUploadResourceId = UPLOAD
          rankIndexBlobResourceId = blob.rankIndexBlobResourceId
        }
      )
    }
    assertThat(publisher.batchCreateRankIndexBlobs(request)).isEqualTo(original)

    for ((index, item) in request.requestsList.withIndex()) {
      val blob = item.rankIndexBlob
      val variants =
        listOf(
          blob.copy { blobUri += "/different" } to Status.Code.INVALID_ARGUMENT,
          blob.copy { poolOffset = 1 } to Status.Code.INVALID_ARGUMENT,
          blob.copy { cmmsModelLine = MODEL_LINES[1] } to Status.Code.INVALID_ARGUMENT,
          blob.copy { blobType = request.getRequests(1 - index).rankIndexBlob.blobType } to
            Status.Code.INVALID_ARGUMENT,
          blob.copy { blobChecksum = ByteString.copyFromUtf8("different-checksum") } to
            Status.Code.ALREADY_EXISTS,
          blob.copy {
            encryptedDek = encryptedDek { ciphertext = ByteString.copyFromUtf8("different-dek") }
          } to Status.Code.ALREADY_EXISTS,
          blob.copy { maxEventDate = maxEventDate.toBuilder().setYear(2027).build() } to
            Status.Code.ALREADY_EXISTS,
        )
      for ((changed, expected) in variants) {
        val retry =
          request.toBuilder().setRequests(index, item.copy { rankIndexBlob = changed }).build()
        val error =
          assertThrows(StatusException::class.java) {
            runBlocking { publisher.batchCreateRankIndexBlobs(retry) }
          }
        assertThat(error.status.code).isEqualTo(expected)
      }
    }

    assertThat(publisher.batchCreateRankIndexBlobs(request)).isEqualTo(original)
    val stored =
      publisher
        .listRankIndexBlobs(
          listRankIndexBlobsRequest {
            dataProviderResourceId = PROVIDER
            rawImpressionUploadResourceId = UPLOAD
            showDeleted = true
          }
        )
        .rankIndexBlobsList
    assertThat(stored.map { it.rankIndexBlobResourceId })
      .containsExactlyElementsIn(original.rankIndexBlobsList.map { it.rankIndexBlobResourceId })
    assertThat(stored.all { it.hasDeleteTime() }).isTrue()
  }

  @Test
  fun sameExpiryPageResumesWithTheOriginalFiltersAndScanTime() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val now = Instant.parse("2026-12-14T10:00:00Z")
    publisherTime = { now }
    cleanerTime = { now.plusSeconds(86400) }
    val attempts =
      List(3) { beginAttempt().copy { state = RankIndexPublicationAttempt.State.EXPIRED } }
        .sortedBy { it.attemptId }
    publisherTime = { now.plusSeconds(1) }
    val later = beginAttempt()
    val first = cleaner.listRankIndexPublicationAttempts(expiredRequest().copy { pageSize = 2 })
    assertThat(first.rankIndexPublicationAttemptsList)
      .containsExactlyElementsIn(attempts.take(2))
      .inOrder()
    val next = expiredRequest().copy { pageToken = first.nextPageToken }
    cleanerTime = { now.plusSeconds(86401) }
    val second = cleaner.listRankIndexPublicationAttempts(next)
    assertThat(second.rankIndexPublicationAttemptsList).containsExactly(attempts.last())
    assertThat(second.hasNextPageToken()).isFalse()
    assertThat(
        cleaner.listRankIndexPublicationAttempts(expiredRequest()).rankIndexPublicationAttemptsList
      )
      .contains(later.copy { state = RankIndexPublicationAttempt.State.EXPIRED })
    val changedRequests =
      listOf(
        next.copy { dataProviderResourceId = "other-provider" },
        next.copy { rawImpressionUploadResourceId = UPLOAD },
        next.copy { storageBucket = "other-bucket" },
        next.copy { state = RankIndexPublicationAttempt.State.PENDING },
      )
    for (changedRequest in changedRequests) {
      val error =
        assertThrows(StatusException::class.java) {
          runBlocking { cleaner.listRankIndexPublicationAttempts(changedRequest) }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }
  }

  @Test
  fun `concurrent cleanup waits for admitted rank publication and preserves retries`() =
    runBlocking<Unit> {
      assumeNotNull(managedInstance)
      createParentUpload(PROVIDER, UPLOAD)
      publisherTime = { OPEN_TIME }
      val attempt = beginAttempt()
      val request = batch(attempt)
      withTimeout(30.seconds) {
        val admitted = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        publisherTime = {
          admitted.complete(Unit)
          release.await()
          OPEN_TIME
        }
        val cleanupStarted = CompletableDeferred<Unit>()
        cleanerTime = {
          cleanupStarted.complete(Unit)
          CLOSED_TIME
        }
        val publication = async { publisher.batchCreateRankIndexBlobs(request) }
        admitted.await()
        val cleanup =
          async(start = CoroutineStart.UNDISPATCHED) {
            cleaner.listRankIndexPublicationAttempts(expiredRequest())
          }
        try {
          cleanupStarted.await()
          assertThat(withTimeoutOrNull(2.seconds) { cleanup.await() }).isNull()
        } finally {
          release.complete(Unit)
        }
        val committed = publication.await()
        assertThat(cleanup.await().rankIndexPublicationAttemptsList).isEmpty()
        publisherTime = { CLOSED_TIME }
        assertThat(publisher.batchCreateRankIndexBlobs(request)).isEqualTo(committed)
        assertThat(rankBlobUris())
          .containsExactlyElementsIn(
            listOf(attempt.snapshotUri, attempt.dayOnlyUri).map { it.removePrefix("gs://bucket/") }
          )
      }
    }

  @Test
  fun `concurrent publication cannot register after locked cleanup selection`() =
    runBlocking<Unit> {
      assumeNotNull(managedInstance)
      createParentUpload(PROVIDER, UPLOAD)
      publisherTime = { OPEN_TIME }
      val attempt = beginAttempt()
      val request = batch(attempt)
      withTimeout(30.seconds) {
        val cleanupHasLock = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        cleanerTime = { CLOSED_TIME }
        cleanerLocked = {
          cleanupHasLock.complete(Unit)
          release.await()
        }
        val publisherHasLock = CompletableDeferred<Unit>()
        publisherTime = { CLOSED_TIME }
        publisherLocked = { publisherHasLock.complete(Unit) }
        val cleanup = async { cleaner.listRankIndexPublicationAttempts(expiredRequest()) }
        cleanupHasLock.await()
        val publication =
          async(start = CoroutineStart.UNDISPATCHED) {
            assertPublicationClosed { publisher.batchCreateRankIndexBlobs(request) }
          }
        try {
          assertThat(withTimeoutOrNull(2.seconds) { publisherHasLock.await() }).isNull()
        } finally {
          release.complete(Unit)
        }
        assertThat(cleanup.await().rankIndexPublicationAttemptsList)
          .containsExactly(attempt.copy { state = RankIndexPublicationAttempt.State.EXPIRED })
        publication.await()
        assertPublicationClosed { publisher.batchCreateRankIndexBlobs(request) }
        assertThat(rankBlobUris()).isEmpty()
      }
    }

  private suspend fun assertPublicationClosed(publish: suspend () -> Unit) {
    try {
      publish()
      throw AssertionError("The expired publication committed")
    } catch (e: StatusException) {
      assertThat(e.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }
  }

  private suspend fun beginAttempt(admit: Boolean = true) =
    createAttempt().also { attempt ->
      if (admit) {
        publisher.admitRankIndexPublicationAttempt(
          admitRankIndexPublicationAttemptRequest {
            dataProviderResourceId = PROVIDER
            rawImpressionUploadResourceId = UPLOAD
            attemptId = attempt.attemptId
            requestId = UUID.randomUUID().toString()
          }
        )
      }
    }

  private suspend fun createAttempt() =
    publisher.createRankIndexPublicationAttempt(
      createRankIndexPublicationAttemptRequest {
        requestId = UUID.randomUUID().toString()
        dataProviderResourceId = PROVIDER
        rawImpressionUploadResourceId = UPLOAD
        cmmsModelLine = MODEL_LINES.first()
        poolOffset = 0
        storageRoot = "gs://bucket"
      }
    )

  private fun expiredRequest() = listRankIndexPublicationAttemptsRequest {
    dataProviderResourceId = PROVIDER
    storageBucket = "bucket"
    state = RankIndexPublicationAttempt.State.EXPIRED
  }

  private suspend fun rankBlobUris(): List<String> =
    databaseClient.singleUse().use { context ->
      context
        .executeQuery(Statement.of("SELECT ARRAY(SELECT BlobUri FROM RankIndexBlob) AS Uris"))
        .first()
        .getStringList("Uris")
    }

  private fun batch(attempt: RankIndexPublicationAttempt) = batchCreateRankIndexBlobsRequest {
    dataProviderResourceId = PROVIDER
    rawImpressionUploadResourceId = UPLOAD
    publicationAttemptId = attempt.attemptId
    requests += create(attempt.snapshotUri.removePrefix("gs://bucket/"))
    requests += create(attempt.dayOnlyUri.removePrefix("gs://bucket/"), dayOnly = true)
  }

  private fun create(key: String, dayOnly: Boolean = false) = createRankIndexBlobRequest {
    dataProviderResourceId = PROVIDER
    rawImpressionUploadResourceId = UPLOAD
    requestId = UUID.randomUUID().toString()
    rankIndexBlob = rankIndexBlob {
      blobType = if (dayOnly) BlobType.BLOB_TYPE_DAY_ONLY else BlobType.BLOB_TYPE_SNAPSHOT
      cmmsModelLine = MODEL_LINES.first()
      poolOffset = 0
      blobUri = key
      blobChecksum = ByteString.copyFromUtf8("test-checksum")
      maxEventDate = Date.newBuilder().setYear(2026).setMonth(12).setDay(11).build()
      encryptedDek = encryptedDek {}
    }
  }

  companion object {
    private const val PROVIDER = "cleanup-provider"
    private const val UPLOAD = "cleanup-upload"

    private val MODEL_LINES =
      listOf(
        "modelProviders/mp1/modelSuites/ms1/modelLines/ml1",
        "modelProviders/mp1/modelSuites/ms1/modelLines/ml2",
      )
    private val spannerEmulator = SpannerEmulatorRule()
    private val managedInstance = System.getenv("RANK_PUBLICATION_TEST_SPANNER_INSTANCE")

    // The two row-lock race tests require managed Spanner. To run them with disposable databases,
    // pass projects/PROJECT/instances/INSTANCE in RANK_PUBLICATION_TEST_SPANNER_INSTANCE.
    @get:ClassRule
    @JvmStatic
    val spannerClassRule: TestRule =
      if (managedInstance == null) spannerEmulator else TestRule { base, _ -> base }

    private val OPEN_TIME = Instant.parse("2026-01-01T00:00:00Z")
    private val CLOSED_TIME = Instant.parse("2026-01-02T00:06:00Z")
  }
}

/** Creates and drops only a uniquely named, disposable database on the selected test instance. */
private class ManagedRankPublicationDatabaseRule(private val instance: String) : TestRule {
  lateinit var databaseClient: AsyncDatabaseClient
    private set

  override fun apply(
    base: org.junit.runners.model.Statement,
    description: Description,
  ): org.junit.runners.model.Statement =
    object : org.junit.runners.model.Statement() {
      override fun evaluate() {
        require(
          description.methodName in
            setOf(
              "concurrent cleanup waits for admitted rank publication and preserves retries",
              "concurrent publication cannot register after locked cleanup selection",
            )
        ) {
          "Managed databases are only used for the two lock-order cases"
        }
        val path =
          requireNotNull(Regex("projects/([^/]+)/instances/([^/]+)").matchEntire(instance)) {
            "Set RANK_PUBLICATION_TEST_SPANNER_INSTANCE to projects/PROJECT/instances/INSTANCE"
          }
        val (projectId, instanceId) = path.destructured
        val databaseId = "rank-lock-${UUID.randomUUID().toString().take(12)}"
        val database = DatabaseId.of(projectId, instanceId, databaseId)
        // Read the schema first so the emulator helper initializes tracing for both clients.
        val ddl = schema
        val credentialFile = System.getenv("RANK_PUBLICATION_TEST_ACCESS_TOKEN_FILE")
        // Bazel on a restricted VM may need a short-lived user token instead of the
        // VM's default credential. Read it only in these explicitly selected managed tests.
        val service =
          if (credentialFile == null) buildSpanner(projectId)
          else
            SpannerOptions.newBuilder()
              .setProjectId(projectId)
              .setCredentials(
                GoogleCredentials.create(
                  AccessToken(Files.readString(Path.of(credentialFile)).trim(), null)
                )
              )
              .build()
              .service
        service.use { spanner ->
          val admin = spanner.databaseAdminClient
          val info =
            admin
              .newDatabaseBuilder(database)
              .setProtoDescriptors(ddl.protoDescriptors.toByteArray())
              .build()
          admin.createDatabase(info, ddl.statementsList).get()
          try {
            databaseClient = spanner.getAsyncDatabaseClient(database)
            base.evaluate()
          } finally {
            admin.dropDatabase(instanceId, databaseId)
          }
        }
      }
    }

  companion object {
    // Apply the real migrations in the emulator, then install the resulting DDL in one
    // managed operation. Running dozens of individual cloud DDL migrations per test is slow.
    private val schema by lazy {
      val project = "test-project"
      val instance = "test-instance"
      val database = "rank-schema"
      SpannerEmulator().use { emulator ->
        val host = emulator.start()
        try {
          val url = SpannerEmulator.buildJdbcConnectionString(host, project, instance, database)
          DriverManager.getConnection(url).use { connection ->
            Liquibase.update(connection, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)
          }
          buildSpanner(project, host).use {
            it.databaseAdminClient.getDatabaseDdlResponse(instance, database)
          }
        } finally {
          SpannerPool.closeSpannerPool()
        }
      }
    }
  }
}
