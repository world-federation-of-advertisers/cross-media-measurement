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

import com.google.cloud.spanner.DatabaseId
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Statement
import com.google.cloud.spanner.Value
import com.google.cloud.spanner.connection.SpannerPool
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.type.Date
import io.grpc.Status
import io.grpc.StatusException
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
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.Description
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.db.liquibase.Liquibase
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.internal.testing.RankIndexBlobServiceTest
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.buildSpanner
import org.wfanet.measurement.gcloud.spanner.getAsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulator
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.batchCheckRankIndexBlobCleanupRequest
import org.wfanet.measurement.internal.edpaggregator.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.checkRankIndexBlobCleanupRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.createRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.deleteRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.encryptedDek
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
  private val publisherServer = raceServer { publisherTime() }
  private val cleanerServer = raceServer { cleanerTime() }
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

  private fun raceServer(time: suspend () -> Instant) = GrpcTestServerRule {
    addService(SpannerRankIndexBlobService(databaseClient, readPublicationTime = { time() }))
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

  override suspend fun setParentModelLineState(
    dataProviderResourceId: String,
    rawImpressionUploadResourceId: String,
    cmmsModelLine: String,
    state: RawImpressionUploadModelLineState,
  ) {
    val uploadId = checkNotNull(uploadIdsByResourceId[rawImpressionUploadResourceId])
    val modelLineId =
      checkNotNull(modelLineIdsByUploadAndCmms[rawImpressionUploadResourceId to cmmsModelLine])
    databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadModelLine")
          .set("DataProviderResourceId")
          .to(dataProviderResourceId)
          .set("RawImpressionUploadId")
          .to(uploadId)
          .set("RawImpressionUploadModelLineId")
          .to(modelLineId)
          .set("State")
          .to(Value.protoEnum(state))
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )
  }

  @Test
  fun `expired part of a rank batch leaves neither row registered`() =
    runBlocking<Unit> {
      createParentUpload(PROVIDER, UPLOAD)
      val service = SpannerRankIndexBlobService(databaseClient, legacyPublicationClosed = false)
      val activeSuffix = "attempt-v2/${Instant.now().epochSecond}-${UUID.randomUUID()}"
      val expiredDay = attempt("attempt-v2/1-${UUID.randomUUID()}", dayOnly = true)
      val activeSnapshot = attempt(activeSuffix)
      val activeDay = attempt(activeSuffix, dayOnly = true)
      assertThat(service.checkRankIndexBlobCleanup(proof(expiredDay)).eligible).isTrue()
      assertThat(service.checkRankIndexBlobCleanup(proof(activeSnapshot)).eligible).isFalse()

      val error =
        assertThrows(io.grpc.StatusRuntimeException::class.java) {
          runBlocking { service.batchCreateRankIndexBlobs(batch(activeSnapshot, expiredDay)) }
        }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      // An orphaned SNAPSHOT row would conflict here and prevent the valid pair from inserting.
      val valid = service.batchCreateRankIndexBlobs(batch(activeSnapshot, activeDay))
      assertThat(valid.rankIndexBlobsList.map { it.blobUri })
        .containsExactly(activeSnapshot, activeDay)
    }

  @Test
  fun `proof RPC uses the exact upload model line and GCS key`() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val api = RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(internalServer.channel)
    val candidate = proof(attempt("attempt-v2/1-${UUID.randomUUID()}"))
    assertThat(api.checkRankIndexBlobCleanup(candidate).eligible).isTrue()
    assertThat(
        api
          .checkRankIndexBlobCleanup(candidate.copy { cmmsModelLine = MODEL_LINES.last() })
          .eligible
      )
      .isFalse()
    assertThat(
        api
          .checkRankIndexBlobCleanup(candidate.copy { rawImpressionUploadResourceId = "missing" })
          .eligible
      )
      .isFalse()
  }

  @Test
  fun `legacy cutover preserves the original committed result and allows unmatched attempts`() =
    runBlocking {
      createParentUpload(PROVIDER, UPLOAD)
      val legacy = SpannerRankIndexBlobService(databaseClient, legacyPublicationClosed = false)
      val retired = SpannerRankIndexBlobService(databaseClient, legacyPublicationClosed = true)
      val suffix = "attempt/${UUID.randomUUID()}"
      val snapshot = attempt(suffix)
      val dayOnly = attempt(suffix, dayOnly = true)
      val originalRequest = batch(snapshot, dayOnly)
      val original = legacy.batchCreateRankIndexBlobs(originalRequest)
      assertThat(original.rankIndexBlobsList.map { it.blobUri }).containsExactly(snapshot, dayOnly)
      val loser = attempt("attempt/${UUID.randomUUID()}")
      assertThat(legacy.checkRankIndexBlobCleanup(proof(loser)).eligible).isFalse()
      assertThat(retired.checkRankIndexBlobCleanup(proof(loser)).eligible).isTrue()
      assertThat(retired.checkRankIndexBlobCleanup(proof(snapshot)).eligible).isFalse()
      assertThat(retired.checkRankIndexBlobCleanup(proof(dayOnly)).eligible).isFalse()
      original.rankIndexBlobsList.forEach { blob ->
        retired.deleteRankIndexBlob(
          deleteRankIndexBlobRequest {
            dataProviderResourceId = PROVIDER
            rawImpressionUploadResourceId = UPLOAD
            rankIndexBlobResourceId = blob.rankIndexBlobResourceId
          }
        )
      }
      assertThat(retired.checkRankIndexBlobCleanup(proof(snapshot)).eligible).isFalse()
      assertThat(retired.batchCreateRankIndexBlobs(originalRequest)).isEqualTo(original)
    }

  @Test
  fun batchCleanupChecksEachUriInOrderUnderOneOwnerProof() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val time = Instant.parse("2026-12-14T10:00:00Z")
    var timeReads = 0
    val service =
      SpannerRankIndexBlobService(
        databaseClient,
        legacyPublicationClosed = true,
        readPublicationTime = {
          timeReads++
          time
        },
      )
    val winnerSuffix = "attempt/" + UUID.randomUUID()
    val winner = attempt(winnerSuffix)
    SpannerRankIndexBlobService(databaseClient, legacyPublicationClosed = false)
      .batchCreateRankIndexBlobs(batch(winner, attempt(winnerSuffix, dayOnly = true)))
    val loser = attempt("attempt-v2/1-" + UUID.randomUUID())
    val stillOpen = attempt("attempt-v2/" + time.epochSecond + "-" + UUID.randomUUID())
    val outOfScope = loser.replace("/modelLine/ml1/", "/modelLine/other/")
    val outcome =
      service.batchCheckRankIndexBlobCleanup(
        batchCheckRankIndexBlobCleanupRequest {
          dataProviderResourceId = PROVIDER
          rawImpressionUploadResourceId = UPLOAD
          cmmsModelLine = MODEL_LINES.first()
          blobUris +=
            listOf(loser, winner, stillOpen, outOfScope, loser).map { "gs://bucket/" + it }
        }
      )
    assertThat(outcome.eligibleList).containsExactly(true, false, false, false, true).inOrder()
    assertThat(timeReads).isEqualTo(1)
  }

  @Test
  fun `cleanup refuses a key shared by two full model line names`() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val competingLine = MODEL_LINES.last()
    databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadModelLine")
          .set("DataProviderResourceId")
          .to(PROVIDER)
          .set("RawImpressionUploadId")
          .to(checkNotNull(uploadIdsByResourceId[UPLOAD]))
          .set("RawImpressionUploadModelLineId")
          .to(checkNotNull(modelLineIdsByUploadAndCmms[UPLOAD to competingLine]))
          .set("CmmsModelLine")
          .to("modelProviders/mp2/modelSuites/ms1/modelLines/ml1")
          .build()
      )
    )
    val service = SpannerRankIndexBlobService(databaseClient)
    assertThat(
        service
          .checkRankIndexBlobCleanup(proof(attempt("attempt-v2/1-${UUID.randomUUID()}")))
          .eligible
      )
      .isFalse()
  }

  @Test
  fun `concurrent cleanup waits for admitted rank publication and preserves retries`() =
    runBlocking<Unit> {
      createParentUpload(PROVIDER, UPLOAD)
      val suffix = "attempt-v2/${OPEN_TIME.epochSecond}-${UUID.randomUUID()}"
      val snapshot = attempt(suffix)
      val dayOnly = attempt(suffix, dayOnly = true)
      val request = batch(snapshot, dayOnly)
      withTimeout(30.seconds) {
        val admitted = CompletableDeferred<Unit>()
        val finishPublication = CompletableDeferred<Unit>()
        var timeReads = 0
        publisherTime = {
          // Both rows are admitted under the owner lock when this clock read returns.
          if (++timeReads == 2) {
            admitted.complete(Unit)
            finishPublication.await()
          }
          OPEN_TIME
        }
        val proofHasLock = CompletableDeferred<Unit>()
        cleanerTime = {
          proofHasLock.complete(Unit)
          CLOSED_TIME
        }
        val publication = async { publisher.batchCreateRankIndexBlobs(request) }
        admitted.await()
        val cleanup =
          async(start = CoroutineStart.UNDISPATCHED) {
            cleaner.batchCheckRankIndexBlobCleanup(batchProof(snapshot, dayOnly))
          }
        try {
          assertOwnerLockIsHeld(proofHasLock)
        } finally {
          finishPublication.complete(Unit)
        }
        val committed = publication.await()
        assertThat(cleanup.await().eligibleList).containsExactly(false, false)
        assertThat(cleaner.checkRankIndexBlobCleanup(proof(dayOnly)).eligible).isFalse()
        // Use an expired clock on replay to prove both request IDs were committed.
        assertThat(cleaner.batchCreateRankIndexBlobs(request)).isEqualTo(committed)
        assertThat(rankBlobUris()).containsExactly(snapshot, dayOnly)
      }
    }

  @Test
  fun `concurrent publication cannot register after the cleanup proof under the owner lock`() =
    runBlocking {
      createParentUpload(PROVIDER, UPLOAD)
      val suffix = "attempt-v2/${OPEN_TIME.epochSecond}-${UUID.randomUUID()}"
      val snapshot = attempt(suffix)
      val dayOnly = attempt(suffix, dayOnly = true)
      val request = batch(snapshot, dayOnly)
      withTimeout(30.seconds) {
        val proofHasLock = CompletableDeferred<Unit>()
        val finishProof = CompletableDeferred<Unit>()
        cleanerTime = {
          proofHasLock.complete(Unit)
          finishProof.await()
          CLOSED_TIME
        }
        val publicationHasLock = CompletableDeferred<Unit>()
        publisherTime = {
          publicationHasLock.complete(Unit)
          CLOSED_TIME
        }
        val cleanup = async {
          cleaner.batchCheckRankIndexBlobCleanup(batchProof(snapshot, dayOnly))
        }
        proofHasLock.await()
        val publication =
          async(start = CoroutineStart.UNDISPATCHED) {
            assertPublicationClosed { publisher.batchCreateRankIndexBlobs(request) }
          }
        try {
          assertOwnerLockIsHeld(publicationHasLock)
        } finally {
          finishProof.complete(Unit)
        }
        assertThat(cleanup.await().eligibleList).containsExactly(true, true)
        publication.await()
        assertPublicationClosed { publisher.batchCreateRankIndexBlobs(request) }
        assertThat(cleaner.checkRankIndexBlobCleanup(proof(dayOnly)).eligible).isTrue()
        assertThat(rankBlobUris()).isEmpty()
      }
    }

  private suspend fun assertOwnerLockIsHeld(contenderHasLock: CompletableDeferred<Unit>) {
    if (managedInstance != null) {
      // Managed Spanner locks rows; the emulator serializes writes even with FOR UPDATE removed.
      // Observe the blocked RPC while its counterpart intentionally holds the owner lock.
      assertThat(withTimeoutOrNull(2.seconds) { contenderHasLock.await() }).isNull()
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

  private suspend fun rankBlobUris(): List<String> =
    databaseClient.singleUse().use { context ->
      val result =
        context
          .executeQuery(Statement.of("SELECT ARRAY(SELECT BlobUri FROM RankIndexBlob) AS Uris"))
          .first()
      result.getStringList("Uris")
    }

  private fun attempt(suffix: String, dayOnly: Boolean = false): String {
    val kind = if (dayOnly) "dayOnly" else "snapshot"
    // The production writer uses a leading slash when its configured prefix is the bucket root.
    return "/upload/$UPLOAD/modelLine/ml1/$kind/subpoolOffset/0/$suffix"
  }

  private fun proof(key: String) = checkRankIndexBlobCleanupRequest {
    dataProviderResourceId = PROVIDER
    rawImpressionUploadResourceId = UPLOAD
    cmmsModelLine = MODEL_LINES.first()
    blobUri = "gs://bucket/$key"
  }

  private fun batchProof(vararg keys: String) = batchCheckRankIndexBlobCleanupRequest {
    dataProviderResourceId = PROVIDER
    rawImpressionUploadResourceId = UPLOAD
    cmmsModelLine = MODEL_LINES.first()
    blobUris += keys.map { "gs://bucket/" + it }
  }

  private fun batch(snapshot: String, dayOnly: String) = batchCreateRankIndexBlobsRequest {
    dataProviderResourceId = PROVIDER
    rawImpressionUploadResourceId = UPLOAD
    requests += create(snapshot)
    requests += create(dayOnly, dayOnly = true)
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

    // The same race assertions run by default in the emulator and can be repeated against a
    // disposable managed database: pass projects/PROJECT/instances/INSTANCE in the test env.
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
        val path =
          requireNotNull(Regex("projects/([^/]+)/instances/([^/]+)").matchEntire(instance)) {
            "Set RANK_PUBLICATION_TEST_SPANNER_INSTANCE to projects/PROJECT/instances/INSTANCE"
          }
        val (projectId, instanceId) = path.destructured
        val databaseId = "rank-lock-${UUID.randomUUID().toString().take(12)}"
        val database = DatabaseId.of(projectId, instanceId, databaseId)
        buildSpanner(projectId).use { spanner ->
          val admin = spanner.databaseAdminClient
          val info =
            admin
              .newDatabaseBuilder(database)
              .setProtoDescriptors(schema.protoDescriptors.toByteArray())
              .build()
          admin.createDatabase(info, schema.statementsList).get()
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
