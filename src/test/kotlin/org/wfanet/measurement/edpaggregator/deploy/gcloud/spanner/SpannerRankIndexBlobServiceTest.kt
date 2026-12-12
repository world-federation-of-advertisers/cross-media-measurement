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

import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.type.Date
import io.grpc.Status
import java.time.Instant
import java.util.UUID
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.internal.testing.RankIndexBlobServiceTest
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.BlobType
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.checkRankIndexBlobCleanupRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.createRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.deleteRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.encryptedDek
import org.wfanet.measurement.internal.edpaggregator.rankIndexBlob

class SpannerRankIndexBlobServiceTest : RankIndexBlobServiceTest() {
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  private val internalServer = GrpcTestServerRule {
    addService(SpannerRankIndexBlobService(spannerDatabase.databaseClient))
  }
  @get:Rule val serviceRules: TestRule = chainRulesSequentially(spannerDatabase, internalServer)

  private var nextUploadId: Long = 1L
  private var nextModelLineId: Long = 1L
  private val uploadIdsByResourceId = mutableMapOf<String, Long>()
  private val modelLineIdsByUploadAndCmms = mutableMapOf<Pair<String, String>, Long>()

  override fun newService(
    idGenerator: IdGenerator
  ): RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase {
    val databaseClient: AsyncDatabaseClient = spannerDatabase.databaseClient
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
    spannerDatabase.databaseClient.write(listOf(uploadMutation) + modelLineMutations)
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
    spannerDatabase.databaseClient.write(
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
      val service =
        SpannerRankIndexBlobService(spannerDatabase.databaseClient, legacyPublicationClosed = false)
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
      val legacy =
        SpannerRankIndexBlobService(spannerDatabase.databaseClient, legacyPublicationClosed = false)
      val retired =
        SpannerRankIndexBlobService(spannerDatabase.databaseClient, legacyPublicationClosed = true)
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
  fun `cleanup refuses a key shared by two full model line names`() = runBlocking {
    createParentUpload(PROVIDER, UPLOAD)
    val competingLine = MODEL_LINES.last()
    spannerDatabase.databaseClient.write(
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
    val service = SpannerRankIndexBlobService(spannerDatabase.databaseClient)
    assertThat(
        service
          .checkRankIndexBlobCleanup(proof(attempt("attempt-v2/1-${UUID.randomUUID()}")))
          .eligible
      )
      .isFalse()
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
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()
  }
}
