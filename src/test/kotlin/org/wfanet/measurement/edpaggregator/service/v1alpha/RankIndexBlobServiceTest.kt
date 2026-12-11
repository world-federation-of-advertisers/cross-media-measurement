/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.kotlin.toByteStringUtf8
import com.google.rpc.errorInfo
import com.google.type.Date
import com.google.type.date
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import java.time.Instant
import java.util.UUID
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.api.ResourceKey
import org.wfanet.measurement.common.grpc.asRuntimeException
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.SpannerRankIndexBlobService
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.Errors
import org.wfanet.measurement.edpaggregator.service.RankIndexBlobKey
import org.wfanet.measurement.edpaggregator.service.RawImpressionUploadKey
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexPublicationAttempt
import org.wfanet.measurement.edpaggregator.v1alpha.admitRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchDeleteRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.deleteRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.encryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.getRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexPublicationAttemptsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRankIndexPublicationAttemptCleanedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRankIndexBlobsRequest as InternalBatchCreateRankIndexBlobsRequest
import org.wfanet.measurement.internal.edpaggregator.BatchCreateRankIndexBlobsResponse as InternalBatchCreateRankIndexBlobsResponse
import org.wfanet.measurement.internal.edpaggregator.CreateRankIndexBlobRequest as InternalCreateRankIndexBlobRequest
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlob as InternalRankIndexBlob
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase as InternalRankIndexBlobServiceCoroutineImplBase
import org.wfanet.measurement.internal.edpaggregator.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub as InternalRankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState

@RunWith(JUnit4::class)
class RankIndexBlobServiceTest {
  private var now = Instant.parse("2026-12-14T10:00:00Z")
  private lateinit var internalService: InternalRankIndexBlobServiceCoroutineImplBase
  private lateinit var service: RankIndexBlobService

  private var nextUploadId: Long = 1L
  private var nextModelLineId: Long = 1L
  private val uploadIdsByResourceId = mutableMapOf<String, Long>()
  private val modelLineIdsByUploadResourceId = mutableMapOf<String, Long>()

  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  val grpcTestServerRule = GrpcTestServerRule {
    val spannerDatabaseClient = spannerDatabase.databaseClient
    internalService =
      SpannerRankIndexBlobService(
        spannerDatabaseClient,
        EmptyCoroutineContext,
        readPublicationTime = { now },
      )
    addService(internalService)
    addService(RankIndexBlobService(InternalRankIndexBlobServiceCoroutineStub(channel)))
  }

  private lateinit var internalCreateFailure: StatusRuntimeException

  @get:Rule
  val failingBackend = GrpcTestServerRule {
    addService(
      object : InternalRankIndexBlobServiceCoroutineImplBase() {
        override suspend fun createRankIndexBlob(
          request: InternalCreateRankIndexBlobRequest
        ): InternalRankIndexBlob = throw internalCreateFailure

        override suspend fun batchCreateRankIndexBlobs(
          request: InternalBatchCreateRankIndexBlobsRequest
        ): InternalBatchCreateRankIndexBlobsResponse = throw internalCreateFailure
      }
    )
    addService(RankIndexBlobService(InternalRankIndexBlobServiceCoroutineStub(channel)))
  }

  @get:Rule
  val serverRuleChain: TestRule = chainRulesSequentially(spannerDatabase, grpcTestServerRule)

  @Before
  fun initService() {
    service =
      RankIndexBlobService(InternalRankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel))
  }

  private suspend fun createParentUpload(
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
    val modelLineId = nextModelLineId++
    modelLineIdsByUploadResourceId[rawImpressionUploadResourceId] = modelLineId
    val modelLineMutation =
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
        .to(CMMS_MODEL_LINE)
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
    spannerDatabase.databaseClient.write(listOf(uploadMutation, modelLineMutation))
  }

  private suspend fun setParentModelLineState(state: RawImpressionUploadModelLineState) {
    val uploadId = checkNotNull(uploadIdsByResourceId[RAW_IMPRESSION_UPLOAD_ID])
    val modelLineId = checkNotNull(modelLineIdsByUploadResourceId[RAW_IMPRESSION_UPLOAD_ID])
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadModelLine")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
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

  private suspend fun createBlob(
    poolOffset: Long = 0L,
    blobType: RankIndexBlob.BlobType = RankIndexBlob.BlobType.SNAPSHOT,
    cmmsModelLine: String = CMMS_MODEL_LINE,
  ): RankIndexBlob {
    return service.createRankIndexBlob(
      createRankIndexBlobRequest {
        parent = UPLOAD_KEY.toName()
        rankIndexBlob = newPublicBlob(poolOffset, blobType, cmmsModelLine)
        requestId = UUID.randomUUID().toString()
      }
    )
  }

  private fun newPublicBlob(
    poolOffset: Long = 0L,
    blobType: RankIndexBlob.BlobType = RankIndexBlob.BlobType.SNAPSHOT,
    cmmsModelLine: String = CMMS_MODEL_LINE,
    blobUri: String = "$BLOB_URI/$cmmsModelLine/$blobType/$poolOffset",
  ): RankIndexBlob {
    return rankIndexBlob {
      this.blobType = blobType
      this.cmmsModelLine = cmmsModelLine
      this.poolOffset = poolOffset
      this.blobUri = blobUri
      blobChecksum = BLOB_CHECKSUM
      encryptedDek = ENCRYPTED_DEK
      maxEventDate = MAX_EVENT_DATE
    }
  }

  @Test
  fun createRejectsTraversalAndReportsMissingUpload() =
    runBlocking<Unit> {
      val api = RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
      val badRoot =
        assertFailsWith<StatusException> {
          api.createRankIndexPublicationAttempt(attemptRequest("gs://bucket/team/../maps"))
        }
      assertThat(badRoot.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(badRoot.errorInfo?.metadataMap?.values).contains("storage_root")

      val badModelLine =
        assertFailsWith<StatusException> {
          api.createRankIndexPublicationAttempt(attemptRequest(modelLine = "$CMMS_MODEL_LINE!"))
        }
      assertThat(badModelLine.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(badModelLine.errorInfo?.metadataMap?.values).contains("cmms_model_line")

      val notFound =
        assertFailsWith<StatusException> { api.createRankIndexPublicationAttempt(attemptRequest()) }
      assertThat(notFound.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(notFound.errorInfo?.domain).isEqualTo(Errors.DOMAIN)
      assertThat(notFound.errorInfo?.reason).isEqualTo("RAW_IMPRESSION_UPLOAD_NOT_FOUND")
      assertThat(notFound.errorInfo?.metadataMap?.values).containsExactly(UPLOAD_KEY.toName())
    }

  private fun attemptRequest(
    root: String = "gs://bucket",
    modelLine: String = CMMS_MODEL_LINE,
    id: String = UUID.randomUUID().toString(),
    offset: Long = 0L,
    upload: String = UPLOAD_KEY.toName(),
  ) = createRankIndexPublicationAttemptRequest {
    parent = upload
    requestId = id
    rankIndexPublicationAttempt =
      org.wfanet.measurement.edpaggregator.v1alpha.rankIndexPublicationAttempt {
        cmmsModelLine = modelLine
        poolOffset = offset
        storageRoot = root
      }
  }

  @Test
  fun allocationReplayPreservesCanonicalNestedDestinationsAndOriginalDeadline() = runBlocking {
    createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
    val api = RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
    val id = "c6de92a1-4159-4e67-aac9-2fa776b355a7"
    val request = attemptRequest("gs://bucket/team/maps/", id = id)
    val one = async { api.createRankIndexPublicationAttempt(request) }
    val two = async {
      api.createRankIndexPublicationAttempt(request.copy { requestId = id.uppercase() })
    }
    val attempt = one.await()
    assertThat(two.await()).isEqualTo(attempt)
    assertThat(attempt.storageRoot).isEqualTo("gs://bucket/team/maps")
    assertThat(attempt.snapshotUri).startsWith("gs://bucket/team/maps/upload/")
    assertThat(attempt.dayOnlyUri).startsWith("gs://bucket/team/maps/upload/")
    now = now.plusSeconds(3600)
    assertThat(
        api.createRankIndexPublicationAttempt(attemptRequest("gs://bucket/team/maps", id = id))
      )
      .isEqualTo(attempt)
    for (changed in
      listOf(
        attemptRequest("gs://bucket/team/moved", id = id),
        attemptRequest("gs://other/team/maps", id = id),
        attemptRequest("gs://bucket/team/maps", id = id, offset = 1),
        attemptRequest("gs://bucket/team/maps", id = id, modelLine = "$CMMS_MODEL_LINE-other"),
        attemptRequest(
          "gs://bucket/team/maps",
          id = id,
          upload = UPLOAD_KEY.toName() + "-different",
        ),
        attemptRequest(
          "gs://bucket/team/maps",
          id = id,
          upload =
            "dataProviders/$DATA_PROVIDER_ID-different/rawImpressionUploads/$RAW_IMPRESSION_UPLOAD_ID",
        ),
      )) {
      val error =
        assertFailsWith<StatusException> { api.createRankIndexPublicationAttempt(changed) }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.metadataMap?.values).contains("request_id")
    }
  }

  @Test
  fun attemptBecomesTerminalOnlyAfterTheLastSessionCouldFinish() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val api = RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
      val attempt = api.createRankIndexPublicationAttempt(attemptRequest())
      val admit = admitRankIndexPublicationAttemptRequest {
        name = attempt.name
        requestId = "c6de92a1-4159-4e67-aac9-2fa776b355a7"
      }
      assertThat(api.admitRankIndexPublicationAttempt(admit)).isEqualTo(attempt)
      assertThat(
          api.admitRankIndexPublicationAttempt(admit.copy { requestId = requestId.uppercase() })
        )
        .isEqualTo(attempt)
      val replacement = admit.toBuilder().setRequestId(UUID.randomUUID().toString()).build()
      assertThat(
          assertFailsWith<StatusException> { api.admitRankIndexPublicationAttempt(replacement) }
            .status
            .code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)

      val expired = listRankIndexPublicationAttemptsRequest {
        parent = "dataProviders/$DATA_PROVIDER_ID/rawImpressionUploads/-"
        filter = "state = EXPIRED"
      }
      val mark = markRankIndexPublicationAttemptCleanedRequest { name = attempt.name }
      val fence =
        Instant.ofEpochSecond(attempt.expireTime.seconds, attempt.expireTime.nanos.toLong())
          .plusSeconds(7 * 24 * 3600L + 300L)
      now = fence.minusNanos(1)
      assertThat(api.listRankIndexPublicationAttempts(expired).rankIndexPublicationAttemptsList)
        .containsExactly(
          attempt.toBuilder().setState(RankIndexPublicationAttempt.State.EXPIRED).build()
        )
      assertThat(
          assertFailsWith<StatusException> { api.markRankIndexPublicationAttemptCleaned(mark) }
            .status
            .code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      now = fence
      assertThat(api.listRankIndexPublicationAttempts(expired).rankIndexPublicationAttemptsList)
        .containsExactly(
          attempt
            .toBuilder()
            .setState(RankIndexPublicationAttempt.State.EXPIRED)
            .setCleanupReady(true)
            .build()
        )
      val cleaned = api.markRankIndexPublicationAttemptCleaned(mark)
      assertThat(cleaned.state).isEqualTo(RankIndexPublicationAttempt.State.CLEANED)
      assertThat(api.markRankIndexPublicationAttemptCleaned(mark)).isEqualTo(cleaned)
      assertThat(api.listRankIndexPublicationAttempts(expired).rankIndexPublicationAttemptsList)
        .isEmpty()
      val terminal =
        expired.toBuilder().setParent(UPLOAD_KEY.toName()).setFilter("state = CLEANED").build()
      assertThat(api.listRankIndexPublicationAttempts(terminal).rankIndexPublicationAttemptsList)
        .containsExactly(cleaned)
    }

  @Test
  fun malformedExpiryTokenReportsInvalidArgumentOnPublicApi() =
    runBlocking<Unit> {
      val api = RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
      val token =
        org.wfanet.measurement.internal.edpaggregator.RankIndexPublicationAttemptPageToken
          .newBuilder()
          .setDataProviderResourceId(DATA_PROVIDER_ID)
          .setStorageBucket("bucket")
          .setState(
            org.wfanet.measurement.internal.edpaggregator.RankIndexPublicationAttempt.State.EXPIRED
          )
          .setAttemptId(UUID.randomUUID().toString())
          .setScanTime(com.google.protobuf.Timestamp.getDefaultInstance())
          .setExpireTime(com.google.protobuf.Timestamp.newBuilder().setNanos(-1))
          .build()
      val request = listRankIndexPublicationAttemptsRequest {
        parent = "dataProviders/$DATA_PROVIDER_ID/rawImpressionUploads/-"
        filter = """state = EXPIRED AND storage_bucket = "bucket""""
        pageToken = java.util.Base64.getUrlEncoder().encodeToString(token.toByteArray())
      }
      val error = assertFailsWith<StatusException> { api.listRankIndexPublicationAttempts(request) }
      assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(error.errorInfo?.metadataMap?.values).contains("page_token")
    }

  @Test
  fun publicationAttemptReturnsDeadlineAndRejectsRegistrationAtExpiry() = runBlocking {
    createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
    val api = RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
    val attempt = api.createRankIndexPublicationAttempt(attemptRequest())
    val deadline =
      Instant.ofEpochSecond(attempt.expireTime.seconds, attempt.expireTime.nanos.toLong())
    assertThat(deadline).isEqualTo(now.plusSeconds(86400))
    assertThat(attempt.snapshotUri).startsWith("gs://bucket/upload/")
    assertThat(attempt.snapshotUri).doesNotContain("/attempt/")
    assertThat(attempt.snapshotUri).doesNotContain("/attempt-v2/")
    val list = listRankIndexPublicationAttemptsRequest {
      parent = "dataProviders/$DATA_PROVIDER_ID/rawImpressionUploads/-"
      filter = """state = EXPIRED AND storage_bucket = "bucket""""
    }
    assertThat(api.listRankIndexPublicationAttempts(list).rankIndexPublicationAttemptsList)
      .isEmpty()
    now = deadline
    assertThat(api.listRankIndexPublicationAttempts(list).rankIndexPublicationAttemptsList)
      .containsExactly(attempt.copy { state = RankIndexPublicationAttempt.State.EXPIRED })
    val batch = batchCreateRankIndexBlobsRequest {
      parent = UPLOAD_KEY.toName()
      publicationAttempt = attempt.name
      requests += createRankIndexBlobRequest {
        requestId = UUID.randomUUID().toString()
        rankIndexBlob =
          newPublicBlob(
            blobUri = attempt.snapshotUri.removePrefix("gs://bucket/"),
            blobType = RankIndexBlob.BlobType.SNAPSHOT,
          )
      }
      requests += createRankIndexBlobRequest {
        requestId = UUID.randomUUID().toString()
        rankIndexBlob =
          newPublicBlob(
            blobUri = attempt.dayOnlyUri.removePrefix("gs://bucket/"),
            blobType = RankIndexBlob.BlobType.DAY_ONLY,
          )
      }
    }
    assertPublicClosure(assertFailsWith<StatusException> { api.batchCreateRankIndexBlobs(batch) })
  }

  @Test
  fun `create methods expose only allowlisted rank attempt error metadata`() = runBlocking {
    internalCreateFailure =
      Status.FAILED_PRECONDITION.withDescription("Internal detail")
        .asRuntimeException(
          errorInfo {
            domain = "internal.edpaggregator.halo-cmm.org"
            reason = "RANK_ATTEMPT_PUBLICATION_CLOSED"
            metadata["parent"] = "forged parent"
            metadata["blobUri"] = "gs://private-bucket/private-key"
          }
        )
    val api = RankIndexBlobServiceCoroutineStub(failingBackend.channel)
    for (failure in createFailures(api, newPublicBlob())) {
      assertPublicClosure(failure)
    }
  }

  @Test
  fun `create methods sanitize unrecognized internal failures`() = runBlocking {
    val api = RankIndexBlobServiceCoroutineStub(failingBackend.channel)
    val status = Status.FAILED_PRECONDITION.withDescription("Internal detail")
    for (backendFailure in
      listOf(
        status.asRuntimeException(),
        status.asRuntimeException(
          errorInfo {
            domain = "internal.edpaggregator.halo-cmm.org"
            reason = "FUTURE_INTERNAL_FAILURE"
            metadata["blobUri"] = "gs://private-bucket/private-key"
          }
        ),
        status.asRuntimeException(
          errorInfo {
            domain = "unrelated.example"
            reason = "RANK_ATTEMPT_PUBLICATION_CLOSED"
          }
        ),
      )) {
      internalCreateFailure = backendFailure
      for (failure in createFailures(api, newPublicBlob())) {
        assertThat(failure.status.code).isEqualTo(Status.Code.INTERNAL)
        assertThat(failure.status.description).isEqualTo("Could not create rank index blobs")
        assertThat(failure.errorInfo)
          .isEqualTo(
            errorInfo {
              domain = Errors.DOMAIN
              reason = "INTERNAL_ERROR"
            }
          )
      }
    }
  }

  private suspend fun createFailures(
    api: RankIndexBlobServiceCoroutineStub,
    blob: RankIndexBlob,
  ): List<StatusException> {
    val request = createRankIndexBlobRequest {
      parent = UPLOAD_KEY.toName()
      requestId = UUID.randomUUID().toString()
      rankIndexBlob = blob
    }
    return listOf(
      assertFailsWith<StatusException> { api.createRankIndexBlob(request) },
      assertFailsWith<StatusException> {
        api.batchCreateRankIndexBlobs(
          batchCreateRankIndexBlobsRequest {
            parent = request.parent
            requests += request
          }
        )
      },
    )
  }

  private fun assertPublicClosure(failure: StatusException) {
    assertThat(failure.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(failure.status.description).isEqualTo("Rank attempt publication window is closed")
    assertThat(failure.errorInfo)
      .isEqualTo(
        errorInfo {
          domain = Errors.DOMAIN
          reason = "RANK_ATTEMPT_PUBLICATION_CLOSED"
          metadata["parent"] = UPLOAD_KEY.toName()
        }
      )
  }

  @Test
  fun `rank replay mismatch preserves structured field details`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val request = createRankIndexBlobRequest {
        parent = UPLOAD_KEY.toName()
        requestId = UUID.randomUUID().toString()
        rankIndexBlob = newPublicBlob()
      }
      val original = service.createRankIndexBlob(request)
      val error =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            request
              .toBuilder()
              .setRankIndexBlob(
                request.rankIndexBlob
                  .toBuilder()
                  .setBlobUri(request.rankIndexBlob.blobUri + "/different")
                  .build()
              )
              .build()
          )
        }
      assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
      assertThat(error.errorInfo?.reason).isEqualTo("INVALID_FIELD_VALUE")
      assertThat(error.errorInfo?.metadataMap?.get("fieldName")).isEqualTo("request_id")
      assertThat(service.createRankIndexBlob(request)).isEqualTo(original)
    }

  @Test
  fun `createRankIndexBlob returns a blob successfully`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val request = createRankIndexBlobRequest {
        parent = UPLOAD_KEY.toName()
        rankIndexBlob = newPublicBlob()
        requestId = REQUEST_ID
      }

      val blob = service.createRankIndexBlob(request)

      val key = assertNotNull(RankIndexBlobKey.fromName(blob.name))
      assertThat(key.dataProviderId).isEqualTo(DATA_PROVIDER_ID)
      assertThat(key.rawImpressionUploadId).isEqualTo(RAW_IMPRESSION_UPLOAD_ID)
      assertThat(blob.blobType).isEqualTo(RankIndexBlob.BlobType.SNAPSHOT)
      assertThat(blob.cmmsModelLine).isEqualTo(CMMS_MODEL_LINE)
      assertThat(blob.blobUri).isEqualTo(newPublicBlob().blobUri)
      assertThat(blob.encryptedDek).isEqualTo(ENCRYPTED_DEK)
      assertThat(blob.hasCreateTime()).isTrue()
      assertThat(blob.hasDeleteTime()).isFalse()
    }

  @Test
  fun `createRankIndexBlob returns FAILED_PRECONDITION after model line failure`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      setParentModelLineState(
        RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED
      )

      val exception = assertFailsWith<StatusRuntimeException> { createBlob() }

      assertThat(exception.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }

  @Test
  fun `createRankIndexBlob with requestId is idempotent`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val request = createRankIndexBlobRequest {
        parent = UPLOAD_KEY.toName()
        rankIndexBlob = newPublicBlob()
        requestId = REQUEST_ID
      }
      val existing = service.createRankIndexBlob(request)

      val duplicate = service.createRankIndexBlob(request)

      assertThat(duplicate).isEqualTo(existing)
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT for empty parent`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              rankIndexBlob = newPublicBlob()
              requestId = REQUEST_ID
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "parent"
          }
        )
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT for empty request_id`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob()
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "request_id"
          }
        )
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT for malformed request_id`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob()
              requestId = "not-a-uuid"
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.INVALID_FIELD_VALUE.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "request_id"
          }
        )
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT when blob_type unspecified`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob().copy { clearBlobType() }
              requestId = REQUEST_ID
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT when encrypted_dek missing`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob().copy { clearEncryptedDek() }
              requestId = REQUEST_ID
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT when blob_checksum missing`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob().copy { clearBlobChecksum() }
              requestId = REQUEST_ID
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "rank_index_blob.blob_checksum"
          }
        )
    }

  @Test
  fun `createRankIndexBlob throws INVALID_ARGUMENT when max_event_date missing`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob().copy { clearMaxEventDate() }
              requestId = REQUEST_ID
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "rank_index_blob.max_event_date"
          }
        )
    }

  @Test
  fun `createRankIndexBlob throws NOT_FOUND when parent upload missing`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.createRankIndexBlob(
            createRankIndexBlobRequest {
              parent = UPLOAD_KEY.toName()
              rankIndexBlob = newPublicBlob()
              requestId = REQUEST_ID
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    }

  @Test
  fun `batchCreateRankIndexBlobs returns blobs`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)

      val response =
        service.batchCreateRankIndexBlobs(
          batchCreateRankIndexBlobsRequest {
            parent = UPLOAD_KEY.toName()
            requests += createRankIndexBlobRequest {
              rankIndexBlob = newPublicBlob(poolOffset = 0L)
              requestId = UUID.randomUUID().toString()
            }
            requests += createRankIndexBlobRequest {
              rankIndexBlob = newPublicBlob(poolOffset = 1L)
              requestId = UUID.randomUUID().toString()
            }
          }
        )

      assertThat(response.rankIndexBlobsList).hasSize(2)
      assertThat(response.rankIndexBlobsList.map { it.poolOffset }).containsExactly(0L, 1L)
    }

  @Test
  fun `batchCreateRankIndexBlobs throws INVALID_ARGUMENT for empty request_id`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchCreateRankIndexBlobs(
            batchCreateRankIndexBlobsRequest {
              parent = UPLOAD_KEY.toName()
              requests += createRankIndexBlobRequest { rankIndexBlob = newPublicBlob() }
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      assertThat(exception.errorInfo)
        .isEqualTo(
          errorInfo {
            domain = Errors.DOMAIN
            reason = Errors.Reason.REQUIRED_FIELD_NOT_SET.name
            metadata[Errors.Metadata.FIELD_NAME.key] = "requests.0.request_id"
          }
        )
    }

  @Test
  fun `batchCreateRankIndexBlobs throws INVALID_ARGUMENT when over batch size`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchCreateRankIndexBlobs(
            batchCreateRankIndexBlobsRequest {
              parent = UPLOAD_KEY.toName()
              for (i in 0 until 51) {
                requests += createRankIndexBlobRequest {
                  rankIndexBlob = newPublicBlob(poolOffset = i.toLong())
                  requestId = UUID.randomUUID().toString()
                }
              }
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `getRankIndexBlob returns a blob`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val created = createBlob()

      val blob = service.getRankIndexBlob(getRankIndexBlobRequest { name = created.name })

      assertThat(blob).isEqualTo(created)
    }

  @Test
  fun `getRankIndexBlob throws NOT_FOUND when not found`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val name =
        RankIndexBlobKey(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID, "missing-blob").toName()

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.getRankIndexBlob(getRankIndexBlobRequest { this.name = name })
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    }

  @Test
  fun `getRankIndexBlob throws INVALID_ARGUMENT for malformed name`() =
    runBlocking<Unit> {
      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.getRankIndexBlob(getRankIndexBlobRequest { name = "not/a/valid/name" })
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `listRankIndexBlobs returns blobs`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      createBlob(poolOffset = 0L)
      createBlob(poolOffset = 1L)

      val response =
        service.listRankIndexBlobs(listRankIndexBlobsRequest { parent = UPLOAD_KEY.toName() })

      assertThat(response.rankIndexBlobsList).hasSize(2)
    }

  @Test
  fun `listRankIndexBlobs filters by blob_type`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      createBlob(poolOffset = 0L, blobType = RankIndexBlob.BlobType.SNAPSHOT)
      createBlob(poolOffset = 1L, blobType = RankIndexBlob.BlobType.DAY_ONLY)

      val response =
        service.listRankIndexBlobs(
          listRankIndexBlobsRequest {
            parent = UPLOAD_KEY.toName()
            filter =
              ListRankIndexBlobsRequestKt.filter { blobType = RankIndexBlob.BlobType.DAY_ONLY }
          }
        )

      assertThat(response.rankIndexBlobsList).hasSize(1)
      assertThat(response.rankIndexBlobsList.first().blobType)
        .isEqualTo(RankIndexBlob.BlobType.DAY_ONLY)
    }

  @Test
  fun `listRankIndexBlobs lists across uploads with wildcard parent`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      createBlob()
      createParentUpload(DATA_PROVIDER_ID, SECOND_UPLOAD_ID)
      service.createRankIndexBlob(
        createRankIndexBlobRequest {
          parent = RawImpressionUploadKey(DATA_PROVIDER_ID, SECOND_UPLOAD_ID).toName()
          rankIndexBlob = newPublicBlob(poolOffset = 1L)
          requestId = UUID.randomUUID().toString()
        }
      )

      val response =
        service.listRankIndexBlobs(
          listRankIndexBlobsRequest {
            parent = RawImpressionUploadKey(DATA_PROVIDER_ID, ResourceKey.WILDCARD_ID).toName()
          }
        )

      assertThat(response.rankIndexBlobsList).hasSize(2)
    }

  @Test
  fun `listRankIndexBlobs with show_deleted returns active and deleted`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val kept = createBlob(poolOffset = 0L)
      val deleted = createBlob(poolOffset = 1L)
      service.deleteRankIndexBlob(deleteRankIndexBlobRequest { name = deleted.name })

      val response =
        service.listRankIndexBlobs(
          listRankIndexBlobsRequest {
            parent = UPLOAD_KEY.toName()
            showDeleted = true
          }
        )

      assertThat(response.rankIndexBlobsList.map { it.name })
        .containsExactly(kept.name, deleted.name)
    }

  @Test
  fun `deleteRankIndexBlob soft-deletes`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val created = createBlob()

      val deleted = service.deleteRankIndexBlob(deleteRankIndexBlobRequest { name = created.name })

      assertThat(deleted.name).isEqualTo(created.name)
      assertThat(deleted.hasDeleteTime()).isTrue()
    }

  @Test
  fun `deleteRankIndexBlob throws NOT_FOUND when not found`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val name =
        RankIndexBlobKey(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID, "missing-blob").toName()

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.deleteRankIndexBlob(deleteRankIndexBlobRequest { this.name = name })
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.NOT_FOUND)
    }

  @Test
  fun `batchDeleteRankIndexBlobs deletes multiple`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val blob1 = createBlob(poolOffset = 0L)
      val blob2 = createBlob(poolOffset = 1L)

      val response =
        service.batchDeleteRankIndexBlobs(
          batchDeleteRankIndexBlobsRequest {
            parent = UPLOAD_KEY.toName()
            requests += deleteRankIndexBlobRequest { name = blob1.name }
            requests += deleteRankIndexBlobRequest { name = blob2.name }
          }
        )

      assertThat(response.rankIndexBlobsList.map { it.name })
        .containsExactly(blob1.name, blob2.name)
      assertThat(response.rankIndexBlobsList.all { it.hasDeleteTime() }).isTrue()
    }

  @Test
  fun `batchDeleteRankIndexBlobs throws INVALID_ARGUMENT for duplicate name`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val blob1 = createBlob()

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteRankIndexBlobs(
            batchDeleteRankIndexBlobsRequest {
              parent = UPLOAD_KEY.toName()
              requests += deleteRankIndexBlobRequest { name = blob1.name }
              requests += deleteRankIndexBlobRequest { name = blob1.name }
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `batchCreateRankIndexBlobs throws INVALID_ARGUMENT when request parent does not match`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchCreateRankIndexBlobs(
            batchCreateRankIndexBlobsRequest {
              parent = UPLOAD_KEY.toName()
              requests += createRankIndexBlobRequest {
                parent = RawImpressionUploadKey(DATA_PROVIDER_ID, SECOND_UPLOAD_ID).toName()
                rankIndexBlob = newPublicBlob()
                requestId = UUID.randomUUID().toString()
              }
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `batchDeleteRankIndexBlobs throws INVALID_ARGUMENT when name does not match parent`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
      val blob = createBlob()
      val otherName = RankIndexBlobKey(DATA_PROVIDER_ID, SECOND_UPLOAD_ID, "other-blob").toName()

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.batchDeleteRankIndexBlobs(
            batchDeleteRankIndexBlobsRequest {
              parent = UPLOAD_KEY.toName()
              requests += deleteRankIndexBlobRequest { name = blob.name }
              requests += deleteRankIndexBlobRequest { name = otherName }
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  @Test
  fun `listRankIndexBlobs throws INVALID_ARGUMENT for negative page_size`() =
    runBlocking<Unit> {
      createParentUpload(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)

      val exception =
        assertFailsWith<StatusRuntimeException> {
          service.listRankIndexBlobs(
            listRankIndexBlobsRequest {
              parent = UPLOAD_KEY.toName()
              pageSize = -1
            }
          )
        }
      assertThat(exception.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
    }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    private const val DATA_PROVIDER_ID = "dp1"
    private const val RAW_IMPRESSION_UPLOAD_ID = "upload1"
    private const val SECOND_UPLOAD_ID = "upload2"
    private const val CMMS_MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/ml1"
    private const val BLOB_URI = "gs://bucket/rank-index-blob"
    private val REQUEST_ID = UUID.randomUUID().toString()
    private val UPLOAD_KEY = RawImpressionUploadKey(DATA_PROVIDER_ID, RAW_IMPRESSION_UPLOAD_ID)
    private val BLOB_CHECKSUM = "checksum".toByteStringUtf8()
    private val ENCRYPTED_DEK: EncryptedDek = encryptedDek {
      kekUri = "kms://kek"
      ciphertext = "ciphertext".toByteStringUtf8()
    }
    private val MAX_EVENT_DATE: Date = date {
      year = 2026
      month = 3
      day = 15
    }
  }
}
