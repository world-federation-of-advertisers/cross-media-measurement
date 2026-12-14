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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Timestamp
import com.google.type.date
import io.grpc.Channel
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import io.grpc.testing.GrpcCleanupRule
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.assertFailsWith
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionPublicationOperationId
import org.wfanet.measurement.edpaggregator.ImpressionDeletionIdentity.deletionRankCleanupOperationId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Failure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.ObjectVersion
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Publication
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.PublicationFailure
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.ImpressionScrubPublicationJournal.Raw
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.completeRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.completeUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.updateRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.v1alpha.ImpressionDeletionService
import org.wfanet.measurement.edpaggregator.service.v1alpha.RawImpressionUploadCorrectionCandidateService
import org.wfanet.measurement.edpaggregator.service.v1alpha.RawImpressionUploadFileService
import org.wfanet.measurement.edpaggregator.v1alpha.AdvanceImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.CreateImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.GetImpressionDeletionRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletion.State
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRawImpressionUploadFilesRequest as publicBatchCreateFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadFileRequest as publicCreateFileRequest
import org.wfanet.measurement.edpaggregator.v1alpha.quarantineRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile as publicFile
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.ImpressionDeletionServiceGrpcKt.ImpressionDeletionServiceCoroutineStub as InternalDeletionStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineStub as InternalCorrectionStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLine
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineFailureReason as FailureReason
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperation
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
import org.wfanet.measurement.internal.edpaggregator.acquireRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.advanceRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.batchCreateRawImpressionUploadFilesRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.createRawImpressionUploadFileRequest
import org.wfanet.measurement.internal.edpaggregator.createRawImpressionUploadModelLineRequest
import org.wfanet.measurement.internal.edpaggregator.createRawImpressionUploadRequest
import org.wfanet.measurement.internal.edpaggregator.getRawImpressionUploadRequest
import org.wfanet.measurement.internal.edpaggregator.listRawImpressionUploadsRequest
import org.wfanet.measurement.internal.edpaggregator.markRawImpressionUploadModelLineFailedRequest
import org.wfanet.measurement.internal.edpaggregator.markRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.internal.edpaggregator.markRawImpressionUploadModelLinePoolAssigningRequest
import org.wfanet.measurement.internal.edpaggregator.markRawImpressionUploadModelLineRankingRequest
import org.wfanet.measurement.internal.edpaggregator.markRawImpressionUploadRegistrationCompleteRequest
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadFile
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadModelLine
import org.wfanet.measurement.internal.edpaggregator.releaseRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.internal.edpaggregator.uploadHealingOperation

class ImpressionDeletionServiceTest {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(emulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  @get:Rule val grpcCleanup = GrpcCleanupRule()

  private val storageCreateTimes = ConcurrentHashMap<Pair<String, Long>, Timestamp>()

  private val internalChannel by lazy {
    val internalName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(internalName)
        .directExecutor()
        .addService(SpannerImpressionDeletionService(spannerDatabase.databaseClient))
        .addService(
          SpannerRawImpressionUploadCorrectionCandidateService(spannerDatabase.databaseClient)
        )
        .addService(
          SpannerRawImpressionUploadService(
            spannerDatabase.databaseClient,
            requireActiveDeletionForWorkItemFence = true,
          )
        )
        .addService(
          SpannerRawImpressionUploadFileService(
            spannerDatabase.databaseClient,
            sourceBlobCreateTimeLookup = { uri, generation ->
              storageCreateTimes[uri to generation]
            },
          )
        )
        .addService(SpannerRawImpressionUploadModelLineService(spannerDatabase.databaseClient))
        .build()
        .start()
    )
    grpcCleanup.register(InProcessChannelBuilder.forName(internalName).directExecutor().build())
  }

  private val uploads by lazy { RawImpressionUploadServiceCoroutineStub(internalChannel) }
  private val files by lazy { RawImpressionUploadFileServiceCoroutineStub(internalChannel) }
  private val modelLines by lazy {
    RawImpressionUploadModelLineServiceCoroutineStub(internalChannel)
  }

  private val publicChannel by lazy { newPublicChannel() }
  private val client by lazy { ImpressionDeletionServiceCoroutineStub(publicChannel) }

  private fun newPublicChannel(allowedDataProvider: String? = null): Channel {
    val publicName = InProcessServerBuilder.generateName()
    grpcCleanup.register(
      InProcessServerBuilder.forName(publicName)
        .directExecutor()
        .addService(
          ImpressionDeletionService(
            InternalDeletionStub(internalChannel),
            allowedDataProvider = allowedDataProvider,
          )
        )
        .addService(
          RawImpressionUploadCorrectionCandidateService(InternalCorrectionStub(internalChannel))
        )
        .build()
        .start()
    )
    return grpcCleanup.register(
      InProcessChannelBuilder.forName(publicName).directExecutor().build()
    )
  }

  @Test
  fun `replays only a create with identical input`() = runBlocking {
    val request = submit("first")
    val created = client.createImpressionDeletion(request)
    assertThat(created.name).isEqualTo("$PROVIDER/impressionDeletions/first")
    assertThat(created.state).isEqualTo(State.PREPARING)
    assertThat(client.createImpressionDeletion(request)).isEqualTo(created)

    val conflict =
      assertFailsWith<StatusException> {
        client.createImpressionDeletion(submit("first", column = "other_id"))
      }
    assertThat(conflict.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
    assertThat(get(created)).isEqualTo(created)
  }

  @Test
  fun `fixture deployment denies unrelated providers before reserving a deletion`() = runBlocking {
    val fixture =
      ImpressionDeletionServiceCoroutineStub(newPublicChannel(allowedDataProvider = PROVIDER))
    val other = "dataProviders/other"
    val rejected =
      assertFailsWith<StatusException> {
        fixture.createImpressionDeletion(submit("denied", parent = other))
      }
    assertScopeDenial(rejected, "parent")

    // The denied call did not consume the provider's one active request slot.
    val unrelated = client.createImpressionDeletion(submit("real", parent = other))
    val deniedRead =
      assertFailsWith<StatusException> {
        fixture.getImpressionDeletion(
          GetImpressionDeletionRequest.newBuilder().setName(unrelated.name).build()
        )
      }
    assertScopeDenial(deniedRead, "name")
    val deniedAdvance =
      assertFailsWith<StatusException> {
        fixture.advanceImpressionDeletion(
          AdvanceImpressionDeletionRequest.newBuilder()
            .setName(unrelated.name)
            .setEtag(unrelated.etag)
            .setTargetState(State.REJECTED)
            .build()
        )
      }
    assertScopeDenial(deniedAdvance, "name")
    assertThat(get(unrelated)).isEqualTo(unrelated)
    assertThat(fixture.createImpressionDeletion(submit("fixture")).state).isEqualTo(State.PREPARING)
  }

  private fun assertScopeDenial(error: StatusException, field: String) {
    assertThat(error.status.code).isEqualTo(Status.Code.PERMISSION_DENIED)
    val info = checkNotNull(error.errorInfo)
    assertThat(info.domain).isEqualTo("edpaggregator.halo-cmm.org")
    assertThat(info.reason).isEqualTo("IMPRESSION_DELETION_PROVIDER_OUT_OF_SCOPE")
    assertThat(info.metadataMap).containsEntry("fieldName", field)
  }

  @Test
  fun `concurrent submissions for one provider admit only one deletion`() =
    runBlocking<Unit> {
      val results =
        listOf("first", "second")
          .map { id -> async { runCatching { client.createImpressionDeletion(submit(id)) } } }
          .awaitAll()
      assertThat(results.count { it.isSuccess }).isEqualTo(1)
      assertThat(
          Status.fromThrowable(checkNotNull(results.single { it.isFailure }.exceptionOrNull())).code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(
          client.createImpressionDeletion(submit("another", parent = "dataProviders/other")).state
        )
        .isEqualTo(State.PREPARING)
    }

  @Test
  fun `healing and deletion cannot both reserve the same provider`() = runBlocking {
    val healing = acquireRawImpressionUploadEvictionFenceRequest {
      dataProviderResourceId = PROVIDER_ID
      evictionOperationId = UUID.randomUUID().toString()
      requestId = UUID.randomUUID().toString()
      state = VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
    }
    val request = submit("first")
    val deletion = async { runCatching { client.createImpressionDeletion(request) } }
    val eviction = async {
      runCatching { uploads.acquireRawImpressionUploadEvictionFence(healing) }
    }
    val deletionResult = deletion.await()
    val evictionResult = eviction.await()
    assertThat(listOf(deletionResult.isSuccess, evictionResult.isSuccess))
      .containsExactly(true, false)
    val admitted =
      if (evictionResult.isSuccess) {
        val error = deletionResult.exceptionOrNull() as StatusException
        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(error.errorInfo?.reason).isEqualTo("UPLOAD_HEALING_IN_PROGRESS")
        uploads.releaseRawImpressionUploadEvictionFence(
          releaseRawImpressionUploadEvictionFenceRequest {
            dataProviderResourceId = PROVIDER_ID
            evictionOperationId = healing.evictionOperationId
            etag = evictionResult.getOrThrow().etag
            requestId = UUID.randomUUID().toString()
          }
        )
        client.createImpressionDeletion(request)
      } else {
        deletionResult.getOrThrow()
      }

    val etag = acquire(admitted, 1)
    val applying = advance(admitted, State.APPLYING, 1)
    release(applying, etag)
    // Even after the short storage fence is released, the deletion still owns the provider.
    val error =
      assertFailsWith<StatusException> {
        uploads.acquireRawImpressionUploadEvictionFence(
          healing.toBuilder().setRequestId(UUID.randomUUID().toString()).build()
        )
      }
    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    advance(applying, State.SUCCEEDED, 1)
    assertThat(
        uploads
          .acquireRawImpressionUploadEvictionFence(
            healing.toBuilder().setRequestId(UUID.randomUUID().toString()).build()
          )
          .newlyAcquired
      )
      .isTrue()
  }

  @Test
  fun `deletion waits for a previously registered correction even without a fence`() = runBlocking {
    val candidate = rawImpressionUploadCorrectionCandidate {
      dataProviderResourceId = PROVIDER_ID
      rawImpressionUploadCorrectionCandidateId = UUID.randomUUID().toString()
      rawImpressionUploadResourceId = "correction-upload"
      classification = RawImpressionUploadCorrectionCandidate.Classification.CLASSIFICATION_EDITED
      expireTime = Timestamp.newBuilder().setSeconds(1_900_000_000L).build()
    }
    val database = spannerDatabase.databaseClient
    database.readWriteTransaction().run { txn ->
      txn.insertRawImpressionUploadCorrectionCandidate(candidate, UUID.randomUUID().toString())
    }

    val deletionRequest = submit("first")
    suspend fun verifyDeletionBlocked() {
      val error =
        assertFailsWith<StatusException> { client.createImpressionDeletion(deletionRequest) }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(error.errorInfo?.reason).isEqualTo("UPLOAD_HEALING_IN_PROGRESS")
      assertThat(error.status.description).contains("pending correction")
    }
    verifyDeletionBlocked()
    assertThat(
        client.createImpressionDeletion(submit("other", parent = "dataProviders/other")).state
      )
      .isEqualTo(State.PREPARING)

    val planId = UUID.randomUUID().toString()
    database.readWriteTransaction().run { txn ->
      txn.insertUploadHealingOperation(
        uploadHealingOperation {
          dataProviderResourceId = PROVIDER_ID
          uploadHealingOperationId = planId
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
          rawImpressionUploadCorrectionCandidateIds +=
            candidate.rawImpressionUploadCorrectionCandidateId
        },
        UUID.randomUUID().toString(),
      )
      txn.updateRawImpressionUploadCorrectionCandidate(
        candidate.copy {
          state = RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED
          uploadHealingOperationId = planId
        },
        emptyList(),
        emptyList(),
      )
    }
    verifyDeletionBlocked()

    database.readWriteTransaction().run { txn ->
      txn.completeRawImpressionUploadCorrectionCandidate(candidate)
      txn.completeUploadHealingOperation(PROVIDER_ID, planId)
    }
    assertThat(client.createImpressionDeletion(deletionRequest).state).isEqualTo(State.PREPARING)
  }

  @Test
  fun `corrections are rejected until cleanup finishes without stopping clean labeling`() =
    runBlocking {
      val deletion = client.createImpressionDeletion(submit("first"))
      val later = Timestamp.newBuilder().setSeconds(deletion.createTime.seconds + 60).build()
      val corrections = RawImpressionUploadCorrectionCandidateServiceCoroutineStub(publicChannel)
      val request = quarantineRawImpressionUploadRequest {
        parent = PROVIDER
        requestId = UUID.randomUUID().toString()
        rawImpressionUploadCorrectionCandidateId = UUID.randomUUID().toString()
        doneBlobUri = "gs://raw/corrected/done"
        doneBlobGeneration = 1L
        doneBlobCreateTime = later
      }
      suspend fun verifyRejected() {
        val error =
          assertFailsWith<StatusException> { corrections.quarantineRawImpressionUpload(request) }
        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(error.errorInfo?.domain).isEqualTo("edpaggregator.halo-cmm.org")
        assertThat(error.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
      }
      verifyRejected()
      val clean = register("fresh", listOf(later))
      assertThat(held(clean)).isFalse()
      val fence = acquire(deletion, 1)
      val applying = advance(deletion, State.APPLYING, 1)
      verifyRejected()
      release(applying, fence)
      verifyRejected()
      assertThat(start(clean).state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
        )
      assertThat(advance(applying, State.SUCCEEDED, 1).state).isEqualTo(State.SUCCEEDED)
      assertThat(corrections.quarantineRawImpressionUpload(request).rawImpressionUpload.name)
        .startsWith("$PROVIDER/rawImpressionUploads/")
    }

  @Test
  fun `rejecting before applying releases the slot and a stale attempt cannot touch the next request`() =
    runBlocking {
      val created = client.createImpressionDeletion(submit("first"))
      val rejected = advance(created, State.REJECTED)
      val next = client.createImpressionDeletion(submit("next"))

      assertThat(rejected.state).isEqualTo(State.REJECTED)
      assertThat(advance(created, State.REJECTED)).isEqualTo(rejected)
      val stale = assertFailsWith<StatusException> { advance(created, State.APPLYING, 1) }
      assertThat(stale.status.code).isEqualTo(Status.Code.ABORTED)
      assertThat(get(next)).isEqualTo(next)
    }

  @Test
  fun `once applying the provider slot is released only by completion`() = runBlocking {
    val created = client.createImpressionDeletion(submit("first"))
    val early = assertFailsWith<StatusException> { advance(created, State.SUCCEEDED, 1) }
    assertThat(early.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    val etag = acquire(created, 1)
    val applying = advance(created, State.APPLYING, 1)
    assertThat(advance(created, State.APPLYING, 1)).isEqualTo(applying)
    val rejection = assertFailsWith<StatusException> { advance(applying, State.REJECTED) }
    assertThat(rejection.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    val blocked =
      assertFailsWith<StatusException> { client.createImpressionDeletion(submit("next")) }
    assertThat(blocked.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    val stillFenced = assertFailsWith<StatusException> { advance(applying, State.SUCCEEDED, 1) }
    assertThat(stillFenced.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    release(applying, etag)

    val completed = advance(applying, State.SUCCEEDED, 1)
    val delayedRetry = assertFailsWith<StatusException> { acquire(applying, 2) }
    assertThat(delayedRetry.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(advance(applying, State.SUCCEEDED, 1)).isEqualTo(completed)
    assertThat(get(completed).state).isEqualTo(State.SUCCEEDED)
    val next = client.createImpressionDeletion(submit("next"))
    assertThat(next.state).isEqualTo(State.PREPARING)
    val staleAfterNextAdmission = assertFailsWith<StatusException> { acquire(applying, 2) }
    assertThat(staleAfterNextAdmission.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    release(next, acquire(next, 1))
  }

  @Test
  fun `a newer fence owner invalidates an older completion even after releasing its fence`() =
    runBlocking {
      val created = client.createImpressionDeletion(submit("first"))
      // Attempt 1 took the fence, entered APPLYING, and released it before reporting completion.
      val firstFence = acquire(created, 1)
      val applying = advance(created, State.APPLYING, 1)
      release(applying, firstFence)
      val secondFence = acquire(applying, 2)

      val outdated = assertFailsWith<StatusException> { advance(applying, State.SUCCEEDED, 1) }
      assertThat(outdated.status.code).isEqualTo(Status.Code.ABORTED)
      assertThat(outdated.errorInfo?.domain).isEqualTo("edpaggregator.halo-cmm.org")
      assertThat(outdated.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_ATTEMPT_SUPERSEDED")

      release(applying, secondFence)
      val delayed = assertFailsWith<StatusException> { advance(applying, State.SUCCEEDED, 1) }
      assertThat(delayed.status.code).isEqualTo(Status.Code.ABORTED)
      assertThat(get(applying)).isEqualTo(applying)
      val blocked =
        assertFailsWith<StatusException> { client.createImpressionDeletion(submit("next")) }
      assertThat(blocked.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

      val completed = advance(applying, State.SUCCEEDED, 2)
      assertThat(completed.state).isEqualTo(State.SUCCEEDED)
      assertThat(advance(applying, State.SUCCEEDED, 2)).isEqualTo(completed)
      val staleReplay = assertFailsWith<StatusException> { advance(applying, State.SUCCEEDED, 1) }
      assertThat(staleReplay.status.code).isEqualTo(Status.Code.ABORTED)
    }

  @Test
  fun `only the current owner of the drained fence can start publication`() = runBlocking {
    val created = client.createImpressionDeletion(submit("first"))

    suspend fun assertNotReady() {
      val error = assertFailsWith<StatusException> { advance(created, State.APPLYING, 1) }
      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(get(created)).isEqualTo(created)
    }
    assertNotReady()
    val reservation = acquire(created, 1, drain = false)
    assertNotReady()
    val draining = advanceFence(created, reservation, VID_LABELING_EVICTION_FENCE_STATE_DRAINING)
    assertNotReady()
    release(created, draining)
    assertNotReady()

    val fence = acquire(created, 2)
    val stale = assertFailsWith<StatusException> { advance(created, State.APPLYING, 1) }
    assertThat(stale.status.code).isEqualTo(Status.Code.ABORTED)
    assertThat(stale.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_ATTEMPT_SUPERSEDED")
    assertThat(get(created)).isEqualTo(created)

    val applying = advance(created, State.APPLYING, 2)
    assertThat(applying.state).isEqualTo(State.APPLYING)
    assertThat(advance(created, State.APPLYING, 2)).isEqualTo(applying)
    val staleReplay = assertFailsWith<StatusException> { advance(created, State.APPLYING, 1) }
    assertThat(staleReplay.status.code).isEqualTo(Status.Code.ABORTED)
    release(applying, fence)
    val afterRelease = assertFailsWith<StatusException> { advance(created, State.APPLYING, 2) }
    assertThat(afterRelease.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(get(applying)).isEqualTo(applying)
  }

  @Test
  fun `only starting publication and completing deletion require a positive attempt number`() =
    runBlocking {
      val created = client.createImpressionDeletion(submit("first"))
      for ((state, attempt, reason) in
        listOf(
          Triple(State.SUCCEEDED, null, "REQUIRED_FIELD_NOT_SET"),
          Triple(State.SUCCEEDED, 0, "INVALID_FIELD_VALUE"),
          Triple(State.APPLYING, null, "REQUIRED_FIELD_NOT_SET"),
          Triple(State.APPLYING, 0, "INVALID_FIELD_VALUE"),
          Triple(State.REJECTED, 1, "INVALID_FIELD_VALUE"),
        )) {
        val error = assertFailsWith<StatusException> { advance(created, state, attempt) }
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertThat(error.errorInfo?.reason).isEqualTo(reason)
        assertThat(error.errorInfo?.metadataMap)
          .containsEntry("fieldName", "work_item_attempt_number")
      }
    }

  @Test
  fun `publication is scoped to the active deletion and only apply can write`() = runBlocking {
    val journal =
      ImpressionScrubPublicationJournal(
        spannerDatabase.databaseClient,
        requireAcceptedDeletion = true,
      )
    val provider = PROVIDER.substringAfter('/')
    val operation = deletionPublicationOperationId(provider, "first")
    val publication =
      Publication(
        ObjectVersion("gs://raw/file.parquet", 1L),
        ObjectVersion("gs://stage/file.parquet", 2L),
        Raw,
      )

    suspend fun pending(op: String = operation): Failure =
      assertFailsWith<PublicationFailure> { journal.pending(provider, op, "etag") }.reason
    suspend fun prepare(): Failure =
      assertFailsWith<PublicationFailure> {
          journal.prepare(provider, operation, "etag", publication)
        }
        .reason

    assertThat(pending()).isEqualTo(Failure.DELETION_NOT_ACTIVE)
    val created = client.createImpressionDeletion(submit("first"))
    assertThat(pending()).isEqualTo(Failure.FENCE_NOT_READY)
    assertThat(pending(deletionPublicationOperationId(provider, "not-approved")))
      .isEqualTo(Failure.DELETION_NOT_ACTIVE)
    assertThat(prepare()).isEqualTo(Failure.DELETION_NOT_ACTIVE)

    val fence = acquire(created, 1)
    assertThat(journal.pending(provider, operation, fence)).isEmpty()
    val applying = advance(created, State.APPLYING, 1)
    release(applying, fence)
    assertThat(prepare()).isEqualTo(Failure.FENCE_NOT_READY)
    advance(applying, State.SUCCEEDED, 1)
    assertThat(pending()).isEqualTo(Failure.DELETION_NOT_ACTIVE)
    assertThat(prepare()).isEqualTo(Failure.DELETION_NOT_ACTIVE)
  }

  @Test
  fun `holds mixed and unknown inputs while clean uploads can start`() = runBlocking {
    val deletion = client.createImpressionDeletion(submit("first"))
    val later = Timestamp.newBuilder().setSeconds(deletion.createTime.seconds + 60).build()
    val old = register("old", listOf(deletion.createTime))
    val mixed = register("mixed", listOf(later, deletion.createTime), batch = true)
    val unknown = register("unknown", listOf(later, null))
    val clean = register("clean", listOf(later, later), batch = true)

    val heldUploads =
      uploads
        .listRawImpressionUploads(
          listRawImpressionUploadsRequest { dataProviderResourceId = PROVIDER_ID }
        )
        .rawImpressionUploadsList
        .filter { it.impressionDeletionHold }
    assertThat(heldUploads.map { it.rawImpressionUploadResourceId })
      .containsExactly(
        old.rawImpressionUploadResourceId,
        mixed.rawImpressionUploadResourceId,
        unknown.rawImpressionUploadResourceId,
      )
    for (modelLine in listOf(old, mixed, unknown)) {
      val blocked = assertFailsWith<StatusException> { start(modelLine) }
      assertThat(blocked.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    }
    assertThat(held(clean)).isFalse()

    val fence = acquire(deletion, 1)
    val applying = advance(deletion, State.APPLYING, 1)
    assertThat(held(old)).isTrue()
    release(applying, fence)
    assertThat(start(clean).state)
      .isEqualTo(
        RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
      )
    advance(applying, State.SUCCEEDED, 1)
    assertThat(held(old)).isFalse()
    assertThat(start(old).state)
      .isEqualTo(
        RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
      )
  }

  @Test
  fun `raw only cutover allows clean uploads and waits for running older work only`() =
    runBlocking {
      val queued = register("queued", listOf(null))
      val running = start(register("running", listOf(null)))
      val deletion = client.createImpressionDeletion(submit("first"))
      val cleanTime = Timestamp.newBuilder().setSeconds(deletion.createTime.seconds + 60).build()
      val reserved = acquire(deletion, 1, drain = false)
      val draining = advanceFence(deletion, reserved, VID_LABELING_EVICTION_FENCE_STATE_DRAINING)
      val cleanWhileDraining = start(register("clean-while-draining", listOf(cleanTime)))

      assertThat(cleanWhileDraining.state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
        )
      val blocked =
        assertFailsWith<StatusException> {
          advanceFence(deletion, draining, VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
        }
      assertThat(blocked.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      modelLines.markRawImpressionUploadModelLineFailed(
        markRawImpressionUploadModelLineFailedRequest {
          dataProviderResourceId = PROVIDER_ID
          rawImpressionUploadResourceId = running.rawImpressionUploadResourceId
          rawImpressionUploadModelLineResourceId = running.rawImpressionUploadModelLineResourceId
          etag = running.etag
          requestId = UUID.randomUUID().toString()
          errorMessage = "Work item stopped"
          failureReason =
            FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_PROCESSING_FAILURE
        }
      )

      val fence = advanceFence(deletion, draining, VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
      val applying = advance(deletion, State.APPLYING, 1)
      val cleanDuringCutover =
        start(register("clean-during-cutover", listOf(cleanTime, cleanTime), batch = true))
      assertThat(cleanDuringCutover.state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
        )
      assertThat(held(queued)).isTrue()
      assertThat(assertFailsWith<StatusException> { start(queued) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)

      val oldRegistration =
        assertFailsWith<StatusException> {
          register("old-after-cutover", listOf(deletion.createTime))
        }
      assertThat(oldRegistration.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      val unverifiedRegistration =
        assertFailsWith<StatusException> {
          register("unverified-after-cutover", listOf(cleanTime, null), batch = true)
        }
      assertThat(unverifiedRegistration.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

      release(applying, fence)
      assertThat(
          register("clean-after-release", listOf(cleanTime), usePublicFileApi = true)
            .rawImpressionUploadResourceId
        )
        .isNotEmpty()
      for (batch in listOf(false, true)) {
        val denied =
          assertFailsWith<StatusRuntimeException> {
            register(
              "old-after-release-$batch",
              if (batch) listOf(cleanTime, null) else listOf(deletion.createTime),
              batch = batch,
              usePublicFileApi = true,
            )
          }
        assertThat(denied.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
        assertThat(denied.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
        assertThat(denied.errorInfo?.domain).isEqualTo("edpaggregator.halo-cmm.org")
      }
      advance(applying, State.SUCCEEDED, 1)
      assertThat(
          register("after-success", listOf(deletion.createTime, null), batch = true)
            .rawImpressionUploadResourceId
        )
        .isNotEmpty()
      assertThat(start(queued).state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
        )
    }

  @Test
  fun `rank cutover holds new rank work but allows clean labeling and resumes ranks before raw cleanup`() =
    runBlocking {
      val beforeDeletion = Timestamp.newBuilder().setSeconds(1).build()
      val rankRunning = start(register("rank-running", listOf(beforeDeletion)))
      val ranked =
        modelLines.markRawImpressionUploadModelLineRanking(
          markRawImpressionUploadModelLineRankingRequest {
            dataProviderResourceId = PROVIDER_ID
            rawImpressionUploadResourceId = rankRunning.rawImpressionUploadResourceId
            rawImpressionUploadModelLineResourceId =
              rankRunning.rawImpressionUploadModelLineResourceId
            etag = rankRunning.etag
            requestId = UUID.randomUUID().toString()
          }
        )
      suspend fun label(line: RawImpressionUploadModelLine) =
        modelLines.markRawImpressionUploadModelLineLabeling(
          markRawImpressionUploadModelLineLabelingRequest {
            dataProviderResourceId = PROVIDER_ID
            rawImpressionUploadResourceId = line.rawImpressionUploadResourceId
            rawImpressionUploadModelLineResourceId = line.rawImpressionUploadModelLineResourceId
            etag = line.etag
            requestId = UUID.randomUUID().toString()
          }
        )
      val memoizedLabeling = label(ranked)
      val deletion = client.createImpressionDeletion(submit("ranks", purgeRankMaps = true))
      val cleanTime = Timestamp.newBuilder().setSeconds(deletion.createTime.seconds + 60).build()
      val cleanRankQueued = register("rank-queued", listOf(cleanTime))
      val cleanDirect = register("clean-direct", listOf(cleanTime))
      assertThat(assertFailsWith<StatusException> { start(cleanRankQueued) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(label(cleanDirect).state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING
        )
      val reserved = acquire(deletion, 1, drain = false)
      val draining = advanceFence(deletion, reserved, VID_LABELING_EVICTION_FENCE_STATE_DRAINING)
      assertThat(assertFailsWith<StatusException> { start(cleanRankQueued) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(
          assertFailsWith<StatusException> {
              advanceFence(deletion, draining, VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
            }
            .status
            .code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      val stoppedMemoized =
        modelLines.markRawImpressionUploadModelLineFailed(
          markRawImpressionUploadModelLineFailedRequest {
            dataProviderResourceId = PROVIDER_ID
            rawImpressionUploadResourceId = memoizedLabeling.rawImpressionUploadResourceId
            rawImpressionUploadModelLineResourceId =
              memoizedLabeling.rawImpressionUploadModelLineResourceId
            etag = memoizedLabeling.etag
            requestId = UUID.randomUUID().toString()
            errorMessage = "Work item stopped"
            failureReason =
              FailureReason.RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_PROCESSING_FAILURE
          }
        )
      assertThat(assertFailsWith<StatusException> { label(stoppedMemoized) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      // The direct labeler remains in LABELING and does not hold up the fence.
      val fence = advanceFence(deletion, draining, VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
      val applying = advance(deletion, State.APPLYING, 1)
      assertThat(assertFailsWith<StatusException> { start(cleanRankQueued) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(
          assertFailsWith<StatusException> { advance(applying, State.RANKS_CLEANED, 2) }.status.code
        )
        .isEqualTo(Status.Code.ABORTED)
      release(applying, fence)

      // Releasing the fence after an unsuccessful attempt does not reopen rank writes.
      assertThat(
          assertFailsWith<StatusException> { advance(applying, State.RANKS_CLEANED, 1) }.status.code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(get(deletion).state).isEqualTo(State.APPLYING)
      assertThat(assertFailsWith<StatusException> { start(cleanRankQueued) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(
          assertFailsWith<StatusException> { advance(applying, State.SUCCEEDED, 1) }.status.code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      val retryFence = acquire(applying, 2, drain = false)
      assertThat(
          assertFailsWith<StatusException> { advance(applying, State.RANKS_CLEANED, 2) }.status.code
        )
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      val retryDraining =
        advanceFence(applying, retryFence, VID_LABELING_EVICTION_FENCE_STATE_DRAINING)
      advanceFence(applying, retryDraining, VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
      val ranksCleaned = advance(applying, State.RANKS_CLEANED, 2)
      assertThat(advance(applying, State.RANKS_CLEANED, 2)).isEqualTo(ranksCleaned)
      assertThat(assertFailsWith<StatusException> { acquire(applying, 3) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(get(deletion).state).isEqualTo(State.RANKS_CLEANED)
      // The older input stays held until the raw replacements are published.
      assertThat(assertFailsWith<StatusException> { label(stoppedMemoized) }.status.code)
        .isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(start(cleanRankQueued).state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
        )

      val heldRegistration =
        assertFailsWith<StatusRuntimeException> {
          register(
            "old-after-rank-checkpoint",
            listOf(deletion.createTime),
            usePublicFileApi = true,
          )
        }
      assertThat(heldRegistration.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
      register("clean-after-rank-checkpoint", listOf(cleanTime), usePublicFileApi = true)

      // The raw finalizer starts its own attempt sequence after rank cleanup.
      val rawFence = acquire(ranksCleaned, 1)
      release(ranksCleaned, rawFence)
      assertThat(advance(ranksCleaned, State.SUCCEEDED, 1).state).isEqualTo(State.SUCCEEDED)
      assertThat(label(stoppedMemoized).state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_LABELING
        )
    }

  @Test
  fun `a newer reported time cannot qualify an older generation for labeling`() = runBlocking {
    val deletion = client.createImpressionDeletion(submit("first"))
    val later = Timestamp.newBuilder().setSeconds(deletion.createTime.seconds + 60).build()
    for (batch in listOf(false, true)) {
      val id = "misreported-$batch"
      // A newer generation at the same URI must not verify the older registration.
      storageCreateTimes["gs://raw/$id/file-0.parquet" to 38L] = later
      val line = register(id, listOf(deletion.createTime), listOf(later), batch = batch)
      val denied = assertFailsWith<StatusException> { start(line) }
      assertThat(denied.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(held(line)).isTrue()
    }
    val unavailable = register("unavailable", listOf(null), listOf(later))
    assertThat(held(unavailable)).isTrue()
  }

  @Test
  fun `stale dispatcher cannot start pending work but a claimed upload can advance`() =
    runBlocking {
      val pending = register("pending", listOf(null))
      val claimed = start(register("claimed", listOf(null)))
      assertThat(held(pending)).isFalse()

      val deletion = client.createImpressionDeletion(submit("first"))
      val blocked = assertFailsWith<StatusException> { start(pending) }
      assertThat(blocked.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(
          modelLines
            .markRawImpressionUploadModelLineRanking(
              markRawImpressionUploadModelLineRankingRequest {
                dataProviderResourceId = PROVIDER_ID
                rawImpressionUploadResourceId = claimed.rawImpressionUploadResourceId
                rawImpressionUploadModelLineResourceId =
                  claimed.rawImpressionUploadModelLineResourceId
                etag = claimed.etag
                requestId = UUID.randomUUID().toString()
              }
            )
            .state
        )
        .isEqualTo(RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_RANKING)

      advance(deletion, State.REJECTED)
      assertThat(held(pending)).isFalse()
      assertThat(start(pending).state)
        .isEqualTo(
          RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_POOL_ASSIGNING
        )
    }

  private suspend fun register(
    id: String,
    sourceTimes: List<Timestamp?>,
    reportedTimes: List<Timestamp?> = sourceTimes,
    batch: Boolean = false,
    usePublicFileApi: Boolean = false,
  ): RawImpressionUploadModelLine {
    val upload =
      uploads.createRawImpressionUpload(
        createRawImpressionUploadRequest {
          dataProviderResourceId = PROVIDER_ID
          requestId = UUID.randomUUID().toString()
          rawImpressionUpload = rawImpressionUpload {
            doneBlobUri = "gs://raw/$id/done"
            doneBlobGeneration = 123
          }
        }
      )
    val registrations =
      sourceTimes.mapIndexed { index, time ->
        val uri = "gs://raw/$id/file-$index.parquet"
        if (time != null) storageCreateTimes[uri to 37L] = time
        createRawImpressionUploadFileRequest {
          requestId = UUID.randomUUID().toString()
          rawImpressionUploadFile = rawImpressionUploadFile {
            dataProviderResourceId = PROVIDER_ID
            rawImpressionUploadResourceId = upload.rawImpressionUploadResourceId
            blobUri = uri
            blobGeneration = 37
            sizeBytes = 100
            eventDate = date {
              year = 2025
              month = 1
              day = 1
            }
            reportedTimes[index]?.let { sourceBlobCreateTime = it }
          }
        }
      }
    if (usePublicFileApi) {
      val publicService = RawImpressionUploadFileService(files)
      val parentName = "$PROVIDER/rawImpressionUploads/${upload.rawImpressionUploadResourceId}"
      val publicRegistrations =
        registrations.map { registration ->
          val file = registration.rawImpressionUploadFile
          publicCreateFileRequest {
            parent = parentName
            requestId = registration.requestId
            rawImpressionUploadFile = publicFile {
              blobUri = file.blobUri
              blobGeneration = file.blobGeneration
              sizeBytes = file.sizeBytes
              eventDate = file.eventDate
              if (file.hasSourceBlobCreateTime()) {
                sourceBlobCreateTime = file.sourceBlobCreateTime
              }
            }
          }
        }
      if (batch) {
        publicService.batchCreateRawImpressionUploadFiles(
          publicBatchCreateFilesRequest {
            parent = parentName
            requests += publicRegistrations
          }
        )
      } else {
        for (registration in publicRegistrations) {
          publicService.createRawImpressionUploadFile(registration)
        }
      }
    } else if (batch) {
      files.batchCreateRawImpressionUploadFiles(
        batchCreateRawImpressionUploadFilesRequest {
          dataProviderResourceId = PROVIDER_ID
          rawImpressionUploadResourceId = upload.rawImpressionUploadResourceId
          requests += registrations
        }
      )
    } else {
      for (registration in registrations) files.createRawImpressionUploadFile(registration)
    }
    val modelLine =
      modelLines.createRawImpressionUploadModelLine(
        createRawImpressionUploadModelLineRequest {
          dataProviderResourceId = PROVIDER_ID
          rawImpressionUploadResourceId = upload.rawImpressionUploadResourceId
          requestId = UUID.randomUUID().toString()
          rawImpressionUploadModelLine = rawImpressionUploadModelLine {
            cmmsModelLine = "modelProviders/mp/modelSuites/ms/modelLines/$id"
          }
        }
      )
    uploads.markRawImpressionUploadRegistrationComplete(
      markRawImpressionUploadRegistrationCompleteRequest {
        dataProviderResourceId = PROVIDER_ID
        rawImpressionUploadResourceId = upload.rawImpressionUploadResourceId
        etag = upload.etag
        requestId = UUID.randomUUID().toString()
      }
    )
    return modelLine
  }

  private suspend fun held(line: RawImpressionUploadModelLine): Boolean =
    uploads
      .getRawImpressionUpload(
        getRawImpressionUploadRequest {
          dataProviderResourceId = PROVIDER_ID
          rawImpressionUploadResourceId = line.rawImpressionUploadResourceId
        }
      )
      .impressionDeletionHold

  private suspend fun start(line: RawImpressionUploadModelLine): RawImpressionUploadModelLine =
    modelLines.markRawImpressionUploadModelLinePoolAssigning(
      markRawImpressionUploadModelLinePoolAssigningRequest {
        dataProviderResourceId = PROVIDER_ID
        rawImpressionUploadResourceId = line.rawImpressionUploadResourceId
        rawImpressionUploadModelLineResourceId = line.rawImpressionUploadModelLineResourceId
        etag = line.etag
        requestId = UUID.randomUUID().toString()
      }
    )

  private suspend fun get(deletion: ImpressionDeletion): ImpressionDeletion =
    client.getImpressionDeletion(
      GetImpressionDeletionRequest.newBuilder().setName(deletion.name).build()
    )

  private suspend fun advance(
    deletion: ImpressionDeletion,
    state: State,
    attempt: Int? = null,
  ): ImpressionDeletion =
    client.advanceImpressionDeletion(
      AdvanceImpressionDeletionRequest.newBuilder()
        .setName(deletion.name)
        .setEtag(deletion.etag)
        .setTargetState(state)
        .apply { attempt?.let { setWorkItemAttemptNumber(it) } }
        .build()
    )

  private fun operationFor(deletion: ImpressionDeletion): String {
    val id = deletion.name.substringAfterLast('/')
    return if (deletion.purgeRankMaps && deletion.state != State.RANKS_CLEANED) {
      deletionRankCleanupOperationId(PROVIDER_ID, id)
    } else {
      deletionPublicationOperationId(PROVIDER_ID, id)
    }
  }

  private suspend fun acquire(
    deletion: ImpressionDeletion,
    attempt: Int,
    drain: Boolean = true,
  ): String {
    val reserved =
      uploads
        .acquireRawImpressionUploadEvictionFence(
          acquireRawImpressionUploadEvictionFenceRequest {
            dataProviderResourceId = PROVIDER_ID
            evictionOperationId = operationFor(deletion)
            requestId = UUID.randomUUID().toString()
            state = VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
            workItemAttemptNumber = attempt
          }
        )
        .etag
    if (!drain) return reserved
    val draining = advanceFence(deletion, reserved, VID_LABELING_EVICTION_FENCE_STATE_DRAINING)
    return advanceFence(deletion, draining, VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
  }

  private suspend fun advanceFence(
    deletion: ImpressionDeletion,
    fenceEtag: String,
    fenceState: VidLabelingEvictionFenceState,
  ): String =
    uploads
      .advanceRawImpressionUploadEvictionFence(
        advanceRawImpressionUploadEvictionFenceRequest {
          dataProviderResourceId = PROVIDER_ID
          evictionOperationId = operationFor(deletion)
          requestId = UUID.randomUUID().toString()
          state = fenceState
          etag = fenceEtag
        }
      )
      .etag

  private suspend fun release(deletion: ImpressionDeletion, fenceEtag: String) {
    uploads.releaseRawImpressionUploadEvictionFence(
      releaseRawImpressionUploadEvictionFenceRequest {
        dataProviderResourceId = PROVIDER_ID
        evictionOperationId = operationFor(deletion)
        requestId = UUID.randomUUID().toString()
        etag = fenceEtag
      }
    )
  }

  companion object {
    @get:ClassRule @JvmStatic val emulator = SpannerEmulatorRule()

    private const val PROVIDER_ID = "edp"
    private const val PROVIDER = "dataProviders/$PROVIDER_ID"

    private fun submit(
      id: String,
      column: String = "account_id",
      parent: String = PROVIDER,
      purgeRankMaps: Boolean = false,
    ): CreateImpressionDeletionRequest =
      CreateImpressionDeletionRequest.newBuilder()
        .setParent(parent)
        .setImpressionDeletionId(id)
        .setImpressionDeletion(
          ImpressionDeletion.newBuilder()
            .setReferenceBucketColumn(column)
            .setPurgeRankMaps(purgeRankMaps)
            .setArchivedFilesAction(ArchivedFilesAction.PURGE_ARCHIVED_FILES)
            .setInputFile(
              ImpressionDeletion.InputFile.newBuilder()
                .setUri("gs://staging/requests/test-edp/$id")
                .setGeneration(17)
                .setFormat(InputFormat.EDP_KMS)
            )
        )
        .build()
  }
}
