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
import com.google.cloud.spanner.Key
import com.google.cloud.spanner.Mutation
import com.google.cloud.spanner.SpannerException
import com.google.cloud.spanner.Value
import com.google.common.truth.Truth.assertThat
import io.grpc.ManagedChannelBuilder
import io.grpc.ServerBuilder
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.findRawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getRawImpressionUploadByResourceId
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.getVidLabelingEvictionFence
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.AdvanceUploadHealingStepRequest
import org.wfanet.measurement.internal.edpaggregator.FinalizeUploadHealingOperationRequestKt
import org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifestKt
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequestKt
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineFailureReason
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineRecoveryAction
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineState
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadState
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperation
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub
import org.wfanet.measurement.internal.edpaggregator.UploadHealingStep
import org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
import org.wfanet.measurement.internal.edpaggregator.advanceUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.advanceUploadHealingStepRequest
import org.wfanet.measurement.internal.edpaggregator.approveUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.finalizeUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.getUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.getUploadHealingStepRequest
import org.wfanet.measurement.internal.edpaggregator.labeledOutputManifest
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingOperationsRequest
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingStepsRequest
import org.wfanet.measurement.internal.edpaggregator.reconcileUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.retryUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.uploadHealingOperation
import org.wfanet.measurement.internal.edpaggregator.uploadHealingStep

@RunWith(JUnit4::class)
class SpannerUploadHealingOperationServiceTest {
  @get:Rule
  val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)

  @Test
  fun `availability-syncing replacement enters pending handoff before completion`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph(
      replacementUploadState = RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE,
      replacementModelLineState =
        RawImpressionUploadModelLineState
          .RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
    )
    val createRequest = createRequest(memoized = false)

    val created = activateOperation(service, createRequest)
    val replayed =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )

    assertThat(created.stepsList.single().state)
      .isEqualTo(UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION)
    assertThat(replayed).isEqualTo(created.copy { steps.clear() })

    val waitingRequest = advanceUploadHealingStepRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      uploadHealingStepId = 1L
      etag = created.stepsList.single().etag
      action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
      requestId = WAITING_REQUEST_ID
    }
    val waiting = service.advanceUploadHealingStep(waitingRequest)
    val waitingReplay = service.advanceUploadHealingStep(waitingRequest)

    assertThat(waiting.state)
      .isEqualTo(UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT)
    assertThat(waitingReplay).isEqualTo(waiting)
    assertThat(waiting.hasEvictionCompleteTime()).isTrue()

    val started =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = waiting.etag
          action = AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY
          recoveryDoneBlobGeneration = RECOVERY_GENERATION
          requestId = STARTED_REQUEST_ID
        }
      )

    assertThat(started.recoveryDoneBlobGeneration).isEqualTo(RECOVERY_GENERATION)
    assertThat(started.evictionCompleteTime).isEqualTo(waiting.evictionCompleteTime)

    val completeRequest = advanceUploadHealingStepRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      uploadHealingStepId = 1L
      etag = started.etag
      action = AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT
      replacementRawImpressionUploadResourceId = REPLACEMENT_UPLOAD_ID
      requestId = COMPLETE_REQUEST_ID
    }
    val completed = service.advanceUploadHealingStep(completeRequest)

    assertThat(completed.state)
      .isEqualTo(UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE)
    assertThat(completed.replacementRawImpressionUploadResourceId).isEqualTo(REPLACEMENT_UPLOAD_ID)
    assertThat(completed.evictionCompleteTime).isEqualTo(waiting.evictionCompleteTime)
    val pendingOperation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(pendingOperation.state)
      .isEqualTo(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
      )
    assertThat(service.advanceUploadHealingStep(completeRequest)).isEqualTo(completed)
    val attentionOperation =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = pendingOperation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
          requestId = HANDOFF_ATTENTION_REQUEST_ID
        }
      )
    assertThat(attentionOperation.resumeState)
      .isEqualTo(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
      )
    val resumedOperation =
      service.retryUploadHealingOperation(
        retryUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = attentionOperation.etag
          requestId = HANDOFF_RETRY_REQUEST_ID
        }
      )
    assertThat(resumedOperation.state)
      .isEqualTo(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
      )
    val completeOperationRequest = advanceUploadHealingOperationRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      etag = resumedOperation.etag
      state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE
      requestId = HANDOFF_COMPLETE_REQUEST_ID
    }
    val completedOperation = service.advanceUploadHealingOperation(completeOperationRequest)
    assertThat(completedOperation.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE)
    assertThat(service.advanceUploadHealingOperation(completeOperationRequest))
      .isEqualTo(completedOperation)
    Unit
  }

  @Test
  fun `completion accepts its recorded replacement before a newer deferred revision`() =
    runBlocking {
      val (service, started) = checkpointRecoveryWithDeferredRevision(OPERATION_ID)

      val completed =
        service.advanceUploadHealingStep(
          advanceUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 1L
            etag = started.etag
            action = AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT
            replacementRawImpressionUploadResourceId = REPLACEMENT_UPLOAD_ID
            requestId = COMPLETE_REQUEST_ID
          }
        )

      assertThat(completed.state)
        .isEqualTo(UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE)
      assertThat(completed.replacementRawImpressionUploadResourceId)
        .isEqualTo(REPLACEMENT_UPLOAD_ID)
      val deferred =
        spannerDatabase.databaseClient.singleUse().use {
          it
            .getRawImpressionUploadByResourceId(DATA_PROVIDER_ID, "deferred-next")
            .rawImpressionUpload
        }
      assertThat(deferred.processingDeferred).isTrue()
      assertThat(deferred.state)
        .isEqualTo(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED)
    }

  @Test
  fun `completion rejects another operations replacement behind a deferred revision`() =
    runBlocking {
      val (service, started) = checkpointRecoveryWithDeferredRevision(UUID.randomUUID().toString())

      val error =
        assertFailsWith<StatusRuntimeException> {
          service.advanceUploadHealingStep(
            advanceUploadHealingStepRequest {
              dataProviderResourceId = DATA_PROVIDER_ID
              uploadHealingOperationId = OPERATION_ID
              uploadHealingStepId = 1L
              etag = started.etag
              action = AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT
              replacementRawImpressionUploadResourceId = REPLACEMENT_UPLOAD_ID
              requestId = COMPLETE_REQUEST_ID
            }
          )
        }

      assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(error).hasMessageThat().contains("latest")
    }

  private suspend fun checkpointRecoveryWithDeferredRevision(
    replacementOperationId: String
  ): Pair<SpannerUploadHealingOperationService, UploadHealingStep> {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    insertUploadGraph(
      replacementUploadState = RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_ACTIVE,
      replacementModelLineState =
        RawImpressionUploadModelLineState
          .RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_AVAILABILITY_SYNCING,
    )
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created = activateOperation(service, createRequest(memoized = false))
    val waiting =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = created.stepsList.single().etag
          action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
          requestId = WAITING_REQUEST_ID
        }
      )
    val operation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    service.advanceUploadHealingOperation(
      advanceUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = operation.etag
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING
        requestId = UUID.randomUUID().toString()
      }
    )
    val started =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = waiting.etag
          action = AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY
          recoveryDoneBlobGeneration = RECOVERY_GENERATION
          requestId = STARTED_REQUEST_ID
        }
      )
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUpload")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(2L)
          .set("EvictionOperationId")
          .to(replacementOperationId)
          .build(),
        Mutation.newInsertBuilder("RawImpressionUpload")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(3L)
          .set("RawImpressionUploadResourceId")
          .to("deferred-next")
          .set("DoneBlobUri")
          .to(DONE_BLOB_URI)
          .set("DoneBlobGeneration")
          .to(RECOVERY_GENERATION + 1)
          .set("DoneBlobCreateTime")
          .to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(3L, 0))
          .set("ReplacesRawImpressionUploadResourceId")
          .to(REPLACEMENT_UPLOAD_ID)
          .set("RegistrationComplete")
          .to(true)
          .set("ProcessingDeferred")
          .to(true)
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED))
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build(),
      )
    )
    return service to started
  }

  @Test
  fun `pending handoff releases rather than transfers the fence`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    val operation =
      activateOperation(
        service,
        createRequest(
          memoized = false,
          recoveryAction =
            RawImpressionUploadModelLineRecoveryAction
              .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT,
          recoveryTarget = false,
        ),
      )
    insertCorrectionCandidate(CANDIDATE_IDS[1])

    service.advanceUploadHealingStep(
      advanceUploadHealingStepRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingStepId = 1L
        etag = operation.stepsList.single().etag
        action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
        requestId = WAITING_REQUEST_ID
      }
    )

    val fence =
      spannerDatabase.databaseClient.singleUse().use {
        it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
      }
    assertThat(fence).isNull()
    val pendingOperation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(pendingOperation.state)
      .isEqualTo(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
      )
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[1]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_PENDING)
  }

  @Test
  fun `create draft associates multiple correction candidates`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    insertCorrectionCandidate(CANDIDATE_IDS[1])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)

    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(
          CANDIDATE_IDS.take(2),
          listOf(
            planStep(1L, SOURCE_UPLOAD_ID),
            planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1]),
          ),
        )
      )

    assertThat(operation.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED)
    assertThat(operation.rawImpressionUploadCorrectionCandidateIdsList)
      .containsExactlyElementsIn(CANDIDATE_IDS.take(2))
      .inOrder()
    for (candidateId in CANDIDATE_IDS.take(2)) {
      val candidate = readCorrectionCandidate(candidateId)
      assertThat(candidate.state)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
      assertThat(candidate.uploadHealingOperationId).isEqualTo(OPERATION_ID)
    }
  }

  @Test
  fun `legacy null plan format reads as finalized version one`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    service.reconcileUploadHealingOperation(createRequest(memoized = false))
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("UploadHealingOperation")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("UploadHealingOperationId")
          .to(OPERATION_ID)
          .set("PlanFormatVersion")
          .to(null as Long?)
          .set("OutputManifestState")
          .to(null as Long?)
          .build()
      )
    )

    val operation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )

    assertThat(operation.planFormatVersion).isEqualTo(1)
    assertThat(operation.outputManifestState)
      .isEqualTo(
        UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
      )
  }

  @Test
  fun `reconcile creates and refreshes one draft idempotently`() = runBlocking {
    CANDIDATE_IDS.take(2).forEach { insertCorrectionCandidate(it) }
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val initial = draftRequest(CANDIDATE_IDS.take(1), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
    val created =
      service.reconcileUploadHealingOperation(
        reconcileUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingOperation = initial.uploadHealingOperation
          requestId = CREATE_REQUEST_ID
        }
      )
    val refreshRequest = reconcileUploadHealingOperationRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      uploadHealingOperation =
        initial.uploadHealingOperation.copy {
          rawImpressionUploadCorrectionCandidateIds.clear()
          rawImpressionUploadCorrectionCandidateIds += CANDIDATE_IDS.take(2)
          steps += planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1])
        }
      etag = created.etag
      requestId = RECONCILE_REQUEST_ID
    }

    val refreshed = service.reconcileUploadHealingOperation(refreshRequest)
    val replayed = service.reconcileUploadHealingOperation(refreshRequest)

    assertThat(refreshed.rawImpressionUploadCorrectionCandidateIdsList)
      .containsExactlyElementsIn(CANDIDATE_IDS.take(2))
      .inOrder()
    assertThat(replayed).isEqualTo(refreshed)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[1]).uploadHealingOperationId)
      .isEqualTo(OPERATION_ID)
    Unit
  }

  @Test
  fun `reconcile rejects a stale draft etag`() = runBlocking {
    CANDIDATE_IDS.take(2).forEach { insertCorrectionCandidate(it) }
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val initial = draftRequest(CANDIDATE_IDS.take(1), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
    service.reconcileUploadHealingOperation(
      reconcileUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingOperation = initial.uploadHealingOperation
        requestId = CREATE_REQUEST_ID
      }
    )

    val exception =
      assertFailsWith<StatusRuntimeException> {
        service.reconcileUploadHealingOperation(
          reconcileUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingOperation =
              initial.uploadHealingOperation.copy {
                rawImpressionUploadCorrectionCandidateIds.clear()
                rawImpressionUploadCorrectionCandidateIds += CANDIDATE_IDS.take(2)
                steps += planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1])
              }
            etag = "stale"
            requestId = RECONCILE_REQUEST_ID
          }
        )
      }

    assertThat(exception.status.code).isEqualTo(Status.Code.ABORTED)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[1]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_PENDING)
    Unit
  }

  @Test
  fun `reconcile request ID cannot be reused for a different plan`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val request = draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
    service.reconcileUploadHealingOperation(
      reconcileUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingOperation = request.uploadHealingOperation
        requestId = CREATE_REQUEST_ID
      }
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.reconcileUploadHealingOperation(
          reconcileUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingOperation = request.uploadHealingOperation.copy { reason = "different" }
            requestId = CREATE_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `no-op reconcile reserves its request ID`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val request = draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
    val created =
      service.reconcileUploadHealingOperation(
        reconcileUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingOperation = request.uploadHealingOperation
          requestId = CREATE_REQUEST_ID
        }
      )
    service.reconcileUploadHealingOperation(
      reconcileUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingOperation = request.uploadHealingOperation
        etag = created.etag
        requestId = RECONCILE_REQUEST_ID
      }
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.reconcileUploadHealingOperation(
          reconcileUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingOperation = request.uploadHealingOperation.copy { reason = "different" }
            etag = created.etag
            requestId = RECONCILE_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `second controller cannot claim with a stale approved etag`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    service.advanceUploadHealingOperation(
      advanceUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = approved.etag
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
        requestId = UUID.randomUUID().toString()
      }
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = approved.etag
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
            requestId = UUID.randomUUID().toString()
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.ABORTED)
  }

  @Test
  fun `advance operation retry returns success after commit`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    val request = advanceUploadHealingOperationRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      etag = approved.etag
      state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
      requestId = ADVANCE_REQUEST_ID
    }

    val advanced = service.advanceUploadHealingOperation(request)
    val retried = service.advanceUploadHealingOperation(request)

    assertThat(retried).isEqualTo(advanced)
  }

  @Test
  fun `advance operation rejects request ID reused with different transition`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    service.advanceUploadHealingOperation(
      advanceUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = approved.etag
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
        requestId = ADVANCE_REQUEST_ID
      }
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = approved.etag
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
            requestId = ADVANCE_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `reconcile replaces a superseded draft candidate`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val initial =
      service.reconcileUploadHealingOperation(
        reconcileUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingOperation =
            draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
              .uploadHealingOperation
          requestId = CREATE_REQUEST_ID
        }
      )
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadCorrectionCandidate")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[0])
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED))
          .set("SupersedingRawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[1])
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )
    insertCorrectionCandidate(CANDIDATE_IDS[1])

    val refreshed =
      service.reconcileUploadHealingOperation(
        reconcileUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingOperation =
            draftRequest(
                listOf(CANDIDATE_IDS[1]),
                listOf(planStep(1L, SOURCE_UPLOAD_ID, candidateId = CANDIDATE_IDS[1])),
              )
              .uploadHealingOperation
          etag = initial.etag
          requestId = RECONCILE_REQUEST_ID
        }
      )

    assertThat(refreshed.rawImpressionUploadCorrectionCandidateIdsList)
      .containsExactly(CANDIDATE_IDS[1])
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[1]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
  }

  @Test
  fun `step pages follow recovery order and reject a changed plan`() =
    runBlocking<Unit> {
      insertCorrectionCandidate(CANDIDATE_IDS[0])
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      val draft =
        draftRequest(
          listOf(CANDIDATE_IDS[0]),
          listOf(planStep(2L, REPLACEMENT_UPLOAD_ID), planStep(1L, SOURCE_UPLOAD_ID)),
        )
      val plan = service.reconcileUploadHealingOperation(draft)
      val request = listUploadHealingStepsRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        pageSize = 1
      }

      val first = service.listUploadHealingSteps(request)
      assertThat(first.uploadHealingStepsList.map { it.uploadHealingStepId }).containsExactly(1L)
      assertThat(first.hasNextPageToken()).isTrue()
      val step =
        service.getUploadHealingStep(
          getUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 1L
          }
        )
      assertThat(step).isEqualTo(first.uploadHealingStepsList.single())
      val nextRequest = request.copy { pageToken = first.nextPageToken }
      val last = service.listUploadHealingSteps(nextRequest)
      assertThat(last.uploadHealingStepsList.map { it.uploadHealingStepId }).containsExactly(2L)
      assertThat(last.hasNextPageToken()).isFalse()
      val summary =
        service.getUploadHealingOperation(
          getUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
          }
        )
      assertThat(summary.stepsList).isEmpty()
      assertThat(summary.etag).isEqualTo(plan.etag)
      service.reconcileUploadHealingOperation(
        draft.copy {
          requestId = UUID.randomUUID().toString()
          etag = plan.etag
          uploadHealingOperation = uploadHealingOperation.copy { reason = "updated diagnosis" }
        }
      )
      val error =
        assertFailsWith<StatusRuntimeException> { service.listUploadHealingSteps(nextRequest) }
      assertThat(error.status.code).isEqualTo(Status.Code.ABORTED)
    }

  @Test
  fun `step pages cap the count even with large deployed manifests`() =
    runBlocking<Unit> {
      insertCorrectionCandidate(CANDIDATE_IDS[0])
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      val steps =
        (1L..5L).map { id ->
          val uploadId = if (id == 1L) SOURCE_UPLOAD_ID else "predecessor-$id"
          planStep(id, uploadId).copy {
            labeledOutputManifest = sizedManifest(uploadId, entryCount = 1000, uriPad = 990)
          }
        }
      val plan = service.reconcileUploadHealingOperation(draftRequest(CANDIDATE_IDS.take(1), steps))
      assertThat(plan.serializedSize).isGreaterThan(4 * 1024 * 1024)
      val request = listUploadHealingStepsRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        pageSize = 100
      }

      val first = service.listUploadHealingSteps(request)
      assertThat(first.uploadHealingStepsList)
        .containsExactlyElementsIn(plan.stepsList.take(3))
        .inOrder()
      assertThat(first.serializedSize).isGreaterThan(3_000_000)
      assertThat(first.serializedSize).isLessThan(4 * 1024 * 1024)
      assertThat(first.hasNextPageToken()).isTrue()
      val second = service.listUploadHealingSteps(request.copy { pageToken = first.nextPageToken })
      assertThat(second.uploadHealingStepsList)
        .containsExactlyElementsIn(plan.stepsList.drop(3))
        .inOrder()
      assertThat(second.hasNextPageToken()).isFalse()

      val summary =
        service.getUploadHealingOperation(
          getUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
          }
        )
      assertThat(summary).isEqualTo(plan.copy { this.steps.clear() })
      assertThat(summary.serializedSize).isLessThan(1024)
      val operations =
        service.listUploadHealingOperations(
          listUploadHealingOperationsRequest { dataProviderResourceId = DATA_PROVIDER_ID }
        )
      assertThat(operations.uploadHealingOperationsList).containsExactly(summary)
      assertThat(operations.serializedSize).isLessThan(1024)
    }

  @Test
  fun `reconcile rejects violations of manifest and metadata bounds before persisting`() =
    runBlocking<Unit> {
      insertCorrectionCandidate(CANDIDATE_IDS[0])
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      val step = planStep(1L, SOURCE_UPLOAD_ID)
      val draft = draftRequest(CANDIDATE_IDS.take(1), listOf(step))
      for (manifest in
        listOf(
          sizedManifest(SOURCE_UPLOAD_ID, entryCount = 4097, uriPad = 0),
          sizedManifest(SOURCE_UPLOAD_ID, entryCount = 1, uriPad = 700, char = '界'),
          sizedManifest(SOURCE_UPLOAD_ID, entryCount = 1000, uriPad = 1100),
        )) {
        assertInvalidPayload {
          service.reconcileUploadHealingOperation(
            draft.copy {
              uploadHealingOperation =
                uploadHealingOperation.copy {
                  steps.clear()
                  steps += step.copy { labeledOutputManifest = manifest }
                }
            }
          )
        }
      }
      val provisional =
        sizedManifest(SOURCE_UPLOAD_ID, entryCount = 1000, uriPad = 998).copy {
          val entries = blobs.toList()
          blobs.clear()
          blobs += entries.map { it.toBuilder().clearGeneration().build() }
        }
      assertThat(provisional.serializedSize).isLessThan(1024 * 1024)
      assertInvalidPayload {
        service.reconcileUploadHealingOperation(
          draft.copy {
            uploadHealingOperation =
              uploadHealingOperation.copy {
                planFormatVersion = 2
                outputManifestState =
                  UploadHealingOperation.OutputManifestState
                    .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_PROVISIONAL
                steps.clear()
                steps += step.copy { labeledOutputManifest = provisional }
              }
          }
        )
      }
      assertInvalidPayload {
        service.reconcileUploadHealingOperation(
          draft.copy {
            uploadHealingOperation = uploadHealingOperation.copy { reason = "界".repeat(3000) }
          }
        )
      }
      val error =
        assertFailsWith<StatusRuntimeException> {
          service.getUploadHealingOperation(
            getUploadHealingOperationRequest {
              dataProviderResourceId = DATA_PROVIDER_ID
              uploadHealingOperationId = OPERATION_ID
            }
          )
        }
      assertThat(error.status.code).isEqualTo(Status.Code.NOT_FOUND)
      assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_PENDING)
    }

  @Test
  fun `legacy plans can replay saved mutations while new writes obey manifest limits`() =
    runBlocking<Unit> {
      insertCorrectionCandidate(CANDIDATE_IDS[0])
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      val step = planStep(1L, SOURCE_UPLOAD_ID)
      val draft = draftRequest(CANDIDATE_IDS.take(1), listOf(step))
      val created = service.reconcileUploadHealingOperation(draft)
      // A previous release could persist these short URIs within the stored byte budget.
      val manifest = sizedManifest(SOURCE_UPLOAD_ID, entryCount = 4097, uriPad = 0)
      assertThat(manifest.serializedSize).isLessThan(1024 * 1024)
      val legacyStep = step.copy { labeledOutputManifest = manifest }
      val legacyDraft = draftRequest(CANDIDATE_IDS.take(1), listOf(legacyStep))
      val finalizeRequest = finalizeUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = created.etag
        requestId = UUID.randomUUID().toString()
        stepManifests +=
          FinalizeUploadHealingOperationRequestKt.stepManifest {
            uploadHealingStepId = 1L
            labeledOutputManifest = manifest
          }
      }
      spannerDatabase.databaseClient.write(
        listOf(
          Mutation.newUpdateBuilder("UploadHealingStep")
            .set("DataProviderResourceId")
            .to(DATA_PROVIDER_ID)
            .set("UploadHealingOperationId")
            .to(OPERATION_ID)
            .set("UploadHealingStepId")
            .to(1L)
            .set("LabeledOutputManifest")
            .to(CloudByteArray.copyFrom(manifest.toByteArray()))
            .build()
        )
      )
      val replayedDraft = service.reconcileUploadHealingOperation(legacyDraft)
      assertThat(replayedDraft.stepsList.single().labeledOutputManifest).isEqualTo(manifest)
      assertInvalidPayload {
        service.reconcileUploadHealingOperation(
          legacyDraft.copy {
            requestId = UUID.randomUUID().toString()
            etag = created.etag
          }
        )
      }
      val fingerprint = MessageDigest.getInstance("SHA-256").digest(finalizeRequest.toByteArray())
      // Seed the mutation record written by a successful pre-upgrade finalization.
      spannerDatabase.databaseClient.write(
        listOf(
          Mutation.newUpdateBuilder("UploadHealingOperation")
            .set("DataProviderResourceId")
            .to(DATA_PROVIDER_ID)
            .set("UploadHealingOperationId")
            .to(OPERATION_ID)
            .set("MutationRequestIds")
            .toStringArray(listOf(finalizeRequest.requestId))
            .set("MutationRequestFingerprints")
            .toBytesArray(listOf(CloudByteArray.copyFrom(fingerprint)))
            .build()
        )
      )
      val replayedFinalize = service.finalizeUploadHealingOperation(finalizeRequest)
      assertThat(replayedFinalize.stepsList.single().labeledOutputManifest).isEqualTo(manifest)
      assertThat(replayedFinalize.etag).isEqualTo(created.etag)
      assertInvalidPayload {
        service.finalizeUploadHealingOperation(
          finalizeRequest.copy { requestId = UUID.randomUUID().toString() }
        )
      }
    }

  @Test
  fun `database rejects oversized read payloads from direct writes`() =
    runBlocking<Unit> {
      insertCorrectionCandidate(CANDIDATE_IDS[0])
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      service.reconcileUploadHealingOperation(createRequest(memoized = false))

      val stepManifest = sizedManifest(SOURCE_UPLOAD_ID, entryCount = 1000, uriPad = 1100)
      val stepError =
        assertFailsWith<SpannerException> {
          spannerDatabase.databaseClient.write(
            listOf(
              Mutation.newUpdateBuilder("UploadHealingStep")
                .set("DataProviderResourceId")
                .to(DATA_PROVIDER_ID)
                .set("UploadHealingOperationId")
                .to(OPERATION_ID)
                .set("UploadHealingStepId")
                .to(1L)
                .set("LabeledOutputManifest")
                .to(CloudByteArray.copyFrom(stepManifest.toByteArray()))
                .build()
            )
          )
        }
      assertThat(stepError.message).contains("UploadHealingStepReadPayloadBound")

      val operationError =
        assertFailsWith<SpannerException> {
          spannerDatabase.databaseClient.write(
            listOf(
              Mutation.newUpdateBuilder("UploadHealingOperation")
                .set("DataProviderResourceId")
                .to(DATA_PROVIDER_ID)
                .set("UploadHealingOperationId")
                .to(OPERATION_ID)
                .set("Reason")
                .to("界".repeat(3000))
                .build()
            )
          )
        }
      assertThat(operationError.message).contains("UploadHealingOperationReadPayloadBound")
    }

  @Test
  fun `oversized manifests report invalid argument over gRPC`() =
    runBlocking<Unit> {
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      val server = ServerBuilder.forPort(0).addService(service).build().start()
      val channel =
        ManagedChannelBuilder.forAddress("localhost", server.port).usePlaintext().build()
      try {
        val stub = UploadHealingOperationServiceCoroutineStub(channel)
        val manifest = sizedManifest(SOURCE_UPLOAD_ID, entryCount = 4097, uriPad = 0)
        val step = planStep(1L, SOURCE_UPLOAD_ID).copy { labeledOutputManifest = manifest }
        val reconcileError =
          assertFailsWith<StatusException> {
            stub
              .withDeadlineAfter(15, TimeUnit.SECONDS)
              .reconcileUploadHealingOperation(draftRequest(CANDIDATE_IDS.take(1), listOf(step)))
          }
        assertThat(reconcileError.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertThat(reconcileError.status.description).contains("4096")

        val finalizeError =
          assertFailsWith<StatusException> {
            stub
              .withDeadlineAfter(15, TimeUnit.SECONDS)
              .finalizeUploadHealingOperation(
                finalizeUploadHealingOperationRequest {
                  dataProviderResourceId = DATA_PROVIDER_ID
                  uploadHealingOperationId = OPERATION_ID
                  requestId = UUID.randomUUID().toString()
                  etag = "before-finalize"
                  stepManifests +=
                    FinalizeUploadHealingOperationRequestKt.stepManifest {
                      uploadHealingStepId = 1L
                      labeledOutputManifest = manifest
                    }
                }
              )
          }
        assertThat(finalizeError.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
        assertThat(finalizeError.status.description).contains("4096")
      } finally {
        channel.shutdownNow()
        server.shutdownNow()
      }
    }

  private suspend fun assertInvalidPayload(action: suspend () -> Unit) {
    val error = assertFailsWith<StatusRuntimeException> { action() }
    assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  private fun sizedManifest(uploadId: String, entryCount: Int, uriPad: Int, char: Char = 'a') =
    labeledOutputManifest {
      val padding = char.toString().repeat(uriPad)
      repeat(entryCount) { index ->
        blobs +=
          LabeledOutputManifestKt.blobVersion {
            blobUri = "gs://output/$uploadId/$padding/$index"
            generation = Long.MAX_VALUE
          }
      }
    }

  @Test
  fun `list paginates and filters plans`(): Unit = runBlocking {
    CANDIDATE_IDS.forEach { insertCorrectionCandidate(it) }
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    for (index in CANDIDATE_IDS.indices) {
      val request =
        draftRequest(
            listOf(CANDIDATE_IDS[index]),
            if (index == 1) {
              emptyList()
            } else {
              listOf(planStep(1L, SOURCE_UPLOAD_ID, candidateId = CANDIDATE_IDS[index]))
            },
            OPERATION_IDS[index],
            CREATE_REQUEST_IDS[index],
          )
          .copy {
            if (index == 1) {
              uploadHealingOperation =
                uploadHealingOperation.copy {
                  state =
                    UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
                }
            }
          }
      service.reconcileUploadHealingOperation(request)
    }

    val first =
      service.listUploadHealingOperations(
        listUploadHealingOperationsRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          pageSize = 1
          filter =
            ListUploadHealingOperationsRequestKt.filter {
              stateIn +=
                UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
            }
        }
      )
    val second =
      service.listUploadHealingOperations(
        listUploadHealingOperationsRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          pageSize = 1
          pageToken = first.nextPageToken
          filter =
            ListUploadHealingOperationsRequestKt.filter {
              stateIn +=
                UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
            }
        }
      )

    assertThat(first.uploadHealingOperationsList.map { it.uploadHealingOperationId })
      .containsExactly(OPERATION_IDS[0])
    assertThat(first.hasNextPageToken()).isTrue()
    assertThat(second.uploadHealingOperationsList.map { it.uploadHealingOperationId })
      .containsExactly(OPERATION_IDS[2])
    assertThat(second.hasNextPageToken()).isFalse()
    assertFailsWith<IllegalArgumentException> {
      service.listUploadHealingOperations(
        listUploadHealingOperationsRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          pageSize = 1
          pageToken = first.nextPageToken
          filter =
            ListUploadHealingOperationsRequestKt.filter {
              stateIn += UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
            }
        }
      )
    }
    assertFailsWith<IllegalArgumentException> {
      service.listUploadHealingOperations(
        listUploadHealingOperationsRequest {
          dataProviderResourceId = "another-data-provider"
          pageSize = 1
          pageToken = first.nextPageToken
          filter =
            ListUploadHealingOperationsRequestKt.filter {
              stateIn +=
                UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
            }
        }
      )
    }
  }

  @Test
  fun `candidate-backed operation cannot start in evicting`(): Unit = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val request =
      draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID))).copy {
        uploadHealingOperation =
          uploadHealingOperation.copy {
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
          }
      }

    assertFailsWith<IllegalArgumentException> { service.reconcileUploadHealingOperation(request) }
  }

  @Test
  fun `approval-required plan rejects a candidate without an owned step`(): Unit = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val request =
      draftRequest(
        listOf(CANDIDATE_IDS[0]),
        listOf(planStep(1L, SOURCE_UPLOAD_ID, candidateId = "")),
      )

    val error =
      assertFailsWith<IllegalArgumentException> { service.reconcileUploadHealingOperation(request) }

    assertThat(error).hasMessageThat().contains("must own at least one healing step")
  }

  @Test
  fun `reconcile replaces draft steps and candidate membership`() = runBlocking {
    CANDIDATE_IDS.forEach { insertCorrectionCandidate(it) }
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(
          CANDIDATE_IDS.take(2),
          listOf(
            planStep(1L, SOURCE_UPLOAD_ID),
            planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1]),
          ),
        )
      )
    val candidateUpdatedPlan =
      created.copy {
        rawImpressionUploadCorrectionCandidateIds.clear()
        rawImpressionUploadCorrectionCandidateIds += CANDIDATE_IDS[1]
        steps.clear()
        steps += planStep(1L, SOURCE_UPLOAD_ID, candidateId = CANDIDATE_IDS[1])
      }
    val candidateUpdated =
      service.reconcileUploadHealingOperation(
        replanRequest(candidateUpdatedPlan, etag = created.etag)
      )
    val stepsUpdatedPlan =
      candidateUpdated.copy {
        rawImpressionUploadCorrectionCandidateIds += CANDIDATE_IDS[2]
        steps += planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[2])
      }
    val stepsUpdated =
      service.reconcileUploadHealingOperation(
        replanRequest(stepsUpdatedPlan, etag = candidateUpdated.etag)
      )

    assertThat(candidateUpdated.etag).isNotEqualTo(created.etag)
    assertThat(stepsUpdated.etag).isNotEqualTo(candidateUpdated.etag)
    assertThat(stepsUpdated.stepsList.map { it.sourceRawImpressionUploadResourceId })
      .containsExactly(SOURCE_UPLOAD_ID, SUCCESSOR_UPLOAD_ID)
      .inOrder()
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_PENDING)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[2]).uploadHealingOperationId)
      .isEqualTo(OPERATION_ID)
  }

  @Test
  fun `approved plan is immutable`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    insertCorrectionCandidate(CANDIDATE_IDS[1])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(
          CANDIDATE_IDS.take(2),
          listOf(
            planStep(1L, SOURCE_UPLOAD_ID),
            planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1]),
          ),
        )
      )
    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            CANDIDATE_IDS.take(2).map {
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE,
                it,
              )
            }
          requestId = APPROVE_REQUEST_ID
        }
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.reconcileUploadHealingOperation(
          replanRequest(
            approved.copy {
              state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
              reason = "changed"
            },
            etag = approved.etag,
          )
        )
      }

    assertThat(approved.etag).isNotEqualTo(created.etag)
    for (candidateId in CANDIDATE_IDS.take(2)) {
      val candidate = readCorrectionCandidate(candidateId)
      assertThat(candidate.state)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
      assertThat(candidate.decision)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE)
    }
    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `operation advances through automatic workflow states`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    var operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    val approveRequest = approveUploadHealingOperationRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      etag = operation.etag
      candidateDecisions +=
        approvalDecision(RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE)
      requestId = APPROVE_REQUEST_ID
    }
    operation = service.approveUploadHealingOperation(approveRequest)
    assertThat(service.approveUploadHealingOperation(approveRequest)).isEqualTo(operation)

    for (state in
      listOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION,
      )) {
      val previousEtag = operation.etag
      operation =
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = previousEtag
            this.state = state
            requestId = UUID.randomUUID().toString()
          }
        )

      assertThat(operation.state).isEqualTo(state)
      assertThat(operation.etag).isNotEqualTo(previousEtag)
    }
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED)
  }

  @Test
  fun `draft failure marks every candidate as needing attention`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )

    val needsAttention =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
          requestId = UUID.randomUUID().toString()
        }
      )

    assertThat(needsAttention.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED)
  }

  @Test
  fun `draining failure resumes from draining`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    var operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    operation =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    operation =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
          requestId = UUID.randomUUID().toString()
        }
      )
    val failed =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
          requestId = UUID.randomUUID().toString()
        }
      )

    val retryRequest = retryUploadHealingOperationRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      etag = failed.etag
      requestId = RETRY_REQUEST_ID
    }
    val resumed = service.retryUploadHealingOperation(retryRequest)
    val progressed =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = resumed.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
          requestId = UUID.randomUUID().toString()
        }
      )
    val replayedRetry = service.retryUploadHealingOperation(retryRequest)

    assertThat(failed.resumeState)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
    assertThat(resumed.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
    assertThat(replayedRetry).isEqualTo(progressed)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
  }

  @Test
  fun `runtime retry preserves partial step checkpoints`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    var operation =
      service.reconcileUploadHealingOperation(
        draftRequest(
          listOf(CANDIDATE_IDS[0]),
          listOf(planStep(1L, SOURCE_UPLOAD_ID), planStep(2L, SUCCESSOR_UPLOAD_ID)),
        )
      )
    operation =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    for (state in
      listOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
      )) {
      operation =
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = operation.etag
            this.state = state
            requestId = UUID.randomUUID().toString()
          }
        )
    }
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("UploadHealingStep")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("UploadHealingOperationId")
          .to(OPERATION_ID)
          .set("UploadHealingStepId")
          .to(1L)
          .set("EvictionCompleteTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )
    operation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )

    val failed =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
          requestId = UUID.randomUUID().toString()
        }
      )
    val reconcileError =
      assertFailsWith<StatusRuntimeException> {
        service.reconcileUploadHealingOperation(
          replanRequest(
            failed.copy {
              state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
              resumeState = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED
            },
            etag = failed.etag,
          )
        )
      }
    val resumed =
      service.retryUploadHealingOperation(
        retryUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = failed.etag
          requestId = RETRY_REQUEST_ID
        }
      )

    assertThat(reconcileError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(failed.resumeState)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING)
    assertThat(resumed.resumeState)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_UNSPECIFIED)
    assertThat(resumed.stepsList.map { it.state })
      .containsExactly(
        UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_WAITING_FOR_REPLACEMENT,
        UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION,
      )
      .inOrder()
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
  }

  @Test
  fun `reconcile persists needs-attention plan without steps`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val request =
      draftRequest(listOf(CANDIDATE_IDS[0]), emptyList()).copy {
        uploadHealingOperation =
          uploadHealingOperation.copy {
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
          }
      }

    val operation = service.reconcileUploadHealingOperation(request)

    assertThat(operation.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED)
  }

  @Test
  fun `draft can become needs-attention when its owner leaves retention`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val draft =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    val needsAttentionPlan =
      draft.copy {
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
        reason = "Affected upload is outside the healing retention window"
        steps.clear()
      }

    val needsAttention =
      service.reconcileUploadHealingOperation(replanRequest(needsAttentionPlan, etag = draft.etag))

    assertThat(needsAttention.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_MANUAL_INTERVENTION_REQUIRED)
  }

  @Test
  fun `reconcile replaces needs-attention plan and restores approval state`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val needsAttention =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), emptyList()).copy {
          uploadHealingOperation =
            uploadHealingOperation.copy {
              state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
            }
        }
      )

    val retried =
      service.reconcileUploadHealingOperation(
        replanRequest(
          needsAttention.copy {
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
            steps += planStep(1L, SOURCE_UPLOAD_ID)
          },
          etag = needsAttention.etag,
        )
      )

    assertThat(retried.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED)
    assertThat(retried.stepsList).hasSize(1)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
  }

  @Test
  fun `step cannot advance before plan approval and draining`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingStep(
          advanceUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 1L
            etag = operation.stepsList.single().etag
            action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
            requestId = WAITING_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `deletion reservation defers drafting and approving healing until it is released`() =
    runBlocking {
      insertCorrectionCandidate(CANDIDATE_IDS[0])
      val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
      val draft = draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      val existing = service.reconcileUploadHealingOperation(draft)
      val approve = approveUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = existing.etag
        candidateDecisions +=
          approvalDecision(RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE)
        requestId = APPROVE_REQUEST_ID
      }
      spannerDatabase.databaseClient.write(
        listOf(
          Mutation.newInsertBuilder("ImpressionDeletions")
            .set("DataProviderResourceId")
            .to(DATA_PROVIDER_ID)
            .set("ImpressionDeletionResourceId")
            .to("deletion")
            .set("Details")
            .to(CloudByteArray.copyFrom(byteArrayOf()))
            .set("State")
            .to(1L)
            .set("CreateTime")
            .to(Value.COMMIT_TIMESTAMP)
            .set("UpdateTime")
            .to(Value.COMMIT_TIMESTAMP)
            .build(),
          Mutation.newInsertBuilder("ActiveImpressionDeletions")
            .set("DataProviderResourceId")
            .to(DATA_PROVIDER_ID)
            .set("ImpressionDeletionResourceId")
            .to("deletion")
            .build(),
        )
      )

      val planError =
        assertFailsWith<StatusRuntimeException> {
          service.reconcileUploadHealingOperation(
            replanRequest(existing.copy { reason = "replanned" }, etag = existing.etag)
          )
        }
      assertThat(planError.status.code).isEqualTo(Status.Code.ABORTED)
      assertThat(planError.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
      val approvalError =
        assertFailsWith<StatusRuntimeException> { service.approveUploadHealingOperation(approve) }
      assertThat(approvalError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      assertThat(approvalError.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
      assertThat(service.reconcileUploadHealingOperation(draft)).isEqualTo(existing)

      spannerDatabase.databaseClient.write(
        listOf(Mutation.delete("ActiveImpressionDeletions", Key.of(DATA_PROVIDER_ID)))
      )
      assertThat(service.approveUploadHealingOperation(approve).state)
        .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
    }

  @Test
  fun `operation cannot be approved before every candidate is decided`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = operation.etag
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED
            requestId = UUID.randomUUID().toString()
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `retry rejects plan that does not need attention`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.retryUploadHealingOperation(
          retryUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = operation.etag
            requestId = RETRY_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `approval rejects non-version-4 request ID`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)

    val error =
      assertFailsWith<IllegalArgumentException> {
        service.approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = "etag"
            candidateDecisions +=
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
              )
            requestId = "11111111-1111-1111-8111-111111111111"
          }
        )
      }

    assertThat(error).hasMessageThat().contains("request_id must be a UUID4")
  }

  @Test
  fun `approval rejects non-RFC-4122 request ID`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)

    val error =
      assertFailsWith<IllegalArgumentException> {
        service.approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = "etag"
            candidateDecisions +=
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
              )
            requestId = "11111111-1111-4111-0111-111111111111"
          }
        )
      }

    assertThat(error).hasMessageThat().contains("request_id must be a UUID4")
  }

  @Test
  fun `approval rejects noncanonical request ID`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)

    val error =
      assertFailsWith<IllegalArgumentException> {
        service.approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = "etag"
            candidateDecisions +=
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
              )
            requestId = "1-1-4111-8111-1"
          }
        )
      }

    assertThat(error).hasMessageThat().contains("request_id must be a UUID4")
  }

  @Test
  fun `no-replacement approval finalizes the stored plan`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    insertCorrectionCandidate(CANDIDATE_IDS[1])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(
          CANDIDATE_IDS.take(2),
          listOf(
            planStep(1L, SOURCE_UPLOAD_ID),
            planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1]),
          ),
        )
      )
    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            CANDIDATE_IDS.take(2).map {
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT,
                it,
              )
            }
          requestId = APPROVE_REQUEST_ID
        }
      )

    assertThat(approved.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
    for (candidateId in CANDIDATE_IDS.take(2)) {
      val candidate = readCorrectionCandidate(candidateId)
      assertThat(candidate.state)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
      assertThat(candidate.decision)
        .isEqualTo(
          RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
        )
    }
    assertThat(approved.stepsList.map { it.recoveryAction }.distinct())
      .containsExactly(
        RawImpressionUploadModelLineRecoveryAction
          .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT
      )
    assertThat(approved.stepsList.all { !it.recoveryTarget }).isTrue()
  }

  @Test
  fun `finalization closes provisional scope idempotently under evicting fence`() = runBlocking {
    finalizeProvisionalScope(false)
  }

  @Test
  fun `finalization persists selected attempt and rejects invalid scope`() = runBlocking {
    finalizeProvisionalScope(true)
  }

  private suspend fun finalizeProvisionalScope(useAttempt: Boolean) {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    insertQueuedUpload()
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val provisionalManifest = labeledOutputManifest {
      blobs += LabeledOutputManifestKt.blobVersion { blobUri = "gs://output/source/data" }
      blobs +=
        LabeledOutputManifestKt.blobVersion { blobUri = "gs://output/source/data.metadata.binpb" }
    }
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(
            listOf(CANDIDATE_IDS[0]),
            listOf(
              planStep(1L, SOURCE_UPLOAD_ID).copy { labeledOutputManifest = provisionalManifest },
              planStep(2L, SOURCE_UPLOAD_ID).copy { labeledOutputManifest = provisionalManifest },
            ),
          )
          .copy {
            uploadHealingOperation =
              uploadHealingOperation.copy {
                planFormatVersion = 2
                outputManifestState =
                  UploadHealingOperation.OutputManifestState
                    .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_PROVISIONAL
              }
          }
      )
    val draining =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    assertThat(draining.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
    assertThat(
        spannerDatabase.databaseClient.singleUse().use {
          it
            .getRawImpressionUploadByResourceId(DATA_PROVIDER_ID, "queued-upload")
            .rawImpressionUpload
            .processingDeferred
        }
      )
      .isTrue()
    val drainingFence =
      checkNotNull(
        spannerDatabase.databaseClient.singleUse().use {
          it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
        }
      )
    assertThat(drainingFence.evictionOperationId).isEqualTo(OPERATION_ID)
    assertThat(drainingFence.state)
      .isEqualTo(
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_DRAINING
      )

    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("VidLabelingEvictionFence")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("State")
          .to(
            Value.protoEnum(
              org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
                .VID_LABELING_EVICTION_FENCE_STATE_EVICTING
            )
          )
          .set("Etag")
          .to("evicting-etag")
          .build()
      )
    )
    val finalizedManifest =
      provisionalManifest.copy {
        blobs.clear()
        blobs +=
          LabeledOutputManifestKt.blobVersion {
            blobUri =
              if (useAttempt) "gs://output/source/data.attempt-11111111-1111-4111-8111-111111111111"
              else "gs://output/source/data"
            generation = 101L
          }
        blobs +=
          LabeledOutputManifestKt.blobVersion {
            blobUri = "gs://output/source/data.metadata.binpb"
            generation = 102L
          }
      }
    val request = finalizeUploadHealingOperationRequest {
      dataProviderResourceId = DATA_PROVIDER_ID
      uploadHealingOperationId = OPERATION_ID
      stepManifests +=
        FinalizeUploadHealingOperationRequestKt.stepManifest {
          uploadHealingStepId = 1L
          labeledOutputManifest = finalizedManifest
        }
      stepManifests +=
        FinalizeUploadHealingOperationRequestKt.stepManifest {
          uploadHealingStepId = 2L
          labeledOutputManifest = finalizedManifest
        }
      etag = draining.etag
      requestId = "99999999-1111-4111-8111-111111111111"
    }

    val changedScopeError =
      assertFailsWith<StatusRuntimeException> {
        service.finalizeUploadHealingOperation(
          request.copy {
            stepManifests[0] =
              stepManifests[0].copy {
                labeledOutputManifest = labeledOutputManifest {
                  blobs +=
                    LabeledOutputManifestKt.blobVersion {
                      blobUri = "gs://output/changed"
                      generation = 101L
                    }
                }
              }
            requestId = "99999999-2222-4222-8222-222222222222"
          }
        )
      }
    assertThat(changedScopeError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    val mixedVersionError =
      assertFailsWith<StatusRuntimeException> {
        service.finalizeUploadHealingOperation(
          request.copy {
            stepManifests[1] =
              stepManifests[1].copy {
                labeledOutputManifest =
                  finalizedManifest.copy { blobs[0] = blobs[0].copy { generation = 999L } }
              }
            requestId = "99999999-3333-4333-8333-333333333333"
          }
        )
      }
    assertThat(mixedVersionError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)

    if (useAttempt) {
      val differentSelectionError =
        assertFailsWith<StatusRuntimeException> {
          service.finalizeUploadHealingOperation(
            request.copy {
              stepManifests[0] =
                stepManifests[0].copy {
                  labeledOutputManifest =
                    finalizedManifest.copy {
                      blobs[0] =
                        blobs[0].copy {
                          blobUri =
                            "gs://output/source/data.attempt-22222222-2222-4222-8222-222222222222"
                        }
                    }
                }
              requestId = UUID.randomUUID().toString()
            }
          )
        }
      assertThat(differentSelectionError.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      val invalidManifests =
        listOf(
          finalizedManifest.copy {
            blobs[0] =
              blobs[0].copy {
                blobUri = "gs://output/foreign/data.attempt-11111111-1111-4111-8111-111111111111"
              }
          },
          finalizedManifest.copy {
            blobs[0] = blobs[0].copy { blobUri = "gs://output/source/data.attempt-invalid" }
          },
          finalizedManifest.copy { blobs[0] = blobs[0].copy { blobUri += "/extra" } },
          finalizedManifest.copy {
            blobs[1] = blobs[1].copy { blobUri += ".attempt-11111111-1111-4111-8111-111111111111" }
          },
          finalizedManifest.copy {
            blobs.clear()
            blobs += finalizedManifest.blobsList.reversed()
          },
          finalizedManifest.copy { blobs += finalizedManifest.blobsList[0] },
          finalizedManifest.copy {
            blobs +=
              finalizedManifest.blobsList[0].copy { blobUri = "gs://output/unapproved-extra" }
          },
          finalizedManifest.copy { blobs[0] = blobs[0].copy { generation = 0L } },
          finalizedManifest.copy { blobs[0] = blobs[0].copy { generation = -1L } },
        )
      for (invalid in invalidManifests) {
        val error =
          assertFailsWith<StatusRuntimeException> {
            service.finalizeUploadHealingOperation(
              request.copy {
                // Both shared steps select the same invalid scope: shared-selection checks
                // cannot mask a missing ordered scope validator.
                for (index in stepManifests.indices) {
                  stepManifests[index] =
                    stepManifests[index].copy { labeledOutputManifest = invalid }
                }
                requestId = UUID.randomUUID().toString()
              }
            )
          }
        assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
      }
    }

    val finalized = service.finalizeUploadHealingOperation(request)
    val replayed = service.finalizeUploadHealingOperation(request)

    assertThat(finalized.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING)
    assertThat(finalized.outputManifestState)
      .isEqualTo(
        UploadHealingOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED
      )
    assertThat(finalized.stepsList.map { it.labeledOutputManifest })
      .containsExactly(finalizedManifest, finalizedManifest)
    assertThat(replayed).isEqualTo(finalized)
    val persisted =
      service.listUploadHealingSteps(
        listUploadHealingStepsRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(persisted.hasNextPageToken()).isFalse()
    assertThat(persisted.uploadHealingStepsList.map { it.labeledOutputManifest })
      .containsExactly(finalizedManifest, finalizedManifest)
  }

  @Test
  fun `finalization rejects a candidate superseded after manifest inspection`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val provisional = labeledOutputManifest {
      blobs += LabeledOutputManifestKt.blobVersion { blobUri = "gs://output/source/data" }
    }
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(
            listOf(CANDIDATE_IDS[0]),
            listOf(planStep(1L, SOURCE_UPLOAD_ID).copy { labeledOutputManifest = provisional }),
          )
          .copy {
            uploadHealingOperation =
              uploadHealingOperation.copy {
                planFormatVersion = 2
                outputManifestState =
                  UploadHealingOperation.OutputManifestState
                    .UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_PROVISIONAL
              }
          }
      )
    val draining =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadCorrectionCandidate")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[0])
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED))
          .set("SupersedingRawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[1])
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build(),
        Mutation.newUpdateBuilder("VidLabelingEvictionFence")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("State")
          .to(
            Value.protoEnum(
              org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
                .VID_LABELING_EVICTION_FENCE_STATE_EVICTING
            )
          )
          .set("Etag")
          .to("evicting-etag")
          .build(),
      )
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.finalizeUploadHealingOperation(
          finalizeUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = draining.etag
            stepManifests +=
              FinalizeUploadHealingOperationRequestKt.stepManifest {
                uploadHealingStepId = 1L
                labeledOutputManifest = labeledOutputManifest {
                  blobs +=
                    LabeledOutputManifestKt.blobVersion {
                      blobUri = "gs://output/source/data"
                      generation = 101L
                    }
                }
              }
            requestId = UUID.randomUUID().toString()
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(error).hasMessageThat().contains("superseded")
    val unchanged =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(unchanged.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
  }

  @Test
  fun `approval reacquires draining fence for a deferred follow-up plan`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    spannerDatabase.databaseClient.write(
      listOf(Mutation.delete("VidLabelingEvictionFence", Key.of(DATA_PROVIDER_ID)))
    )
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val created =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )

    val draining =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = created.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )

    assertThat(draining.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING)
    val fence =
      checkNotNull(
        spannerDatabase.databaseClient.singleUse().use {
          it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
        }
      )
    assertThat(fence.evictionOperationId).isEqualTo(OPERATION_ID)
    assertThat(fence.state)
      .isEqualTo(
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_DRAINING
      )
  }

  @Test
  fun `approval applies independent decisions to candidates in one plan`() = runBlocking {
    CANDIDATE_IDS.take(2).forEach { insertCorrectionCandidate(it) }
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(
          CANDIDATE_IDS.take(2),
          listOf(
            planStep(1L, SOURCE_UPLOAD_ID),
            planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1]),
          ),
        )
      )

    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE,
              CANDIDATE_IDS[0],
            )
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT,
              CANDIDATE_IDS[1],
            )
          requestId = APPROVE_REQUEST_ID
        }
      )

    assertThat(approved.stepsList.map { it.recoveryAction })
      .containsExactly(
        RawImpressionUploadModelLineRecoveryAction
          .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_EDP_CORRECTION,
        RawImpressionUploadModelLineRecoveryAction
          .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT,
      )
      .inOrder()
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).decision)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[1]).decision)
      .isEqualTo(
        RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
      )
  }

  @Test
  fun `superseded draining plan requeues unaffected candidates for replanning`() = runBlocking {
    CANDIDATE_IDS.take(2).forEach { insertCorrectionCandidate(it) }
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    var operation =
      service.reconcileUploadHealingOperation(
        draftRequest(
          CANDIDATE_IDS.take(2),
          listOf(
            planStep(1L, SOURCE_UPLOAD_ID),
            planStep(2L, SUCCESSOR_UPLOAD_ID, candidateId = CANDIDATE_IDS[1]),
          ),
        )
      )
    operation =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            CANDIDATE_IDS.take(2).map {
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE,
                it,
              )
            }
          requestId = APPROVE_REQUEST_ID
        }
      )
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadCorrectionCandidate")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[0])
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED))
          .set("SupersedingRawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[2])
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )

    val reopened =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
          requestId = UUID.randomUUID().toString()
        }
      )

    assertThat(reopened.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED)
    val unaffected = readCorrectionCandidate(CANDIDATE_IDS[1])
    assertThat(unaffected.state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_ASSIGNED)
    assertThat(unaffected.decision)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.Decision.DECISION_UNSPECIFIED)
    val fence =
      spannerDatabase.databaseClient.singleUse().use {
        it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
      }
    assertThat(fence!!.state)
      .isEqualTo(
        org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
          .VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
      )
  }

  @Test
  fun `superseded candidate does not rewind a finalized operation`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    var operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )
    operation =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    operation =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
          requestId = UUID.randomUUID().toString()
        }
      )
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUploadCorrectionCandidate")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[0])
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED))
          .set("SupersedingRawImpressionUploadCorrectionCandidateId")
          .to(CANDIDATE_IDS[1])
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )

    val replaying =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING
          requestId = UUID.randomUUID().toString()
        }
      )

    assertThat(replaying.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING)
    assertThat(readCorrectionCandidate(CANDIDATE_IDS[0]).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_SUPERSEDED)
  }

  @Test
  fun `no-replacement approval rewires memoized predecessors`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(
          listOf(CANDIDATE_IDS[0]),
          listOf(
            planStep(1L, "d2", memoized = true, predecessorUploadId = "d1"),
            planStep(
              2L,
              "d3",
              RawImpressionUploadModelLineRecoveryAction
                .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY,
              memoized = true,
              predecessorUploadId = "d2",
              candidateId = "",
            ),
            planStep(3L, "d4", memoized = true, predecessorUploadId = "d3"),
            planStep(
              4L,
              "d5",
              RawImpressionUploadModelLineRecoveryAction
                .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY,
              memoized = true,
              predecessorUploadId = "d4",
              candidateId = "",
            ),
          ),
        )
      )

    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
            )
          requestId = APPROVE_REQUEST_ID
        }
      )

    assertThat(
        approved.stepsList.map {
          Triple(
            it.recoveryAction,
            it.recoveryTarget,
            it.recoveryPredecessorRawImpressionUploadResourceId,
          )
        }
      )
      .containsExactly(
        Triple(
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT,
          false,
          "d1",
        ),
        Triple(
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY,
          true,
          "d1",
        ),
        Triple(
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT,
          false,
          "d3",
        ),
        Triple(
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY,
          true,
          "d3",
        ),
      )
      .inOrder()
  }

  @Test
  fun `approval request ID cannot be reused for another decision`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val operation =
      service.reconcileUploadHealingOperation(
        draftRequest(listOf(CANDIDATE_IDS[0]), listOf(planStep(1L, SOURCE_UPLOAD_ID)))
      )

    service.approveUploadHealingOperation(
      approveUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = operation.etag
        candidateDecisions +=
          approvalDecision(RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE)
        requestId = APPROVE_REQUEST_ID
      }
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = operation.etag
            candidateDecisions +=
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
              )
            requestId = APPROVE_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `approval request ID cannot be reused for another plan`() = runBlocking {
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    insertCorrectionCandidate(CANDIDATE_IDS[1])
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val first =
      service.reconcileUploadHealingOperation(
        draftRequest(
          listOf(CANDIDATE_IDS[0]),
          listOf(planStep(1L, SOURCE_UPLOAD_ID)),
          OPERATION_IDS[0],
          CREATE_REQUEST_IDS[0],
        )
      )
    val second =
      service.reconcileUploadHealingOperation(
        draftRequest(
          listOf(CANDIDATE_IDS[1]),
          listOf(planStep(1L, SOURCE_UPLOAD_ID, candidateId = CANDIDATE_IDS[1])),
          OPERATION_IDS[1],
          CREATE_REQUEST_IDS[1],
        )
      )
    service.approveUploadHealingOperation(
      approveUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = first.uploadHealingOperationId
        etag = first.etag
        candidateDecisions +=
          approvalDecision(RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE)
        requestId = APPROVE_REQUEST_ID
      }
    )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = second.uploadHealingOperationId
            etag = second.etag
            candidateDecisions +=
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE,
                CANDIDATE_IDS[1],
              )
            requestId = APPROVE_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.ALREADY_EXISTS)
  }

  @Test
  fun `memoized replacement without an active snapshot is rejected`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val created = activateOperation(service, createRequest(memoized = true))
    val waiting =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = created.stepsList.single().etag
          action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
          requestId = WAITING_REQUEST_ID
        }
      )
    val started =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = waiting.etag
          action = AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY
          recoveryDoneBlobGeneration = RECOVERY_GENERATION
          requestId = STARTED_REQUEST_ID
        }
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingStep(
          advanceUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 1L
            etag = started.etag
            action = AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT
            replacementRawImpressionUploadResourceId = REPLACEMENT_UPLOAD_ID
            requestId = COMPLETE_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    val step =
      service.getUploadHealingStep(
        getUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
        }
      )
    assertThat(step.state)
      .isEqualTo(UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_RECOVERY_STARTED)
    Unit
  }

  @Test
  fun `no-replacement step completes when eviction is confirmed`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val created =
      activateOperation(
        service,
        createRequest(
          memoized = true,
          recoveryAction =
            RawImpressionUploadModelLineRecoveryAction
              .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT,
          recoveryTarget = false,
        ),
      )

    val completed =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = created.stepsList.single().etag
          action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
          requestId = WAITING_REQUEST_ID
        }
      )

    assertThat(completed.state)
      .isEqualTo(UploadHealingStep.State.UPLOAD_HEALING_STEP_STATE_COMPLETE)
    assertThat(completed.replacementRawImpressionUploadResourceId).isEmpty()
    val operation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(operation.state)
      .isEqualTo(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
      )
  }

  @Test
  fun `handoff completes under foreign approval fence before candidate registration`() =
    runBlocking {
      verifyForeignApprovalHandoff(candidateRegistered = false)
    }

  @Test
  fun `handoff completes under foreign approval fence with pending candidate`() = runBlocking {
    verifyForeignApprovalHandoff(candidateRegistered = true)
  }

  @Test
  fun `handoff rejects its own approval fence`() = runBlocking {
    verifyFencedHandoff(
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING,
      OPERATION_ID,
    )
  }

  @Test
  fun `handoff rejects its candidate approval fence`() = runBlocking {
    verifyFencedHandoff(
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING,
      CANDIDATE_IDS[0],
    )
  }

  @Test
  fun `handoff rejects foreign draining fence`() = runBlocking {
    verifyFencedHandoff(
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_DRAINING,
      CANDIDATE_IDS[1],
    )
  }

  @Test
  fun `handoff rejects foreign evicting fence`() = runBlocking {
    verifyFencedHandoff(
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING,
      CANDIDATE_IDS[1],
    )
  }

  private suspend fun pendingRemovalHandoff():
    Pair<SpannerUploadHealingOperationService, UploadHealingOperation> {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    insertQuarantinedCandidateUpload(CANDIDATE_IDS[0])
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val created =
      activateOperation(
        service,
        createRequest(
          memoized = true,
          recoveryAction =
            RawImpressionUploadModelLineRecoveryAction
              .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT,
          recoveryTarget = false,
        ),
      )
    service.advanceUploadHealingStep(
      advanceUploadHealingStepRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingStepId = 1L
        etag = created.stepsList.single().etag
        action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
        requestId = WAITING_REQUEST_ID
      }
    )
    val pending =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    return service to pending
  }

  private suspend fun insertHandoffFence(state: VidLabelingEvictionFenceState, owner: String) {
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newInsertBuilder("VidLabelingEvictionFence")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("EvictionOperationId")
          .to(owner)
          .set("State")
          .to(Value.protoEnum(state))
          .set("Etag")
          .to(UUID.randomUUID().toString())
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )
  }

  private suspend fun verifyForeignApprovalHandoff(candidateRegistered: Boolean) {
    val (service, pending) = pendingRemovalHandoff()
    insertQueuedUpload()
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newUpdateBuilder("RawImpressionUpload")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(900L)
          .set("ProcessingDeferred")
          .to(true)
          .build()
      )
    )
    insertHandoffFence(
      VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING,
      CANDIDATE_IDS[1],
    )
    if (candidateRegistered) insertCorrectionCandidate(CANDIDATE_IDS[1])
    val fence =
      spannerDatabase.databaseClient.singleUse().use {
        it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
      }
    val completed =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = pending.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE
          requestId = HANDOFF_COMPLETE_REQUEST_ID
        }
      )
    assertThat(completed.state)
      .isEqualTo(UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE)
    assertThat(
        spannerDatabase.databaseClient.singleUse().use {
          it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
        }
      )
      .isEqualTo(fence)
    assertThat(
        spannerDatabase.databaseClient.singleUse().use {
          it
            .getRawImpressionUploadByResourceId(DATA_PROVIDER_ID, "queued-upload")
            .rawImpressionUpload
            .processingDeferred
        }
      )
      .isTrue()
  }

  private suspend fun verifyFencedHandoff(state: VidLabelingEvictionFenceState, owner: String) {
    val (service, pending) = pendingRemovalHandoff()
    insertHandoffFence(state, owner)
    val failure =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = pending.etag
            this.state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE
            requestId = HANDOFF_COMPLETE_REQUEST_ID
          }
        )
      }
    assertThat(failure.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    val after =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(after).isEqualTo(pending)
    assertThat(
        spannerDatabase.databaseClient.singleUse().use {
          it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)?.evictionOperationId
        }
      )
      .isEqualTo(owner)
  }

  @Test
  fun `no-replacement completion persists the upload manifest boundary`() = runBlocking {
    val candidateId = CANDIDATE_IDS[0]
    insertUploadGraph()
    insertQuarantinedCandidateUpload(candidateId)
    insertCorrectionCandidate(candidateId)
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    val candidateStep =
      createRequest(memoized = true).uploadHealingOperation.stepsList.single().copy {
        rawImpressionUploadCorrectionCandidateId = candidateId
      }
    var operation =
      service.reconcileUploadHealingOperation(
        reconcileUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingOperation =
            draftRequest(listOf(candidateId), listOf(candidateStep)).uploadHealingOperation
          requestId = CREATE_REQUEST_ID
        }
      )
    operation =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          etag = operation.etag
          candidateDecisions +=
            approvalDecision(
              RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT,
              candidateId,
            )
          requestId = APPROVE_REQUEST_ID
        }
      )
    for (state in
      listOf(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING,
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING,
      )) {
      operation =
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = operation.etag
            this.state = state
            requestId = UUID.randomUUID().toString()
          }
        )
    }

    service.advanceUploadHealingStep(
      advanceUploadHealingStepRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingStepId = candidateStep.uploadHealingStepId
        etag = operation.stepsList.single().etag
        action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
        requestId = UUID.randomUUID().toString()
      }
    )

    val pendingOperation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    service.advanceUploadHealingOperation(
      advanceUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        etag = pendingOperation.etag
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE
        requestId = HANDOFF_COMPLETE_REQUEST_ID
      }
    )

    val candidateUpload =
      spannerDatabase.databaseClient.singleUse().use {
        it.getRawImpressionUploadByResourceId(DATA_PROVIDER_ID, "upload-$candidateId")
      }
    assertThat(candidateUpload.rawImpressionUpload.state)
      .isEqualTo(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_REMOVED_WITHOUT_REPLACEMENT)
    assertThat(readCorrectionCandidate(candidateId).state)
      .isEqualTo(RawImpressionUploadCorrectionCandidate.State.STATE_COMPLETE)
  }

  @Test
  fun `replacement completes healing`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val created = activateOperation(service, createRequest(memoized = false))
    val waiting =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = created.stepsList.single().etag
          action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
          requestId = WAITING_REQUEST_ID
        }
      )
    val started =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 1L
          etag = waiting.etag
          action = AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY
          recoveryDoneBlobGeneration = RECOVERY_GENERATION
          requestId = STARTED_REQUEST_ID
        }
      )

    service.advanceUploadHealingStep(
      advanceUploadHealingStepRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = OPERATION_ID
        uploadHealingStepId = 1L
        etag = started.etag
        action = AdvanceUploadHealingStepRequest.Action.CONFIRM_REPLACEMENT
        replacementRawImpressionUploadResourceId = REPLACEMENT_UPLOAD_ID
        requestId = COMPLETE_REQUEST_ID
      }
    )

    val operation =
      service.getUploadHealingOperation(
        getUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
        }
      )
    assertThat(operation.state)
      .isEqualTo(
        UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_AVAILABILITY_HANDOFF_PENDING
      )
  }

  @Test
  fun `recovery cannot start before its predecessor completes`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    insertEvictedSource(
      rawImpressionUploadId = 3L,
      uploadResourceId = SUCCESSOR_UPLOAD_ID,
      modelLineId = 3L,
      modelLineResourceId = SUCCESSOR_MODEL_LINE_ROW_ID,
    )
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val created =
      activateOperation(
        service,
        draftRequest(
          listOf(CANDIDATE_IDS[0]),
          listOf(
            createRequest(memoized = false).uploadHealingOperation.stepsList.single(),
            uploadHealingStep {
              uploadHealingStepId = 2L
              sequenceNumber = 1L
              sourceRawImpressionUploadResourceId = SUCCESSOR_UPLOAD_ID
              rawImpressionUploadModelLineResourceId = SUCCESSOR_MODEL_LINE_ROW_ID
              cmmsModelLine = CMMS_MODEL_LINE
              memoized = true
              recoveryAction =
                RawImpressionUploadModelLineRecoveryAction
                  .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY
              recoveryPredecessorRawImpressionUploadResourceId = SOURCE_UPLOAD_ID
              recoveryTarget = true
              labeledOutputManifest = outputManifest(2L)
            },
          ),
        ),
      )
    val successor = created.stepsList.single { it.uploadHealingStepId == 2L }
    val waiting =
      service.advanceUploadHealingStep(
        advanceUploadHealingStepRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          uploadHealingStepId = 2L
          etag = successor.etag
          action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
          requestId = WAITING_REQUEST_ID
        }
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingStep(
          advanceUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 2L
            etag = waiting.etag
            action = AdvanceUploadHealingStepRequest.Action.RECORD_RECOVERY
            recoveryDoneBlobGeneration = RECOVERY_GENERATION
            requestId = STARTED_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `eviction cannot be confirmed before the source model line is evicted`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)
    insertUploadGraph()
    insertCorrectionCandidate(CANDIDATE_IDS[0])
    val created =
      activateOperation(
        service,
        reconcileUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = OPERATION_ID
          requestId = CREATE_REQUEST_ID
          uploadHealingOperation = uploadHealingOperation {
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
            reason = "bad source data"
            labeledImpressionsBlobPrefix = "gs://output/vid"
            rawImpressionUploadCorrectionCandidateIds += CANDIDATE_IDS[0]
            steps += uploadHealingStep {
              uploadHealingStepId = 1L
              sourceRawImpressionUploadResourceId = REPLACEMENT_UPLOAD_ID
              rawImpressionUploadModelLineResourceId = "replacement-model-line-row"
              cmmsModelLine = CMMS_MODEL_LINE
              recoveryAction =
                RawImpressionUploadModelLineRecoveryAction
                  .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_EDP_CORRECTION
              labeledOutputManifest = outputManifest(1L)
              recoveryTarget = true
              rawImpressionUploadCorrectionCandidateId = CANDIDATE_IDS[0]
            }
          }
        },
      )

    val error =
      assertFailsWith<StatusRuntimeException> {
        service.advanceUploadHealingStep(
          advanceUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 1L
            etag = created.stepsList.single().etag
            action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
            requestId = WAITING_REQUEST_ID
          }
        )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
  }

  @Test
  fun `advance requires request ID`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)

    val error =
      assertFailsWith<IllegalArgumentException> {
        service.advanceUploadHealingStep(
          advanceUploadHealingStepRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            uploadHealingStepId = 1L
            etag = "etag"
            action = AdvanceUploadHealingStepRequest.Action.CONFIRM_EVICTION
          }
        )
      }

    assertThat(error).hasMessageThat().contains("request_id is required")
  }

  @Test
  fun `advance operation requires request ID`() = runBlocking {
    val service = SpannerUploadHealingOperationService(spannerDatabase.databaseClient)

    val error =
      assertFailsWith<IllegalArgumentException> {
        service.advanceUploadHealingOperation(
          advanceUploadHealingOperationRequest {
            dataProviderResourceId = DATA_PROVIDER_ID
            uploadHealingOperationId = OPERATION_ID
            etag = "etag"
            state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
          }
        )
      }

    assertThat(error).hasMessageThat().contains("request_id is required")
  }

  private fun createRequest(
    memoized: Boolean,
    recoveryAction: RawImpressionUploadModelLineRecoveryAction =
      RawImpressionUploadModelLineRecoveryAction
        .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_EDP_CORRECTION,
    recoveryTarget: Boolean = true,
  ) = reconcileUploadHealingOperationRequest {
    dataProviderResourceId = DATA_PROVIDER_ID
    uploadHealingOperationId = OPERATION_ID
    requestId = CREATE_REQUEST_ID
    uploadHealingOperation = uploadHealingOperation {
      state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
      reason = "bad source data"
      labeledImpressionsBlobPrefix = "gs://output/vid"
      rawImpressionUploadCorrectionCandidateIds += CANDIDATE_IDS[0]
      steps += uploadHealingStep {
        uploadHealingStepId = 1L
        sequenceNumber = 0L
        sourceRawImpressionUploadResourceId = SOURCE_UPLOAD_ID
        rawImpressionUploadModelLineResourceId = MODEL_LINE_ROW_ID
        cmmsModelLine = CMMS_MODEL_LINE
        this.memoized = memoized
        this.recoveryAction = recoveryAction
        this.recoveryTarget = recoveryTarget
        labeledOutputManifest = outputManifest(1L)
        rawImpressionUploadCorrectionCandidateId = CANDIDATE_IDS[0]
      }
    }
  }

  private suspend fun activateOperation(
    service: SpannerUploadHealingOperationService,
    request: org.wfanet.measurement.internal.edpaggregator.ReconcileUploadHealingOperationRequest,
  ): UploadHealingOperation {
    val draft = service.reconcileUploadHealingOperation(request)
    val candidateStep =
      request.uploadHealingOperation.stepsList.first {
        it.rawImpressionUploadCorrectionCandidateId.isNotEmpty()
      }
    val decision =
      if (
        candidateStep.recoveryAction ==
          RawImpressionUploadModelLineRecoveryAction
            .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_NO_REPLACEMENT
      ) {
        RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
      } else {
        RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
      }
    val approved =
      service.approveUploadHealingOperation(
        approveUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = request.uploadHealingOperationId
          etag = draft.etag
          candidateDecisions += approvalDecision(decision)
          requestId = APPROVE_REQUEST_ID
        }
      )
    val draining =
      service.advanceUploadHealingOperation(
        advanceUploadHealingOperationRequest {
          dataProviderResourceId = DATA_PROVIDER_ID
          uploadHealingOperationId = request.uploadHealingOperationId
          etag = approved.etag
          state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
          requestId = UUID.randomUUID().toString()
        }
      )
    return service.advanceUploadHealingOperation(
      advanceUploadHealingOperationRequest {
        dataProviderResourceId = DATA_PROVIDER_ID
        uploadHealingOperationId = request.uploadHealingOperationId
        etag = draining.etag
        state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
        requestId = UUID.randomUUID().toString()
      }
    )
  }

  private fun replanRequest(
    operation: UploadHealingOperation,
    etag: String,
    requestId: String = UUID.randomUUID().toString(),
  ) = reconcileUploadHealingOperationRequest {
    dataProviderResourceId = DATA_PROVIDER_ID
    uploadHealingOperationId = operation.uploadHealingOperationId
    this.etag = etag
    this.requestId = requestId
    uploadHealingOperation = operation
  }

  private fun draftRequest(
    candidateIds: List<String>,
    steps: List<UploadHealingStep>,
    operationId: String = OPERATION_ID,
    requestId: String = CREATE_REQUEST_ID,
  ) = reconcileUploadHealingOperationRequest {
    dataProviderResourceId = DATA_PROVIDER_ID
    uploadHealingOperationId = operationId
    this.requestId = requestId
    uploadHealingOperation = uploadHealingOperation {
      state = UploadHealingOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED
      reason = "raw-impression correction"
      labeledImpressionsBlobPrefix = "gs://output/vid"
      rawImpressionUploadCorrectionCandidateIds += candidateIds
      this.steps += steps
    }
  }

  private fun approvalDecision(
    decision: RawImpressionUploadCorrectionCandidate.Decision,
    candidateId: String = CANDIDATE_IDS[0],
  ) =
    org.wfanet.measurement.internal.edpaggregator.ApproveUploadHealingOperationRequestKt
      .candidateDecision {
        rawImpressionUploadCorrectionCandidateId = candidateId
        this.decision = decision
      }

  private fun planStep(
    id: Long,
    uploadId: String,
    action: RawImpressionUploadModelLineRecoveryAction =
      RawImpressionUploadModelLineRecoveryAction
        .RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_EDP_CORRECTION,
    recoveryTarget: Boolean = true,
    memoized: Boolean = false,
    predecessorUploadId: String = "",
    candidateId: String = CANDIDATE_IDS[0],
  ) = uploadHealingStep {
    uploadHealingStepId = id
    sequenceNumber = id - 1L
    sourceRawImpressionUploadResourceId = uploadId
    rawImpressionUploadModelLineResourceId = "model-line-$id"
    cmmsModelLine = CMMS_MODEL_LINE
    this.memoized = memoized
    recoveryAction = action
    this.recoveryTarget = recoveryTarget
    labeledOutputManifest = outputManifest(id, uploadId)
    recoveryPredecessorRawImpressionUploadResourceId = predecessorUploadId
    rawImpressionUploadCorrectionCandidateId = candidateId
  }

  private fun outputManifest(id: Long, uploadId: String = SOURCE_UPLOAD_ID) =
    labeledOutputManifest {
      blobs +=
        LabeledOutputManifestKt.blobVersion {
          blobUri = "gs://output/$uploadId/$id"
          generation = 100L + id
        }
    }

  private suspend fun insertCorrectionCandidate(candidateId: String) {
    val mutations =
      mutableListOf(
        Mutation.newInsertBuilder("RawImpressionUploadCorrectionCandidate")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadCorrectionCandidateId")
          .to(candidateId)
          .set("RawImpressionUploadResourceId")
          .to("upload-$candidateId")
          .set("CreateRequestId")
          .to(UUID.randomUUID().toString())
          .set("Classification")
          .to(
            Value.protoEnum(
              RawImpressionUploadCorrectionCandidate.Classification.CLASSIFICATION_EDITED
            )
          )
          .set("PriorManifestDigest")
          .to(CloudByteArray.copyFrom(ByteArray(32) { 1 }))
          .set("CurrentManifestDigest")
          .to(CloudByteArray.copyFrom(ByteArray(32) { 2 }))
          .set("ManifestComparison")
          .to(
            CloudByteArray.copyFrom(
              RawImpressionUploadCorrectionCandidate.ManifestComparison.getDefaultInstance()
                .toByteArray()
            )
          )
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadCorrectionCandidate.State.STATE_PENDING))
          .set("Decision")
          .to(Value.protoEnum(RawImpressionUploadCorrectionCandidate.Decision.DECISION_UNSPECIFIED))
          .set("ExpireTime")
          .to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1_000L, 0))
          .set("AdvanceRequestIds")
          .toStringArray(emptyList())
          .set("AdvanceRequestFingerprints")
          .toBytesArray(emptyList())
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    val fence =
      spannerDatabase.databaseClient.singleUse().use {
        it.getVidLabelingEvictionFence(DATA_PROVIDER_ID)
      }
    if (fence == null) {
      mutations +=
        Mutation.newInsertOrUpdateBuilder("VidLabelingEvictionFence")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("EvictionOperationId")
          .to(candidateId)
          .set("State")
          .to(
            Value.protoEnum(
              org.wfanet.measurement.internal.edpaggregator.VidLabelingEvictionFenceState
                .VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
            )
          )
          .set("Etag")
          .to(UUID.randomUUID().toString())
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
    }
    spannerDatabase.databaseClient.write(mutations)
  }

  private suspend fun insertQueuedUpload() {
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newInsertBuilder("RawImpressionUpload")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(900L)
          .set("RawImpressionUploadResourceId")
          .to("queued-upload")
          .set("DoneBlobUri")
          .to("gs://input/queued/done")
          .set("DoneBlobGeneration")
          .to(1L)
          .set("RegistrationComplete")
          .to(true)
          .set("ProcessingDeferred")
          .to(false)
          .set("State")
          .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CREATED))
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )
  }

  private suspend fun insertQuarantinedCandidateUpload(candidateId: String) {
    spannerDatabase.databaseClient.write(
      listOf(
        Mutation.newInsertBuilder("RawImpressionUpload")
          .set("DataProviderResourceId")
          .to(DATA_PROVIDER_ID)
          .set("RawImpressionUploadId")
          .to(3L)
          .set("RawImpressionUploadResourceId")
          .to("upload-$candidateId")
          .set("DoneBlobUri")
          .to("$DONE_BLOB_URI/candidate")
          .set("DoneBlobGeneration")
          .to(3L)
          .set("DoneBlobCreateTime")
          .to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(3L, 0))
          .set("RegistrationComplete")
          .to(true)
          .set("State")
          .to(
            Value.protoEnum(
              RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_CORRECTION_REQUIRED
            )
          )
          .set("CorrectionCandidateId")
          .to(candidateId)
          .set("CreateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .set("UpdateTime")
          .to(Value.COMMIT_TIMESTAMP)
          .build()
      )
    )
  }

  private suspend fun readCorrectionCandidate(
    candidateId: String
  ): RawImpressionUploadCorrectionCandidate =
    spannerDatabase.databaseClient.singleUse().use {
      checkNotNull(it.findRawImpressionUploadCorrectionCandidate(DATA_PROVIDER_ID, candidateId))
        .rawImpressionUploadCorrectionCandidate
    }

  private suspend fun insertUploadGraph(
    replacementUploadState: RawImpressionUploadState =
      RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_COMPLETED,
    replacementModelLineState: RawImpressionUploadModelLineState =
      RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_COMPLETED,
  ) {
    val sourceUpload =
      Mutation.newInsertBuilder("RawImpressionUpload")
        .set("DataProviderResourceId")
        .to(DATA_PROVIDER_ID)
        .set("RawImpressionUploadId")
        .to(1L)
        .set("RawImpressionUploadResourceId")
        .to(SOURCE_UPLOAD_ID)
        .set("DoneBlobUri")
        .to(DONE_BLOB_URI)
        .set("DoneBlobGeneration")
        .to(1L)
        .set("DoneBlobCreateTime")
        .to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(1L, 0))
        .set("RegistrationComplete")
        .to(true)
        .set("State")
        .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED))
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    val sourceModelLine =
      Mutation.newInsertBuilder("RawImpressionUploadModelLine")
        .set("DataProviderResourceId")
        .to(DATA_PROVIDER_ID)
        .set("RawImpressionUploadId")
        .to(1L)
        .set("RawImpressionUploadModelLineId")
        .to(1L)
        .set("RawImpressionUploadModelLineResourceId")
        .to(MODEL_LINE_ROW_ID)
        .set("CmmsModelLine")
        .to(CMMS_MODEL_LINE)
        .set("State")
        .to(
          Value.protoEnum(
            RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED
          )
        )
        .set("FailureReason")
        .to(
          Value.protoEnum(
            RawImpressionUploadModelLineFailureReason
              .RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_EVICTED_OUTPUT
          )
        )
        .set("EvictionOperationId")
        .to(OPERATION_ID)
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    val replacementUpload =
      Mutation.newInsertBuilder("RawImpressionUpload")
        .set("DataProviderResourceId")
        .to(DATA_PROVIDER_ID)
        .set("RawImpressionUploadId")
        .to(2L)
        .set("RawImpressionUploadResourceId")
        .to(REPLACEMENT_UPLOAD_ID)
        .set("DoneBlobUri")
        .to(DONE_BLOB_URI)
        .set("DoneBlobGeneration")
        .to(RECOVERY_GENERATION)
        .set("DoneBlobCreateTime")
        .to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(2L, 0))
        .set("ReplacesRawImpressionUploadResourceId")
        .to(SOURCE_UPLOAD_ID)
        .set("RegistrationComplete")
        .to(true)
        .set("State")
        .to(Value.protoEnum(replacementUploadState))
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    val replacementModelLine =
      Mutation.newInsertBuilder("RawImpressionUploadModelLine")
        .set("DataProviderResourceId")
        .to(DATA_PROVIDER_ID)
        .set("RawImpressionUploadId")
        .to(2L)
        .set("RawImpressionUploadModelLineId")
        .to(2L)
        .set("RawImpressionUploadModelLineResourceId")
        .to("replacement-model-line-row")
        .set("CmmsModelLine")
        .to(CMMS_MODEL_LINE)
        .set("State")
        .to(Value.protoEnum(replacementModelLineState))
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    spannerDatabase.databaseClient.write(
      listOf(sourceUpload, sourceModelLine, replacementUpload, replacementModelLine)
    )
  }

  private suspend fun insertEvictedSource(
    rawImpressionUploadId: Long,
    uploadResourceId: String,
    modelLineId: Long,
    modelLineResourceId: String,
  ) {
    val upload =
      Mutation.newInsertBuilder("RawImpressionUpload")
        .set("DataProviderResourceId")
        .to(DATA_PROVIDER_ID)
        .set("RawImpressionUploadId")
        .to(rawImpressionUploadId)
        .set("RawImpressionUploadResourceId")
        .to(uploadResourceId)
        .set("DoneBlobUri")
        .to("gs://input/$uploadResourceId/done")
        .set("DoneBlobGeneration")
        .to(3L)
        .set("DoneBlobCreateTime")
        .to(com.google.cloud.Timestamp.ofTimeSecondsAndNanos(3L, 0))
        .set("RegistrationComplete")
        .to(true)
        .set("State")
        .to(Value.protoEnum(RawImpressionUploadState.RAW_IMPRESSION_UPLOAD_STATE_FAILED))
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    val modelLine =
      Mutation.newInsertBuilder("RawImpressionUploadModelLine")
        .set("DataProviderResourceId")
        .to(DATA_PROVIDER_ID)
        .set("RawImpressionUploadId")
        .to(rawImpressionUploadId)
        .set("RawImpressionUploadModelLineId")
        .to(modelLineId)
        .set("RawImpressionUploadModelLineResourceId")
        .to(modelLineResourceId)
        .set("CmmsModelLine")
        .to(CMMS_MODEL_LINE)
        .set("State")
        .to(
          Value.protoEnum(
            RawImpressionUploadModelLineState.RAW_IMPRESSION_UPLOAD_MODEL_LINE_STATE_FAILED
          )
        )
        .set("FailureReason")
        .to(
          Value.protoEnum(
            RawImpressionUploadModelLineFailureReason
              .RAW_IMPRESSION_UPLOAD_MODEL_LINE_FAILURE_REASON_EVICTED_OUTPUT
          )
        )
        .set("EvictionOperationId")
        .to(OPERATION_ID)
        .set("CreateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .set("UpdateTime")
        .to(Value.COMMIT_TIMESTAMP)
        .build()
    spannerDatabase.databaseClient.write(listOf(upload, modelLine))
  }

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    private const val DATA_PROVIDER_ID = "data-provider"
    private const val SOURCE_UPLOAD_ID = "raw-impression-upload"
    private const val REPLACEMENT_UPLOAD_ID = "replacement-upload"
    private const val MODEL_LINE_ROW_ID = "model-line-row"
    private const val SUCCESSOR_UPLOAD_ID = "successor-upload"
    private const val SUCCESSOR_MODEL_LINE_ROW_ID = "successor-model-line-row"
    private const val CMMS_MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml"
    private const val DONE_BLOB_URI = "gs://input/day/done"
    private const val OPERATION_ID = "11111111-1111-4111-8111-111111111111"
    private const val CREATE_REQUEST_ID = "22222222-2222-4222-8222-222222222222"
    private const val WAITING_REQUEST_ID = "33333333-3333-4333-8333-333333333333"
    private const val COMPLETE_REQUEST_ID = "44444444-4444-4444-8444-444444444444"
    private const val STARTED_REQUEST_ID = "55555555-5555-4555-8555-555555555555"
    private const val HANDOFF_COMPLETE_REQUEST_ID = "66666666-6666-4666-8666-666666666667"
    private const val HANDOFF_ATTENTION_REQUEST_ID = "66666666-6666-4666-8666-666666666668"
    private const val HANDOFF_RETRY_REQUEST_ID = "66666666-6666-4666-8666-666666666669"
    private const val APPROVE_REQUEST_ID = "66666666-6666-4666-8666-666666666666"
    private const val RETRY_REQUEST_ID = "77777777-7777-4777-8777-777777777777"
    private const val RECONCILE_REQUEST_ID = "14141414-1414-4414-8414-141414141414"
    private const val ADVANCE_REQUEST_ID = "15151515-1515-4515-8515-151515151515"
    private const val RECOVERY_GENERATION = 987L
    private val OPERATION_IDS =
      listOf(
        OPERATION_ID,
        "88888888-8888-4888-8888-888888888888",
        "99999999-9999-4999-8999-999999999999",
      )
    private val CREATE_REQUEST_IDS =
      listOf(
        CREATE_REQUEST_ID,
        "12121212-1212-4212-8212-121212121212",
        "13131313-1313-4313-8313-131313131313",
      )
    private val CANDIDATE_IDS =
      listOf(
        "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
      )
  }
}
