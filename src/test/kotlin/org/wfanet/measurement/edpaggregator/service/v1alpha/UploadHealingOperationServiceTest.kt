// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.timestamp
import io.grpc.Status
import io.grpc.StatusRuntimeException
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.grpc.errorInfo
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.edpaggregator.service.internal.Errors as InternalErrors
import org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingOperationsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationView
import org.wfanet.measurement.edpaggregator.v1alpha.approveUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getUploadHealingStepRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingStepsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.retryUploadHealingOperationRequest
import org.wfanet.measurement.internal.edpaggregator.ApproveUploadHealingOperationRequest as InternalApproveRequest
import org.wfanet.measurement.internal.edpaggregator.GetUploadHealingStepRequest as InternalGetStepRequest
import org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifestKt as InternalManifestKt
import org.wfanet.measurement.internal.edpaggregator.ListUploadHealingStepsRequest as InternalListStepsRequest
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineRecoveryAction as InternalRecoveryAction
import org.wfanet.measurement.internal.edpaggregator.RetryUploadHealingOperationRequest as InternalRetryRequest
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperation as InternalOperation
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperationServiceGrpcKt as InternalServiceGrpcKt
import org.wfanet.measurement.internal.edpaggregator.UploadHealingStep as InternalStep
import org.wfanet.measurement.internal.edpaggregator.copy
import org.wfanet.measurement.internal.edpaggregator.labeledOutputManifest as internalManifest
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingOperationsResponse as internalOperationsResponse
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingStepsPageToken as internalStepsPageToken
import org.wfanet.measurement.internal.edpaggregator.listUploadHealingStepsResponse as internalStepsResponse
import org.wfanet.measurement.internal.edpaggregator.uploadHealingOperation as internalOperation
import org.wfanet.measurement.internal.edpaggregator.uploadHealingStep as internalStep

@RunWith(JUnit4::class)
class UploadHealingOperationServiceTest {
  private val internalService:
    InternalServiceGrpcKt.UploadHealingOperationServiceCoroutineImplBase =
    mockService()

  @get:Rule val grpcTestServerRule = GrpcTestServerRule { addService(internalService) }

  @Test
  fun `get exposes every operation state and associated candidates`() = runBlocking {
    val expectedStates =
      mapOf(
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED to
          UploadHealingOperation.State.APPROVAL_REQUIRED,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVED to
          UploadHealingOperation.State.APPROVED,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING to
          UploadHealingOperation.State.DRAINING,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING to
          UploadHealingOperation.State.EVICTING,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_REPLAYING to
          UploadHealingOperation.State.REPLAYING,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING to
          UploadHealingOperation.State.RECOVERING,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION to
          UploadHealingOperation.State.NEEDS_ATTENTION,
        InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_COMPLETE to
          UploadHealingOperation.State.COMPLETE,
      )
    org.mockito.kotlin
      .whenever(internalService.getUploadHealingOperation(org.mockito.kotlin.any()))
      .thenAnswer { invocation ->
        val state =
          invocation
            .getArgument<
              org.wfanet.measurement.internal.edpaggregator.GetUploadHealingOperationRequest
            >(
              0
            )
            .uploadHealingOperationId
        INTERNAL_OPERATION.copy {
          this.state = InternalOperation.State.valueOf(state)
          if (
            this.state == InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_NEEDS_ATTENTION
          ) {
            resumeState = InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_RECOVERING
          }
          rawImpressionUploadCorrectionCandidateIds += CANDIDATE_ID
        }
      }
    val service = newService()

    for ((internalState, publicState) in expectedStates) {
      val operation =
        service.getUploadHealingOperation(
          getUploadHealingOperationRequest {
            name = "$DATA_PROVIDER/uploadHealingOperations/${internalState.name}"
          }
        )

      assertThat(operation.state).isEqualTo(publicState)
      assertThat(operation.rawImpressionUploadCorrectionCandidatesList)
        .containsExactly("$DATA_PROVIDER/rawImpressionUploadCorrectionCandidates/$CANDIDATE_ID")
      if (publicState == UploadHealingOperation.State.NEEDS_ATTENTION) {
        assertThat(operation.resumeState).isEqualTo(UploadHealingOperation.State.RECOVERING)
      }
    }
  }

  @Test
  fun `basic get and list omit multi-megabyte embedded manifests`() =
    runBlocking<Unit> {
      val full =
        INTERNAL_OPERATION.copy {
          steps.clear()
          for (upload in 1..500) {
            steps +=
              INTERNAL_OPERATION.stepsList.single().copy {
                uploadHealingStepId = upload.toLong()
                sequenceNumber = (upload - 1).toLong()
                labeledOutputManifest = internalManifest {
                  for (part in 1..100) {
                    blobs +=
                      InternalManifestKt.blobVersion {
                        blobUri =
                          "gs://edpa-vid-labeled-output-us-east1/dataProviders/dp/2026/01/" +
                            "modelProviders/mp/modelSuites/suite/modelLines/production/uploads/$upload/part-$part.parquet"
                        generation = 1760000000000000L + part
                      }
                  }
                }
              }
          }
        }
      assertThat(full.serializedSize).isGreaterThan(4 * 1024 * 1024)
      val metadata = full.copy { steps.clear() }
      val getProjections = mutableListOf<Boolean>()
      val listProjections = mutableListOf<Boolean>()
      whenever(internalService.getUploadHealingOperation(any())).thenAnswer { invocation ->
        val request =
          invocation.getArgument<
            org.wfanet.measurement.internal.edpaggregator.GetUploadHealingOperationRequest
          >(
            0
          )
        getProjections += request.excludeSteps
        if (request.excludeSteps) metadata else INTERNAL_OPERATION
      }
      whenever(internalService.listUploadHealingOperations(any())).thenAnswer { invocation ->
        val request =
          invocation.getArgument<
            org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequest
          >(
            0
          )
        listProjections += request.excludeSteps
        internalOperationsResponse {
          uploadHealingOperations += if (request.excludeSteps) metadata else INTERNAL_OPERATION
        }
      }
      val service = newService()
      val name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"

      val basic =
        service.getUploadHealingOperation(
          getUploadHealingOperationRequest {
            this.name = name
            view = UploadHealingOperationView.BASIC
          }
        )
      assertThat(basic.stepsList).isEmpty()
      assertThat(basic.etag).isEqualTo(INTERNAL_OPERATION.etag)
      assertThat(basic.serializedSize).isLessThan(1024)
      val listed =
        service.listUploadHealingOperations(
          listUploadHealingOperationsRequest {
            parent = DATA_PROVIDER
            view = UploadHealingOperationView.BASIC
          }
        )
      assertThat(listed.uploadHealingOperationsList).containsExactly(basic)
      assertThat(listed.serializedSize).isLessThan(2048)
      val legacy =
        service.getUploadHealingOperation(getUploadHealingOperationRequest { this.name = name })
      assertThat(legacy.stepsCount).isEqualTo(1)
      assertThat(getProjections).containsExactly(true, false).inOrder()
      assertThat(listProjections).containsExactly(true)
    }

  @Test
  fun `step get and list return the same named resource and list preserves the cursor`() =
    runBlocking<Unit> {
      val token = internalStepsPageToken {
        dataProviderResourceId = "dp"
        uploadHealingOperationId = OPERATION_ID
        operationEtag = INTERNAL_OPERATION.etag
        uploadHealingStepId = 1L
      }
      whenever(internalService.listUploadHealingSteps(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<InternalListStepsRequest>(0)
        assertThat(request.dataProviderResourceId).isEqualTo("dp")
        assertThat(request.uploadHealingOperationId).isEqualTo(OPERATION_ID)
        internalStepsResponse {
          if (!request.hasPageToken()) {
            uploadHealingSteps += INTERNAL_OPERATION.stepsList.single()
            nextPageToken = token
          } else {
            assertThat(request.pageToken).isEqualTo(token)
          }
        }
      }
      whenever(internalService.getUploadHealingStep(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<InternalGetStepRequest>(0)
        assertThat(request.dataProviderResourceId).isEqualTo("dp")
        assertThat(request.uploadHealingOperationId).isEqualTo(OPERATION_ID)
        assertThat(request.uploadHealingStepId).isEqualTo(1L)
        INTERNAL_OPERATION.stepsList.single()
      }
      val service = newService()
      val name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
      val first =
        service.listUploadHealingSteps(
          listUploadHealingStepsRequest {
            parent = name
            pageSize = 1
          }
        )
      assertThat(first.uploadHealingStepsList.single().name).isEqualTo("$name/uploadHealingSteps/1")
      assertThat(first.nextPageToken).isNotEmpty()
      val step =
        service.getUploadHealingStep(
          getUploadHealingStepRequest { this.name = "$name/uploadHealingSteps/1" }
        )
      assertThat(step).isEqualTo(first.uploadHealingStepsList.single())
      val last =
        service.listUploadHealingSteps(
          listUploadHealingStepsRequest {
            parent = name
            pageToken = first.nextPageToken
          }
        )
      assertThat(last.uploadHealingStepsList).isEmpty()
      assertThat(last.nextPageToken).isEmpty()
      for (otherParent in
        listOf(
          "dataProviders/other/uploadHealingOperations/$OPERATION_ID",
          "$DATA_PROVIDER/uploadHealingOperations/another-operation",
        )) {
        val error =
          assertFailsWith<StatusRuntimeException> {
            service.listUploadHealingSteps(
              listUploadHealingStepsRequest {
                parent = otherParent
                pageToken = first.nextPageToken
              }
            )
          }
        assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
      }
    }

  @Test
  fun `list forwards filters and page tokens`() = runBlocking {
    val captured =
      mutableListOf<
        org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequest
      >()
    val nextPageToken =
      org.wfanet.measurement.internal.edpaggregator.listUploadHealingOperationsPageToken {
        after =
          org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsPageTokenKt
            .after {
              createTime = timestamp { seconds = 1L }
              uploadHealingOperationId = OPERATION_ID
            }
      }
    org.mockito.kotlin
      .whenever(internalService.listUploadHealingOperations(org.mockito.kotlin.any()))
      .thenAnswer { invocation ->
        captured +=
          invocation.getArgument<
            org.wfanet.measurement.internal.edpaggregator.ListUploadHealingOperationsRequest
          >(
            0
          )
        org.wfanet.measurement.internal.edpaggregator.listUploadHealingOperationsResponse {
          uploadHealingOperations += INTERNAL_OPERATION
          this.nextPageToken = nextPageToken
        }
      }
    val service = newService()

    val first =
      service.listUploadHealingOperations(
        listUploadHealingOperationsRequest {
          parent = DATA_PROVIDER
          pageSize = 10
          filter =
            ListUploadHealingOperationsRequestKt.filter {
              stateIn += UploadHealingOperation.State.APPROVAL_REQUIRED
            }
        }
      )
    service.listUploadHealingOperations(
      listUploadHealingOperationsRequest {
        parent = DATA_PROVIDER
        pageSize = 10
        pageToken = first.nextPageToken
        filter =
          ListUploadHealingOperationsRequestKt.filter {
            stateIn += UploadHealingOperation.State.APPROVAL_REQUIRED
          }
      }
    )

    assertThat(first.uploadHealingOperationsList.map { it.name })
      .containsExactly("$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID")
    assertThat(captured[0].filter.stateInList)
      .containsExactly(InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_APPROVAL_REQUIRED)
    assertThat(captured[1].pageToken).isEqualTo(nextPageToken)
  }

  @Test
  fun `approve forwards decision etag and request ID`() = runBlocking {
    var captured: InternalApproveRequest? = null
    org.mockito.kotlin
      .whenever(internalService.approveUploadHealingOperation(org.mockito.kotlin.any()))
      .thenAnswer { invocation ->
        captured = invocation.getArgument(0)
        INTERNAL_OPERATION.copy {
          state = InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_DRAINING
        }
      }

    val operation =
      newService()
        .approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
            candidateDecisions +=
              approvalDecision(
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
              )
            etag = "etag"
            requestId = REQUEST_ID
          }
        )

    assertThat(captured!!.dataProviderResourceId).isEqualTo("dp")
    assertThat(captured!!.uploadHealingOperationId).isEqualTo(OPERATION_ID)
    assertThat(captured!!.candidateDecisionsList.single().decision)
      .isEqualTo(
        org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidate
          .Decision
          .DECISION_APPLY_CANDIDATE
      )
    assertThat(captured!!.etag).isEqualTo("etag")
    assertThat(captured!!.requestId).isEqualTo(REQUEST_ID)
    assertThat(operation.state).isEqualTo(UploadHealingOperation.State.DRAINING)
  }

  @Test
  fun `approve exposes a public reason when deletion is in progress`() = runBlocking {
    org.mockito.kotlin
      .whenever(internalService.approveUploadHealingOperation(org.mockito.kotlin.any()))
      .thenThrow(InternalErrors.impressionDeletionInProgress(Status.FAILED_PRECONDITION))

    val error =
      assertFailsWith<StatusRuntimeException> {
        newService()
          .approveUploadHealingOperation(
            approveUploadHealingOperationRequest {
              name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
              candidateDecisions +=
                approvalDecision(
                  RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
                )
              etag = "etag"
              requestId = REQUEST_ID
            }
          )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.FAILED_PRECONDITION)
    assertThat(error.errorInfo?.domain).isEqualTo("edpaggregator.halo-cmm.org")
    assertThat(error.errorInfo?.reason).isEqualTo("IMPRESSION_DELETION_IN_PROGRESS")
    assertThat(error.status.description).contains("Wait for")
  }

  @Test
  fun `approve rejects non-version-4 request ID`() = runBlocking {
    val error =
      assertFailsWith<StatusRuntimeException> {
        newService()
          .approveUploadHealingOperation(
            approveUploadHealingOperationRequest {
              name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
              candidateDecisions +=
                approvalDecision(
                  RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
                )
              etag = "etag"
              requestId = "11111111-1111-1111-8111-111111111111"
            }
          )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `approve rejects non-RFC-4122 request ID`() = runBlocking {
    val error =
      assertFailsWith<StatusRuntimeException> {
        newService()
          .approveUploadHealingOperation(
            approveUploadHealingOperationRequest {
              name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
              candidateDecisions +=
                approvalDecision(
                  RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
                )
              etag = "etag"
              requestId = "11111111-1111-4111-0111-111111111111"
            }
          )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `approve rejects noncanonical request ID`() = runBlocking {
    val error =
      assertFailsWith<StatusRuntimeException> {
        newService()
          .approveUploadHealingOperation(
            approveUploadHealingOperationRequest {
              name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
              candidateDecisions +=
                approvalDecision(
                  RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
                )
              etag = "etag"
              requestId = "1-1-4111-8111-1"
            }
          )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.INVALID_ARGUMENT)
  }

  @Test
  fun `retry forwards etag and request ID`() = runBlocking {
    var captured: InternalRetryRequest? = null
    org.mockito.kotlin
      .whenever(internalService.retryUploadHealingOperation(org.mockito.kotlin.any()))
      .thenAnswer { invocation ->
        captured = invocation.getArgument(0)
        INTERNAL_OPERATION
      }

    newService()
      .retryUploadHealingOperation(
        retryUploadHealingOperationRequest {
          name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
          etag = "etag"
          requestId = REQUEST_ID
        }
      )

    assertThat(captured!!.dataProviderResourceId).isEqualTo("dp")
    assertThat(captured!!.uploadHealingOperationId).isEqualTo(OPERATION_ID)
    assertThat(captured!!.etag).isEqualTo("etag")
    assertThat(captured!!.requestId).isEqualTo(REQUEST_ID)
  }

  @Test
  fun `get translates internal errors`() = runBlocking {
    org.mockito.kotlin
      .whenever(internalService.getUploadHealingOperation(org.mockito.kotlin.any()))
      .thenThrow(Status.NOT_FOUND.withDescription("internal details").asRuntimeException())
    val error =
      assertFailsWith<StatusRuntimeException> {
        newService()
          .getUploadHealingOperation(
            getUploadHealingOperationRequest {
              name = "$DATA_PROVIDER/uploadHealingOperations/$OPERATION_ID"
            }
          )
      }

    assertThat(error.status.code).isEqualTo(Status.Code.NOT_FOUND)
    assertThat(error.status.description).doesNotContain("internal details")
  }

  private fun newService() =
    UploadHealingOperationService(
      InternalServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(grpcTestServerRule.channel)
    )

  private fun approvalDecision(
    decision: RawImpressionUploadCorrectionCandidate.Decision,
    candidateName: String = "$DATA_PROVIDER/rawImpressionUploadCorrectionCandidates/$CANDIDATE_ID",
  ) =
    org.wfanet.measurement.edpaggregator.v1alpha.ApproveUploadHealingOperationRequestKt
      .candidateDecision {
        rawImpressionUploadCorrectionCandidate = candidateName
        this.decision = decision
      }

  companion object {
    private const val DATA_PROVIDER = "dataProviders/dp"
    private const val UPLOAD = "$DATA_PROVIDER/rawImpressionUploads/upload"
    private const val PREDECESSOR = "$DATA_PROVIDER/rawImpressionUploads/previous"
    private const val MODEL_LINE_ROW = "$UPLOAD/rawImpressionUploadModelLines/row"
    private const val CMMS_MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml"
    private const val OPERATION_ID = "11111111-1111-4111-8111-111111111111"
    private const val REQUEST_ID = "22222222-2222-4222-8222-222222222222"
    private const val CANDIDATE_ID = "33333333-3333-4333-8333-333333333333"
    private val INTERNAL_OPERATION: InternalOperation = internalOperation {
      dataProviderResourceId = "dp"
      uploadHealingOperationId = OPERATION_ID
      state = InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
      reason = "bad data"
      steps += internalStep {
        uploadHealingStepId = 1L
        sequenceNumber = 0L
        sourceRawImpressionUploadResourceId = "upload"
        rawImpressionUploadModelLineResourceId = "row"
        cmmsModelLine = CMMS_MODEL_LINE
        memoized = true
        recoveryAction =
          InternalRecoveryAction.RAW_IMPRESSION_UPLOAD_MODEL_LINE_RECOVERY_ACTION_OPERATOR_RECOVERY
        recoveryPredecessorRawImpressionUploadResourceId = "previous"
        recoveryTarget = true
        state = InternalStep.State.UPLOAD_HEALING_STEP_STATE_PENDING_EVICTION
        etag = "etag"
      }
      etag = "operation-etag"
    }
  }
}
