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

package org.wfanet.measurement.edpaggregator.tools

import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import io.grpc.Status
import io.grpc.netty.NettyServerBuilder
import java.nio.file.Paths
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.grpc.toServerTlsContext
import org.wfanet.measurement.common.testing.CommandLineTesting
import org.wfanet.measurement.common.testing.ExitInterceptingSecurityManager
import org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingStepsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationView
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingStepsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.uploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.uploadHealingStep
import org.wfanet.measurement.edpaggregator.vidlabeling.RequestIds

@RunWith(JUnit4::class)
class CorrectionPlanCommandsTest {
  private val service:
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineImplBase =
    mockService()

  @Test
  fun `list command reads every actionable page without upload details`() =
    runBlocking<Unit> {
      val secondPlan = PLAN.copy { name = "$DATA_PROVIDER/uploadHealingOperations/2" }
      whenever(service.listUploadHealingSteps(any()))
        .thenReturn(
          listUploadHealingStepsResponse { uploadHealingSteps += step(PLAN.name, 1) },
          listUploadHealingStepsResponse {},
        )
      whenever(service.getUploadHealingOperation(any())).thenReturn(PLAN, secondPlan)
      whenever(service.listUploadHealingOperations(any()))
        .thenReturn(
          listUploadHealingOperationsResponse {
            uploadHealingOperations += PLAN
            nextPageToken = "next"
          },
          listUploadHealingOperationsResponse { uploadHealingOperations += secondPlan },
        )
      val output =
        runCommand("list-correction-plans", "--data-provider=$DATA_PROVIDER").lines().filter {
          it.isNotBlank()
        }
      assertThat(output).hasSize(2)
      assertThat(output[0]).contains("steps=1")
      assertThat(output[1]).contains("steps=0")
      assertThat(output.joinToString("\n")).doesNotContain("rawImpressionUploads")
      val requests =
        argumentCaptor<
          org.wfanet.measurement.edpaggregator.v1alpha.ListUploadHealingOperationsRequest
        >()
      verify(service, times(2)).listUploadHealingOperations(requests.capture())
      assertThat(requests.firstValue.filter.stateInList)
        .containsExactly(
          UploadHealingOperation.State.APPROVAL_REQUIRED,
          UploadHealingOperation.State.NEEDS_ATTENTION,
        )
        .inOrder()
      assertThat(requests.secondValue.pageToken).isEqualTo("next")
      assertThat(requests.allValues.map { it.view })
        .containsExactlyElementsIn(List(2) { UploadHealingOperationView.BASIC })
      val stepsRequests = argumentCaptor<ListUploadHealingStepsRequest>()
      verify(service, times(2)).listUploadHealingSteps(stepsRequests.capture())
      assertThat(stepsRequests.allValues.map { it.parent })
        .containsExactly(PLAN.name, secondPlan.name)
        .inOrder()
    }

  @Test
  fun `get command prints the complete plan`() =
    runBlocking<Unit> {
      whenever(service.getUploadHealingOperation(any())).thenReturn(PLAN)
      whenever(service.listUploadHealingSteps(any()))
        .thenReturn(
          listUploadHealingStepsResponse {
            uploadHealingSteps += step(PLAN.name, 1)
            nextPageToken = "step-next"
          },
          listUploadHealingStepsResponse { uploadHealingSteps += step(PLAN.name, 2) },
        )
      val plan = runCommand("get-correction-plan", PLAN.name)
      assertThat(plan).contains(CANDIDATE)
      val first = plan.indexOf("${PLAN.name}/uploadHealingSteps/1")
      val second = plan.indexOf("${PLAN.name}/uploadHealingSteps/2")
      assertThat(first).isAtLeast(0)
      assertThat(second).isGreaterThan(first)
      val stepsRequests = argumentCaptor<ListUploadHealingStepsRequest>()
      verify(service, times(2)).listUploadHealingSteps(stepsRequests.capture())
      assertThat(stepsRequests.allValues.map { it.pageToken })
        .containsExactly("", "step-next")
        .inOrder()
    }

  @Test
  fun `approve command sends one decision for each candidate`() =
    runBlocking<Unit> {
      whenever(service.approveUploadHealingOperation(any()))
        .thenReturn(PLAN.copy { state = UploadHealingOperation.State.APPROVED })
      runCommand(
        "approve-correction-plan",
        PLAN.name,
        "--correct-candidate=$CANDIDATE",
        "--no-replacement-candidate=$SECOND_CANDIDATE",
        "--etag=etag",
      )
      val request =
        argumentCaptor<
            org.wfanet.measurement.edpaggregator.v1alpha.ApproveUploadHealingOperationRequest
          >()
          .let { captor ->
            verify(service).approveUploadHealingOperation(captor.capture())
            captor.firstValue
          }
      assertThat(request.name).isEqualTo(PLAN.name)
      assertThat(request.candidateDecisionsList.map { it.rawImpressionUploadCorrectionCandidate })
        .containsExactly(CANDIDATE, SECOND_CANDIDATE)
      assertThat(request.candidateDecisionsList.map { it.decision })
        .containsExactly(
          RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE,
          RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT,
        )
      assertThat(request.etag).isEqualTo("etag")
      assertThat(request.requestId)
        .isEqualTo(
          RequestIds.forApproveUploadHealingOperation(
            PLAN.name,
            "etag",
            mapOf(
              CANDIDATE to
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE.number,
              SECOND_CANDIDATE to
                RawImpressionUploadCorrectionCandidate.Decision.DECISION_REMOVE_WITHOUT_REPLACEMENT
                  .number,
            ),
          )
        )
    }

  @Test
  fun `retry command sends only concurrency and idempotency tokens`() =
    runBlocking<Unit> {
      whenever(service.retryUploadHealingOperation(any()))
        .thenReturn(PLAN.copy { state = UploadHealingOperation.State.EVICTING })
      runCommand("retry-correction-plan", PLAN.name, "--etag=etag")
      val request =
        argumentCaptor<
            org.wfanet.measurement.edpaggregator.v1alpha.RetryUploadHealingOperationRequest
          >()
          .let { captor ->
            verify(service).retryUploadHealingOperation(captor.capture())
            captor.firstValue
          }
      assertThat(request.name).isEqualTo(PLAN.name)
      assertThat(request.etag).isEqualTo("etag")
      assertThat(request.requestId)
        .isEqualTo(RequestIds.forRetryUploadHealingOperation(PLAN.name, "etag"))
    }

  @Test
  fun `get falls back to full on an older step service`() =
    runBlocking<Unit> {
      val legacy = PLAN.copy { steps += step(PLAN.name, 1) }
      whenever(service.getUploadHealingOperation(any())).thenReturn(PLAN, legacy)
      whenever(service.listUploadHealingSteps(any()))
        .thenThrow(Status.UNIMPLEMENTED.asRuntimeException())

      val output = runCommand("get-correction-plan", PLAN.name)
      assertThat(output).contains("${PLAN.name}/uploadHealingSteps/1")
      val requests =
        argumentCaptor<
          org.wfanet.measurement.edpaggregator.v1alpha.GetUploadHealingOperationRequest
        >()
      verify(service, times(2)).getUploadHealingOperation(requests.capture())
      assertThat(requests.allValues.map { it.view })
        .containsExactly(
          UploadHealingOperationView.BASIC,
          UploadHealingOperationView.UPLOAD_HEALING_OPERATION_VIEW_UNSPECIFIED,
        )
        .inOrder()
    }

  @Test
  fun `get refuses a changed legacy plan`() =
    runBlocking<Unit> {
      val legacy =
        PLAN.copy {
          etag = "new-version"
          steps += step(PLAN.name, 1)
        }
      whenever(service.getUploadHealingOperation(any())).thenReturn(PLAN, legacy)
      whenever(service.listUploadHealingSteps(any()))
        .thenThrow(Status.UNIMPLEMENTED.asRuntimeException())

      val captured = captureCommand("get-correction-plan", PLAN.name)
      assertThat(captured.status).isNotEqualTo(0)
      assertThat(captured.out).doesNotContain("${PLAN.name}/uploadHealingSteps/1")
      assertThat(captured.err).contains("ABORTED")
    }

  private fun runCommand(vararg args: String): String {
    val captured = captureCommand(*args)
    assertThat(captured.status).isEqualTo(0)
    return captured.out
  }

  private fun captureCommand(vararg args: String) =
    NettyServerBuilder.forPort(0)
      .sslContext(CERTS.toServerTlsContext())
      .addService(service)
      .build()
      .start()
      .let { server ->
        try {
          CommandLineTesting.capturingOutput(
            arrayOf(
              *args,
              "--edpa-public-api-target=localhost:${server.port}",
              "--edpa-public-api-cert-host=localhost",
              "--tls-cert-file=${SECRETS.resolve("edp7_tls.pem")}",
              "--tls-key-file=${SECRETS.resolve("edp7_tls.key")}",
              "--cert-collection-file=${SECRETS.resolve("kingdom_root.pem")}",
            ),
            ::main,
          )
        } finally {
          server.shutdownNow().awaitTermination(1L, TimeUnit.SECONDS)
        }
      }

  private fun step(operation: String, id: Int) = uploadHealingStep {
    name = "$operation/uploadHealingSteps/$id"
  }

  @Suppress("DEPRECATION")
  companion object {
    init {
      System.setSecurityManager(ExitInterceptingSecurityManager)
    }

    private val SECRETS =
      checkNotNull(
        Runfiles.preload()
          .withSourceRepository("")
          .getRuntimePath(
            Paths.get("wfa_measurement_system", "src", "main", "k8s", "testing", "secretfiles")
          )
      )
    private val CERTS =
      SigningCerts.fromPemFiles(
        SECRETS.resolve("kingdom_tls.pem").toFile(),
        SECRETS.resolve("kingdom_tls.key").toFile(),
        SECRETS.resolve("edp7_root.pem").toFile(),
      )

    private const val DATA_PROVIDER = "dataProviders/dp"
    private const val CANDIDATE = "$DATA_PROVIDER/rawImpressionUploadCorrectionCandidates/candidate"
    private const val SECOND_CANDIDATE =
      "$DATA_PROVIDER/rawImpressionUploadCorrectionCandidates/second-candidate"
    private val PLAN = uploadHealingOperation {
      name = "$DATA_PROVIDER/uploadHealingOperations/operation"
      state = UploadHealingOperation.State.APPROVAL_REQUIRED
      rawImpressionUploadCorrectionCandidates += listOf(CANDIDATE, SECOND_CANDIDATE)
      etag = "etag"
    }
  }
}
