// Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.mill.trustee

import com.google.protobuf.ByteString
import io.grpc.Status
import io.grpc.StatusException
import java.nio.ByteBuffer
import java.nio.file.Path
import java.time.Clock
import java.time.Duration
import java.util.logging.Logger
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.crypto.tink.ConfidentialSpaceToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudToAwsWifCredentials
import org.wfanet.measurement.common.crypto.tink.GCloudWifCredentials
import org.wfanet.measurement.common.crypto.tink.KmsClientFactory
import org.wfanet.measurement.common.toProtoDuration
import org.wfanet.measurement.computation.ResultMinimumThresholds
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients.PermanentErrorException
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients.TransientErrorException
import org.wfanet.measurement.duchy.mill.Certificate
import org.wfanet.measurement.duchy.mill.MillBase
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeParams
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeProcessor
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeReachAndFrequencyParams
import org.wfanet.measurement.duchy.mill.trustee.processor.TrusTeeReachParams
import org.wfanet.measurement.duchy.toProtocolStage
import org.wfanet.measurement.duchy.utils.ComputationResult
import org.wfanet.measurement.internal.duchy.ComputationDetails
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationTypeEnum.ComputationType
import org.wfanet.measurement.internal.duchy.NoiseMechanism
import org.wfanet.measurement.internal.duchy.RequisitionMetadata
import org.wfanet.measurement.internal.duchy.TrusTeeStageWorkItemParams
import org.wfanet.measurement.internal.duchy.claimTrusTeeStageRequest
import org.wfanet.measurement.internal.duchy.getComputationTokenRequest
import org.wfanet.measurement.internal.duchy.protocol.TrusTee
import org.wfanet.measurement.internal.duchy.protocol.TrusTee.ComputationDetails as TrusTeeDetails
import org.wfanet.measurement.internal.duchy.protocol.TrusTee.Stage
import org.wfanet.measurement.system.v1alpha.Computation
import org.wfanet.measurement.system.v1alpha.ComputationKey
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipant
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKey
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt
import org.wfanet.measurement.system.v1alpha.getComputationRequest

class TrusTeeMill(
  millId: String,
  duchyId: String,
  signingKey: SigningKeyHandle,
  consentSignalCert: Certificate,
  dataClients: ComputationDataClients,
  systemComputationParticipantsClient: ComputationParticipantsCoroutineStub,
  private val systemComputationsClient: ComputationsGrpcKt.ComputationsCoroutineStub,
  systemComputationLogEntriesClient: ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub,
  computationStatsClient: ComputationStatsGrpcKt.ComputationStatsCoroutineStub,
  workLockDuration: Duration,
  private val trusTeeProcessorFactory: TrusTeeProcessor.Factory,
  gcloudKmsClientFactory: KmsClientFactory<GCloudWifCredentials>,
  gcloudToAwsKmsClientFactory: KmsClientFactory<GCloudToAwsWifCredentials>,
  confidentialSpaceToAwsKmsClientFactory: KmsClientFactory<ConfidentialSpaceToAwsWifCredentials>,
  attestationTokenPath: Path,
  requestChunkSizeBytes: Int = 1024 * 32,
  maximumAttempts: Int = 10,
  clock: Clock = Clock.systemUTC(),
) :
  MillBase(
    millId = millId,
    duchyId = duchyId,
    signingKey = signingKey,
    consentSignalCert = consentSignalCert,
    dataClients = dataClients,
    systemComputationParticipantsClient = systemComputationParticipantsClient,
    systemComputationsClient = systemComputationsClient,
    systemComputationLogEntriesClient = systemComputationLogEntriesClient,
    computationStatsClient = computationStatsClient,
    computationType = ComputationType.TRUS_TEE,
    workLockDuration = workLockDuration,
    requestChunkSizeBytes = requestChunkSizeBytes,
    maximumAttempts = maximumAttempts,
    clock = clock,
  ) {

  private val requisitionDecryptor =
    TrusTeeRequisitionDecryptor(
      gcloudKmsClientFactory,
      gcloudToAwsKmsClientFactory,
      confidentialSpaceToAwsKmsClientFactory,
      attestationTokenPath,
    )

  override val endingStage = Stage.COMPLETE.toProtocolStage()

  override suspend fun processComputationImpl(token: ComputationToken) {
    require(token.computationDetails.hasTrusTee()) {
      "Only TrusTEE computation is supported in this mill."
    }
    val stage = token.computationStage.trusTee
    val action = actions[stage] ?: error("Unexpected stage $stage.")
    val updatedToken = action(token)

    val globalId = token.globalComputationId
    val updatedStage = updatedToken.computationStage.trusTee
    logger.info("$globalId@$millId: Stage transitioned from $stage to $updatedStage")
  }

  /** Applies exactly one named runnable stage, or confirms it was already applied. */
  internal suspend fun runWorkItem(
    params: TrusTeeStageWorkItemParams,
    lockDuration: Duration,
    workItemAttemptName: String,
  ) {
    val globalId = params.globalComputationId
    val requestedStage =
      when (params.stage) {
        TrusTeeStageWorkItemParams.Stage.INITIALIZED -> Stage.INITIALIZED
        TrusTeeStageWorkItemParams.Stage.COMPUTING -> Stage.COMPUTING
        else -> error("Unexpected TrusTEE WorkItem stage ${params.stage}")
      }
    val response =
      dataClients.computationsClient.claimTrusTeeStage(
        claimTrusTeeStageRequest {
          globalComputationId = globalId
          stage = requestedStage.toProtocolStage()
          owner = millId
          this.lockDuration = lockDuration.toProtoDuration()
        }
      )
    if (!response.hasToken()) {
      confirmStageApplied(globalId, requestedStage) {
        logWorkItemApplied(it, requestedStage, workItemAttemptName)
      }
      return
    }

    val token = response.token
    check(
      token.globalComputationId == globalId &&
        token.computationStage == requestedStage.toProtocolStage() &&
        token.computationDetails.hasTrusTee()
    ) {
      "Targeted TrusTEE claim returned a different computation or stage"
    }
    val computation = readKingdomComputation(globalId)
    if (computation.isTerminated()) {
      confirmTerminatedStage(computation, globalId, requestedStage)
      return
    }
    var stageWriteAttempted = false
    suspend fun finishQueuedResult() {
      requireCurrentQueueClaim(token)
      stageWriteAttempted = true
      finishAcceptedResult(token)
    }
    try {
      if (requestedStage == Stage.COMPUTING && computation.state == Computation.State.SUCCEEDED) {
        // Recover an accepted result even if the Duchy attempt limit was reached.
        finishQueuedResult()
      } else {
        try {
          processQueuedComputation(token, allowNewVersion = requestedStage == Stage.INITIALIZED) {
            if (requestedStage == Stage.INITIALIZED) {
              try {
                initializationPhase(
                  token,
                  // Fulfillment can update the version without giving up this claim.
                  refreshClaim = { requireCurrentQueueClaim(it, allowNewVersion = true) },
                  beforeAdvance = { stageWriteAttempted = true },
                )
              } catch (e: PermanentErrorException) {
                // The Duchy may have committed the stage transition before the deadline.
                if (Status.fromThrowable(e).code != Status.Code.DEADLINE_EXCEEDED) throw e
                throw TransientErrorException("Unable to confirm TrusTEE initialization", e)
              }
            } else {
              if (computation.state != Computation.State.PENDING_COMPUTATION) {
                throw TransientErrorException("TrusTEE computation is not ready in Kingdom")
              }
              val result = computeResult(token)
              requireCurrentQueueClaim(token)
              try {
                sendResultToKingdom(token, result)
              } catch (e: TransientErrorException) {
                confirmResultAfterError(globalId, e, retryable = true)
              } catch (e: PermanentErrorException) {
                val status = Status.fromThrowable(e).code
                // UNKNOWN may mean the server committed the result before its response failed.
                confirmResultAfterError(globalId, e, retryable = status == Status.Code.UNKNOWN)
              }
              finishQueuedResult()
            }
          }
        } catch (e: PermanentErrorException) {
          if (Status.fromThrowable(e).code != Status.Code.FAILED_PRECONDITION) throw e
          val current = readKingdomComputation(globalId)
          when {
            requestedStage == Stage.COMPUTING && current.state == Computation.State.SUCCEEDED -> {
              finishQueuedResult()
            }
            current.state == Computation.State.FAILED -> {
              requireCurrentQueueClaim(token)
              completeComputation(token, ComputationDetails.CompletedReason.FAILED)
            }
            !current.isTerminated() -> throw e
          }
        }
      }
    } catch (e: TransientErrorException) {
      if (!stageWriteAttempted) throw e
      // A lost write response does not disprove the commit. Confirm durable state below.
    }
    val applied = confirmStageApplied(globalId, requestedStage)
    if (stageWriteAttempted && !applied.isTerminated()) {
      logWorkItemApplied(applied, requestedStage, workItemAttemptName)
    }
  }

  private suspend fun finishAcceptedResult(token: ComputationToken): ComputationToken {
    try {
      return completeComputation(token, ComputationDetails.CompletedReason.SUCCEEDED)
    } catch (e: PermanentErrorException) {
      // Kingdom has accepted the result. A local write failure must never mark it failed.
      throw TransientErrorException("Unable to finish an accepted TrusTEE result in the Duchy", e)
    }
  }

  private fun logWorkItemApplied(computation: Computation, stage: Stage, attempt: String) {
    logger.info {
      "TrusTEE WorkItem applied: measurement=${computation.measurement} stage=$stage attempt=$attempt"
    }
  }

  private suspend fun readKingdomComputation(globalId: String): Computation {
    val expectedName = ComputationKey(globalId).toName()
    val computation =
      try {
        systemComputationsClient.getComputation(getComputationRequest { name = expectedName })
      } catch (e: StatusException) {
        throw TransientErrorException("Unable to reconcile TrusTEE state in Kingdom", e)
      }
    check(computation.name == expectedName && computation.mpcProtocolConfig.hasTrusTee()) {
      "Kingdom did not return the named TrusTEE v1 computation"
    }
    return computation
  }

  private fun Computation.isTerminated(): Boolean =
    state == Computation.State.FAILED || state == Computation.State.CANCELLED

  private fun confirmTerminatedStage(computation: Computation, globalId: String, stage: Stage) {
    if (stage == Stage.INITIALIZED) {
      // Opening the requisitions is the durable effect of initialization. Kingdom retains these
      // parameters after cancellation or failure, even if the local stage has been purged.
      val participant = ComputationParticipantKey(globalId, duchyId).toName()
      if (
        computation.computationParticipantsList.any {
          it.name == participant && it.requisitionParams.hasTrusTee()
        }
      )
        return
    }
    throw QueuedComputationTerminatedException(
      "TrusTEE computation terminated in Kingdom: ${computation.state}"
    )
  }

  private suspend fun confirmResultAfterError(
    globalId: String,
    cause: Exception,
    retryable: Boolean,
  ) {
    val computation = readKingdomComputation(globalId)
    if (computation.isTerminated()) confirmTerminatedStage(computation, globalId, Stage.COMPUTING)
    if (computation.state != Computation.State.SUCCEEDED) {
      if (!retryable) throw cause
      throw TransientErrorException("Kingdom has not accepted the TrusTEE result", cause)
    }
  }

  private suspend fun confirmStageApplied(
    globalId: String,
    stage: Stage,
    onReconciled: (Computation) -> Unit = {},
  ): Computation {
    val current =
      try {
        dataClients.computationsClient
          .getComputationToken(getComputationTokenRequest { globalComputationId = globalId })
          .token
      } catch (e: StatusException) {
        if (e.status.code != Status.Code.NOT_FOUND) throw e
        null
      }

    val computation = readKingdomComputation(globalId)
    if (computation.isTerminated()) {
      confirmTerminatedStage(computation, globalId, stage)
      return computation
    }
    val localStage = current?.computationStage?.trusTee
    val resultCommitted =
      computation.state == Computation.State.SUCCEEDED &&
        (current == null ||
          (localStage == Stage.COMPLETE &&
            current.computationDetails.endingState == ComputationDetails.CompletedReason.SUCCEEDED))
    if (stage == Stage.INITIALIZED && localStage == Stage.WAIT_TO_START) {
      when (computation.state) {
        Computation.State.PENDING_REQUISITION_FULFILLMENT -> return computation
        Computation.State.PENDING_COMPUTATION -> {
          // Herald can observe final fulfillment before the mill commits WAIT_TO_START.
          // This call uses the same version check as Herald; a competing transition is retried.
          dataClients.transitionComputationToStage(
            checkNotNull(current),
            stage = Stage.COMPUTING.toProtocolStage(),
          )
          onReconciled(computation)
          return computation
        }
        else -> {}
      }
    }
    if (
      resultCommitted ||
        (stage == Stage.INITIALIZED &&
          localStage == Stage.COMPUTING &&
          (computation.state == Computation.State.PENDING_COMPUTATION ||
            computation.state == Computation.State.SUCCEEDED))
    ) {
      return computation
    }
    throw TransientErrorException("TrusTEE stage $stage has not been durably applied")
  }

  private val actions =
    mapOf<Stage, suspend (ComputationToken) -> ComputationToken>(
      Stage.INITIALIZED to { initializationPhase(it) },
      Stage.COMPUTING to ::computingPhase,
    )

  private suspend fun initializationPhase(
    token: ComputationToken,
    refreshClaim: suspend (ComputationToken) -> ComputationToken = { it },
    beforeAdvance: () -> Unit = {},
  ): ComputationToken {
    val requisitionParams =
      ComputationParticipantKt.requisitionParams {
        duchyCertificate = consentSignalCert.name
        trusTee = ComputationParticipant.RequisitionParams.TrusTee.getDefaultInstance()
      }
    refreshClaim(token)
    sendRequisitionParamsToKingdom(token, requisitionParams)

    var claim = refreshClaim(token)
    while (true) {
      try {
        beforeAdvance()
        return dataClients.transitionComputationToStage(
          claim,
          stage = Stage.WAIT_TO_START.toProtocolStage(),
        )
      } catch (e: TransientErrorException) {
        if (Status.fromThrowable(e).code != Status.Code.ABORTED) throw e
        // If another fulfillment raced the version check, retry only with a newer owned token.
        val latest = refreshClaim(claim)
        if (latest.version == claim.version) throw e
        claim = latest
      }
    }
  }

  override suspend fun recoverAcceptedResult(token: ComputationToken): Boolean {
    if (token.computationStage.trusTee != Stage.COMPUTING) return false
    val computation = readKingdomComputation(token.globalComputationId)
    if (computation.state != Computation.State.SUCCEEDED) return false
    // Polling can resume a computation whose result was accepted before a worker stopped.
    finishAcceptedResult(token)
    return true
  }

  private suspend fun computingPhase(token: ComputationToken): ComputationToken {
    val result = computeResult(token)
    try {
      sendResultToKingdom(token, result)
    } catch (e: PermanentErrorException) {
      val status = Status.fromThrowable(e).code
      if (status != Status.Code.FAILED_PRECONDITION && status != Status.Code.UNKNOWN) throw e
      // Kingdom may already have committed, including when it cannot return a response.
      confirmResultAfterError(
        token.globalComputationId,
        e,
        retryable = status == Status.Code.UNKNOWN,
      )
      return finishAcceptedResult(token)
    }
    return completeComputation(token, ComputationDetails.CompletedReason.SUCCEEDED)
  }

  private suspend fun computeResult(token: ComputationToken): ComputationResult {
    val trusTeeDetails: TrusTeeDetails = token.computationDetails.trusTee
    val trusTeeParams = trusTeeDetails.toTrusTeeParams()

    val processor: TrusTeeProcessor = trusTeeProcessorFactory.create(trusTeeParams)

    for (requisition: RequisitionMetadata in token.requisitionsList) {
      // TODO(world-federation-of-advertisers/cross-media-measurement#2800): Use
      //  StreamingAeadStorage instead to read and decrypt requisition data.
      processor.addFrequencyVector(
        requisitionDecryptor.readFrequencyVector(
          requisition.details.protocol.trusTee,
          getRequisitionData(requisition),
        )
      )
    }

    return processor.computeResult()
  }

  /** Converts internal [TrusTee.ComputationDetails] to the internal [TrusTeeParams]. */
  fun TrusTeeDetails.toTrusTeeParams(): TrusTeeParams {
    val isNoNoise = parameters.noiseMechanism == NoiseMechanism.NONE

    val resultMinimumThresholds: ResultMinimumThresholds? =
      if (parameters.hasResultMinimumThresholds()) {
        require(parameters.resultMinimumThresholds.minUsers > 0) {
          "small-cell suppression minUsers must be greater than 0, got ${parameters.resultMinimumThresholds.minUsers}"
        }
        require(parameters.resultMinimumThresholds.minImpressions > 0) {
          "small-cell suppression minImpressions must be greater than 0, got ${parameters.resultMinimumThresholds.minImpressions}"
        }
        ResultMinimumThresholds(
          minUsers = parameters.resultMinimumThresholds.minUsers,
          minImpressions = parameters.resultMinimumThresholds.minImpressions,
        )
      } else {
        null
      }

    return when (type) {
      TrusTeeDetails.Type.REACH -> {
        if (!isNoNoise) {
          require(parameters.hasReachDpParams()) {
            "Reach DP params are required for a Reach-only TrusTee computation."
          }
        }
        TrusTeeReachParams(
          parameters.vidSamplingIntervalWidth.toDouble(),
          if (isNoNoise) null else parameters.reachDpParams,
          resultMinimumThresholds,
          parameters.noiseMechanism,
        )
      }
      TrusTeeDetails.Type.REACH_AND_FREQUENCY -> {
        if (!isNoNoise) {
          require(parameters.hasReachDpParams()) {
            "Reach DP params are required for a Reach-and-Frequency TrusTee computation."
          }
          require(parameters.hasFrequencyDpParams()) {
            "Frequency DP params are required for a Reach-and-Frequency TrusTee computation."
          }
        }
        TrusTeeReachAndFrequencyParams(
          parameters.maximumFrequency,
          parameters.vidSamplingIntervalWidth.toDouble(),
          if (isNoNoise) null else parameters.reachDpParams,
          if (isNoNoise) null else parameters.frequencyDpParams,
          resultMinimumThresholds,
          parameters.noiseMechanism,
        )
      }
      TrusTeeDetails.Type.TYPE_UNSPECIFIED,
      TrusTeeDetails.Type.UNRECOGNIZED ->
        throw IllegalArgumentException(
          "Unsupported or unspecified TrusTEE computation type in ComputationDetails: $type"
        )
    }
  }

  private suspend fun getRequisitionData(requisition: RequisitionMetadata): ByteString {
    return dataClients.readSingleRequisitionBlob(requisition)
      ?: throw PermanentErrorException("Requisition data not found for ${requisition.externalKey}")
  }

  private fun toIntArray(bytes: ByteArray): IntArray {
    require(bytes.size % 4 == 0) { "Input ByteArray size (${bytes.size}) must be a multiple of 4." }

    val intArray = IntArray(bytes.size / 4)
    val buffer = ByteBuffer.wrap(bytes)
    buffer.asIntBuffer().get(intArray)

    return intArray
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
  }
}
