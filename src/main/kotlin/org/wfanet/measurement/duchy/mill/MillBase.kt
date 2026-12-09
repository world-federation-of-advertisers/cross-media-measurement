// Copyright 2020 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.duchy.mill

import com.google.protobuf.ByteString
import com.google.protobuf.util.Durations
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.serviceconfig.MethodConfigKt
import io.grpc.serviceconfig.methodConfig
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.StatusCode
import java.security.cert.X509Certificate
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.math.pow
import kotlin.random.Random
import kotlin.time.TimeSource
import kotlin.time.toJavaDuration
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onCompletion
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.onStart
import kotlinx.coroutines.time.delay
import kotlinx.coroutines.yield
import org.wfanet.measurement.api.Version
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.common.ExponentialBackoff
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.asBufferedFlow
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.grpc.ProtobufServiceConfig
import org.wfanet.measurement.common.logAndSuppressExceptionSuspend
import org.wfanet.measurement.common.protoTimestamp
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.telemetry.ReportTraceLogging
import org.wfanet.measurement.common.telemetry.ReportTracing
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoDuration
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.consent.client.duchy.encryptResult
import org.wfanet.measurement.consent.client.duchy.signResult
import org.wfanet.measurement.duchy.db.computation.BlobRef
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
import org.wfanet.measurement.duchy.db.computation.singleOutputBlobMetadata
import org.wfanet.measurement.duchy.name
import org.wfanet.measurement.duchy.number
import org.wfanet.measurement.duchy.toComputationStage
import org.wfanet.measurement.duchy.utils.ComputationResult
import org.wfanet.measurement.duchy.utils.toV2AlphaEncryptionPublicKey
import org.wfanet.measurement.internal.duchy.ComputationDetails.CompletedReason
import org.wfanet.measurement.internal.duchy.ComputationStage
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt.ComputationStatsCoroutineStub
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationTypeEnum.ComputationType
import org.wfanet.measurement.internal.duchy.CreateComputationStatRequest
import org.wfanet.measurement.internal.duchy.FinishComputationResponse
import org.wfanet.measurement.internal.duchy.GetComputationTokenResponse
import org.wfanet.measurement.internal.duchy.UpdateComputationDetailsRequest
import org.wfanet.measurement.internal.duchy.UpdateComputationDetailsResponse
import org.wfanet.measurement.internal.duchy.claimWorkRequest
import org.wfanet.measurement.internal.duchy.enqueueComputationRequest
import org.wfanet.measurement.internal.duchy.finishComputationRequest
import org.wfanet.measurement.internal.duchy.getComputationTokenRequest
import org.wfanet.measurement.system.v1alpha.AdvanceComputationRequest
import org.wfanet.measurement.system.v1alpha.ComputationControlGrpcKt.ComputationControlCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationKey
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationLogEntry
import org.wfanet.measurement.system.v1alpha.ComputationLogEntryKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipant
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKey
import org.wfanet.measurement.system.v1alpha.ComputationParticipantKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt
import org.wfanet.measurement.system.v1alpha.StageKey
import org.wfanet.measurement.system.v1alpha.computationLogEntry
import org.wfanet.measurement.system.v1alpha.createComputationLogEntryRequest
import org.wfanet.measurement.system.v1alpha.failComputationParticipantRequest
import org.wfanet.measurement.system.v1alpha.getComputationParticipantRequest
import org.wfanet.measurement.system.v1alpha.getComputationStageRequest
import org.wfanet.measurement.system.v1alpha.setComputationResultRequest
import org.wfanet.measurement.system.v1alpha.setParticipantRequisitionParamsRequest
import org.wfanet.measurement.system.v1alpha.stageAttempt

/**
 * A [MillBase] wrapping common functionalities of mills.
 *
 * @param millId The identifier of this mill, used to claim a work.
 * @param duchyId The identifier of this duchy who owns this mill.
 * @param signingKey handle to a signing private key for consent signaling.
 * @param consentSignalCert The [Certificate] used for consent signaling.
 * @param dataClients clients that have access to local computation storage, i.e., spanner table and
 *   blob store.
 * @param systemComputationParticipantsClient client of the kingdom's system
 *   ComputationParticipantsService.
 * @param systemComputationsClient client of the kingdom's system computationsService.
 * @param systemComputationLogEntriesClient client of the kingdom's system
 *   computationLogEntriesService.
 * @param computationStatsClient client of the duchy's internal ComputationStatsService.
 * @param computationType The [ComputationType] this mill is working on.
 * @param requestChunkSizeBytes The size of data chunk when sending result to other duchies.
 * @param maximumAttempts The maximum number of attempts on a computation at the same stage.
 * @param clock A clock
 * @param rpcRetryBackoff backoff for RPC retries
 * @param rpcMaxAttempts maximum number of attempts for an RPC
 */
abstract class MillBase(
  protected val millId: String,
  protected val duchyId: String,
  protected val signingKey: SigningKeyHandle,
  protected val consentSignalCert: Certificate,
  protected val dataClients: ComputationDataClients,
  protected val systemComputationParticipantsClient: ComputationParticipantsCoroutineStub,
  private val systemComputationsClient: ComputationsGrpcKt.ComputationsCoroutineStub,
  private val systemComputationLogEntriesClient: ComputationLogEntriesCoroutineStub,
  private val computationStatsClient: ComputationStatsCoroutineStub,
  protected val computationType: ComputationType,
  private val workLockDuration: Duration,
  private val requestChunkSizeBytes: Int,
  private val maximumAttempts: Int,
  private val clock: Clock,
  private val rpcRetryBackoff: ExponentialBackoff = ExponentialBackoff(),
  private val rpcMaxAttempts: Int = 3,
) {
  abstract val endingStage: ComputationStage

  protected val cryptoWallClockDurationHistogram: DoubleHistogram =
    Instrumentation.meter
      .histogramBuilder("$COMPUTATION_STAGE_NAMESPACE.crypto.time")
      .setDescription("Wall time spent in crypto operations for a computation stage")
      .setUnit("s")
      .build()

  protected val cryptoCpuDurationHistogram: DoubleHistogram =
    Instrumentation.meter
      .histogramBuilder("$COMPUTATION_STAGE_NAMESPACE.crypto.cpu.time")
      .setDescription("CPU time spent in crypto operations for a computation stage")
      .setUnit("s")
      .build()

  private val stageWallClockDurationHistogram: DoubleHistogram =
    Instrumentation.meter
      .histogramBuilder("$COMPUTATION_STAGE_NAMESPACE.time")
      .setDescription("Wall time for a computation stage")
      .setUnit("s")
      .build()

  protected val stageDataTransmissionDurationHistogram: DoubleHistogram =
    Instrumentation.meter
      .histogramBuilder("$COMPUTATION_STAGE_NAMESPACE.transmission.time")
      .setDescription("Wall time for data transmission")
      .setUnit("s")
      .build()

  /** Returns whether this Mill currently holds the lock on [token]. */
  private fun holdsLock(token: ComputationToken, now: Instant): Boolean {
    return token.lockOwner == millId && token.lockExpirationTime.toInstant() > now
  }

  /** Process a work item that has already been claimed. */
  suspend fun processClaimedWork(globalComputationId: String, version: Long) {
    val initialAttributes = reportTraceAttributes(globalComputationId)
    ReportTracing.traceSuspending("duchy.mill.process_computation", initialAttributes) {
      val token: ComputationToken =
        try {
          getLatestComputationToken(globalComputationId)
        } catch (e: CancellationException) {
          throw e
        } catch (e: Exception) {
          logReportTraceLifecycle(
            initialAttributes,
            outcome = "failed",
            errorType = ReportTraceAttributes.errorType(e),
            errorCode = ReportTraceAttributes.errorCode(e),
          )
          throw e
        }
      Span.current().setAllAttributes(token.reportTraceAttributes())
      val now = clock.instant()

      if (token.version != version) {
        val message = "Computation $globalComputationId version has changed since claimed"
        logger.warning(message)
        sendStatusUpdateToKingdom(globalComputationId, buildErrorLogEntry(token, message, now))
        recordStaleDelivery(token, "ComputationVersionChanged")
        return@traceSuspending
      }
      if (!holdsLock(token, now)) {
        val message = "Mill does not hold lock for Computation $globalComputationId"
        logger.warning(message)
        sendStatusUpdateToKingdom(globalComputationId, buildErrorLogEntry(token, message, now))
        recordStaleDelivery(token, "WorkLockNotHeld")
        return@traceSuspending
      }

      processComputationInTrace(token)
    }
  }

  private var computationsServerReady = false

  /**
   * Claim the next available work item and process it.
   *
   * @return whether a work item was claimed
   */
  suspend fun claimAndProcessWork(): Boolean {
    logger.fine("@Mill $millId: Polling available work...")

    val claimWorkRequest = claimWorkRequest {
      computationType = this@MillBase.computationType
      owner = millId
      lockDuration = workLockDuration.toProtoDuration()
      prioritizedStages += this@MillBase.computationType.prioritizedStages
    }
    val claimWorkResponse =
      try {
        dataClients.computationsClient.claimWork(claimWorkRequest)
      } catch (e: StatusException) {
        if (!computationsServerReady && e.status.code == Status.Code.UNAVAILABLE) {
          logger.info("Computations server not ready")
          return false
        }
        throw Exception("Error claiming work", e)
      }
    computationsServerReady = true

    if (!claimWorkResponse.hasToken()) {
      return false
    }

    val token: ComputationToken = claimWorkResponse.token
    logger.info {
      val globalComputationId = token.globalComputationId
      val stage = token.computationStage
      "Claimed work item for Computation $globalComputationId at stage $stage"
    }
    processComputation(token)
    return true
  }

  /** Process the computation according to its protocol and status. */
  private suspend fun processComputation(token: ComputationToken) =
    ReportTracing.traceSuspending(
      spanName = "duchy.mill.process_computation",
      attributes = token.reportTraceAttributes(),
    ) {
      processComputationInTrace(token)
    }

  /** Kingdom already terminated the computation; normal mill failure handling must not run. */
  protected class QueuedComputationTerminatedException(message: String) :
    IllegalStateException(message)

  /** Runs the mill's normal attempt policy with a stricter queue ownership check. */
  protected suspend fun processQueuedComputation(
    token: ComputationToken,
    allowNewVersion: Boolean = false,
    work: suspend () -> Unit,
  ) {
    ReportTracing.traceSuspending("duchy.mill.process_computation", token.reportTraceAttributes()) {
      val current = requireCurrentQueueClaim(token, allowNewVersion)
      processComputationInTrace(current, work)
    }
  }

  /** Returns the latest token if the original queue claim still owns the stage. */
  protected suspend fun requireCurrentQueueClaim(
    token: ComputationToken,
    allowNewVersion: Boolean = false,
  ): ComputationToken {
    currentCoroutineContext().ensureActive()
    val latest = getLatestComputationToken(token.globalComputationId)
    if (!isCurrentQueueClaim(token, latest, allowNewVersion)) {
      throw ComputationDataClients.TransientErrorException(
        "TrusTEE stage claim is no longer current"
      )
    }
    return latest
  }

  private fun isCurrentQueueClaim(
    token: ComputationToken,
    latest: ComputationToken,
    allowNewVersion: Boolean = false,
  ): Boolean {
    return latest.localComputationId == token.localComputationId &&
      latest.computationStage == token.computationStage &&
      (allowNewVersion || latest.version == token.version) &&
      latest.attempt == token.attempt &&
      holdsLock(latest, clock.instant())
  }

  private suspend fun processComputationInTrace(
    token: ComputationToken,
    queueWork: (suspend () -> Unit)? = null,
  ) {
    token.logReportTraceLifecycle(outcome = "started", errorType = null, errorCode = null)
    if (queueWork == null && token.attempt > 1 && recoverAcceptedResult(token)) {
      Span.current().setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
      token.logReportTraceLifecycle(outcome = "succeeded", errorType = null, errorCode = null)
      return
    }
    if (token.attempt > maximumAttempts) {
      val message = "Failing computation due to too many failed ComputationStageAttempts."
      Span.current()
        .setStatus(StatusCode.ERROR, message)
        .setAttribute(ReportTraceAttributes.OUTCOME, "permanent_failure")
        .setAttribute(ReportTraceAttributes.ERROR_TYPE, "AttemptsExhausted")
        .setAttribute(ReportTraceAttributes.ERROR_RETRYABLE, false)
      token.logReportTraceLifecycle(
        outcome = "permanent_failure",
        errorType = "AttemptsExhausted",
        errorCode = null,
        errorRetryable = false,
      )
      failComputation(token, message, queued = queueWork != null)
      return
    }

    val wallDurationLogger = wallDurationLogger()

    // Log the current mill memory usage before processing.
    logStageMetric(token, CURRENT_RUNTIME_MEMORY_MAXIMUM, Runtime.getRuntime().maxMemory())
    logStageMetric(token, CURRENT_RUNTIME_MEMORY_TOTAL, Runtime.getRuntime().totalMemory())
    logStageMetric(token, CURRENT_RUNTIME_MEMORY_FREE, Runtime.getRuntime().freeMemory())
    val stage = token.computationStage
    val globalId = token.globalComputationId
    logger.info("$globalId@$millId: Processing computation, stage $stage")

    try {
      if (queueWork == null) processComputationImpl(token) else queueWork()
      Span.current().setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
      token.logReportTraceLifecycle(outcome = "succeeded", errorType = null, errorCode = null)
    } catch (e: CancellationException) {
      throw e
    } catch (e: QueuedComputationTerminatedException) {
      throw e
    } catch (e: Exception) {
      val errorType = ReportTraceAttributes.errorType(e)
      val errorCode = ReportTraceAttributes.errorCode(e)
      Span.current()
        .setStatus(StatusCode.ERROR, e.message ?: "Unknown error")
        .setAttribute(ReportTraceAttributes.OUTCOME, "failed")
        .setAttribute(ReportTraceAttributes.ERROR_TYPE, errorType)
        .also { span ->
          if (errorCode != null) {
            span.setAttribute(ReportTraceAttributes.ERROR_CODE, errorCode)
          }
        }
        .recordException(e)
      token.logReportTraceLifecycle(
        outcome = "failed",
        errorType = errorType,
        errorCode = errorCode,
      )
      handleExceptions(token, e, queued = queueWork != null)
    }
    logger.info("$globalId@$millId: Processed computation ")

    wallDurationLogger.logStageDurationMetric(
      token,
      STAGE_WALL_CLOCK_DURATION,
      stageWallClockDurationHistogram,
    )
  }

  private fun ComputationToken.reportTraceAttributes(): Attributes {
    val builder =
      Attributes.builder()
        .putAll(reportTraceAttributes(globalComputationId))
        .put(ReportTraceAttributes.COMPUTATION_STAGE, computationStage.name)
        .put(ReportTraceAttributes.COMPUTATION_STAGE_ATTEMPT, attempt.toLong())
    if (computationDetails.kingdomComputation.measurement.isNotEmpty()) {
      builder.put(
        ReportTraceAttributes.MEASUREMENT_NAME,
        computationDetails.kingdomComputation.measurement,
      )
    }
    runCatching { MeasurementSpec.parseFrom(computationDetails.kingdomComputation.measurementSpec) }
      .getOrNull()
      ?.let { builder.putAll(ReportTraceAttributes.fromMeasurementSpec(it)) }
    return builder.build()
  }

  /** Logs report-safe lifecycle fields so an attempt remains observable without span export. */
  private fun ComputationToken.logReportTraceLifecycle(
    outcome: String,
    errorType: String?,
    errorCode: String?,
    errorRetryable: Boolean? = null,
  ) {
    logReportTraceLifecycle(reportTraceAttributes(), outcome, errorType, errorCode, errorRetryable)
  }

  private fun reportTraceAttributes(globalComputationId: String): Attributes {
    return Attributes.builder()
      .put(ReportTraceAttributes.COMPUTATION_NAME, ComputationKey(globalComputationId).toName())
      .put(ReportTraceAttributes.DUCHY_ID, duchyId)
      .put(ReportTraceAttributes.LIFECYCLE_STAGE, "duchy_stage_attempt")
      .build()
  }

  private fun logReportTraceLifecycle(
    attributes: Attributes,
    outcome: String,
    errorType: String?,
    errorCode: String?,
    errorRetryable: Boolean? = null,
  ) {
    val fields = buildList {
      for ((key, value) in attributes.asMap()) {
        add(key.key to value.toString())
      }
      add(ReportTraceAttributes.OUTCOME_STRING to outcome)
      add(ReportTraceAttributes.ERROR_TYPE_STRING to errorType)
      add(ReportTraceAttributes.ERROR_CODE_STRING to errorCode)
      add(ReportTraceAttributes.ERROR_RETRYABLE_STRING to errorRetryable?.toString())
    }
    ReportTraceLogging.log(logger, "duchy.mill.process_computation", *fields.toTypedArray())
  }

  private fun recordStaleDelivery(token: ComputationToken, errorType: String) {
    Span.current()
      .setAttribute(ReportTraceAttributes.OUTCOME, "stale_delivery")
      .setAttribute(ReportTraceAttributes.ERROR_TYPE, errorType)
    token.logReportTraceLifecycle(
      outcome = "stale_delivery",
      errorType = errorType,
      errorCode = null,
    )
  }

  private suspend fun handleExceptions(token: ComputationToken, e: Exception, queued: Boolean) {
    val globalId = token.globalComputationId
    val latestToken =
      try {
        getLatestComputationToken(globalId)
      } catch (tokenReadError: Exception) {
        token.recordFailureClassification(
          outcome = "failed_during_failure_handling",
          error = tokenReadError,
          retryable = null,
        )
        logger.log(Level.WARNING, tokenReadError) {
          "$globalId@$millId: Fail to get latest token during exception handling."
        }
        return
      }

    if (latestToken.computationStage == endingStage) {
      latestToken.recordFailureClassification(
        outcome = "failed_after_terminal",
        error = e,
        retryable = false,
      )
      logger.log(Level.WARNING, e) {
        "$globalId@$millId: Skip exception handling as computation has been terminated."
      }
      return
    }

    if (queued && !isCurrentQueueClaim(token, latestToken)) {
      return
    }

    if (latestToken.attempt > maximumAttempts) {
      latestToken.recordFailureClassification(
        outcome = "permanent_failure",
        error = e,
        retryable = false,
      )
      failComputation(
        latestToken,
        message = "Failing computation due to too many failed attempts. Last message: ${e.message}",
        cause = e,
      )
      return
    }

    when (e) {
      is ComputationDataClients.TransientErrorException -> {
        latestToken.recordFailureClassification(
          outcome = "retryable_failure",
          error = e,
          retryable = true,
        )
        logger.log(Level.WARNING, e) { "$globalId@$millId: TRANSIENT error" }
        sendStatusUpdateToKingdom(
          globalId,
          buildErrorLogEntry(
            latestToken,
            "Transient error processing Computation $globalId at attempt ${latestToken.attempt} of " +
              "stage ${latestToken.computationStage}: ${e.message}",
          ),
        )
        // Enqueue the computation again for future retry
        if (queued) requireCurrentQueueClaim(latestToken)
        enqueueComputation(latestToken)
      }
      is StatusException -> {
        latestToken.recordFailureClassification(
          outcome = "failed_during_failure_handling",
          error = e,
          retryable = null,
        )
        throw IllegalStateException("Programming bug: uncaught gRPC error", e)
      }
      else -> {
        // Treat any other exception type as a permanent computation error.
        latestToken.recordFailureClassification(
          outcome = "permanent_failure",
          error = e,
          retryable = false,
        )
        failComputation(latestToken, cause = e, queued = queued)
      }
    }
  }

  private fun ComputationToken.recordFailureClassification(
    outcome: String,
    error: Exception,
    retryable: Boolean?,
  ) {
    val errorType = ReportTraceAttributes.errorType(error)
    val errorCode = ReportTraceAttributes.errorCode(error)
    Span.current()
      .setAllAttributes(reportTraceAttributes())
      .setAttribute(ReportTraceAttributes.OUTCOME, outcome)
      .also { span ->
        if (retryable != null) {
          span.setAttribute(ReportTraceAttributes.ERROR_RETRYABLE, retryable)
        }
      }
    logReportTraceLifecycle(outcome, errorType, errorCode, retryable)
  }

  /**
   * Updates the [ComputationParticipant] at the Kingdom.
   *
   * @param token current [ComputationToken]
   * @param callKingdom function which calls the Kingdom to update the [ComputationParticipant],
   *   bubbling up [StatusException]. This function may be called multiple times.
   * @return the return value from [callKingdom]
   */
  protected suspend fun updateComputationParticipant(
    token: ComputationToken,
    callKingdom: suspend (participant: ComputationParticipant) -> Unit,
  ) {
    val participantKey = ComputationParticipantKey(token.globalComputationId, duchyId)

    var attempt = 1
    suspend fun prepareRetry(message: String, cause: StatusException) {
      if (attempt >= rpcMaxAttempts) {
        throw ComputationDataClients.PermanentErrorException(message, cause)
      }

      when (cause.status.code) {
        Status.Code.UNAVAILABLE,
        Status.Code.DEADLINE_EXCEEDED,
        Status.Code.ABORTED -> {
          delay(rpcRetryBackoff.durationForAttempt(attempt))
          attempt++
        }
        else -> throw ComputationDataClients.PermanentErrorException(message, cause)
      }
    }
    while (true) {
      yield()
      val participant: ComputationParticipant =
        try {
          systemComputationParticipantsClient.getComputationParticipant(
            getComputationParticipantRequest { name = participantKey.toName() }
          )
        } catch (e: StatusException) {
          prepareRetry("Error getting ComputationParticipant from Kingdom", e)
          continue
        }

      try {
        return callKingdom(participant)
      } catch (e: StatusException) {
        prepareRetry("Error updating ComputationParticipant", e)
        continue
      }
    }
  }

  protected suspend fun sendRequisitionParamsToKingdom(
    token: ComputationToken,
    requisitionParams: ComputationParticipant.RequisitionParams,
  ) {
    updateComputationParticipant(token) { participant ->
      if (participant.hasRequisitionParams()) {
        logger.warning {
          val globalComputationId = token.globalComputationId
          "Skipping SetParticipantRequisitionParams for $globalComputationId: params already set"
        }
        return@updateComputationParticipant
      }

      systemComputationParticipantsClient.setParticipantRequisitionParams(
        setParticipantRequisitionParamsRequest {
          name = participant.name
          etag = participant.etag
          this.requisitionParams = requisitionParams
        }
      )
    }
  }

  /**
   * Sends request to the kingdom's system ComputationParticipantsService to fail the computation.
   */
  private suspend fun failComputationAtKingdom(
    token: ComputationToken,
    errorMessage: String,
    queued: Boolean,
  ): Boolean {
    val timestamp = clock.protoTimestamp()
    val failure =
      ComputationParticipantKt.failure {
        participantChildReferenceId = millId
        this.errorMessage = errorMessage
        errorTime = timestamp
        stageAttempt = stageAttempt {
          stage = token.computationStage.number
          stageName = token.computationStage.name
          stageStartTime = timestamp
          attemptNumber = token.attempt.toLong()
        }
      }

    var failureRejected = false
    updateComputationParticipant(token) { participant ->
      if (participant.state == ComputationParticipant.State.FAILED) {
        return@updateComputationParticipant
      }

      val request = failComputationParticipantRequest {
        name = participant.name
        etag = participant.etag
        this.failure = failure
      }
      try {
        systemComputationParticipantsClient.failComputationParticipant(request)
      } catch (e: StatusException) {
        when (e.status.code) {
          Status.Code.FAILED_PRECONDITION -> {
            // A queued result from a prior attempt may have committed after our latest read.
            if (queued) throw e
            failureRejected = true
            logger.log(Level.WARNING, e) { "Error failing computation at Kingdom" }
          }
          else -> throw e // Let retry logic handle this.
        }
      }
    }
    return failureRejected
  }

  private suspend fun failComputation(
    token: ComputationToken,
    message: String? = null,
    cause: Throwable? = null,
    queued: Boolean = false,
  ) {
    val errorMessage: String = message ?: cause?.message.orEmpty()
    val logMessageSupplier = {
      "${token.globalComputationId}@$millId: Failing Computation. $errorMessage"
    }
    if (cause == null) {
      logger.log(Level.SEVERE, logMessageSupplier)
    } else {
      logger.log(Level.SEVERE, cause, logMessageSupplier)
    }
    if (queued) requireCurrentQueueClaim(token)
    val failureRejected = failComputationAtKingdom(token, errorMessage, queued)
    if (failureRejected && recoverAcceptedResult(token)) return
    if (queued) requireCurrentQueueClaim(token)
    completeComputation(token, CompletedReason.FAILED)
  }

  /** Reconciles a previously accepted result before retrying a polling attempt. */
  protected open suspend fun recoverAcceptedResult(token: ComputationToken): Boolean = false

  /** Actual implementation of processComputation(). */
  protected abstract suspend fun processComputationImpl(token: ComputationToken)

  /** Sends status update to the Kingdom's ComputationLogEntriesService. */
  private suspend fun sendStatusUpdateToKingdom(
    globalComputationId: String,
    logEntry: ComputationLogEntry,
  ) {
    try {
      systemComputationLogEntriesClient.createComputationLogEntry(
        createComputationLogEntryRequest {
          parent = ComputationParticipantKey(globalComputationId, duchyId).toName()
          computationLogEntry = logEntry
        }
      )
    } catch (e: StatusException) {
      logger.log(Level.WARNING, e) { "Failed to update status change to the kingdom." }
    }
  }

  /** Send encrypted result of Computation to the Kingdom. */
  protected suspend fun sendResultToKingdom(
    token: ComputationToken,
    computationResult: ComputationResult,
  ) {
    val kingdomComputation = token.computationDetails.kingdomComputation
    val serializedPublicApiEncryptionPublicKey: ByteString
    val publicApiVersion = Version.fromString(kingdomComputation.publicApiVersion)
    val encryptedResultCiphertext: ByteString =
      when (publicApiVersion) {
        Version.V2_ALPHA -> {
          val signedResult = signResult(computationResult.toV2AlphaMeasurementResult(), signingKey)
          val publicApiEncryptionPublicKey =
            kingdomComputation.measurementPublicKey.toV2AlphaEncryptionPublicKey()
          serializedPublicApiEncryptionPublicKey = publicApiEncryptionPublicKey.toByteString()
          encryptResult(signedResult, publicApiEncryptionPublicKey).ciphertext
        }
      }
    sendResultToKingdom(
      globalId = token.globalComputationId,
      certificate = consentSignalCert,
      resultPublicKey = serializedPublicApiEncryptionPublicKey,
      encryptedResult = encryptedResultCiphertext,
      publicApiVersion = publicApiVersion,
    )
  }

  /** Sends measurement result to the kingdom's system computationsService. */
  private suspend fun sendResultToKingdom(
    globalId: String,
    certificate: Certificate,
    resultPublicKey: ByteString,
    encryptedResult: ByteString,
    publicApiVersion: Version,
  ) {
    val request = setComputationResultRequest {
      name = ComputationKey(globalId).toName()
      aggregatorCertificate = certificate.name
      this.resultPublicKey = resultPublicKey
      this.encryptedResult = encryptedResult
      this.publicApiVersion = publicApiVersion.string
    }
    try {
      systemComputationsClient.setComputationResult(request)
    } catch (e: StatusException) {
      val message = "Error sending result to Kingdom"
      throw when (e.status.code) {
        Status.Code.UNAVAILABLE,
        Status.Code.DEADLINE_EXCEEDED,
        Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
        else -> ComputationDataClients.PermanentErrorException(message, e)
      }
    }
  }

  /** Writes stage metric to the [Logger] and also sends to the ComputationStatsService. */
  private suspend fun logStageMetric(
    token: ComputationToken,
    metricName: String,
    metricValue: Long,
  ) {
    logger.info(
      "@Mill $millId, ${token.globalComputationId}/${token.computationStage.name}/$metricName:" +
        " $metricValue"
    )
    sendComputationStats(token, metricName, metricValue)
  }

  /**
   * Writes stage duration metric to the [Logger], records the metric in a histogram, and also sends
   * to the ComputationStatsService.
   */
  protected suspend fun logStageDurationMetric(
    token: ComputationToken,
    metricName: String,
    metricValue: Duration,
    histogram: DoubleHistogram,
  ) {
    histogram.record(
      metricValue.toMillis() / 1000.0,
      Attributes.of(
        COMPUTATION_TYPE_ATTRIBUTE_KEY,
        computationType.name,
        COMPUTATION_STAGE_ATTRIBUTE_KEY,
        token.computationStage.name,
      ),
    )
    logger.info(
      "@Mill $millId, ${token.globalComputationId}/${token.computationStage.name}/$metricName:" +
        " ${metricValue.toHumanFriendlyDuration()}"
    )
    sendComputationStats(token, metricName, metricValue.toMillis())
  }

  /** Sends state metric to the ComputationStatsService. */
  private suspend fun sendComputationStats(
    token: ComputationToken,
    metricName: String,
    metricValue: Long,
  ) {
    logAndSuppressExceptionSuspend {
      computationStatsClient.createComputationStat(
        CreateComputationStatRequest.newBuilder()
          .setLocalComputationId(token.localComputationId)
          .setAttempt(token.attempt)
          .setComputationStage(token.computationStage)
          .setMetricName(metricName)
          .setMetricValue(metricValue)
          .build()
      )
    }
  }

  private fun buildErrorLogEntry(
    token: ComputationToken,
    message: String,
    now: Instant = clock.instant(),
  ) = computationLogEntry {
    participantChildReferenceId = millId
    logMessage = message
    stageAttempt = stageAttempt {
      stage = token.computationStage.number
      stageName = token.computationStage.name
      stageStartTime = now.toProtoTime()
      attemptNumber = token.attempt.toLong()
    }
    errorDetails =
      ComputationLogEntryKt.errorDetails {
        type = ComputationLogEntry.ErrorDetails.Type.TRANSIENT
        errorTime = now.toProtoTime()
      }
  }

  /** Adds a logging hook to the flow to log the total number of bytes sent out in the rpc. */
  protected fun addLoggingHook(token: ComputationToken, bytes: Flow<ByteString>): Flow<ByteString> {
    var numOfBytes = 0L
    return bytes
      .onEach { numOfBytes += it.size() }
      .onCompletion { logStageMetric(token, BYTES_OF_DATA_IN_RPC, numOfBytes) }
  }

  /** Sends an AdvanceComputationRequest to the target duchy. */
  protected suspend fun sendAdvanceComputationRequest(
    header: AdvanceComputationRequest.Header,
    content: Flow<ByteString>,
    stub: ComputationControlCoroutineStub,
  ) {
    val requestFlow =
      content
        .asBufferedFlow(requestChunkSizeBytes)
        .map {
          AdvanceComputationRequest.newBuilder().apply { bodyChunkBuilder.partialData = it }.build()
        }
        .onStart { emit(AdvanceComputationRequest.newBuilder().setHeader(header).build()) }
    try {
      stub.advanceComputation(requestFlow)
    } catch (e: StatusException) {
      val message = "Error advancing computation at other Duchy"
      throw when (e.status.code) {
        Status.Code.UNAVAILABLE,
        // The mill will check the ComputationToken Stage in the target duchy before sending the
        // request, so it is safe to retry DEADLINE_EXCEEDED cases.
        Status.Code.DEADLINE_EXCEEDED,
        Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
        else -> ComputationDataClients.PermanentErrorException(message, e)
      }
    }
  }

  /**
   * Fetches the cached result if available, otherwise compute the new result by executing [block].
   *
   * @param block function which computes a new result using cryptographic operations
   */
  protected suspend fun existingOutputOr(
    token: ComputationToken,
    block: suspend () -> ByteString,
  ): EncryptedComputationResult {
    if (token.singleOutputBlobMetadata().path.isNotEmpty()) {
      // Reuse cached result if it exists
      return EncryptedComputationResult(
        checkNotNull(dataClients.readSingleOutputBlob(token)),
        token,
      )
    }
    val wallDurationLogger = wallDurationLogger()
    val result = block()
    wallDurationLogger.logStageDurationMetric(
      token,
      CRYPTO_WALL_CLOCK_DURATION,
      cryptoWallClockDurationHistogram,
    )
    return EncryptedComputationResult(
      flowOf(result),
      dataClients.writeSingleOutputBlob(token, result),
    )
  }

  /**
   * Always execute the block [block]. However, if the token contains a cached result (from previous
   * run), return the cached result instead of the result of the current run.
   */
  protected suspend fun existingOutputAnd(
    token: ComputationToken,
    block: suspend () -> ByteString,
  ): EncryptedComputationResult {
    val wallDurationLogger = wallDurationLogger()
    val result = block()
    wallDurationLogger.logStageDurationMetric(
      token,
      CRYPTO_WALL_CLOCK_DURATION,
      cryptoWallClockDurationHistogram,
    )
    // Reuse cached result if it exists even though the block has been rerun.
    if (token.singleOutputBlobMetadata().path.isNotEmpty()) {
      return EncryptedComputationResult(
        checkNotNull(dataClients.readSingleOutputBlob(token)),
        token,
      )
    }
    return EncryptedComputationResult(
      flowOf(result),
      dataClients.writeSingleOutputBlob(token, result),
    )
  }

  /** Reads all input blobs and combines all the bytes together. */
  protected suspend fun readAndCombineAllInputBlobs(
    token: ComputationToken,
    count: Int,
  ): ByteString {
    val blobMap: Map<BlobRef, ByteString> = dataClients.readInputBlobs(token)
    if (blobMap.size != count) {
      throw ComputationDataClients.PermanentErrorException(
        "Unexpected number of input blobs. expected $count, actual ${blobMap.size}."
      )
    }
    return blobMap.values.flatten()
  }

  /** Completes a computation and records the [CompletedReason] */
  protected suspend fun completeComputation(
    token: ComputationToken,
    reason: CompletedReason,
  ): ComputationToken {
    val response: FinishComputationResponse =
      try {
        dataClients.computationsClient.finishComputation(
          finishComputationRequest {
            this.token = token
            endingComputationStage = endingStage
            this.reason = reason
          }
        )
      } catch (e: StatusException) {
        val message = "Error finishing computation"
        throw when (e.status.code) {
          Status.Code.UNAVAILABLE,
          Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
          else -> ComputationDataClients.PermanentErrorException(message, e)
        }
      }
    return response.token
  }

  /** Gets the latest [ComputationToken] for computation with [globalId]. */
  private suspend fun getLatestComputationToken(globalId: String): ComputationToken {
    val response: GetComputationTokenResponse =
      try {
        dataClients.computationsClient.getComputationToken(
          getComputationTokenRequest { globalComputationId = globalId }
        )
      } catch (e: StatusException) {
        val message = "Error retrieving computation token"
        throw when (e.status.code) {
          Status.Code.UNAVAILABLE,
          Status.Code.DEADLINE_EXCEEDED,
          Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
          else -> ComputationDataClients.PermanentErrorException(message, e)
        }
      }

    return response.token
  }

  /** Enqueue a computation with a delay. */
  private suspend fun enqueueComputation(token: ComputationToken) {
    require(token.computationStage != endingStage) {
      "Computation with ending stage cannot be enqueued."
    }
    // Exponential backoff
    val baseDelay = minOf(600.0, (2.0.pow(token.attempt))).toInt()
    // A random delay in the range of [baseDelay, 2*baseDelay]
    val delaySecond = baseDelay + Random.nextInt(baseDelay + 1)

    try {
      dataClients.computationsClient.enqueueComputation(
        enqueueComputationRequest {
          this.token = token
          this.delaySecond = delaySecond
          this.expectedOwner = millId
        }
      )
    } catch (e: StatusException) {
      val message = "Error enqueuing computation"
      throw when (e.status.code) {
        Status.Code.UNAVAILABLE,
        Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
        else -> ComputationDataClients.PermanentErrorException(message, e)
      }
    }
  }

  protected suspend fun updateComputationDetails(
    request: UpdateComputationDetailsRequest
  ): ComputationToken {
    val response: UpdateComputationDetailsResponse =
      try {
        dataClients.computationsClient.updateComputationDetails(request)
      } catch (e: StatusException) {
        val message = "Error updating computation details"
        throw when (e.status.code) {
          Status.Code.UNAVAILABLE,
          // The mill will get the latest ComputationToken before attempting to update the details.
          // Updating only succeeds with the latest Computation version, so DEADLINE_EXCEEDED is
          // safe to retry.
          Status.Code.DEADLINE_EXCEEDED,
          Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
          else -> ComputationDataClients.PermanentErrorException(message, e)
        }
      }

    return response.token
  }

  protected suspend fun getComputationStageInOtherDuchy(
    globalComputationId: String,
    otherDuchyId: String,
    stub: ComputationControlCoroutineStub,
  ): ComputationStage {
    val systemStage =
      try {
        stub.getComputationStage(
          getComputationStageRequest { name = StageKey(globalComputationId, otherDuchyId).toName() }
        )
      } catch (e: StatusException) {
        val message = "Error getting computation stage from other duchy."
        throw when (e.status.code) {
          Status.Code.UNAVAILABLE,
          Status.Code.DEADLINE_EXCEEDED,
          Status.Code.ABORTED -> ComputationDataClients.TransientErrorException(message, e)
          else -> ComputationDataClients.PermanentErrorException(message, e)
        }
      }

    return systemStage.toComputationStage()
  }

  private inner class WallDurationLogger {
    private val timeMark = TimeSource.Monotonic.markNow()

    suspend fun logStageDurationMetric(
      token: ComputationToken,
      metricName: String,
      histogram: DoubleHistogram,
    ) {
      val time: Duration = timeMark.elapsedNow().toJavaDuration()
      logStageDurationMetric(token, metricName, time, histogram)
    }
  }

  private fun wallDurationLogger(): WallDurationLogger = WallDurationLogger()

  /** Executes the block and records the wall clock duration. */
  protected suspend fun <T> logWallClockDuration(
    token: ComputationToken,
    metricName: String,
    histogram: DoubleHistogram,
    block: suspend () -> T,
  ): T {
    val durationLogger = wallDurationLogger()

    val result = block()
    durationLogger.logStageDurationMetric(token, metricName, histogram)
    return result
  }

  companion object {
    private const val COMPUTATION_NAMESPACE = "${Instrumentation.ROOT_NAMESPACE}.computation"
    private const val COMPUTATION_STAGE_NAMESPACE = "$COMPUTATION_NAMESPACE.stage"
    private val COMPUTATION_TYPE_ATTRIBUTE_KEY =
      AttributeKey.stringKey("$COMPUTATION_NAMESPACE.type")
    private val COMPUTATION_STAGE_ATTRIBUTE_KEY =
      AttributeKey.stringKey("$COMPUTATION_NAMESPACE.stage")

    val SERVICE_CONFIG =
      ProtobufServiceConfig.DEFAULT.copy {
        // Allow custom retry logic for updating ComputationParticipant.
        methodConfig += methodConfig {
          name +=
            MethodConfigKt.name {
              service = ComputationParticipantsGrpcKt.SERVICE_NAME
              method =
                ComputationParticipantsGrpcKt.confirmComputationParticipantMethod.bareMethodName!!
            }
          name +=
            MethodConfigKt.name {
              service = ComputationParticipantsGrpcKt.SERVICE_NAME
              method =
                ComputationParticipantsGrpcKt.failComputationParticipantMethod.bareMethodName!!
            }
          name +=
            MethodConfigKt.name {
              service = ComputationParticipantsGrpcKt.SERVICE_NAME
              method =
                ComputationParticipantsGrpcKt.setParticipantRequisitionParamsMethod.bareMethodName!!
            }
          timeout = Durations.fromSeconds(30)
        }
      }

    private val logger: Logger = Logger.getLogger(this::class.java.name)
  }
}

const val CRYPTO_CPU_DURATION = "crypto_cpu_duration_ms"
const val CRYPTO_WALL_CLOCK_DURATION = "crypto_wall_clock_duration_ms"
const val STAGE_WALL_CLOCK_DURATION = "stage_wall_clock_duration_ms"
const val DATA_TRANSMISSION_RPC_WALL_CLOCK_DURATION = "data_transmission_rpc_wall_clock_duration_ms"
const val BYTES_OF_DATA_IN_RPC = "bytes_of_data_in_rpc"
const val CURRENT_RUNTIME_MEMORY_MAXIMUM = "current_runtime_memory_maximum"
const val CURRENT_RUNTIME_MEMORY_TOTAL = "current_runtime_memory_total"
const val CURRENT_RUNTIME_MEMORY_FREE = "current_runtime_memory_free"

data class EncryptedComputationResult(val bytes: Flow<ByteString>, val token: ComputationToken)

data class Certificate(
  // The public API name of this certificate.
  val name: String,
  // The value of the certificate.
  val value: X509Certificate,
)

/** Converts a milliseconds to a human friendly string. */
fun Duration.toHumanFriendlyDuration(): String {
  val hours = toHours()
  val minutes = toMinutesPart()
  val seconds = toSecondsPart()
  val millis = toMillisPart()
  val hoursString = if (hours == 0L) "" else "$hours hours "
  val minutesString = if (minutes == 0) "" else "$minutes minutes "
  val secondsString = if (seconds == 0) "" else "$seconds seconds "
  val millisString = if (millis == 0) "" else "$millis milliseconds"
  return "$hoursString$minutesString$secondsString$millisString"
}
