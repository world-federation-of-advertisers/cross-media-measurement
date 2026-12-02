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

package org.wfanet.measurement.duchy.mill.trustee.v2

import com.google.protobuf.ByteString
import java.time.Clock
import java.time.Duration
import java.util.logging.Logger
import org.wfanet.measurement.api.v2alpha.EncryptedMessage
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.Measurement.Result.MultimeasurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients.PermanentErrorException
import org.wfanet.measurement.duchy.mill.Certificate
import org.wfanet.measurement.duchy.mill.MillBase
import org.wfanet.measurement.duchy.mill.trustee.TrusTeeRequisitionDecryptor
import org.wfanet.measurement.duchy.toProtocolStage
import org.wfanet.measurement.internal.duchy.ComputationDetails
import org.wfanet.measurement.internal.duchy.ComputationStatsGrpcKt
import org.wfanet.measurement.internal.duchy.ComputationToken
import org.wfanet.measurement.internal.duchy.ComputationTypeEnum.ComputationType
import org.wfanet.measurement.internal.duchy.RequisitionDetails
import org.wfanet.measurement.internal.duchy.RequisitionMetadata
import org.wfanet.measurement.internal.duchy.protocol.TrusTeeV2
import org.wfanet.measurement.internal.duchy.protocol.TrusTeeV2.Stage
import org.wfanet.measurement.system.v1alpha.ComputationLogEntriesGrpcKt
import org.wfanet.measurement.system.v1alpha.ComputationParticipantsGrpcKt.ComputationParticipantsCoroutineStub
import org.wfanet.measurement.system.v1alpha.ComputationsGrpcKt

/**
 * The Mill of the TrusTEE multimeasurement protocol.
 *
 * It reads the base vector of every fulfilled requisition, evaluates every query of the computation
 * over them with [MultimeasurementEvaluator], and sets the result on the Kingdom's `Computation` as
 * an unsigned, unencrypted `MultimeasurementResult`.
 *
 * @param requisitionDecryptor reads, and where encrypted decrypts, each requisition's vector
 * @param privacyParams the noise mechanism and thresholds fixed in the attested image
 * @param fallbackEventDescriptor the event descriptor to resolve population attributes against when
 *   a computation carries none, or `null` to fail such a computation
 * @param hashRankOrderCacheSize how many PopulationSpecs' VID hash rank orders are kept between
 *   computations, each of which holds an `Int` per VID
 */
class TrusTeeV2Mill(
  millId: String,
  duchyId: String,
  signingKey: SigningKeyHandle,
  consentSignalCert: Certificate,
  dataClients: ComputationDataClients,
  systemComputationParticipantsClient: ComputationParticipantsCoroutineStub,
  systemComputationsClient: ComputationsGrpcKt.ComputationsCoroutineStub,
  systemComputationLogEntriesClient: ComputationLogEntriesGrpcKt.ComputationLogEntriesCoroutineStub,
  computationStatsClient: ComputationStatsGrpcKt.ComputationStatsCoroutineStub,
  workLockDuration: Duration,
  private val requisitionDecryptor: TrusTeeRequisitionDecryptor,
  private val privacyParams: CellPrivacyParams,
  private val fallbackEventDescriptor: TrusTeeV2.EventDescriptor?,
  hashRankOrderCacheSize: Int = 1,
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
    computationType = ComputationType.TRUS_TEE_V2,
    workLockDuration = workLockDuration,
    requestChunkSizeBytes = requestChunkSizeBytes,
    maximumAttempts = maximumAttempts,
    clock = clock,
  ) {
  override val endingStage = Stage.COMPLETE.toProtocolStage()

  private val hashRankOrders = HashRankOrderCache(hashRankOrderCacheSize)

  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
  override suspend fun processComputationImpl(token: ComputationToken) {
    require(token.computationDetails.hasTrusTeeV2()) {
      "Only TrusTEE v2 computations are supported in this mill."
    }
    val stage: Stage = token.computationStage.trusTeeV2
    val updatedToken: ComputationToken =
      when (stage) {
        Stage.INITIALIZED -> initializationPhase(token)
        // TODO(world-federation-of-advertisers/cross-media-measurement#5082): Wire an approved
        //  in-TEE consumer for clipping diagnostics.
        Stage.COMPUTING -> computingPhase(token, onClippingCount = null)
        Stage.WAIT_TO_START,
        Stage.COMPLETE,
        Stage.STAGE_UNSPECIFIED,
        Stage.UNRECOGNIZED -> error("Unexpected stage $stage.")
      }

    val globalId = token.globalComputationId
    val updatedStage = updatedToken.computationStage.trusTeeV2
    logger.info("$globalId@$millId: Stage transitioned from $stage to $updatedStage")
  }

  private suspend fun initializationPhase(token: ComputationToken): ComputationToken {
    sendTrusTeeRequisitionParamsToKingdom(token)

    return dataClients.transitionComputationToStage(
      token,
      stage = Stage.WAIT_TO_START.toProtocolStage(),
    )
  }

  /**
   * Computes and sends the result. A consumer inside the TEE can receive the number of clipped
   * impressions after the completion call returns successfully. A lost reply can leave a committed
   * completion uncounted. Any in-memory aggregate resets on process restart.
   */
  internal suspend fun computingPhase(
    token: ComputationToken,
    onClippingCount: ((Long) -> Unit)?,
  ): ComputationToken {
    val details: TrusTeeV2.ComputationDetails = token.computationDetails.trusTeeV2
    val eventDescriptor: TrusTeeV2.EventDescriptor = resolveEventDescriptor(details)

    val vectors: List<BaseVector> = token.requisitionsList.map { readBaseVector(it) }
    val vectorsByIndex: List<BaseVector> = vectors.sortedBy { it.index }
    require(vectorsByIndex.map { it.index } == vectors.indices.toList()) {
      "Vector indexes ${vectors.map { it.index }} do not cover 0 until ${vectors.size} exactly once"
    }

    val attributes = SubpopulationAttributes.build(details.populationSpec, eventDescriptor)
    val subpopulations =
      HashRankSubpopulationIndex.build(
        hashRankOrders.get(details.populationSpec),
        attributes,
        details.vidSamplingInterval.start,
        details.vidSamplingInterval.width,
      )
    for (vector in vectorsByIndex) {
      require(vector.counts.size == subpopulations.vectorSize) {
        "Base vector ${vector.index} has ${vector.counts.size} positions, expected " +
          "${subpopulations.vectorSize} for the PopulationSpec and VID sampling interval"
      }
    }

    // TODO(world-federation-of-advertisers/cross-media-measurement#4532): Remove the slices of a
    //  DataProvider whose reported impression count, from the fulfillment details the Duchy
    //  records, is below min_users before the first pass. The slice test removes them regardless,
    //  so this only saves work.
    var computationClippedImpressions = 0L
    val multimeasurementResult: MultimeasurementResult =
      MultimeasurementEvaluator(
          queries = details.queriesList,
          dataProviders = vectorsByIndex.map { it.dataProvider },
          reportedImpressions = vectorsByIndex.map { it.reportedImpressions },
          subpopulations = subpopulations,
          vidSamplingIntervalWidth = details.vidSamplingInterval.width.toDouble(),
          privacyParams = privacyParams,
          measurementName = token.computationDetails.kingdomComputation.measurement,
          onImpressionsClipped =
            onClippingCount?.let { { count -> computationClippedImpressions += count } },
        )
        .evaluate(vectorsByIndex.map { it.counts })

    sendUnencryptedResultToKingdom(
      token,
      MeasurementKt.result { this.multimeasurementResult = multimeasurementResult },
    )

    val completed = completeComputation(token, ComputationDetails.CompletedReason.SUCCEEDED)
    onClippingCount?.invoke(computationClippedImpressions)
    return completed
  }

  /**
   * Returns the event descriptor of [details], or [fallbackEventDescriptor] if it carries none.
   *
   * @throws PermanentErrorException if neither is present
   */
  private fun resolveEventDescriptor(
    details: TrusTeeV2.ComputationDetails
  ): TrusTeeV2.EventDescriptor {
    if (details.eventDescriptor.eventMessageType.isNotEmpty()) {
      return details.eventDescriptor
    }
    return fallbackEventDescriptor
      ?: throw PermanentErrorException(
        "Computation has no event_descriptor and this Mill has no fallback event descriptor, so " +
          "population attributes cannot be resolved"
      )
  }

  /** Reads the base vector [requisition] was fulfilled with. */
  private suspend fun readBaseVector(requisition: RequisitionMetadata): BaseVector {
    val details: RequisitionDetails = requisition.details
    val requisitionId: String = requisition.externalKey.externalRequisitionId
    require(details.hasVectorIndex()) { "Requisition $requisitionId has no vector_index" }
    require(details.protocol.hasTrusTeeV2()) {
      "Requisition $requisitionId was not fulfilled for TrusTEE v2"
    }
    val protocol: RequisitionDetails.RequisitionProtocol.TrusTeeV2 = details.protocol.trusTeeV2
    require(protocol.dataProviderResourceId.isNotEmpty()) {
      "Requisition $requisitionId has no DataProvider"
    }
    val data: ByteString = readRequisitionData(requisition)
    return BaseVector(
      index = details.vectorIndex,
      dataProvider = protocol.dataProviderResourceId,
      counts = requisitionDecryptor.readFrequencyVector(protocol.trusTee, data),
      reportedImpressions = readReportedImpressions(protocol),
    )
  }

  /**
   * Returns the impressions the `DataProvider` reported in the fulfillment details of [protocol],
   * or `null` if it reported none.
   */
  private fun readReportedImpressions(
    protocol: RequisitionDetails.RequisitionProtocol.TrusTeeV2
  ): Long? {
    val details: FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails =
      when (protocol.detailsCase) {
        RequisitionDetails.RequisitionProtocol.TrusTeeV2.DetailsCase.FULFILLMENT_DETAILS ->
          FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails.parseFrom(
            protocol.fulfillmentDetails
          )
        RequisitionDetails.RequisitionProtocol.TrusTeeV2.DetailsCase
          .ENCRYPTED_FULFILLMENT_DETAILS -> {
          val message = EncryptedMessage.parseFrom(protocol.encryptedFulfillmentDetails)
          // The DataProvider binds the ciphertext to the message type as associated data.
          FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails.parseFrom(
            requisitionDecryptor.decrypt(
              protocol.trusTee,
              message.ciphertext,
              associatedData = message.typeUrl.toByteArray(Charsets.UTF_8),
            )
          )
        }
        RequisitionDetails.RequisitionProtocol.TrusTeeV2.DetailsCase.DETAILS_NOT_SET,
        null -> return null
      }
    return if (details.hasImpression()) details.impression.value else null
  }

  /**
   * A base vector of the computation.
   *
   * @property dataProvider resource ID of the `DataProvider` that fulfilled it
   * @property counts one unsigned count per position
   * @property reportedImpressions the impressions the `DataProvider` reported with it, if any
   */
  private class BaseVector(
    val index: Int,
    val dataProvider: String,
    val counts: ByteArray,
    val reportedImpressions: Long?,
  )

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
  }
}
