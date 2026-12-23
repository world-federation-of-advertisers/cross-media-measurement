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

import com.google.protobuf.Descriptors
import java.io.InputStream
import java.time.Clock
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.logging.Logger
import org.wfanet.measurement.api.v2alpha.CustomDirectMethodology
import org.wfanet.measurement.api.v2alpha.FulfillRequisitionRequest
import org.wfanet.measurement.api.v2alpha.Measurement.Result.Impression
import org.wfanet.measurement.api.v2alpha.Measurement.Result.MultimeasurementResult
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.computation.DeterministicTruncatedLaplaceParams
import org.wfanet.measurement.duchy.db.computation.ComputationDataClients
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
import org.wfanet.measurement.storage.Store.Blob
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
 * @param eventMessageDescriptor the event message type that population attributes are written
 *   against
 * @param hashRankOrderCacheMaxVids the most VIDs, summed over PopulationSpecs, whose hash rank
 *   orders are kept between computations, each holding an `Int` per VID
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
  private val eventMessageDescriptor: Descriptors.Descriptor,
  hashRankOrderCacheMaxVids: Long = DEFAULT_HASH_RANK_ORDER_CACHE_MAX_VIDS,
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

  private val hashRankOrders = HashRankOrderCache(hashRankOrderCacheMaxVids)

  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
  override suspend fun processComputationImpl(token: ComputationToken) {
    require(token.computationDetails.hasTrusTeeV2()) {
      "Only TrusTEE v2 computations are supported in this mill."
    }
    val stage: Stage = token.computationStage.trusTeeV2
    val updatedToken: ComputationToken =
      when (stage) {
        Stage.INITIALIZED -> initializationPhase(token)
        Stage.COMPUTING -> computingPhase(token)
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

  private suspend fun computingPhase(token: ComputationToken): ComputationToken {
    val details: TrusTeeV2.ComputationDetails = token.computationDetails.trusTeeV2

    val vectors: List<BaseVector> = token.requisitionsList.map { readBaseVector(it) }
    val vectorsByIndex: List<BaseVector> = vectors.sortedBy { it.index }
    require(vectorsByIndex.map { it.index } == vectors.indices.toList()) {
      "Vector indexes ${vectors.map { it.index }} do not cover 0 until ${vectors.size} exactly once"
    }

    val attributes = SubpopulationAttributes.build(details.populationSpec, eventMessageDescriptor)
    val subpopulations =
      HashRankSubpopulationIndex.build(
        hashRankOrders.get(details.populationSpec),
        attributes,
        details.vidSamplingInterval.start,
        details.vidSamplingInterval.width,
      )
    val logPrefix = "${token.globalComputationId}@$millId"
    logger.info {
      "$logPrefix: Evaluating ${details.queriesCount} queries over ${vectorsByIndex.size} " +
        "vectors of ${subpopulations.vectorSize} positions"
    }
    // TODO(world-federation-of-advertisers/cross-media-measurement#4532): Remove the slices of a
    //  DataProvider whose reported impression count, from the fulfillment details the Duchy
    //  records, is below min_users before the first pass. The slice test removes them regardless,
    //  so this only saves work.
    val multimeasurementResult: MultimeasurementResult =
      StreamingVectorSource(vectorsByIndex.map { it.source }, subpopulations.vectorSize, logPrefix)
        .use { vectorSource ->
          MultimeasurementEvaluator(
              queries = details.queriesList,
              dataProviders = vectorsByIndex.map { it.dataProvider },
              reportedImpressions = vectorsByIndex.map { it.reportedImpressions },
              subpopulations = subpopulations,
              privacyParams = privacyParams,
            )
            .evaluate(vectorSource)
        }

    val completedReason: ComputationDetails.CompletedReason =
      sendUnencryptedResultToKingdom(
        token,
        MeasurementKt.result { this.multimeasurementResult = multimeasurementResult },
      )

    return completeComputation(token, completedReason)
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
    // TODO(world-federation-of-advertisers/cross-media-measurement#2624): Check the fulfillment's
    //  population fingerprint against the Population the Kingdom pinned, since a vector over the
    //  wrong VID ranges can still have the right length.
    val blob: Blob = getRequisitionBlob(requisition)
    return BaseVector(
      index = details.vectorIndex,
      dataProvider = protocol.dataProviderResourceId,
      // Each pass reads the blob from storage again rather than holding it.
      source =
        requisitionDecryptor.openFrequencyVector(protocol.trusTee) {
          ByteStringFlowInputStream(blob.read())
        },
      reportedImpressions = readReportedImpressions(protocol),
    )
  }

  /**
   * Returns the impression count the `DataProvider` reported in the fulfillment details of
   * [protocol], or `null` if it reported none.
   *
   * @throws IllegalArgumentException if the count's variance cannot be derived
   */
  private fun readReportedImpressions(
    protocol: RequisitionDetails.RequisitionProtocol.TrusTeeV2
  ): MultimeasurementEvaluator.ReportedImpressions? {
    val details: FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails =
      when (protocol.detailsCase) {
        RequisitionDetails.RequisitionProtocol.TrusTeeV2.DetailsCase.FULFILLMENT_DETAILS ->
          FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails.parseFrom(
            protocol.fulfillmentDetails
          )
        RequisitionDetails.RequisitionProtocol.TrusTeeV2.DetailsCase
          .ENCRYPTED_FULFILLMENT_DETAILS -> {
          val encrypted = protocol.encryptedFulfillmentDetails
          // The DataProvider binds the ciphertext to the message type as associated data.
          FulfillRequisitionRequest.Header.TrusTeeV2.FulfillmentDetails.parseFrom(
            requisitionDecryptor.decrypt(
              protocol.trusTee,
              encrypted.ciphertext,
              associatedData = encrypted.typeUrl.toByteArray(Charsets.UTF_8),
            )
          )
        }
        RequisitionDetails.RequisitionProtocol.TrusTeeV2.DetailsCase.DETAILS_NOT_SET,
        null -> return null
      }
    return if (details.hasImpression()) reportedImpressions(details.impression) else null
  }

  /**
   * Returns [impression] with its variance: zero for an exact count, and for a noised count either
   * the variance it carries, whatever its noise mechanism, or for truncated-Laplace noise that of a
   * draw at its per-user clip.
   *
   * @throws IllegalArgumentException if [impression] has no noise mechanism or its variance cannot
   *   be derived
   */
  private fun reportedImpressions(
    impression: Impression
  ): MultimeasurementEvaluator.ReportedImpressions {
    val variance: Double =
      when (impression.noiseMechanism) {
        ProtocolConfig.NoiseMechanism.NONE -> 0.0
        ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE,
        ProtocolConfig.NoiseMechanism.GEOMETRIC,
        ProtocolConfig.NoiseMechanism.DISCRETE_GAUSSIAN,
        ProtocolConfig.NoiseMechanism.CONTINUOUS_LAPLACE,
        ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN -> noiseVariance(impression)
        ProtocolConfig.NoiseMechanism.NOISE_MECHANISM_UNSPECIFIED,
        ProtocolConfig.NoiseMechanism.UNRECOGNIZED ->
          throw IllegalArgumentException(
            "Unsupported reported impression noise mechanism ${impression.noiseMechanism}"
          )
      }
    return MultimeasurementEvaluator.ReportedImpressions(impression.value, variance)
  }

  /**
   * Returns the variance of the noise on [impression]: the scalar variance it carries, or, for
   * truncated-Laplace noise, that of a draw at its per-user clip.
   */
  private fun noiseVariance(impression: Impression): Double =
    when (impression.methodologyCase) {
      Impression.MethodologyCase.CUSTOM_DIRECT_METHODOLOGY -> {
        val variance: CustomDirectMethodology.Variance = impression.customDirectMethodology.variance
        require(variance.typeCase == CustomDirectMethodology.Variance.TypeCase.SCALAR) {
          "Reported impressions must carry a scalar variance"
        }
        variance.scalar
      }
      Impression.MethodologyCase.DETERMINISTIC_COUNT -> {
        // Only the truncated-Laplace variance is derived from the clip here.
        require(
          impression.noiseMechanism == ProtocolConfig.NoiseMechanism.DETERMINISTIC_TRUNCATED_LAPLACE
        ) {
          "Reported impressions with ${impression.noiseMechanism} noise must carry their variance"
        }
        val clip: Int = impression.deterministicCount.customMaximumFrequencyPerUser
        require(clip > 0) { "Noised reported impressions must carry their per-user clip" }
        DeterministicTruncatedLaplaceParams.variance(clip.toDouble())
      }
      Impression.MethodologyCase.METHODOLOGY_NOT_SET,
      null -> throw IllegalArgumentException("Noised reported impressions must carry a methodology")
    }

  /**
   * A base vector of the computation.
   *
   * @property dataProvider resource ID of the `DataProvider` that fulfilled it
   * @property source the vector, one unsigned count per position
   * @property reportedImpressions the impression count the `DataProvider` reported with it, if any
   */
  private class BaseVector(
    val index: Int,
    val dataProvider: String,
    val source: TrusTeeRequisitionDecryptor.FrequencyVectorSource,
    val reportedImpressions: MultimeasurementEvaluator.ReportedImpressions?,
  )

  /**
   * The base vectors read from [sources] in aligned chunks, reopened for each evaluation pass, so
   * that no vector is decrypted whole.
   *
   * A pass whose consumer stops early, for example because the evaluator rejects a chunk, leaves
   * its streams open, so closing this source closes every stream still open.
   *
   * @param sources the source of each base vector, indexed by vector index
   * @param vectorSize the number of positions every vector must hold
   * @param logPrefix identifies the computation in progress logs
   */
  internal class StreamingVectorSource(
    private val sources: List<TrusTeeRequisitionDecryptor.FrequencyVectorSource>,
    private val vectorSize: Int,
    private val logPrefix: String,
  ) : MultimeasurementEvaluator.VectorSource, AutoCloseable {
    /** The streams opened and not yet closed. */
    private val openStreams: MutableSet<InputStream> = mutableSetOf()

    /** The number of passes started. */
    private var passCount = 0

    /** @throws IllegalArgumentException if a vector does not hold exactly [vectorSize] positions */
    override fun chunks(): Sequence<QueryEvaluator.VectorChunk> = sequence {
      val pass: Int = ++passCount
      var nextPercent = PROGRESS_LOG_PERCENT
      logger.info { "$logPrefix: Pass $pass started" }
      val streams: List<InputStream> = sources.map { source -> open(source) }
      try {
        var start = 0
        while (start < vectorSize) {
          val length: Int = minOf(CHUNK_SIZE, vectorSize - start)
          val counts: List<ByteArray> = List(streams.size) { ByteArray(length) }
          // Each stream decrypts as it is read. A failed read is held until every other read of
          // the chunk has stopped, so no stream is closed while another thread reads it.
          val failures = ConcurrentLinkedQueue<Throwable>()
          streams.indices.toList().parallelStream().forEach { vector ->
            try {
              val read: Int = streams[vector].readNBytes(counts[vector], 0, length)
              require(read == length) { wrongSizeMessage(vector) }
            } catch (e: Throwable) {
              failures.add(e)
            }
          }
          val failure: Throwable? = failures.poll()
          if (failure != null) {
            failures.forEach(failure::addSuppressed)
            throw failure
          }
          yield(QueryEvaluator.VectorChunk(start, counts))
          start += length
          val percent: Int = (start * 100L / vectorSize).toInt()
          if (percent >= nextPercent) {
            logger.info { "$logPrefix: Pass $pass is $percent% done" }
            nextPercent = percent - percent % PROGRESS_LOG_PERCENT + PROGRESS_LOG_PERCENT
          }
        }
        for ((vector, stream) in streams.withIndex()) {
          require(stream.read() == -1) { wrongSizeMessage(vector) }
        }
      } finally {
        closeAll(streams)
      }
    }

    override fun close() {
      closeAll(synchronized(openStreams) { openStreams.toList() })
    }

    private fun open(source: TrusTeeRequisitionDecryptor.FrequencyVectorSource): InputStream {
      val stream: InputStream = source.open()
      synchronized(openStreams) { openStreams.add(stream) }
      return stream
    }

    private fun closeAll(streams: List<InputStream>) {
      for (stream in streams) {
        synchronized(openStreams) { openStreams.remove(stream) }
        stream.close()
      }
    }

    private fun wrongSizeMessage(vector: Int): String =
      "Base vector $vector does not have $vectorSize positions, as the PopulationSpec and VID " +
        "sampling interval require"

    companion object {
      /** Number of positions read from each vector at a time. */
      private const val CHUNK_SIZE = 64 * 1024

      /** How much of a pass to complete between progress logs. */
      private const val PROGRESS_LOG_PERCENT = 5
    }
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)

    /** Default VID budget of the hash rank order cache: one US-scale population, about 1.6 GB. */
    const val DEFAULT_HASH_RANK_ORDER_CACHE_MAX_VIDS = 400_000_000L
  }
}
