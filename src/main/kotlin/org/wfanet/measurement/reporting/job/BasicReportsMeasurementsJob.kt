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

package org.wfanet.measurement.reporting.job

import com.google.protobuf.Any as ProtoAny
import com.google.type.DateTime
import com.google.type.Interval
import com.google.type.interval
import io.grpc.Status
import io.grpc.StatusException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZonedDateTime
import java.util.logging.Level
import java.util.logging.Logger
import org.wfanet.measurement.api.v2alpha.CreateMeasurementRequest
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementConsumer
import org.wfanet.measurement.api.v2alpha.MeasurementConsumersGrpcKt.MeasurementConsumersCoroutineStub
import org.wfanet.measurement.api.v2alpha.MeasurementKey
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createMeasurementRequest
import org.wfanet.measurement.api.v2alpha.getMeasurementConsumerRequest
import org.wfanet.measurement.api.v2alpha.getMeasurementRequest
import org.wfanet.measurement.api.v2alpha.measurement
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.reporting.MeasurementConsumerConfig
import org.wfanet.measurement.config.reporting.MeasurementConsumerConfigs
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineStub as InternalBasicReportsCoroutineStub
import org.wfanet.measurement.internal.reporting.v2.ReportComputation
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.listReportComputationsRequest
import org.wfanet.measurement.internal.reporting.v2.setReportComputationMeasurementIdRequest
import org.wfanet.measurement.reporting.service.api.v2alpha.BasicReportKey
import org.wfanet.measurement.reporting.service.api.v2alpha.ReportKey
import org.wfanet.measurement.reporting.service.api.v2alpha.toOffsetDateTime
import org.wfanet.measurement.reporting.service.api.v2alpha.toZonedDateTime

/**
 * Creates the CMMS Measurements of [BasicReport]s on the multimeasurement path.
 *
 * Each [BasicReport] in state `CREATED_MULTIMEASUREMENT` has one compiled multimeasurement per
 * impression qualification filter, each of which is created in the CMMS. Recording the last
 * Measurement ID moves the [BasicReport] to state `MEASUREMENTS_CREATED`. A [BasicReport] whose
 * Measurement the CMMS rejects, or that is still in state `CREATED_MULTIMEASUREMENT` after
 * [maxCreatedBasicReportAge], is FAILED once its Measurements already created are cancelled. Any
 * other error leaves the [BasicReport] for the next execution, which reuses the stored
 * `CreateMeasurement` request IDs.
 *
 * @param vidSamplingIntervalWidth the width of the VID sampling interval of every Measurement,
 *   which starts at 0. The base vectors cover only that share of the population, and the CMMS
 *   scales the results it releases to the whole population. A [BasicReport] that already has a
 *   Measurement keeps that Measurement's width, so that changing this while its Measurements are
 *   being created does not mix widths within one [BasicReport].
 */
class BasicReportsMeasurementsJob(
  private val measurementConsumerConfigs: MeasurementConsumerConfigs,
  private val internalBasicReportsStub: InternalBasicReportsCoroutineStub,
  private val measurementConsumersStub: MeasurementConsumersCoroutineStub,
  private val measurementsStub: MeasurementsCoroutineStub,
  private val maxCreatedBasicReportAge: Duration,
  private val vidSamplingIntervalWidth: Float = FULL_SAMPLING_WIDTH,
  private val clock: Clock = Clock.systemUTC(),
) {
  init {
    require(vidSamplingIntervalWidth > 0.0f && vidSamplingIntervalWidth <= FULL_SAMPLING_WIDTH) {
      "VID sampling interval width must be in (0, 1], got $vidSamplingIntervalWidth"
    }
  }

  private val failer = MultimeasurementBasicReportFailer(internalBasicReportsStub, measurementsStub)

  suspend fun execute() {
    val cutoff: Instant = clock.instant().minus(maxCreatedBasicReportAge)
    MultimeasurementBasicReports.forEach(
      measurementConsumerConfigs,
      internalBasicReportsStub,
      BasicReport.State.CREATED_MULTIMEASUREMENT,
    ) { basicReport, measurementConsumerName, measurementConsumerConfig ->
      createMeasurements(
        basicReport,
        measurementConsumerName,
        measurementConsumerConfig,
        timedOut = basicReport.createTime.toInstant().isBefore(cutoff),
      )
    }
  }

  /**
   * Creates the CMMS Measurement of each of [basicReport]'s ReportComputations that has none
   * recorded, or fails [basicReport] if [timedOut].
   *
   * Creating a Measurement replays its stored request ID, so a Measurement that was created but
   * whose ID was not recorded is found rather than created again.
   */
  private suspend fun createMeasurements(
    basicReport: BasicReport,
    measurementConsumerName: String,
    measurementConsumerConfig: MeasurementConsumerConfig,
    timedOut: Boolean,
  ) {
    val reportComputations: List<ReportComputation> = listReportComputations(basicReport)
    val pendingReportComputations: List<ReportComputation> =
      reportComputations.filter { it.cmmsMeasurementId.isEmpty() }
    if (timedOut) {
      failTimedOut(
        basicReport,
        reportComputations,
        pendingReportComputations,
        measurementConsumerName,
        measurementConsumerConfig,
      )
      return
    }

    if (pendingReportComputations.isEmpty()) {
      return
    }
    var samplingWidth: Float? =
      getRecordedSamplingWidth(basicReport, reportComputations, measurementConsumerConfig)
    for (reportComputation in pendingReportComputations) {
      try {
        val measurement: Measurement =
          createMeasurement(
            basicReport,
            reportComputation,
            measurementConsumerName,
            measurementConsumerConfig,
            samplingWidth ?: vidSamplingIntervalWidth,
          )
        // A replayed request returns the Measurement as first created, with its width.
        samplingWidth = samplingWidth ?: measurement.samplingWidth
        setReportComputationMeasurementId(reportComputation, measurement.measurementId)
      } catch (e: MeasurementRejectedException) {
        logger.log(Level.WARNING, "CMMS rejected a Measurement of ${basicReport.name}", e)
        failer.fail(
          basicReport,
          listReportComputations(basicReport),
          measurementConsumerConfig.apiKey,
        )
        return
      }
    }
  }

  /**
   * Fails [basicReport], which timed out creating its Measurements, once those it has are
   * cancelled.
   *
   * A pass creates the pending Measurements in order and ends at its first error, so only the first
   * of [pendingReportComputations] can have been created without its ID being recorded. Its request
   * ID is replayed so that it is found and cancelled; the others were never attempted, so none is
   * created only to be cancelled. The replayed Measurement's ID is not recorded, so that
   * [basicReport] does not move on to collecting results. If the replay or a cancellation fails
   * transiently, [basicReport] is left as it is, and the next execution retries both.
   */
  private suspend fun failTimedOut(
    basicReport: BasicReport,
    reportComputations: List<ReportComputation>,
    pendingReportComputations: List<ReportComputation>,
    measurementConsumerName: String,
    measurementConsumerConfig: MeasurementConsumerConfig,
  ) {
    logger.warning { "BasicReport ${basicReport.name} timed out creating Measurements" }
    val possiblyCreated: ReportComputation? = pendingReportComputations.firstOrNull()
    val replayedMeasurementId: String? =
      if (possiblyCreated == null) {
        null
      } else {
        try {
          createMeasurement(
              basicReport,
              possiblyCreated,
              measurementConsumerName,
              measurementConsumerConfig,
              vidSamplingIntervalWidth,
            )
            .measurementId
        } catch (e: MeasurementRejectedException) {
          // A rejected request creates no Measurement, so there is nothing to cancel.
          null
        }
      }
    val toCancel: List<ReportComputation> =
      if (possiblyCreated == null || replayedMeasurementId == null) {
        reportComputations
      } else {
        reportComputations.map {
          if (it.externalReportComputationId == possiblyCreated.externalReportComputationId) {
            it.copy { cmmsMeasurementId = replayedMeasurementId }
          } else {
            it
          }
        }
      }
    failer.fail(basicReport, toCancel, measurementConsumerConfig.apiKey)
  }

  /**
   * Returns the VID sampling interval width of a Measurement that [basicReport] already has, or
   * `null` if it has none.
   */
  private suspend fun getRecordedSamplingWidth(
    basicReport: BasicReport,
    reportComputations: List<ReportComputation>,
    measurementConsumerConfig: MeasurementConsumerConfig,
  ): Float? {
    val created: ReportComputation =
      reportComputations.firstOrNull { it.cmmsMeasurementId.isNotEmpty() } ?: return null
    val measurementName: String =
      MeasurementKey(basicReport.cmmsMeasurementConsumerId, created.cmmsMeasurementId).toName()
    val measurement: Measurement =
      try {
        measurementsStub
          .withAuthenticationKey(measurementConsumerConfig.apiKey)
          .getMeasurement(getMeasurementRequest { name = measurementName })
      } catch (e: StatusException) {
        throw Exception("Unable to get $measurementName", e)
      }
    return measurement.samplingWidth
  }

  /**
   * Creates the CMMS Measurement of [reportComputation] with [samplingWidth], or finds it if its
   * request ID was already used.
   *
   * @throws MeasurementRejectedException if the CMMS rejects the Measurement
   */
  private suspend fun createMeasurement(
    basicReport: BasicReport,
    reportComputation: ReportComputation,
    measurementConsumerName: String,
    measurementConsumerConfig: MeasurementConsumerConfig,
    samplingWidth: Float,
  ): Measurement {
    val measurementConsumer: MeasurementConsumer =
      getMeasurementConsumer(measurementConsumerName, measurementConsumerConfig.apiKey)
    val request: CreateMeasurementRequest =
      buildCreateMeasurementRequest(
        basicReport,
        reportComputation,
        measurementConsumerName,
        measurementConsumerConfig,
        measurementConsumer.publicKey.message,
        samplingWidth,
      )
    return try {
      measurementsStub
        .withAuthenticationKey(measurementConsumerConfig.apiKey)
        .createMeasurement(request)
    } catch (e: StatusException) {
      if (
        e.status.code == Status.Code.INVALID_ARGUMENT ||
          e.status.code == Status.Code.FAILED_PRECONDITION
      ) {
        throw MeasurementRejectedException(e)
      }
      throw Exception("Unable to create Measurement for ${basicReport.name}", e)
    }
  }

  /** The CMMS rejected a Measurement, which no retry will change. */
  private class MeasurementRejectedException(cause: StatusException) : Exception(cause)

  private suspend fun listReportComputations(basicReport: BasicReport): List<ReportComputation> {
    return try {
      internalBasicReportsStub
        .listReportComputations(
          listReportComputationsRequest {
            cmmsMeasurementConsumerId = basicReport.cmmsMeasurementConsumerId
            externalBasicReportId = basicReport.externalBasicReportId
          }
        )
        .reportComputationsList
    } catch (e: StatusException) {
      throw Exception("Unable to list ReportComputations of ${basicReport.name}", e)
    }
  }

  private suspend fun getMeasurementConsumer(
    measurementConsumerName: String,
    apiKey: String,
  ): MeasurementConsumer {
    return try {
      measurementConsumersStub
        .withAuthenticationKey(apiKey)
        .getMeasurementConsumer(getMeasurementConsumerRequest { name = measurementConsumerName })
    } catch (e: StatusException) {
      throw Exception("Unable to get $measurementConsumerName", e)
    }
  }

  private fun buildCreateMeasurementRequest(
    basicReport: BasicReport,
    reportComputation: ReportComputation,
    measurementConsumerName: String,
    measurementConsumerConfig: MeasurementConsumerConfig,
    measurementPublicKey: ProtoAny,
    samplingWidth: Float,
  ): CreateMeasurementRequest {
    val requestId: String = reportComputation.cmmsCreateMeasurementRequestId
    val basicReportName: String = basicReport.name
    return createMeasurementRequest {
      parent = measurementConsumerName
      measurement = measurement {
        measurementConsumerCertificate = measurementConsumerConfig.signingCertificateName
        unsignedMeasurementSpec = measurementSpec {
          this.measurementPublicKey = measurementPublicKey
          multi = MeasurementSpecKt.multiMeasurementSpec {}
          vidSamplingInterval =
            MeasurementSpecKt.vidSamplingInterval {
              start = 0.0f
              width = samplingWidth
            }
          if (basicReport.hasModelLineKey()) {
            modelLine =
              ModelLineKey(
                  basicReport.modelLineKey.cmmsModelProviderId,
                  basicReport.modelLineKey.cmmsModelSuiteId,
                  basicReport.modelLineKey.cmmsModelLineId,
                )
                .toName()
          }
          // A multimeasurement BasicReport has no Report or Metric:
          // * `report` names a Report under the BasicReport's ID, since DataProviders group
          //   requisitions by it, though no such Report exists;
          // * `metric` is not set, since one multimeasurement computes the cells of many metrics.
          reportingMetadata =
            MeasurementSpecKt.reportingMetadata {
              report =
                ReportKey(basicReport.cmmsMeasurementConsumerId, basicReport.externalBasicReportId)
                  .toName()
              this.basicReport = basicReportName
              reportInterval = basicReport.reportInterval()
            }
        }
        multimeasurement =
          Measurement.Multimeasurement.parseFrom(reportComputation.multimeasurement)
            .withRequisitionSpecKeys(measurementPublicKey)
        measurementReferenceId = requestId
      }
      this.requestId = requestId
    }
  }

  /**
   * Returns this multimeasurement with [measurementPublicKey] in each `RequisitionSpec`.
   *
   * A multimeasurement `RequisitionSpec` is plaintext, so it has no nonce.
   */
  private fun Measurement.Multimeasurement.withRequisitionSpecKeys(
    measurementPublicKey: ProtoAny
  ): Measurement.Multimeasurement {
    val source = this
    return source.copy {
      dataProviderVectors.clear()
      dataProviderVectors +=
        source.dataProviderVectorsList.map { entry ->
          entry.copy {
            vectors.clear()
            vectors +=
              entry.vectorsList.map { vector ->
                vector.copy {
                  requisitionSpec =
                    vector.requisitionSpec.copy { this.measurementPublicKey = measurementPublicKey }
                }
              }
          }
        }
    }
  }

  private suspend fun setReportComputationMeasurementId(
    reportComputation: ReportComputation,
    cmmsMeasurementId: String,
  ) {
    try {
      internalBasicReportsStub.setReportComputationMeasurementId(
        setReportComputationMeasurementIdRequest {
          cmmsMeasurementConsumerId = reportComputation.cmmsMeasurementConsumerId
          externalBasicReportId = reportComputation.externalBasicReportId
          externalReportComputationId = reportComputation.externalReportComputationId
          this.cmmsMeasurementId = cmmsMeasurementId
        }
      )
    } catch (e: StatusException) {
      throw Exception("Unable to set Measurement ID of a ReportComputation", e)
    }
  }

  private val BasicReport.name: String
    get() = BasicReportKey(cmmsMeasurementConsumerId, externalBasicReportId).toName()

  /**
   * Returns the full reporting interval of this [BasicReport], from its effective report start to
   * its report end at the same time of day, as the Report path computes `report_interval`.
   */
  private fun BasicReport.reportInterval(): Interval {
    val reportingInterval = details.reportingInterval
    val effectiveReportStart: DateTime = reportingInterval.effectiveReportStart
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf case fields cannot be null.
    val start: ZonedDateTime =
      when (effectiveReportStart.timeOffsetCase) {
        DateTime.TimeOffsetCase.UTC_OFFSET ->
          effectiveReportStart.toOffsetDateTime().toZonedDateTime()
        DateTime.TimeOffsetCase.TIME_ZONE -> effectiveReportStart.toZonedDateTime()
        DateTime.TimeOffsetCase.TIMEOFFSET_NOT_SET ->
          throw IllegalStateException("BasicReport $name has no effective report start offset")
      }
    val reportEnd: LocalDate =
      reportingInterval.reportEnd.let { LocalDate.of(it.year, it.month, it.day) }
    return interval {
      startTime = start.toInstant().toProtoTime()
      endTime = start.with(reportEnd).toInstant().toProtoTime()
    }
  }

  companion object {
    private val Measurement.measurementId: String
      get() = checkNotNull(MeasurementKey.fromName(name)).measurementId

    /** The VID sampling interval width of this multimeasurement, or `null` if it has none. */
    private val Measurement.samplingWidth: Float?
      get() = unsignedMeasurementSpec.vidSamplingInterval.width.takeIf { it > 0.0f }

    /** The width of a VID sampling interval that covers the whole population. */
    const val FULL_SAMPLING_WIDTH = 1.0f

    private val logger: Logger = Logger.getLogger(BasicReportsMeasurementsJob::class.java.name)
  }
}
