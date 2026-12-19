/*
 * Copyright 2024 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.kingdom.deploy.gcloud.job

import com.google.cloud.bigquery.BigQuery
import com.google.cloud.bigquery.FieldValueList
import com.google.cloud.bigquery.QueryJobConfiguration
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient
import com.google.cloud.bigquery.storage.v1.Exceptions.AppendSerializationError
import com.google.cloud.bigquery.storage.v1.ProtoRows
import com.google.cloud.bigquery.storage.v1.ProtoSchema
import com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter
import com.google.cloud.bigquery.storage.v1.StreamWriter
import com.google.protobuf.Timestamp
import com.google.protobuf.util.Timestamps
import com.google.rpc.Code
import io.grpc.StatusException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ExecutionException
import java.util.logging.Logger
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.count
import kotlinx.coroutines.flow.singleOrNull
import org.jetbrains.annotations.Blocking
import org.wfanet.measurement.api.Version
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.common.identity.apiIdToExternalId
import org.wfanet.measurement.common.identity.externalIdToApiId
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.internal.kingdom.DuchyMeasurementLogEntry
import org.wfanet.measurement.internal.kingdom.Measurement
import org.wfanet.measurement.internal.kingdom.MeasurementsGrpcKt
import org.wfanet.measurement.internal.kingdom.Requisition
import org.wfanet.measurement.internal.kingdom.RequisitionsGrpcKt
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.StreamMeasurementsRequestKt
import org.wfanet.measurement.internal.kingdom.StreamRequisitionsRequest
import org.wfanet.measurement.internal.kingdom.StreamRequisitionsRequestKt
import org.wfanet.measurement.internal.kingdom.bigquerytables.ComputationParticipantStagesTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.LatestComputationReadTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.LatestMeasurementReadTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.LatestRequisitionReadTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.MeasurementType
import org.wfanet.measurement.internal.kingdom.bigquerytables.MeasurementsTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.RequisitionsTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.computationParticipantStagesTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.copy
import org.wfanet.measurement.internal.kingdom.bigquerytables.latestComputationReadTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.latestMeasurementReadTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.latestRequisitionReadTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.measurementsTableRow
import org.wfanet.measurement.internal.kingdom.bigquerytables.requisitionsTableRow
import org.wfanet.measurement.internal.kingdom.computationKey
import org.wfanet.measurement.internal.kingdom.copy
import org.wfanet.measurement.internal.kingdom.measurementKey
import org.wfanet.measurement.internal.kingdom.streamMeasurementsRequest
import org.wfanet.measurement.internal.kingdom.streamRequisitionsRequest

class OperationalMetricsExport(
  private val measurementsClient: MeasurementsGrpcKt.MeasurementsCoroutineStub,
  private val requisitionsClient: RequisitionsGrpcKt.RequisitionsCoroutineStub,
  private val bigQuery: BigQuery,
  private val bigQueryWriteClient: BigQueryWriteClient,
  private val projectId: String,
  private val datasetId: String,
  private val latestMeasurementReadTableId: String,
  private val latestRequisitionReadTableId: String,
  private val latestComputationReadTableId: String,
  private val measurementsTableId: String,
  private val requisitionsTableId: String,
  private val computationParticipantStagesTableId: String,
  private val streamWriterFactory: StreamWriterFactory = StreamWriterFactoryImpl(),
  private val batchSize: Int = DEFAULT_BATCH_SIZE,
  private val clock: Clock = Clock.systemUTC(),
) {
  suspend fun execute() {
    exportMeasurements()
    exportRequisitions()
    exportComputationParticipants()
  }

  private suspend fun exportMeasurements() {
    val runEnd = clock.instant()

    val query =
      """
    SELECT update_time, external_measurement_consumer_id, external_measurement_id
    FROM `$datasetId.$latestMeasurementReadTableId`
    ORDER BY update_time DESC, external_measurement_consumer_id DESC, external_measurement_id DESC
    LIMIT 1
    """
        .trimIndent()

    val queryJobConfiguration: QueryJobConfiguration =
      QueryJobConfiguration.newBuilder(query).build()

    val results = bigQuery.query(queryJobConfiguration).iterateAll()
    logger.info("Retrieved latest measurement read info from BigQuery")

    val latestMeasurementReadFromPreviousJob: FieldValueList? = results.firstOrNull()

    var streamMeasurementsRequest = streamMeasurementsRequest {
      measurementView = Measurement.View.DEFAULT
      limit = batchSize
      filter =
        StreamMeasurementsRequestKt.filter {
          states += Measurement.State.SUCCEEDED
          states += Measurement.State.FAILED
          if (latestMeasurementReadFromPreviousJob != null) {
            after =
              StreamMeasurementsRequestKt.FilterKt.after {
                updateTime =
                  Timestamps.fromNanos(
                    latestMeasurementReadFromPreviousJob.get("update_time").longValue
                  )
                measurement = measurementKey {
                  externalMeasurementConsumerId =
                    latestMeasurementReadFromPreviousJob
                      .get("external_measurement_consumer_id")
                      .longValue
                  externalMeasurementId =
                    latestMeasurementReadFromPreviousJob.get("external_measurement_id").longValue
                }
              }
          }
        }
    }

    DataWriter(
        projectId = projectId,
        datasetId = datasetId,
        tableId = measurementsTableId,
        client = bigQueryWriteClient,
        protoSchema = ProtoSchemaConverter.convert(MeasurementsTableRow.getDescriptor()),
        streamWriterFactory = streamWriterFactory,
      )
      .use { measurementsDataWriter ->
        DataWriter(
            projectId = projectId,
            datasetId = datasetId,
            tableId = latestMeasurementReadTableId,
            client = bigQueryWriteClient,
            protoSchema =
              ProtoSchemaConverter.convert(LatestMeasurementReadTableRow.getDescriptor()),
            streamWriterFactory = streamWriterFactory,
          )
          .use { latestMeasurementReadDataWriter ->
            var windowStart =
              if (streamMeasurementsRequest.filter.hasAfter()) {
                streamMeasurementsRequest.filter.after.updateTime.toInstant()
              } else {
                findNextMeasurementTime(streamMeasurementsRequest, runEnd)
              }
            while (true) {
              val start = windowStart ?: break
              if (start >= runEnd) break
              val windowEnd = minOf(start.plus(MEASUREMENT_WINDOW), runEnd)
              val pageRequest =
                streamMeasurementsRequest.copy {
                  filter =
                    filter.copy {
                      // The RPC's lower bound is exclusive; include the start of this window.
                      updatedAfter = start.minusNanos(1).toProtoTime()
                      updatedBefore = windowEnd.toProtoTime()
                    }
                }
              val measurementsProtoRowsBuilder: ProtoRows.Builder = ProtoRows.newBuilder()
              var lastMeasurement: Measurement? = null

              measurementsClient.streamMeasurements(pageRequest).collect { measurement ->
                lastMeasurement = measurement

                val measurementType =
                  getMeasurementType(
                    measurement.details.measurementSpec,
                    measurement.details.apiVersion,
                  )

                val measurementConsumerId =
                  externalIdToApiId(measurement.externalMeasurementConsumerId)
                val measurementId = externalIdToApiId(measurement.externalMeasurementId)

                val measurementCompletionDurationSeconds =
                  Duration.between(
                      measurement.createTime.toInstant(),
                      measurement.updateTime.toInstant(),
                    )
                    .seconds

                val measurementState =
                  @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
                  when (measurement.state) {
                    // StreamMeasurements filter only returns SUCCEEDED and FAILED
                    // Measurements.
                    Measurement.State.PENDING_REQUISITION_PARAMS,
                    Measurement.State.PENDING_REQUISITION_FULFILLMENT,
                    Measurement.State.PENDING_PARTICIPANT_CONFIRMATION,
                    Measurement.State.PENDING_COMPUTATION,
                    Measurement.State.STATE_UNSPECIFIED,
                    Measurement.State.CANCELLED,
                    Measurement.State.UNRECOGNIZED -> MeasurementsTableRow.State.UNRECOGNIZED
                    Measurement.State.SUCCEEDED -> MeasurementsTableRow.State.SUCCEEDED
                    Measurement.State.FAILED -> MeasurementsTableRow.State.FAILED
                  }

                measurementsProtoRowsBuilder.addSerializedRows(
                  measurementsTableRow {
                      this.measurementConsumerId = measurementConsumerId
                      this.measurementId = measurementId
                      isDirect = measurement.details.protocolConfig.hasDirect()
                      this.measurementType = measurementType
                      state = measurementState
                      createTime = measurement.createTime
                      updateTime = measurement.updateTime
                      completionDurationSeconds = measurementCompletionDurationSeconds
                      completionDurationSecondsSquared =
                        measurementCompletionDurationSeconds * measurementCompletionDurationSeconds
                    }
                    .toByteString()
                )
              }

              logger.info("Measurements read from the Kingdom Internal Server")

              val last = lastMeasurement
              if (last != null) {
                measurementsDataWriter.appendRows(measurementsProtoRowsBuilder.build())
                logger.info("Measurement Metrics written to BigQuery")

                val checkpoint = latestMeasurementReadTableRow {
                  updateTime = Timestamps.toNanos(last.updateTime)
                  externalMeasurementConsumerId = last.externalMeasurementConsumerId
                  externalMeasurementId = last.externalMeasurementId
                }
                latestMeasurementReadDataWriter.appendRows(
                  ProtoRows.newBuilder().addSerializedRows(checkpoint.toByteString()).build()
                )

                streamMeasurementsRequest =
                  streamMeasurementsRequest.copy {
                    filter =
                      filter.copy {
                        after =
                          StreamMeasurementsRequestKt.FilterKt.after {
                            updateTime = last.updateTime
                            measurement = measurementKey {
                              externalMeasurementConsumerId = last.externalMeasurementConsumerId
                              externalMeasurementId = last.externalMeasurementId
                            }
                          }
                      }
                  }
              }

              val fullPage = measurementsProtoRowsBuilder.serializedRowsCount == batchSize
              if (last == null) {
                // Skip an entire gap without moving the durable Measurement checkpoint.
                windowStart =
                  if (windowEnd < runEnd) {
                    findNextMeasurementTime(streamMeasurementsRequest, runEnd, windowEnd)
                  } else {
                    null
                  }
              } else if (!fullPage) {
                windowStart = windowEnd
              }
            }
          }
      }
  }

  private suspend fun findNextMeasurementTime(
    request: StreamMeasurementsRequest,
    runEnd: Instant,
    start: Instant? = null,
  ): Instant? {
    val seek =
      request.copy {
        limit = 1
        filter =
          filter.copy {
            // The previous Measurement cursor is strictly before a gap's end.
            clearAfter()
            if (start != null) {
              updatedAfter = start.minusNanos(1).toProtoTime()
            }
            updatedBefore = runEnd.toProtoTime()
          }
      }
    return measurementsClient.streamMeasurements(seek).singleOrNull()?.updateTime?.toInstant()
  }

  private suspend fun exportRequisitions() {
    var requisitionsQueryResponseSize: Int

    val checkpoint = readRequisitionCheckpoint(bigQuery, datasetId, latestRequisitionReadTableId)
    var streamRequisitionsRequest = requisitionMetricsRequest(batchSize, checkpoint)

    DataWriter(
        projectId = projectId,
        datasetId = datasetId,
        tableId = requisitionsTableId,
        client = bigQueryWriteClient,
        protoSchema = ProtoSchemaConverter.convert(RequisitionsTableRow.getDescriptor()),
        streamWriterFactory = streamWriterFactory,
      )
      .use { requisitionsDataWriter ->
        DataWriter(
            projectId = projectId,
            datasetId = datasetId,
            tableId = latestRequisitionReadTableId,
            client = bigQueryWriteClient,
            protoSchema =
              ProtoSchemaConverter.convert(LatestRequisitionReadTableRow.getDescriptor()),
            streamWriterFactory = streamWriterFactory,
          )
          .use { latestRequisitionReadDataWriter ->
            do {
              requisitionsQueryResponseSize = 0

              val requisitionsProtoRowsBuilder: ProtoRows.Builder = ProtoRows.newBuilder()
              var latestUpdateTime: Timestamp = Timestamp.getDefaultInstance()

              requisitionsClient
                .streamRequisitions(streamRequisitionsRequest)
                .catch { e ->
                  if (e is StatusException) {
                    logger.warning("Failed to retrieved Requisitions")
                    throw e
                  }
                }
                .collect { requisition ->
                  requisitionsQueryResponseSize++
                  latestUpdateTime = requisition.updateTime

                  val measurementType =
                    getMeasurementType(
                      requisition.parentMeasurement.measurementSpec,
                      requisition.parentMeasurement.apiVersion,
                    )

                  val measurementConsumerId =
                    externalIdToApiId(requisition.externalMeasurementConsumerId)
                  val measurementId = externalIdToApiId(requisition.externalMeasurementId)

                  val requisitionState =
                    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
                    when (requisition.state) {
                      Requisition.State.STATE_UNSPECIFIED,
                      Requisition.State.UNRECOGNIZED,
                      Requisition.State.PENDING_PARAMS,
                      Requisition.State.WITHDRAWN,
                      Requisition.State.UNFULFILLED -> RequisitionsTableRow.State.UNRECOGNIZED
                      Requisition.State.FULFILLED -> RequisitionsTableRow.State.FULFILLED
                      Requisition.State.REFUSED -> RequisitionsTableRow.State.REFUSED
                    }

                  val requisitionCompletionDurationSeconds =
                    Duration.between(
                        requisition.parentMeasurement.createTime.toInstant(),
                        requisition.updateTime.toInstant(),
                      )
                      .seconds

                  requisitionsProtoRowsBuilder.addSerializedRows(
                    requisitionsTableRow {
                        this.measurementConsumerId = measurementConsumerId
                        this.measurementId = measurementId
                        requisitionId = externalIdToApiId(requisition.externalRequisitionId)
                        dataProviderId = externalIdToApiId(requisition.externalDataProviderId)
                        isDirect = requisition.parentMeasurement.protocolConfig.hasDirect()
                        this.measurementType = measurementType
                        buildLabel = requisition.details.fulfillmentContext.buildLabel
                        warnings += requisition.details.fulfillmentContext.warningsList
                        state = requisitionState
                        createTime = requisition.parentMeasurement.createTime
                        updateTime = requisition.updateTime
                        completionDurationSeconds = requisitionCompletionDurationSeconds
                        completionDurationSecondsSquared =
                          requisitionCompletionDurationSeconds *
                            requisitionCompletionDurationSeconds
                      }
                      .toByteString()
                  )
                }

              logger.info("Requisitions read from the Kingdom Internal Server")

              if (requisitionsProtoRowsBuilder.serializedRowsCount > 0) {
                requisitionsDataWriter.appendRows(requisitionsProtoRowsBuilder.build())
              } else {
                logger.info("No more Requisitions to process")
                break
              }

              logger.info("Requisition Metrics written to BigQuery")

              val lastRequisition =
                RequisitionsTableRow.parseFrom(
                  requisitionsProtoRowsBuilder.serializedRowsList.last()
                )
              val latestRequisitionReadTableRow = latestRequisitionReadTableRow {
                updateTime = Timestamps.toNanos(latestUpdateTime)
                externalDataProviderId = apiIdToExternalId(lastRequisition.dataProviderId)
                externalRequisitionId = apiIdToExternalId(lastRequisition.requisitionId)
              }

              latestRequisitionReadDataWriter.appendRows(
                ProtoRows.newBuilder()
                  .addSerializedRows(latestRequisitionReadTableRow.toByteString())
                  .build()
              )

              streamRequisitionsRequest =
                requisitionMetricsRequest(
                  batchSize,
                  StreamRequisitionsRequestKt.FilterKt.after {
                    updateTime = latestUpdateTime
                    externalDataProviderId = latestRequisitionReadTableRow.externalDataProviderId
                    externalRequisitionId = latestRequisitionReadTableRow.externalRequisitionId
                  },
                )
            } while (requisitionsQueryResponseSize == batchSize)
          }
      }
  }

  private suspend fun exportComputationParticipants() {
    var computationsQueryResponseSize: Int

    val query =
      """
    SELECT update_time, external_computation_id
    FROM `$datasetId.$latestComputationReadTableId`
    ORDER BY update_time DESC, external_computation_id DESC
    LIMIT 1
    """
        .trimIndent()

    val queryJobConfiguration: QueryJobConfiguration =
      QueryJobConfiguration.newBuilder(query).build()

    val results = bigQuery.query(queryJobConfiguration).iterateAll()
    logger.info("Retrieved latest computation read info from BigQuery")

    val latestComputationReadFromPreviousJob: FieldValueList? = results.firstOrNull()

    var streamComputationsRequest = streamMeasurementsRequest {
      measurementView = Measurement.View.COMPUTATION_STATS
      limit = batchSize
      filter =
        StreamMeasurementsRequestKt.filter {
          states += Measurement.State.SUCCEEDED
          states += Measurement.State.FAILED
          if (latestComputationReadFromPreviousJob != null) {
            after =
              StreamMeasurementsRequestKt.FilterKt.after {
                updateTime =
                  Timestamps.fromNanos(
                    latestComputationReadFromPreviousJob.get("update_time").longValue
                  )
                computation = computationKey {
                  externalComputationId =
                    latestComputationReadFromPreviousJob.get("external_computation_id").longValue
                }
              }
          }
        }
    }

    DataWriter(
        projectId = projectId,
        datasetId = datasetId,
        tableId = computationParticipantStagesTableId,
        client = bigQueryWriteClient,
        protoSchema =
          ProtoSchemaConverter.convert(ComputationParticipantStagesTableRow.getDescriptor()),
        streamWriterFactory = streamWriterFactory,
      )
      .use { computationParticipantStagesDataWriter ->
        DataWriter(
            projectId = projectId,
            datasetId = datasetId,
            tableId = latestComputationReadTableId,
            client = bigQueryWriteClient,
            protoSchema =
              ProtoSchemaConverter.convert(LatestComputationReadTableRow.getDescriptor()),
            streamWriterFactory = streamWriterFactory,
          )
          .use { latestComputationReadDataWriter ->
            do {
              computationsQueryResponseSize = 0

              val computationParticipantStagesProtoRowsBuilder: ProtoRows.Builder =
                ProtoRows.newBuilder()
              var latestComputation: Measurement = Measurement.getDefaultInstance()

              measurementsClient
                .streamMeasurements(streamComputationsRequest)
                .catch { e ->
                  if (e is StatusException) {
                    logger.warning("Failed to retrieved Computations")
                    throw e
                  }
                }
                .collect { measurement ->
                  computationsQueryResponseSize++
                  latestComputation = measurement

                  if (measurement.externalComputationId != 0L) {
                    val measurementType =
                      getMeasurementType(
                        measurement.details.measurementSpec,
                        measurement.details.apiVersion,
                      )

                    val measurementConsumerId =
                      externalIdToApiId(measurement.externalMeasurementConsumerId)
                    val measurementId = externalIdToApiId(measurement.externalMeasurementId)
                    val computationId = externalIdToApiId(measurement.externalComputationId)

                    val baseComputationParticipantStagesTableRow =
                      computationParticipantStagesTableRow {
                        this.measurementConsumerId = measurementConsumerId
                        this.measurementId = measurementId
                        this.computationId = computationId
                        this.measurementType = measurementType
                      }

                    // Map of ExternalDuchyId to log entries.
                    val logEntriesMap: Map<String, MutableList<DuchyMeasurementLogEntry>> =
                      buildMap {
                        for (logEntry in measurement.logEntriesList) {
                          val logEntries = getOrPut(logEntry.externalDuchyId) { mutableListOf() }
                          logEntries.add(logEntry)
                        }
                      }

                    for (computationParticipant in measurement.computationParticipantsList) {
                      val sortedStageLogEntries =
                        logEntriesMap[computationParticipant.externalDuchyId]?.sortedBy {
                          it.details.stageAttempt.stage
                        } ?: emptyList()

                      if (sortedStageLogEntries.isEmpty()) {
                        continue
                      }

                      sortedStageLogEntries.zipWithNext { logEntry, nextLogEntry ->
                        if (logEntry.details.stageAttempt.stageName.isNotBlank()) {
                          computationParticipantStagesProtoRowsBuilder.addSerializedRows(
                            baseComputationParticipantStagesTableRow
                              .copy {
                                duchyId = computationParticipant.externalDuchyId
                                result = ComputationParticipantStagesTableRow.Result.SUCCEEDED
                                stageName = logEntry.details.stageAttempt.stageName
                                stageStartTime = logEntry.details.stageAttempt.stageStartTime
                                completionDurationSeconds =
                                  Duration.between(
                                      logEntry.details.stageAttempt.stageStartTime.toInstant(),
                                      nextLogEntry.details.stageAttempt.stageStartTime.toInstant(),
                                    )
                                    .seconds
                                completionDurationSecondsSquared =
                                  completionDurationSeconds * completionDurationSeconds
                              }
                              .toByteString()
                          )
                        }
                      }

                      val logEntry = sortedStageLogEntries.last()
                      if (logEntry.details.stageAttempt.stageName.isBlank()) {
                        continue
                      }

                      if (measurement.state == Measurement.State.SUCCEEDED) {
                        computationParticipantStagesProtoRowsBuilder.addSerializedRows(
                          baseComputationParticipantStagesTableRow
                            .copy {
                              duchyId = computationParticipant.externalDuchyId
                              result = ComputationParticipantStagesTableRow.Result.SUCCEEDED
                              stageName = logEntry.details.stageAttempt.stageName
                              stageStartTime = logEntry.details.stageAttempt.stageStartTime
                              completionDurationSeconds =
                                Duration.between(
                                    logEntry.details.stageAttempt.stageStartTime.toInstant(),
                                    measurement.updateTime.toInstant(),
                                  )
                                  .seconds
                              completionDurationSecondsSquared =
                                completionDurationSeconds * completionDurationSeconds
                            }
                            .toByteString()
                        )
                      } else if (measurement.state == Measurement.State.FAILED) {
                        computationParticipantStagesProtoRowsBuilder.addSerializedRows(
                          baseComputationParticipantStagesTableRow
                            .copy {
                              duchyId = computationParticipant.externalDuchyId
                              result = ComputationParticipantStagesTableRow.Result.FAILED
                              stageName = logEntry.details.stageAttempt.stageName
                              stageStartTime = logEntry.details.stageAttempt.stageStartTime
                              completionDurationSeconds =
                                Duration.between(
                                    logEntry.details.stageAttempt.stageStartTime.toInstant(),
                                    measurement.updateTime.toInstant(),
                                  )
                                  .seconds
                              completionDurationSecondsSquared =
                                completionDurationSeconds * completionDurationSeconds
                            }
                            .toByteString()
                        )
                      }
                    }
                  }
                }

              logger.info("Computations read from the Kingdom Internal Server")

              if (computationParticipantStagesProtoRowsBuilder.serializedRowsCount > 0) {
                computationParticipantStagesDataWriter.appendRows(
                  computationParticipantStagesProtoRowsBuilder.build()
                )

                logger.info("Computation Participant Stages Metrics written to BigQuery")
                // Possible for there to be no stages because all measurements in response are
                // direct.
              } else if (computationsQueryResponseSize == 0) {
                logger.info("No more Computations to process")
                break
              }

              val latestComputationReadTableRow = latestComputationReadTableRow {
                updateTime = Timestamps.toNanos(latestComputation.updateTime)
                externalComputationId = latestComputation.externalComputationId
              }

              latestComputationReadDataWriter.appendRows(
                ProtoRows.newBuilder()
                  .addSerializedRows(latestComputationReadTableRow.toByteString())
                  .build()
              )

              streamComputationsRequest =
                streamComputationsRequest.copy {
                  filter =
                    filter.copy {
                      after =
                        StreamMeasurementsRequestKt.FilterKt.after {
                          updateTime = latestComputation.updateTime
                          computation = computationKey {
                            externalComputationId =
                              latestComputationReadTableRow.externalComputationId
                          }
                        }
                    }
                }
            } while (computationsQueryResponseSize == batchSize)
          }
      }
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    private const val DEFAULT_BATCH_SIZE = 1000
    private val MEASUREMENT_WINDOW = Duration.ofDays(1)

    private fun readRequisitionCheckpoint(
      bigQuery: BigQuery,
      datasetId: String,
      checkpointTableId: String,
    ): StreamRequisitionsRequest.Filter.After? {
      val query =
        """
        SELECT update_time, external_data_provider_id, external_requisition_id
        FROM `$datasetId.$checkpointTableId`
        ORDER BY update_time DESC, external_data_provider_id DESC, external_requisition_id DESC
        LIMIT 1
        """
          .trimIndent()
      val results = bigQuery.query(QueryJobConfiguration.newBuilder(query).build()).iterateAll()
      logger.info("Retrieved latest requisition read info from BigQuery")
      return results.firstOrNull()?.let { checkpoint ->
        StreamRequisitionsRequestKt.FilterKt.after {
          updateTime = Timestamps.fromNanos(checkpoint.get("update_time").longValue)
          externalDataProviderId = checkpoint.get("external_data_provider_id").longValue
          externalRequisitionId = checkpoint.get("external_requisition_id").longValue
        }
      }
    }

    /** Checks the next export page and, if full, the page after its last row. */
    suspend fun checkRequisitionReads(
      requisitionsClient: RequisitionsGrpcKt.RequisitionsCoroutineStub,
      bigQuery: BigQuery,
      datasetId: String,
      checkpointTableId: String,
      batchSize: Int,
    ) {
      require(batchSize > 0) { "Batch size must be positive." }
      val checkpoint = readRequisitionCheckpoint(bigQuery, datasetId, checkpointTableId)
      var rowCount = 0
      var last: Requisition? = null
      requisitionsClient
        .streamRequisitions(requisitionMetricsRequest(batchSize, checkpoint))
        .collect {
          rowCount++
          last = it
        }
      check(rowCount <= batchSize) { "The initial requisition metrics page exceeded the limit." }
      val start = if (checkpoint == null) "start of export" else "saved checkpoint"
      logger.info("Requisition metrics page completed from $start ($rowCount rows)")

      if (rowCount == batchSize) {
        val lastRequisition = checkNotNull(last)
        val after =
          StreamRequisitionsRequestKt.FilterKt.after {
            updateTime = lastRequisition.updateTime
            externalDataProviderId = lastRequisition.externalDataProviderId
            externalRequisitionId = lastRequisition.externalRequisitionId
          }
        val nextPageCount =
          requisitionsClient.streamRequisitions(requisitionMetricsRequest(batchSize, after)).count()
        check(nextPageCount <= batchSize) {
          "The resumed requisition metrics page exceeded the limit."
        }
        logger.info("Resumed requisition metrics page completed ($nextPageCount rows)")
      }
    }

    private fun requisitionMetricsRequest(
      batchSize: Int,
      after: StreamRequisitionsRequest.Filter.After? = null,
    ) = streamRequisitionsRequest {
      limit = batchSize
      requisitionView = StreamRequisitionsRequest.View.METRICS
      filter =
        StreamRequisitionsRequestKt.filter {
          states += Requisition.State.FULFILLED
          states += Requisition.State.REFUSED
          if (after != null) {
            this.after = after
          }
        }
    }

    private fun getMeasurementType(
      measurementSpecByteString: com.google.protobuf.ByteString,
      apiVersion: String,
    ): MeasurementType {
      require(Version.fromString(apiVersion) == Version.V2_ALPHA)

      val measurementSpec = MeasurementSpec.parseFrom(measurementSpecByteString)

      val measurementType =
        @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Proto enum fields are never null.
        when (measurementSpec.measurementTypeCase) {
          MeasurementSpec.MeasurementTypeCase.REACH_AND_FREQUENCY ->
            MeasurementType.REACH_AND_FREQUENCY
          MeasurementSpec.MeasurementTypeCase.IMPRESSION -> MeasurementType.IMPRESSION
          MeasurementSpec.MeasurementTypeCase.DURATION -> MeasurementType.DURATION
          MeasurementSpec.MeasurementTypeCase.REACH -> MeasurementType.REACH
          MeasurementSpec.MeasurementTypeCase.POPULATION -> MeasurementType.POPULATION
          MeasurementSpec.MeasurementTypeCase.MULTI ->
            error("Multi measurements are not supported.")
          MeasurementSpec.MeasurementTypeCase.MEASUREMENTTYPE_NOT_SET ->
            MeasurementType.MEASUREMENT_TYPE_UNSPECIFIED
        }

      return measurementType
    }
  }

  private class DataWriter(
    private val projectId: String,
    private val datasetId: String,
    private val tableId: String,
    private val client: BigQueryWriteClient,
    private val protoSchema: ProtoSchema,
    private val streamWriterFactory: StreamWriterFactory,
  ) : AutoCloseable {
    private var streamWriter: StreamWriter =
      streamWriterFactory.create(projectId, datasetId, tableId, client, protoSchema)
    private var recreateCount: Int = 0

    override fun close() {
      streamWriter.close()
    }

    /**
     * Writes data to the stream.
     *
     * @param protoRows protos representing the rows to write.
     * @throws IllegalStateException if append fails and error is not retriable or too many retry
     *   attempts have been made
     */
    @Blocking
    fun appendRows(protoRows: ProtoRows) {
      logger.info("Begin writing to stream ${streamWriter.streamName}")
      for (i in 1..RETRY_COUNT) {
        if (streamWriter.isClosed) {
          if (!streamWriter.isUserClosed && recreateCount < MAX_RECREATE_COUNT) {
            logger.info("Recreating stream writer")
            streamWriter =
              streamWriterFactory.create(projectId, datasetId, tableId, client, protoSchema)
            recreateCount++
          } else {
            throw IllegalStateException("Unable to recreate stream writer")
          }
        }

        try {
          val response = streamWriter.append(protoRows).get()
          if (response.hasError()) {
            logger.warning("Write response error: ${response.error}")
            if (response.error.code != Code.INTERNAL.number) {
              throw IllegalStateException("Cannot retry failed append.")
            } else if (i == RETRY_COUNT) {
              throw IllegalStateException("Too many retries.")
            }
          } else {
            logger.info("End writing to stream ${streamWriter.streamName}")
            break
          }
        } catch (e: AppendSerializationError) {
          logger.warning("Logging serialization errors")
          for (value in e.rowIndexToErrorMessage.values) {
            logger.warning(value)
          }
          throw e
        } catch (e: ExecutionException) {
          if (e.cause is AppendSerializationError) {
            logger.warning("Logging serialization errors")
            for (value in (e.cause as AppendSerializationError).rowIndexToErrorMessage.values) {
              logger.warning(value)
            }
          }
          throw e
        }
      }
    }

    companion object {
      private const val MAX_RECREATE_COUNT = 3
      private const val RETRY_COUNT = 3
    }
  }
}
