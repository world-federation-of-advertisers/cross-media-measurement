/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner

import com.google.cloud.spanner.ErrorCode
import com.google.cloud.spanner.SpannerException
import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.Timestamp
import io.grpc.Status
import io.opentelemetry.api.metrics.LongCounter
import java.util.UUID
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.withContext
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.common.IdGenerator
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.db.r2dbc.DatabaseClient
import org.wfanet.measurement.common.db.r2dbc.ReadContext
import org.wfanet.measurement.common.db.r2dbc.postgres.SerializableErrors.withSerializableErrorRetries
import org.wfanet.measurement.common.generateNewId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportsGrpcKt.BasicReportsCoroutineImplBase
import org.wfanet.measurement.internal.reporting.v2.CreateBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.FailBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.GetBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.InsertBasicReportRequest
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageTokenKt
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequest
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsResponse
import org.wfanet.measurement.internal.reporting.v2.ListReportComputationsRequest
import org.wfanet.measurement.internal.reporting.v2.ListReportComputationsResponse
import org.wfanet.measurement.internal.reporting.v2.ReportComputation
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetResult
import org.wfanet.measurement.internal.reporting.v2.ReportingUnit
import org.wfanet.measurement.internal.reporting.v2.ResultGroup
import org.wfanet.measurement.internal.reporting.v2.ResultGroupQueryMapping
import org.wfanet.measurement.internal.reporting.v2.SetExternalReportIdRequest
import org.wfanet.measurement.internal.reporting.v2.SetReportComputationMeasurementIdRequest
import org.wfanet.measurement.internal.reporting.v2.StreamReportingSetsRequestKt
import org.wfanet.measurement.internal.reporting.v2.basicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.copy
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsResponse
import org.wfanet.measurement.internal.reporting.v2.listReportComputationsResponse
import org.wfanet.measurement.internal.reporting.v2.measurementConsumer
import org.wfanet.measurement.internal.reporting.v2.streamReportingSetsRequest
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.BasicReportProcessedResultsTransformation.buildResultGroups
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.BasicReportResult
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.MeasurementConsumerResult
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.ReportComputationResult
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.basicReportExists
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.getBasicReportByExternalId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.getBasicReportByRequestId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.getMeasurementConsumerByCmmsMeasurementConsumerId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.getReportComputationByExternalId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertBasicReport
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertMeasurementConsumer
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.insertReportComputation
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.measurementConsumerExists
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.readBasicReports
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.readFullReportingSetResults
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.readReportComputations
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.setBasicReportStateToFailed
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.setBasicReportStateToMeasurementsCreated
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.setExternalReportId
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.setReportComputationMeasurementId
import org.wfanet.measurement.reporting.deploy.v2.postgres.readers.ReportingSetReader
import org.wfanet.measurement.reporting.service.api.v2alpha.BasicReportKey
import org.wfanet.measurement.reporting.service.internal.BasicReportAlreadyExistsException
import org.wfanet.measurement.reporting.service.internal.BasicReportInsertValidator
import org.wfanet.measurement.reporting.service.internal.BasicReportNotFoundException
import org.wfanet.measurement.reporting.service.internal.BasicReportStateInvalidException
import org.wfanet.measurement.reporting.service.internal.CampaignGroupInvalidException
import org.wfanet.measurement.reporting.service.internal.GroupingDimensions
import org.wfanet.measurement.reporting.service.internal.ImpressionQualificationFilterMapping
import org.wfanet.measurement.reporting.service.internal.ImpressionQualificationFilterNotFoundException
import org.wfanet.measurement.reporting.service.internal.InvalidFieldValueException
import org.wfanet.measurement.reporting.service.internal.MeasurementConsumerNotFoundException
import org.wfanet.measurement.reporting.service.internal.ReportComputationNotFoundException
import org.wfanet.measurement.reporting.service.internal.ReportComputationStateInvalidException
import org.wfanet.measurement.reporting.service.internal.ReportingSetNotFoundException
import org.wfanet.measurement.reporting.service.internal.ReportingSetValidator
import org.wfanet.measurement.reporting.service.internal.RequiredFieldNotSetException

/**
 * Spanner BasicReports service with ReportingSet references in Postgres.
 *
 * [validateInsertBasicReport] enables completed-insert identity checks and the Report ID
 * requirement. It does not change CreateBasicReport, which assigns its Report later.
 */
class SpannerBasicReportsService(
  private val spannerClient: AsyncDatabaseClient,
  private val postgresClient: DatabaseClient,
  private val impressionQualificationFilterMapping: ImpressionQualificationFilterMapping,
  private val validateInsertBasicReport: Boolean,
  coroutineContext: CoroutineContext = EmptyCoroutineContext,
  private val idGenerator: IdGenerator = IdGenerator.Default,
) : BasicReportsCoroutineImplBase(coroutineContext) {
  private val groupingDimensions =
    GroupingDimensions(impressionQualificationFilterMapping.eventMessageDescriptor)

  private data class ReportingSetExternalKey(
    val cmmsMeasurementConsumerId: String,
    val externalReportingSetId: String,
  )

  private sealed class ReportingSetKey {
    data class Composite(val setExpression: ReportingSet.SetExpression) : ReportingSetKey()

    data class Primitive(val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>) :
      ReportingSetKey()
  }

  override suspend fun getBasicReport(request: GetBasicReportRequest): BasicReport {
    if (request.cmmsMeasurementConsumerId.isEmpty()) {
      throw RequiredFieldNotSetException("cmms_measurement_consumer_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    if (request.externalBasicReportId.isEmpty()) {
      throw RequiredFieldNotSetException("external_basic_report_id")
        .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val (basicReport: BasicReport, reportingSetResults: List<ReportingSetResult>) =
      try {
        spannerClient.readOnlyTransaction().use { txn ->
          val basicReportResult =
            txn.getBasicReportByExternalId(
              cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId,
              externalBasicReportId = request.externalBasicReportId,
            )

          val reportingSetResults: List<ReportingSetResult> =
            txn.getReportingSetResults(basicReportResult)

          basicReportResult.basicReport to reportingSetResults
        }
      } catch (e: BasicReportNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      }

    val campaignGroup =
      getCampaignGroup(request.cmmsMeasurementConsumerId, basicReport.externalCampaignGroupId)

    val response =
      if (basicReport.state != BasicReport.State.SUCCEEDED) {
        basicReport.copy { campaignGroupDisplayName = campaignGroup.displayName }
      } else {
        val campaignGroupReportingSets =
          listReportingSetsByCampaignGroup(
              basicReport.cmmsMeasurementConsumerId,
              basicReport.externalCampaignGroupId,
            )
            .filter { it.filter.isEmpty() }

        basicReport.withResults(campaignGroup, campaignGroupReportingSets, reportingSetResults)
      }
    return if (request.excludeDeprecatedEventGroupSummaries) {
      response.withoutDeprecatedEventGroupSummaries()
    } else {
      response
    }
  }

  override suspend fun listBasicReports(
    request: ListBasicReportsRequest
  ): ListBasicReportsResponse {
    val pageSize =
      if (request.pageSize > 0) {
        if (request.pageSize > MAX_PAGE_SIZE) {
          MAX_PAGE_SIZE
        } else {
          request.pageSize
        }
      } else if (request.pageSize == 0) {
        DEFAULT_PAGE_SIZE
      } else {
        throw InvalidFieldValueException("page_size")
          .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
      }

    val pageToken: ListBasicReportsPageToken? =
      if (request.hasPageToken()) {
        request.pageToken.also {
          // Handle "expired" tokens in old format.
          if (it.lastBasicReport.cmmsMeasurementConsumerId.isEmpty()) {
            throw RequiredFieldNotSetException(
                "page_token.last_basic_report.cmms_measurement_consumer_id"
              )
              .asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
          }
        }
      } else {
        null
      }

    val response = listBasicReportsResponse {
      spannerClient.readOnlyTransaction().use { txn ->
        val basicReportResults: List<BasicReportResult> =
          txn
            .readBasicReports(filter = request.filter, limit = pageSize + 1, pageToken = pageToken)
            .toList()

        val externalCampaignGroupIdsByCmmsMeasurementConsumerId: Map<String, List<String>> =
          basicReportResults.groupBy({ it.basicReport.cmmsMeasurementConsumerId }) {
            it.basicReport.externalCampaignGroupId
          }
        val campaignGroupByExternalKey: Map<ReportingSetExternalKey, ReportingSet> = buildMap {
          for ((cmmsMeasurementConsumerId, externalCampaignGroupIds) in
            externalCampaignGroupIdsByCmmsMeasurementConsumerId) {
            val campaignGroups: List<ReportingSet> =
              getReportingSets(cmmsMeasurementConsumerId, externalCampaignGroupIds.distinct()).map {
                it.reportingSet
              }
            for (campaignGroup in campaignGroups) {
              put(
                ReportingSetExternalKey(
                  cmmsMeasurementConsumerId,
                  campaignGroup.externalReportingSetId,
                ),
                campaignGroup,
              )
            }
          }
        }

        val reportingSetsByCampaignGroupExternalKey:
          MutableMap<ReportingSetExternalKey, List<ReportingSet>> =
          mutableMapOf()

        basicReports +=
          basicReportResults.subList(0, minOf(basicReportResults.size, pageSize)).mapNotNull {
            basicReportResult ->
            val campaignGroupExternalKey =
              ReportingSetExternalKey(
                basicReportResult.basicReport.cmmsMeasurementConsumerId,
                basicReportResult.basicReport.externalCampaignGroupId,
              )
            val campaignGroup = campaignGroupByExternalKey.getValue(campaignGroupExternalKey)

            if (basicReportResult.basicReport.state != BasicReport.State.SUCCEEDED) {
              basicReportResult.basicReport.copy {
                campaignGroupDisplayName = campaignGroup.displayName
              }
            } else {
              try {
                val campaignGroupReportingSets: List<ReportingSet> =
                  reportingSetsByCampaignGroupExternalKey.getOrPut(campaignGroupExternalKey) {
                    listReportingSetsByCampaignGroup(
                        basicReportResult.basicReport.cmmsMeasurementConsumerId,
                        basicReportResult.basicReport.externalCampaignGroupId,
                      )
                      .filter { it.filter.isEmpty() }
                  }

                val reportingSetResults: List<ReportingSetResult> =
                  txn.getReportingSetResults(basicReportResult)

                basicReportResult.basicReport.withResults(
                  campaignGroup,
                  campaignGroupReportingSets,
                  reportingSetResults,
                )
              } catch (e: CancellationException) {
                throw e
              } catch (e: Exception) {
                val basicReportName =
                  BasicReportKey(
                      cmmsMeasurementConsumerId =
                        basicReportResult.basicReport.cmmsMeasurementConsumerId,
                      basicReportId = basicReportResult.basicReport.externalBasicReportId,
                    )
                    .toName()
                logger.log(Level.SEVERE, e) {
                  "Failed to render BasicReport $basicReportName; marking as unreachable"
                }
                unreachableBasicReportCounter.add(1)
                unreachable += basicReportName
                null
              }
            }
          }

        if (basicReportResults.size == pageSize + 1) {
          val lastBasicReportResult = basicReportResults[basicReportResults.lastIndex - 1]

          nextPageToken = listBasicReportsPageToken {
            lastBasicReport =
              ListBasicReportsPageTokenKt.previousPageEnd {
                createTime = lastBasicReportResult.basicReport.createTime
                this.cmmsMeasurementConsumerId =
                  lastBasicReportResult.basicReport.cmmsMeasurementConsumerId
                externalBasicReportId = lastBasicReportResult.basicReport.externalBasicReportId
              }
          }
        }
      }
    }
    // Apply the public caller's projection before the internal response is serialized.
    return if (request.excludeDeprecatedEventGroupSummaries) {
      response.copy {
        basicReports.clear()
        basicReports += response.basicReportsList.map { it.withoutDeprecatedEventGroupSummaries() }
      }
    } else {
      response
    }
  }

  override suspend fun createBasicReport(request: CreateBasicReportRequest): BasicReport {
    try {
      validateReportComputations(request.basicReport, request.reportComputationsList)
      if (request.reportComputationsList.isNotEmpty()) {
        validateMappedReportingSets(request.basicReport, request.reportComputationsList)
      }
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: ReportingSetNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: MeasurementConsumerNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }
    val transactionRunner = spannerClient.readWriteTransaction()

    val (existingBasicReport: BasicReport?, reportingSetResults: List<ReportingSetResult>) =
      try {
        transactionRunner.run { txn ->
          checkReportingSet(request.basicReport)

          val measurementConsumerResult =
            try {
              txn.getMeasurementConsumerByCmmsMeasurementConsumerId(
                request.basicReport.cmmsMeasurementConsumerId
              )
            } catch (_: MeasurementConsumerNotFoundException) {
              val measurementConsumerId =
                idGenerator.generateNewId { id -> txn.measurementConsumerExists(id) }

              val measurementConsumer = measurementConsumer {
                cmmsMeasurementConsumerId = request.basicReport.cmmsMeasurementConsumerId
              }

              // If the Reporting Set exists, then the Measurement Consumer exists so it should be
              // in the Spanner database as well.
              txn.insertMeasurementConsumer(
                measurementConsumerId = measurementConsumerId,
                measurementConsumer = measurementConsumer,
              )

              MeasurementConsumerResult(
                measurementConsumerId = measurementConsumerId,
                measurementConsumer = measurementConsumer,
              )
            }

          val existingBasicReportResult: BasicReportResult? =
            txn.getBasicReportByRequestId(
              measurementConsumerId = measurementConsumerResult.measurementConsumerId,
              createRequestId = request.requestId,
            )

          if (existingBasicReportResult != null) {
            // TODO(world-federation-of-advertisers/cross-media-measurement#5115): Also reject a
            //  replay whose BasicReport differs, and return the original create response.
            // A replay that carries ReportComputations must carry the ones the original request
            // created. A replay planned on the other path, after a rollout change, carries none or
            // the original created none, and it returns the existing BasicReport.
            val storedComputations: List<ReportComputation> =
              txn.readReportComputations(existingBasicReportResult).toList().map {
                it.reportComputation.withoutStoredFields()
              }
            if (
              storedComputations.isNotEmpty() &&
                request.reportComputationsList.isNotEmpty() &&
                storedComputations.groupingBy { it }.eachCount() !=
                  request.reportComputationsList.groupingBy { it.withoutStoredFields() }.eachCount()
            ) {
              throw BasicReportAlreadyExistsException(
                request.basicReport.cmmsMeasurementConsumerId,
                request.basicReport.externalBasicReportId,
              )
            }
            val reportingSetResults: List<ReportingSetResult> =
              txn.getReportingSetResults(existingBasicReportResult)

            existingBasicReportResult.basicReport to reportingSetResults
          } else {
            val basicReportId =
              idGenerator.generateNewId { id ->
                txn.basicReportExists(measurementConsumerResult.measurementConsumerId, id)
              }

            txn.insertBasicReport(
              basicReportId = basicReportId,
              measurementConsumerId = measurementConsumerResult.measurementConsumerId,
              basicReport = request.basicReport,
              state = request.initialState,
              requestId = request.requestId.ifEmpty { null },
            )
            // The BasicReport is new, so the only ReportComputations it has are inserted here.
            val reportComputationIds = mutableSetOf<Long>()
            val externalReportComputationIds = mutableSetOf<Long>()
            for (reportComputation in request.reportComputationsList) {
              val reportComputationId: Long =
                idGenerator.generateNewId { id -> id in reportComputationIds }
              reportComputationIds += reportComputationId
              val externalReportComputationId: Long =
                idGenerator.generateNewId { id -> id in externalReportComputationIds }
              externalReportComputationIds += externalReportComputationId
              txn.insertReportComputation(
                measurementConsumerResult.measurementConsumerId,
                basicReportId,
                reportComputationId,
                reportComputation.copy {
                  this.externalReportComputationId = externalReportComputationId
                  cmmsCreateMeasurementRequestId = UUID.randomUUID().toString()
                },
              )
            }

            null to emptyList()
          }
        }
      } catch (e: BasicReportAlreadyExistsException) {
        throw e.asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
      } catch (e: SpannerException) {
        if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
          throw BasicReportAlreadyExistsException(
              request.basicReport.cmmsMeasurementConsumerId,
              request.basicReport.externalBasicReportId,
            )
            .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
        } else {
          throw e
        }
      } catch (e: MeasurementConsumerNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      } catch (e: ReportingSetNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
        // run doesn't support a NULL return value
      } catch (_: NullPointerException) {
        null to emptyList()
      }

    val campaignGroup =
      getCampaignGroup(
        request.basicReport.cmmsMeasurementConsumerId,
        request.basicReport.externalCampaignGroupId,
      )

    if (existingBasicReport != null) {
      if (existingBasicReport.state != BasicReport.State.SUCCEEDED) {
        return existingBasicReport.copy { campaignGroupDisplayName = campaignGroup.displayName }
      } else {
        val campaignGroupReportingSets =
          listReportingSetsByCampaignGroup(
              existingBasicReport.cmmsMeasurementConsumerId,
              existingBasicReport.externalCampaignGroupId,
            )
            .filter { it.filter.isEmpty() }

        return existingBasicReport.withResults(
          campaignGroup,
          campaignGroupReportingSets,
          reportingSetResults,
        )
      }
    } else {
      val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()

      return request.basicReport.copy {
        campaignGroupDisplayName = campaignGroup.displayName
        createTime = commitTimestamp
        state = request.initialState
      }
    }
  }

  override suspend fun setExternalReportId(request: SetExternalReportIdRequest): BasicReport {
    try {
      validateBasicReportKey(request.cmmsMeasurementConsumerId, request.externalBasicReportId)
      if (request.externalReportId.isEmpty()) {
        throw RequiredFieldNotSetException("external_report_id")
      }
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val transactionRunner = spannerClient.readWriteTransaction()

    val basicReportResult: BasicReportResult =
      try {
        transactionRunner.run { txn ->
          txn
            .getBasicReportByExternalId(
              cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId,
              externalBasicReportId = request.externalBasicReportId,
            )
            .also {
              checkBasicReportState(it, BasicReport.State.CREATED)
              txn.setExternalReportId(
                it.measurementConsumerId,
                it.basicReportId,
                request.externalReportId,
              )
            }
        }
      } catch (e: BasicReportNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: BasicReportStateInvalidException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      }

    val campaignGroup =
      getCampaignGroup(
        request.cmmsMeasurementConsumerId,
        basicReportResult.basicReport.externalCampaignGroupId,
      )

    return basicReportResult.basicReport.copy {
      campaignGroupDisplayName = campaignGroup.displayName
      externalReportId = request.externalReportId
      state = BasicReport.State.REPORT_CREATED
    }
  }

  override suspend fun failBasicReport(request: FailBasicReportRequest): BasicReport {
    try {
      validateBasicReportKey(request.cmmsMeasurementConsumerId, request.externalBasicReportId)
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val transactionRunner = spannerClient.readWriteTransaction()

    val basicReportResult: BasicReportResult =
      try {
        transactionRunner.run { txn ->
          txn
            .getBasicReportByExternalId(
              cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId,
              externalBasicReportId = request.externalBasicReportId,
            )
            .also {
              if (it.basicReport.state !in FAILABLE_STATES) {
                throw BasicReportStateInvalidException(
                  request.cmmsMeasurementConsumerId,
                  request.externalBasicReportId,
                  it.basicReport.state,
                )
              }
              txn.setBasicReportStateToFailed(it.measurementConsumerId, it.basicReportId)
            }
        }
      } catch (e: BasicReportNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      } catch (e: BasicReportStateInvalidException) {
        throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
      }

    val campaignGroup =
      getCampaignGroup(
        request.cmmsMeasurementConsumerId,
        basicReportResult.basicReport.externalCampaignGroupId,
      )

    return basicReportResult.basicReport.copy {
      campaignGroupDisplayName = campaignGroup.displayName
      state = BasicReport.State.FAILED
    }
  }

  override suspend fun listReportComputations(
    request: ListReportComputationsRequest
  ): ListReportComputationsResponse {
    try {
      validateBasicReportKey(request.cmmsMeasurementConsumerId, request.externalBasicReportId)
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    val reportComputations: List<ReportComputation> =
      try {
        spannerClient.readOnlyTransaction().use { txn ->
          val basicReportResult: BasicReportResult =
            txn.getBasicReportByExternalId(
              cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId,
              externalBasicReportId = request.externalBasicReportId,
            )
          txn.readReportComputations(basicReportResult).map { it.reportComputation }.toList()
        }
      } catch (e: BasicReportNotFoundException) {
        throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
      }

    return listReportComputationsResponse { this.reportComputations += reportComputations }
  }

  override suspend fun setReportComputationMeasurementId(
    request: SetReportComputationMeasurementIdRequest
  ): ReportComputation {
    try {
      validateBasicReportKey(request.cmmsMeasurementConsumerId, request.externalBasicReportId)
      if (request.externalReportComputationId == 0L) {
        throw RequiredFieldNotSetException("external_report_computation_id")
      }
      if (request.cmmsMeasurementId.isEmpty()) {
        throw RequiredFieldNotSetException("cmms_measurement_id")
      }
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    }

    return try {
      spannerClient.readWriteTransaction().run { txn ->
        val basicReportResult: BasicReportResult =
          txn.getBasicReportByExternalId(
            cmmsMeasurementConsumerId = request.cmmsMeasurementConsumerId,
            externalBasicReportId = request.externalBasicReportId,
          )
        val reportComputationResult: ReportComputationResult =
          txn.getReportComputationByExternalId(
            basicReportResult,
            request.externalReportComputationId,
          )
            ?: throw ReportComputationNotFoundException(
              request.cmmsMeasurementConsumerId,
              request.externalBasicReportId,
              request.externalReportComputationId,
            )
        val reportComputation: ReportComputation = reportComputationResult.reportComputation

        if (reportComputation.cmmsMeasurementId == request.cmmsMeasurementId) {
          reportComputation
        } else {
          // Checked first, since setting the last ID also moves the BasicReport on.
          if (reportComputation.cmmsMeasurementId.isNotEmpty()) {
            throw ReportComputationStateInvalidException(
              request.cmmsMeasurementConsumerId,
              request.externalBasicReportId,
              request.externalReportComputationId,
              "cmms_measurement_id is already set to a different value",
            )
          }
          checkBasicReportState(basicReportResult, BasicReport.State.CREATED_MULTIMEASUREMENT)
          txn.setReportComputationMeasurementId(
            basicReportResult.measurementConsumerId,
            basicReportResult.basicReportId,
            reportComputationResult.reportComputationId,
            request.cmmsMeasurementId,
          )
          // Setting the last missing ID moves the BasicReport on in the same transaction, so its
          // state cannot lag its ReportComputations. The read does not see the buffered write.
          val othersSet: Boolean =
            txn.readReportComputations(basicReportResult).toList().all {
              it.reportComputationId == reportComputationResult.reportComputationId ||
                it.reportComputation.cmmsMeasurementId.isNotEmpty()
            }
          if (othersSet) {
            txn.setBasicReportStateToMeasurementsCreated(
              basicReportResult.measurementConsumerId,
              basicReportResult.basicReportId,
            )
          }
          reportComputation.copy { cmmsMeasurementId = request.cmmsMeasurementId }
        }
      }
    } catch (e: BasicReportNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: ReportComputationNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    } catch (e: BasicReportStateInvalidException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: ReportComputationStateInvalidException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }
  }

  /** @throws RequiredFieldNotSetException */
  private fun validateBasicReportKey(
    cmmsMeasurementConsumerId: String,
    externalBasicReportId: String,
  ) {
    if (cmmsMeasurementConsumerId.isEmpty()) {
      throw RequiredFieldNotSetException("cmms_measurement_consumer_id")
    }
    if (externalBasicReportId.isEmpty()) {
      throw RequiredFieldNotSetException("external_basic_report_id")
    }
  }

  /**
   * Validates the [ReportComputation]s of a `CreateBasicReportRequest` for [basicReport].
   *
   * @throws InvalidFieldValueException
   */
  private fun validateReportComputations(
    basicReport: BasicReport,
    reportComputations: List<ReportComputation>,
  ) {
    val resultGroupSpecCount: Int = basicReport.details.resultGroupSpecsCount
    val impressionQualificationFilterIds: Set<String> =
      basicReport.details.effectiveImpressionQualificationFiltersList
        .map { it.externalImpressionQualificationFilterId }
        .toSet()
    for ((index, reportComputation) in reportComputations.withIndex()) {
      val fieldPath = "report_computations[$index]"
      if (reportComputation.externalReportComputationId != 0L) {
        throw InvalidFieldValueException("$fieldPath.external_report_computation_id") {
          "$it must not be set"
        }
      }
      if (reportComputation.cmmsCreateMeasurementRequestId.isNotEmpty()) {
        throw InvalidFieldValueException("$fieldPath.cmms_create_measurement_request_id") {
          "$it must not be set"
        }
      }
      if (reportComputation.cmmsMeasurementId.isNotEmpty()) {
        throw InvalidFieldValueException("$fieldPath.cmms_measurement_id") { "$it must not be set" }
      }
      if (reportComputation.multimeasurement.isEmpty) {
        throw InvalidFieldValueException("$fieldPath.multimeasurement") { "$it is not set" }
      }
      val multimeasurement: Measurement.MultiMeasurement =
        try {
          Measurement.MultiMeasurement.parseFrom(reportComputation.multimeasurement)
        } catch (e: InvalidProtocolBufferException) {
          throw InvalidFieldValueException("$fieldPath.multimeasurement", e) {
            "$it is not a valid Multimeasurement"
          }
        }
      if (reportComputation.mappingsList.isEmpty()) {
        throw InvalidFieldValueException("$fieldPath.mappings") { "$it is empty" }
      }
      for ((mappingIndex, mapping) in reportComputation.mappingsList.withIndex()) {
        val mappingPath = "$fieldPath.mappings[$mappingIndex]"
        if (mapping.queryId.isEmpty()) {
          throw InvalidFieldValueException("$mappingPath.query_id") { "$it is not set" }
        }
        if (mapping.slotCase == ResultGroupQueryMapping.SlotCase.SLOT_NOT_SET) {
          throw InvalidFieldValueException("$mappingPath.slot") { "$it is not set" }
        }
        // The mapping decides where results are written, so it must point into this BasicReport.
        if (mapping.resultGroupSpecIndex !in 0 until resultGroupSpecCount) {
          throw InvalidFieldValueException("$mappingPath.result_group_spec_index") {
            "$it is not the index of a ResultGroupSpec of the BasicReport"
          }
        }
        if (mapping.externalImpressionQualificationFilterId !in impressionQualificationFilterIds) {
          throw InvalidFieldValueException(
            "$mappingPath.external_impression_qualification_filter_id"
          ) {
            "$it is not an effective impression qualification filter of the BasicReport"
          }
        }
      }
      validateMappedQueries(fieldPath, reportComputation, multimeasurement)
    }
  }

  /**
   * Validates that the mappings of [reportComputation] cover exactly the queries of
   * [multimeasurement], with no mapping repeated.
   *
   * @throws InvalidFieldValueException
   */
  private fun validateMappedQueries(
    fieldPath: String,
    reportComputation: ReportComputation,
    multimeasurement: Measurement.MultiMeasurement,
  ) {
    val queryIds: Set<String> = multimeasurement.queriesList.map { it.id }.toSet()
    val mappedQueryIds: Set<String> = reportComputation.mappingsList.map { it.queryId }.toSet()
    for ((mappingIndex, mapping) in reportComputation.mappingsList.withIndex()) {
      if (mapping.queryId !in queryIds) {
        throw InvalidFieldValueException("$fieldPath.mappings[$mappingIndex].query_id") {
          "$it is not a query of the multimeasurement"
        }
      }
    }
    val unmappedQueryIds: Set<String> = queryIds - mappedQueryIds
    if (unmappedQueryIds.isNotEmpty()) {
      throw InvalidFieldValueException("$fieldPath.mappings") {
        "$it has no mapping for queries $unmappedQueryIds"
      }
    }
    if (reportComputation.mappingsList.toSet().size != reportComputation.mappingsCount) {
      throw InvalidFieldValueException("$fieldPath.mappings") { "$it repeats a mapping" }
    }
  }

  /**
   * Validates that the `ReportingSet` each mapping of [reportComputations] writes under belongs to
   * the mapping's `ResultGroupSpec` of [basicReport]: for a component, the primitive `ReportingSet`
   * of one of its `ReportingUnit` components; for the reporting unit, the union of all of them; for
   * a component union, the union of some but not all of them. These are the `ReportingSet`s that
   * `GetBasicReport` reads the `ResultGroupSpec`'s results from.
   *
   * Assumes [validateReportComputations] has passed.
   *
   * @throws InvalidFieldValueException
   * @throws ReportingSetNotFoundException
   */
  private suspend fun validateMappedReportingSets(
    basicReport: BasicReport,
    reportComputations: List<ReportComputation>,
  ) {
    val campaignGroup: ReportingSet =
      getCampaignGroup(basicReport.cmmsMeasurementConsumerId, basicReport.externalCampaignGroupId)
    val primitiveInfoByDataProviderId:
      Map<String, BasicReportProcessedResultsTransformation.PrimitiveInfo> =
      primitiveInfoByDataProviderId(
        campaignGroup,
        reportingSetIdByKey(
          listReportingSetsByCampaignGroup(
            basicReport.cmmsMeasurementConsumerId,
            basicReport.externalCampaignGroupId,
          )
        ),
      )
    // The primitive ReportingSet of each ReportingUnit component, by ResultGroupSpec index.
    val componentReportingSetIds: List<Set<String>> =
      basicReport.details.resultGroupSpecsList.map { resultGroupSpec ->
        val reportingUnit = resultGroupSpec.reportingUnit
        when (reportingUnit.componentsCase) {
          ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS ->
            reportingUnit.dataProviderKeys.dataProviderKeysList
              .mapNotNull { primitiveInfoByDataProviderId[it.cmmsDataProviderId] }
              .map { it.externalReportingSetId }
              .toSet()
          ReportingUnit.ComponentsCase.REPORTING_SET_KEYS ->
            reportingUnit.reportingSetKeys.reportingSetKeysList
              .map { it.externalReportingSetId }
              .toSet()
          ReportingUnit.ComponentsCase.COMPONENTS_NOT_SET,
          null -> emptySet()
        }
      }

    val reportingSetById: Map<String, ReportingSet> =
      getReportingSets(
          basicReport.cmmsMeasurementConsumerId,
          reportComputations
            .flatMap { it.mappingsList }
            .map { it.slotReportingSet.externalReportingSetId }
            .distinct(),
        )
        .associate { it.reportingSet.externalReportingSetId to it.reportingSet }

    for ((index, reportComputation) in reportComputations.withIndex()) {
      for ((mappingIndex, mapping) in reportComputation.mappingsList.withIndex()) {
        val externalReportingSetId: String = mapping.slotReportingSet.externalReportingSetId
        val components: Set<String> = componentReportingSetIds[mapping.resultGroupSpecIndex]
        val unionOperandIds: Set<String>? =
          reportingSetById.getValue(externalReportingSetId).unionOperandIds()
        val belongs: Boolean =
          when (mapping.slotCase) {
            ResultGroupQueryMapping.SlotCase.COMPONENT -> externalReportingSetId in components
            ResultGroupQueryMapping.SlotCase.REPORTING_UNIT ->
              components.isNotEmpty() && unionOperandIds == components
            ResultGroupQueryMapping.SlotCase.COMPONENT_UNION ->
              unionOperandIds != null &&
                unionOperandIds.size in 2 until components.size &&
                components.containsAll(unionOperandIds)
            ResultGroupQueryMapping.SlotCase.SLOT_NOT_SET,
            null -> error("Slot is not set")
          }
        if (!belongs) {
          val slotField: String =
            when (mapping.slotCase) {
              ResultGroupQueryMapping.SlotCase.COMPONENT -> "component"
              ResultGroupQueryMapping.SlotCase.REPORTING_UNIT -> "reporting_unit"
              else -> "component_union"
            }
          throw InvalidFieldValueException(
            "report_computations[$index].mappings[$mappingIndex].$slotField"
          ) {
            "$it is not a ReportingSet of ResultGroupSpec ${mapping.resultGroupSpecIndex}"
          }
        }
      }
    }
  }

  /** The `ReportingSet` of the slot of [this]. */
  private val ResultGroupQueryMapping.slotReportingSet: ResultGroupQueryMapping.ReportingSet
    get() =
      when (slotCase) {
        ResultGroupQueryMapping.SlotCase.REPORTING_UNIT -> reportingUnit
        ResultGroupQueryMapping.SlotCase.COMPONENT -> component
        ResultGroupQueryMapping.SlotCase.COMPONENT_UNION -> componentUnion
        ResultGroupQueryMapping.SlotCase.SLOT_NOT_SET,
        null -> error("Slot is not set")
      }

  /**
   * Returns the IDs of the `ReportingSet`s [this] is a union of: itself if it is primitive, or the
   * operands of its composite if that uses only [ReportingSet.SetExpression.Operation.UNION].
   * Returns `null` for any other composite.
   */
  private fun ReportingSet.unionOperandIds(): Set<String>? {
    if (!hasComposite()) {
      return setOf(externalReportingSetId)
    }
    val operandIds = mutableSetOf<String>()
    fun addOperands(expression: ReportingSet.SetExpression): Boolean {
      if (expression.operation != ReportingSet.SetExpression.Operation.UNION) {
        return false
      }
      for (operand in listOf(expression.lhs, expression.rhs)) {
        when (operand.operandCase) {
          ReportingSet.SetExpression.Operand.OperandCase.EXTERNAL_REPORTING_SET_ID ->
            operandIds += operand.externalReportingSetId
          ReportingSet.SetExpression.Operand.OperandCase.EXPRESSION ->
            if (!addOperands(operand.expression)) {
              return false
            }
          ReportingSet.SetExpression.Operand.OperandCase.OPERAND_NOT_SET,
          null -> {}
        }
      }
      return true
    }
    return if (addOperands(composite)) operandIds else null
  }

  /** Returns the external ID of each of [reportingSets] by its [ReportingSetKey]. */
  private fun reportingSetIdByKey(reportingSets: List<ReportingSet>): Map<ReportingSetKey, String> =
    reportingSets.associate {
      if (it.hasComposite()) {
        ReportingSetKey.Composite(setExpression = it.composite) to it.externalReportingSetId
      } else {
        ReportingSetKey.Primitive(eventGroupKeys = it.primitive.eventGroupKeysList.toSet()) to
          it.externalReportingSetId
      }
    }

  /**
   * Returns the primitive `ReportingSet` of each `DataProvider` of [campaignGroup]: the one, among
   * those in [campaignGroupReportingSetIdByReportingSetKey], whose `EventGroup`s are exactly that
   * `DataProvider`'s `EventGroup`s in [campaignGroup].
   */
  private fun primitiveInfoByDataProviderId(
    campaignGroup: ReportingSet,
    campaignGroupReportingSetIdByReportingSetKey: Map<ReportingSetKey, String>,
  ): Map<String, BasicReportProcessedResultsTransformation.PrimitiveInfo> {
    val eventGroupKeysByDataProviderId: Map<String, List<ReportingSet.Primitive.EventGroupKey>> =
      campaignGroup.primitive.eventGroupKeysList.groupBy { it.cmmsDataProviderId }

    return buildMap {
      for (dataProviderId in eventGroupKeysByDataProviderId.keys) {
        val primitiveEventGroupKeys =
          eventGroupKeysByDataProviderId.getValue(dataProviderId).toSet()
        val reportingSetKey = ReportingSetKey.Primitive(eventGroupKeys = primitiveEventGroupKeys)

        if (campaignGroupReportingSetIdByReportingSetKey.containsKey(reportingSetKey)) {
          put(
            dataProviderId,
            BasicReportProcessedResultsTransformation.PrimitiveInfo(
              eventGroupKeys = primitiveEventGroupKeys,
              externalReportingSetId =
                campaignGroupReportingSetIdByReportingSetKey.getValue(reportingSetKey),
            ),
          )
        }
      }
    }
  }

  /** Returns [this] without the fields storage sets, as a `CreateBasicReportRequest` carries it. */
  private fun ReportComputation.withoutStoredFields(): ReportComputation = copy {
    clearCmmsMeasurementConsumerId()
    clearExternalBasicReportId()
    clearExternalReportComputationId()
    clearCmmsCreateMeasurementRequestId()
    clearCmmsMeasurementId()
  }

  /** @throws BasicReportStateInvalidException if the BasicReport is not in [expectedState]. */
  private fun checkBasicReportState(
    basicReportResult: BasicReportResult,
    expectedState: BasicReport.State,
  ) {
    val basicReport: BasicReport = basicReportResult.basicReport
    if (basicReport.state != expectedState) {
      throw BasicReportStateInvalidException(
        basicReport.cmmsMeasurementConsumerId,
        basicReport.externalBasicReportId,
        basicReport.state,
      )
    }
  }

  override suspend fun insertBasicReport(request: InsertBasicReportRequest): BasicReport {
    try {
      validateBasicReport(request.basicReport)
      if (validateInsertBasicReport) {
        val reportingSetValidator =
          ReportingSetValidator(request.basicReport.cmmsMeasurementConsumerId) { ids ->
            getReportingSets(request.basicReport.cmmsMeasurementConsumerId, ids).map {
              it.reportingSet
            }
          }
        BasicReportInsertValidator(reportingSetValidator).validate(request.basicReport)
      }
    } catch (e: RequiredFieldNotSetException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: InvalidFieldValueException) {
      throw e.asStatusRuntimeException(Status.Code.INVALID_ARGUMENT)
    } catch (e: ReportingSetNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: CampaignGroupInvalidException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: ImpressionQualificationFilterNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.NOT_FOUND)
    }

    val transactionRunner = spannerClient.readWriteTransaction()

    try {
      transactionRunner.run { txn ->
        checkReportingSet(request.basicReport)

        val measurementConsumerResult =
          try {
            txn.getMeasurementConsumerByCmmsMeasurementConsumerId(
              request.basicReport.cmmsMeasurementConsumerId
            )
          } catch (_: MeasurementConsumerNotFoundException) {
            val measurementConsumerId =
              idGenerator.generateNewId { id -> txn.measurementConsumerExists(id) }

            val measurementConsumer = measurementConsumer {
              cmmsMeasurementConsumerId = request.basicReport.cmmsMeasurementConsumerId
            }

            // If the Reporting Set exists, then the Measurement Consumer exists so it should be
            // in the Spanner database as well.
            txn.insertMeasurementConsumer(
              measurementConsumerId = measurementConsumerId,
              measurementConsumer = measurementConsumer,
            )

            MeasurementConsumerResult(
              measurementConsumerId = measurementConsumerId,
              measurementConsumer = measurementConsumer,
            )
          }

        val basicReportId =
          idGenerator.generateNewId { id ->
            txn.basicReportExists(measurementConsumerResult.measurementConsumerId, id)
          }

        txn.insertBasicReport(
          basicReportId = basicReportId,
          measurementConsumerId = measurementConsumerResult.measurementConsumerId,
          basicReport = request.basicReport,
          state = BasicReport.State.SUCCEEDED,
          requestId = null,
        )
      }
    } catch (e: SpannerException) {
      if (e.errorCode == ErrorCode.ALREADY_EXISTS) {
        throw BasicReportAlreadyExistsException(
            request.basicReport.cmmsMeasurementConsumerId,
            request.basicReport.externalBasicReportId,
          )
          .asStatusRuntimeException(Status.Code.ALREADY_EXISTS)
      } else {
        throw e
      }
    } catch (e: MeasurementConsumerNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    } catch (e: ReportingSetNotFoundException) {
      throw e.asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
    }

    val commitTimestamp: Timestamp = transactionRunner.getCommitTimestamp().toProto()

    val campaignGroup =
      getCampaignGroup(
        request.basicReport.cmmsMeasurementConsumerId,
        request.basicReport.externalCampaignGroupId,
      )

    return request.basicReport.copy {
      campaignGroupDisplayName = campaignGroup.displayName
      createTime = commitTimestamp
      state = BasicReport.State.SUCCEEDED
    }
  }

  /**
   * Checks whether the basic report is valid.
   *
   * @throws RequiredFieldNotSetException
   * @throws ImpressionQualificationFilterNotFoundException
   */
  private fun validateBasicReport(basicReport: BasicReport) {
    if (basicReport.cmmsMeasurementConsumerId.isEmpty()) {
      throw RequiredFieldNotSetException("cmms_measurement_consumer_id")
    }

    if (basicReport.externalBasicReportId.isEmpty()) {
      throw RequiredFieldNotSetException("external_basic_report_id")
    }

    if (basicReport.externalCampaignGroupId.isEmpty()) {
      throw RequiredFieldNotSetException("external_campaign_group_id")
    }

    if (!basicReport.hasDetails()) {
      throw RequiredFieldNotSetException("details")
    }

    if (!basicReport.hasResultDetails()) {
      throw RequiredFieldNotSetException("result_details")
    }

    if (validateInsertBasicReport && basicReport.externalReportId.isEmpty()) {
      throw RequiredFieldNotSetException("external_report_id")
    }

    basicReport.resultDetails.resultGroupsList.forEachIndexed { resultGroupIndex, resultGroup ->
      resultGroup.resultsList.forEachIndexed { resultIndex, result ->
        val componentSummaryListPath =
          "result_details.result_groups[$resultGroupIndex].results[$resultIndex]" +
            ".metadata.reporting_unit_summary.reporting_unit_component_summary"
        result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.forEachIndexed {
          componentIndex,
          componentSummary ->
          if (componentSummary.externalReportingSetId.isEmpty()) {
            throw RequiredFieldNotSetException(
              "$componentSummaryListPath[$componentIndex].external_reporting_set_id"
            )
          }
        }
        result.metricSet.reportingSetComponentsList.forEachIndexed { componentIndex, component ->
          if (component.externalReportingSetId.isEmpty()) {
            throw RequiredFieldNotSetException(
              "result_details.result_groups[$resultGroupIndex].results[$resultIndex]" +
                ".metric_set.reporting_set_components[$componentIndex].external_reporting_set_id"
            )
          }
        }
      }
    }

    for (impressionQualificationFilter in basicReport.details.impressionQualificationFiltersList) {
      if (
        impressionQualificationFilter.externalImpressionQualificationFilterId.isNotEmpty() &&
          impressionQualificationFilterMapping.getImpressionQualificationByExternalId(
            impressionQualificationFilter.externalImpressionQualificationFilterId
          ) == null
      ) {
        throw ImpressionQualificationFilterNotFoundException(
          impressionQualificationFilter.externalImpressionQualificationFilterId
        )
      }
    }
  }

  /**
   * Reads a [ReportingSet] using Postgres.
   *
   * @throws ReportingSetNotFoundException
   */
  private suspend fun checkReportingSet(basicReport: BasicReport) {
    getReportingSets(
      basicReport.cmmsMeasurementConsumerId,
      listOf(basicReport.externalCampaignGroupId),
    )
  }

  /** Reads CampaignGroup */
  private suspend fun getCampaignGroup(
    cmmsMeasurementConsumerId: String,
    externalCampaignGroupId: String,
  ): ReportingSet {
    val reportingSetResult: ReportingSetReader.Result =
      getReportingSets(cmmsMeasurementConsumerId, listOf(externalCampaignGroupId)).single()

    return reportingSetResult.reportingSet
  }

  /**
   * Reads [ReportingSet]s using Postgres.
   *
   * @throws ReportingSetNotFoundException
   */
  private suspend fun getReportingSets(
    cmmsMeasurementConsumerId: String,
    externalReportingSetIds: List<String>,
  ): List<ReportingSetReader.Result> {
    var postgresReadContext: ReadContext? = null
    return try {
      if (externalReportingSetIds.isEmpty()) {
        return emptyList()
      }

      postgresReadContext = postgresClient.readTransaction()

      ReportingSetReader(postgresReadContext)
        .batchGetReportingSets(
          batchGetReportingSetsRequest {
            this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
            this.externalReportingSetIds += externalReportingSetIds
          }
        )
        .withSerializableErrorRetries()
        .toList()
    } finally {
      // Returning the borrowed connection must finish even when the lookup was cancelled.
      withContext(NonCancellable) { postgresReadContext?.close() }
    }
  }

  private suspend fun listReportingSetsByCampaignGroup(
    cmmsMeasurementConsumerId: String,
    externalCampaignGroupId: String,
  ): List<ReportingSet> {
    var postgresReadContext: ReadContext? = null
    return try {
      postgresReadContext = postgresClient.readTransaction()

      ReportingSetReader(postgresReadContext)
        .readReportingSets(
          streamReportingSetsRequest {
            filter =
              StreamReportingSetsRequestKt.filter {
                this.cmmsMeasurementConsumerId = cmmsMeasurementConsumerId
                this.externalCampaignGroupId = externalCampaignGroupId
              }
            limit = Int.MAX_VALUE
          }
        )
        .withSerializableErrorRetries()
        .map { it.reportingSet }
        .toList()
    } finally {
      // Returning the borrowed connection must finish even when the lookup was cancelled.
      withContext(NonCancellable) { postgresReadContext?.close() }
    }
  }

  private suspend fun AsyncDatabaseClient.ReadContext.getReportingSetResults(
    basicReportResult: BasicReportResult
  ): List<ReportingSetResult> {
    val reportResultId: Long? = basicReportResult.reportResultId
    return if (
      reportResultId != null && basicReportResult.basicReport.state == BasicReport.State.SUCCEEDED
    ) {
      readFullReportingSetResults(
          impressionQualificationFilterMapping,
          groupingDimensions,
          basicReportResult.measurementConsumerId,
          reportResultId,
        )
        .map { it.reportingSetResult }
        .toList()
    } else {
      emptyList()
    }
  }

  /** Omits legacy membership copies while preserving the canonical ReportingSet references. */
  @Suppress("DEPRECATION") // The projection removes the deprecated compatibility field.
  private fun BasicReport.withoutDeprecatedEventGroupSummaries(): BasicReport {
    if (!hasResultDetails()) return this
    val source = this
    return copy {
      resultDetails =
        source.resultDetails.copy {
          resultGroups.clear()
          resultGroups +=
            source.resultDetails.resultGroupsList.map { group ->
              group.copy {
                results.clear()
                results +=
                  group.resultsList.map { result ->
                    if (!result.hasMetadata() || !result.metadata.hasReportingUnitSummary()) {
                      result
                    } else
                      result.copy {
                        metadata =
                          result.metadata.copy {
                            reportingUnitSummary =
                              result.metadata.reportingUnitSummary.copy {
                                reportingUnitComponentSummary.clear()
                                reportingUnitComponentSummary +=
                                  result.metadata.reportingUnitSummary
                                    .reportingUnitComponentSummaryList
                                    .map { it.copy { eventGroupSummaries.clear() } }
                              }
                          }
                      }
                  }
              }
            }
        }
    }
  }

  private fun BasicReport.withResults(
    campaignGroup: ReportingSet,
    campaignGroupReportingSets: List<ReportingSet>,
    reportingSetResults: List<ReportingSetResult>,
  ): BasicReport {
    val source = this
    return source.copy {
      campaignGroupDisplayName = campaignGroup.displayName

      if (reportingSetResults.isNotEmpty()) {
        resultDetails = basicReportResultDetails {
          resultGroups +=
            transformReportResultIntoResultGroups(
              source,
              reportingSetResults,
              campaignGroup,
              campaignGroupReportingSets,
            )
        }
      }
    }
  }

  private fun transformReportResultIntoResultGroups(
    basicReport: BasicReport,
    reportingSetResults: Iterable<ReportingSetResult>,
    campaignGroup: ReportingSet,
    campaignGroupReportingSets: List<ReportingSet>,
  ): List<ResultGroup> {
    val campaignGroupReportingSetIdByReportingSetKey: Map<ReportingSetKey, String> =
      reportingSetIdByKey(campaignGroupReportingSets)

    val primitiveInfoByDataProviderId:
      Map<String, BasicReportProcessedResultsTransformation.PrimitiveInfo> =
      primitiveInfoByDataProviderId(campaignGroup, campaignGroupReportingSetIdByReportingSetKey)

    val compositeReportingSetIdBySetExpression: Map<ReportingSet.SetExpression, String> = buildMap {
      campaignGroupReportingSetIdByReportingSetKey
        .filter { it.key is ReportingSetKey.Composite }
        .forEach { put((it.key as ReportingSetKey.Composite).setExpression, it.value) }
    }

    // Any ReportingSetResult that references an external_reporting_set_id not in the
    // BasicReport's expected primitive/composite set is data corruption -- not a
    // legitimate coverage gap -- and rendering it would drop the corruption silently.
    // Refuse to render so the caller-side unreachable classifier picks it up.
    // Legitimate partial coverage (all referenced IDs are expected but some window/IQF
    // buckets lack data) is handled by per-window containsKey guards in
    // BasicReportProcessedResultsTransformation.buildResults and still renders.
    // The `isNotEmpty()` filter on the actual ReportingSetResult set below guards the
    // ReportingSetResult side, where
    // `Dimension.external_reporting_set_id` is `Required` in proto3 but not wire-enforced. A
    // blank field there is a distinct upstream data-quality issue, not ReportingSet
    // corruption, and must not be misclassified as an unexpected ID. The expected set
    // itself is built from server-minted DB rows plus the caller's own explicit references,
    // both of which are guaranteed non-empty upstream, so no matching filter is needed there.
    //
    // Two sources of legitimately-expected external_reporting_set_ids:
    //   1. Children of this BasicReport's campaign group -- covers the classic path (caller-
    //      supplied campaign group with per-primitive and per-composite children) and the
    //      synthesized-campaign-group path's server-minted composites over the caller's
    //      reporting_unit components. Server-minted composites get
    //      `campaign_group = <this campaign group>` in
    //      BasicReportTransformations.buildUnionCompositeReportingSet (line 794), so they
    //      land in listReportingSetsByCampaignGroup's output. If that assignment ever
    //      changes -- e.g. minted composites start using a different or empty
    //      campaign_group -- this pre-check needs to add them to (2)'s enumeration too.
    //   2. The `reporting_unit.reportingSetKeys` references on this BasicReport's own
    //      resultGroupSpecs. In the custom-groups synthesis path these are user-supplied
    //      ReportingSets with `campaign_group = ""` (per the design convention), so they are
    //      NOT children of the synthesized campaign group and would be missing from (1).
    //      In the classic path they usually coincide with (1) but can also be off-
    //      recommendation ReportingSets outside this campaign group.
    val expectedReportingSetIds: Set<String> = buildSet {
      addAll(campaignGroupReportingSetIdByReportingSetKey.values)
      for (resultGroupSpec in basicReport.details.resultGroupSpecsList) {
        for (reportingSetKey in
          resultGroupSpec.reportingUnit.reportingSetKeys.reportingSetKeysList) {
          add(reportingSetKey.externalReportingSetId)
        }
      }
    }
    val unexpectedReportingSetIds: Set<String> =
      reportingSetResults
        .map { it.dimension.externalReportingSetId }
        .filter { it.isNotEmpty() && it !in expectedReportingSetIds }
        .toSet()
    if (unexpectedReportingSetIds.isNotEmpty()) {
      error(
        "BasicReport ${basicReport.cmmsMeasurementConsumerId}/" +
          "${basicReport.externalBasicReportId} has ReportingSetResults " +
          "referencing external_reporting_set_ids not in the campaign group's " +
          "expected set: $unexpectedReportingSetIds"
      )
    }

    // A multimeasurement BasicReport, which has no Report, has no result for a suppressed row, so
    // the requested rows are filled in. A Report has a result for every row.
    val supportedGroupings: Collection<ReportingSetResult.Dimension.Grouping> =
      if (basicReport.externalReportId.isEmpty()) {
        groupingDimensions.groupingByFingerprint.values
      } else {
        emptyList()
      }
    return buildResultGroups(
      basicReport,
      reportingSetResults,
      primitiveInfoByDataProviderId,
      compositeReportingSetIdBySetExpression,
      supportedGroupings,
    )
  }

  companion object {
    private const val DEFAULT_PAGE_SIZE = 10
    private const val MAX_PAGE_SIZE = 25

    private val CreateBasicReportRequest.initialState: BasicReport.State
      get() =
        if (reportComputationsCount > 0) {
          BasicReport.State.CREATED_MULTIMEASUREMENT
        } else {
          BasicReport.State.CREATED
        }

    /** States from which a [BasicReport] can transition to [BasicReport.State.FAILED]. */
    private val FAILABLE_STATES =
      setOf(
        BasicReport.State.CREATED,
        BasicReport.State.CREATED_MULTIMEASUREMENT,
        BasicReport.State.MEASUREMENTS_CREATED,
        BasicReport.State.REPORT_CREATED,
        BasicReport.State.UNPROCESSED_RESULTS_READY,
      )

    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private val unreachableBasicReportCounter: LongCounter =
      Instrumentation.meter
        .counterBuilder("${Instrumentation.ROOT_NAMESPACE}.reporting.unreachable_basic_reports")
        .setUnit("{basic_report}")
        .setDescription(
          "BasicReports that could not be rendered on the read path and were returned as unreachable"
        )
        .build()
  }
}
