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

package org.wfanet.measurement.edpaggregator.validation

import io.opentelemetry.api.common.Attributes
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Duration
import java.util.UUID
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.TimeSource
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponse
import org.wfanet.measurement.api.v2alpha.EventGroupKt.entityKey
import org.wfanet.measurement.api.v2alpha.ImpressionQueryKt
import org.wfanet.measurement.api.v2alpha.ImpressionQueryKt.entity
import org.wfanet.measurement.api.v2alpha.dataProviderImpressionQueryRequest
import org.wfanet.measurement.api.v2alpha.impressionQuery
import org.wfanet.measurement.common.toDuration
import org.wfanet.measurement.config.edpaggregator.DataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.DataProviderValidationConfigs

/**
 * Orchestrates per-DataProvider impression validation for a report.
 *
 * For each opted-in DataProvider, builds a validation request from the report's per-EDP impression
 * data, calls the DataProvider's cloud function via [ValidationCloudFunctionClient], evaluates the
 * response using [ToleranceEvaluator], and reports a [ReportValidationResult.FAILED] result when a
 * deviation exceeds the configured failure threshold. Callers decide what a failed result does.
 *
 * @param configs per-DataProvider validation configurations.
 * @param client HTTP client for calling cloud functions.
 * @param logMeasurementValues Whether to include measurement values in diagnostic logs.
 * @param metrics OpenTelemetry metrics.
 */
class EdpValidationPostProcessor(
  private val configs: DataProviderValidationConfigs,
  private val client: ValidationCloudFunctionClient,
  private val logMeasurementValues: Boolean,
  private val metrics: EdpValidationMetrics = EdpValidationMetrics(),
) {

  /**
   * An entity in the `DataProvider`'s system whose impressions a query counts.
   *
   * @param entityType type of entity (e.g. "campaign").
   * @param entityId identifier of the entity in the `DataProvider`'s system (e.g. a campaign ID).
   * @param eventGroup resource name of an `EventGroup` whose entity key is this entity, or empty.
   */
  data class Entity(val entityType: String, val entityId: String, val eventGroup: String)

  /**
   * Per-DataProvider impression data extracted from a report for validation.
   *
   * @param dataProviderName resource name of the `DataProvider`.
   * @param entities entities whose impressions [reportedImpressions] counts. The query counts
   *   impressions across all of them combined.
   * @param startTimeSeconds start of the measurement period (epoch seconds, UTC).
   * @param endTimeSeconds end of the measurement period (epoch seconds, UTC).
   * @param reportedImpressions impression count from the EDPA report.
   * @param vidSamplingWidth VID sampling fraction applied by the EDPA.
   * @param filterExpression CEL event filter applied to [reportedImpressions], or empty if none.
   */
  data class ImpressionDataRow(
    val dataProviderName: String,
    val entities: List<Entity>,
    val startTimeSeconds: Long,
    val endTimeSeconds: Long,
    val reportedImpressions: Long,
    val vidSamplingWidth: Double,
    val filterExpression: String,
  ) {
    init {
      require(entities.isNotEmpty()) { "A validation row must have at least one entity" }
    }

    /** Entity IDs for diagnostic logs. */
    val entityIds: String
      get() = entities.joinToString(",") { it.entityId }
  }

  private val configuredDataProviders: Set<String> =
    configs.configsList.mapTo(mutableSetOf()) { it.dataProvider }

  /** Whether [dataProviderName] has a validation configuration. */
  fun isConfigured(dataProviderName: String): Boolean = dataProviderName in configuredDataProviders

  /** A recorded query outcome, without impression counts. [exactMatch] is absent for skips. */
  data class QueryOutcome(
    val verdict: String,
    val skipReason: String? = null,
    val exactMatch: Boolean? = null,
  )

  /** Aggregate validation result for a report. */
  enum class ReportValidationResult {
    /** At least one query produced a verdict and none failed. */
    PASSED,
    /** At least one query exceeded the failure threshold. */
    FAILED,
    /**
     * Configured DataProviders were queried, but no query produced a verdict (all errored/skipped).
     */
    SKIPPED,
    /** No row matched any DataProvider validation config — nothing was validated. */
    NOT_CONFIGURED,
  }

  /**
   * Validates impression data for all opted-in DataProviders.
   *
   * @param rows per-DataProvider impression data from the report.
   * @param onOutcome called once for each recorded verdict or skip.
   * @return aggregate validation result.
   */
  fun validate(
    rows: List<ImpressionDataRow>,
    onOutcome: (QueryOutcome) -> Unit = {},
  ): ReportValidationResult {
    val rowsByDataProvider = rows.groupBy { it.dataProviderName }
    val configByDataProvider = configs.configsList.associateBy { it.dataProvider }
    var anyFailed = false
    var anyPassed = false
    var anyConfigured = false

    for ((dataProviderName, dataProviderRows) in rowsByDataProvider) {
      val config = configByDataProvider[dataProviderName] ?: continue
      anyConfigured = true

      when (validateDataProvider(dataProviderName, config, dataProviderRows, onOutcome)) {
        ReportValidationResult.FAILED -> anyFailed = true
        ReportValidationResult.PASSED -> anyPassed = true
        ReportValidationResult.SKIPPED -> {}
        // validateDataProvider only ever returns PASSED/FAILED/SKIPPED.
        ReportValidationResult.NOT_CONFIGURED -> {}
      }
    }

    val result =
      when {
        anyFailed -> ReportValidationResult.FAILED
        anyPassed -> ReportValidationResult.PASSED
        anyConfigured -> ReportValidationResult.SKIPPED
        else -> ReportValidationResult.NOT_CONFIGURED
      }
    metrics.reportResultsCounter.add(1, Attributes.of(EdpValidationMetrics.RESULT_KEY, result.name))
    return result
  }

  /**
   * Deterministic request ID for a query, so retries of the same logical query are not seen as new
   * requests by the publisher cloud function (idempotency) and can be correlated across logs.
   *
   * Derived from an MD5 hash of the fields that define the query — data provider, entities, time
   * interval, and filter — so the same query always yields the same ID. The hash is rendered in the
   * RFC 4122 version-4 layout, with the version and variant bits set, to satisfy the `format =
   * UUID4` annotation on `DataProviderImpressionQueryRequest.request_id`; a random UUID4 could not
   * be reproduced on retry.
   *
   * @param dataProviderName resource name of the `DataProvider`
   * @param row the impression data row that defines the query
   * @return the deterministic request ID
   */
  private fun stableRequestId(dataProviderName: String, row: ImpressionDataRow): String {
    val entities =
      row.entities.sortedWith(compareBy({ it.entityType }, { it.entityId })).joinToString(";") {
        "${it.entityType}|${it.entityId}"
      }
    val filter = if (row.filterExpression.isEmpty()) "" else "|filter=${row.filterExpression}"
    val key = "$dataProviderName|$entities|${row.startTimeSeconds}|${row.endTimeSeconds}$filter"
    val bytes = MessageDigest.getInstance("MD5").digest(key.toByteArray(Charsets.UTF_8))
    bytes[6] = ((bytes[6].toInt() and 0x0f) or 0x40).toByte() // version 4
    bytes[8] = ((bytes[8].toInt() and 0x3f) or 0x80).toByte() // IETF variant
    val buffer = ByteBuffer.wrap(bytes)
    return UUID(buffer.long, buffer.long).toString()
  }

  private fun validateDataProvider(
    dataProviderName: String,
    config: DataProviderValidationConfig,
    rows: List<ImpressionDataRow>,
    onOutcome: (QueryOutcome) -> Unit,
  ): ReportValidationResult {
    var anyFailed = false
    var anyVerdict = false
    val attrs = Attributes.of(EdpValidationMetrics.DATA_PROVIDER_KEY, dataProviderName)

    for (row in rows) {
      val request = dataProviderImpressionQueryRequest {
        requestId = stableRequestId(dataProviderName, row)
        this.dataProvider = dataProviderName
        query = impressionQuery {
          for (rowEntity in row.entities) {
            entities += entity {
              entityKey = entityKey {
                entityType = rowEntity.entityType
                entityId = rowEntity.entityId
              }
              eventGroup = rowEntity.eventGroup
            }
          }
          if (row.filterExpression.isNotEmpty()) {
            filter = ImpressionQueryKt.eventFilter { expression = row.filterExpression }
          }
          timeInterval =
            com.google.type.interval {
              startTime = com.google.protobuf.timestamp { seconds = row.startTimeSeconds }
              endTime = com.google.protobuf.timestamp { seconds = row.endTimeSeconds }
            }
        }
      }

      val timer = TimeSource.Monotonic.markNow()
      val timeout =
        if (config.hasRequestTimeoutOverride()) {
          config.requestTimeoutOverride.toDuration()
        } else {
          DEFAULT_TIMEOUT
        }

      val response: DataProviderImpressionQueryResponse =
        try {
          client.call(config.endpoint.endpointUri, request, timeout)
        } catch (e: CloudFunctionException) {
          metrics.requestDurationHistogram.record(
            timer.elapsedNow().inWholeMilliseconds / 1000.0,
            attrs,
          )
          logger.log(Level.WARNING, "Cloud function call failed for $dataProviderName", e)
          metrics.cloudFunctionErrorsCounter.add(
            1,
            Attributes.of(
              EdpValidationMetrics.DATA_PROVIDER_KEY,
              dataProviderName,
              EdpValidationMetrics.ERROR_TYPE_KEY,
              e.errorType,
            ),
          )
          metrics.skippedQueriesCounter.add(
            1,
            Attributes.of(
              EdpValidationMetrics.DATA_PROVIDER_KEY,
              dataProviderName,
              EdpValidationMetrics.SKIP_REASON_KEY,
              "cf_error",
            ),
          )
          onOutcome(QueryOutcome("SKIPPED", skipReason = "cf_error"))
          continue
        }

      metrics.requestDurationHistogram.record(
        timer.elapsedNow().inWholeMilliseconds / 1000.0,
        attrs,
      )

      when {
        response.hasSkipped() -> {
          logger.info(
            if (logMeasurementValues) {
              "Validation skipped for $dataProviderName: ${response.skipped.reason} - ${response.skipped.detail}"
            } else {
              "Validation skipped for $dataProviderName: ${response.skipped.reason}"
            }
          )
          metrics.skippedQueriesCounter.add(
            1,
            Attributes.of(
              EdpValidationMetrics.DATA_PROVIDER_KEY,
              dataProviderName,
              EdpValidationMetrics.SKIP_REASON_KEY,
              response.skipped.reason.name,
            ),
          )
          onOutcome(QueryOutcome("SKIPPED", skipReason = response.skipped.reason.name))
        }
        response.hasResult() -> {
          val publisherCount = response.result.value
          // An unset `minimum_impression_count` (optional) means "apply the default floor"; an
          // explicit value (including 0, which disables the floor) is honored as-is. The proto
          // default for an unset optional is 0, so gate on presence before falling back.
          val minimumImpressionCount =
            if (config.tolerance.hasMinimumImpressionCount())
              config.tolerance.minimumImpressionCount
            else DEFAULT_MIN_IMPRESSION_COUNT
          if (publisherCount < minimumImpressionCount) {
            // Publisher count is below the configured floor; skip validation without comparing.
            logger.info(
              if (logMeasurementValues) {
                "Validation SKIPPED for $dataProviderName entities ${row.entityIds}: publisher count " +
                  "$publisherCount below minimum $minimumImpressionCount"
              } else {
                "Validation SKIPPED for $dataProviderName entities ${row.entityIds}: below minimum count"
              }
            )
            metrics.skippedQueriesCounter.add(
              1,
              Attributes.of(
                EdpValidationMetrics.DATA_PROVIDER_KEY,
                dataProviderName,
                EdpValidationMetrics.SKIP_REASON_KEY,
                "below_minimum_count",
              ),
            )
            onOutcome(QueryOutcome("SKIPPED", skipReason = "below_minimum_count"))
          } else {
            // Scale the publisher count to the EDPA's measured population before comparing.
            val expectedCount = (publisherCount * row.vidSamplingWidth).toLong()
            val evaluation =
              ToleranceEvaluator.evaluate(
                reportedCount = row.reportedImpressions,
                expectedCount = expectedCount,
                config = config.tolerance,
              )

            when (evaluation.verdict) {
              ToleranceEvaluator.Verdict.SKIPPED -> {
                // No expected impressions to compare against (e.g. the sampling width rounds the
                // expected count to zero); count it as a skip and emit no deviation or verdict.
                logger.info(
                  "Validation SKIPPED for $dataProviderName entities ${row.entityIds}: " +
                    "no expected impressions"
                )
                metrics.skippedQueriesCounter.add(
                  1,
                  Attributes.of(
                    EdpValidationMetrics.DATA_PROVIDER_KEY,
                    dataProviderName,
                    EdpValidationMetrics.SKIP_REASON_KEY,
                    // Distinct from the publisher-floor skip ("below_minimum_count"): this fires
                    // when
                    // the scaled expected count rounds to zero, so dashboards can tell them apart.
                    "no_expected_impressions",
                  ),
                )
                onOutcome(QueryOutcome("SKIPPED", skipReason = "no_expected_impressions"))
              }
              ToleranceEvaluator.Verdict.PASS,
              ToleranceEvaluator.Verdict.WARNING,
              ToleranceEvaluator.Verdict.FAIL -> {
                val deviation =
                  checkNotNull(evaluation.deviationFraction) {
                    "A non-SKIPPED verdict must carry a deviation fraction"
                  }
                val verdictAttrs =
                  Attributes.of(
                    EdpValidationMetrics.DATA_PROVIDER_KEY,
                    dataProviderName,
                    EdpValidationMetrics.VERDICT_KEY,
                    evaluation.verdict.name,
                  )
                metrics.deviationFractionHistogram.record(deviation, verdictAttrs)
                metrics.queriesCounter.add(1, verdictAttrs)
                onOutcome(
                  QueryOutcome(
                    evaluation.verdict.name,
                    exactMatch = row.reportedImpressions == expectedCount,
                  )
                )
                anyVerdict = true

                when (evaluation.verdict) {
                  ToleranceEvaluator.Verdict.FAIL -> {
                    logger.log(
                      Level.SEVERE,
                      if (logMeasurementValues) {
                        "Validation FAILED for $dataProviderName entities ${row.entityIds}: " +
                          "reported=${evaluation.reportedCount}, publisher=$publisherCount, " +
                          "expected=${evaluation.expectedCount}, deviation=${evaluation.deviationFraction}, " +
                          "tolerance=${evaluation.effectiveTolerance}"
                      } else {
                        "Validation FAILED for $dataProviderName entities ${row.entityIds}"
                      },
                    )
                    anyFailed = true
                  }
                  ToleranceEvaluator.Verdict.WARNING ->
                    logger.log(
                      Level.WARNING,
                      if (logMeasurementValues) {
                        "Validation WARNING for $dataProviderName entities ${row.entityIds}: " +
                          "reported=${evaluation.reportedCount}, publisher=$publisherCount, " +
                          "expected=${evaluation.expectedCount}, deviation=${evaluation.deviationFraction}"
                      } else {
                        "Validation WARNING for $dataProviderName entities ${row.entityIds}"
                      },
                    )
                  ToleranceEvaluator.Verdict.PASS ->
                    logger.fine("Validation PASSED for $dataProviderName entities ${row.entityIds}")
                  ToleranceEvaluator.Verdict.SKIPPED -> error("SKIPPED handled in the outer branch")
                }
              }
            }
          }
        }
      }
    }

    if (anyFailed) {
      metrics.reportFailuresCounter.add(1, attrs)
    }

    return when {
      anyFailed -> ReportValidationResult.FAILED
      anyVerdict -> ReportValidationResult.PASSED
      else -> ReportValidationResult.SKIPPED
    }
  }

  companion object {
    private val logger: Logger = Logger.getLogger(EdpValidationPostProcessor::class.java.name)
    private val DEFAULT_TIMEOUT: Duration = Duration.ofSeconds(30)
    // Default impression-count floor applied when `ToleranceConfig.minimum_impression_count` is
    // unset, per its proto contract. An explicit 0 disables the floor (always validate).
    private const val DEFAULT_MIN_IMPRESSION_COUNT = 1000L
  }
}
