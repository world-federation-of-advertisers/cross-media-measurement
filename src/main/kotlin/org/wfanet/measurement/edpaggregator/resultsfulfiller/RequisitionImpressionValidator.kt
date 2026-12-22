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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.protobuf.Descriptors
import com.google.protobuf.Struct
import com.google.protobuf.Value
import com.google.protobuf.util.JsonFormat
import io.opentelemetry.api.common.Attributes
import java.util.logging.Logger
import kotlinx.coroutines.CancellationException
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.config.edpaggregator.ToleranceBand
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.httpEndpointSink
import org.wfanet.measurement.config.edpaggregator.toleranceBand
import org.wfanet.measurement.config.edpaggregator.toleranceConfig
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.edpaggregator.validation.EdpValidationMetrics
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor.QueryOutcome
import org.wfanet.measurement.edpaggregator.validation.ValidationCloudFunctionClient

/**
 * Compares the impression count of a fulfilled requisition with the `DataProvider`'s own count.
 *
 * Its result is recorded in [EdpValidationMetrics] and logs. [ResultsFulfiller] refuses a
 * requisition whose result is [EdpValidationPostProcessor.ReportValidationResult.FAILED] and
 * fulfills it otherwise.
 *
 * @param postProcessor queries the `DataProvider`'s impression-query function and evaluates the
 *   deviation.
 * @param metrics metrics shared with [postProcessor].
 */
class RequisitionImpressionValidator(
  private val postProcessor: EdpValidationPostProcessor,
  private val metrics: EdpValidationMetrics,
) {
  /**
   * Validates the impression count of a requisition.
   *
   * Only impression measurements are validated. The count compared is [totalUncappedImpressions]:
   * the requisition's filtered impressions before any per-user cap, VID sampling, or noise, which
   * matches the uncapped count a publisher reports for the same entities, interval, and filter.
   *
   * Validation is skipped, with a skip reason in [EdpValidationMetrics], when an `EventGroup` of
   * the requisition has no entity key or its collection interval has sub-second precision, which
   * the query cannot express.
   *
   * The query carries the requisition's filter, except that a filter of only media type presence
   * checks covering every media type the `EventGroup`s declare is sent as an unfiltered query; see
   * [ImpressionValidationFilter].
   *
   * @param requisitionName canonical name used to correlate the outcome with the requisition.
   * @param dataProvider resource name of the `DataProvider` fulfilling the requisition.
   * @param measurementSpec the requisition's `MeasurementSpec`.
   * @param requisitionSpec the requisition's decrypted `RequisitionSpec`. The Results Fulfiller
   *   requires all of its `EventGroup`s to share one collection interval and filter.
   * @param resolvedEventGroups entity keys and media types of the `EventGroup`s the requisition
   *   reads.
   * @param eventDescriptor descriptor of the model line's event message.
   * @param totalUncappedImpressions impressions counted for the requisition, before capping.
   * @return the validation result, or `null` if [dataProvider] has no validation config, the
   *   requisition is not an impression measurement, or it has no `EventGroup`s.
   * @throws Exception if validation fails unexpectedly; it is recorded as a `validation_error` skip
   */
  fun validate(
    requisitionName: String,
    dataProvider: String,
    measurementSpec: MeasurementSpec,
    requisitionSpec: RequisitionSpec,
    resolvedEventGroups: ResolvedEventGroups,
    eventDescriptor: Descriptors.Descriptor,
    totalUncappedImpressions: Long,
  ): EdpValidationPostProcessor.ReportValidationResult? {
    if (!postProcessor.isConfigured(dataProvider) || !measurementSpec.hasImpression()) {
      return null
    }
    val eventGroups = requisitionSpec.events.eventGroupsList
    if (eventGroups.isEmpty()) {
      return null
    }

    val eventGroupMediaTypes = mutableListOf<Set<MediaType>>()
    val entities =
      eventGroups.map { entry ->
        val resolved =
          EventGroupKey.fromName(entry.key)?.let { resolvedEventGroups.eventGroupsByKey[it] }
        val entityKey =
          resolved?.entityKey?.takeIf { it.entityType.isNotEmpty() && it.entityId.isNotEmpty() }
        if (resolved == null || entityKey == null) {
          // The publisher query needs an entity key, which an EventGroup selected only by its
          // reference ID lacks unless a reference-ID mapping supplies one.
          return skip(requisitionName, dataProvider, SKIP_REASON_MISSING_ENTITY_KEY)
        }
        eventGroupMediaTypes += resolved.mediaTypes
        EdpValidationPostProcessor.Entity(
          entityType = entityKey.entityType,
          entityId = entityKey.entityId,
          // The query requires a named EventGroup to have this entity key, which only holds when
          // the key came from the EventGroup rather than from a reference-ID mapping.
          eventGroup = if (resolved.entityKeyFromEventGroup) entry.key else "",
        )
      }

    val eventGroupEntry = eventGroups.first().value
    val interval = eventGroupEntry.collectionInterval
    if (interval.startTime.nanos != 0 || interval.endTime.nanos != 0) {
      return skip(requisitionName, dataProvider, SKIP_REASON_SUBSECOND_INTERVAL)
    }
    val row =
      EdpValidationPostProcessor.ImpressionDataRow(
        dataProviderName = dataProvider,
        entities = entities,
        startTimeSeconds = interval.startTime.seconds,
        endTimeSeconds = interval.endTime.seconds,
        reportedImpressions = totalUncappedImpressions,
        // The uncapped total covers the whole population, before VID sampling.
        vidSamplingWidth = 1.0,
        filterExpression =
          ImpressionValidationFilter.validationFilter(
            eventGroupEntry.filter.expression,
            eventGroupMediaTypes,
            eventDescriptor,
          ),
      )
    var outcome: QueryOutcome? = null
    val result =
      try {
        postProcessor.validate(listOf(row)) { outcome = it }
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        skip(requisitionName, dataProvider, SKIP_REASON_VALIDATION_ERROR)
        throw e
      }

    outcome?.let { logOutcomeBestEffort(requisitionName, dataProvider, it) }
    return result
  }

  /**
   * Records a skip for [reason] and returns [EdpValidationPostProcessor.ReportValidationResult].
   */
  private fun skip(
    requisitionName: String,
    dataProvider: String,
    reason: String,
  ): EdpValidationPostProcessor.ReportValidationResult {
    metrics.skippedQueriesCounter.add(
      1,
      Attributes.of(
        EdpValidationMetrics.DATA_PROVIDER_KEY,
        dataProvider,
        EdpValidationMetrics.SKIP_REASON_KEY,
        reason,
      ),
    )
    val result = EdpValidationPostProcessor.ReportValidationResult.SKIPPED
    metrics.reportResultsCounter.add(1, Attributes.of(EdpValidationMetrics.RESULT_KEY, result.name))
    logOutcomeBestEffort(
      requisitionName,
      dataProvider,
      QueryOutcome("SKIPPED", skipReason = reason),
    )
    return result
  }

  private fun logOutcomeBestEffort(
    requisitionName: String,
    dataProvider: String,
    outcome: QueryOutcome,
  ) {
    try {
      logOutcome(requisitionName, dataProvider, outcome)
    } catch (_: Exception) {
      // Correlation is diagnostic. A failed log write must not affect fulfillment.
    }
  }

  private fun logOutcome(requisitionName: String, dataProvider: String, outcome: QueryOutcome) {
    val fields = Struct.newBuilder()
    fields.putFields("requisition", Value.newBuilder().setStringValue(requisitionName).build())
    fields.putFields("data_provider", Value.newBuilder().setStringValue(dataProvider).build())
    fields.putFields("verdict", Value.newBuilder().setStringValue(outcome.verdict).build())
    outcome.skipReason?.let {
      fields.putFields("skip_reason", Value.newBuilder().setStringValue(it).build())
    }
    outcome.exactMatch?.let {
      fields.putFields("exact_match", Value.newBuilder().setBoolValue(it).build())
    }
    logger.info("EDPA_IMPRESSION_VALIDATION_OUTCOME " + jsonPrinter.print(fields.build()))
  }

  companion object {
    private val logger = Logger.getLogger(RequisitionImpressionValidator::class.java.name)
    private val jsonPrinter = JsonFormat.printer().omittingInsignificantWhitespace()

    /** Skip reason when an `EventGroup` of the requisition has no entity key. */
    const val SKIP_REASON_MISSING_ENTITY_KEY = "missing_entity_key"

    /** Skip reason when the collection interval has sub-second precision. */
    const val SKIP_REASON_SUBSECOND_INTERVAL = "subsecond_interval"

    /** Skip reason when validation fails unexpectedly. */
    const val SKIP_REASON_VALIDATION_ERROR = "validation_error"

    /**
     * Creates a validator for [dataProvider] from the impression validation of its
     * `ResultsFulfillerParams`, with defaults already applied.
     *
     * @param client calls the `DataProvider`'s impression-query endpoint.
     * @param metrics metrics shared by every validator in the process.
     * @param logMeasurementValues whether logs may include impression counts.
     */
    fun fromParams(
      dataProvider: String,
      impressionValidation: ImpressionValidationParams,
      client: ValidationCloudFunctionClient,
      metrics: EdpValidationMetrics,
      logMeasurementValues: Boolean,
    ): RequisitionImpressionValidator {
      val configs = dataProviderValidationConfigs {
        configs += dataProviderValidationConfig {
          this.dataProvider = dataProvider
          endpoint = httpEndpointSink { endpointUri = impressionValidation.endpointUri }
          tolerance = toleranceConfig {
            warning = impressionValidation.warning.toToleranceBand()
            if (impressionValidation.hasFailure()) {
              failure = impressionValidation.failure.toToleranceBand()
            }
            if (impressionValidation.hasMinimumImpressionCount()) {
              minimumImpressionCount = impressionValidation.minimumImpressionCount
            }
          }
          if (impressionValidation.hasRequestTimeout()) {
            requestTimeoutOverride = impressionValidation.requestTimeout
          }
        }
      }
      return RequisitionImpressionValidator(
        postProcessor =
          EdpValidationPostProcessor(
            configs = configs,
            client = client,
            logMeasurementValues = logMeasurementValues,
            metrics = metrics,
          ),
        metrics = metrics,
      )
    }

    private fun ImpressionValidationParams.ToleranceBand.toToleranceBand(): ToleranceBand {
      val source = this
      return toleranceBand {
        thresholdFraction = source.thresholdFraction
        minimumAbsoluteDeviation = source.minimumAbsoluteDeviation
      }
    }
  }
}
