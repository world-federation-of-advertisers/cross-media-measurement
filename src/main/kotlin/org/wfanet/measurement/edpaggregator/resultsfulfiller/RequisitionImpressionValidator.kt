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

import io.opentelemetry.api.common.Attributes
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.edpaggregator.validation.EdpValidationMetrics
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor

/**
 * Compares the impression count of a fulfilled requisition with the `DataProvider`'s own count.
 *
 * Validation is advisory: its verdict is recorded in [EdpValidationMetrics] and logs, and never
 * changes how the requisition is fulfilled.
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
   * @param dataProvider resource name of the `DataProvider` fulfilling the requisition.
   * @param measurementSpec the requisition's `MeasurementSpec`.
   * @param requisitionSpec the requisition's decrypted `RequisitionSpec`. The Results Fulfiller
   *   requires all of its `EventGroup`s to share one collection interval and filter.
   * @param resolvedEventGroups entity keys of the `EventGroup`s the requisition reads.
   * @param totalUncappedImpressions impressions counted for the requisition, before capping.
   * @return the validation result, or `null` if [dataProvider] has no validation config or the
   *   requisition is not an impression measurement.
   */
  fun validate(
    dataProvider: String,
    measurementSpec: MeasurementSpec,
    requisitionSpec: RequisitionSpec,
    resolvedEventGroups: ResolvedEventGroups,
    totalUncappedImpressions: Long,
  ): EdpValidationPostProcessor.ReportValidationResult? {
    if (!postProcessor.isConfigured(dataProvider) || !measurementSpec.hasImpression()) {
      return null
    }
    val eventGroups = requisitionSpec.events.eventGroupsList
    if (eventGroups.isEmpty()) {
      return null
    }

    val entities =
      eventGroups.map { entry ->
        val entityKey =
          EventGroupKey.fromName(entry.key)
            ?.let { resolvedEventGroups.eventGroupsByKey[it]?.entityKey }
            ?.takeIf { it.entityType.isNotBlank() && it.entityId.isNotBlank() }
        if (entityKey == null) {
          // The publisher query needs an entity key, which an EventGroup selected only by its
          // reference ID lacks unless a reference-ID mapping supplies one.
          recordSkip(dataProvider, SKIP_REASON_MISSING_ENTITY_KEY)
          return EdpValidationPostProcessor.ReportValidationResult.SKIPPED
        }
        EdpValidationPostProcessor.Entity(entityKey.entityType, entityKey.entityId, entry.key)
      }

    val eventGroupEntry = eventGroups.first().value
    val row =
      EdpValidationPostProcessor.ImpressionDataRow(
        dataProviderName = dataProvider,
        entities = entities,
        startTimeSeconds = eventGroupEntry.collectionInterval.startTime.seconds,
        endTimeSeconds = eventGroupEntry.collectionInterval.endTime.seconds,
        reportedImpressions = totalUncappedImpressions,
        // The uncapped total covers the whole population, before VID sampling.
        vidSamplingWidth = 1.0,
        filterExpression = eventGroupEntry.filter.expression,
      )
    return postProcessor.validate(listOf(row))
  }

  private fun recordSkip(dataProvider: String, reason: String) {
    metrics.skippedQueriesCounter.add(
      1,
      Attributes.of(
        EdpValidationMetrics.DATA_PROVIDER_KEY,
        dataProvider,
        EdpValidationMetrics.SKIP_REASON_KEY,
        reason,
      ),
    )
  }

  companion object {
    /** Skip reason when an `EventGroup` of the requisition has no entity key. */
    const val SKIP_REASON_MISSING_ENTITY_KEY = "missing_entity_key"
  }
}
