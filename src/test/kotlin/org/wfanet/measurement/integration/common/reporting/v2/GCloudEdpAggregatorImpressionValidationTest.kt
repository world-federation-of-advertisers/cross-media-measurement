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

package org.wfanet.measurement.integration.common.reporting.v2

import com.google.common.truth.Truth.assertThat
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.time.Duration
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.Timeout
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryRequest
import org.wfanet.measurement.common.db.r2dbc.postgres.testing.PostgresDatabaseProviderRule
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.httpEndpointSink
import org.wfanet.measurement.config.edpaggregator.toleranceBand
import org.wfanet.measurement.config.edpaggregator.toleranceConfig
import org.wfanet.measurement.edpaggregator.resultsfulfiller.RequisitionImpressionValidator
import org.wfanet.measurement.edpaggregator.validation.DataProviderValidationConfigsLoader
import org.wfanet.measurement.edpaggregator.validation.EdpValidationMetrics
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor
import org.wfanet.measurement.edpaggregator.validation.ToleranceEvaluator
import org.wfanet.measurement.edpaggregator.validation.ValidationCloudFunctionClient
import org.wfanet.measurement.edpaggregator.validation.testing.FakeImpressionQueryServer
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.integration.common.ALL_DUCHY_NAMES
import org.wfanet.measurement.integration.common.IMPRESSION_QUALIFICATION_FILTER_MAPPING
import org.wfanet.measurement.integration.deploy.gcloud.InternalReportingServicesProviderRule
import org.wfanet.measurement.integration.deploy.gcloud.KingdomDataServicesProviderRule
import org.wfanet.measurement.integration.deploy.gcloud.SpannerAccessServicesFactory
import org.wfanet.measurement.integration.deploy.gcloud.SpannerDuchyDependencyProviderRule
import org.wfanet.measurement.reporting.deploy.v2.postgres.testing.Schemata.REPORTING_CHANGELOG_PATH as POSTGRES_REPORTING_CHANGELOG_PATH
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest

/**
 * End-to-end coverage for comparing the impressions the Results Fulfiller fulfills with a
 * publisher's own count.
 *
 * A basic report over two EventGroups of one EDP produces one impression requisition, which the
 * Results Fulfiller validates against a [FakeImpressionQueryServer] standing in for the publisher.
 */
class GCloudEdpAggregatorImpressionValidationTest :
  InProcessEdpAggregatorLifeOfAReportTest(
    kingdomDataServicesRule = KingdomDataServicesProviderRule(spannerEmulator),
    duchyDependenciesRule = SpannerDuchyDependencyProviderRule(spannerEmulator, ALL_DUCHY_NAMES),
    secureComputationDatabaseAdmin = spannerEmulator,
    accessServicesFactory = SpannerAccessServicesFactory(spannerEmulator),
    reportingDataServicesProviderRule =
      InternalReportingServicesProviderRule(
        spannerEmulator,
        reportingPostgresDatabaseProvider,
        IMPRESSION_QUALIFICATION_FILTER_MAPPING,
      ),
    hmssEnabled = false,
    trusTeeEnabled = false,
  ) {

  @get:Rule val timeout: Timeout = Timeout.seconds(180)

  // Started on first use, when the Results Fulfiller is built, so setup that fails earlier leaves
  // no server running.
  private val publisherDelegate = lazy { FakeImpressionQueryServer() }
  private val publisher: FakeImpressionQueryServer by publisherDelegate

  private val validationMetricReader = InMemoryMetricReader.create()

  private val validationMetrics =
    EdpValidationMetrics(
      SdkMeterProvider.builder().registerMetricReader(validationMetricReader).build().get("test")
    )

  override fun createImpressionValidator(
    dataProviderNamesByEdp: Map<String, String>
  ): RequisitionImpressionValidator {
    val configs =
      DataProviderValidationConfigsLoader.validated(
        dataProviderValidationConfigs {
          configs += dataProviderValidationConfig {
            dataProvider = dataProviderNamesByEdp.getValue(VALIDATED_EDP)
            endpoint = httpEndpointSink { endpointUri = publisher.endpointUri }
            tolerance = toleranceConfig {
              warning = toleranceBand {
                thresholdFraction = 0.02
                minimumAbsoluteDeviation = 1
              }
              failure = toleranceBand {
                thresholdFraction = 0.10
                minimumAbsoluteDeviation = 1
              }
              // A zero count on either side is skipped, so the pass case can't pass vacuously.
              minimumImpressionCount = 1
            }
          }
        }
      )
    return RequisitionImpressionValidator(
      postProcessor =
        EdpValidationPostProcessor(
          configs = configs,
          client =
            ValidationCloudFunctionClient(
              idTokenProvider = FakeImpressionQueryServer.idTokenProvider
            ),
          logMeasurementValues = false,
          metrics = validationMetrics,
        ),
      metrics = validationMetrics,
    )
  }

  @After
  fun closePublisher() {
    if (publisherDelegate.isInitialized()) {
      publisher.close()
    }
  }

  @Test
  fun `fulfillment records PASSED validation when the publisher counts the same impressions`() =
    runBlocking {
      val publisherImpressions = readPublisherImpressions()
      publisher.countImpressions = { request -> countMatching(publisherImpressions, request) }

      val basicReport = createAndRunReport("impression-validation-pass")

      assertThat(basicReport.state).isEqualTo(BasicReport.State.SUCCEEDED)
      assertThat(awaitReportResult())
        .isEqualTo(EdpValidationPostProcessor.ReportValidationResult.PASSED.name)
      assertThat(verdicts()).containsExactly(ToleranceEvaluator.Verdict.PASS.name)
      assertRequestedBothEventGroups()
      assertThat(countMatching(publisherImpressions, publisher.requests.single())).isGreaterThan(0L)
    }

  @Test
  fun `fulfillment records FAILED validation and the report succeeds when the publisher count deviates`() =
    runBlocking {
      publisher.countImpressions = { 1L }

      val basicReport = createAndRunReport("impression-validation-fail")

      // Validation is advisory: the report still succeeds.
      assertThat(basicReport.state).isEqualTo(BasicReport.State.SUCCEEDED)
      assertThat(awaitReportResult())
        .isEqualTo(EdpValidationPostProcessor.ReportValidationResult.FAILED.name)
      assertThat(verdicts()).containsExactly(ToleranceEvaluator.Verdict.FAIL.name)
      assertRequestedBothEventGroups()
    }

  /** Creates a basic report over the validated EventGroups and runs it to completion. */
  private suspend fun createAndRunReport(basicReportId: String): BasicReport {
    val eventGroups =
      listReportingEventGroups().filter {
        it.cmmsDataProvider == dataProviderName(VALIDATED_EDP) &&
          it.eventGroupReferenceId in VALIDATED_EVENT_GROUP_REFERENCE_IDS
      }
    assertThat(eventGroups).hasSize(VALIDATED_EVENT_GROUP_REFERENCE_IDS.size)

    val createdBasicReport =
      reportingBasicReportsClient
        .withCallCredentials(credentials)
        .createBasicReport(
          buildCreateBasicReportRequest(
            eventGroups,
            "$basicReportId-campaign",
            basicReportId,
            includeIqfFilter = false,
          )
        )
    executeBasicReportsReportsJob(createdBasicReport.name)
    executeReportProcessorJob(enableValidation = false, enableCorrection = false)

    return reportingBasicReportsClient
      .withCallCredentials(credentials)
      .getBasicReport(getBasicReportRequest { name = createdBasicReport.name })
  }

  /** Reads every impression the validated EDP uploaded, as the publisher sees them. */
  private suspend fun readPublisherImpressions(): List<PublisherImpression> =
    listImpressionMetadata(VALIDATED_EDP).flatMap { metadata ->
      readImpressionBlob(metadata).impressions.map { impression ->
        PublisherImpression(
          eventTime = impression.eventTime.toInstant(),
          entityKeys = impression.entityKeysList.map { it.entityType to it.entityId }.toSet(),
        )
      }
    }

  /**
   * Waits for the Results Fulfiller to record its validation result, which it does after fulfilling
   * the requisition, and returns it.
   */
  private suspend fun awaitReportResult(): String {
    val deadline = Instant.now().plus(RESULT_TIMEOUT)
    while (true) {
      val results =
        validationMetricReader
          .collectAllMetrics()
          .filter { it.name == REPORT_RESULTS_METRIC }
          .flatMap { it.longSumData.points }
          .mapNotNull { it.attributes.get(EdpValidationMetrics.RESULT_KEY) }
      if (results.isNotEmpty()) {
        return results.single()
      }
      check(Instant.now().isBefore(deadline)) { "No impression validation result recorded" }
      delay(RESULT_POLL_INTERVAL.toMillis())
    }
  }

  /** Returns the verdict of each query to the validated EDP's publisher. */
  private fun verdicts(): List<String> {
    val dataProvider = dataProviderName(VALIDATED_EDP)
    return validationMetricReader
      .collectAllMetrics()
      .filter { it.name == QUERIES_METRIC }
      .flatMap { it.longSumData.points }
      .filter { it.attributes.get(EdpValidationMetrics.DATA_PROVIDER_KEY) == dataProvider }
      .flatMap { point ->
        List(point.value.toInt()) { point.attributes.get(EdpValidationMetrics.VERDICT_KEY) }
      }
      .filterNotNull()
  }

  private fun assertRequestedBothEventGroups() {
    assertThat(publisher.handlerErrors).isEmpty()
    val query = publisher.requests.single().query
    // The report's impression qualification filter becomes the requisition's filter.
    assertThat(query.filter.expression).isNotEmpty()
    assertThat(query.entitiesList.map { it.entityKey.entityType to it.entityKey.entityId })
      .containsExactlyElementsIn(VALIDATED_ENTITY_KEYS)
    assertThat(query.entitiesList.map { it.eventGroup }).doesNotContain("")
    val start = query.timeInterval.startTime.toInstant()
    val end = query.timeInterval.endTime.toInstant()
    assertThat(start).isLessThan(end)
    assertThat(start).isAtLeast(REPORT_START)
    assertThat(end).isAtMost(REPORT_END)
  }

  /** An impression as its publisher records it. */
  private data class PublisherImpression(
    val eventTime: Instant,
    val entityKeys: Set<Pair<String, String>>,
  )

  companion object {
    private const val VALIDATED_EDP = "edp2"

    /** Two entity-keyed EventGroups of [VALIDATED_EDP], so one requisition spans both. */
    private val VALIDATED_ENTITY_KEYS =
      listOf("campaign" to "edp2-eg-ref-1", "creative-id" to "edp2-eg-creative-1")
    private val VALIDATED_EVENT_GROUP_REFERENCE_IDS =
      VALIDATED_ENTITY_KEYS.map { (entityType, entityId) -> "$entityType/$entityId" }.toSet()

    private const val REPORT_RESULTS_METRIC = "edp_validation.report_results"
    private const val QUERIES_METRIC = "edp_validation.queries_total"

    /** Bounds of the reporting interval set by [buildCreateBasicReportRequest]. */
    private val REPORT_ZONE: ZoneId = ZoneId.of("America/Los_Angeles")
    private val REPORT_START: Instant =
      LocalDateTime.of(2021, 3, 14, 17, 0).atZone(REPORT_ZONE).toInstant()
    private val REPORT_END: Instant =
      LocalDateTime.of(2021, 3, 19, 0, 0).atZone(REPORT_ZONE).toInstant()
    private val RESULT_TIMEOUT: Duration = Duration.ofSeconds(60)
    private val RESULT_POLL_INTERVAL: Duration = Duration.ofSeconds(1)

    /**
     * Counts [impressions] of any requested entity within the requested interval, as a publisher
     * would.
     *
     * The requested filter is not applied: it is the pass-through impression qualification filter,
     * which every fixture impression matches.
     */
    private fun countMatching(
      impressions: List<PublisherImpression>,
      request: DataProviderImpressionQueryRequest,
    ): Long {
      val query = request.query
      val entityKeys =
        query.entitiesList.map { it.entityKey.entityType to it.entityKey.entityId }.toSet()
      val start = query.timeInterval.startTime.toInstant()
      val end = query.timeInterval.endTime.toInstant()
      return impressions
        .count { impression ->
          !impression.eventTime.isBefore(start) &&
            impression.eventTime.isBefore(end) &&
            impression.entityKeys.any { it in entityKeys }
        }
        .toLong()
    }

    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    @get:ClassRule
    @JvmStatic
    val reportingPostgresDatabaseProvider =
      PostgresDatabaseProviderRule(POSTGRES_REPORTING_CHANGELOG_PATH)
  }
}
