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

import com.google.auth.oauth2.IdToken
import com.google.auth.oauth2.IdTokenProvider
import com.google.common.truth.Truth.assertThat
import com.sun.net.httpserver.HttpServer
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.util.UUID
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import java.util.logging.SimpleFormatter
import org.junit.After
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryRequest
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponse
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.impressionCount
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.skipDetail
import org.wfanet.measurement.api.v2alpha.dataProviderImpressionQueryResponse
import org.wfanet.measurement.config.edpaggregator.DataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.copy
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.httpEndpointSink
import org.wfanet.measurement.config.edpaggregator.toleranceBand
import org.wfanet.measurement.config.edpaggregator.toleranceConfig

@RunWith(JUnit4::class)
class EdpValidationPostProcessorTest {

  private lateinit var fakeCloudFunction: FakeCloudFunction
  private lateinit var endpointUri: String
  private lateinit var metricReader: InMemoryMetricReader
  private lateinit var testMetrics: EdpValidationMetrics

  @Before
  fun setUp() {
    val port = ServerSocket(0).use { it.localPort }
    fakeCloudFunction = FakeCloudFunction()
    fakeCloudFunction.start(port)
    endpointUri = "http://localhost:$port"

    metricReader = InMemoryMetricReader.create()
    val meterProvider = SdkMeterProvider.builder().registerMetricReader(metricReader).build()
    testMetrics = EdpValidationMetrics(meterProvider.get("test"))
  }

  @After
  fun stopServer() {
    fakeCloudFunction.stop()
  }

  @Test
  fun `validation logs omit numeric results when value logging is disabled`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    val logs = captureValidationLogs {
      val result =
        postProcessor(logMeasurementValues = false)
          .validate(listOf(row(reportedImpressions = 8_500_000L)))
      assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.FAILED)
    }

    assertThat(logs).contains("Validation FAILED for $DATA_PROVIDER entities campaign-1")
    assertThat(logs).doesNotContain("10000000")
    assertThat(logs).doesNotContain("8500000")
    assertThat(logs).doesNotContain("reported=")
    assertThat(logs).doesNotContain("publisher=")
    assertThat(logs).doesNotContain("expected=")
    assertThat(logs).doesNotContain("deviation=")
  }

  @Test
  fun `validation logs include numeric results when value logging is enabled`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    val logs = captureValidationLogs {
      val result =
        postProcessor(logMeasurementValues = true)
          .validate(listOf(row(reportedImpressions = 8_500_000L)))
      assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.FAILED)
    }

    assertThat(logs).contains("reported=8500000")
    assertThat(logs).contains("publisher=10000000")
    assertThat(logs).contains("expected=10000000")
    assertThat(logs).contains("deviation=0.15")
  }

  @Test
  fun `validation logs omit free-form skip detail when value logging is disabled`() {
    fakeCloudFunction.responseBody =
      dataProviderImpressionQueryResponse {
          requestId = REQUEST_ID
          skipped = skipDetail {
            reason = DataProviderImpressionQueryResponse.SkipDetail.SkipReason.ENTITY_NOT_FOUND
            detail = "diagnostic value=938475629"
          }
        }
        .toByteArray()

    val logs = captureValidationLogs {
      postProcessor(logMeasurementValues = false)
        .validate(listOf(row(reportedImpressions = 8_500_000L)))
    }

    assertThat(logs).contains("Validation skipped for $DATA_PROVIDER: ENTITY_NOT_FOUND")
    assertThat(logs).doesNotContain("938475629")
  }

  @Test
  fun `validation logs include skip detail when value logging is enabled`() {
    fakeCloudFunction.responseBody =
      dataProviderImpressionQueryResponse {
          requestId = REQUEST_ID
          skipped = skipDetail {
            reason = DataProviderImpressionQueryResponse.SkipDetail.SkipReason.ENTITY_NOT_FOUND
            detail = "diagnostic value=938475629"
          }
        }
        .toByteArray()

    val logs = captureValidationLogs {
      postProcessor(logMeasurementValues = true)
        .validate(listOf(row(reportedImpressions = 8_500_000L)))
    }

    assertThat(logs).contains("ENTITY_NOT_FOUND - diagnostic value=938475629")
  }

  @Test
  fun `records the original verdict before returning the aggregate result`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)
    val outcomes = mutableListOf<EdpValidationPostProcessor.QueryOutcome>()
    val processor = postProcessor(logMeasurementValues = false)

    val results =
      listOf(10_000_000L, 9_500_000L, 1_000_000L).map { impressions ->
        processor.validate(listOf(row(reportedImpressions = impressions))) { outcomes.add(it) }
      }

    assertThat(results)
      .containsExactly(
        EdpValidationPostProcessor.ReportValidationResult.PASSED,
        EdpValidationPostProcessor.ReportValidationResult.PASSED,
        EdpValidationPostProcessor.ReportValidationResult.FAILED,
      )
      .inOrder()
    assertThat(outcomes)
      .containsExactly(
        EdpValidationPostProcessor.QueryOutcome("PASS", exactMatch = true),
        EdpValidationPostProcessor.QueryOutcome("WARNING", exactMatch = false),
        EdpValidationPostProcessor.QueryOutcome("FAIL", exactMatch = false),
      )
      .inOrder()
  }

  private fun captureValidationLogs(block: () -> Unit): String {
    val logs = StringBuffer()
    val formatter = SimpleFormatter()
    val handler =
      object : Handler() {
        override fun publish(record: LogRecord) {
          logs.append(formatter.format(record))
        }

        override fun flush() {}

        override fun close() {}
      }
    val logger = Logger.getLogger(EdpValidationPostProcessor::class.java.name)
    logger.addHandler(handler)
    try {
      block()
    } finally {
      logger.removeHandler(handler)
    }
    return logs.toString()
  }

  private fun postProcessor(
    logMeasurementValues: Boolean,
    configs: DataProviderValidationConfigs = configsFor(DATA_PROVIDER),
  ) =
    EdpValidationPostProcessor(
      configs = configs,
      client = ValidationCloudFunctionClient(idTokenProvider = FakeIdTokenProvider()),
      logMeasurementValues = logMeasurementValues,
      metrics = testMetrics,
    )

  /** Builds a config with one entry per [dataProviders], all pointing at the fake endpoint. */
  private fun configsFor(vararg dataProviders: String): DataProviderValidationConfigs =
    dataProviderValidationConfigs {
      for (dp in dataProviders) {
        configs += dataProviderValidationConfig {
          dataProvider = dp
          endpoint = httpEndpointSink {
            endpointUri = this@EdpValidationPostProcessorTest.endpointUri
          }
          tolerance = DEFAULT_TOLERANCE
        }
      }
    }

  @Test
  fun `validate returns PASSED when deviation is within tolerance`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    val result =
      postProcessor(logMeasurementValues = false)
        .validate(listOf(row(reportedImpressions = 10_000_000L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.PASSED)
  }

  @Test
  fun `validate sends query entities and the input row time interval`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)
    val input =
      row(reportedImpressions = 10_000_000L)
        .copy(
          entities = listOf(EdpValidationPostProcessor.Entity("ad_set", "ad-set-7", "")),
          startTimeSeconds = 1_700_000_123L,
          endTimeSeconds = 1_700_086_456L,
        )

    val result = postProcessor(logMeasurementValues = false).validate(listOf(input))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.PASSED)
    assertThat(fakeCloudFunction.requestCount).isEqualTo(1)
    val sentRequest =
      DataProviderImpressionQueryRequest.parseFrom(fakeCloudFunction.lastRequestBody)
    assertThat(sentRequest.dataProvider).isEqualTo(input.dataProviderName)
    assertThat(sentRequest.query.entitiesList).hasSize(1)
    val sentEntity = sentRequest.query.entitiesList.single()
    assertThat(sentEntity.hasEntityKey()).isTrue()
    assertThat(sentEntity.entityKey.entityType).isEqualTo("ad_set")
    assertThat(sentEntity.entityKey.entityId).isEqualTo("ad-set-7")
    assertThat(sentEntity.eventGroup).isEmpty()
    assertThat(sentRequest.query.hasFilter()).isFalse()
    assertThat(sentRequest.query.timeInterval.startTime.seconds).isEqualTo(input.startTimeSeconds)
    assertThat(sentRequest.query.timeInterval.startTime.nanos).isEqualTo(0)
    assertThat(sentRequest.query.timeInterval.endTime.seconds).isEqualTo(input.endTimeSeconds)
    assertThat(sentRequest.query.timeInterval.endTime.nanos).isEqualTo(0)
  }

  @Test
  fun `validate sends the same UUID4 request id each time the same query is sent`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)
    val input = row(reportedImpressions = 10_000_000L)

    val firstRequestId = sentRequestId(input)
    val secondRequestId = sentRequestId(input)

    assertThat(UUID.fromString(firstRequestId).version()).isEqualTo(4)
    assertThat(secondRequestId).isEqualTo(firstRequestId)
  }

  @Test
  fun `validate sends every entity with its EventGroup and the filter in one query`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)
    val input =
      row(reportedImpressions = 10_000_000L)
        .copy(
          entities =
            listOf(
              EdpValidationPostProcessor.Entity(
                "campaign",
                "campaign-1",
                "dataProviders/edp-1/eventGroups/eg-1",
              ),
              EdpValidationPostProcessor.Entity(
                "campaign",
                "campaign-2",
                "dataProviders/edp-1/eventGroups/eg-2",
              ),
            ),
          filterExpression = "person.gender == 1",
        )

    postProcessor(logMeasurementValues = false).validate(listOf(input))

    assertThat(fakeCloudFunction.requestCount).isEqualTo(1)
    val sentQuery =
      DataProviderImpressionQueryRequest.parseFrom(fakeCloudFunction.lastRequestBody).query
    assertThat(sentQuery.entitiesList.map { it.entityKey.entityId })
      .containsExactly("campaign-1", "campaign-2")
      .inOrder()
    assertThat(sentQuery.entitiesList.map { it.eventGroup })
      .containsExactly(
        "dataProviders/edp-1/eventGroups/eg-1",
        "dataProviders/edp-1/eventGroups/eg-2",
      )
      .inOrder()
    assertThat(sentQuery.filter.expression).isEqualTo("person.gender == 1")
  }

  @Test
  fun `validate derives the request id from every entity and the filter`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)
    val campaign1 = EdpValidationPostProcessor.Entity("campaign", "campaign-1", "")
    val campaign2 = EdpValidationPostProcessor.Entity("campaign", "campaign-2", "")
    val input =
      row(reportedImpressions = 10_000_000L)
        .copy(entities = listOf(campaign2, campaign1), filterExpression = "person.gender == 1")

    val requestId = sentRequestId(input)

    assertThat(sentRequestId(input.copy(entities = listOf(campaign1, campaign2))))
      .isEqualTo(requestId)
    assertThat(sentRequestId(input.copy(entities = listOf(campaign1)))).isNotEqualTo(requestId)
    assertThat(sentRequestId(input.copy(filterExpression = "person.gender == 2")))
      .isNotEqualTo(requestId)
    assertThat(sentRequestId(input.copy(filterExpression = ""))).isNotEqualTo(requestId)
  }

  private fun sentRequestId(input: EdpValidationPostProcessor.ImpressionDataRow): String {
    postProcessor(logMeasurementValues = false).validate(listOf(input))
    return DataProviderImpressionQueryRequest.parseFrom(fakeCloudFunction.lastRequestBody).requestId
  }

  @Test
  fun `validate returns FAILED when deviation exceeds failure threshold`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    // Reported is 15% below the publisher count, exceeding the 10% failure threshold.
    val result =
      postProcessor(logMeasurementValues = false)
        .validate(listOf(row(reportedImpressions = 8_500_000L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.FAILED)
  }

  @Test
  fun `validate returns SKIPPED when cloud function call fails`() {
    fakeCloudFunction.responseStatus = 500

    // A cloud function error never fails the report; with no verdict produced the result is
    // SKIPPED.
    val result =
      postProcessor(logMeasurementValues = false)
        .validate(listOf(row(reportedImpressions = 8_500_000L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.SKIPPED)
  }

  @Test
  fun `validate returns SKIPPED when response is skipped`() {
    fakeCloudFunction.responseBody =
      dataProviderImpressionQueryResponse {
          requestId = REQUEST_ID
          skipped = skipDetail {
            reason = DataProviderImpressionQueryResponse.SkipDetail.SkipReason.ENTITY_NOT_FOUND
            detail = "entity not found"
          }
        }
        .toByteArray()

    val result =
      postProcessor(logMeasurementValues = false)
        .validate(listOf(row(reportedImpressions = 8_500_000L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.SKIPPED)
  }

  @Test
  fun `validate returns NOT_CONFIGURED when no row matches a config`() {
    val result =
      postProcessor(logMeasurementValues = false)
        .validate(
          listOf(row(dataProviderName = "dataProviders/unconfigured", reportedImpressions = 1L))
        )

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.NOT_CONFIGURED)
    // An unconfigured DataProvider is never queried.
    assertThat(fakeCloudFunction.requestCount).isEqualTo(0)
  }

  @Test
  fun `validate returns SKIPPED when publisher count is below the minimum`() {
    // Publisher count 500 is below the configured minimum of 1000, so no comparison is made.
    fakeCloudFunction.responseBody = resultResponse(500L)

    val result =
      postProcessor(logMeasurementValues = false).validate(listOf(row(reportedImpressions = 500L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.SKIPPED)
  }

  @Test
  fun `validate applies the default floor when minimum_impression_count is unset`() {
    // With minimum_impression_count unset, the post-processor falls back to the documented 1000
    // default, so a publisher count of 500 is below the floor and validation is SKIPPED rather than
    // passing the gate (which would happen if the unset proto default of 0 were used directly).
    val configs =
      configsFor(DATA_PROVIDER).copy {
        configs[0] =
          configs[0].copy { tolerance = tolerance.copy { clearMinimumImpressionCount() } }
      }
    fakeCloudFunction.responseBody = resultResponse(500L)

    val result =
      postProcessor(logMeasurementValues = false, configs = configs)
        .validate(listOf(row(reportedImpressions = 500L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.SKIPPED)
  }

  @Test
  fun `validate honors an explicit minimum_impression_count of 0 as no floor`() {
    // An explicit 0 disables the floor (always validate), unlike unset. 500 publisher vs 500
    // reported is within tolerance, so the result is PASSED — proving the gate did not skip.
    val configs =
      configsFor(DATA_PROVIDER).copy {
        configs[0] = configs[0].copy { tolerance = tolerance.copy { minimumImpressionCount = 0 } }
      }
    fakeCloudFunction.responseBody = resultResponse(500L)

    val result =
      postProcessor(logMeasurementValues = false, configs = configs)
        .validate(listOf(row(reportedImpressions = 500L)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.PASSED)
  }

  @Test
  fun `validate scales the publisher count by the VID sampling width`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    // With a 0.1 sampling width the expected count is 1,000,000, matching the reported count, so a
    // naive unscaled comparison (1M vs 10M) would FAIL but the scaled comparison PASSES.
    val result =
      postProcessor(logMeasurementValues = false)
        .validate(listOf(row(reportedImpressions = 1_000_000L, vidSamplingWidth = 0.1)))

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.PASSED)
  }

  @Test
  fun `metrics - PASS emits queries and report_results with the right attributes`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    postProcessor(logMeasurementValues = false)
      .validate(listOf(row(reportedImpressions = 10_000_000L)))

    val passAttrs =
      Attributes.of(
        EdpValidationMetrics.DATA_PROVIDER_KEY,
        DATA_PROVIDER,
        EdpValidationMetrics.VERDICT_KEY,
        "PASS",
      )
    assertThat(counterValue("edp_validation.queries_total", passAttrs)).isEqualTo(1)
    assertThat(histogramCount("edp_validation.deviation_fraction", passAttrs)).isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.report_results",
          Attributes.of(EdpValidationMetrics.RESULT_KEY, "PASSED"),
        )
      )
      .isEqualTo(1)
  }

  @Test
  fun `metrics - FAIL emits report_failures and report_results with the right attributes`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    postProcessor(logMeasurementValues = false)
      .validate(listOf(row(reportedImpressions = 8_500_000L)))

    assertThat(
        counterValue(
          "edp_validation.queries_total",
          Attributes.of(
            EdpValidationMetrics.DATA_PROVIDER_KEY,
            DATA_PROVIDER,
            EdpValidationMetrics.VERDICT_KEY,
            "FAIL",
          ),
        )
      )
      .isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.report_failures",
          Attributes.of(EdpValidationMetrics.DATA_PROVIDER_KEY, DATA_PROVIDER),
        )
      )
      .isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.report_results",
          Attributes.of(EdpValidationMetrics.RESULT_KEY, "FAILED"),
        )
      )
      .isEqualTo(1)
  }

  @Test
  fun `metrics - cloud function error emits cf_errors and skipped_queries with the right attributes`() {
    fakeCloudFunction.responseStatus = 500

    postProcessor(logMeasurementValues = false)
      .validate(listOf(row(reportedImpressions = 8_500_000L)))

    assertThat(
        counterValue(
          "edp_validation.cf_errors",
          Attributes.of(
            EdpValidationMetrics.DATA_PROVIDER_KEY,
            DATA_PROVIDER,
            EdpValidationMetrics.ERROR_TYPE_KEY,
            "http_500",
          ),
        )
      )
      .isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.skipped_queries",
          Attributes.of(
            EdpValidationMetrics.DATA_PROVIDER_KEY,
            DATA_PROVIDER,
            EdpValidationMetrics.SKIP_REASON_KEY,
            "cf_error",
          ),
        )
      )
      .isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.report_results",
          Attributes.of(EdpValidationMetrics.RESULT_KEY, "SKIPPED"),
        )
      )
      .isEqualTo(1)
  }

  @Test
  fun `metrics - below minimum emits skipped_queries with below_minimum_count`() {
    fakeCloudFunction.responseBody = resultResponse(500L)

    postProcessor(logMeasurementValues = false).validate(listOf(row(reportedImpressions = 500L)))

    assertThat(
        counterValue(
          "edp_validation.skipped_queries",
          Attributes.of(
            EdpValidationMetrics.DATA_PROVIDER_KEY,
            DATA_PROVIDER,
            EdpValidationMetrics.SKIP_REASON_KEY,
            "below_minimum_count",
          ),
        )
      )
      .isEqualTo(1)
  }

  @Test
  fun `metrics - zero expected count emits skipped_queries with no_expected_impressions`() {
    // Publisher count (2000) clears the 1000 floor, but a tiny VID sampling width rounds the scaled
    // expected count to zero, so the skip reason is distinct from the publisher-floor skip.
    fakeCloudFunction.responseBody = resultResponse(2000L)

    postProcessor(logMeasurementValues = false)
      .validate(listOf(row(reportedImpressions = 5L, vidSamplingWidth = 1e-9)))

    assertThat(
        counterValue(
          "edp_validation.skipped_queries",
          Attributes.of(
            EdpValidationMetrics.DATA_PROVIDER_KEY,
            DATA_PROVIDER,
            EdpValidationMetrics.SKIP_REASON_KEY,
            "no_expected_impressions",
          ),
        )
      )
      .isEqualTo(1)
  }

  @Test
  fun `validate aggregates FAILED across DataProviders and fails the report for only the failing one`() {
    val dpPass = "dataProviders/edp-pass"
    val dpFail = "dataProviders/edp-fail"
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    val result =
      postProcessor(logMeasurementValues = false, configs = configsFor(dpPass, dpFail))
        .validate(
          listOf(
            row(dataProviderName = dpPass, reportedImpressions = 10_000_000L),
            row(dataProviderName = dpFail, reportedImpressions = 8_500_000L),
          )
        )

    assertThat(result).isEqualTo(EdpValidationPostProcessor.ReportValidationResult.FAILED)
    assertThat(
        counterValue(
          "edp_validation.report_failures",
          Attributes.of(EdpValidationMetrics.DATA_PROVIDER_KEY, dpFail),
        )
      )
      .isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.report_failures",
          Attributes.of(EdpValidationMetrics.DATA_PROVIDER_KEY, dpPass),
        )
      )
      .isEqualTo(0)
    // report_failures increments exactly once across both DataProviders.
    assertThat(counterTotal("edp_validation.report_failures")).isEqualTo(1)
  }

  @Test
  fun `validate increments report_results exactly once per call`() {
    fakeCloudFunction.responseBody = resultResponse(10_000_000L)

    postProcessor(logMeasurementValues = false)
      .validate(listOf(row(reportedImpressions = 10_000_000L)))

    assertThat(counterTotal("edp_validation.report_results")).isEqualTo(1)
    assertThat(
        counterValue(
          "edp_validation.report_results",
          Attributes.of(EdpValidationMetrics.RESULT_KEY, "PASSED"),
        )
      )
      .isEqualTo(1)
  }

  /** Sum of a long counter's points matching [attributes] exactly. */
  private fun counterValue(name: String, attributes: Attributes): Long {
    val metric = metricReader.collectAllMetrics().find { it.name == name } ?: return 0L
    return metric.longSumData.points.filter { it.attributes == attributes }.sumOf { it.value }
  }

  /** Sum of all of a long counter's points, regardless of attributes. */
  private fun counterTotal(name: String): Long {
    val metric = metricReader.collectAllMetrics().find { it.name == name } ?: return 0L
    return metric.longSumData.points.sumOf { it.value }
  }

  /** Sum of a histogram's sample counts across points matching [attributes] exactly. */
  private fun histogramCount(name: String, attributes: Attributes): Long {
    val metric = metricReader.collectAllMetrics().find { it.name == name } ?: return 0L
    return metric.histogramData.points.filter { it.attributes == attributes }.sumOf { it.count }
  }

  private fun row(
    dataProviderName: String = DATA_PROVIDER,
    reportedImpressions: Long,
    vidSamplingWidth: Double = 1.0,
  ): EdpValidationPostProcessor.ImpressionDataRow =
    EdpValidationPostProcessor.ImpressionDataRow(
      dataProviderName = dataProviderName,
      entities = listOf(EdpValidationPostProcessor.Entity("campaign", "campaign-1", "")),
      startTimeSeconds = 1_700_000_000L,
      endTimeSeconds = 1_700_086_400L,
      reportedImpressions = reportedImpressions,
      vidSamplingWidth = vidSamplingWidth,
      filterExpression = "",
    )

  private fun resultResponse(value: Long): ByteArray =
    dataProviderImpressionQueryResponse {
        requestId = REQUEST_ID
        result = impressionCount { this.value = value }
      }
      .toByteArray()

  companion object {
    private const val DATA_PROVIDER = "dataProviders/edp-1"
    private const val REQUEST_ID = "f47ac10b-58cc-4372-a567-0e02b2c3d479"

    private val DEFAULT_TOLERANCE = toleranceConfig {
      warning = toleranceBand {
        thresholdFraction = 0.02
        minimumAbsoluteDeviation = 1
      }
      failure = toleranceBand {
        thresholdFraction = 0.10
        minimumAbsoluteDeviation = 1
      }
      minimumImpressionCount = 1000
    }
  }
}

/** [IdTokenProvider] that returns a fixed sample token without contacting Google. */
private class FakeIdTokenProvider : IdTokenProvider {
  override fun idTokenWithAudience(
    targetAudience: String,
    options: MutableList<IdTokenProvider.Option>?,
  ): IdToken = IdToken.create(JWT_TOKEN)

  companion object {
    private const val JWT_TOKEN =
      "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiYWRtaW4iOnRydWUsImlhdCI6MTUxNjIzOTAyMiwiZXhwIjoxNTE2MjQyNjIyfQ.KMUFsIDTnFmyG3nMiGM6H9FNFUROf3wh7SmqJp-QV30"
  }
}

/** In-process HTTP server standing in for a DataProvider's validation cloud function. */
private class FakeCloudFunction {
  private lateinit var server: HttpServer

  /** HTTP status code to return. */
  var responseStatus: Int = 200

  /** Response body bytes to return. */
  var responseBody: ByteArray = ByteArray(0)

  /** Number of requests received. */
  var requestCount: Int = 0
    private set

  /** Body bytes of the most recent request received. */
  var lastRequestBody: ByteArray = ByteArray(0)
    private set

  fun start(port: Int) {
    server = HttpServer.create(InetSocketAddress(port), 0)
    server.createContext("/") { exchange ->
      requestCount++
      lastRequestBody = exchange.requestBody.readBytes()
      val contentLength = if (responseBody.isEmpty()) -1L else responseBody.size.toLong()
      exchange.sendResponseHeaders(responseStatus, contentLength)
      exchange.responseBody.use { it.write(responseBody) }
    }
    server.executor = null
    server.start()
  }

  fun stop() {
    server.stop(0)
  }
}
