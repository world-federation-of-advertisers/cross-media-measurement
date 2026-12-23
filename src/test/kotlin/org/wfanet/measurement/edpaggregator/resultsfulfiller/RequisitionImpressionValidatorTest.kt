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

import com.google.auth.oauth2.IdToken
import com.google.auth.oauth2.IdTokenProvider
import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.Struct
import com.google.protobuf.Timestamp
import com.google.protobuf.util.JsonFormat
import com.google.type.Interval
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import org.junit.After
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryRequest
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponse.SkipDetail.SkipReason
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.impressionCount
import org.wfanet.measurement.api.v2alpha.DataProviderImpressionQueryResponseKt.skipDetail
import org.wfanet.measurement.api.v2alpha.EventGroupKey
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.impression
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt.EventGroupEntryKt.value
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt.eventGroupEntry
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt.events
import org.wfanet.measurement.api.v2alpha.dataProviderImpressionQueryResponse
import org.wfanet.measurement.api.v2alpha.measurementSpec
import org.wfanet.measurement.api.v2alpha.requisitionSpec
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfig
import org.wfanet.measurement.config.edpaggregator.dataProviderValidationConfigs
import org.wfanet.measurement.config.edpaggregator.httpEndpointSink
import org.wfanet.measurement.config.edpaggregator.toleranceBand
import org.wfanet.measurement.config.edpaggregator.toleranceConfig
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt.entityKey
import org.wfanet.measurement.edpaggregator.validation.EdpValidationMetrics
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor
import org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor.ReportValidationResult
import org.wfanet.measurement.edpaggregator.validation.ValidationCloudFunctionClient

@RunWith(JUnit4::class)
class RequisitionImpressionValidatorTest {
  private lateinit var server: HttpServer
  private lateinit var validator: RequisitionImpressionValidator
  @Volatile private var skip = false

  @Before
  fun setUp() {
    server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/") { exchange ->
      exchange.use {
        val query = DataProviderImpressionQueryRequest.parseFrom(exchange.requestBody)
        val response =
          dataProviderImpressionQueryResponse {
              requestId = query.requestId
              if (skip) {
                skipped = skipDetail { reason = SkipReason.FILTER_NOT_SUPPORTED }
              } else {
                result = impressionCount { value = PUBLISHER_COUNT }
              }
            }
            .toByteArray()
        exchange.sendResponseHeaders(200, response.size.toLong())
        exchange.responseBody.write(response)
      }
    }
    server.start()

    val configs = dataProviderValidationConfigs {
      configs += dataProviderValidationConfig {
        dataProvider = DATA_PROVIDER
        endpoint = httpEndpointSink { endpointUri = "http://127.0.0.1:${server.address.port}" }
        tolerance = toleranceConfig {
          minimumImpressionCount = 1
          warning = toleranceBand {
            thresholdFraction = 0.02
            minimumAbsoluteDeviation = 1
          }
          failure = toleranceBand {
            thresholdFraction = 0.10
            minimumAbsoluteDeviation = 1
          }
        }
      }
    }
    val metrics = EdpValidationMetrics()
    val tokenProvider = IdTokenProvider { _, _ ->
      IdToken.create("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0ZXN0IiwiZXhwIjoxODkzNDU2MDAwfQ.c2ln")
    }
    validator =
      RequisitionImpressionValidator(
        EdpValidationPostProcessor(
          configs,
          ValidationCloudFunctionClient(idTokenProvider = tokenProvider),
          logMeasurementValues = true,
          metrics,
        ),
        metrics,
      )
  }

  @After
  fun stopServer() {
    server.stop(0)
  }

  @Test
  fun `a failing outcome sink does not change a FAILED validation result`() {
    var attempted = false
    withOutcomeSink({
      attempted = true
      error("Outcome sink unavailable")
    }) {
      assertThat(validate(FAILED_COUNT)).isEqualTo(ReportValidationResult.FAILED)
    }
    assertThat(attempted).isTrue()
  }

  @Test
  fun `emitted outcome messages match the checker contract and omit measurement data`() {
    val messages = mutableListOf<String>()
    withOutcomeSink({ messages += it }) {
      assertThat(validate(PUBLISHER_COUNT)).isEqualTo(ReportValidationResult.PASSED)
      assertThat(validate(PUBLISHER_COUNT + 1)).isEqualTo(ReportValidationResult.PASSED)
      assertThat(validate(950_003L)).isEqualTo(ReportValidationResult.PASSED)
      assertThat(validate(FAILED_COUNT)).isEqualTo(ReportValidationResult.FAILED)
      skip = true
      assertThat(validate(FAILED_COUNT)).isEqualTo(ReportValidationResult.SKIPPED)
    }

    // The Python checker tests read the same fixture. Compare parsed JSON so field order can vary.
    val fixture =
      checkNotNull(
        Runfiles.preload().withSourceRepository("").getRuntimePath(Path.of(FIXTURE_RUNFILE))
      )
    assertThat(messages.map(::parseMessage))
      .containsExactlyElementsIn(Files.readAllLines(fixture).map(::parseMessage))
      .inOrder()
    for (message in messages) {
      assertThat(message).doesNotContain(ENTITY_ID)
      assertThat(message).doesNotContain(PUBLISHER_COUNT.toString())
      assertThat(message).doesNotContain(FAILED_COUNT.toString())
    }
  }

  private fun parseMessage(message: String): Struct {
    val marker = "EDPA_IMPRESSION_VALIDATION_OUTCOME "
    assertThat(message).startsWith(marker)
    assertThat(message).doesNotContain("\n")
    val json = Struct.newBuilder()
    JsonFormat.parser().merge(message.removePrefix(marker), json)
    return json.build()
  }

  private fun withOutcomeSink(sink: (String) -> Unit, block: () -> Unit) {
    val logger = Logger.getLogger(RequisitionImpressionValidator::class.java.name)
    val handler =
      object : Handler() {
        override fun publish(record: LogRecord) = sink(record.message)

        override fun flush() {}

        override fun close() {}
      }
    logger.addHandler(handler)
    try {
      block()
    } finally {
      logger.removeHandler(handler)
    }
  }

  private fun validate(reportedCount: Long): ReportValidationResult? {
    val key = checkNotNull(EventGroupKey.fromName("$DATA_PROVIDER/eventGroups/eg"))
    val interval =
      Interval.newBuilder()
        .setStartTime(Timestamp.newBuilder().setSeconds(100))
        .setEndTime(Timestamp.newBuilder().setSeconds(200))
        .build()
    val spec = requisitionSpec {
      events = events {
        eventGroups += eventGroupEntry {
          this.key = key.toName()
          value = value { collectionInterval = interval }
        }
      }
    }
    val group =
      ResolvedEventGroup(
        collectionIntervals = listOf(interval),
        eventGroupReferenceId = null,
        entityKey =
          entityKey {
            entityType = "campaign"
            entityId = ENTITY_ID
          },
      )
    return validator.validate(
      "$DATA_PROVIDER/requisitions/this-test",
      DATA_PROVIDER,
      measurementSpec { impression = impression {} },
      spec,
      ResolvedEventGroups(mapOf(key to group), null, emptySet()),
      MeasurementSpec.getDescriptor(),
      reportedCount,
    )
  }

  companion object {
    private const val DATA_PROVIDER = "dataProviders/meta"
    private const val ENTITY_ID = "private-campaign-id"
    private const val PUBLISHER_COUNT = 1_000_003L
    private const val FAILED_COUNT = 800_001L
    private const val FIXTURE_RUNFILE =
      "wfa_measurement_system/src/test/kotlin/org/wfanet/measurement/edpaggregator/" +
        "resultsfulfiller/impression_validation_outcomes.txt"
  }
}
