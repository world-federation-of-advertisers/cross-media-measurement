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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.common.truth.Truth.assertThat
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.io.IOException
import java.time.Instant
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.config.edpaggregator.vidLabelingConfig
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingScheduledRunMetrics

@RunWith(JUnit4::class)
class VidLabelingMonitorModeTest {
  @Test
  fun `parses the dispatch mode`() {
    assertThat(parseMonitorMode("dispatch")).isEqualTo(MonitorMode.DISPATCH)
  }

  @Test
  fun `parses the health mode`() {
    assertThat(parseMonitorMode("health")).isEqualTo(MonitorMode.HEALTH)
  }

  @Test
  fun `returns null for an unrecognized mode`() {
    assertThat(parseMonitorMode("both")).isNull()
  }

  @Test
  fun `returns null for a null mode`() {
    assertThat(parseMonitorMode(null)).isNull()
  }

  @Test
  fun `returns null for an empty mode`() {
    assertThat(parseMonitorMode("")).isNull()
  }

  @Test
  fun `scheduled modes report independent results and continue after a provider fails`(): Unit =
    runBlocking {
      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { meterProvider ->
        val firstRun = Instant.parse("2026-12-01T00:00:00Z")
        var now = firstRun
        val metrics = VidLabelingScheduledRunMetrics(meterProvider.get("vid-function-test")) { now }
        val providers =
          listOf("dataProviders/first", "dataProviders/second").map { name ->
            vidLabelingConfig { dataProvider = name }
          }
        val initialHealthIssues =
          runScheduledMonitor(listOf(providers.last()), MonitorMode.HEALTH, metrics) { _, _ ->
            RunOutcome(hasIssues = false, completed = true)
          }
        assertThat(initialHealthIssues).isFalse()
        now = firstRun.plusSeconds(3600)
        val dispatchIssues =
          runScheduledMonitor(providers, MonitorMode.DISPATCH, metrics) { config, mode ->
            assertThat(mode).isEqualTo(MonitorMode.DISPATCH)
            if (config == providers.first()) throw IOException("broken dispatch")
            RunOutcome(hasIssues = false, completed = true)
          }
        val healthIssues =
          runScheduledMonitor(providers, MonitorMode.HEALTH, metrics) { config, mode ->
            assertThat(mode).isEqualTo(MonitorMode.HEALTH)
            if (config == providers.first()) RunOutcome(hasIssues = true, completed = true)
            else RunOutcome(hasIssues = false, completed = false)
          }
        assertThat(dispatchIssues).isTrue()
        assertThat(healthIssues).isTrue()
        val samples = reader.collectAllMetrics().associateBy { it.name }
        val task = AttributeKey.stringKey("task")
        val provider = AttributeKey.stringKey("data_provider_name")
        val result = AttributeKey.stringKey("result")
        assertThat(
            samples.getValue("edpa.vid_labeling.scheduled_runs").longSumData.points.map {
              Triple(
                it.attributes.get(task),
                it.attributes.get(provider),
                it.attributes.get(result),
              ) to it.value
            }
          )
          .containsExactly(
            Triple("dispatch", "dataProviders/first", "error") to 1L,
            Triple("dispatch", "dataProviders/second", "success") to 1L,
            Triple("health", "dataProviders/first", "success") to 1L,
            Triple("health", "dataProviders/second", "success") to 1L,
            Triple("health", "dataProviders/second", "error") to 1L,
          )
        assertThat(
            samples.getValue("edpa.vid_labeling.scheduled_last_success").longGaugeData.points.map {
              Triple(it.attributes.get(task), it.attributes.get(provider), it.value)
            }
          )
          .containsExactly(
            Triple("dispatch", "dataProviders/second", now.epochSecond),
            Triple("health", "dataProviders/first", now.epochSecond),
            Triple("health", "dataProviders/second", firstRun.epochSecond),
          )
      }
    }
}
