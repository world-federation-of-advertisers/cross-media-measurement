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

import com.google.cloud.functions.HttpRequest
import com.google.cloud.functions.HttpResponse
import com.google.common.truth.Truth.assertThat
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.io.BufferedWriter
import java.io.StringWriter
import java.time.Instant
import java.util.Optional
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.config.edpaggregator.vidLabelingConfig
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMonitor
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
        val monitors = providers.associateWith { mock<VidLabelingMonitor>() }
        val function = VidLabelingMonitorFunction(metrics, { providers }) { monitors.getValue(it) }
        fun invoke(mode: String) {
          val request = mock<HttpRequest>()
          whenever(request.getFirstQueryParameter("mode")).thenReturn(Optional.of(mode))
          val response = mock<HttpResponse>()
          whenever(response.writer).thenReturn(BufferedWriter(StringWriter()))
          function.service(request, response)
          verify(response).setStatusCode(200)
        }
        val completeHealth =
          VidLabelingMonitor.HealthResult(
            stuckUploads = emptyList(),
            failedModelLines = emptyList(),
            missingLabeledOutputs = 0,
            lateArrivingFiles = 0,
            missingDoneBlobs = 0,
            zeroImpressionDates = 0,
            unregisteredDoneBlobs = 0,
            ambiguousDoneMarkerLayouts = 0,
            missingRawFiles = 0,
            dataQualityCheckFailed = false,
            availabilityCheckFailed = false,
            phaseRecoveryCheckFailed = false,
            recoveredTransitions = 0,
            recoveryExhausted = 0,
            unrecoverableRecoveries = 0,
          )
        val first = monitors.getValue(providers.first())
        val second = monitors.getValue(providers.last())
        whenever(first.runHealth()).thenReturn(completeHealth.copy(stuckUploads = listOf("upload")))
        whenever(second.runHealth())
          .thenReturn(completeHealth, completeHealth.copy(phaseRecoveryCheckFailed = true))
        val dispatch = VidLabelingMonitor.DispatchOnlyResult(null, 0, false, false)
        whenever(first.runDispatch()).thenReturn(dispatch.copy(availabilityCheckFailed = true))
        whenever(second.runDispatch()).thenReturn(dispatch)
        invoke("health")
        now = firstRun.plusSeconds(3600)
        invoke("dispatch")
        invoke("health")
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
            Triple("health", "dataProviders/first", "success") to 2L,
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
