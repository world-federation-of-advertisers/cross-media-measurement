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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability

import com.google.cloud.functions.HttpRequest as FunctionRequest
import com.google.cloud.functions.HttpResponse as FunctionResponse
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.TextFormat
import com.google.protobuf.duration
import com.google.type.date
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.io.BufferedWriter
import java.io.File
import java.io.StringWriter
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Paths
import java.time.LocalDate
import java.time.ZoneId
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.config.edpaggregator.StorageParamsKt.fileSystemStorage
import org.wfanet.measurement.config.edpaggregator.copy
import org.wfanet.measurement.config.edpaggregator.dataAvailabilityMonitorConfig
import org.wfanet.measurement.config.edpaggregator.dataAvailabilityMonitorConfigs
import org.wfanet.measurement.config.edpaggregator.modelLineConfig
import org.wfanet.measurement.config.edpaggregator.modelLineCutoverConfig
import org.wfanet.measurement.config.edpaggregator.storageParams
import org.wfanet.measurement.gcloud.testing.FunctionsFrameworkInvokerProcess
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient

/**
 * Exercises the deployed entry point and measures scheduled check outcomes with an in-memory SDK.
 */
@RunWith(JUnit4::class)
class DataAvailabilityMonitorFunctionTest {

  private lateinit var functionProcess: FunctionsFrameworkInvokerProcess

  @get:Rule val tempFolder = TemporaryFolder()

  @After
  fun tearDown() {
    if (::functionProcess.isInitialized) {
      functionProcess.close()
    }
  }

  private fun writeCompletedDate(
    storageClient: FileSystemStorageClient,
    edpPath: String,
    modelLine: String,
    date: LocalDate,
  ): Unit = runBlocking {
    val dateString = date.toString()
    val dataPath = "$edpPath/model-line/$modelLine/$dateString/data_campaign_1"
    File(tempFolder.root, dataPath).parentFile.mkdirs()
    storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))

    val donePath = "$edpPath/model-line/$modelLine/$dateString/done"
    storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
  }

  private fun writeDoneOnlyDate(
    storageClient: FileSystemStorageClient,
    edpPath: String,
    modelLine: String,
    date: LocalDate,
  ): Unit = runBlocking {
    val dateString = date.toString()
    val donePath = "$edpPath/model-line/$modelLine/$dateString/done"
    File(tempFolder.root, donePath).parentFile.mkdirs()
    storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
  }

  private fun writeDataOnlyDate(
    storageClient: FileSystemStorageClient,
    edpPath: String,
    modelLine: String,
    date: LocalDate,
  ): Unit = runBlocking {
    val dateString = date.toString()
    val dataPath = "$edpPath/model-line/$modelLine/$dateString/data_campaign_1"
    File(tempFolder.root, dataPath).parentFile.mkdirs()
    storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
  }

  private fun writeLateArrivingDate(
    storageClient: FileSystemStorageClient,
    edpPath: String,
    modelLine: String,
    date: LocalDate,
  ): Unit = runBlocking {
    val dateString = date.toString()
    val donePath = "$edpPath/model-line/$modelLine/$dateString/done"
    File(tempFolder.root, donePath).parentFile.mkdirs()
    storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))

    // A metadata-named blob without the synced-by marker simulates a file that arrived after
    // DataAvailabilitySync ran (or was rewritten by the EDP) — the monitor should flag it.
    //
    // TODO(world-federation-of-advertisers/cross-media-measurement#3987): FileSystemStorageClient
    // does not support GCS custom object metadata, so the marker-based check is unverifiable at
    // the function level. The test currently passes for the wrong reason (every metadata-named
    // blob is treated as unsynced under this client). The positive case is covered only by
    // DataAvailabilityMonitorTest with InMemoryStorageClient.
    val metadataPath = "$edpPath/model-line/$modelLine/$dateString/metadata_campaign_1.binpb"
    storageClient.writeBlob(metadataPath, ByteString.copyFromUtf8("data"))
  }

  private fun startFunction(configText: String): Int {
    val configBucketDir = File(tempFolder.root, "configbucket")
    configBucketDir.mkdirs()
    File(configBucketDir, "monitor_config.textproto").writeText(configText)

    functionProcess =
      FunctionsFrameworkInvokerProcess(
        javaBinaryPath = FUNCTION_BINARY_PATH,
        classTarget = GCF_TARGET,
      )

    return runBlocking {
      functionProcess.start(
        mapOf(
          "DATA_AVAILABILITY_FILE_SYSTEM_PATH" to tempFolder.root.path,
          "EDPA_CONFIG_STORAGE_BUCKET" to "file://${configBucketDir.absolutePath}",
          "CONFIG_BLOB_KEY" to "monitor_config.textproto",
          "IMPRESSION_METADATA_TARGET" to "localhost:8443",
          "OTEL_METRICS_EXPORTER" to "none",
          "OTEL_TRACES_EXPORTER" to "none",
          "OTEL_LOGS_EXPORTER" to "none",
        )
      )
    }
  }

  private fun createConfig(
    edpPath: String,
    modelLines: List<String> = listOf(MODEL_LINE_RESOURCE_NAME),
    maxStaleDays: Int? = 3,
  ) = dataAvailabilityMonitorConfigs {
    configs += dataAvailabilityMonitorConfig {
      storage = storageParams { fileSystem = fileSystemStorage {} }
      edpImpressionPath = edpPath
      modelLines.forEach { modelLineName ->
        modelLineConfigs += modelLineConfig { modelLine = modelLineName }
      }
      timeZone = "UTC"
      if (maxStaleDays != null) {
        this.maxStaleDays = maxStaleDays
      }
    }
  }

  private fun invokeFunction(port: Int): HttpResponse<String> {
    val client = HttpClient.newHttpClient()
    val request = HttpRequest.newBuilder().uri(URI.create("http://localhost:$port")).GET().build()
    return client.send(request, HttpResponse.BodyHandlers.ofString())
  }

  @Test
  fun `returns 200 when all model lines are healthy`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    // Keep the latest upload comfortably within the staleness threshold.
    for (daysAgo in 2 downTo 0) {
      writeCompletedDate(storageClient, edpPath, MODEL_LINE_ID, today.minusDays(daysAgo.toLong()))
    }

    val config = createConfig(edpPath)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(response.body()).contains("healthy")
  }

  @Test
  fun `allows cutover contributors in separate storage configs`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val historicalPath = "edp/test/historical"
    val replacementPath = "edp/test/replacement"
    val today = LocalDate.now(ZoneId.of("UTC"))
    for (date in listOf(today.minusDays(1), today)) {
      writeCompletedDate(storageClient, historicalPath, HISTORICAL_MODEL_LINE_ID, date)
      writeCompletedDate(storageClient, replacementPath, REPLACEMENT_MODEL_LINE_ID, date)
    }
    val config = dataAvailabilityMonitorConfigs {
      configs += createConfig(historicalPath, listOf(HISTORICAL_MODEL_LINE)).configsList
      configs += createConfig(replacementPath, listOf(REPLACEMENT_MODEL_LINE)).configsList
      modelLineCutovers += modelLineCutoverConfig {
        externalModelLine = EXTERNAL_MODEL_LINE
        historicalModelLine = HISTORICAL_MODEL_LINE
        replacementModelLine = REPLACEMENT_MODEL_LINE
        cutoverDate = today.minusDays(1).toProtoDate()
        legacyRequiredThroughDate = today.toProtoDate()
        maximumReportDuration = duration { seconds = 86400 }
      }
    }

    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
  }

  @Test
  fun `returns 200 when model line is stale`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    // Leave a large margin so the assertion stays valid even if the date changes mid-test.
    for (daysAgo in 10 downTo 8) {
      writeCompletedDate(storageClient, edpPath, MODEL_LINE_ID, today.minusDays(daysAgo.toLong()))
    }

    val config = createConfig(edpPath)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(response.body()).contains("issues detected")
  }

  @Test
  fun `returns 200 when model line has gap`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    writeCompletedDate(storageClient, edpPath, MODEL_LINE_ID, today.minusDays(2))
    writeCompletedDate(storageClient, edpPath, MODEL_LINE_ID, today)

    val config = createConfig(edpPath = edpPath)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(response.body()).contains("issues detected")
  }

  @Test
  fun `returns 200 when date folder is missing done blob`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    writeDataOnlyDate(storageClient, edpPath, MODEL_LINE_ID, today)

    val config = createConfig(edpPath = edpPath)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(response.body()).contains("issues detected")
  }

  @Test
  fun `returns 200 when done blob has no corresponding data`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    writeDoneOnlyDate(storageClient, edpPath, MODEL_LINE_ID, today)

    val config = createConfig(edpPath = edpPath)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(response.body()).contains("issues detected")
  }

  @Test
  fun `returns 200 for an unmarked late-arriving fixture (smoke test)`() {
    // Smoke-test only. The late-arrival check requires the done blob to carry the synced-by
    // marker, but FileSystemStorageClient does not support GCS custom object metadata, so the
    // function cannot actually classify this fixture as late-arriving here. Semantic coverage
    // of the late-arrival path lives in DataAvailabilityMonitorTest (uses InMemoryStorageClient).
    // See #3988 for the broader telemetry-assertion limitation.
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    writeLateArrivingDate(storageClient, edpPath, MODEL_LINE_ID, today)

    val config = createConfig(edpPath = edpPath)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
  }

  @Test
  fun `uses default max stale days when config does not set it`() {
    val storageClient = FileSystemStorageClient(tempFolder.root)
    val edpPath = "edp/test/impressions"
    val today = LocalDate.now(ZoneId.of("UTC"))

    writeCompletedDate(storageClient, edpPath, MODEL_LINE_ID, today.minusDays(4))

    val config = createConfig(edpPath = edpPath, maxStaleDays = null)
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(200)
    assertThat(response.body()).contains("issues detected")
  }

  @Test
  fun `returns 500 when no model lines are configured`() {
    // Empty modelLines is a genuine misconfiguration (validation throws inside the function),
    // so the catch block returns 500. Distinct from "issue detected, ran successfully" cases.
    val edpPath = "edp/test/impressions"
    val config = createConfig(edpPath = edpPath, modelLines = emptyList())
    val port = startFunction(TextFormat.printer().printToString(config))
    val response = invokeFunction(port)

    assertThat(response.statusCode()).isEqualTo(500)
  }

  @Test
  fun `records an empty successful check and a failed check with separate identities`() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    val reader = InMemoryMetricReader.create()
    val otel =
      OpenTelemetrySdk.builder()
        .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
        .buildAndRegisterGlobal()
    try {
      val first =
        createConfig("edp/first/impressions").configsList.single().copy {
          dataProviderName = "dataProviders/first"
        }
      val second =
        createConfig("edp/second/impressions").configsList.single().copy {
          dataProviderName = "dataProviders/second"
          timeZone = "invalid/time-zone"
        }
      File(tempFolder.root, first.edpImpressionPath).mkdirs()
      val config = dataAvailabilityMonitorConfigs { configs += listOf(first, second) }
      val response = mock<FunctionResponse>()
      whenever(response.writer).thenReturn(BufferedWriter(StringWriter()))
      val function = DataAvailabilityMonitorFunction(config, tempFolder.root.path) {}
      function.service(mock<FunctionRequest>(), response)
      verify(response).setStatusCode(500)
      val metrics = reader.collectAllMetrics().associateBy { it.name }
      val provider = AttributeKey.stringKey("data_provider_name")
      val path = AttributeKey.stringKey("edpa.data_availability_monitor.edp_impression_path")
      val model = AttributeKey.stringKey("edpa.data_availability_monitor.model_line")
      val outcome = AttributeKey.stringKey("outcome")
      assertThat(
          metrics.getValue("edpa.data_availability.monitor_runs").longSumData.points.map {
            assertThat(it.attributes.get(model)).isEqualTo(MODEL_LINE_RESOURCE_NAME)
            listOf(it.attributes.get(provider), it.attributes.get(path), it.attributes.get(outcome))
          }
        )
        .containsExactly(
          listOf("dataProviders/first", first.edpImpressionPath, "success"),
          listOf("dataProviders/second", second.edpImpressionPath, "error"),
        )
      val lastSuccess =
        metrics
          .getValue("edpa.data_availability.monitor_last_success")
          .longGaugeData
          .points
          .single()
      assertThat(lastSuccess.attributes.get(provider)).isEqualTo("dataProviders/first")
      assertThat(lastSuccess.attributes.get(path)).isEqualTo(first.edpImpressionPath)
      assertThat(lastSuccess.attributes.get(model)).isEqualTo(MODEL_LINE_RESOURCE_NAME)
      assertThat(lastSuccess.value).isGreaterThan(0L)
      assertThat(metrics)
        .doesNotContainKey("edpa.data_availability.latest_completed_upload_stale_days")
    } finally {
      otel.close()
      Instrumentation.resetForTest()
      GlobalOpenTelemetry.resetForTest()
    }
  }

  companion object {
    private fun LocalDate.toProtoDate() = date {
      year = this@toProtoDate.year
      month = this@toProtoDate.monthValue
      day = this@toProtoDate.dayOfMonth
    }

    private const val MODEL_LINE_ID = "modelLineA"
    private const val MODEL_LINE_RESOURCE_NAME =
      "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA"
    private const val HISTORICAL_MODEL_LINE_ID = "historical"
    private const val REPLACEMENT_MODEL_LINE_ID = "replacement"
    private const val HISTORICAL_MODEL_LINE =
      "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
    private const val REPLACEMENT_MODEL_LINE =
      "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
    private const val EXTERNAL_MODEL_LINE =
      "modelProviders/provider1/modelSuites/suite1/modelLines/external"

    private val FUNCTION_BINARY_PATH =
      Paths.get(
        "wfa_measurement_system",
        "src",
        "main",
        "kotlin",
        "org",
        "wfanet",
        "measurement",
        "edpaggregator",
        "deploy",
        "gcloud",
        "dataavailability",
        "testing",
        "InvokeDataAvailabilityMonitorFunction",
      )
    private const val GCF_TARGET =
      "org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilityMonitorFunction"
  }
}
