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

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.TextFormat
import com.google.protobuf.UnknownFieldSet
import com.google.protobuf.duration
import com.google.type.date
import com.sun.net.httpserver.HttpServer
import java.io.File
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Paths
import java.time.LocalDate
import java.time.ZoneId
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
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
 * Tests for [DataAvailabilityMonitorFunction] running in a separate JVM via
 * [FunctionsFrameworkInvokerProcess].
 *
 * TODO(world-federation-of-advertisers/cross-media-measurement#3988): Most tests assert on the HTTP
 *   response — see metrics export coverage separately from the subprocess. The function reports
 *   data availability issues via metrics and SEVERE logs (HTTP 500 is reserved for genuine function
 *   failures), so the "issue detected" tests below collapse into smoke tests verifying the function
 *   ran. Real semantic coverage of the alert paths lives in [DataAvailabilityMonitorTest], which
 *   uses [InMemoryMetricExporter] in-process. Once an in-process OTLP receiver is available,
 *   retrofit these tests to assert on the metric/log emissions.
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

  private fun startFunction(configText: String, extraEnv: Map<String, String> = emptyMap()): Int {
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
        ) + extraEnv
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
    val receiver = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val exports = LinkedBlockingQueue<UnknownFieldSet>()
    receiver.createContext("/v1/metrics") { request ->
      request.requestBody.use { body -> exports.add(UnknownFieldSet.parseFrom(body)) }
      request.sendResponseHeaders(200, -1)
      request.close()
    }
    receiver.start()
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
      // Ensure filesystem listing succeeds even though neither provider has completed uploads.
      File(tempFolder.root, first.edpImpressionPath).mkdirs()
      val config = dataAvailabilityMonitorConfigs { configs += listOf(first, second) }
      val port =
        startFunction(
          TextFormat.printer().printToString(config),
          mapOf(
            "OTEL_METRICS_EXPORTER" to "otlp",
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL" to "http/protobuf",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT" to
              "http://127.0.0.1:${receiver.address.port}/v1/metrics",
          ),
        )
      assertThat(invokeFunction(port).statusCode()).isEqualTo(500)
      val report = checkNotNull(exports.poll(10, TimeUnit.SECONDS)) { "No metrics export received" }
      // Decode only the OTLP fields under test: resource/scope/metric, gauge or
      // sum points, and the string labels on each numeric point.
      val metrics = report.messages(1).flatMap { it.messages(2) }.flatMap { it.messages(2) }
      val keyed = metrics.associateBy { it.string(1) }
      fun labels(metric: String, dataField: Int): List<Map<String, String>> =
        keyed.getValue(metric).messages(dataField).single().messages(1).map { point ->
          point.messages(7).associate { it.string(1) to it.messages(2).single().string(1) }
        }
      val provider = "data_provider_name"
      val path = "edpa.data_availability_monitor.edp_impression_path"
      val model = "edpa.data_availability_monitor.model_line"
      val common = mapOf(model to MODEL_LINE_RESOURCE_NAME)
      assertThat(labels("edpa.data_availability.monitor_runs", 7))
        .containsExactly(
          common +
            mapOf(
              provider to "dataProviders/first",
              path to first.edpImpressionPath,
              "outcome" to "success",
            ),
          common +
            mapOf(
              provider to "dataProviders/second",
              path to second.edpImpressionPath,
              "outcome" to "error",
            ),
        )
      assertThat(labels("edpa.data_availability.monitor_last_success", 5))
        .containsExactly(
          common + mapOf(provider to "dataProviders/first", path to first.edpImpressionPath)
        )
      assertThat(keyed)
        .doesNotContainKey("edpa.data_availability.latest_completed_upload_stale_days")
    } finally {
      receiver.stop(0)
    }
  }

  private fun UnknownFieldSet.messages(number: Int): List<UnknownFieldSet> =
    getField(number).lengthDelimitedList.map { UnknownFieldSet.parseFrom(it) }

  private fun UnknownFieldSet.string(number: Int): String =
    getField(number).lengthDelimitedList.single().toStringUtf8()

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
