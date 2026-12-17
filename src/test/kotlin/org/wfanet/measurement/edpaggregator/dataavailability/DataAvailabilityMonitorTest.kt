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

package org.wfanet.measurement.edpaggregator.dataavailability

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.export.MetricReader
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter
import java.io.File
import java.io.IOException
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityMonitorMetrics.EDP_IMPRESSION_PATH_ATTR
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityMonitorMetrics.MODEL_LINE_ATTR
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata as V1AlphaImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata as v1alphaImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataResponse
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

@RunWith(JUnit4::class)
class DataAvailabilityMonitorTest {

  @get:Rule val tempFolder = TemporaryFolder()

  private val DATA_PROVIDER_NAME = "dataProviders/testProvider1"
  private val BUCKET_NAME = "test-bucket"

  private val impressionMetadataServiceMock: ImpressionMetadataServiceCoroutineImplBase =
    mockService {
      onBlocking { listImpressionMetadata(org.mockito.kotlin.any<ListImpressionMetadataRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          assertThat(request.showDeleted).isTrue()
          assertThat(request.filter.state).isEqualTo(V1AlphaImpressionMetadata.State.DELETED)
          listImpressionMetadataResponse {
            impressionMetadata += v1alphaImpressionMetadata {
              name = "$DATA_PROVIDER_NAME/impressionMetadata/imp-deleted-1"
              blobUri =
                "gs://$BUCKET_NAME/$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-10/metadata_campaign_123.json"
              state = V1AlphaImpressionMetadata.State.DELETED
            }
          }
        }
    }

  private val noDeletedEntriesServiceMock: ImpressionMetadataServiceCoroutineImplBase =
    mockService {
      onBlocking { listImpressionMetadata(org.mockito.kotlin.any<ListImpressionMetadataRequest>()) }
        .thenAnswer { _ -> listImpressionMetadataResponse {} }
    }

  private val noncanonicalDeletedEntriesServiceMock: ImpressionMetadataServiceCoroutineImplBase =
    mockService {
      onBlocking { listImpressionMetadata(org.mockito.kotlin.any<ListImpressionMetadataRequest>()) }
        .thenAnswer { _ ->
          listImpressionMetadataResponse {
            impressionMetadata += v1alphaImpressionMetadata {
              name = "$DATA_PROVIDER_NAME/impressionMetadata/wrong-prefix"
              blobUri =
                "gs://$BUCKET_NAME/legacy/${MODEL_LINE_A.modelLineId}/2026-03-10/metadata.json"
              state = V1AlphaImpressionMetadata.State.DELETED
            }
            impressionMetadata += v1alphaImpressionMetadata {
              name = "$DATA_PROVIDER_NAME/impressionMetadata/invalid-date"
              blobUri =
                "gs://$BUCKET_NAME/$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/not-a-date/metadata.json"
              state = V1AlphaImpressionMetadata.State.DELETED
            }
          }
        }
    }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule { addService(impressionMetadataServiceMock) }

  @get:Rule val grpcTestServerRule2 = GrpcTestServerRule { addService(noDeletedEntriesServiceMock) }

  @get:Rule
  val grpcTestServerRule3 = GrpcTestServerRule { addService(noncanonicalDeletedEntriesServiceMock) }

  private val impressionMetadataStubForTest: ImpressionMetadataServiceCoroutineStub by lazy {
    ImpressionMetadataServiceCoroutineStub(grpcTestServerRule.channel)
  }

  private val noDeletedEntriesStub: ImpressionMetadataServiceCoroutineStub by lazy {
    ImpressionMetadataServiceCoroutineStub(grpcTestServerRule2.channel)
  }

  private val noncanonicalDeletedEntriesStub: ImpressionMetadataServiceCoroutineStub by lazy {
    ImpressionMetadataServiceCoroutineStub(grpcTestServerRule3.channel)
  }

  companion object {
    private const val EDP_IMPRESSION_PATH = "edp/edp1/vid-labeled-impressions"
    private val MODEL_LINE_A = ModelLineKey("provider1", "suite1", "modelLineA")
    private val MODEL_LINE_B = ModelLineKey("provider1", "suite1", "modelLineB")
    private val TODAY = LocalDate.of(2026, 3, 15)
    private val TIME_ZONE = ZoneId.of("UTC")

    private const val STALE_DAYS_METRIC = "edpa.data_availability.stale_days"
    private const val DATE_COUNT_METRIC = "edpa.data_availability.date_count"
    private const val NONCANONICAL_SPURIOUS_DELETION_COUNT_METRIC =
      "edpa.data_availability.noncanonical_spurious_deletion_count"
    private const val TEST_SYNC_ID = "test-sync-id"
  }

  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var metricExporter: InMemoryMetricExporter
  private lateinit var metricReader: MetricReader

  @Before
  fun initTelemetry() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    metricExporter = InMemoryMetricExporter.create()
    metricReader = PeriodicMetricReader.create(metricExporter)
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
        .buildAndRegisterGlobal()
  }

  @After
  fun cleanupTelemetry() {
    if (this::openTelemetry.isInitialized) {
      openTelemetry.close()
    }
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
  }

  private fun collectMetrics(): List<MetricData> {
    metricReader.forceFlush()
    return metricExporter.finishedMetricItems
  }

  private fun getDateStatusCount(metrics: List<MetricData>, status: String): Long? {
    val dateCountMetric = metrics.find { it.name == DATE_COUNT_METRIC } ?: return null
    val points =
      dateCountMetric.longSumData.points.filter {
        it.attributes.get(DataAvailabilityMonitorMetrics.DATE_STATUS_ATTR) == status
      }
    return points.takeIf { it.isNotEmpty() }?.sumOf { it.value }
  }

  private fun getDataDates(metrics: List<MetricData>, status: String): Set<String> {
    val dateCountMetric = metrics.find { it.name == DATE_COUNT_METRIC } ?: return emptySet()
    return dateCountMetric.longSumData.points
      .filter { it.attributes.get(DataAvailabilityMonitorMetrics.DATE_STATUS_ATTR) == status }
      .mapNotNull { it.attributes.get(DataAvailabilityMonitorMetrics.DATA_DATE_ATTR) }
      .toSet()
  }

  private fun createDoneBlob(
    storageClient: InMemoryStorageClient,
    modelLine: String,
    date: String,
    fileName: String = "done",
    synced: Boolean = true,
    availabilityPublished: Boolean = synced,
    includeSyncId: Boolean = synced,
  ): Unit = runBlocking {
    val path = "$EDP_IMPRESSION_PATH/model-line/$modelLine/$date/$fileName"
    storageClient.writeBlob(path, ByteString.copyFromUtf8("done"))
    val metadata = mutableMapOf<String, String>()
    if (synced) {
      metadata[DataAvailabilityBlobs.SYNCED_BY_KEY] = DataAvailabilityBlobs.SYNCED_BY_VALUE
    }
    if (includeSyncId) {
      metadata[DataAvailabilityBlobs.SYNC_ID_KEY] = TEST_SYNC_ID
    }
    if (availabilityPublished) {
      metadata[DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY] = TEST_SYNC_ID
    }
    if (metadata.isNotEmpty()) {
      storageClient.updateBlobMetadata(path, metadata = metadata)
    }
  }

  private fun createDataFile(
    storageClient: InMemoryStorageClient,
    modelLine: String,
    date: String,
    synced: Boolean = true,
  ): Unit = runBlocking {
    val path = "$EDP_IMPRESSION_PATH/model-line/$modelLine/$date/metadata_campaign_1.binpb"
    storageClient.writeBlob(path, ByteString.copyFromUtf8("data"))
    if (synced) {
      storageClient.updateBlobMetadata(
        path,
        metadata =
          mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
    }
  }

  private fun createStorageClient(): InMemoryStorageClient {
    return InMemoryStorageClient()
  }

  private fun ensureDirectories(modelLine: String, date: String) {
    val dir = File(tempFolder.root, "$EDP_IMPRESSION_PATH/model-line/$modelLine/$date")
    dir.mkdirs()
  }

  private fun getFile(modelLine: String, date: String, fileName: String): File {
    return File(tempFolder.root, "$EDP_IMPRESSION_PATH/model-line/$modelLine/$date/$fileName")
  }

  @Test
  fun `check returns no issues when all dates are present and recent`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in 12..15) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )
    assertThat(result.statuses).hasSize(1)

    val status = result.statuses.single()
    assertThat(status.modelLineKey).isEqualTo(MODEL_LINE_A)
    assertThat(status.isStale).isFalse()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).isEmpty()
    assertThat(status.datesWithoutDoneBlob).isEmpty()
    assertThat(status.healthyDates)
      .containsExactly(
        LocalDate.of(2026, 3, 12),
        LocalDate.of(2026, 3, 13),
        LocalDate.of(2026, 3, 14),
        LocalDate.of(2026, 3, 15),
      )
    assertThat(status.latestDate).isEqualTo(LocalDate.of(2026, 3, 15))
    assertThat(status.staleDays).isEqualTo(0)
  }

  @Test
  fun `check detects staleness when latest upload is too old`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in 9..11) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.isStale).isTrue()
    assertThat(status.staleDays).isEqualTo(4)
    assertThat(status.latestDate).isEqualTo(LocalDate.of(2026, 3, 11))
  }

  @Test
  fun `check detects gap in uploaded dates`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in listOf(12, 13, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.isStale).isFalse()
    assertThat(status.gapDates).containsExactly(LocalDate.of(2026, 3, 14))
  }

  @Test
  fun `check detects multiple gaps`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in listOf(10, 12, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.gapDates)
      .containsExactly(
        LocalDate.of(2026, 3, 11),
        LocalDate.of(2026, 3, 13),
        LocalDate.of(2026, 3, 14),
      )
  }

  @Test
  fun `check handles multiple model lines independently`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in 13..15) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }
    for (day in 9..11) {
      ensureDirectories(MODEL_LINE_B.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_B.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_B.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A, MODEL_LINE_B),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val statusA = result.statuses.first { it.modelLineKey == MODEL_LINE_A }
    assertThat(statusA.isStale).isFalse()
    assertThat(statusA.gapDates).isEmpty()

    val statusB = result.statuses.first { it.modelLineKey == MODEL_LINE_B }
    assertThat(statusB.isStale).isTrue()
    assertThat(statusB.staleDays).isEqualTo(4)
  }

  @Test
  fun `check returns null fields when model line has no uploads`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )
    val status = result.statuses.single()
    assertThat(status.isStale).isNull()
    assertThat(status.gapDates).isNull()
    assertThat(status.staleDays).isNull()
  }

  @Test
  fun `check does not flag staleness when within threshold`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in 10..12) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.isStale).isFalse()
    assertThat(status.staleDays).isEqualTo(3)
  }

  @Test
  fun `check detects both staleness and gaps simultaneously`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in listOf(8, 10)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.isStale).isTrue()
    assertThat(status.staleDays).isEqualTo(5)
    assertThat(status.gapDates).containsExactly(LocalDate.of(2026, 3, 9))
  }

  @Test
  fun `checkGaps returns no issues when all dates are contiguous`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in 12..15) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      val dataPath =
        "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-%02d/metadata_campaign_1.json"
          .format(day)
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val status = result.statuses.single()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).isEmpty()
    assertThat(status.datesWithoutDoneBlob).isEmpty()
    assertThat(status.isStale).isNull()
    assertThat(status.staleDays).isNull()
  }

  @Test
  fun `checkGaps detects gap dates`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (day in listOf(12, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      val dataPath =
        "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-%02d/metadata_campaign_1.json"
          .format(day)
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val status = result.statuses.single()
    assertThat(status.gapDates)
      .containsExactly(LocalDate.of(2026, 3, 13), LocalDate.of(2026, 3, 14))
    assertThat(status.isStale).isNull()
  }

  @Test
  fun `checkGaps returns null fields when model line has no uploads`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))
    val status = result.statuses.single()
    assertThat(status.gapDates).isNull()
    assertThat(status.isStale).isNull()
  }

  @Test
  fun `checkGaps detects empty date folder with done blob but no data files`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // March 13 has done + data, March 14 has only done (empty), March 15 has done + data
    for (day in listOf(13, 14, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }
    // Add data files for March 13 and 15 only
    for (day in listOf(13, 15)) {
      val dataPath =
        "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-%02d/metadata_campaign_1.json"
          .format(day)
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val status = result.statuses.single()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).containsExactly(LocalDate.of(2026, 3, 14))
  }

  @Test
  fun `checkGaps returns no issues when all folders have data files`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    for (day in 13..15) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      val dataPath =
        "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-%02d/metadata_campaign_1.json"
          .format(day)
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))
    assertThat(result.statuses.single().zeroImpressionDates).isEmpty()
  }

  @Test
  fun `checkFullStatus skips non-date folder names`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // Valid date folder
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    // Invalid date format folder - should be skipped
    val badPath = "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/not-a-date/done"
    File(tempFolder.root, badPath).parentFile.mkdirs()
    storageClient.writeBlob(badPath, ByteString.copyFromUtf8("done"))

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )
    val status = result.statuses.single()
    assertThat(status.latestDate).isEqualTo(LocalDate.of(2026, 3, 15))
    assertThat(status.gapDates).isEmpty()
  }

  @Test
  fun `checkGaps skips non-date folder names`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // Valid date folder
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    // Invalid date format folder - should be skipped
    val badPath = "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/not-a-date/done"
    File(tempFolder.root, badPath).parentFile.mkdirs()
    storageClient.writeBlob(badPath, ByteString.copyFromUtf8("done"))

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))
    val status = result.statuses.single()
    assertThat(status.latestDate).isEqualTo(LocalDate.of(2026, 3, 15))
    assertThat(status.gapDates).isEmpty()
  }

  @Test
  fun `checkFullStatus detects empty dates with done blob but no data files`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // March 13 has done + data, March 14 has only done (empty), March 15 has done + data
    for (day in listOf(13, 14, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }
    for (day in listOf(13, 15)) {
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).containsExactly(LocalDate.of(2026, 3, 14))
  }

  @Test
  fun `checkFullStatus throws when maxStaleDays is zero`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    assertFailsWith<IllegalArgumentException> {
      monitor.checkFullStatus(
        maxStaleDays = 0,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )
    }
  }

  @Test
  fun `constructor throws when activeModelLines is empty`() {
    val storageClient = createStorageClient()

    assertFailsWith<IllegalArgumentException> {
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = emptySet(),
        impressionMetadataStub = null,
        dataProviderName = null,
      )
    }
  }

  @Test
  fun `constructor throws when edpImpressionPath starts with slash`() {
    val storageClient = createStorageClient()

    assertFailsWith<IllegalArgumentException> {
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = "/$EDP_IMPRESSION_PATH",
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )
    }
  }

  @Test
  fun `constructor throws when edpImpressionPath ends with slash`() {
    val storageClient = createStorageClient()

    assertFailsWith<IllegalArgumentException> {
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = "$EDP_IMPRESSION_PATH/",
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )
    }
  }

  @Test
  fun `checkFullStatus returns no gaps when only one date exists`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).isEmpty()
    assertThat(status.datesWithoutDoneBlob).isEmpty()
    assertThat(status.staleDays).isEqualTo(0)
  }

  @Test
  fun `checkGaps returns no gaps when only one date exists`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val status = result.statuses.single()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).isEmpty()
    assertThat(status.datesWithoutDoneBlob).isEmpty()
    assertThat(status.isStale).isNull()
    assertThat(status.staleDays).isNull()
  }

  @Test
  fun `checkFullStatus detects date folders without done blob`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // March 13 and 15 have done + data, March 14 has data but no done blob
    for (day in listOf(13, 14, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }
    for (day in listOf(13, 15)) {
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.datesWithoutDoneBlob).containsExactly(LocalDate.of(2026, 3, 14))
    // A folder that has data but no "done" blob is reported under datesWithoutDoneBlob, not as a
    // gap (the date is present, just not finalized).
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).isEmpty()
  }

  @Test
  fun `checkGaps detects date folders without done blob`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // March 13 and 15 have done + data, March 14 has data but no done blob
    for (day in listOf(13, 14, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }
    for (day in listOf(13, 15)) {
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val status = result.statuses.single()
    assertThat(status.datesWithoutDoneBlob).containsExactly(LocalDate.of(2026, 3, 14))
    // A folder that has data but no "done" blob is reported under datesWithoutDoneBlob, not as a
    // gap (the date is present, just not finalized).
    assertThat(status.gapDates).isEmpty()
    assertThat(status.zeroImpressionDates).isEmpty()
  }

  @Test
  fun `checkFullStatus reports all metrics together`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // March 10: done + data (good)
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-10")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-10")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-10")

    // March 11: gap (missing entirely)

    // March 12: done but no data (incomplete)
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-12")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-12")

    // March 13: data but no done blob (datesWithoutDoneBlob)
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-13")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-13")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    // Stale: latest done date is March 12, today is March 15 = 3 days, not > 3
    // But gaps and other issues exist
    assertThat(status.staleDays).isEqualTo(3)
    assertThat(status.isStale).isFalse()
    assertThat(status.gapDates).containsExactly(LocalDate.of(2026, 3, 11))
    assertThat(status.zeroImpressionDates).containsExactly(LocalDate.of(2026, 3, 12))
    assertThat(status.datesWithoutDoneBlob).containsExactly(LocalDate.of(2026, 3, 13))
  }

  @Test
  fun `checkFullStatus emits stale days and gap metrics`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    for (day in listOf(8, 10)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    monitor.checkFullStatus(
      maxStaleDays = 3,
      timeZone = TIME_ZONE,
      clock = { TODAY },
      unprocessedDoneThreshold = Duration.ofHours(24),
      spuriousDeletionLookbackDays = null,
    )

    val metrics = collectMetrics()
    val metricByName = metrics.associateBy { it.name }

    assertThat(metricByName).containsKey(STALE_DAYS_METRIC)
    val stalePoint = metricByName.getValue(STALE_DAYS_METRIC).longGaugeData.points.single()
    assertThat(stalePoint.value).isEqualTo(5)
    assertThat(stalePoint.attributes.get(MODEL_LINE_ATTR)).isEqualTo(MODEL_LINE_A.toName())

    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_GAP)).isEqualTo(1)
  }

  @Test
  fun `checkFullStatus emits all metrics for combined issues`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    // March 10: done + data (good)
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-10")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-10")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-10")

    // March 11: gap (missing entirely)

    // March 12: done but no data (incomplete)
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-12")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-12")

    // March 13: data but no done blob (datesWithoutDoneBlob)
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-13")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-13")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    monitor.checkFullStatus(
      maxStaleDays = 3,
      timeZone = TIME_ZONE,
      clock = { TODAY },
      unprocessedDoneThreshold = Duration.ofHours(24),
      spuriousDeletionLookbackDays = null,
    )

    val metrics = collectMetrics()
    val metricByName = metrics.associateBy { it.name }

    assertThat(metricByName).containsKey(STALE_DAYS_METRIC)
    assertThat(metricByName.getValue(STALE_DAYS_METRIC).longGaugeData.points.single().value)
      .isEqualTo(3)

    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_GAP)).isEqualTo(1)
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_ZERO_IMPRESSION))
      .isEqualTo(1)
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB))
      .isEqualTo(1)
  }

  @Test
  fun `checkGaps emits gap metrics`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    for (day in listOf(12, 15)) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val metrics = collectMetrics()
    val dateCountMetric = metrics.find { it.name == DATE_COUNT_METRIC }
    assertThat(dateCountMetric).isNotNull()
    val gapPoints =
      dateCountMetric!!.longSumData.points.filter {
        it.attributes.get(DataAvailabilityMonitorMetrics.DATE_STATUS_ATTR) ==
          DataAvailabilityMonitorMetrics.STATUS_GAP
      }
    assertThat(gapPoints.map { it.value }).containsExactly(1L, 1L)
    assertThat(getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_GAP))
      .containsExactly("2026-03-13", "2026-03-14")
    gapPoints.forEach { gapPoint ->
      assertThat(gapPoint.attributes.get(MODEL_LINE_ATTR)).isEqualTo(MODEL_LINE_A.toName())
      assertThat(gapPoint.attributes.get(EDP_IMPRESSION_PATH_ATTR)).isEqualTo(EDP_IMPRESSION_PATH)
    }
  }

  @Test
  fun `checkFullStatus does not emit gap or issue metrics when healthy`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    for (day in 13..15) {
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-%02d".format(day))
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    monitor.checkFullStatus(
      maxStaleDays = 3,
      timeZone = TIME_ZONE,
      clock = { TODAY },
      unprocessedDoneThreshold = Duration.ofHours(24),
      spuriousDeletionLookbackDays = null,
    )

    val metrics = collectMetrics()
    val metricByName = metrics.associateBy { it.name }

    assertThat(metricByName).containsKey(STALE_DAYS_METRIC)
    assertThat(metricByName.getValue(STALE_DAYS_METRIC).longGaugeData.points.single().value)
      .isEqualTo(0)

    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_HEALTHY))
      .isEqualTo(3)

    assertThat(getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_HEALTHY)).isEmpty()
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_GAP)).isNull()
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_ZERO_IMPRESSION))
      .isNull()
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB))
      .isNull()
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_LATE_ARRIVING))
      .isNull()
  }

  @Test
  fun `checkFullStatus detects late-arriving data when metadata blob lacks marker`(): Unit =
    runBlocking {
      val storageClient = createStorageClient()

      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15", synced = false)

      val monitor =
        DataAvailabilityMonitor(
          storageClient = storageClient,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A),
          impressionMetadataStub = null,
          dataProviderName = null,
        )

      val result =
        monitor.checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { TODAY },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )

      val status = result.statuses.single()
      assertThat(status.lateArrivingDates).containsExactly(LocalDate.of(2026, 3, 15))
    }

  @Test
  fun `checkFullStatus reports no late-arriving data when all metadata blobs are marked`(): Unit =
    runBlocking {
      val storageClient = createStorageClient()

      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

      val monitor =
        DataAvailabilityMonitor(
          storageClient = storageClient,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A),
          impressionMetadataStub = null,
          dataProviderName = null,
        )

      val result =
        monitor.checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { TODAY },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )

      val status = result.statuses.single()
      assertThat(status.lateArrivingDates).isEmpty()
    }

  @Test
  fun `checkFullStatus ignores non-metadata files in date folder`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    // A synced metadata blob so the date is otherwise healthy.
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    // Unrelated blob (no "metadata" substring in filename, no marker) should not be flagged
    // even though it lacks the synced-by marker.
    storageClient.writeBlob(
      "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-15/junk_file",
      ByteString.copyFromUtf8("x"),
    )

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.lateArrivingDates).isEmpty()
  }

  @Test
  fun `checkGaps detects late-arriving data when metadata blob lacks marker`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15", synced = false)

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val result = monitor.checkGaps(unprocessedDoneThreshold = Duration.ofHours(24))

    val status = result.statuses.single()
    assertThat(status.lateArrivingDates).containsExactly(LocalDate.of(2026, 3, 15))
  }

  @Test
  fun `checkFullStatus emits late-arriving dates metric`(): Unit = runBlocking {
    val storageClient = createStorageClient()

    for (date in listOf("2026-03-14", "2026-03-15")) {
      ensureDirectories(MODEL_LINE_A.modelLineId, date)
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, date)
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, date, synced = false)
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    monitor.checkFullStatus(
      maxStaleDays = 3,
      timeZone = TIME_ZONE,
      clock = { TODAY },
      unprocessedDoneThreshold = Duration.ofHours(24),
      spuriousDeletionLookbackDays = null,
    )

    val metrics = collectMetrics()
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_LATE_ARRIVING))
      .isEqualTo(2)
    assertThat(getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_LATE_ARRIVING))
      .containsExactly("2026-03-14", "2026-03-15")
  }

  @Test
  fun `checkFullStatus throws when spurious lookback set but stub is not provided`(): Unit =
    runBlocking {
      val storageClient = createStorageClient()
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

      val monitor =
        DataAvailabilityMonitor(
          storageClient = storageClient,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A),
          impressionMetadataStub = null,
          dataProviderName = null,
        )

      assertFailsWith<IllegalStateException> {
        monitor.checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { TODAY },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = 90,
        )
      }
    }

  @Test
  fun `checkFullStatus rejects active entry returned for deleted state filter`() {
    val unexpectedStateServiceMock: ImpressionMetadataServiceCoroutineImplBase = mockService {
      onBlocking { listImpressionMetadata(org.mockito.kotlin.any<ListImpressionMetadataRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          assertThat(request.showDeleted).isTrue()
          assertThat(request.filter.state).isEqualTo(V1AlphaImpressionMetadata.State.DELETED)
          listImpressionMetadataResponse {
            impressionMetadata += v1alphaImpressionMetadata {
              name = "$DATA_PROVIDER_NAME/impressionMetadata/imp-active-1"
              blobUri =
                "gs://$BUCKET_NAME/$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-11/metadata_campaign_456.json"
              state = V1AlphaImpressionMetadata.State.ACTIVE
            }
          }
        }
    }
    val testRule = GrpcTestServerRule { addService(unexpectedStateServiceMock) }
    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          runBlocking {
            val storageClient = createStorageClient()
            ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
            createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
            createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

            val monitor =
              DataAvailabilityMonitor(
                storageClient = storageClient,
                edpImpressionPath = EDP_IMPRESSION_PATH,
                activeModelLines = setOf(MODEL_LINE_A),
                impressionMetadataStub = ImpressionMetadataServiceCoroutineStub(testRule.channel),
                dataProviderName = DATA_PROVIDER_NAME,
              )

            val exception =
              assertFailsWith<IllegalStateException> {
                monitor.checkFullStatus(
                  maxStaleDays = 3,
                  timeZone = TIME_ZONE,
                  clock = { TODAY },
                  unprocessedDoneThreshold = Duration.ofHours(24),
                  spuriousDeletionLookbackDays = 90,
                )
              }

            assertThat(exception)
              .hasMessageThat()
              .contains("ListImpressionMetadata returned ACTIVE for a DELETED state filter")
          }
        }
      }

    testRule.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `checkFullStatus detects spurious deletion when blob still exists`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    // Create a blob that matches the deleted entry's blobUri
    val blobPath =
      "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-10/metadata_campaign_123.json"
    storageClient.writeBlob(blobPath, ByteString.copyFromUtf8("data"))

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = impressionMetadataStubForTest,
        dataProviderName = DATA_PROVIDER_NAME,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = 90,
      )

    val status = result.statuses.single()
    assertThat(status.spuriousDeletionCount).isEqualTo(1)
    assertThat(status.legitimateDeletionCount).isEqualTo(0)
  }

  @Test
  fun `checkFullStatus counts legitimate deletion when blob is gone`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = impressionMetadataStubForTest,
        dataProviderName = DATA_PROVIDER_NAME,
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = 90,
      )

    val status = result.statuses.single()
    assertThat(status.spuriousDeletionCount).isEqualTo(0)
    assertThat(status.legitimateDeletionCount).isEqualTo(1)
  }

  @Test
  fun `checkFullStatus returns zero spurious counts when no deleted entries`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = noDeletedEntriesStub,
        dataProviderName = DATA_PROVIDER_NAME,
        clock = { Instant.parse("2026-03-15T06:00:00Z") },
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = 90,
      )

    val status = result.statuses.single()
    assertThat(status.spuriousDeletionCount).isEqualTo(0)
    val metrics = collectMetrics()
    val point =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count" }
        .longGaugeData
        .points
        .single()
    assertThat(point.value).isEqualTo(0)
    val observation =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_check_time" }
        .longGaugeData
        .points
        .single()
    assertThat(observation.value).isEqualTo(Instant.parse("2026-03-15T06:00:00Z").toEpochMilli())
    assertThat(observation.attributes)
      .isEqualTo(point.attributes.toBuilder().put("check_result", "clean").build())
    val undated =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count_without_date" }
        .longGaugeData
        .points
        .single()
    assertThat(undated.value).isEqualTo(0)
    assertThat(undated.attributes.get(DataAvailabilityMonitorMetrics.DATA_DATE_ATTR)).isNull()
    assertThat(metrics.map { it.name })
      .doesNotContain("edpa.data_availability.monitor_spurious_deletion_count_by_date")

    assertThat(status.legitimateDeletionCount).isEqualTo(0)
  }

  @Test
  fun `checkFullStatus emits spurious deletion metrics`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val blobPath =
      "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-10/metadata_campaign_123.json"
    storageClient.writeBlob(blobPath, ByteString.copyFromUtf8("data"))

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = impressionMetadataStubForTest,
        dataProviderName = DATA_PROVIDER_NAME,
        clock = { Instant.parse("2026-03-15T06:00:00Z") },
        storageRoot = "gs://$BUCKET_NAME",
      )

    monitor.checkFullStatus(
      maxStaleDays = 3,
      timeZone = TIME_ZONE,
      clock = { TODAY },
      unprocessedDoneThreshold = Duration.ofHours(24),
      spuriousDeletionLookbackDays = 90,
    )

    val metrics = collectMetrics()
    val check =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count" }
        .longGaugeData
        .points
        .single()
    assertThat(check.value).isEqualTo(1)
    val checkTime =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_check_time" }
        .longGaugeData
        .points
        .single()
    assertThat(checkTime.value).isEqualTo(Instant.parse("2026-03-15T06:00:00Z").toEpochMilli())
    assertThat(checkTime.attributes)
      .isEqualTo(check.attributes.toBuilder().put("check_result", "findings").build())
    assertThat(check.attributes.get(AttributeKey.stringKey("data_provider_name")))
      .isEqualTo(DATA_PROVIDER_NAME)
    assertThat(check.attributes.get(MODEL_LINE_ATTR)).isEqualTo(MODEL_LINE_A.toName())
    assertThat(check.attributes.get(EDP_IMPRESSION_PATH_ATTR)).isEqualTo(EDP_IMPRESSION_PATH)
    assertThat(check.attributes.get(DataAvailabilityMonitorMetrics.STORAGE_ROOT_ATTR))
      .isEqualTo("gs://$BUCKET_NAME")
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION))
      .isEqualTo(1)
    assertThat(getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION))
      .containsExactly("2026-03-10")

    val dated =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count_by_date" }
        .longSumData
        .points
        .single()
    assertThat(dated.value).isEqualTo(1)
    val diagnosticAttrs =
      check.attributes
        .toBuilder()
        .put(
          DataAvailabilityMonitorMetrics.SOURCE_ATTR,
          DataAvailabilityMonitorMetrics.SOURCE_MONITOR,
        )
        .build()
    assertThat(dated.attributes)
      .isEqualTo(
        diagnosticAttrs
          .toBuilder()
          .put(DataAvailabilityMonitorMetrics.DATA_DATE_ATTR, "2026-03-10")
          .build()
      )
    val undated =
      metrics
        .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count_without_date" }
        .longGaugeData
        .points
        .single()
    assertThat(undated.value).isEqualTo(0)
    assertThat(undated.attributes).isEqualTo(diagnosticAttrs)
  }

  @Test
  fun `spurious deletions belong to their storage root and a single impression path`() {
    val sibling = "$EDP_IMPRESSION_PATH/derived"
    val modelFolder = "model-line/${MODEL_LINE_A.modelLineId}"
    val within = "$EDP_IMPRESSION_PATH/$modelFolder/2026-03-10/inside.json"
    val before = "$EDP_IMPRESSION_PATH/$modelFolder/2026-03-01/before.json"
    val nested = "$sibling/$modelFolder/2026-03-12/derived.json"
    val unmatched = "legacy/metadata.json"
    val sameKeyOtherBucket = "$EDP_IMPRESSION_PATH/$modelFolder/2026-03-11/other.json"
    val rows =
      listOf(
        BUCKET_NAME to within,
        BUCKET_NAME to before,
        BUCKET_NAME to nested,
        BUCKET_NAME to unmatched,
        "other-bucket" to sameKeyOtherBucket,
      )
    val service: ImpressionMetadataServiceCoroutineImplBase = mockService {
      onBlocking { listImpressionMetadata(org.mockito.kotlin.any<ListImpressionMetadataRequest>()) }
        .thenReturn(
          listImpressionMetadataResponse {
            rows.forEachIndexed { index, (bucket, key) ->
              impressionMetadata += v1alphaImpressionMetadata {
                name = "$DATA_PROVIDER_NAME/impressionMetadata/test-$index"
                blobUri = "gs://$bucket/$key"
                state = V1AlphaImpressionMetadata.State.DELETED
              }
            }
          }
        )
    }
    val server = GrpcTestServerRule { addService(service) }
    val statement =
      object : org.junit.runners.model.Statement() {
        override fun evaluate() {
          runBlocking {
            val storageClient = createStorageClient()
            rows.forEach { (_, key) ->
              storageClient.writeBlob(key, ByteString.copyFromUtf8("data"))
            }
            val scopes =
              mapOf(
                MODEL_LINE_A to
                  DataAvailabilityMonitor.SpuriousDeletionScope(
                    setOf(EDP_IMPRESSION_PATH, sibling),
                    EDP_IMPRESSION_PATH,
                  )
              )
            for (path in listOf(EDP_IMPRESSION_PATH, sibling)) {
              DataAvailabilityMonitor(
                  storageClient = storageClient,
                  edpImpressionPath = path,
                  activeModelLines = setOf(MODEL_LINE_A),
                  monitoringWindows =
                    mapOf(
                      MODEL_LINE_A.toName() to
                        DataAvailabilityMonitor.MonitoringWindow(
                          startDate = LocalDate.parse("2026-03-05")
                        )
                    ),
                  impressionMetadataStub = ImpressionMetadataServiceCoroutineStub(server.channel),
                  dataProviderName = DATA_PROVIDER_NAME,
                  storageRoot = "gs://$BUCKET_NAME",
                  spuriousDeletionScopes = scopes,
                )
                .checkFullStatus(
                  maxStaleDays = 3,
                  timeZone = TIME_ZONE,
                  clock = { TODAY },
                  unprocessedDoneThreshold = Duration.ofHours(24),
                  spuriousDeletionLookbackDays = 90,
                )
            }
            val metrics = collectMetrics()
            val totals =
              metrics
                .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count" }
                .longGaugeData
                .points
                .associate { it.attributes.get(EDP_IMPRESSION_PATH_ATTR) to it.value }
            assertThat(totals).containsExactly(EDP_IMPRESSION_PATH, 3L, sibling, 1L)
            val undated =
              metrics
                .single { it.name == NONCANONICAL_SPURIOUS_DELETION_COUNT_METRIC }
                .longGaugeData
                .points
                .associate { it.attributes.get(EDP_IMPRESSION_PATH_ATTR) to it.value }
            assertThat(undated).containsExactly(EDP_IMPRESSION_PATH, 1L, sibling, 0L)
            assertThat(
                getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION)
              )
              .containsExactly("2026-03-01", "2026-03-10", "2026-03-12")
          }
        }
      }
    server.apply(statement, org.junit.runner.Description.EMPTY).evaluate()
  }

  @Test
  fun `checkFullStatus preserves and logs spurious deletions with noncanonical paths`(): Unit =
    runBlocking {
      val storageClient = createStorageClient()
      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")
      val wrongPrefixBlobPath = "legacy/${MODEL_LINE_A.modelLineId}/2026-03-10/metadata.json"
      val invalidDateBlobPath =
        "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/not-a-date/metadata.json"
      storageClient.writeBlob(wrongPrefixBlobPath, ByteString.copyFromUtf8("data"))
      storageClient.writeBlob(invalidDateBlobPath, ByteString.copyFromUtf8("data"))
      val logRecords = mutableListOf<LogRecord>()
      val logHandler =
        object : Handler() {
          override fun publish(record: LogRecord) {
            logRecords += record
          }

          override fun flush() {}

          override fun close() {}
        }
      val rootLogger = Logger.getLogger("")
      rootLogger.addHandler(logHandler)

      val result =
        try {
          DataAvailabilityMonitor(
              storageClient = storageClient,
              edpImpressionPath = EDP_IMPRESSION_PATH,
              activeModelLines = setOf(MODEL_LINE_A),
              impressionMetadataStub = noncanonicalDeletedEntriesStub,
              dataProviderName = DATA_PROVIDER_NAME,
            )
            .checkFullStatus(
              maxStaleDays = 3,
              timeZone = TIME_ZONE,
              clock = { TODAY },
              unprocessedDoneThreshold = Duration.ofHours(24),
              spuriousDeletionLookbackDays = 90,
            )
        } finally {
          rootLogger.removeHandler(logHandler)
        }

      val status = result.statuses.single()
      assertThat(status.spuriousDeletionCount).isEqualTo(2)
      assertThat(status.spuriousDeletionCountsByDate).isEmpty()
      val metrics = collectMetrics()
      val check =
        metrics
          .single { it.name == "edpa.data_availability.monitor_spurious_deletion_count" }
          .longGaugeData
          .points
          .single()
      assertThat(check.value).isEqualTo(2)
      assertThat(
          getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION)
        )
        .isEqualTo(2)
      assertThat(getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION))
        .isEmpty()
      val noncanonicalCountPoint =
        metrics
          .single { it.name == NONCANONICAL_SPURIOUS_DELETION_COUNT_METRIC }
          .longGaugeData
          .points
          .single()
      assertThat(noncanonicalCountPoint.value).isEqualTo(2)
      val undated =
        metrics
          .single {
            it.name == "edpa.data_availability.monitor_spurious_deletion_count_without_date"
          }
          .longGaugeData
          .points
          .single()
      assertThat(undated.value).isEqualTo(2)
      assertThat(undated.attributes)
        .isEqualTo(
          check.attributes
            .toBuilder()
            .put(
              DataAvailabilityMonitorMetrics.SOURCE_ATTR,
              DataAvailabilityMonitorMetrics.SOURCE_MONITOR,
            )
            .build()
        )
      assertThat(metrics.map { it.name })
        .doesNotContain("edpa.data_availability.monitor_spurious_deletion_count_by_date")
      assertThat(noncanonicalCountPoint.attributes.get(MODEL_LINE_ATTR))
        .isEqualTo(MODEL_LINE_A.toName())
      assertThat(noncanonicalCountPoint.attributes.get(EDP_IMPRESSION_PATH_ATTR))
        .isEqualTo(EDP_IMPRESSION_PATH)
      assertThat(noncanonicalCountPoint.attributes.get(DataAvailabilityMonitorMetrics.SOURCE_ATTR))
        .isEqualTo(DataAvailabilityMonitorMetrics.SOURCE_MONITOR)
      val noncanonicalWarnings =
        logRecords.filter { it.message.startsWith("Cannot determine the data date") }
      assertThat(noncanonicalWarnings).hasSize(2)
      assertThat(noncanonicalWarnings.map { it.message })
        .containsAtLeast(
          "Cannot determine the data date for spurious deletion " +
            "$DATA_PROVIDER_NAME/impressionMetadata/wrong-prefix: blob URI " +
            "gs://$BUCKET_NAME/$wrongPrefixBlobPath does not use the expected prefix and " +
            "YYYY-MM-DD folder structure " +
            "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/{date}/",
          "Cannot determine the data date for spurious deletion " +
            "$DATA_PROVIDER_NAME/impressionMetadata/invalid-date: blob URI " +
            "gs://$BUCKET_NAME/$invalidDateBlobPath does not use the expected prefix and " +
            "YYYY-MM-DD folder structure " +
            "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/{date}/",
        )
    }

  @Test
  fun `checkFullStatus does not flag late-arrival when done blob lacks marker`(): Unit =
    runBlocking {
      val storageClient = createStorageClient()

      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15", synced = false)
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15", synced = false)

      val monitor =
        DataAvailabilityMonitor(
          storageClient = storageClient,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A),
          impressionMetadataStub = null,
          dataProviderName = null,
          clock = { Instant.parse("2026-03-15T12:00:00Z") },
        )

      val result =
        monitor.checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { TODAY },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )

      val status = result.statuses.single()
      // Done blob lacks the marker, so the late-arrival check is suppressed regardless of
      // whether metadata blobs are marked.
      assertThat(status.lateArrivingDates).isEmpty()
    }

  @Test
  fun `checkFullStatus flags unprocessed done when done blob is older than threshold and lacks marker`():
    Unit = runBlocking {
    val storageClient = createStorageClient()

    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15", synced = false)
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
        // Done blob was created at "now" by InMemoryStorageClient; advance clock 25h.
        clock = { Instant.now().plus(Duration.ofHours(25)) },
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.unprocessedDoneDates).containsExactly(LocalDate.of(2026, 3, 15))
    assertThat(status.lateArrivingDates).isEmpty()
    assertThat(status.healthyDates).isEmpty()
  }

  @Test
  fun `checkFullStatus inspects every same-date upload marker`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    val modelLine = MODEL_LINE_A.modelLineId
    val date = "2026-03-15"
    ensureDirectories(modelLine, date)
    createDoneBlob(
      storageClient,
      modelLine,
      date,
      fileName = "done-${"a".repeat(64)}",
      synced = true,
    )
    createDoneBlob(
      storageClient,
      modelLine,
      date,
      fileName = "done-${"b".repeat(64)}",
      synced = false,
    )
    createDataFile(storageClient, modelLine, date)
    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
        clock = { Instant.now().plus(Duration.ofHours(25)) },
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    assertThat(result.statuses.single().unprocessedDoneDates)
      .containsExactly(LocalDate.of(2026, 3, 15))
  }

  @Test
  fun `checkFullStatus does not flag unprocessed done when done blob is younger than threshold`():
    Unit = runBlocking {
    val storageClient = createStorageClient()

    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15", synced = false)
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
        // Done blob created at "now"; clock is "now" too, so age is 0.
        clock = { Instant.now() },
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.unprocessedDoneDates).isEmpty()
    // Healthy: hasData = true, no late arrivals, no unprocessed done.
    assertThat(status.healthyDates).containsExactly(LocalDate.of(2026, 3, 15))
  }

  @Test
  fun `checkFullStatus flags latest attempt when prior publication marker exists`() = runBlocking {
    val storageClient = createStorageClient()

    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(
      storageClient,
      MODEL_LINE_A.modelLineId,
      "2026-03-15",
      synced = true,
      availabilityPublished = false,
    )
    storageClient.updateBlobMetadata(
      "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-15/done",
      metadata = mapOf(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY to "previous-sync-id"),
    )
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
        clock = { Instant.now().plus(Duration.ofHours(25)) },
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.unprocessedDoneDates).isEmpty()
    assertThat(status.unpublishedAvailabilityDates).containsExactly(LocalDate.of(2026, 3, 15))
    assertThat(status.healthyDates).isEmpty()
    val metrics = collectMetrics()
    assertThat(
        getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_UNPUBLISHED_AVAILABILITY)
      )
      .isEqualTo(1)
    assertThat(
        getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_UNPUBLISHED_AVAILABILITY)
      )
      .containsExactly("2026-03-15")
      .inOrder()
  }

  @Test
  fun `checkFullStatus does not flag fresh publication attempt on old done blob`(): Unit =
    runBlocking {
      val delegate = createStorageClient()
      val doneBlobKey =
        "$EDP_IMPRESSION_PATH/model-line/${MODEL_LINE_A.modelLineId}/2026-03-15/done"
      val now = Instant.parse("2026-03-16T12:00:00Z")

      ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
      createDoneBlob(
        delegate,
        MODEL_LINE_A.modelLineId,
        "2026-03-15",
        synced = true,
        availabilityPublished = false,
      )
      createDataFile(delegate, MODEL_LINE_A.modelLineId, "2026-03-15")
      val storageClient =
        object : StorageClient by delegate {
          fun withTestTimestamps(blob: StorageClient.Blob): StorageClient.Blob {
            if (blob.blobKey != doneBlobKey) return blob
            return object : StorageClient.Blob by blob {
              override val createTime: Instant = now.minus(Duration.ofDays(2))
              override val updateTime: Instant = now.minus(Duration.ofHours(1))
            }
          }

          override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
            return delegate.getBlob(blobKey)?.let(::withTestTimestamps)
          }

          override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> {
            return delegate.listBlobs(prefix).map(::withTestTimestamps)
          }
        }
      val monitor =
        DataAvailabilityMonitor(
          storageClient = storageClient,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A),
          impressionMetadataStub = null,
          dataProviderName = null,
          clock = { now },
        )

      val result =
        monitor.checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { TODAY },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )

      val status = result.statuses.single()
      assertThat(status.unprocessedDoneDates).isEmpty()
      assertThat(status.unpublishedAvailabilityDates).isEmpty()
      assertThat(status.healthyDates).containsExactly(LocalDate.of(2026, 3, 15))
    }

  @Test
  fun `checkFullStatus does not flag legacy synced done without attempt ID`() = runBlocking {
    val storageClient = createStorageClient()

    ensureDirectories(MODEL_LINE_A.modelLineId, "2026-03-15")
    createDoneBlob(
      storageClient,
      MODEL_LINE_A.modelLineId,
      "2026-03-15",
      synced = true,
      availabilityPublished = false,
      includeSyncId = false,
    )
    createDataFile(storageClient, MODEL_LINE_A.modelLineId, "2026-03-15")

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
        clock = { Instant.now().plus(Duration.ofHours(25)) },
      )

    val result =
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )

    val status = result.statuses.single()
    assertThat(status.unprocessedDoneDates).isEmpty()
    assertThat(status.unpublishedAvailabilityDates).isEmpty()
    assertThat(status.healthyDates).containsExactly(LocalDate.of(2026, 3, 15))
    val metrics = collectMetrics()
    assertThat(
        getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_UNPUBLISHED_AVAILABILITY)
      )
      .isNull()
  }

  @Test
  fun `checkFullStatus emits unprocessed_done metric`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (date in listOf("2026-03-14", "2026-03-15")) {
      ensureDirectories(MODEL_LINE_A.modelLineId, date)
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, date, synced = false)
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, date)
    }

    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        impressionMetadataStub = null,
        dataProviderName = null,
        clock = { Instant.now().plus(Duration.ofHours(25)) },
      )

    monitor.checkFullStatus(
      maxStaleDays = 3,
      timeZone = TIME_ZONE,
      clock = { TODAY },
      unprocessedDoneThreshold = Duration.ofHours(24),
      spuriousDeletionLookbackDays = null,
    )

    val metrics = collectMetrics()
    assertThat(getDateStatusCount(metrics, DataAvailabilityMonitorMetrics.STATUS_UNPROCESSED_DONE))
      .isEqualTo(2)
    assertThat(getDataDates(metrics, DataAvailabilityMonitorMetrics.STATUS_UNPROCESSED_DONE))
      .containsExactly("2026-03-14", "2026-03-15")
  }

  @Test
  fun `cutover replacement window reports missing cutover date only`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (date in listOf("2026-03-10", "2026-03-12", "2026-03-14", "2026-03-15")) {
      ensureDirectories(MODEL_LINE_A.modelLineId, date)
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, date)
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, date)
    }
    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        monitoringWindows =
          mapOf(
            MODEL_LINE_A.toName() to
              DataAvailabilityMonitor.MonitoringWindow(startDate = LocalDate.of(2026, 3, 13))
          ),
        impressionMetadataStub = null,
        dataProviderName = DATA_PROVIDER_NAME,
      )

    val status =
      monitor
        .checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { TODAY },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )
        .statuses
        .single()

    assertThat(status.gapDates).containsExactly(LocalDate.of(2026, 3, 13))
    assertThat(status.earliestDate).isEqualTo(LocalDate.of(2026, 3, 14))
    val metric = collectMetrics().single { it.name == "edpa.data_availability.monitor_gap_dates" }
    val gapPoint = metric.longGaugeData.points.single()
    assertThat(gapPoint.value).isEqualTo(1L)
    assertThat(gapPoint.attributes.get(AttributeKey.stringKey("data_provider_name")))
      .isEqualTo(DATA_PROVIDER_NAME)
    assertThat(gapPoint.attributes.get(MODEL_LINE_ATTR)).isEqualTo(MODEL_LINE_A.toName())
    assertThat(gapPoint.attributes.get(DataAvailabilityMonitorMetrics.EDP_IMPRESSION_PATH_ATTR))
      .isEqualTo(EDP_IMPRESSION_PATH)
  }

  @Test
  fun `cutover historical window is not stale after required period closes`(): Unit = runBlocking {
    val storageClient = createStorageClient()
    for (date in listOf("2026-03-12", "2026-03-13", "2026-03-14", "2026-03-16")) {
      ensureDirectories(MODEL_LINE_A.modelLineId, date)
      createDataFile(storageClient, MODEL_LINE_A.modelLineId, date)
      createDoneBlob(storageClient, MODEL_LINE_A.modelLineId, date)
    }
    val monitor =
      DataAvailabilityMonitor(
        storageClient = storageClient,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A),
        monitoringWindows =
          mapOf(
            MODEL_LINE_A.toName() to
              DataAvailabilityMonitor.MonitoringWindow(endDateInclusive = LocalDate.of(2026, 3, 14))
          ),
        impressionMetadataStub = null,
        dataProviderName = null,
      )

    val status =
      monitor
        .checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { LocalDate.of(2026, 3, 20) },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )
        .statuses
        .single()

    assertThat(status.isStale).isFalse()
    assertThat(status.gapDates).isEmpty()
    assertThat(status.latestDate).isEqualTo(LocalDate.of(2026, 3, 14))
    val overdue = collectMetrics().single { it.name == "edpa.data_availability.upload_overdue" }
    assertThat(overdue.longGaugeData.points.single().value).isEqualTo(0L)
  }

  @Test
  fun `closed model line does not page even when its last delivery was overdue`(): Unit =
    runBlocking {
      val storage = createStorageClient()
      val lastDelivery = "2026-03-10"
      val cutoff = LocalDate.of(2026, 3, 14)
      ensureDirectories(MODEL_LINE_A.modelLineId, lastDelivery)
      createDataFile(storage, MODEL_LINE_A.modelLineId, lastDelivery)
      createDoneBlob(storage, MODEL_LINE_A.modelLineId, lastDelivery)
      val monitor =
        DataAvailabilityMonitor(
          storageClient = storage,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A),
          monitoringWindows =
            mapOf(
              MODEL_LINE_A.toName() to
                DataAvailabilityMonitor.MonitoringWindow(endDateInclusive = cutoff)
            ),
          impressionMetadataStub = null,
          dataProviderName = DATA_PROVIDER_NAME,
        )

      for ((date, expected) in listOf(cutoff to 1L, cutoff.plusDays(1) to 0L)) {
        metricExporter.reset()
        val status =
          monitor
            .checkFullStatus(
              maxStaleDays = 3,
              timeZone = TIME_ZONE,
              clock = { date },
              unprocessedDoneThreshold = Duration.ofHours(24),
              spuriousDeletionLookbackDays = null,
            )
            .statuses
            .single()
        assertThat(status.isStale).isTrue()
        val overdue = collectMetrics().single { it.name == "edpa.data_availability.upload_overdue" }
        assertThat(overdue.longGaugeData.points.single().value).isEqualTo(expected)
      }
    }

  @Test
  fun `flags a never delivered replacement only after its cutover delivery grace`(): Unit =
    runBlocking {
      val replacement = MODEL_LINE_A
      val closed = MODEL_LINE_B
      val scheduled = ModelLineKey("provider1", "suite1", "modelLineC")
      val monitor =
        DataAvailabilityMonitor(
          storageClient = createStorageClient(),
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(replacement, closed, scheduled),
          monitoringWindows =
            mapOf(
              replacement.toName() to
                DataAvailabilityMonitor.MonitoringWindow(startDate = TODAY.minusDays(3)),
              closed.toName() to
                DataAvailabilityMonitor.MonitoringWindow(endDateInclusive = TODAY.minusDays(1)),
              scheduled.toName() to
                DataAvailabilityMonitor.MonitoringWindow(startDate = TODAY.plusDays(4)),
            ),
          impressionMetadataStub = null,
          dataProviderName = DATA_PROVIDER_NAME,
        )

      suspend fun checkMetrics(date: LocalDate): Collection<MetricData> {
        metricExporter.reset()
        monitor.checkFullStatus(
          maxStaleDays = 3,
          timeZone = TIME_ZONE,
          clock = { date },
          unprocessedDoneThreshold = Duration.ofHours(24),
          spuriousDeletionLookbackDays = null,
        )
        return collectMetrics()
      }

      fun countsByModelLine(
        metrics: Collection<MetricData>,
        metricName: String,
      ): Map<String?, Long> =
        metrics
          .single { it.name == "edpa.data_availability.$metricName" }
          .longGaugeData
          .points
          .associate { it.attributes.get(MODEL_LINE_ATTR) to it.value }

      val dayAfterCutover = checkMetrics(TODAY.minusDays(2))
      assertThat(countsByModelLine(dayAfterCutover, "monitor_gap_dates"))
        .containsEntry(replacement.toName(), 1L)
      assertThat(countsByModelLine(dayAfterCutover, "monitor_overdue_gap_dates"))
        .containsEntry(replacement.toName(), 0L)

      val atDeadline = checkMetrics(TODAY)
      assertThat(countsByModelLine(atDeadline, "no_completed_upload"))
        .containsExactly(replacement.toName(), 0L, closed.toName(), 0L, scheduled.toName(), 0L)
      assertThat(countsByModelLine(atDeadline, "monitor_gap_dates"))
        .containsEntry(replacement.toName(), 3L)
      assertThat(countsByModelLine(atDeadline, "monitor_overdue_gap_dates"))
        .containsEntry(replacement.toName(), 0L)

      val afterDeadline = checkMetrics(TODAY.plusDays(1))
      assertThat(countsByModelLine(afterDeadline, "no_completed_upload"))
        .containsExactly(replacement.toName(), 1L, closed.toName(), 0L, scheduled.toName(), 0L)
      assertThat(countsByModelLine(afterDeadline, "monitor_gap_dates"))
        .containsEntry(replacement.toName(), 4L)
      assertThat(countsByModelLine(afterDeadline, "monitor_overdue_gap_dates"))
        .containsEntry(replacement.toName(), 1L)
    }

  @Test
  fun `checks separate a never delivered model line from days since its latest completed upload`() =
    runBlocking {
      val storageClient = createStorageClient()
      val date = TODAY.minusDays(3).toString()
      ensureDirectories(MODEL_LINE_B.modelLineId, date)
      createDataFile(storageClient, MODEL_LINE_B.modelLineId, date)
      createDoneBlob(storageClient, MODEL_LINE_B.modelLineId, date)

      val monitor =
        DataAvailabilityMonitor(
          storageClient = storageClient,
          edpImpressionPath = EDP_IMPRESSION_PATH,
          activeModelLines = setOf(MODEL_LINE_A, MODEL_LINE_B),
          impressionMetadataStub = null,
          dataProviderName = "dataProviders/example",
        )
      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )
      val metrics = collectMetrics()
      val noUpload =
        metrics
          .single { it.name == "edpa.data_availability.no_completed_upload" }
          .longGaugeData
          .points
      assertThat(
          noUpload.associate {
            it.attributes.get(DataAvailabilityMonitorMetrics.MODEL_LINE_ATTR) to it.value
          }
        )
        .containsExactly(MODEL_LINE_A.toName(), 1L, MODEL_LINE_B.toName(), 0L)
      val stale =
        metrics
          .single { it.name == "edpa.data_availability.latest_completed_upload_stale_days" }
          .longGaugeData
          .points
          .single()
      assertThat(stale.value).isEqualTo(3L)
      assertThat(stale.attributes.get(DataAvailabilityMonitorMetrics.MODEL_LINE_ATTR))
        .isEqualTo(MODEL_LINE_B.toName())

      val overdue =
        metrics
          .single { it.name == "edpa.data_availability.upload_overdue" }
          .longGaugeData
          .points
          .single()
      assertThat(overdue.value).isEqualTo(0L)
      assertThat(overdue.attributes.get(DataAvailabilityMonitorMetrics.MODEL_LINE_ATTR))
        .isEqualTo(MODEL_LINE_B.toName())

      monitor.checkFullStatus(
        maxStaleDays = 3,
        timeZone = TIME_ZONE,
        clock = { TODAY.plusDays(1) },
        unprocessedDoneThreshold = Duration.ofHours(24),
        spuriousDeletionLookbackDays = null,
      )
      metricExporter.reset()
      val newlyOverdue =
        collectMetrics()
          .single { it.name == "edpa.data_availability.upload_overdue" }
          .longGaugeData
          .points
          .single()
      assertThat(newlyOverdue.value).isEqualTo(1L)
      assertThat(newlyOverdue.attributes.get(DataAvailabilityMonitorMetrics.MODEL_LINE_ATTR))
        .isEqualTo(MODEL_LINE_B.toName())
    }

  @Test
  fun `records successful failed and unattempted model lines at their actual check boundary`():
    Unit = runBlocking {
    val delegate = createStorageClient()
    val backendFailure = IOException("Model B storage listing failed")
    val storage =
      object : StorageClient by delegate {
        override suspend fun listBlobKeysAndPrefixes(prefix: String): Flow<String> {
          if (prefix.endsWith("/${MODEL_LINE_B.modelLineId}/")) throw backendFailure
          return delegate.listBlobKeysAndPrefixes(prefix)
        }
      }
    val third = ModelLineKey("provider1", "suite1", "modelLineC")
    val now = Instant.parse("2026-03-16T12:00:00Z")
    val monitor =
      DataAvailabilityMonitor(
        storageClient = storage,
        edpImpressionPath = EDP_IMPRESSION_PATH,
        activeModelLines = setOf(MODEL_LINE_A, MODEL_LINE_B, third),
        impressionMetadataStub = null,
        dataProviderName = DATA_PROVIDER_NAME,
        clock = { now },
        storageRoot = "gs://first-bucket",
      )

    assertThat(
        assertFailsWith<IOException> {
          monitor.checkFullStatus(
            3,
            TIME_ZONE,
            Duration.ofHours(24),
            spuriousDeletionLookbackDays = null,
          )
        }
      )
      .hasMessageThat()
      .isEqualTo(backendFailure.message)
    val metrics = collectMetrics().associateBy { it.name }
    val outcome = AttributeKey.stringKey("outcome")
    assertThat(
        metrics.getValue("edpa.data_availability.monitor_runs").longSumData.points.map {
          assertThat(it.attributes.get(DataAvailabilityMonitorMetrics.STORAGE_ROOT_ATTR))
            .isEqualTo("gs://first-bucket")
          it.attributes.get(MODEL_LINE_ATTR) to it.attributes.get(outcome)
        }
      )
      .containsExactly(MODEL_LINE_A.toName() to "success", MODEL_LINE_B.toName() to "error")
    val lastSuccess =
      metrics.getValue("edpa.data_availability.monitor_last_success").longGaugeData.points.single()
    assertThat(lastSuccess.attributes.get(MODEL_LINE_ATTR)).isEqualTo(MODEL_LINE_A.toName())
    assertThat(lastSuccess.value).isEqualTo(now.epochSecond)
  }
}
