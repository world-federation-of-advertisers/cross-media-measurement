/*
 * Copyright 2025 The Cross-Media Measurement Authors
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
import com.google.common.truth.extensions.proto.ProtoTruth.assertThat
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp
import com.google.protobuf.util.JsonFormat
import com.google.type.interval
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.ClientInterceptor
import io.grpc.ClientInterceptors
import io.grpc.MethodDescriptor
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter
import java.io.File
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.test.assertFailsWith
import kotlin.test.fail
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.never
import org.mockito.kotlin.spy
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.mockito.kotlin.wheneverBlocking
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProviderKt.dataAvailabilityMapEntry
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineImplBase
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt.DataProvidersCoroutineStub
import org.wfanet.measurement.api.v2alpha.GetDataProviderRequest
import org.wfanet.measurement.api.v2alpha.ReplaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.api.v2alpha.dataProvider
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.throttler.MinimumIntervalThrottler
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig
import org.wfanet.measurement.config.edpaggregator.DataAvailabilitySyncConfig.ExternalLabeledValidation.ModelBinding
import org.wfanet.measurement.edpaggregator.ModelLineCutover
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.BatchUndeleteImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.BatchUpdateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.ComputeModelLineBoundsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ComputeModelLineBoundsResponseKt.modelLineBoundMapEntry
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.batchUndeleteImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.batchUpdateImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.computeModelLineBoundsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.entityKeyGroup
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys
import org.wfanet.measurement.securecomputation.datawatcher.WatchedBlobs
import org.wfanet.measurement.storage.BlobChangedException
import org.wfanet.measurement.storage.BlobMetadataStorageClient
import org.wfanet.measurement.storage.BlobUri
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

enum class BlobEncoding {
  PROTO,
  JSON,
  EMPTY,
}

private const val DONE_BLOB_GENERATION = 77L

private suspend fun DataAvailabilitySync.sync(doneBlobPath: String): DataAvailabilitySync.Outcome =
  sync(doneBlobPath, TestDataAvailabilitySyncLease.NAME, DONE_BLOB_GENERATION) {}

private suspend fun DataAvailabilitySync.sync(
  doneBlobPath: String,
  doneBlobGeneration: Long,
): DataAvailabilitySync.Outcome =
  sync(doneBlobPath, TestDataAvailabilitySyncLease.NAME, doneBlobGeneration) {}

private suspend fun DataAvailabilitySync.sync(
  doneBlobPath: String,
  ensureLeaseActive: suspend () -> Unit,
): DataAvailabilitySync.Outcome =
  sync(
    doneBlobPath,
    TestDataAvailabilitySyncLease.NAME,
    DONE_BLOB_GENERATION,
    ensureLeaseActive = ensureLeaseActive,
  )

private object TestDataAvailabilitySyncLease {
  const val NAME =
    "dataProviders/test/dataAvailabilitySyncLeases/11111111-1111-4111-8111-111111111111"
}

@RunWith(JUnit4::class)
class DataAvailabilitySyncTest {
  private val logRecords = mutableListOf<LogRecord>()
  private val rootLogger = Logger.getLogger("")
  private val logHandler =
    object : Handler() {
      override fun publish(record: LogRecord) {
        logRecords += record
      }

      override fun flush() {}

      override fun close() {}
    }

  @Before
  fun setUpLogging() {
    logRecords.clear()
    rootLogger.addHandler(logHandler)
  }

  @After
  fun tearDownLogging() {
    rootLogger.removeHandler(logHandler)
  }

  private val bucket = "file:///my-bucket"
  private val folderPrefix = "edp/edpa_edp/timestamp/"
  private val existingRawImpressionUpload =
    "dataProviders/dataProvider123/rawImpressionUploads/upload-1"
  private val dataProviderKeyAttributeKey =
    AttributeKey.stringKey("edpa.data_availability_sync.data_provider_key")
  private val syncStatusAttributeKey =
    AttributeKey.stringKey("edpa.data_availability_sync.sync_status")
  private val rpcMethodAttributeKey =
    AttributeKey.stringKey("edpa.data_availability_sync.rpc_method")
  private val statusCodeAttributeKey =
    AttributeKey.stringKey("edpa.data_availability_sync.status_code")

  companion object {
    private const val SYNC_DURATION_METRIC = "edpa.data_availability.sync_duration"
    private const val RECORDS_SYNCED_METRIC = "edpa.data_availability.records_synced"
    private const val CMMS_RPC_ERRORS_METRIC = "edpa.data_availability.cmms_rpc_errors"
    private const val SNAPSHOT_VALIDATION_FAILURES_METRIC =
      "edpa.data_availability.snapshot_validation_failures"
    private const val DATE_COUNT_METRIC = "edpa.data_availability.date_count"
    private const val DEFAULT_BATCH_SIZE = 100
    private const val RAW_IMPRESSION_UPLOAD =
      "dataProviders/dataProvider123/rawImpressionUploads/upload-1"
    private const val MODEL_LINE =
      "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
  }

  private val currentAvailability = mutableListOf<DataProvider.DataAvailabilityMapEntry>()
  private val dataProvidersServiceMock: DataProvidersCoroutineImplBase = mockService {
    onBlocking { getDataProvider(any<GetDataProviderRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<GetDataProviderRequest>(0)
        dataProvider {
          name = request.name
          dataAvailabilityIntervals += currentAvailability
        }
      }
    onBlocking { replaceDataAvailabilityIntervals(any<ReplaceDataAvailabilityIntervalsRequest>()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ReplaceDataAvailabilityIntervalsRequest>(0)
        currentAvailability.clear()
        currentAvailability += request.dataAvailabilityIntervalsList
        dataProvider {
          name = request.name
          dataAvailabilityIntervals += currentAvailability
        }
      }
  }

  private val impressionMetadataServiceMock: ImpressionMetadataServiceCoroutineImplBase =
    mockService {
      onBlocking { listImpressionMetadata(any<ListImpressionMetadataRequest>()) }
        .thenAnswer { listImpressionMetadataResponse {} }
      onBlocking { batchCreateImpressionMetadata(any<BatchCreateImpressionMetadataRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<BatchCreateImpressionMetadataRequest>(0)
          batchCreateImpressionMetadataResponse {
            impressionMetadata +=
              request.requestsList.mapIndexed { index, createRequest ->
                createRequest.impressionMetadata.copy {
                  name = "${request.parent}/impressionMetadata/im-$index"
                }
              }
          }
        }
      onBlocking { batchUpdateImpressionMetadata(any<BatchUpdateImpressionMetadataRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<BatchUpdateImpressionMetadataRequest>(0)
          batchUpdateImpressionMetadataResponse {
            impressionMetadata +=
              request.requestsList.mapIndexed { index, updateRequest ->
                // Return the input metadata with a name set (simulating server response)
                updateRequest.impressionMetadata.copy {
                  name = "${request.parent}/impressionMetadata/im-$index"
                }
              }
          }
        }
      onBlocking { batchUndeleteImpressionMetadata(any<BatchUndeleteImpressionMetadataRequest>()) }
        .thenAnswer { batchUndeleteImpressionMetadataResponse {} }
      onBlocking { computeModelLineBounds(any<ComputeModelLineBoundsRequest>()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ComputeModelLineBoundsRequest>(0)
          // Build some fake proto data for the response
          computeModelLineBoundsResponse {
            modelLineBounds += modelLineBoundMapEntry {
              key = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA"
              value = interval {
                startTime = timestamp { seconds = 100 }
                endTime = timestamp { seconds = 200 }
              }
            }
          }
        }
    }

  private val dataProvidersStub: DataProvidersCoroutineStub by lazy {
    DataProvidersCoroutineStub(grpcTestServerRule.channel)
  }

  private val impressionMetadataStub: ImpressionMetadataServiceCoroutineStub by lazy {
    ImpressionMetadataServiceCoroutineStub(grpcTestServerRule.channel)
  }

  private data class MetricsTestEnvironment(
    val metrics: DataAvailabilitySyncMetrics,
    val metricExporter: InMemoryMetricExporter,
    val metricReader: PeriodicMetricReader,
    val openTelemetry: OpenTelemetrySdk,
  ) {
    fun close() {
      openTelemetry.close()
      GlobalOpenTelemetry.resetForTest()
      Instrumentation.resetForTest()
    }
  }

  private fun createMetricsEnvironment(): MetricsTestEnvironment {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    val metricExporter = InMemoryMetricExporter.create()
    val metricReader = PeriodicMetricReader.create(metricExporter)
    val meterProvider = SdkMeterProvider.builder().registerMetricReader(metricReader).build()
    val openTelemetry =
      OpenTelemetrySdk.builder().setMeterProvider(meterProvider).buildAndRegisterGlobal()
    val meter = meterProvider.get("data-availability-sync-test")
    return MetricsTestEnvironment(
      DataAvailabilitySyncMetrics(meter),
      metricExporter,
      metricReader,
      openTelemetry,
    )
  }

  private fun getDateStatusCount(metrics: List<MetricData>, status: String): Long? {
    val dateCountMetric = metrics.find { it.name == DATE_COUNT_METRIC } ?: return null
    return dateCountMetric.longSumData.points
      .find { it.attributes.get(DataAvailabilityMonitorMetrics.DATE_STATUS_ATTR) == status }
      ?.value
  }

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(dataProvidersServiceMock)
    addService(impressionMetadataServiceMock)
  }

  @get:Rule val tempFolder = TemporaryFolder()

  @Test
  fun `publication timestamp advances only for actual successful Kingdom publication`() =
    runBlocking<Unit> {
      val storageClient = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))
      val provider = "dataProviders/dataProvider123"
      val outputRoot = "edp/edpa_edp"
      val sync = newDataAvailabilitySync(storageClient)
      assertThat(sync.sync("$bucket/" + folderPrefix + "done"))
        .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      val publishedAt =
        checkNotNull(
          DataAvailabilityPublicationStatus.read(storageClient, outputRoot, provider, MODEL_LINE)
        )
      storageClient.writeBlob(outputRoot + "/empty/done", ByteString.EMPTY)
      assertThat(sync.sync("$bucket/$outputRoot/empty/done"))
        .isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
      assertThat(
          DataAvailabilityPublicationStatus.read(storageClient, outputRoot, provider, MODEL_LINE)
        )
        .isEqualTo(publishedAt)
      whenever(dataProvidersServiceMock.replaceDataAvailabilityIntervals(any()))
        .thenThrow(Status.UNAVAILABLE.asRuntimeException())
      assertFailsWith<Exception> { sync.sync("$bucket/" + folderPrefix + "done") }
      assertThat(
          DataAvailabilityPublicationStatus.read(storageClient, outputRoot, provider, MODEL_LINE)
        )
        .isEqualTo(publishedAt)
    }

  @Test
  fun `sync applies configured Kingdom publication timeout`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))
    var rpcHadDeadline = false
    val deadlineCapturingChannel =
      ClientInterceptors.intercept(
        grpcTestServerRule.channel,
        object : ClientInterceptor {
          override fun <ReqT : Any, RespT : Any> interceptCall(
            method: MethodDescriptor<ReqT, RespT>,
            callOptions: CallOptions,
            next: Channel,
          ): ClientCall<ReqT, RespT> {
            if (method.fullMethodName.endsWith("/ReplaceDataAvailabilityIntervals")) {
              rpcHadDeadline = callOptions.deadline != null
            }
            return next.newCall(method, callOptions)
          }
        },
      )
    val deadlineApplyingStub = spy(DataProvidersCoroutineStub(deadlineCapturingChannel))
    val publicationTimeout = Duration.ofMinutes(2)
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        deadlineApplyingStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        RecordingThrottler(),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        kingdomPublicationTimeout = publicationTimeout,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync(
      "$bucket/${folderPrefix}done",
      TestDataAvailabilitySyncLease.NAME,
      DONE_BLOB_GENERATION,
    ) {}

    verify(deadlineApplyingStub)
      .withDeadlineAfter(publicationTimeout.toNanos(), TimeUnit.NANOSECONDS)
    assertThat(rpcHadDeadline).isTrue()
  }

  @Test
  fun `plain legacy marker needs no upload proof only at a trusted managed source`() = runBlocking {
    val source = VersionedBlobMetadataStorageClient()
    val managedBucket = "my-managed-bucket"
    val managedPath = "edp/edpa_edp"
    val markerKey = "$managedPath/model-line/modelLine1/2026-03-15/done"
    val marker =
      source.writeVersion(markerKey, ByteString.EMPTY, Instant.parse("2026-03-15T00:01:00Z"))
    val config =
      DataAvailabilitySyncConfig.newBuilder()
        .apply {
          dataProvider = "dataProviders/dataProvider123"
          dataAvailabilityStorageBuilder.gcsBuilder.bucketName = managedBucket
          edpImpressionPath = "edp/publisher"
          vidLabeledImpressionPath = managedPath
          externalLabeledValidationBuilder.apply {
            proofPrefixUri = "gs://config/passes"
            putModelBindings(
              MODEL_LINE,
              ModelBinding.newBuilder()
                .setPopulationSpecUri("gs://config/spec")
                .setEventDescriptorUri("gs://config/descriptor")
                .setEventType("test.Event")
                .build(),
            )
          }
        }
        .build()
    val policy =
      checkNotNull(
        ExternalLabeledUploadValidation.fromConfig(config, { InMemoryStorageClient() }) { 1 }
      )
    val sync = newExternalDataAvailabilitySync(source, policy)

    assertThat(
        sync.sync(
          "gs://$managedBucket/$markerKey",
          TestDataAvailabilitySyncLease.NAME,
          marker.generation,
        ) {}
      )
      .isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
    assertFailsWith<IllegalStateException> {
      sync.sync(
        "gs://untrusted/$markerKey",
        TestDataAvailabilitySyncLease.NAME,
        marker.generation,
      ) {}
    }
    val nestedManaged =
      config
        .toBuilder()
        .setVidLabeledImpressionPath("edp")
        .putModelLineDataSources(
          MODEL_LINE,
          DataAvailabilitySyncConfig.ModelLineDataSource.newBuilder()
            .setEdpImpressionPath(managedPath)
            .setStorage(config.dataAvailabilityStorage)
            .build(),
        )
        .build()
    val nestedPolicy =
      checkNotNull(
        ExternalLabeledUploadValidation.fromConfig(nestedManaged, { InMemoryStorageClient() }) { 1 }
      )
    val nestedSync = newExternalDataAvailabilitySync(source, nestedPolicy)
    assertThat(
        nestedSync.sync(
          "gs://$managedBucket/$markerKey",
          TestDataAvailabilitySyncLease.NAME,
          marker.generation,
        ) {}
      )
      .isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)

    // The identical override under a different bucket is an external source, even
    // though the key is nested under the managed path in that separate bucket.
    val externalSource =
      nestedManaged
        .getModelLineDataSourcesOrThrow(MODEL_LINE)
        .toBuilder()
        .apply { storageBuilder.gcsBuilder.bucketName = "external-override" }
        .build()
    val externalConfig =
      nestedManaged.toBuilder().putModelLineDataSources(MODEL_LINE, externalSource).build()
    val externalPolicy =
      checkNotNull(
        ExternalLabeledUploadValidation.fromConfig(externalConfig, { InMemoryStorageClient() }) {
          1
        }
      )
    assertThat(
        externalPolicy.isExternalModelLinePrefix(
          "gs://external-override",
          "$managedPath/model-line/modelLine1/",
        )
      )
      .isTrue()
    val externalSync = newExternalDataAvailabilitySync(source, externalPolicy)
    assertFailsWith<IllegalStateException> {
      externalSync.sync(
        "gs://external-override/$markerKey",
        TestDataAvailabilitySyncLease.NAME,
        marker.generation,
      ) {}
    }
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `external sync cannot mutate metadata or availability without proof`() = runBlocking {
    val source = VersionedBlobMetadataStorageClient()
    val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
    val uploadedAt = Instant.parse("2026-03-15T00:01:00Z")
    val data = "external/data.recordio"
    source.writeVersion(data, ByteString.copyFromUtf8("data"), uploadedAt)
    source.writeVersion(
      "$dateFolder/metadata.binpb",
      externalBlobDetails(data).toByteString(),
      uploadedAt,
    )
    val done = source.writeVersion("$dateFolder/done", ByteString.EMPTY, uploadedAt.plusSeconds(1))
    val binding =
      ModelBinding.newBuilder()
        .setPopulationSpecUri("gs://config/spec")
        .setPopulationSpecGeneration(1)
        .setEventDescriptorUri("gs://config/descriptor")
        .setEventDescriptorGeneration(1)
        .setEventType("test.Event")
        .setEventTemplateVersion(1)
        .build()
    val sync =
      newExternalDataAvailabilitySync(
        source,
        ExternalLabeledUploadValidation(
          "dataProviders/dataProvider123",
          InMemoryStorageClient(),
          "passes",
          mapOf(MODEL_LINE to binding),
        ),
      )
    assertFailsWith<UnvalidatedExternalLabeledUploadException> {
      sync.sync(
        "$bucket/$dateFolder/done",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = done.generation,
        externalDoneBlobCreateTime = done.createTime,
      ) {}
    }
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, never()) { batchCreateImpressionMetadata(any()) }
    assertThat(source.metadataUpdates).isEmpty()
  }

  @Test
  fun `external sync rechecks a newly published neighboring date before publishing`() =
    runBlocking {
      val source = VersionedBlobMetadataStorageClient()
      val root = "edp/edpa_edp/model-line/modelLine1"
      val trigger = "$root/2026-03-15/done"
      val neighbor = "$root/2026-03-16/done"
      val data = "$root/2026-03-15/data.recordio"
      val uploadedAt = Instant.parse("2026-03-16T00:01:00Z")
      source.writeVersion(data, ByteString.copyFromUtf8("data"), uploadedAt)
      source.writeVersion(
        "$root/2026-03-15/metadata.binpb",
        externalBlobDetails(data).toByteString(),
        uploadedAt,
      )
      val validation =
        ExternalLabeledUploadValidation(
          "dataProviders/dataProvider123",
          InMemoryStorageClient(),
          "passes",
          mapOf(
            MODEL_LINE to
              ModelBinding.newBuilder()
                .setPopulationSpecUri("gs://config/spec")
                .setPopulationSpecGeneration(1)
                .setEventDescriptorUri("gs://config/descriptor")
                .setEventDescriptorGeneration(1)
                .setEventType("test.Event")
                .setEventTemplateVersion(1)
                .build()
          ),
        )
      val doneTime = uploadedAt.plusSeconds(1)
      val done = source.writeVersion(trigger, ByteString.EMPTY, doneTime)
      for (key in listOf(trigger, neighbor)) {
        val marker =
          if (key == trigger) done else source.writeVersion(key, ByteString.EMPTY, doneTime)
        validation.recordPass(
          "$bucket/$key",
          ExternalLabeledUploadSnapshot.capture(source, key, marker.generation, marker.createTime),
        )
      }
      wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
        .thenReturn(
          computeModelLineBoundsResponse {
            modelLineBounds += modelLineBoundMapEntry {
              key = MODEL_LINE
              value = interval {
                startTime = timestamp {
                  seconds = Instant.parse("2026-03-15T00:00:00Z").epochSecond
                }
                endTime = timestamp { seconds = Instant.parse("2026-03-17T00:00:00Z").epochSecond }
              }
            }
          }
        )
      val sync = newExternalDataAvailabilitySync(source, validation)

      assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
          sync.sync(
            "$bucket/$trigger",
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = done.generation,
            externalDoneBlobCreateTime = done.createTime,
            onStage = {
              if (it == DataAvailabilitySync.Stage.KINGDOM_PUBLICATION) {
                source.writeVersion(neighbor, ByteString.EMPTY, doneTime.plusSeconds(1))
              }
            },
            ensureLeaseActive = {},
          )
        }
        .also { assertThat(it).hasMessageThat().contains("Neighboring external upload") }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `new hours on a partly published neighboring date require a current proof`() = runBlocking {
    val source = VersionedBlobMetadataStorageClient()
    val root = "edp/edpa_edp/model-line/modelLine1"
    val trigger = "$root/2026-03-15/done"
    val neighbor = "$root/2026-03-16/done"
    val uploadedAt = Instant.parse("2026-03-17T00:01:00Z")
    val data = "$root/2026-03-15/data.recordio"
    source.writeVersion(data, ByteString.copyFromUtf8("data"), uploadedAt)
    source.writeVersion(
      "$root/2026-03-15/metadata.binpb",
      externalBlobDetails(data).toByteString(),
      uploadedAt,
    )
    val neighboringDataKey = "$root/2026-03-16/data.recordio"
    val neighboringData =
      source.writeVersion(neighboringDataKey, ByteString.copyFromUtf8("data"), uploadedAt)
    val neighboringSidecar =
      source.writeVersion(
        "$root/2026-03-16/metadata.binpb",
        externalBlobDetails(neighboringDataKey).toByteString(),
        uploadedAt,
      )
    val done = source.writeVersion(trigger, ByteString.EMPTY, uploadedAt.plusSeconds(1))
    val neighboringDone = source.writeVersion(neighbor, ByteString.EMPTY, uploadedAt.plusSeconds(1))
    val validation =
      ExternalLabeledUploadValidation(
        "dataProviders/dataProvider123",
        InMemoryStorageClient(),
        "passes",
        mapOf(
          MODEL_LINE to
            ModelBinding.newBuilder()
              .setPopulationSpecUri("gs://config/spec")
              .setPopulationSpecGeneration(1)
              .setEventDescriptorUri("gs://config/descriptor")
              .setEventDescriptorGeneration(1)
              .setEventType("test.Event")
              .setEventTemplateVersion(1)
              .build()
        ),
      )
    val oldInterval = interval {
      startTime = timestamp { seconds = Instant.parse("2026-03-15T00:00:00Z").epochSecond }
      endTime = timestamp { seconds = Instant.parse("2026-03-16T13:00:00Z").epochSecond }
    }
    val proposed = interval {
      startTime = oldInterval.startTime
      endTime = timestamp { seconds = Instant.parse("2026-03-16T14:00:00Z").epochSecond }
    }
    currentAvailability += dataAvailabilityMapEntry {
      key = MODEL_LINE
      value = oldInterval
    }
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenReturn(
        computeModelLineBoundsResponse {
          modelLineBounds += modelLineBoundMapEntry {
            key = MODEL_LINE
            value = proposed
          }
        }
      )
    validation.recordPass(
      "$bucket/$trigger",
      ExternalLabeledUploadSnapshot.capture(source, trigger, done.generation, done.createTime),
    )
    val sync = newExternalDataAvailabilitySync(source, validation)
    suspend fun synchronize() =
      sync.sync(
        "$bucket/$trigger",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = done.generation,
        externalDoneBlobCreateTime = done.createTime,
      ) {}

    assertThat(synchronize()).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }

    validation.recordPass(
      "$bucket/$neighbor",
      ExternalLabeledUploadSnapshot.capture(
        source,
        neighbor,
        neighboringDone.generation,
        neighboringDone.createTime,
      ),
    )
    assertThat(synchronize()).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }

    wheneverBlocking { impressionMetadataServiceMock.listImpressionMetadata(any()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
        listImpressionMetadataResponse {
          if (request.filter.blobUriPrefix == "$bucket/$root/2026-03-16/") {
            impressionMetadata += impressionMetadata {
              blobUri = "$bucket/${neighboringSidecar.blobKey}"
              metadataBlobGeneration = neighboringSidecar.generation
              impressionsBlobGeneration = neighboringData.generation
              outputDoneBlobGeneration = neighboringDone.generation
            }
          }
        }
      }
    synchronize()
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    assertThat(currentAvailability.single().value).isEqualTo(proposed)
  }

  @Test
  fun `external sync rejects overwritten impressions after Kingdom throttle wait`() = runBlocking {
    val storageClient = VersionedBlobMetadataStorageClient()
    val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
    val dataKey = "labeled/data.recordio"
    val initialTime = Instant.parse("2026-03-15T00:01:00Z")
    val doneTime = initialTime.plusSeconds(60)
    storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("data"), initialTime)
    storageClient.writeVersion(
      "$dateFolder/metadata.binpb",
      externalBlobDetails(dataKey).toByteString(),
      initialTime,
    )
    val done = storageClient.writeVersion("$dateFolder/done", ByteString.EMPTY, doneTime)
    var publishing = false
    val sync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        object : Throttler {
          override suspend fun <T> onReady(block: suspend () -> T): T {
            if (publishing) {
              storageClient.writeVersion(
                dataKey,
                ByteString.copyFromUtf8("overwritten"),
                doneTime.plusSeconds(1),
              )
            }
            return block()
          }
        },
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        generationMatchedMetadataUpdater = storageClient.generationMatchedMetadataUpdater,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
      sync.sync(
        "$bucket/$dateFolder/done",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = done.generation,
        externalDoneBlobCreateTime = done.createTime,
        onStage = { publishing = it == DataAvailabilitySync.Stage.KINGDOM_PUBLICATION },
        ensureLeaseActive = {},
      )
    }

    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    assertThat(storageClient.currentMetadata(blobKey = "$dateFolder/done"))
      .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
  }

  @Test
  fun `external sync rejects overwritten impressions during publication lease renewal`() =
    runBlocking {
      val storageClient = VersionedBlobMetadataStorageClient()
      val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
      val dataKey = "labeled/data.recordio"
      val initialTime = Instant.parse("2026-03-15T00:01:00Z")
      val doneTime = initialTime.plusSeconds(60)
      storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("data"), initialTime)
      storageClient.writeVersion(
        "$dateFolder/metadata.binpb",
        externalBlobDetails(dataKey).toByteString(),
        initialTime,
      )
      val done = storageClient.writeVersion("$dateFolder/done", ByteString.EMPTY, doneTime)
      var publishing = false
      val sync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          RecordingThrottler(),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          generationMatchedMetadataUpdater = storageClient.generationMatchedMetadataUpdater,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
        sync.sync(
          "$bucket/$dateFolder/done",
          TestDataAvailabilitySyncLease.NAME,
          doneBlobGeneration = done.generation,
          externalDoneBlobCreateTime = done.createTime,
          onStage = { publishing = it == DataAvailabilitySync.Stage.KINGDOM_PUBLICATION },
          ensureLeaseActive = {
            if (publishing) {
              storageClient.writeVersion(
                dataKey,
                ByteString.copyFromUtf8("overwritten"),
                doneTime.plusSeconds(1),
              )
            }
          },
        )
      }

      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
      assertThat(storageClient.currentMetadata(blobKey = "$dateFolder/done"))
        .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    }

  @Test
  fun `sync rejects lost lease after Kingdom throttle wait`() = runBlocking {
    val storageClient = VersionedBlobMetadataStorageClient()
    val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
    val dataKey = "labeled/data.recordio"
    val initialTime = Instant.parse("2026-03-15T00:01:00Z")
    val doneTime = initialTime.plusSeconds(60)
    storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("data"), initialTime)
    storageClient.writeVersion(
      "$dateFolder/metadata.binpb",
      externalBlobDetails(dataKey).toByteString(),
      initialTime,
    )
    val done = storageClient.writeVersion("$dateFolder/done", ByteString.EMPTY, doneTime)
    var publishing = false
    var leaseActive = true
    val sync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        object : Throttler {
          override suspend fun <T> onReady(block: suspend () -> T): T {
            if (publishing) {
              leaseActive = false
            }
            return block()
          }
        },
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        generationMatchedMetadataUpdater = storageClient.generationMatchedMetadataUpdater,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<IllegalStateException> {
      sync.sync(
        "$bucket/$dateFolder/done",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = done.generation,
        externalDoneBlobCreateTime = done.createTime,
        onStage = { publishing = it == DataAvailabilitySync.Stage.KINGDOM_PUBLICATION },
        ensureLeaseActive = { check(leaseActive) },
      )
    }

    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    assertThat(storageClient.currentMetadata(blobKey = "$dateFolder/done"))
      .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
  }

  @Test
  fun `external folder scan rejects an object created after done`() = runBlocking {
    val storageClient = VersionedBlobMetadataStorageClient()
    val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
    val doneKey = "$dateFolder/done"
    val dataKey = "labeled/data.recordio"
    val metadataKey = "$dateFolder/metadata.binpb"
    val doneTime = Instant.parse("2026-03-15T00:02:00Z")
    val lateTime = Instant.parse("2026-03-15T00:03:00Z")
    val done = storageClient.writeVersion(doneKey, ByteString.EMPTY, doneTime)
    storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("data"), lateTime)
    storageClient.writeVersion(metadataKey, externalBlobDetails(dataKey).toByteString(), lateTime)

    assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
      newExternalDataAvailabilitySync(storageClient)
        .sync(
          "$bucket/$doneKey",
          TestDataAvailabilitySyncLease.NAME,
          doneBlobGeneration = done.generation,
          externalDoneBlobCreateTime = done.createTime,
          ensureLeaseActive = {},
        )
    }

    verifyBlocking(impressionMetadataServiceMock, never()) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    assertThat(storageClient.metadataUpdates).isEmpty()
  }

  @Test
  fun `external folder scan rejects late objects and a newer done generation converges`() =
    runBlocking {
      val storageClient = VersionedBlobMetadataStorageClient()
      val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
      val doneKey = "$dateFolder/done"
      val dataAKey = "labeled/data-a.recordio"
      val dataBKey = "labeled/data-b.recordio"
      val metadataAKey = "$dateFolder/metadata-a.binpb"
      val metadataBKey = "$dateFolder/metadata-b.binpb"
      val initialTime = Instant.parse("2026-03-15T00:01:00Z")
      val firstDoneTime = Instant.parse("2026-03-15T00:02:00Z")
      val lateTime = Instant.parse("2026-03-15T00:03:00Z")
      val secondDoneTime = Instant.parse("2026-03-15T00:04:00Z")
      storageClient.writeVersion(dataAKey, ByteString.copyFromUtf8("data-a-v1"), initialTime)
      storageClient.writeVersion(
        metadataAKey,
        externalBlobDetails(dataAKey).toByteString(),
        initialTime,
      )
      val firstDone = storageClient.writeVersion(doneKey, ByteString.EMPTY, firstDoneTime)
      val metricsEnv = createMetricsEnvironment()
      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          metrics = metricsEnv.metrics,
          generationMatchedMetadataUpdater = storageClient.generationMatchedMetadataUpdater,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )
      var lateObjectsWritten = false

      try {
        assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
          dataAvailabilitySync.sync(
            "$bucket/$doneKey",
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = firstDone.generation,
            externalDoneBlobCreateTime = firstDone.createTime,
            onStage = { stage ->
              if (stage == DataAvailabilitySync.Stage.METADATA_PERSISTENCE && !lateObjectsWritten) {
                storageClient.writeVersion(dataAKey, ByteString.copyFromUtf8("data-a-v2"), lateTime)
                storageClient.writeVersion(dataBKey, ByteString.copyFromUtf8("data-b"), lateTime)
                storageClient.writeVersion(
                  metadataBKey,
                  externalBlobDetails(dataBKey).toByteString(),
                  lateTime,
                )
                lateObjectsWritten = true
              }
            },
            ensureLeaseActive = {},
          )
        }

        verifyBlocking(impressionMetadataServiceMock, never()) {
          batchCreateImpressionMetadata(any())
        }
        verifyBlocking(dataProvidersServiceMock, never()) {
          replaceDataAvailabilityIntervals(any())
        }
        assertThat(storageClient.metadataUpdates).isEmpty()

        val secondDone = storageClient.writeVersion(doneKey, ByteString.EMPTY, secondDoneTime)
        val outcome =
          dataAvailabilitySync.sync(
            "$bucket/$doneKey",
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = secondDone.generation,
            externalDoneBlobCreateTime = secondDone.createTime,
            ensureLeaseActive = {},
          )

        assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
        val createRequest = argumentCaptor<BatchCreateImpressionMetadataRequest>()
        verifyBlocking(impressionMetadataServiceMock) {
          batchCreateImpressionMetadata(createRequest.capture())
        }
        assertThat(createRequest.firstValue.requestsList.map { it.impressionMetadata.blobUri })
          .containsExactly("$bucket/$metadataAKey", "$bucket/$metadataBKey")
        val registered =
          createRequest.firstValue.requestsList
            .map { it.impressionMetadata }
            .associateBy { it.blobUri }
        assertThat(registered.getValue("$bucket/$metadataAKey").metadataBlobGeneration)
          .isEqualTo(storageClient.currentGeneration(metadataAKey))
        assertThat(registered.getValue("$bucket/$metadataAKey").impressionsBlobGeneration)
          .isEqualTo(storageClient.currentGeneration(dataAKey))
        assertThat(registered.getValue("$bucket/$metadataBKey").metadataBlobGeneration)
          .isEqualTo(storageClient.currentGeneration(metadataBKey))
        assertThat(registered.getValue("$bucket/$metadataBKey").impressionsBlobGeneration)
          .isEqualTo(storageClient.currentGeneration(dataBKey))
        verifyBlocking(dataProvidersServiceMock) { replaceDataAvailabilityIntervals(any()) }
        assertThat(storageClient.metadataUpdates.map { it.generation }.distinct())
          .containsExactly(
            secondDone.generation,
            storageClient.currentGeneration(metadataAKey),
            storageClient.currentGeneration(metadataBKey),
            storageClient.currentGeneration(dataAKey),
            storageClient.currentGeneration(dataBKey),
          )

        assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
          dataAvailabilitySync.sync(
            "$bucket/$doneKey",
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = firstDone.generation,
            externalDoneBlobCreateTime = firstDone.createTime,
            ensureLeaseActive = {},
          )
        }
        verifyBlocking(dataProvidersServiceMock, times(1)) {
          replaceDataAvailabilityIntervals(any())
        }

        metricsEnv.metricReader.forceFlush()
        val validationFailures =
          metricsEnv.metricExporter.finishedMetricItems.single {
            it.name == SNAPSHOT_VALIDATION_FAILURES_METRIC
          }
        assertThat(validationFailures.longSumData.points.single().value).isEqualTo(2L)
      } finally {
        metricsEnv.close()
      }
    }

  @Test
  fun `external folder scan does not stamp a replacement done before persistence`() = runBlocking {
    val storageClient = VersionedBlobMetadataStorageClient()
    val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
    val doneKey = "$dateFolder/done"
    val dataKey = "labeled/data.recordio"
    val metadataKey = "$dateFolder/metadata.binpb"
    val initialTime = Instant.parse("2026-03-15T00:01:00Z")
    val doneTime = Instant.parse("2026-03-15T00:02:00Z")
    val replacementTime = Instant.parse("2026-03-15T00:03:00Z")
    storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("data"), initialTime)
    storageClient.writeVersion(
      metadataKey,
      externalBlobDetails(dataKey).toByteString(),
      initialTime,
    )
    val done = storageClient.writeVersion(doneKey, ByteString.EMPTY, doneTime)
    val dataAvailabilitySync = newExternalDataAvailabilitySync(storageClient)
    var replacementWritten = false

    assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
      dataAvailabilitySync.sync(
        "$bucket/$doneKey",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = done.generation,
        externalDoneBlobCreateTime = done.createTime,
        onStage = { stage ->
          if (stage == DataAvailabilitySync.Stage.METADATA_PERSISTENCE && !replacementWritten) {
            storageClient.writeVersion(doneKey, ByteString.EMPTY, replacementTime)
            replacementWritten = true
          }
        },
        ensureLeaseActive = {},
      )
    }

    verifyBlocking(impressionMetadataServiceMock, never()) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    assertThat(storageClient.currentMetadata(doneKey)).isEmpty()
    assertThat(storageClient.metadataUpdates).isEmpty()
  }

  @Test
  fun `external folder scan does not publish completion on a replacement done`() = runBlocking {
    val storageClient = VersionedBlobMetadataStorageClient()
    val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
    val doneKey = "$dateFolder/done"
    val dataKey = "labeled/data.recordio"
    val metadataKey = "$dateFolder/metadata.binpb"
    val initialTime = Instant.parse("2026-03-15T00:01:00Z")
    val doneTime = Instant.parse("2026-03-15T00:02:00Z")
    val replacementTime = Instant.parse("2026-03-15T00:03:00Z")
    storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("data"), initialTime)
    storageClient.writeVersion(
      metadataKey,
      externalBlobDetails(dataKey).toByteString(),
      initialTime,
    )
    val done = storageClient.writeVersion(doneKey, ByteString.EMPTY, doneTime)
    val dataAvailabilitySync = newExternalDataAvailabilitySync(storageClient)
    var replacement: VersionedBlobMetadataStorageClient.TestBlob? = null
    storageClient.beforeMetadataUpdate = { update ->
      if (
        replacement == null &&
          update.blobKey == doneKey &&
          DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY in update.metadata
      ) {
        replacement = storageClient.writeVersion(doneKey, ByteString.EMPTY, replacementTime)
      }
    }

    assertFailsWith<ExternalDataAvailabilitySnapshotChangedException> {
      dataAvailabilitySync.sync(
        "$bucket/$doneKey",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = done.generation,
        externalDoneBlobCreateTime = done.createTime,
        ensureLeaseActive = {},
      )
    }

    val replacementDone = checkNotNull(replacement)
    assertThat(storageClient.currentMetadata(doneKey)).isEmpty()
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }

    storageClient.beforeMetadataUpdate = null
    val outcome =
      dataAvailabilitySync.sync(
        "$bucket/$doneKey",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = replacementDone.generation,
        externalDoneBlobCreateTime = replacementDone.createTime,
        ensureLeaseActive = {},
      )

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    assertThat(storageClient.currentMetadata(doneKey))
      .containsKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    verifyBlocking(dataProvidersServiceMock, times(2)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `external capture does not reread a missing referenced object recreated after done`() =
    runBlocking {
      val storageClient = VersionedBlobMetadataStorageClient()
      val dateFolder = "edp/edpa_edp/model-line/modelLine1/2026-03-15"
      val doneKey = "$dateFolder/done"
      val dataKey = "labeled/recreated.recordio"
      val metadataKey = "$dateFolder/metadata.binpb"
      val initialTime = Instant.parse("2026-03-15T00:01:00Z")
      val data =
        storageClient.writeVersion(dataKey, ByteString.copyFromUtf8("initial"), initialTime)
      storageClient.writeVersion(
        metadataKey,
        externalBlobDetails(dataKey).toByteString(),
        initialTime,
      )
      val done =
        storageClient.writeVersion(doneKey, ByteString.EMPTY, Instant.parse("2026-03-15T00:02:00Z"))
      data.delete()
      var referencedLookups = 0
      storageClient.afterBlobLookup = { key, blob ->
        if (key == dataKey) {
          referencedLookups++
          if (blob == null) {
            storageClient.writeVersion(
              dataKey,
              ByteString.copyFromUtf8("late"),
              Instant.parse("2026-03-15T00:03:00Z"),
            )
          }
        }
      }
      val sync = newExternalDataAvailabilitySync(storageClient)

      val failure =
        assertFailsWith<IllegalStateException> {
          sync.sync(
            "$bucket/$doneKey",
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = done.generation,
            externalDoneBlobCreateTime = done.createTime,
            ensureLeaseActive = {},
          )
        }
      assertThat(failure.message).contains("is missing")
      assertThat(referencedLookups).isEqualTo(1)
      assertThat(storageClient.metadataUpdates).isEmpty()
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchUpdateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }

      storageClient.afterBlobLookup = null
      val nextDone =
        storageClient.writeVersion(doneKey, ByteString.EMPTY, Instant.parse("2026-03-15T00:04:00Z"))
      assertThat(
          sync.sync(
            "$bucket/$doneKey",
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = nextDone.generation,
            externalDoneBlobCreateTime = nextDone.createTime,
            ensureLeaseActive = {},
          )
        )
        .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      val request = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchCreateImpressionMetadata(request.capture())
      }
      assertThat(
          request.firstValue.requestsList.single().impressionMetadata.impressionsBlobGeneration
        )
        .isEqualTo(storageClient.currentGeneration(dataKey))
    }

  @Test
  fun `generationless synchronization cannot clear a metadata generation`() = runBlocking {
    assertGenerationlessSyncRejected(7L, 0L)
  }

  @Test
  fun `generationless synchronization cannot clear an impressions generation`() = runBlocking {
    assertGenerationlessSyncRejected(0L, 8L)
  }

  private suspend fun assertGenerationlessSyncRejected(
    metadataGeneration: Long,
    impressionsGeneration: Long,
  ) {
    val storageClient = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
    val metadataKey = seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L)).single()
    val existing = impressionMetadata {
      name = "dataProviders/dataProvider123/impressionMetadata/pinned"
      blobUri = "$bucket/$metadataKey"
      blobTypeUrl = "type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.BlobDetails"
      modelLine = MODEL_LINE
      interval = interval {
        startTime = timestamp { seconds = 100 }
        endTime = timestamp { seconds = 200 }
      }
      metadataBlobGeneration = metadataGeneration
      impressionsBlobGeneration = impressionsGeneration
    }
    whenever(impressionMetadataServiceMock.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += existing })
    val failure =
      assertFailsWith<IllegalStateException> {
        newDataAvailabilitySync(storageClient).sync("$bucket/" + folderPrefix + "done")
      }
    assertThat(failure.message)
      .isEqualTo("Version-pinned metadata requires snapshot-aware synchronization")
    verifyBlocking(impressionMetadataServiceMock, never()) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, never()) { batchUpdateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, never()) {
      batchUndeleteImpressionMetadata(any())
    }
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
  }

  private fun externalBlobDetails(dataBlobKey: String): BlobDetails = blobDetails {
    blobUri = "$bucket/$dataBlobKey"
    eventGroupReferenceId = "external-event-group"
    modelLine = MODEL_LINE
    interval = interval {
      startTime = timestamp { seconds = 100 }
      endTime = timestamp { seconds = 200 }
    }
  }

  private fun newExternalDataAvailabilitySync(
    storageClient: VersionedBlobMetadataStorageClient,
    externalValidation: ExternalLabeledUploadValidation? = null,
  ): DataAvailabilitySync =
    DataAvailabilitySync(
      "edp/edpa_edp",
      storageClient,
      dataProvidersStub,
      impressionMetadataStub,
      "dataProviders/dataProvider123",
      MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
      impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
      modelLineMap = emptyMap(),
      errorIfGapsExist = true,
      managedDoneObjectResolver = {
        ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
      },
      publishEventGroupActivities = null,
      generationMatchedMetadataUpdater = storageClient.generationMatchedMetadataUpdater,
      externalValidation = externalValidation,
      availabilityImpressionPaths = listOf("edp/edpa_edp"),
    )

  @Test
  fun `register single contiguous day for existing model line using proto message`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    var leaseChecks = 0
    dataAvailabilitySync.sync(
      "$bucket/${folderPrefix}done",
      TestDataAvailabilitySyncLease.NAME,
      doneBlobGeneration = 77L,
    ) {
      leaseChecks++
    }
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(batchCaptor.capture())
    }
    assertThat(batchCaptor.firstValue.requestsCount).isEqualTo(1)
    assertThat(batchCaptor.firstValue.requestsList.single().impressionMetadata.rawImpressionUpload)
      .isEmpty()
    assertThat(
        batchCaptor.firstValue.requestsList.single().impressionMetadata.outputDoneBlobGeneration
      )
      .isEqualTo(77L)
    val boundsRequestCaptor = argumentCaptor<ComputeModelLineBoundsRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      computeModelLineBounds(boundsRequestCaptor.capture())
    }
    assertThat(boundsRequestCaptor.firstValue.parent).isEqualTo("dataProviders/dataProvider123")
    val metadataLog =
      logRecords.single { it.message.contains("event=edpa.data_availability.impression_metadata ") }
    assertThat(metadataLog.message)
      .contains(
        "xmm.edpa.impression_metadata.name=" +
          "dataProviders/dataProvider123/impressionMetadata/im-0"
      )
    assertThat(metadataLog.message)
      .contains(
        "xmm.model_line.name=modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
      )
    assertThat(metadataLog.message).contains("xmm.lifecycle.stage=data_availability_metadata")
    assertThat(metadataLog.message).contains("xmm.edpa.impression_metadata.action=created")
    assertThat(metadataLog.message).contains("xmm.outcome=succeeded")
    val intervalLog =
      logRecords.single { it.message.contains("event=edpa.data_availability.interval_published ") }
    assertThat(intervalLog.message)
      .contains(
        "xmm.model_line.name=modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA"
      )
    assertThat(intervalLog.message).contains("xmm.lifecycle.stage=data_availability_publish")
    assertThat(intervalLog.message).contains("xmm.outcome=published")
    assertThat(leaseChecks).isEqualTo(10)
  }

  @Test
  fun `sync publishes EventGroup activity from scanned metadata`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(300L to 400L),
      entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
          }
        ),
      populateEventGroupReferenceId = false,
    )
    var publishedMetadata: Collection<ImpressionMetadata> = emptyList()
    val publisher: suspend (Collection<ImpressionMetadata>) -> Int = { metadata ->
      publishedMetadata = metadata
      1
    }
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = publisher,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    val outcome = dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    assertThat(publishedMetadata).hasSize(1)
    assertThat(publishedMetadata.single().eventGroupReferenceId).isEmpty()
    assertThat(publishedMetadata.single().entityKeysList)
      .containsExactly(
        entityKey {
          entityType = "campaign"
          entityId = "campaign-1"
        }
      )
    verifyBlocking(dataProvidersServiceMock) { replaceDataAvailabilityIntervals(any()) }
    assertThat(
        storageClient.updateBlobMetadataCalls.any {
          DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY in it.metadata
        }
      )
      .isTrue()
  }

  @Test
  fun `sync does not complete publication when EventGroup activity fails`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))
    val publisher: suspend (Collection<ImpressionMetadata>) -> Int = {
      throw Exception("activity publication failed")
    }
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = publisher,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    val exception =
      assertFailsWith<Exception> {
        dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }

    assertThat(exception).hasMessageThat().isEqualTo("activity publication failed")
    verifyBlocking(dataProvidersServiceMock) { replaceDataAvailabilityIntervals(any()) }
    assertThat(
        storageClient.updateBlobMetadataCalls.none {
          DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY in it.metadata
        }
      )
      .isTrue()
  }

  @Test
  fun `VID Labeler discovery follows an immutable attempt from the canonical sidecar`() =
    runBlocking<Unit> {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val eventDate = LocalDate.of(2026, 3, 15)
      val rawUri = "gs://raw-bucket/upload/input.parquet"
      val canonicalKey = vidLabelerOutputKey(rawUri, eventDate)
      val canonicalUri = "$bucket/$canonicalKey"
      val attempt = UUID.fromString("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
      val dataUri = LabeledImpressionsBlobKeys.forAttemptUri(canonicalUri, attempt)
      storageClient.writeBlob("$canonicalKey.attempt-$attempt", ByteString.copyFromUtf8("labeled"))
      writeVidLabelerMetadata(storageClient, "$canonicalKey.metadata.binpb", dataUri, eventDate)
      writeVidLabelerDone(storageClient, eventDate)
      val outcome =
        newDataAvailabilitySync(storageClient)
          .sync(
            vidLabelerDoneUri(eventDate),
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = 77L,
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
                rawImpressionBlobUris = listOf(rawUri),
                modelLine = MODEL_LINE,
                eventDate = eventDate,
              ),
            ensureLeaseActive = {},
          )
      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      val batch = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchCreateImpressionMetadata(batch.capture())
      }
      assertThat(batch.firstValue.requestsList.single().impressionMetadata.blobUri)
        .isEqualTo("$canonicalUri.metadata.binpb")
      assertThat(storageClient.getBlob(canonicalKey)).isNull()
    }

  @Test
  fun `VID Labeler discovery processes only deterministic outputs for the upload`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val eventDate = LocalDate.of(2026, 3, 15)
    val rawBlobUri = "gs://raw-bucket/upload/input.parquet"
    val outputKey = vidLabelerOutputKey(rawBlobUri, eventDate)
    val outputUri = "$bucket/$outputKey"
    val metadataKey = outputKey + ".metadata.binpb"
    val doneBlobUri = vidLabelerDoneUri(eventDate)
    storageClient.writeBlob(outputKey, ByteString.copyFromUtf8("labeled"))
    writeVidLabelerMetadata(storageClient, metadataKey, outputUri, eventDate)
    storageClient.writeBlob(
      "edp/edpa_edp/model-line/modelLine1/$eventDate/unrelated",
      ByteString.copyFromUtf8("unrelated"),
    )
    writeVidLabelerMetadata(
      storageClient,
      "edp/edpa_edp/model-line/modelLine1/$eventDate/unrelated.metadata.binpb",
      "$bucket/edp/edpa_edp/model-line/modelLine1/$eventDate/unrelated",
      eventDate,
    )
    writeVidLabelerDone(storageClient, eventDate)

    val outcome =
      newDataAvailabilitySync(storageClient)
        .sync(
          doneBlobUri,
          TestDataAvailabilitySyncLease.NAME,
          doneBlobGeneration = 77L,
          discoveryMode =
            DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
              rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
              rawImpressionBlobUris = listOf(rawBlobUri),
              modelLine = MODEL_LINE,
              eventDate = eventDate,
            ),
          ensureLeaseActive = {},
        )

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock) {
      batchCreateImpressionMetadata(batchCaptor.capture())
    }
    val metadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
    assertThat(metadata.blobUri).isEqualTo("$bucket/$metadataKey")
    assertThat(metadata.rawImpressionUpload).isEqualTo(RAW_IMPRESSION_UPLOAD)
    assertThat(metadata.outputDoneBlobGeneration).isEqualTo(77L)
  }

  @Test
  fun `VID Labeler discovery replaces an existing upload lineage with a newer upload`() =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val eventDate = LocalDate.of(2026, 3, 15)
      val rawBlobUri = "gs://raw-bucket/upload/input.parquet"
      val outputKey = vidLabelerOutputKey(rawBlobUri, eventDate)
      val outputUri = "$bucket/$outputKey"
      val metadataKey = outputKey + ".metadata.binpb"
      val oldRawImpressionUpload = "dataProviders/dataProvider123/rawImpressionUploads/upload-old"
      val oldDoneKey =
        "edp/edpa_edp/" +
          LabeledImpressionsBlobKeys.forDone(oldRawImpressionUpload, MODEL_LINE, eventDate)
      storageClient.writeBlob(outputKey, ByteString.copyFromUtf8("labeled"))
      writeVidLabelerMetadata(storageClient, metadataKey, outputUri, eventDate)
      storageClient.writeBlob(oldDoneKey, ByteString.EMPTY)
      val dataAvailabilitySync = newDataAvailabilitySync(storageClient)

      dataAvailabilitySync.sync(
        "$bucket/$oldDoneKey",
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = 76L,
        discoveryMode =
          DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
            rawImpressionUpload = oldRawImpressionUpload,
            rawImpressionBlobUris = listOf(rawBlobUri),
            modelLine = MODEL_LINE,
            eventDate = eventDate,
          ),
        ensureLeaseActive = {},
      )
      val createCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchCreateImpressionMetadata(createCaptor.capture())
      }
      val existing =
        createCaptor.firstValue.requestsList.single().impressionMetadata.copy {
          name = "dataProviders/dataProvider123/impressionMetadata/im-existing"
        }
      wheneverBlocking {
          impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
        }
        .thenReturn(listImpressionMetadataResponse { impressionMetadata += existing })
      writeVidLabelerDone(storageClient, eventDate)
      dataAvailabilitySync.sync(
        vidLabelerDoneUri(eventDate),
        TestDataAvailabilitySyncLease.NAME,
        doneBlobGeneration = 77L,
        discoveryMode =
          DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
            rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
            rawImpressionBlobUris = listOf(rawBlobUri),
            modelLine = MODEL_LINE,
            eventDate = eventDate,
          ),
        ensureLeaseActive = {},
      )

      val updateCaptor = argumentCaptor<BatchUpdateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchUpdateImpressionMetadata(updateCaptor.capture())
      }
      val updated = updateCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(updated.name).isEqualTo(existing.name)
      assertThat(updated.rawImpressionUpload).isEqualTo(RAW_IMPRESSION_UPLOAD)
      assertThat(updated.outputDoneBlobGeneration).isEqualTo(77L)
    }

  @Test
  fun `VID Labeler discovery succeeds with no work when every output pair is absent`() =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val eventDate = LocalDate.of(2026, 3, 15)
      writeVidLabelerDone(storageClient, eventDate)
      val doneBlobUri = vidLabelerDoneUri(eventDate)
      val inputs = (1..10).map { "gs://raw-bucket/upload/filtered-$it.parquet" }
      val unrelated = vidLabelerOutputKey("gs://raw-bucket/other.parquet", eventDate)
      storageClient.writeBlob(
        LabeledImpressionsBlobKeys.forAttemptUri(
          unrelated,
          java.util.UUID.fromString("12345678-1234-4234-8234-123456789012"),
        ),
        ByteString.copyFromUtf8("unrelated attempt"),
      )

      val outcome =
        newDataAvailabilitySync(storageClient)
          .sync(
            doneBlobUri,
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = 77L,
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
                rawImpressionBlobUris = inputs,
                modelLine = MODEL_LINE,
                eventDate = eventDate,
              ),
            ensureLeaseActive = {},
          )

      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
      val outputDirectory =
        vidLabelerOutputKey(inputs.first(), eventDate).substringBeforeLast('/') + "/"
      assertThat(storageClient.listedPrefixes.filter { it?.startsWith(outputDirectory) == true })
        .containsExactly(outputDirectory)
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      val doneMetadata = storageClient.blobMetadata.getValue(vidLabelerDoneKey(eventDate))
      assertThat(doneMetadata)
        .containsEntry(DataAvailabilityBlobs.SYNCED_BY_KEY, DataAvailabilityBlobs.SYNCED_BY_VALUE)
      assertThat(doneMetadata[DataAvailabilityBlobs.SYNC_ID_KEY]).isNotEmpty()
      assertThat(doneMetadata[DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY])
        .isEqualTo(doneMetadata[DataAvailabilityBlobs.SYNC_ID_KEY])
    }

  @Test
  fun `VID Labeler discovery fails when output exists without sidecar`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val eventDate = LocalDate.of(2026, 3, 15)
    val rawBlobUri = "gs://raw-bucket/upload/input.parquet"
    val doneBlobUri = vidLabelerDoneUri(eventDate)
    storageClient.writeBlob(
      vidLabelerOutputKey(rawBlobUri, eventDate),
      ByteString.copyFromUtf8("labeled"),
    )
    writeVidLabelerDone(storageClient, eventDate)

    val error =
      assertFailsWith<IllegalStateException> {
        newDataAvailabilitySync(storageClient)
          .sync(
            doneBlobUri,
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = 77L,
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
                rawImpressionBlobUris = listOf(rawBlobUri),
                modelLine = MODEL_LINE,
                eventDate = eventDate,
              ),
            ensureLeaseActive = {},
          )
      }

    assertThat(error).hasMessageThat().contains("without its metadata sidecar")
  }

  @Test
  fun `VID Labeler discovery finds orphaned attempts in a batch of missing sidecars`() =
    runBlocking {
      for (busyDirectory in listOf(false, true)) {
        val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.newFolder()))
        val eventDate = LocalDate.of(2026, 3, 15)
        val rawBlobUri = "gs://raw-bucket/upload/orphaned.parquet"
        val output = vidLabelerOutputKey(rawBlobUri, eventDate)
        val directory = output.substringBeforeLast('/') + "/"
        val attemptId = java.util.UUID.fromString("12345678-1234-4234-8234-123456789012")
        val orphan = LabeledImpressionsBlobKeys.forAttemptUri(output, attemptId)
        storage.writeBlob(orphan, ByteString.copyFromUtf8("unpublished"))
        writeVidLabelerDone(storage, eventDate)

        val unrelatedKey =
          LabeledImpressionsBlobKeys.forAttemptUri(
            vidLabelerOutputKey("gs://raw-bucket/other.parquet", eventDate),
            attemptId,
          )
        var scanned = 0
        val listing =
          object : BlobMetadataStorageClient by storage {
            override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> {
              if (!busyDirectory || prefix != directory) return storage.listBlobs(prefix)
              val storedBlob = checkNotNull(storage.getBlob(orphan))
              val unrelated =
                object : StorageClient.Blob by storedBlob {
                  override val blobKey = unrelatedKey
                }
              return flow {
                repeat(1500) {
                  scanned++
                  emit(unrelated)
                }
              }
            }
          }

        val error =
          assertFailsWith<IllegalStateException> {
            newDataAvailabilitySync(listing)
              .sync(
                vidLabelerDoneUri(eventDate),
                TestDataAvailabilitySyncLease.NAME,
                doneBlobGeneration = 77L,
                discoveryMode =
                  DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                    rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
                    rawImpressionBlobUris =
                      listOf(rawBlobUri, "gs://raw-bucket/upload/empty.parquet"),
                    modelLine = MODEL_LINE,
                    eventDate = eventDate,
                  ),
                ensureLeaseActive = {},
              )
          }

        assertThat(error).hasMessageThat().contains(orphan)
        if (busyDirectory) {
          assertThat(scanned).isGreaterThan(0)
          assertThat(scanned).isLessThan(1500)
          assertThat(storage.listedPrefixes)
            .contains(LabeledImpressionsBlobKeys.attemptPrefix(output))
        }
      }
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
    }

  @Test
  fun `VID Labeler discovery fails when sidecar exists without output`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val eventDate = LocalDate.of(2026, 3, 15)
    val rawBlobUri = "gs://raw-bucket/upload/input.parquet"
    val doneBlobUri = vidLabelerDoneUri(eventDate)
    val outputKey = vidLabelerOutputKey(rawBlobUri, eventDate)
    writeVidLabelerMetadata(
      storageClient,
      outputKey + ".metadata.binpb",
      "$bucket/$outputKey",
      eventDate,
    )
    writeVidLabelerDone(storageClient, eventDate)

    val error =
      assertFailsWith<IllegalStateException> {
        newDataAvailabilitySync(storageClient)
          .sync(
            doneBlobUri,
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = 77L,
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                rawImpressionUpload = RAW_IMPRESSION_UPLOAD,
                rawImpressionBlobUris = listOf(rawBlobUri),
                modelLine = MODEL_LINE,
                eventDate = eventDate,
              ),
            ensureLeaseActive = {},
          )
      }

    assertThat(error).hasMessageThat().contains("is missing")
  }

  @Test
  fun `VID Labeler discovery rejects another upload's same-date marker`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val eventDate = LocalDate.of(2026, 3, 15)
    writeVidLabelerDone(storageClient, eventDate)

    val error =
      assertFailsWith<IllegalArgumentException> {
        newDataAvailabilitySync(storageClient)
          .sync(
            vidLabelerDoneUri(eventDate),
            TestDataAvailabilitySyncLease.NAME,
            doneBlobGeneration = 77L,
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                rawImpressionUpload = "dataProviders/dp/rawImpressionUploads/other",
                rawImpressionBlobUris = listOf("gs://raw-bucket/upload/input.parquet"),
                modelLine = MODEL_LINE,
                eventDate = eventDate,
              ),
            ensureLeaseActive = {},
          )
      }

    assertThat(error).hasMessageThat().contains("expected upload")
  }

  @Test
  fun `sync blocks current managed peer metadata even with warning only gaps`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ ->
          ManagedDoneObjectDisposition.CURRENT
        }

      assertThat(runReadinessSync(sync, fixture))
        .isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync warning only policy still permits a truly missing ordinary day`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val prefix = fixture.peerKey.substringBeforeLast('/') + "/"
      fixture.storage.listBlobs(prefix).toList().forEach { it.delete() }
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ ->
          ManagedDoneObjectDisposition.CURRENT
        }

      assertThat(runReadinessSync(sync, fixture)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      verifyBlocking(dataProvidersServiceMock) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync publishes after peer metadata sync without requiring peer publication`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      fixture.storage.updateBlobMetadata(
        fixture.peerKey,
        null,
        mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = true) { _, _, _ ->
          ManagedDoneObjectDisposition.CURRENT
        }

      assertThat(runReadinessSync(sync, fixture)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      assertThat(checkNotNull(fixture.storage.getBlob(fixture.peerKey)).metadata)
        .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    }

  @Test
  fun `sync waits for a finalizing managed peer inside metadata publication bounds`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      fixture.storage.updateBlobMetadata(
        fixture.peerKey,
        null,
        mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ ->
          ManagedDoneObjectDisposition.FINALIZING
        }

      assertThat(runReadinessSync(sync, fixture))
        .isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync blocks finalizing edge metadata even beyond the finalized marker frontier`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val fifth = fixture.peerDate.plusDays(1)
      fixture.storage.getBlob("edp/edpa_edp/model-line/modelLine1/$fifth/done")?.delete()
      val finalizingKey = vidLabelerDoneKey(fifth, "$RAW_IMPRESSION_UPLOAD-finalizing")
      fixture.storage.writeVersion(finalizingKey, ByteString.EMPTY, Instant.now())
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ ->
          ManagedDoneObjectDisposition.FINALIZING
        }

      assertThat(runReadinessSync(sync, fixture))
        .isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync ignores an obsolete unsynced marker beside a ready replacement`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val replacementKey = vidLabelerDoneKey(fixture.peerDate, "$RAW_IMPRESSION_UPLOAD-replacement")
      fixture.storage.writeVersion(replacementKey, ByteString.EMPTY, Instant.now())
      fixture.storage.updateBlobMetadata(
        replacementKey,
        null,
        mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = true) { _, _, key ->
          if (key == fixture.peerKey) ManagedDoneObjectDisposition.OBSOLETE
          else ManagedDoneObjectDisposition.CURRENT
        }

      assertThat(runReadinessSync(sync, fixture)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      assertThat(checkNotNull(fixture.storage.getBlob(fixture.peerKey)).metadata).isEmpty()
    }

  @Test
  fun `sync rejects unknown managed evidence without publishing`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ ->
          error("Unknown managed owner")
        }

      assertFailsWith<IllegalStateException> { runReadinessSync(sync, fixture) }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync does not persist or publish output for an obsolete triggering owner`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ ->
          ManagedDoneObjectDisposition.OBSOLETE
        }

      assertFailsWith<ObsoleteDataAvailabilityWorkItemException> {
        sync.sync(
          vidLabelerDoneUri(fixture.peerDate, "$RAW_IMPRESSION_UPLOAD-peer"),
          TestDataAvailabilitySyncLease.NAME,
          (checkNotNull(fixture.storage.getBlob(fixture.peerKey))
              as ConditionalOperationStorageClient.Blob)
            .freshnessToken
            .toLong(),
          discoveryMode =
            DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
              "$RAW_IMPRESSION_UPLOAD-peer",
              listOf("gs://raw/peer"),
              MODEL_LINE,
              fixture.peerDate,
            ),
          ensureLeaseActive = {},
        )
      }
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
      assertThat(checkNotNull(fixture.storage.getBlob(fixture.peerKey)).metadata).isEmpty()
    }

  @Test
  fun `managed folder replay rejects an obsolete trigger before metadata mutations`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      val resolutions = mutableListOf<Triple<String, LocalDate, String>>()
      val sync =
        newReadinessSync(fixture.storage, errorIfGaps = false) { model, date, key ->
          resolutions += Triple(model, date, key)
          ManagedDoneObjectDisposition.OBSOLETE
        }
      assertFailsWith<ObsoleteDataAvailabilityWorkItemException> {
        sync.sync(
          "$bucket/${fixture.peerKey}",
          TestDataAvailabilitySyncLease.NAME,
          (checkNotNull(fixture.storage.getBlob(fixture.peerKey))
              as ConditionalOperationStorageClient.Blob)
            .freshnessToken
            .toLong(),
          ensureLeaseActive = {},
        )
      }
      assertThat(resolutions).containsExactly(Triple(MODEL_LINE, fixture.peerDate, fixture.peerKey))
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
      assertThat(checkNotNull(fixture.storage.getBlob(fixture.peerKey)).metadata).isEmpty()
    }

  @Test
  fun `managed folder replay waits for finalizing trigger and permits current trigger`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      var disposition = ManagedDoneObjectDisposition.FINALIZING
      val sync = newReadinessSync(fixture.storage, errorIfGaps = false) { _, _, _ -> disposition }
      assertFailsWith<IllegalStateException> {
        sync.sync(
          "$bucket/${fixture.peerKey}",
          TestDataAvailabilitySyncLease.NAME,
          (checkNotNull(fixture.storage.getBlob(fixture.peerKey))
              as ConditionalOperationStorageClient.Blob)
            .freshnessToken
            .toLong(),
          ensureLeaseActive = {},
        )
      }
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchCreateImpressionMetadata(any())
      }
      disposition = ManagedDoneObjectDisposition.CURRENT
      assertThat(
          sync.sync(
            "$bucket/${fixture.peerKey}",
            TestDataAvailabilitySyncLease.NAME,
            (checkNotNull(fixture.storage.getBlob(fixture.peerKey))
                as ConditionalOperationStorageClient.Blob)
              .freshnessToken
              .toLong(),
            ensureLeaseActive = {},
          )
        )
        .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      verifyBlocking(impressionMetadataServiceMock) { batchCreateImpressionMetadata(any()) }
    }

  @Test
  fun `zero-output managed folder replay finds its registered model before returning no work`() =
    runBlocking<Unit> {
      val storage = VersionedBlobMetadataStorageClient()
      val expectedDate = LocalDate.of(2026, 3, 14)
      val key = vidLabelerDoneKey(expectedDate)
      val done = storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      var lookedUp = false
      val owners =
        object : ManagedDoneObjectResolver {
          override suspend fun modelLineFor(eventDate: LocalDate, blobKey: String): String {
            assertThat(eventDate).isEqualTo(expectedDate)
            assertThat(blobKey).isEqualTo(key)
            lookedUp = true
            return MODEL_LINE
          }

          override suspend fun resolve(
            modelLine: String,
            eventDate: LocalDate,
            blobKey: String,
          ): ManagedDoneObjectDisposition {
            assertThat(lookedUp).isTrue()
            assertThat(modelLine).isEqualTo(MODEL_LINE)
            assertThat(eventDate).isEqualTo(expectedDate)
            assertThat(blobKey).isEqualTo(key)
            return ManagedDoneObjectDisposition.CURRENT
          }
        }
      val sync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storage,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          RecordingThrottler(),
          DEFAULT_BATCH_SIZE,
          emptyMap(),
          false,
          publishEventGroupActivities = null,
          generationMatchedMetadataUpdater = storage.generationMatchedMetadataUpdater,
          managedDoneObjectResolver = { owners },
        )
      assertThat(
          sync.sync(
            "$bucket/$key",
            TestDataAvailabilitySyncLease.NAME,
            (done as ConditionalOperationStorageClient.Blob).freshnessToken.toLong(),
            ensureLeaseActive = {},
          )
        )
        .isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
      assertThat(lookedUp).isTrue()
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `zero-output managed folder replay rejects unknown model provenance`() =
    runBlocking<Unit> {
      val storage = VersionedBlobMetadataStorageClient()
      val date = LocalDate.of(2026, 3, 14)
      val key = vidLabelerDoneKey(date)
      val done = storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      val sync =
        newReadinessSync(storage, errorIfGaps = false) { _, _, _ ->
          error("Unknown owner must not resolve as current")
        }
      assertFailsWith<IllegalStateException> {
        sync.sync(
          "$bucket/$key",
          TestDataAvailabilitySyncLease.NAME,
          (done as ConditionalOperationStorageClient.Blob).freshnessToken.toLong(),
          ensureLeaseActive = {},
        )
      }
      verifyBlocking(impressionMetadataServiceMock, never()) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
      assertThat(checkNotNull(storage.getBlob(key)).metadata).isEmpty()
    }

  @Test
  fun `sync takes a fresh owner snapshot on every invocation`() =
    runBlocking<Unit> {
      val fixture = managedReadinessFixture()
      var calls = 0
      val sync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          fixture.storage,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          RecordingThrottler(),
          DEFAULT_BATCH_SIZE,
          emptyMap(),
          false,
          publishEventGroupActivities = null,
          generationMatchedMetadataUpdater = fixture.storage.generationMatchedMetadataUpdater,
          managedDoneObjectResolver = {
            calls++
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
        )
      assertThat(runReadinessSync(sync, fixture))
        .isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      fixture.storage.updateBlobMetadata(
        fixture.peerKey,
        null,
        mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
      assertThat(runReadinessSync(sync, fixture)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      assertThat(calls).isEqualTo(2)
    }

  private data class ManagedReadinessFixture(
    val storage: VersionedBlobMetadataStorageClient,
    val triggerKey: String,
    val peerKey: String,
    val peerDate: LocalDate,
  )

  private suspend fun managedReadinessFixture(): ManagedReadinessFixture {
    val storage = VersionedBlobMetadataStorageClient()
    val fifth = LocalDate.of(2026, 3, 15)
    val fourth = fifth.minusDays(1)
    seedBlobDetails(
      storage,
      folderPrefix,
      listOf(
        fifth.atStartOfDay(ZoneOffset.UTC).toEpochSecond() to
          fifth.plusDays(1).atStartOfDay(ZoneOffset.UTC).toEpochSecond()
      ),
    )
    val triggerKey = "${folderPrefix}done"
    storage.writeVersion(triggerKey, ByteString.EMPTY, Instant.now())
    for (offset in 1L..3L) {
      val date = fifth.minusDays(5L - offset)
      val key = "edp/edpa_edp/model-line/modelLine1/$date/done"
      storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      storage.updateBlobMetadata(
        key,
        null,
        mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
    }
    val peerKey = vidLabelerDoneKey(fourth, "$RAW_IMPRESSION_UPLOAD-peer")
    val dataKey = vidLabelerOutputKey("gs://raw/peer", fourth)
    storage.writeVersion(dataKey, ByteString.copyFromUtf8("ciphertext"), Instant.now())
    writeVidLabelerMetadata(storage, "$dataKey.metadata.binpb", "$bucket/$dataKey", fourth)
    storage.writeVersion(peerKey, ByteString.EMPTY, Instant.now())
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenReturn(
        computeModelLineBoundsResponse {
          modelLineBounds += modelLineBoundMapEntry {
            key = MODEL_LINE
            value = interval {
              startTime = fifth.minusDays(4).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
              endTime = fifth.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
            }
          }
        }
      )
    return ManagedReadinessFixture(storage, triggerKey, peerKey, fourth)
  }

  private fun newReadinessSync(
    storage: VersionedBlobMetadataStorageClient,
    errorIfGaps: Boolean,
    resolve: suspend (String, LocalDate, String) -> ManagedDoneObjectDisposition,
  ) =
    DataAvailabilitySync(
      "edp/edpa_edp",
      storage,
      dataProvidersStub,
      impressionMetadataStub,
      "dataProviders/dataProvider123",
      RecordingThrottler(),
      DEFAULT_BATCH_SIZE,
      emptyMap(),
      errorIfGaps,
      publishEventGroupActivities = null,
      generationMatchedMetadataUpdater = storage.generationMatchedMetadataUpdater,
      managedDoneObjectResolver = { ManagedDoneObjectResolver(resolve) },
    )

  private suspend fun runReadinessSync(
    sync: DataAvailabilitySync,
    fixture: ManagedReadinessFixture,
  ) =
    sync.sync(
      "$bucket/${fixture.triggerKey}",
      TestDataAvailabilitySyncLease.NAME,
      (checkNotNull(fixture.storage.getBlob(fixture.triggerKey))
          as ConditionalOperationStorageClient.Blob)
        .freshnessToken
        .toLong(),
      ensureLeaseActive = {},
    )

  @Test
  fun `managed worker obsolete owner aborts before reading or mutating output metadata`() =
    runBlocking<Unit> {
      val storage = VersionedBlobMetadataStorageClient()
      val date = LocalDate.of(2026, 3, 15)
      val key = vidLabelerDoneKey(date)
      storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      val before = checkNotNull(storage.getBlob(key)).metadata.toMap()
      val sync =
        newManagedDataAvailabilitySync(
          storage,
          managedOwners = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.OBSOLETE }
          },
        )
      assertFailsWith<ObsoleteDataAvailabilityWorkItemException> {
        sync.sync(
          vidLabelerDoneUri(date),
          TestDataAvailabilitySyncLease.NAME,
          (checkNotNull(storage.getBlob(key)) as ConditionalOperationStorageClient.Blob)
            .freshnessToken
            .toLong(),
          discoveryMode =
            DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
              RAW_IMPRESSION_UPLOAD,
              listOf("gs://raw/upload/input.parquet"),
              MODEL_LINE,
              date,
            ),
          ensureLeaseActive = {},
        )
      }
      assertThat(checkNotNull(storage.getBlob(key)).metadata).containsExactlyEntriesIn(before)
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `managed worker waits for finalization even when no sidecar has been written`() =
    runBlocking<Unit> {
      val storage = VersionedBlobMetadataStorageClient()
      val date = LocalDate.of(2026, 3, 15)
      val key = vidLabelerDoneKey(date)
      storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      val sync =
        newManagedDataAvailabilitySync(
          storage,
          managedOwners = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.FINALIZING }
          },
        )
      val error =
        assertFailsWith<IllegalStateException> {
          sync.sync(
            vidLabelerDoneUri(date),
            TestDataAvailabilitySyncLease.NAME,
            (checkNotNull(storage.getBlob(key)) as ConditionalOperationStorageClient.Blob)
              .freshnessToken
              .toLong(),
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                RAW_IMPRESSION_UPLOAD,
                listOf("gs://raw/upload/input.parquet"),
                MODEL_LINE,
                date,
              ),
            ensureLeaseActive = {},
          )
        }
      assertThat(error).hasMessageThat().contains("has not finalized labeling")
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `managed worker cannot treat missing owner authority as an empty successful day`() =
    runBlocking<Unit> {
      val storage = VersionedBlobMetadataStorageClient()
      val date = LocalDate.of(2026, 3, 15)
      val key = vidLabelerDoneKey(date)
      storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      val sync = newManagedDataAvailabilitySync(storage, managedOwners = null)
      val error =
        assertFailsWith<IllegalStateException> {
          sync.sync(
            vidLabelerDoneUri(date),
            TestDataAvailabilitySyncLease.NAME,
            (checkNotNull(storage.getBlob(key)) as ConditionalOperationStorageClient.Blob)
              .freshnessToken
              .toLong(),
            discoveryMode =
              DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                RAW_IMPRESSION_UPLOAD,
                listOf("gs://raw/upload/input.parquet"),
                MODEL_LINE,
                date,
              ),
            ensureLeaseActive = {},
          )
        }
      assertThat(error).hasMessageThat().contains("requires an authoritative owner resolver")
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `managed folder replay cannot mutate an empty date without an authoritative owner`() =
    runBlocking<Unit> {
      val storage = VersionedBlobMetadataStorageClient()
      val date = LocalDate.of(2026, 3, 15)
      val key = vidLabelerDoneKey(date)
      storage.writeVersion(key, ByteString.EMPTY, Instant.now())
      val before = checkNotNull(storage.getBlob(key)).metadata.toMap()
      val error =
        assertFailsWith<IllegalStateException> {
          newManagedDataAvailabilitySync(storage, managedOwners = null)
            .sync(
              vidLabelerDoneUri(date),
              TestDataAvailabilitySyncLease.NAME,
              (checkNotNull(storage.getBlob(key)) as ConditionalOperationStorageClient.Blob)
                .freshnessToken
                .toLong(),
              discoveryMode = DataAvailabilitySync.DiscoveryMode.FolderScan,
              ensureLeaseActive = {},
            )
        }
      assertThat(error).hasMessageThat().contains("requires an authoritative owner resolver")
      assertThat(checkNotNull(storage.getBlob(key)).metadata).containsExactlyEntriesIn(before)
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  private fun newDataAvailabilitySync(
    storageClient: BlobMetadataStorageClient,
    publishEventGroupActivities: (suspend (Collection<ImpressionMetadata>) -> Int)? = null,
  ): DataAvailabilitySync =
    newManagedDataAvailabilitySync(storageClient, publishEventGroupActivities)

  private fun newManagedDataAvailabilitySync(
    storageClient: BlobMetadataStorageClient,
    publishEventGroupActivities: (suspend (Collection<ImpressionMetadata>) -> Int)? = null,
    managedOwners: (() -> ManagedDoneObjectResolver)? = {
      ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
    },
  ): DataAvailabilitySync =
    DataAvailabilitySync(
      "edp/edpa_edp",
      storageClient,
      dataProvidersStub,
      impressionMetadataStub,
      "dataProviders/dataProvider123",
      MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
      impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
      modelLineMap = emptyMap(),
      errorIfGapsExist = true,
      managedDoneObjectResolver = managedOwners,
      publishEventGroupActivities = publishEventGroupActivities,
      availabilityImpressionPaths = listOf("edp/edpa_edp"),
    )

  private fun vidLabelerOutputKey(rawBlobUri: String, eventDate: LocalDate): String =
    "edp/edpa_edp/" + LabeledImpressionsBlobKeys.forInput(rawBlobUri, MODEL_LINE, eventDate)

  private fun vidLabelerDoneKey(
    eventDate: LocalDate,
    rawImpressionUpload: String = RAW_IMPRESSION_UPLOAD,
  ): String =
    "edp/edpa_edp/" + LabeledImpressionsBlobKeys.forDone(rawImpressionUpload, MODEL_LINE, eventDate)

  private fun vidLabelerDoneUri(
    eventDate: LocalDate,
    rawImpressionUpload: String = RAW_IMPRESSION_UPLOAD,
  ): String = "$bucket/${vidLabelerDoneKey(eventDate, rawImpressionUpload)}"

  private suspend fun writeVidLabelerMetadata(
    storageClient: StorageClient,
    metadataKey: String,
    outputUri: String,
    eventDate: LocalDate,
  ) {
    val start = eventDate.atStartOfDay(java.time.ZoneOffset.UTC).toEpochSecond()
    storageClient.writeBlob(
      metadataKey,
      blobDetails {
          blobUri = outputUri
          eventGroupReferenceId = "some-event-group-reference-id"
          modelLine = MODEL_LINE
          interval = interval {
            startTime = timestamp { seconds = start }
            endTime = timestamp { seconds = start + 1 }
          }
        }
        .toByteString(),
    )
  }

  private suspend fun writeVidLabelerDone(
    storageClient: StorageClient,
    eventDate: LocalDate,
    rawImpressionUpload: String = RAW_IMPRESSION_UPLOAD,
  ) {
    storageClient.writeBlob(vidLabelerDoneKey(eventDate, rawImpressionUpload), ByteString.EMPTY)
  }

  @Test
  fun `register single contiguous day for existing model line using json message`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L), BlobEncoding.JSON)

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(batchCaptor.capture())
    }
    assertThat(batchCaptor.firstValue.requestsCount).isEqualTo(1)
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
  }

  @Test
  fun `sync rejects a non-positive done generation`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    val error =
      assertFailsWith<IllegalArgumentException> {
        dataAvailabilitySync.sync("$bucket/${folderPrefix}done", 0L)
      }

    assertThat(error).hasMessageThat().contains("doneBlobGeneration must be positive")
    verifyBlocking(impressionMetadataServiceMock, never()) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `sync updates availability for mapped model lines`() {
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val modelLineKey = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA"
      val mappedLines =
        listOf(
          "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineB",
          "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineC",
        )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = mapOf(modelLineKey to mappedLines),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
      verifyBlocking(dataProvidersServiceMock, times(1)) {
        replaceDataAvailabilityIntervals(requestCaptor.capture())
      }
      val availabilityKeys = requestCaptor.firstValue.dataAvailabilityIntervalsList.map { it.key }
      assertThat(availabilityKeys).containsExactlyElementsIn(mappedLines)
    }
  }

  @Test
  fun `constructor rejects empty mapped model line list`() {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    assertFailsWith<IllegalArgumentException> {
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap =
          mapOf("modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA" to emptyList()),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )
    }
  }

  @Test
  fun `constructor rejects metadata batch sizes above service limit`() {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))

    val exception =
      assertFailsWith<IllegalArgumentException> {
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = 101,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )
      }

    assertThat(exception).hasMessageThat().contains("must not exceed 100")
  }

  @Test
  fun `sync does not publish when no availability entries are computed`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenReturn(computeModelLineBoundsResponse {})
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<IllegalStateException> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }

    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    val doneMetadata = storageClient.blobMetadata.getValue("${folderPrefix}done")
    assertThat(doneMetadata).containsKey(DataAvailabilityBlobs.SYNC_ID_KEY)
    assertThat(doneMetadata)
      .containsEntry(DataAvailabilityBlobs.SYNCED_BY_KEY, DataAvailabilityBlobs.SYNCED_BY_VALUE)
    assertThat(doneMetadata).doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
  }

  @Test
  fun `sync updates availability for existing and new model lines`() {
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      val existingModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA"
      val newModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineB"

      seedBlobDetailsWithModelLine(storageClient, folderPrefix, listOf(300L to 400L), newModelLine)

      wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ComputeModelLineBoundsRequest>(0)
          computeModelLineBoundsResponse {
            modelLineBounds += modelLineBoundMapEntry {
              key = existingModelLine
              value = interval {
                startTime = timestamp { seconds = 100 }
                endTime = timestamp { seconds = 200 }
              }
            }
            modelLineBounds += modelLineBoundMapEntry {
              key = newModelLine
              value = interval {
                startTime = timestamp { seconds = 300 }
                endTime = timestamp { seconds = 400 }
              }
            }
          }
        }

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
      verifyBlocking(dataProvidersServiceMock, times(1)) {
        replaceDataAvailabilityIntervals(requestCaptor.capture())
      }
      val availabilityKeys = requestCaptor.firstValue.dataAvailabilityIntervalsList.map { it.key }
      assertThat(availabilityKeys).containsExactly(existingModelLine, newModelLine)
    }
  }

  @Test
  fun `register single overlapping day for existing model line`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(250L to 400L), BlobEncoding.JSON)

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(batchCaptor.capture())
    }
    assertThat(batchCaptor.firstValue.requestsCount).isEqualTo(1)
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
  }

  @Test
  fun `registers a single contiguous day preceding an existing interval for an existing model line`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      seedBlobDetails(storageClient, folderPrefix, listOf(50L to 100L), BlobEncoding.JSON)

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
    }

  @Test
  fun `register multiple contiguous day for existing model line`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(300L to 400L, 400L to 500L, 500L to 600L),
      BlobEncoding.JSON,
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(1)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
  }

  @Test
  fun `blob details with missing interval throws IllegalArgumentException`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(300L to 400L, null to null),
      BlobEncoding.JSON,
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    try {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      fail("Expected IllegalArgumentException")
    } catch (e: IllegalArgumentException) {
      // Expected.
    }
  }

  @Test
  fun `blob details with wrong file extension throws IllegalArgumentException`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L), BlobEncoding.EMPTY)

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    try {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      fail("Expected IllegalArgumentException")
    } catch (e: IllegalArgumentException) {
      // Expected.
    }
  }

  @Test
  fun `sync throw if file prefix doesn't follow expected path`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    try {
      dataAvailabilitySync.sync("$bucket/some-wrong-path/done", DONE_BLOB_GENERATION)
      fail("Expected IllegalArgumentException")
    } catch (e: IllegalArgumentException) {
      // Expected.
    }
  }

  @Test
  fun `sync fails if metadata references missing impression file`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L), createImpressionFile = false)

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    val exception =
      assertFailsWith<IllegalStateException> {
        dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }

    assertThat(exception).hasMessageThat().contains("some_blob_uri_0")
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchUpdateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) {
      batchUndeleteImpressionMetadata(any())
    }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { computeModelLineBounds(any()) }
    assertThat(storageClient.updateBlobMetadataCalls).isEmpty()
  }

  @Test
  fun `sync does not persist present metadata when another referenced file is missing`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L, 400L to 500L))
      checkNotNull(storageClient.getBlob("${folderPrefix}some_blob_uri_1")).delete()
      var activityPublicationCalls = 0
      val dataAvailabilitySync =
        newDataAvailabilitySync(storageClient) {
          activityPublicationCalls++
          1
        }

      val exception =
        assertFailsWith<IllegalStateException> {
          dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
        }

      assertThat(exception).hasMessageThat().contains("some_blob_uri_1")
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchUpdateImpressionMetadata(any())
      }
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchUndeleteImpressionMetadata(any())
      }
      verifyBlocking(impressionMetadataServiceMock, times(0)) { computeModelLineBounds(any()) }
      assertThat(storageClient.updateBlobMetadataCalls).isEmpty()
      assertThat(activityPublicationCalls).isEqualTo(0)
    }

  @Test
  fun `sync succeeds after referenced file is restored`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L), createImpressionFile = false)
    val dataAvailabilitySync = newDataAvailabilitySync(storageClient)

    assertFailsWith<IllegalStateException> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }
    storageClient.writeBlob("${folderPrefix}some_blob_uri_0", emptyFlow())

    val outcome = dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    verifyBlocking(impressionMetadataServiceMock, times(1)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `external sync rejects impressions without metadata before returning no work`(): Unit =
    runBlocking {
      val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
      storage.writeBlob("${folderPrefix}impressions", ByteString.copyFromUtf8("impressions"))
      storage.writeBlob("${folderPrefix}done", ByteString.EMPTY)

      val error =
        assertFailsWith<IllegalStateException> {
          newDataAvailabilitySync(storage).sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
        }

      assertThat(error.message).contains("dataProviders/dataProvider123")
      assertThat(error.message).contains(folderPrefix)
      assertThat(error.message).contains("${folderPrefix}impressions")
      assertNoExternalSynchronizationEffects()
      assertThat(storage.updateBlobMetadataCalls).isEmpty()
    }

  @Test
  fun `external sync rejects an incomplete pair before persisting complete pairs`(): Unit =
    runBlocking {
      val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
      seedBlobDetails(storage, folderPrefix, listOf(300L to 400L))
      storage.writeBlob("${folderPrefix}unpaired", ByteString.copyFromUtf8("impressions"))

      val error =
        assertFailsWith<IllegalStateException> {
          newDataAvailabilitySync(storage).sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
        }

      assertThat(error.message).contains("${folderPrefix}unpaired")
      assertNoExternalSynchronizationEffects()
      assertThat(storage.updateBlobMetadataCalls).isEmpty()
    }

  @Test
  fun `external cutover sync rejects an incomplete historical date with ready replacement`(): Unit =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val date = scenario.cutoverDate
      scenario.writeDate(scenario.replacementLine, date, alreadySynced = true)
      val done =
        scenario.writeDate(
          scenario.historicalLine,
          date,
          withMetadata = false,
          withUnpairedData = true,
        )

      val error = assertFailsWith<IllegalStateException> { scenario.sync(done) }

      assertThat(error.message).contains("unpaired-impressions")
      assertThat(error.message).contains(date.toString())
      assertThat(error.message).contains("historical")
      assertNoExternalSynchronizationEffects()
      scenario.assertNotPublished(done)
    }

  @Test
  fun `external sync matches data references rather than equal file counts`(): Unit = runBlocking {
    val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
    val metadataKeys = seedBlobDetails(storage, folderPrefix, listOf(300L to 400L, 400L to 500L))
    val second =
      BlobDetails.parseFrom(checkNotNull(storage.getBlob(metadataKeys[1])).read().flatten())
    storage.writeBlob(
      metadataKeys[1],
      second.copy { blobUri = "$bucket/${folderPrefix}some_blob_uri_0" }.toByteString(),
    )

    val error =
      assertFailsWith<IllegalStateException> {
        newDataAvailabilitySync(storage).sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }

    assertThat(error.message).contains("${folderPrefix}some_blob_uri_1")
    assertNoExternalSynchronizationEffects()
    assertThat(storage.updateBlobMetadataCalls).isEmpty()
  }

  @Test
  fun `external selected recovery validates the folder and persists only selected metadata`():
    Unit = runBlocking {
    val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
    val metadataKeys = seedBlobDetails(storage, folderPrefix, listOf(300L to 400L, 400L to 500L))

    val outcome =
      newDataAvailabilitySync(storage)
        .sync(
          "$bucket/${folderPrefix}done",
          TestDataAvailabilitySyncLease.NAME,
          DONE_BLOB_GENERATION,
          discoveryMode =
            DataAvailabilitySync.DiscoveryMode.SelectedMetadataBlobs(setOf(metadataKeys[1])),
          ensureLeaseActive = {},
        )

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    val create = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock) {
      batchCreateImpressionMetadata(create.capture())
    }
    assertThat(create.firstValue.requestsList.map { it.impressionMetadata.blobUri })
      .containsExactly("$bucket/${metadataKeys[1]}")
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchUpdateImpressionMetadata(any()) }
  }

  @Test
  fun `external selected recovery rejects an orphan outside its selected metadata`(): Unit =
    runBlocking {
      val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
      val metadataKeys = seedBlobDetails(storage, folderPrefix, listOf(300L to 400L, 400L to 500L))
      storage.writeBlob("${folderPrefix}unpaired", ByteString.copyFromUtf8("impressions"))

      val error =
        assertFailsWith<IllegalStateException> {
          newDataAvailabilitySync(storage)
            .sync(
              "$bucket/${folderPrefix}done",
              TestDataAvailabilitySyncLease.NAME,
              DONE_BLOB_GENERATION,
              discoveryMode =
                DataAvailabilitySync.DiscoveryMode.SelectedMetadataBlobs(setOf(metadataKeys[1])),
              ensureLeaseActive = {},
            )
        }

      assertThat(error.message).contains("${folderPrefix}unpaired")
      assertNoExternalSynchronizationEffects()
      assertThat(storage.updateBlobMetadataCalls).isEmpty()
    }

  private fun assertNoExternalSynchronizationEffects() {
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchUpdateImpressionMetadata(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) {
      batchUndeleteImpressionMetadata(any())
    }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { computeModelLineBounds(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync returns no work for legitimate empty input`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    storageClient.writeBlob("${folderPrefix}done", ByteString.EMPTY)

    val outcome =
      newDataAvailabilitySync(storageClient)
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
  }

  private suspend fun assertInvalidBlobUriRejected(blobUri: String) {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val details = blobDetails {
      this.blobUri = blobUri
      eventGroupReferenceId = "some-event-group-reference-id"
      modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
      interval = interval {
        startTime = timestamp { seconds = 300L }
        endTime = timestamp { seconds = 400L }
      }
    }
    storageClient.writeBlob(
      "${folderPrefix}metadata-invalid-uri.binpb",
      ByteString.copyFrom(details.toByteArray()),
    )

    assertFailsWith<IllegalArgumentException> {
      newDataAvailabilitySync(storageClient)
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `sync rejects malformed blob URI`() = runBlocking {
    assertInvalidBlobUriRejected("not a URI")
  }

  @Test
  fun `sync rejects blob URI without object key`() = runBlocking {
    assertInvalidBlobUriRejected("$bucket/")
  }

  @Test
  fun `sync rejects empty blob URI`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val details = blobDetails {
      eventGroupReferenceId = "some-event-group-reference-id"
      modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
      interval = interval {
        startTime = timestamp { seconds = 300L }
        endTime = timestamp { seconds = 400L }
      }
    }
    storageClient.writeBlob(
      "${folderPrefix}metadata-empty-uri.binpb",
      ByteString.copyFrom(details.toByteArray()),
    )

    val exception =
      assertFailsWith<IllegalArgumentException> {
        newDataAvailabilitySync(storageClient)
          .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }

    assertThat(exception).hasMessageThat().contains("blob_uri")
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `sync rejects blob URI in another storage root`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val impressionBlobKey = "${folderPrefix}some_blob_uri_0"
    storageClient.writeBlob(impressionBlobKey, emptyFlow())
    val details = blobDetails {
      blobUri = "file:///other-bucket/$impressionBlobKey"
      eventGroupReferenceId = "some-event-group-reference-id"
      modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
      interval = interval {
        startTime = timestamp { seconds = 300L }
        endTime = timestamp { seconds = 400L }
      }
    }
    storageClient.writeBlob(
      "${folderPrefix}metadata-other-bucket.binpb",
      ByteString.copyFrom(details.toByteArray()),
    )

    val exception =
      assertFailsWith<IllegalArgumentException> {
        newDataAvailabilitySync(storageClient)
          .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }

    assertThat(exception).hasMessageThat().contains("upload storage root")
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `sync rejects blob URI with another storage scheme`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val impressionBlobKey = "${folderPrefix}some_blob_uri_0"
    storageClient.writeBlob(impressionBlobKey, emptyFlow())
    val details = blobDetails {
      blobUri = "gs://my-bucket/$impressionBlobKey"
      eventGroupReferenceId = "some-event-group-reference-id"
      modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
      interval = interval {
        startTime = timestamp { seconds = 300L }
        endTime = timestamp { seconds = 400L }
      }
    }
    storageClient.writeBlob(
      "${folderPrefix}metadata-other-scheme.binpb",
      ByteString.copyFrom(details.toByteArray()),
    )

    val exception =
      assertFailsWith<IllegalArgumentException> {
        newDataAvailabilitySync(storageClient)
          .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }

    assertThat(exception).hasMessageThat().contains("upload storage root")
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `sync emits success metrics`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val metricsEnv = createMetricsEnvironment()
    try {
      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          metrics = metricsEnv.metrics,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      metricsEnv.metricReader.forceFlush()
      val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems
      val metricByName = metricData.associateBy { it.name }

      val durationPoint = metricByName.getValue(SYNC_DURATION_METRIC).histogramData.points.single()
      assertThat(durationPoint.attributes.get(syncStatusAttributeKey)).isEqualTo("success")
      assertThat(durationPoint.attributes.get(dataProviderKeyAttributeKey))
        .isEqualTo("dataProviders/dataProvider123")

      val recordsPoint = metricByName.getValue(RECORDS_SYNCED_METRIC).longSumData.points.single()
      assertThat(recordsPoint.value).isEqualTo(1)
      assertThat(recordsPoint.attributes.get(syncStatusAttributeKey)).isEqualTo("success")
      assertThat(recordsPoint.attributes.get(dataProviderKeyAttributeKey))
        .isEqualTo("dataProviders/dataProvider123")
    } finally {
      metricsEnv.close()
    }
  }

  @Test
  fun `sync emits failure metrics when replaceDataAvailabilityIntervals fails`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val metricsEnv = createMetricsEnvironment()
    try {
      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          metrics = metricsEnv.metrics,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      wheneverBlocking { dataProvidersServiceMock.replaceDataAvailabilityIntervals(any()) }
        .thenAnswer { throw StatusException(Status.UNAVAILABLE) }

      try {
        dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
        fail("Expected Exception")
      } catch (e: Exception) {
        // Expected.
      } finally {
        wheneverBlocking { dataProvidersServiceMock.replaceDataAvailabilityIntervals(any()) }
          .thenAnswer { DataProvider.getDefaultInstance() }
      }

      metricsEnv.metricReader.forceFlush()
      val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems
      val metricByName = metricData.associateBy { it.name }

      val durationPoint = metricByName.getValue(SYNC_DURATION_METRIC).histogramData.points.single()
      assertThat(durationPoint.attributes.get(syncStatusAttributeKey)).isEqualTo("failed")
      assertThat(durationPoint.attributes.get(dataProviderKeyAttributeKey))
        .isEqualTo("dataProviders/dataProvider123")

      assertThat(metricByName.containsKey(RECORDS_SYNCED_METRIC)).isFalse()

      val cmmsErrorPoint = metricByName.getValue(CMMS_RPC_ERRORS_METRIC).longSumData.points.single()
      assertThat(cmmsErrorPoint.value).isEqualTo(1)
      assertThat(cmmsErrorPoint.attributes.get(dataProviderKeyAttributeKey))
        .isEqualTo("dataProviders/dataProvider123")
      assertThat(cmmsErrorPoint.attributes.get(rpcMethodAttributeKey))
        .isEqualTo("ReplaceDataAvailabilityIntervals")
      assertThat(cmmsErrorPoint.attributes.get(statusCodeAttributeKey))
        .isEqualTo(Status.Code.UNAVAILABLE.name)
      val intervalFailureLog =
        logRecords.single {
          it.message.contains("event=edpa.data_availability.interval_published ") &&
            it.message.contains("xmm.outcome=failed")
        }
      assertThat(intervalFailureLog.message).contains("xmm.error.code=grpc.UNAVAILABLE")
    } finally {
      metricsEnv.close()
    }
  }

  @Test
  fun `sync retries Kingdom publication after metadata was persisted`(): Unit = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    wheneverBlocking { dataProvidersServiceMock.replaceDataAvailabilityIntervals(any()) }
      .thenAnswer { throw StatusException(Status.UNAVAILABLE) }

    assertFailsWith<Exception> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }

    val createCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(createCaptor.capture())
    }
    val persistedMetadata =
      createCaptor.firstValue.requestsList.single().impressionMetadata.copy {
        name = "dataProviders/dataProvider123/impressionMetadata/im-0"
      }
    wheneverBlocking {
        impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
      }
      .thenReturn(listImpressionMetadataResponse { impressionMetadata += persistedMetadata })
    wheneverBlocking { dataProvidersServiceMock.replaceDataAvailabilityIntervals(any()) }
      .thenReturn(DataProvider.getDefaultInstance())

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    verifyBlocking(impressionMetadataServiceMock, times(1)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(2)) { replaceDataAvailabilityIntervals(any()) }
    val doneUpdates = storageClient.updateBlobMetadataCalls.filter { it.blobKey.endsWith("/done") }
    assertThat(doneUpdates).hasSize(5)
    assertThat(doneUpdates.first().metadata).containsKey(DataAvailabilityBlobs.SYNC_ID_KEY)
    assertThat(doneUpdates.first().metadata)
      .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    assertThat(doneUpdates[1].metadata)
      .containsEntry(DataAvailabilityBlobs.SYNCED_BY_KEY, DataAvailabilityBlobs.SYNCED_BY_VALUE)
    assertThat(doneUpdates[2].metadata[DataAvailabilityBlobs.SYNC_ID_KEY])
      .isNotEqualTo(doneUpdates.first().metadata[DataAvailabilityBlobs.SYNC_ID_KEY])
    assertThat(doneUpdates[3].metadata)
      .containsEntry(DataAvailabilityBlobs.SYNCED_BY_KEY, DataAvailabilityBlobs.SYNCED_BY_VALUE)
    assertThat(doneUpdates.last().metadata).doesNotContainKey(DataAvailabilityBlobs.SYNCED_BY_KEY)
    assertThat(doneUpdates.last().metadata).doesNotContainKey(DataAvailabilityBlobs.SYNC_ID_KEY)
    assertThat(doneUpdates.last().metadata).containsKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    assertThat(doneUpdates.last().metadata[DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY])
      .isEqualTo(doneUpdates[2].metadata[DataAvailabilityBlobs.SYNC_ID_KEY])
  }

  @Test
  fun `sync does not let older completion mask newer attempt`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))
    val doneBlobKey = "${folderPrefix}done"
    val newerSyncId = "newer-sync-id"
    wheneverBlocking { dataProvidersServiceMock.replaceDataAvailabilityIntervals(any()) }
      .thenAnswer {
        storageClient.mergeBlobMetadata(
          doneBlobKey,
          mapOf(DataAvailabilityBlobs.SYNC_ID_KEY to newerSyncId),
        )
        DataProvider.getDefaultInstance()
      }
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/$doneBlobKey", DONE_BLOB_GENERATION)

    val doneMetadata = storageClient.blobMetadata.getValue(doneBlobKey)
    assertThat(doneMetadata[DataAvailabilityBlobs.SYNC_ID_KEY]).isEqualTo(newerSyncId)
    assertThat(doneMetadata[DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY]).isNotEqualTo(newerSyncId)
  }

  @Test
  fun `sync announces attempt before metadata persistence`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L, 500L to 600L))
    wheneverBlocking {
        impressionMetadataServiceMock.batchCreateImpressionMetadata(
          any<BatchCreateImpressionMetadataRequest>()
        )
      }
      .thenThrow(Status.UNAVAILABLE.asRuntimeException())
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<Exception> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }

    val doneMetadata = storageClient.blobMetadata.getValue("${folderPrefix}done")
    assertThat(doneMetadata).containsKey(DataAvailabilityBlobs.SYNC_ID_KEY)
    assertThat(doneMetadata).doesNotContainKey(DataAvailabilityBlobs.SYNCED_BY_KEY)
    assertThat(doneMetadata).doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    val failureLogs =
      logRecords.filter {
        it.message.contains("event=edpa.data_availability.impression_metadata ") &&
          it.message.contains("xmm.outcome=failed")
      }
    assertThat(failureLogs).hasSize(2)
    val pathHashes =
      failureLogs.map {
        checkNotNull(Regex("xmm.gcs.object.path_hash=([0-9a-f]{64})").find(it.message))
          .groupValues[1]
      }
    assertThat(pathHashes.toSet()).hasSize(2)
    failureLogs.forEach {
      assertThat(it.message).contains("xmm.edpa.impression_metadata.action=created")
      assertThat(it.message).doesNotContain("$bucket/")
    }
  }

  @Test
  fun `sync with unchanged legacy sidecar preserves existing raw upload and skips update`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      // First sync — List returns empty, all entries are new -> batchCreate.
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val createCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(createCaptor.capture())
      }
      val createdMetadata = createCaptor.firstValue.requestsList.single().impressionMetadata

      // Override listImpressionMetadata to return the entries created in the first sync.
      wheneverBlocking {
          impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          listImpressionMetadataResponse {
            impressionMetadata +=
              createdMetadata.copy {
                name = "${request.parent}/impressionMetadata/im-0"
                rawImpressionUpload = existingRawImpressionUpload
              }
          }
        }

      // Second sync — same content, List returns existing entries -> no create or update.
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      // batchCreate should still have been called exactly once (from the first sync only).
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(any())
      }
      // batchUpdate should never have been called (content unchanged).
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchUpdateImpressionMetadata(any())
      }
    }

  @Test
  fun `sync with unchanged content restamps synced-by marker on metadata blobs`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    // First sync — creates entries and stamps the marker.
    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    val createCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(createCaptor.capture())
    }
    val createdMetadata = createCaptor.firstValue.requestsList.single().impressionMetadata

    // List returns the just-created entries so the second sync sees them as existing.
    wheneverBlocking {
        impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
      }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
        listImpressionMetadataResponse {
          impressionMetadata +=
            createdMetadata.copy { name = "${request.parent}/impressionMetadata/im-0" }
        }
      }

    // Count metadata-blob stamp calls (those carrying the resource-ID + synced-by metadata)
    // after the first sync.
    val metadataStampCallsAfterFirstSync =
      storageClient.updateBlobMetadataCalls.count {
        it.metadata.containsKey(WatchedBlobs.IMPRESSION_METADATA_RESOURCE_ID_KEY)
      }

    // Second sync — same content, no create or update, but marker must still be restamped.
    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    val metadataStampCallsAfterSecondSync =
      storageClient.updateBlobMetadataCalls.count {
        it.metadata.containsKey(WatchedBlobs.IMPRESSION_METADATA_RESOURCE_ID_KEY)
      }

    // Each sync should produce one metadata-stamp call per metadata blob (1 blob in this
    // fixture). If the stamp was gated on create/update responses, the second sync would
    // add zero new calls and this assertion would fail.
    assertThat(metadataStampCallsAfterSecondSync - metadataStampCallsAfterFirstSync).isEqualTo(1)
  }

  @Test
  fun `sync throttles metadata batches and model line bounds computation`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(100L to 200L, 200L to 300L, 300L to 400L),
      BlobEncoding.JSON,
    )

    val recordingThrottler = RecordingThrottler()
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenAnswer {
        assertThat(recordingThrottler.isReady.get()).isTrue()
        computeModelLineBoundsResponse {
          modelLineBounds += modelLineBoundMapEntry {
            key = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLineA"
            value = interval {
              startTime = timestamp { seconds = 100 }
              endTime = timestamp { seconds = 200 }
            }
          }
        }
      }
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        recordingThrottler,
        impressionMetadataBatchSize = 2,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    val captor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(2)) {
      batchCreateImpressionMetadata(captor.capture())
    }
    assertThat(captor.allValues.map { it.requestsCount }).containsExactly(2, 1).inOrder()
    // Two list chunks, two create batches, bounds computation, and availability publication.
    assertThat(recordingThrottler.onReadyCalls).isEqualTo(6)
  }

  @Test
  fun `saveImpressionMetadata batches by flattened entity-key count`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val entityKeyGroups =
      listOf(
        entityKeyGroup {
          entityType = "campaign"
          entityIds += (0 until 532).map { "campaign-$it" }
        },
        entityKeyGroup {
          entityType = "creative"
          entityIds += (0 until 532).map { "creative-$it" }
        },
      )
    seedBlobDetails(
      storageClient,
      folderPrefix,
      (0 until 25).map { index -> (100L + index) to (200L + index) },
      entityKeyGroups = entityKeyGroups,
    )
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        RecordingThrottler(),
        impressionMetadataBatchSize = 100,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    val captor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(9)) {
      batchCreateImpressionMetadata(captor.capture())
    }
    assertThat(captor.allValues.map { it.requestsCount })
      .containsExactly(3, 3, 3, 3, 3, 3, 3, 3, 1)
      .inOrder()
    assertThat(
        captor.allValues.map { request ->
          request.requestsList.sumOf { it.impressionMetadata.entityKeysCount }
        }
      )
      .containsExactly(3192, 3192, 3192, 3192, 3192, 3192, 3192, 3192, 1064)
      .inOrder()
    assertThat(captor.allValues.sumOf { it.requestsCount }).isEqualTo(25)
    assertThat(
        captor.allValues.sumOf { request ->
          request.requestsList.sumOf { it.impressionMetadata.entityKeysCount }
        }
      )
      .isEqualTo(26_600)
  }

  @Test
  fun `saveImpressionMetadata update batches include replaced and replacement entity keys`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
      val replacementGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += (0 until 532).map { "new-campaign-$it" }
          },
          entityKeyGroup {
            entityType = "creative"
            entityIds += (0 until 532).map { "new-creative-$it" }
          },
        )
      val intervals = listOf(100L to 200L, 200L to 300L)
      seedBlobDetails(storageClient, folderPrefix, intervals, entityKeyGroups = replacementGroups)
      wheneverBlocking {
          impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          listImpressionMetadataResponse {
            impressionMetadata +=
              intervals.mapIndexed { index, (startSeconds, endSeconds) ->
                impressionMetadata {
                  name = "${request.parent}/impressionMetadata/im-$index"
                  blobUri = "$bucket/${folderPrefix}metadata-$index.binpb"
                  blobTypeUrl =
                    "type.googleapis.com/wfa.measurement.securecomputation.impressions.BlobDetails"
                  eventGroupReferenceId = "some-event-group-reference-id"
                  modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
                  interval = interval {
                    startTime = timestamp { seconds = startSeconds }
                    endTime = timestamp { seconds = endSeconds }
                  }
                  entityKeys +=
                    (0 until 1_064).map { entityIndex ->
                      entityKey {
                        entityType = "legacy"
                        entityId = "legacy-$entityIndex"
                      }
                    }
                  outputDoneBlobGeneration = DONE_BLOB_GENERATION
                }
              }
          }
        }
      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          RecordingThrottler(),
          impressionMetadataBatchSize = 100,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val captor = argumentCaptor<BatchUpdateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(2)) {
        batchUpdateImpressionMetadata(captor.capture())
      }
      assertThat(captor.allValues.map { it.requestsCount }).containsExactly(1, 1).inOrder()
      assertThat(
          captor.allValues.map { it.requestsList.single().impressionMetadata.entityKeysCount }
        )
        .containsExactly(1_064, 1_064)
        .inOrder()
    }

  @Test
  fun `invalid path throws exception`() {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    runBlocking {
      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(100L to 200L, 200L to 300L, 300L to 400L),
        BlobEncoding.JSON,
      )
    }

    val recordingThrottler = RecordingThrottler()
    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/some-other-edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        recordingThrottler,
        impressionMetadataBatchSize = 2,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/some-other-edp"),
      )

    assertFailsWith<IllegalArgumentException> {
      runBlocking { dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION) }
    }
  }

  @Test
  fun `supports different subfolders`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      "edp/edpa_edp/model-line/some-model-line/timestamp/",
      listOf(300L to 400L, 400L to 500L, 500L to 600L),
      BlobEncoding.JSON,
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync(
      "$bucket/edp/edpa_edp/model-line/some-model-line/timestamp/done",
      DONE_BLOB_GENERATION,
    )
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    val impressionMetadataRequests =
      listOf(300L to 400L, 400L to 500L, 500L to 600L).mapIndexed { index, times ->
        impressionMetadata {
          blobUri =
            "file:///my-bucket/edp/edpa_edp/model-line/some-model-line/timestamp/metadata-$index.json"
          blobTypeUrl =
            "type.googleapis.com/wfa.measurement.securecomputation.impressions.BlobDetails"
          eventGroupReferenceId = "some-event-group-reference-id"
          modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
          outputDoneBlobGeneration = DONE_BLOB_GENERATION
          this.interval = interval {
            startTime = timestamp { seconds = times.first }
            endTime = timestamp { seconds = times.second }
          }
        }
      }
    val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(batchCaptor.capture())
    }
    val createdItems = batchCaptor.firstValue.requestsList.map { it.impressionMetadata }
    // File system traversal order is non-deterministic, so use unordered comparison
    assertThat(createdItems).containsExactlyElementsIn(impressionMetadataRequests)
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
  }

  @Test
  fun `updateBlobMetadata is called for both metadata and impressions files`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    // Five calls: metadata file, impressions file, attempt start on done, metadata-store completion
    // on done, and full availability-publication completion on done.
    assertThat(storageClient.updateBlobMetadataCalls).hasSize(5)

    // Verify metadata file update (has resource ID + synced-by in metadata)
    val metadataFileUpdate =
      storageClient.updateBlobMetadataCalls.single {
        it.metadata.containsKey(WatchedBlobs.IMPRESSION_METADATA_RESOURCE_ID_KEY)
      }
    assertThat(metadataFileUpdate.blobKey).contains("metadata")
    assertThat(metadataFileUpdate.customCreateTime).isNotNull()
    assertThat(metadataFileUpdate.metadata[DataAvailabilityBlobs.SYNCED_BY_KEY])
      .isEqualTo(DataAvailabilityBlobs.SYNCED_BY_VALUE)

    // Verify impressions file update (no metadata, just customCreateTime)
    val impressionsFileUpdate =
      storageClient.updateBlobMetadataCalls.single { it.metadata.isEmpty() }
    assertThat(impressionsFileUpdate.blobKey).contains("some_blob_uri")
    assertThat(impressionsFileUpdate.customCreateTime).isNotNull()

    val doneFileUpdates =
      storageClient.updateBlobMetadataCalls.filter { it.blobKey.endsWith("/done") }
    assertThat(doneFileUpdates).hasSize(3)
    assertThat(doneFileUpdates.first().metadata).containsKey(DataAvailabilityBlobs.SYNC_ID_KEY)
    assertThat(doneFileUpdates.first().metadata)
      .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    assertThat(doneFileUpdates[1].metadata)
      .containsEntry(DataAvailabilityBlobs.SYNCED_BY_KEY, DataAvailabilityBlobs.SYNCED_BY_VALUE)
    assertThat(doneFileUpdates.last().metadata)
      .doesNotContainKey(DataAvailabilityBlobs.SYNCED_BY_KEY)
    assertThat(doneFileUpdates.last().metadata).doesNotContainKey(DataAvailabilityBlobs.SYNC_ID_KEY)
    assertThat(doneFileUpdates.last().metadata)
      .containsKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    assertThat(doneFileUpdates.last().metadata[DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY])
      .isEqualTo(doneFileUpdates.first().metadata[DataAvailabilityBlobs.SYNC_ID_KEY])
    assertThat(doneFileUpdates.all { it.customCreateTime == null }).isTrue()

    // Metadata and impressions files share the same customCreateTime (interval start time).
    assertThat(metadataFileUpdate.customCreateTime)
      .isEqualTo(impressionsFileUpdate.customCreateTime)
  }

  @Test
  fun `updateBlobMetadata uses impressions blob key from BlobDetails not inferred from metadata URI`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      // Create a BlobDetails where blob_uri points to a path that is NOT derived from the
      // metadata
      // file name. The old implementation would have tried to infer the impressions blob key by
      // string replacement on the metadata URI.
      val customImpressionsPath = "custom/path/to/impressions_data"
      seedBlobDetailsWithCustomImpressionsPath(
        storageClient = storageClient,
        prefix = folderPrefix,
        intervals = listOf(300L to 400L),
        impressionsBlobKey = customImpressionsPath,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      // Verify that updateBlobMetadata was called with the correct impressions blob key
      // from BlobDetails, not inferred from the metadata URI
      val impressionsUpdateCalls =
        storageClient.updateBlobMetadataCalls.filter { it.blobKey == customImpressionsPath }
      assertThat(impressionsUpdateCalls).hasSize(1)
      // Impressions blob should have customCreateTime set but no metadata (resource ID)
      assertThat(impressionsUpdateCalls.first().customCreateTime).isNotNull()
      assertThat(impressionsUpdateCalls.first().metadata).isEmpty()

      // Verify the blob details (metadata) file update was called with resource ID
      val metadataUpdateCalls =
        storageClient.updateBlobMetadataCalls.filter {
          it.blobKey.contains("metadata") && it.metadata.isNotEmpty()
        }
      assertThat(metadataUpdateCalls).hasSize(1)
      // Blob details should have customCreateTime set and contain the resource ID
      val metadataUpdate = metadataUpdateCalls.first()
      assertThat(metadataUpdate.customCreateTime).isNotNull()
      assertThat(metadataUpdate.metadata)
        .containsKey(WatchedBlobs.IMPRESSION_METADATA_RESOURCE_ID_KEY)
      assertThat(metadataUpdate.metadata[WatchedBlobs.IMPRESSION_METADATA_RESOURCE_ID_KEY])
        .isEqualTo("dataProviders/dataProvider123/impressionMetadata/im-0")
      assertThat(metadataUpdate.metadata[DataAvailabilityBlobs.SYNCED_BY_KEY])
        .isEqualTo(DataAvailabilityBlobs.SYNCED_BY_VALUE)

      // Verify both files have the same customCreateTime (derived from the interval start time)
      assertThat(impressionsUpdateCalls.first().customCreateTime)
        .isEqualTo(metadataUpdateCalls.first().customCreateTime)
    }

  @Test
  fun `works with blank edp impression path`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      "edp/edpa_edp/model-line/some-model-line/timestamp/",
      listOf(300L to 400L, 400L to 500L, 500L to 600L),
      BlobEncoding.JSON,
      edpImpressionPath = "",
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf(""),
      )

    dataAvailabilitySync.sync(
      "$bucket/edp/edpa_edp/model-line/some-model-line/timestamp/done",
      DONE_BLOB_GENERATION,
    )
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    val impressionMetadataRequests =
      listOf(300L to 400L, 400L to 500L, 500L to 600L).mapIndexed { index, times ->
        impressionMetadata {
          blobUri =
            "file:///my-bucket/edp/edpa_edp/model-line/some-model-line/timestamp/metadata-$index.json"
          blobTypeUrl =
            "type.googleapis.com/wfa.measurement.securecomputation.impressions.BlobDetails"
          eventGroupReferenceId = "some-event-group-reference-id"
          modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
          outputDoneBlobGeneration = DONE_BLOB_GENERATION
          this.interval = interval {
            startTime = timestamp { seconds = times.first }
            endTime = timestamp { seconds = times.second }
          }
        }
      }
    val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(batchCaptor.capture())
    }
    val createdItems = batchCaptor.firstValue.requestsList.map { it.impressionMetadata }
    // File system traversal order is non-deterministic, so use unordered comparison
    assertThat(createdItems).containsExactlyElementsIn(impressionMetadataRequests)
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }
  }

  @Test
  fun `cutover publication recovers after internal output arrives before external history`() =
    runBlocking {
      assertCutoverPublicationRecovers(externalFirst = false)
    }

  @Test
  fun `cutover publication recovers after external history arrives before internal output`() =
    runBlocking {
      assertCutoverPublicationRecovers(externalFirst = true)
    }

  @Test
  fun `cutover publication waits for external metadata after both sources upload done`() =
    runBlocking {
      assertCutoverPublicationRecovers(externalFirst = false, allMarkersUploaded = true)
    }

  @Test
  fun `cutover publication waits for internal metadata after both sources upload done`() =
    runBlocking {
      assertCutoverPublicationRecovers(externalFirst = true, allMarkersUploaded = true)
    }

  @Test
  fun `cutover publication waits until every done marker has synchronized metadata`() =
    runBlocking {
      assertCutoverPublicationRecovers(
        externalFirst = true,
        allMarkersUploaded = true,
        additionalPendingMarker = true,
      )
    }

  private suspend fun assertCutoverPublicationRecovers(
    externalFirst: Boolean,
    allMarkersUploaded: Boolean = false,
    additionalPendingMarker: Boolean = false,
  ) {
    val storage = VersionedBlobMetadataStorageClient()
    val historicalPath = "edp/history"
    val replacementPath = "vid-labeled-impressions/edp/replacement"
    val historicalLine = "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
    val replacementLine = "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
    val visibleLine = "modelProviders/provider1/modelSuites/suite1/modelLines/visible"
    val eventDate = LocalDate.of(2026, 10, 1)
    val start = eventDate.atStartOfDay(ZoneOffset.UTC).toInstant()
    val eventInterval = interval {
      startTime = start.toProtoTime()
      endTime = start.plusSeconds(86400).toProtoTime()
    }
    val createdAt = start.plusSeconds(3600)
    val historicalFolder = "$historicalPath/model-line/historical/$eventDate"
    val replacementFolder = "$replacementPath/model-line/replacement/$eventDate"
    val historicalDoneKey = "$historicalFolder/done"
    val replacementDoneKey = "$replacementFolder/done-${"b".repeat(64)}"
    val registered = mutableMapOf<String, ImpressionMetadata>()
    wheneverBlocking { impressionMetadataServiceMock.listImpressionMetadata(any()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
        listImpressionMetadataResponse {
          impressionMetadata += request.filter.blobUrisList.mapNotNull(registered::get)
        }
      }
    wheneverBlocking { impressionMetadataServiceMock.batchCreateImpressionMetadata(any()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<BatchCreateImpressionMetadataRequest>(0)
        batchCreateImpressionMetadataResponse {
          impressionMetadata +=
            request.requestsList.map { create ->
              create.impressionMetadata
                .copy {
                  name =
                    "dataProviders/dataProvider123/impressionMetadata/metadata-${registered.size}"
                  state = ImpressionMetadata.State.ACTIVE
                }
                .also { registered[it.blobUri] = it }
            }
        }
      }
    wheneverBlocking { impressionMetadataServiceMock.batchUpdateImpressionMetadata(any()) }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<BatchUpdateImpressionMetadataRequest>(0)
        batchUpdateImpressionMetadataResponse {
          impressionMetadata +=
            request.requestsList.map { update ->
              update.impressionMetadata.also { registered[it.blobUri] = it }
            }
        }
      }
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenAnswer {
        computeModelLineBoundsResponse {
          for ((line, metadata) in registered.values.groupBy { it.modelLine }) {
            modelLineBounds += modelLineBoundMapEntry {
              key = line
              value = interval {
                startTime = metadata.minBy { it.interval.startTime.seconds }.interval.startTime
                endTime = metadata.maxBy { it.interval.endTime.seconds }.interval.endTime
              }
            }
          }
        }
      }

    val historicalZeroKey = "$historicalPath/model-line/historical/${eventDate.minusDays(1)}/done"
    val historicalZero = storage.writeVersion(historicalZeroKey, ByteString.EMPTY, createdAt)
    storage.generationMatchedMetadataUpdater.update(
      historicalZeroKey,
      historicalZero.generation,
      customCreateTime = null,
      metadata =
        mapOf(
          DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE,
          DataAvailabilityBlobs.SYNC_ID_KEY to "existing",
          DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY to "existing",
        ),
    )

    fun writeSource(external: Boolean): VersionedBlobMetadataStorageClient.TestBlob {
      val folder = if (external) historicalFolder else replacementFolder
      val line = if (external) historicalLine else replacementLine
      val dataKey = "$folder/impressions"
      storage.writeVersion(dataKey, ByteString.copyFromUtf8("impressions"), createdAt)
      storage.writeVersion(
        "$dataKey.metadata.binpb",
        externalBlobDetails(dataKey)
          .copy {
            modelLine = line
            interval = eventInterval
          }
          .toByteString(),
        createdAt.plusSeconds(1),
      )
      return storage.writeVersion(
        if (external) historicalDoneKey else replacementDoneKey,
        ByteString.EMPTY,
        createdAt.plusSeconds(2),
      )
    }

    fun synchronizer(external: Boolean): DataAvailabilitySync =
      DataAvailabilitySync(
        if (external) historicalPath else replacementPath,
        storage,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = false,
        modelLineCutovers =
          listOf(
            ModelLineCutover(
              visibleLine,
              historicalLine,
              replacementLine,
              eventDate,
              eventDate.plusDays(2),
              Duration.ofDays(2),
            )
          ),
        modelLineDataSources =
          mapOf(
            historicalLine to DataAvailabilitySync.ModelLineDataSource(storage, historicalPath),
            replacementLine to DataAvailabilitySync.ModelLineDataSource(storage, replacementPath),
          ),
        generationMatchedMetadataUpdater = storage.generationMatchedMetadataUpdater,
        availabilityImpressionPaths = listOf(historicalPath, replacementPath),
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        clock = Clock.fixed(createdAt, ZoneOffset.UTC),
      )

    suspend fun synchronize(external: Boolean, done: VersionedBlobMetadataStorageClient.TestBlob) =
      synchronizer(external)
        .sync(
          "$bucket/${done.blobKey}",
          TestDataAvailabilitySyncLease.NAME,
          done.generation,
          externalDoneBlobCreateTime = done.createTime.takeIf { external },
          ensureLeaseActive = {},
        )

    val firstDone = writeSource(externalFirst)
    val uploadedSecond = if (allMarkersUploaded) writeSource(!externalFirst) else null
    val pendingDone =
      if (additionalPendingMarker) {
        storage.writeVersion(
          "$replacementFolder/done-${"c".repeat(64)}",
          ByteString.EMPTY,
          createdAt.plusSeconds(2),
        )
      } else null
    assertThat(synchronize(externalFirst, firstDone))
      .isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    assertThat(storage.currentMetadata(firstDone.blobKey))
      .doesNotContainKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
    assertThat(registered).hasSize(1)

    val secondDone = uploadedSecond ?: writeSource(!externalFirst)
    assertThat(synchronize(!externalFirst, secondDone))
      .isEqualTo(
        if (pendingDone == null) DataAvailabilitySync.Outcome.PUBLISHED
        else DataAvailabilitySync.Outcome.BLOCKED_GAPS
      )
    if (pendingDone != null) {
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
      storage.generationMatchedMetadataUpdater.update(
        pendingDone.blobKey,
        pendingDone.generation,
        customCreateTime = null,
        metadata =
          mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
      )
    }
    assertThat(synchronize(externalFirst, firstDone))
      .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    for ((path, line) in
      listOf(historicalPath to historicalLine, replacementPath to replacementLine)) {
      assertThat(
          DataAvailabilityPublicationStatus.read(
            storage,
            path,
            "dataProviders/dataProvider123",
            line,
          )
        )
        .isEqualTo(createdAt)
    }
    assertThat(
        DataAvailabilityPublicationStatus.read(
          storage,
          historicalPath,
          "dataProviders/dataProvider123",
          replacementLine,
        )
      )
      .isNull()
    assertThat(
        DataAvailabilityPublicationStatus.read(
          storage,
          replacementPath,
          "dataProviders/dataProvider123",
          historicalLine,
        )
      )
      .isNull()
    assertThat(registered).hasSize(2)
    val externalMetadata =
      registered.getValue("$bucket/$historicalFolder/impressions.metadata.binpb")
    assertThat(externalMetadata.metadataBlobGeneration)
      .isEqualTo(storage.currentGeneration("$historicalFolder/impressions.metadata.binpb"))
    assertThat(externalMetadata.impressionsBlobGeneration)
      .isEqualTo(storage.currentGeneration("$historicalFolder/impressions"))
    val completion = storage.currentMetadata(firstDone.blobKey)
    assertThat(completion[DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY])
      .isEqualTo(completion[DataAvailabilityBlobs.SYNC_ID_KEY])
    val publications = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
    verifyBlocking(dataProvidersServiceMock, times(if (pendingDone == null) 2 else 1)) {
      replaceDataAvailabilityIntervals(publications.capture())
    }
    for (publication in publications.allValues) {
      assertThat(publication.dataAvailabilityIntervalsList.map { it.key })
        .containsExactly(visibleLine)
      assertThat(publication.dataAvailabilityIntervalsList.single().value.endTime)
        .isEqualTo(eventInterval.endTime)
    }
  }

  @Test
  fun `sync cutover publishes legacy metadata coverage before a future cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    val start = LocalDate.of(2050, 11, 1)
    val end = LocalDate.of(2050, 12, 1)
    for (date in generateSequence(start) { it.plusDays(1) }.takeWhile { it < end }) {
      scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
    }
    val done = scenario.writeDate(scenario.historicalLine, end)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertPublications(start to end.plusDays(1))
  }

  @Test
  fun `sync cutover caps legacy availability at the cutover boundary`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    val date = scenario.cutoverDate.minusDays(1)
    val done = scenario.writeDate(scenario.historicalLine, date)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertPublications(date to scenario.cutoverDate)
  }

  @Test
  fun `sync cutover uses historical data dates when replayed after the cutover calendar date`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(LocalDate.of(2000, 12, 5))
      val date = scenario.cutoverDate.minusDays(4)
      val done = scenario.writeDate(scenario.historicalLine, date)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(date to date.plusDays(1))
    }

  @Test
  fun `sync cutover ignores replacement gaps and pending metadata before cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(errorIfGapsExist = true)
    val date = scenario.cutoverDate.minusDays(4)
    scenario.writeDate(scenario.replacementLine, date)
    scenario.writeDate(scenario.replacementLine, date.plusDays(2), writeDone = false)
    val done = scenario.writeDate(scenario.historicalLine, date)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertPublications(date to date.plusDays(1))
  }

  @Test
  fun `sync cutover blocks legacy alone at cutover then advances after replacement synchronizes`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val start = scenario.cutoverDate.minusDays(1)
      val previousDone = scenario.writeDate(scenario.historicalLine, start)
      assertThat(scenario.sync(previousDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)

      val historicalDone = scenario.writeDate(scenario.historicalLine, scenario.cutoverDate)
      assertThat(scenario.sync(historicalDone)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications(start to scenario.cutoverDate)

      val replacementDone = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)
      assertThat(scenario.sync(replacementDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(
        start to scenario.cutoverDate,
        start to scenario.cutoverDate.plusDays(1),
      )
    }

  @Test
  fun `sync cutover blocks replacement alone during the required overlap`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    scenario.writeDate(
      scenario.historicalLine,
      scenario.cutoverDate.minusDays(1),
      alreadySynced = true,
    )
    val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    scenario.assertPublications()
  }

  @Test
  fun `sync cutover keeps replacement frontier when legacy has later finalized dates`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val start = scenario.cutoverDate.minusDays(1)
      for (date in
        generateSequence(start) { it.plusDays(1) }
          .takeWhile { it <= scenario.cutoverDate.plusDays(2) }) {
        scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
      }
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(start to scenario.cutoverDate.plusDays(1))
    }

  @Test
  fun `sync cutover advances replacement without later legacy dates after overlap`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    val start = scenario.cutoverDate.minusDays(1)
    for (date in
      generateSequence(start) { it.plusDays(1) }
        .takeWhile { it <= scenario.cutoverDate.plusDays(2) }) {
      scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
    }
    for (date in
      generateSequence(scenario.cutoverDate) { it.plusDays(1) }
        .takeWhile { it < scenario.cutoverDate.plusDays(4) }) {
      scenario.writeDate(scenario.replacementLine, date, alreadySynced = true)
    }
    val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate.plusDays(4))

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertPublications(start to scenario.cutoverDate.plusDays(5))
  }

  @Test
  fun `sync cutover publishes a finalized zero impression date before cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    val date = scenario.cutoverDate.minusDays(4)
    val done = scenario.writeDate(scenario.historicalLine, date, withMetadata = false)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertPublications(date to date.plusDays(1))
  }

  @Test
  fun `sync cutover accumulates coverage across separate pre cutover date invocations`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val start = scenario.cutoverDate.minusDays(4)
      val firstDone = scenario.writeDate(scenario.historicalLine, start)
      assertThat(scenario.sync(firstDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)

      val secondDone = scenario.writeDate(scenario.historicalLine, start.plusDays(1))
      assertThat(scenario.sync(secondDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(start to start.plusDays(1), start to start.plusDays(2))
    }

  @Test
  fun `sync cutover retains accumulated replacement coverage when replaying an older legacy date`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val start = scenario.cutoverDate.minusDays(1)
      val olderDone = scenario.writeDate(scenario.historicalLine, start, alreadySynced = true)
      scenario.writeDate(scenario.historicalLine, scenario.cutoverDate, alreadySynced = true)
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)

      assertThat(scenario.sync(olderDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(
        start to scenario.cutoverDate.plusDays(1),
        start to scenario.cutoverDate.plusDays(1),
      )
    }

  @Test
  fun `sync cutover blocks a legacy metadata date missing its completion marker before cutover`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val start = scenario.cutoverDate.minusDays(4)
      scenario.writeDate(scenario.historicalLine, start, alreadySynced = true, writeDone = false)
      val done = scenario.writeDate(scenario.historicalLine, start.plusDays(1))

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications()
    }

  @Test
  fun `sync cutover blocks legacy date gaps before cutover even with warning only policy`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val start = scenario.cutoverDate.minusDays(4)
      scenario.writeDate(scenario.historicalLine, start, alreadySynced = true)
      val done = scenario.writeDate(scenario.historicalLine, start.plusDays(2))

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications()
    }

  @Test
  fun `sync cutover leaves ordinary identity availability unchanged with dormant contributors`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val date = scenario.cutoverDate.minusDays(4)
      val done = scenario.writeDate(scenario.ordinaryLine, date)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(date to date.plusDays(1), modelLine = scenario.ordinaryLine)
    }

  @Test
  fun `sync cutover leaves ordinary mapped availability unchanged alongside legacy coverage`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapOrdinaryLine = true)
      val date = scenario.cutoverDate.minusDays(4)
      scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
      val done = scenario.writeDate(scenario.ordinaryLine, date)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      val publications = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
      verifyBlocking(dataProvidersServiceMock) {
        replaceDataAvailabilityIntervals(publications.capture())
      }
      assertThat(publications.firstValue.dataAvailabilityIntervalsList.map { it.key })
        .containsExactly(scenario.visibleLine, scenario.ordinaryAlias)
      for (entry in publications.firstValue.dataAvailabilityIntervalsList) {
        assertThat(entry.value.startTime)
          .isEqualTo(date.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime())
        assertThat(entry.value.endTime)
          .isEqualTo(date.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime())
      }
    }

  @Test
  fun `sync cutover waits for pending legacy metadata before cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    val date = scenario.cutoverDate.minusDays(4)
    scenario.writeDate(scenario.historicalLine, date, withMetadata = false)
    val done = scenario.writeDate(scenario.historicalLine, date.plusDays(1))

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    scenario.assertPublications()
  }

  @Test
  fun `sync cutover does no publication when no contributor has covered data`() = runBlocking {
    val scenario = CutoverAvailabilityScenario()
    val done =
      scenario.writeDate(
        scenario.ordinaryLine,
        scenario.cutoverDate.minusDays(4),
        withMetadata = false,
      )

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
    scenario.assertPublications()
    scenario.assertCompleted(done)
  }

  @Test
  fun `sync cutover preserves ordinary missing bounds errors with dormant cutovers`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val done = scenario.writeDate(scenario.ordinaryLine, scenario.cutoverDate.minusDays(4))
      wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
        .thenReturn(computeModelLineBoundsResponse {})

      assertFailsWith<IllegalStateException> { scenario.sync(done) }
      scenario.assertPublications()
    }

  @Test
  fun `sync cutover blocks legacy metadata extending beyond the latest finalized date`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val date = scenario.cutoverDate.minusDays(4)
      scenario.writeDate(
        scenario.historicalLine,
        date.plusDays(1),
        alreadySynced = true,
        writeDone = false,
      )
      val done = scenario.writeDate(scenario.historicalLine, date)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications()
    }

  @Test
  fun `sync cutover blocks replacement metadata extending beyond the latest finalized date`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      for (date in
        listOf(
          scenario.cutoverDate.minusDays(1),
          scenario.cutoverDate,
          scenario.cutoverDate.plusDays(1),
        )) {
        scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
      }
      scenario.writeDate(
        scenario.replacementLine,
        scenario.cutoverDate.plusDays(1),
        alreadySynced = true,
        writeDone = false,
      )
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications()
    }

  @Test
  fun `sync cutover completes zero output VID labeler work with dormant contributors`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val date = scenario.cutoverDate.minusDays(4)
      val done = scenario.writeEmptyVidLabelerDate(date)

      assertThat(scenario.syncEmptyVidLabelerOutput(done, date))
        .isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
      scenario.assertPublications()
      scenario.assertCompleted(done)
    }

  @Test
  fun `sync records publication status for healthy peers of a blocked trigger`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    for (offset in 0L..2L) {
      scenario.writeDate(scenario.historicalLine, first.plusDays(offset), alreadySynced = true)
    }
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
    assertThat(scenario.sync(done))
      .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
    scenario.assertPublicationStatus(scenario.historicalLine)
    scenario.assertNotPublished(done)
  }

  @Test
  fun `sync leaves publication status absent for a blocked contributor`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, first.plusDays(2), alreadySynced = true)
    for (offset in 0L..1L) {
      scenario.writeDate(scenario.replacementLine, first.plusDays(offset), alreadySynced = true)
    }
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
    scenario.assertPublicationStatus(scenario.replacementLine)
    scenario.assertCompleted(done)
  }

  @Test
  fun `sync comparison blocks native gap before future cutover while publishing legacy`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(30)
      for (offset in 0L..2L) {
        scenario.writeDate(scenario.historicalLine, first.plusDays(offset), alreadySynced = true)
      }
      scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
      val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
      assertThat(scenario.sync(done))
        .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
      scenario.assertLastPublication(mapOf(scenario.visibleLine to (first to first.plusDays(3))))
    }

  @Test
  fun `sync comparison blocks unsynchronized marker before future cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    for (offset in 0L..2L) {
      scenario.writeDate(scenario.historicalLine, first.plusDays(offset), alreadySynced = true)
    }
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    scenario.writeDate(
      scenario.replacementLine,
      first.plusDays(1),
      alreadySynced = true,
      markerSynced = false,
    )
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
    assertThat(scenario.sync(done))
      .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
    scenario.assertLastPublication(mapOf(scenario.visibleLine to (first to first.plusDays(3))))
  }

  @Test
  fun `sync comparison includes finalized zero output edge before future cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, first.plusDays(1), alreadySynced = true)
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(1), withMetadata = false)
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (first to first.plusDays(2)),
        scenario.replacementAlias to (first to first.plusDays(2)),
        scenario.secondReplacementAlias to (first to first.plusDays(2)),
      )
    )
  }

  @Test
  fun `sync comparison publishes zero only native coverage without creating metadata`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val date = scenario.cutoverDate.minusDays(30)
      scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
      val done = scenario.writeDate(scenario.replacementLine, date, withMetadata = false)
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (date to date.plusDays(1)),
          scenario.replacementAlias to (date to date.plusDays(1)),
          scenario.secondReplacementAlias to (date to date.plusDays(1)),
        )
      )
      scenario.assertRegisteredModelLines(scenario.historicalLine)
    }

  @Test
  fun `sync comparison advances native aliases despite a legacy gap before cutover`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(30)
      scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
      scenario.writeDate(scenario.historicalLine, first.plusDays(2), alreadySynced = true)
      for (offset in 0L..1L) {
        scenario.writeDate(scenario.replacementLine, first.plusDays(offset), alreadySynced = true)
      }
      val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.replacementAlias to (first to first.plusDays(3)),
          scenario.secondReplacementAlias to (first to first.plusDays(3)),
        )
      )
      scenario.assertCompleted(done)
    }

  @Test
  fun `sync comparison preserves valid blocked legacy availability while native aliases advance`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(30)
      val historicalDone = scenario.writeDate(scenario.historicalLine, first)
      assertThat(scenario.sync(historicalDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.writeDate(scenario.historicalLine, first.plusDays(2), alreadySynced = true)
      for (offset in 0L..1L) {
        scenario.writeDate(scenario.replacementLine, first.plusDays(offset), alreadySynced = true)
      }
      val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (first to first.plusDays(1)),
          scenario.replacementAlias to (first to first.plusDays(3)),
          scenario.secondReplacementAlias to (first to first.plusDays(3)),
        ),
        publicationCount = 2,
      )
    }

  @Test
  fun `sync comparison withdraws invalid previous coverage rather than reasserting a gap`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(30)
      scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
      scenario.writeDate(scenario.historicalLine, first.plusDays(2), alreadySynced = true)
      scenario.seedAvailability(scenario.visibleLine, first to first.plusDays(3))
      for (offset in 0L..1L) {
        scenario.writeDate(scenario.replacementLine, first.plusDays(offset), alreadySynced = true)
      }
      val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.replacementAlias to (first to first.plusDays(3)),
          scenario.secondReplacementAlias to (first to first.plusDays(3)),
        )
      )
    }

  @Test
  fun `sync comparison retains valid native prefix while missing day blocks extension`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(30)
      for (offset in 0L..2L) {
        scenario.writeDate(scenario.historicalLine, first.plusDays(offset), alreadySynced = true)
      }
      scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
      scenario.seedAvailability(scenario.replacementAlias, first to first.plusDays(1))
      scenario.seedAvailability(scenario.secondReplacementAlias, first to first.plusDays(1))
      val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
      assertThat(scenario.sync(done))
        .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (first to first.plusDays(3)),
          scenario.replacementAlias to (first to first.plusDays(1)),
          scenario.secondReplacementAlias to (first to first.plusDays(1)),
        )
      )
    }

  @Test
  fun `sync comparison advances native aliases during overlap while projection is blocked`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(1)
      val historicalDone = scenario.writeDate(scenario.historicalLine, first)
      assertThat(scenario.sync(historicalDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (first to scenario.cutoverDate),
          scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
          scenario.secondReplacementAlias to
            (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
        ),
        publicationCount = 2,
      )
    }

  @Test
  fun `sync comparison advances native aliases after overlap despite required historical gap`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(1)
      for (offset in listOf(-1L, 0L, 2L)) {
        scenario.writeDate(
          scenario.historicalLine,
          scenario.cutoverDate.plusDays(offset),
          alreadySynced = true,
        )
      }
      for (offset in 0L..3L) {
        scenario.writeDate(
          scenario.replacementLine,
          scenario.cutoverDate.plusDays(offset),
          alreadySynced = true,
        )
      }
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate.plusDays(4))
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(5)),
          scenario.secondReplacementAlias to
            (scenario.cutoverDate to scenario.cutoverDate.plusDays(5)),
        )
      )
    }

  @Test
  fun `sync comparison legacy dates after required overlap do not gate native publication`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(1)
      for (date in
        generateSequence(first) { it.plusDays(1) }
          .takeWhile { it <= scenario.cutoverDate.plusDays(2) }) {
        scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
      }
      scenario.writeDate(
        scenario.historicalLine,
        scenario.cutoverDate.plusDays(3),
        alreadySynced = true,
        writeDone = false,
      )
      for (offset in 0L..3L) {
        scenario.writeDate(
          scenario.replacementLine,
          scenario.cutoverDate.plusDays(offset),
          alreadySynced = true,
        )
      }
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate.plusDays(4))
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (first to scenario.cutoverDate.plusDays(5)),
          scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(5)),
          scenario.secondReplacementAlias to
            (scenario.cutoverDate to scenario.cutoverDate.plusDays(5)),
        )
      )
    }

  @Test
  fun `sync comparison includes finalized zero output leading boundary`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, first.plusDays(1), alreadySynced = true)
    scenario.writeDate(scenario.replacementLine, first, withMetadata = false, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(1))
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (first to first.plusDays(2)),
        scenario.replacementAlias to (first to first.plusDays(2)),
        scenario.secondReplacementAlias to (first to first.plusDays(2)),
      )
    )
  }

  @Test
  fun `sync zero only replacement without aliases stays blocked when cutover needs legacy`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario()
      val done =
        scenario.writeDate(scenario.replacementLine, scenario.cutoverDate, withMetadata = false)
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications()
      scenario.assertNotPublished(done)
    }

  @Test
  fun `sync zero output trigger waits for unsynchronized same day managed peer`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, first.plusDays(1), alreadySynced = true)
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    scenario.writeManagedMarker(
      scenario.replacementLine,
      first.plusDays(1),
      ManagedDoneObjectDisposition.CURRENT,
    )
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(1), withMetadata = false)
    assertThat(scenario.sync(done))
      .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
    scenario.assertNotPublished(done)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (first to first.plusDays(2)),
        scenario.replacementAlias to (first to first.plusDays(1)),
        scenario.secondReplacementAlias to (first to first.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync zero only first native trigger does not complete with an unsynchronized peer`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val date = scenario.cutoverDate.minusDays(30)
      scenario.writeManagedMarker(
        scenario.replacementLine,
        date,
        ManagedDoneObjectDisposition.CURRENT,
      )
      val done = scenario.writeDate(scenario.replacementLine, date, withMetadata = false)
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertNotPublished(done)
      scenario.assertPublications()
    }

  @Test
  fun `sync native zero trigger waits for authoritative finalizing same day peer`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, first.plusDays(1), alreadySynced = true)
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    scenario.writeManagedMarker(
      scenario.replacementLine,
      first.plusDays(1),
      ManagedDoneObjectDisposition.FINALIZING,
    )
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(1), withMetadata = false)
    assertThat(scenario.sync(done))
      .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
    scenario.assertNotPublished(done)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (first to first.plusDays(2)),
        scenario.replacementAlias to (first to first.plusDays(1)),
        scenario.secondReplacementAlias to (first to first.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync native alias ignores authoritative obsolete zero boundary marker`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, first, alreadySynced = true)
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    scenario.writeManagedMarker(
      scenario.replacementLine,
      first.plusDays(1),
      ManagedDoneObjectDisposition.OBSOLETE,
    )
    val done = scenario.writeDate(scenario.historicalLine, first.plusDays(1))
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (first to first.plusDays(2)),
        scenario.replacementAlias to (first to first.plusDays(1)),
        scenario.secondReplacementAlias to (first to first.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync withdraws invalid previous native alias coverage across a missing interior day`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val first = scenario.cutoverDate.minusDays(30)
      for (offset in 0L..2L) {
        scenario.writeDate(scenario.historicalLine, first.plusDays(offset), alreadySynced = true)
      }
      scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
      scenario.seedAvailability(scenario.replacementAlias, first to first.plusDays(3))
      scenario.seedAvailability(scenario.secondReplacementAlias, first to first.plusDays(3))
      val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
      assertThat(scenario.sync(done))
        .isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED_OTHER_IDENTITIES)
      scenario.assertLastPublication(mapOf(scenario.visibleLine to (first to first.plusDays(3))))
    }

  @Test
  fun `replay records partial peer publication while native trigger stays blocked`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val first = scenario.cutoverDate.minusDays(30)
    for (offset in 0L..2L) {
      scenario.writeDate(scenario.historicalLine, first.plusDays(offset), alreadySynced = true)
    }
    scenario.writeDate(scenario.replacementLine, first, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, first.plusDays(2))
    val result = scenario.replay(done)
    assertThat(result.published).isEqualTo(1)
    assertThat(result.partiallyPublished).isEqualTo(1)
    assertThat(result.blockedByGaps).isEqualTo(1)
    assertThat(result.errors).isEmpty()
    scenario.assertNotPublished(done)
    scenario.assertLastPublication(mapOf(scenario.visibleLine to (first to first.plusDays(3))))
  }

  @Test
  fun `sync keeps replacement hidden after cutover configuration is removed`() = runBlocking {
    val scenario =
      CutoverAvailabilityScenario(
        mapReplacementLine = true,
        cutoverEnabled = false,
        hiddenReplacement = true,
      )
    val date = scenario.cutoverDate.minusDays(30)
    scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, date)
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.historicalLine to (date to date.plusDays(1)),
        scenario.replacementAlias to (date to date.plusDays(1)),
        scenario.secondReplacementAlias to (date to date.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync removes retired aliases and hidden native identity without a cutover`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(cutoverEnabled = false, hiddenReplacement = true)
    val date = scenario.cutoverDate.minusDays(30)
    scenario.seedAvailability(scenario.replacementLine, date to date.plusDays(1))
    scenario.seedAvailability(scenario.replacementAlias, date to date.plusDays(1))
    scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, date)
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(mapOf(scenario.historicalLine to (date to date.plusDays(1))))
  }

  @Test
  fun `sync completes hidden source with no public destinations`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(cutoverEnabled = false, hiddenReplacement = true)
    val date = scenario.cutoverDate.minusDays(30)
    val done = scenario.writeDate(scenario.replacementLine, date)
    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.NO_WORK)
    scenario.assertPublications()
    scenario.assertCompleted(done)
  }

  @Test
  fun `sync zero output hidden source retracts illegal native availability after alias retirement`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(cutoverEnabled = false, hiddenReplacement = true)
      val date = scenario.cutoverDate.minusDays(30)
      scenario.seedAvailability(scenario.replacementLine, date to date.plusDays(1))
      val done = scenario.writeDate(scenario.replacementLine, date, withMetadata = false)
      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertLastPublication(emptyMap())
      scenario.assertCompleted(done)
    }

  @Test
  fun `constructor rejects malformed configured ModelLine references before publication`() {
    val storage = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
    val invalid = "modelLines/bad"
    fun construct(aliases: Map<String, List<String>>, sourceKeys: Set<String> = emptySet()) =
      DataAvailabilitySync(
        edpImpressionPath = "edp/test",
        storageClient = storage,
        dataProvidersStub = dataProvidersStub,
        impressionMetadataServiceStub = impressionMetadataStub,
        dataProviderName = "dataProviders/dataProvider123",
        throttler = RecordingThrottler(),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = aliases,
        errorIfGapsExist = false,
        publishEventGroupActivities = null,
        modelLineDataSources =
          sourceKeys.associateWith { DataAvailabilitySync.ModelLineDataSource(storage, "edp/test") },
      )
    val errors =
      listOf(
        assertFailsWith<IllegalArgumentException> {
          construct(mapOf(invalid to listOf(MODEL_LINE)))
        },
        assertFailsWith<IllegalArgumentException> {
          construct(mapOf(MODEL_LINE to listOf(invalid)))
        },
        assertFailsWith<IllegalArgumentException> { construct(emptyMap(), setOf(invalid)) },
      )
    for (error in errors) {
      assertThat(error).hasMessageThat().contains("Invalid ModelLine resource name")
      assertThat(error).hasMessageThat().contains(invalid)
    }
    verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    verifyBlocking(impressionMetadataServiceMock, never()) { batchCreateImpressionMetadata(any()) }
  }

  @Test
  fun `sync rejects contributor alias ownership collision at construction`() {
    val error =
      assertFailsWith<IllegalArgumentException> {
        CutoverAvailabilityScenario(mapReplacementLine = true, collideAliases = true)
      }
    assertThat(error).hasMessageThat().contains("Duplicate external")
  }

  @Test
  fun `sync rejects replacement self alias at construction`() {
    val error =
      assertFailsWith<IllegalArgumentException> { CutoverAvailabilityScenario(selfAlias = true) }
    assertThat(error).hasMessageThat().contains("must not expose")
  }

  @Test
  fun `sync rejects replacement aliases containing the cutover visible line`() {
    val exception =
      assertFailsWith<IllegalArgumentException> {
        CutoverAvailabilityScenario(
          mapReplacementLine = true,
          visibleIsHistorical = true,
          mapReplacementToVisible = true,
        )
      }

    assertThat(exception).hasMessageThat().contains("both model_line_map and model_line_cutovers")
  }

  @Test
  fun `sync cutover publishes replacement aliases with their own bounds`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val start = scenario.cutoverDate.minusDays(1)
    scenario.writeDate(scenario.historicalLine, start, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, scenario.cutoverDate, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (start to scenario.cutoverDate.plusDays(1)),
        scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
        scenario.secondReplacementAlias to
          (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
      )
    )
    scenario.assertRegisteredModelLines(scenario.historicalLine, scenario.replacementLine)
  }

  @Test
  fun `sync cutover preserves replacement aliases when historical is the visible line`() =
    runBlocking {
      val scenario =
        CutoverAvailabilityScenario(mapReplacementLine = true, visibleIsHistorical = true)
      val start = scenario.cutoverDate.minusDays(1)
      scenario.writeDate(scenario.historicalLine, start, alreadySynced = true)
      scenario.writeDate(scenario.historicalLine, scenario.cutoverDate, alreadySynced = true)
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (start to scenario.cutoverDate.plusDays(1)),
          scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
          scenario.secondReplacementAlias to
            (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
        )
      )
    }

  @Test
  fun `sync cutover publishes historical alias and hides unmapped replacement`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapHistoricalLine = true)
    val start = scenario.cutoverDate.minusDays(1)
    scenario.writeDate(scenario.historicalLine, start, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, scenario.cutoverDate, alreadySynced = true)
    val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (start to scenario.cutoverDate.plusDays(1)),
        scenario.historicalAlias to (start to scenario.cutoverDate.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync cutover publishes native aliases before historical metadata arrives`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val date = scenario.cutoverDate
    val replacementDone = scenario.writeDate(scenario.replacementLine, date)

    assertThat(scenario.sync(replacementDone))
      .isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.replacementAlias to (date to date.plusDays(1)),
        scenario.secondReplacementAlias to (date to date.plusDays(1)),
      )
    )
    scenario.assertRegisteredModelLines(scenario.replacementLine)

    val historicalDone = scenario.writeDate(scenario.historicalLine, date)
    assertThat(scenario.sync(historicalDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (date to date.plusDays(1)),
        scenario.replacementAlias to (date to date.plusDays(1)),
        scenario.secondReplacementAlias to (date to date.plusDays(1)),
      ),
      publicationCount = 2,
    )
  }

  @Test
  fun `sync cutover blocks replacement aliases until replacement metadata arrives`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val date = scenario.cutoverDate
    val historicalDone = scenario.writeDate(scenario.historicalLine, date)

    assertThat(scenario.sync(historicalDone)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    scenario.assertPublications()

    val replacementDone = scenario.writeDate(scenario.replacementLine, date)
    assertThat(scenario.sync(replacementDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (date to date.plusDays(1)),
        scenario.replacementAlias to (date to date.plusDays(1)),
        scenario.secondReplacementAlias to (date to date.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync cutover permits native aliases with unfinalized historical metadata`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    scenario.writeDate(
      scenario.historicalLine,
      scenario.cutoverDate,
      alreadySynced = true,
      writeDone = false,
    )
    val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)

    assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PARTIALLY_PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
        scenario.secondReplacementAlias to
          (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
      )
    )
  }

  @Test
  fun `sync cutover blocks replacement aliases with unfinalized replacement metadata`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      scenario.writeDate(
        scenario.replacementLine,
        scenario.cutoverDate,
        alreadySynced = true,
        writeDone = false,
      )
      val done = scenario.writeDate(scenario.historicalLine, scenario.cutoverDate)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      scenario.assertPublications()
    }

  @Test
  fun `sync cutover advances replacement aliases after the required legacy overlap`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val start = scenario.cutoverDate.minusDays(1)
      for (date in
        generateSequence(start) { it.plusDays(1) }
          .takeWhile { it <= scenario.cutoverDate.plusDays(2) }) {
        scenario.writeDate(scenario.historicalLine, date, alreadySynced = true)
      }
      for (date in
        generateSequence(scenario.cutoverDate) { it.plusDays(1) }
          .takeWhile { it < scenario.cutoverDate.plusDays(4) }) {
        scenario.writeDate(scenario.replacementLine, date, alreadySynced = true)
      }
      val done = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate.plusDays(4))
      val end = scenario.cutoverDate.plusDays(5)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertLastPublication(
        mapOf(
          scenario.visibleLine to (start to end),
          scenario.replacementAlias to (scenario.cutoverDate to end),
          scenario.secondReplacementAlias to (scenario.cutoverDate to end),
        )
      )
    }

  @Test
  fun `sync cutover preserves replacement aliases on historical replay`() = runBlocking {
    val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
    val start = scenario.cutoverDate.minusDays(1)
    val historicalDone = scenario.writeDate(scenario.historicalLine, start, alreadySynced = true)
    scenario.writeDate(scenario.historicalLine, scenario.cutoverDate, alreadySynced = true)
    val replacementDone = scenario.writeDate(scenario.replacementLine, scenario.cutoverDate)
    assertThat(scenario.sync(replacementDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)

    assertThat(scenario.sync(historicalDone)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    scenario.assertLastPublication(
      mapOf(
        scenario.visibleLine to (start to scenario.cutoverDate.plusDays(1)),
        scenario.replacementAlias to (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
        scenario.secondReplacementAlias to
          (scenario.cutoverDate to scenario.cutoverDate.plusDays(1)),
      ),
      publicationCount = 2,
    )
  }

  @Test
  fun `sync cutover does not publish replacement aliases without replacement bounds`() =
    runBlocking {
      val scenario = CutoverAvailabilityScenario(mapReplacementLine = true)
      val date = scenario.cutoverDate.minusDays(1)
      val done = scenario.writeDate(scenario.historicalLine, date)

      assertThat(scenario.sync(done)).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      scenario.assertPublications(date to scenario.cutoverDate)
    }

  private inner class CutoverAvailabilityScenario(
    val cutoverDate: LocalDate = LocalDate.of(2050, 12, 5),
    errorIfGapsExist: Boolean = false,
    mapOrdinaryLine: Boolean = false,
    mapReplacementLine: Boolean = false,
    mapHistoricalLine: Boolean = false,
    visibleIsHistorical: Boolean = false,
    mapReplacementToVisible: Boolean = false,
    cutoverEnabled: Boolean = true,
    hiddenReplacement: Boolean = false,
    collideAliases: Boolean = false,
    selfAlias: Boolean = false,
  ) {
    val historicalLine = "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
    val replacementLine = "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
    val visibleLine =
      if (visibleIsHistorical) historicalLine
      else "modelProviders/provider1/modelSuites/suite1/modelLines/visible"
    val ordinaryLine = "modelProviders/provider1/modelSuites/suite1/modelLines/ordinary"
    val ordinaryAlias = "modelProviders/provider1/modelSuites/suite1/modelLines/ordinary-alias"
    val replacementAlias = "modelProviders/provider1/modelSuites/suite1/modelLines/dev"
    val secondReplacementAlias = "modelProviders/provider1/modelSuites/suite1/modelLines/dev-2"
    val historicalAlias = "modelProviders/provider1/modelSuites/suite1/modelLines/historical-alias"
    private val path = "edp/cutover"
    private val storage =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    private val registered = mutableMapOf<String, ImpressionMetadata>()
    private val managedDispositions = mutableMapOf<String, ManagedDoneObjectDisposition>()
    private val synchronizer: DataAvailabilitySync

    init {
      wheneverBlocking { impressionMetadataServiceMock.listImpressionMetadata(any()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          listImpressionMetadataResponse {
            impressionMetadata += request.filter.blobUrisList.mapNotNull(registered::get)
          }
        }
      wheneverBlocking { impressionMetadataServiceMock.batchCreateImpressionMetadata(any()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<BatchCreateImpressionMetadataRequest>(0)
          batchCreateImpressionMetadataResponse {
            impressionMetadata +=
              request.requestsList.map { create ->
                create.impressionMetadata
                  .copy {
                    name =
                      "dataProviders/dataProvider123/impressionMetadata/metadata-${registered.size}"
                    state = ImpressionMetadata.State.ACTIVE
                  }
                  .also { registered[it.blobUri] = it }
              }
          }
        }
      wheneverBlocking { impressionMetadataServiceMock.batchUpdateImpressionMetadata(any()) }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<BatchUpdateImpressionMetadataRequest>(0)
          batchUpdateImpressionMetadataResponse {
            impressionMetadata +=
              request.requestsList.map { update ->
                update.impressionMetadata.also { registered[it.blobUri] = it }
              }
          }
        }
      wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
        .thenAnswer {
          computeModelLineBoundsResponse {
            for ((line, metadata) in registered.values.groupBy { it.modelLine }) {
              modelLineBounds += modelLineBoundMapEntry {
                key = line
                value = interval {
                  startTime = metadata.minBy { it.interval.startTime.seconds }.interval.startTime
                  endTime = metadata.maxBy { it.interval.endTime.seconds }.interval.endTime
                }
              }
            }
          }
        }
      synchronizer =
        DataAvailabilitySync(
          path,
          storage,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          RecordingThrottler(),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap =
            buildMap {
              if (mapOrdinaryLine) put(ordinaryLine, listOf(ordinaryAlias))
              if (mapReplacementLine) {
                put(replacementLine, listOf(replacementAlias, secondReplacementAlias))
              }
              if (mapHistoricalLine) put(historicalLine, listOf(historicalAlias))
              if (collideAliases) put(historicalLine, listOf(replacementAlias))
              if (selfAlias) put(replacementLine, listOf(replacementLine))
              if (mapReplacementToVisible) {
                put(replacementLine, listOf(replacementAlias, secondReplacementAlias, visibleLine))
              }
            },
          errorIfGapsExist = errorIfGapsExist,
          hiddenModelLines = if (hiddenReplacement) setOf(replacementLine) else emptySet(),
          modelLineCutovers =
            if (!cutoverEnabled) emptyList()
            else
              listOf(
                ModelLineCutover(
                  visibleLine,
                  historicalLine,
                  replacementLine,
                  cutoverDate,
                  cutoverDate.plusDays(2),
                  Duration.ofDays(2),
                )
              ),
          modelLineDataSources =
            mapOf(
              historicalLine to DataAvailabilitySync.ModelLineDataSource(storage, path),
              replacementLine to DataAvailabilitySync.ModelLineDataSource(storage, path),
            ),
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, key ->
              managedDispositions[key] ?: ManagedDoneObjectDisposition.CURRENT
            }
          },
          publishEventGroupActivities = null,
        )
    }

    suspend fun writeDate(
      modelLine: String,
      date: LocalDate,
      withMetadata: Boolean = true,
      alreadySynced: Boolean = false,
      writeDone: Boolean = true,
      markerSynced: Boolean = alreadySynced,
      withUnpairedData: Boolean = false,
    ): String {
      val prefix = "$path/model-line/${modelLine.substringAfterLast('/')}/$date"
      val doneKey = "$prefix/done"
      if (withUnpairedData) {
        storage.writeBlob("$prefix/unpaired-impressions", ByteString.copyFromUtf8("impressions"))
      }
      if (withMetadata) {
        val details = blobDetails {
          blobUri = "$bucket/$prefix/impressions"
          this.modelLine = modelLine
          eventGroupReferenceId = "campaign-1"
          interval = interval {
            startTime = date.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
            endTime = date.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
          }
        }
        storage.writeBlob("$prefix/impressions", ByteString.copyFromUtf8("impressions"))
        storage.writeBlob("$prefix/metadata.binpb", details.toByteString())
        if (alreadySynced) {
          val metadata = impressionMetadata {
            name = "dataProviders/dataProvider123/impressionMetadata/metadata-${registered.size}"
            blobUri = "$bucket/$prefix/metadata.binpb"
            this.modelLine = modelLine
            interval = details.interval
            eventGroupReferenceId = details.eventGroupReferenceId
            state = ImpressionMetadata.State.ACTIVE
          }
          registered[metadata.blobUri] = metadata
        }
      }
      if (writeDone) {
        storage.writeBlob(doneKey, ByteString.EMPTY)
        if (markerSynced) {
          storage.mergeBlobMetadata(
            doneKey,
            mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
          )
        }
      }
      return "$bucket/$doneKey"
    }

    suspend fun writeManagedMarker(
      modelLine: String,
      date: LocalDate,
      disposition: ManagedDoneObjectDisposition,
    ) {
      val prefix = "$path/model-line/" + modelLine.substringAfterLast('/') + "/$date"
      val key = prefix + "/done-" + "a".repeat(64)
      storage.writeBlob(key, ByteString.EMPTY)
      managedDispositions[key] = disposition
    }

    suspend fun replay(done: String): DataAvailabilitySyncReplay.Result =
      DataAvailabilitySyncReplay(
          storageClient = storage,
          storageRootUri = BlobUri(scheme = "file", bucket = "", key = "my-bucket"),
          selection = DataAvailabilitySyncReplay.Selection.DoneBlobUris(setOf(done)),
          sync = { synchronizer.sync(it) },
        )
        .replay()

    suspend fun sync(done: String): DataAvailabilitySync.Outcome = synchronizer.sync(done)

    suspend fun writeEmptyVidLabelerDate(date: LocalDate): String {
      val done =
        LabeledImpressionsBlobKeys.forDoneUri(
          "$bucket/$path",
          RAW_IMPRESSION_UPLOAD,
          ordinaryLine,
          date,
        )
      storage.writeBlob(done.removePrefix("$bucket/"), ByteString.EMPTY)
      return done
    }

    suspend fun syncEmptyVidLabelerOutput(
      done: String,
      date: LocalDate,
    ): DataAvailabilitySync.Outcome =
      synchronizer.sync(
        done,
        TestDataAvailabilitySyncLease.NAME,
        DONE_BLOB_GENERATION,
        discoveryMode =
          DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
            RAW_IMPRESSION_UPLOAD,
            listOf("$bucket/raw-impressions/input.parquet"),
            ordinaryLine,
            date,
          ),
        ensureLeaseActive = {},
      )

    suspend fun assertNotPublished(done: String) {
      val blob = checkNotNull(storage.getBlob(done.removePrefix("$bucket/")))
      assertThat(DataAvailabilityBlobs.isDataAvailabilityPublished(blob)).isFalse()
    }

    suspend fun assertCompleted(done: String) {
      val blob = checkNotNull(storage.getBlob(done.removePrefix("$bucket/")))
      assertThat(DataAvailabilityBlobs.isDataAvailabilityPublished(blob)).isTrue()
    }

    suspend fun assertPublicationStatus(vararg publishedSources: String) {
      for (source in listOf(historicalLine, replacementLine)) {
        val publishedAt =
          DataAvailabilityPublicationStatus.read(
            storage,
            path,
            "dataProviders/dataProvider123",
            source,
          )
        if (source in publishedSources) assertThat(publishedAt).isNotNull()
        else assertThat(publishedAt).isNull()
      }
    }

    fun seedAvailability(modelLine: String, dates: Pair<LocalDate, LocalDate>) {
      currentAvailability += dataAvailabilityMapEntry {
        key = modelLine
        value = interval {
          startTime = dates.first.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
          endTime = dates.second.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime()
        }
      }
    }

    fun assertRegisteredModelLines(vararg modelLines: String) {
      assertThat(registered.values.map { it.modelLine }.toSet())
        .containsExactlyElementsIn(modelLines.toList())
    }

    fun assertLastPublication(
      expected: Map<String, Pair<LocalDate, LocalDate>>,
      publicationCount: Int = 1,
    ) {
      val publications = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
      verifyBlocking(dataProvidersServiceMock, times(publicationCount)) {
        replaceDataAvailabilityIntervals(publications.capture())
      }
      val actual =
        publications.lastValue.dataAvailabilityIntervalsList.associate { it.key to it.value }
      assertThat(actual.keys).containsExactlyElementsIn(expected.keys)
      for ((modelLine, dates) in expected) {
        assertThat(actual.getValue(modelLine).startTime)
          .isEqualTo(dates.first.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime())
        assertThat(actual.getValue(modelLine).endTime)
          .isEqualTo(dates.second.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime())
      }
    }

    fun assertPublications(
      vararg expectedDates: Pair<LocalDate, LocalDate>,
      modelLine: String = visibleLine,
    ) {
      if (expectedDates.isEmpty()) {
        verifyBlocking(dataProvidersServiceMock, never()) {
          replaceDataAvailabilityIntervals(any())
        }
        return
      }
      val publications = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
      verifyBlocking(dataProvidersServiceMock, times(expectedDates.size)) {
        replaceDataAvailabilityIntervals(publications.capture())
      }
      for ((request, expected) in publications.allValues.zip(expectedDates)) {
        assertThat(request.dataAvailabilityIntervalsList.map { it.key }).containsExactly(modelLine)
        val actual = request.dataAvailabilityIntervalsList.single().value
        assertThat(actual.startTime)
          .isEqualTo(expected.first.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime())
        assertThat(actual.endTime)
          .isEqualTo(expected.second.atStartOfDay(ZoneOffset.UTC).toInstant().toProtoTime())
      }
    }
  }

  @Test
  fun `sync blocks cutover when historical contributor misses cutover date`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
    val edpPath = "edp/edpa_edp"
    val historicalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
    val replacementModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
    val cutoverDate = LocalDate.of(2026, 10, 1)
    val boundary = cutoverDate.atStartOfDay(ZoneOffset.UTC).toInstant()

    for (date in listOf("2026-10-02", "2026-10-03")) {
      val prefix = "$edpPath/model-line/historical/$date"
      storageClient.writeBlob("$prefix/data_campaign_1", ByteString.copyFromUtf8("data"))
      storageClient.writeBlob("$prefix/done", ByteString.copyFromUtf8("done"))
    }
    for (date in listOf("2026-10-01", "2026-10-02", "2026-10-03")) {
      val prefix = "$edpPath/model-line/replacement/$date"
      storageClient.writeBlob("$prefix/data_campaign_1", ByteString.copyFromUtf8("data"))
      storageClient.writeBlob("$prefix/done", ByteString.copyFromUtf8("done"))
    }
    seedBlobDetailsWithModelLine(
      storageClient,
      folderPrefix,
      listOf(boundary.epochSecond to boundary.plusSeconds(86400).epochSecond),
      replacementModelLine,
      gapCheckDate = "2026-10-01",
    )
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenReturn(
        computeModelLineBoundsResponse {
          modelLineBounds += modelLineBoundMapEntry {
            key = historicalModelLine
            value = interval {
              startTime = boundary.minusSeconds(86400).toProtoTime()
              endTime = boundary.plusSeconds(3 * 86400).toProtoTime()
            }
          }
          modelLineBounds += modelLineBoundMapEntry {
            key = replacementModelLine
            value = interval {
              startTime = boundary.toProtoTime()
              endTime = boundary.plusSeconds(3 * 86400).toProtoTime()
            }
          }
        }
      )
    val cutover =
      ModelLineCutover(
        externalModelLine = historicalModelLine,
        historicalModelLine = historicalModelLine,
        replacementModelLine = replacementModelLine,
        cutoverDate = cutoverDate,
        legacyRequiredThroughDate = LocalDate.of(2026, 12, 31),
        maximumReportDuration = Duration.ofDays(90),
      )
    storageClient.markExistingDoneBlobsSynced()
    val dataAvailabilitySync =
      DataAvailabilitySync(
        edpPath,
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = false,
        modelLineCutovers = listOf(cutover),
        modelLineDataSources =
          mapOf(
            historicalModelLine to DataAvailabilitySync.ModelLineDataSource(storageClient, edpPath),
            replacementModelLine to DataAvailabilitySync.ModelLineDataSource(storageClient, edpPath),
          ),
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
      )

    val outcome = dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync advances from replacement alone after legacy required date`() = runBlocking {
    val historicalStorageClient =
      FakeBlobMetadataStorageClient(
        FileSystemStorageClient(File(tempFolder.root, "historical-source").also(File::mkdirs))
      )
    val replacementStorageClient =
      FakeBlobMetadataStorageClient(
        FileSystemStorageClient(File(tempFolder.root, "replacement-source").also(File::mkdirs))
      )
    val edpPath = "edp/edpa_edp"
    val historicalPath = "edp/historical"
    val replacementPath = "edp/replacement"
    val externalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/external"
    val historicalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
    val replacementModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
    val cutoverDate = LocalDate.of(2026, 10, 1)
    val boundary = cutoverDate.atStartOfDay(ZoneOffset.UTC).toInstant()

    // A historical gap after the required-through date must not block replacement advancement.
    for (date in listOf("2026-09-30", "2026-10-01", "2026-10-02", "2026-10-03", "2026-10-05")) {
      val prefix = "$historicalPath/model-line/historical/$date"
      historicalStorageClient.writeBlob("$prefix/data_campaign_1", ByteString.copyFromUtf8("data"))
      historicalStorageClient.writeBlob("$prefix/done", ByteString.copyFromUtf8("done"))
    }
    // A replacement gap before cutover is outside its required window.
    for (date in
      listOf(
        "2026-09-28",
        "2026-09-30",
        "2026-10-01",
        "2026-10-02",
        "2026-10-03",
        "2026-10-04",
        "2026-10-05",
      )) {
      val prefix = "$replacementPath/model-line/replacement/$date"
      replacementStorageClient.writeBlob("$prefix/data_campaign_1", ByteString.copyFromUtf8("data"))
      replacementStorageClient.writeBlob("$prefix/done", ByteString.copyFromUtf8("done"))
    }
    // A trailing, unfinalized folder extends neither contributor's required range.
    replacementStorageClient.writeBlob(
      "$replacementPath/model-line/replacement/2026-10-06/data_campaign_1",
      ByteString.copyFromUtf8("data"),
    )
    seedBlobDetailsWithModelLine(
      replacementStorageClient,
      folderPrefix,
      listOf(boundary.epochSecond to boundary.plusSeconds(86400).epochSecond),
      replacementModelLine,
      gapCheckDate = "2026-10-01",
    )
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenReturn(
        computeModelLineBoundsResponse {
          modelLineBounds += modelLineBoundMapEntry {
            key = historicalModelLine
            value = interval {
              startTime = boundary.minusSeconds(86400).toProtoTime()
              endTime = boundary.plusSeconds(3 * 86400).toProtoTime()
            }
          }
          modelLineBounds += modelLineBoundMapEntry {
            key = replacementModelLine
            value = interval {
              startTime = boundary.toProtoTime()
              endTime = boundary.plusSeconds(5 * 86400).toProtoTime()
            }
          }
        }
      )
    historicalStorageClient.markExistingDoneBlobsSynced()
    replacementStorageClient.markExistingDoneBlobsSynced()
    val dataAvailabilitySync =
      DataAvailabilitySync(
        edpPath,
        replacementStorageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        modelLineCutovers =
          listOf(
            ModelLineCutover(
              externalModelLine,
              historicalModelLine,
              replacementModelLine,
              cutoverDate,
              LocalDate.of(2026, 10, 3),
              Duration.ofDays(2),
            )
          ),
        modelLineDataSources =
          mapOf(
            historicalModelLine to
              DataAvailabilitySync.ModelLineDataSource(historicalStorageClient, historicalPath),
            replacementModelLine to
              DataAvailabilitySync.ModelLineDataSource(replacementStorageClient, replacementPath),
          ),
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        clock = Clock.fixed(boundary, ZoneOffset.UTC),
      )

    val outcome = dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    assertThat(
        DataAvailabilityPublicationStatus.read(
          historicalStorageClient,
          historicalPath,
          "dataProviders/dataProvider123",
          historicalModelLine,
        )
      )
      .isEqualTo(boundary)
    assertThat(
        DataAvailabilityPublicationStatus.read(
          replacementStorageClient,
          replacementPath,
          "dataProviders/dataProvider123",
          replacementModelLine,
        )
      )
      .isEqualTo(boundary)
    assertThat(
        DataAvailabilityPublicationStatus.read(
          replacementStorageClient,
          edpPath,
          "dataProviders/dataProvider123",
          historicalModelLine,
        )
      )
      .isNull()
    val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
    verifyBlocking(dataProvidersServiceMock) {
      replaceDataAvailabilityIntervals(requestCaptor.capture())
    }
    val externalAvailability =
      requestCaptor.firstValue.dataAvailabilityIntervalsList.single { it.key == externalModelLine }
    assertThat(requestCaptor.firstValue.dataAvailabilityIntervalsList.map { it.key })
      .containsExactly(externalModelLine)
    assertThat(externalAvailability.value.endTime)
      .isEqualTo(boundary.plusSeconds(5 * 86400).toProtoTime())
  }

  @Test
  fun `sync includes finalized zero-impression cutover date in visible availability`() =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val edpPath = "edp/edpa_edp"
      val historicalPath = "edp/historical"
      val replacementPath = "edp/replacement"
      val externalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/external"
      val historicalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
      val replacementModelLine =
        "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
      val cutoverDate = LocalDate.of(2026, 10, 1)
      val boundary = cutoverDate.atStartOfDay(ZoneOffset.UTC).toInstant()

      for (date in listOf("2026-09-30", "2026-10-01", "2026-10-02")) {
        storageClient.writeBlob(
          "$historicalPath/model-line/historical/$date/done",
          ByteString.copyFromUtf8("done"),
        )
      }
      for (date in listOf("2026-10-01", "2026-10-02", "2026-10-03")) {
        storageClient.writeBlob(
          "$replacementPath/model-line/replacement/$date/done",
          ByteString.copyFromUtf8("done"),
        )
      }
      seedBlobDetailsWithModelLine(
        storageClient,
        folderPrefix,
        listOf(
          boundary.plusSeconds(86400).epochSecond to boundary.plusSeconds(2 * 86400).epochSecond
        ),
        replacementModelLine,
        gapCheckDate = "2026-10-02",
      )
      wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
        .thenReturn(
          computeModelLineBoundsResponse {
            modelLineBounds += modelLineBoundMapEntry {
              key = historicalModelLine
              value = interval {
                startTime = boundary.minusSeconds(86400).toProtoTime()
                endTime = boundary.plusSeconds(2 * 86400).toProtoTime()
              }
            }
            modelLineBounds += modelLineBoundMapEntry {
              key = replacementModelLine
              value = interval {
                startTime = boundary.plusSeconds(86400).toProtoTime()
                endTime = boundary.plusSeconds(2 * 86400).toProtoTime()
              }
            }
          }
        )
      storageClient.markExistingDoneBlobsSynced()
      val dataAvailabilitySync =
        DataAvailabilitySync(
          edpPath,
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          modelLineCutovers =
            listOf(
              ModelLineCutover(
                externalModelLine,
                historicalModelLine,
                replacementModelLine,
                cutoverDate,
                LocalDate.of(2026, 10, 2),
                Duration.ofDays(1),
              )
            ),
          modelLineDataSources =
            mapOf(
              historicalModelLine to
                DataAvailabilitySync.ModelLineDataSource(storageClient, historicalPath),
              replacementModelLine to
                DataAvailabilitySync.ModelLineDataSource(storageClient, replacementPath),
            ),
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
        )

      val outcome = dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
      verifyBlocking(dataProvidersServiceMock) {
        replaceDataAvailabilityIntervals(requestCaptor.capture())
      }
      val availability = requestCaptor.firstValue.dataAvailabilityIntervalsList.single()
      assertThat(availability.key).isEqualTo(externalModelLine)
      assertThat(availability.value.startTime).isEqualTo(boundary.minusSeconds(86400).toProtoTime())
      assertThat(availability.value.endTime)
        .isEqualTo(boundary.plusSeconds(3 * 86400).toProtoTime())
    }

  @Test
  fun `sync publishes cutover availability for an empty finalized trigger`() = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val edpPath = "edp/edpa_edp"
    val historicalPath = "edp/historical"
    val replacementPath = "edp/replacement"
    val externalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/external"
    val historicalModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/historical"
    val replacementModelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/replacement"
    val cutoverDate = LocalDate.of(2026, 10, 1)
    val boundary = cutoverDate.atStartOfDay(ZoneOffset.UTC).toInstant()

    storageClient.writeBlob("${folderPrefix}done", ByteString.EMPTY)
    for (date in listOf("2026-09-30", "2026-10-01")) {
      storageClient.writeBlob(
        "$historicalPath/model-line/historical/$date/done",
        ByteString.copyFromUtf8("done"),
      )
    }
    storageClient.writeBlob(
      "$replacementPath/model-line/replacement/2026-10-01/done",
      ByteString.copyFromUtf8("done"),
    )
    wheneverBlocking { impressionMetadataServiceMock.computeModelLineBounds(any()) }
      .thenReturn(computeModelLineBoundsResponse {})
    storageClient.markExistingDoneBlobsSynced()
    val dataAvailabilitySync =
      DataAvailabilitySync(
        edpPath,
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        modelLineCutovers =
          listOf(
            ModelLineCutover(
              externalModelLine,
              historicalModelLine,
              replacementModelLine,
              cutoverDate,
              LocalDate.of(2026, 10, 2),
              Duration.ofDays(1),
            )
          ),
        modelLineDataSources =
          mapOf(
            historicalModelLine to
              DataAvailabilitySync.ModelLineDataSource(storageClient, historicalPath),
            replacementModelLine to
              DataAvailabilitySync.ModelLineDataSource(storageClient, replacementPath),
          ),
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
      )

    val outcome = dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
    val requestCaptor = argumentCaptor<ReplaceDataAvailabilityIntervalsRequest>()
    verifyBlocking(dataProvidersServiceMock) {
      replaceDataAvailabilityIntervals(requestCaptor.capture())
    }
    val availability = requestCaptor.firstValue.dataAvailabilityIntervalsList.single()
    assertThat(availability.key).isEqualTo(externalModelLine)
    assertThat(availability.value.startTime).isEqualTo(boundary.minusSeconds(86400).toProtoTime())
    assertThat(availability.value.endTime).isEqualTo(boundary.plusSeconds(86400).toProtoTime())
  }

  @Test
  fun `sync skips replaceDataAvailabilityIntervals when date gaps are detected`(): Unit =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      // Set up done blobs at model-line paths with a gap (missing 2026-03-14)
      val modelLineId = "modelLine1"
      val edpPath = "edp/edpa_edp"
      for (date in listOf("2026-03-13", "2026-03-15")) {
        val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
        File(tempFolder.root, dataPath).parentFile.mkdirs()
        storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
        val donePath = "$edpPath/model-line/$modelLineId/$date/done"
        storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
      }

      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val dataAvailabilitySync =
        DataAvailabilitySync(
          edpPath,
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf(edpPath),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      // Impression metadata should still be saved
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(any())
      }

      // Model line bounds should still be computed
      verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }

      // replaceDataAvailabilityIntervals should NOT be called due to gaps
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
      val gapDecision =
        logRecords.single { it.message.startsWith("event=edpa.data_availability.gap_decision") }
      assertThat(gapDecision.message)
        .contains(
          "xmm.model_line.name=modelProviders/provider1/modelSuites/suite1/" +
            "modelLines/modelLine1"
        )
      assertThat(gapDecision.message).contains("xmm.lifecycle.stage=data_availability_publish")
      assertThat(gapDecision.message).contains("xmm.outcome=blocked")
      assertThat(
          storageClient.updateBlobMetadataCalls.any {
            it.metadata.containsKey(DataAvailabilityBlobs.PUBLISHED_SYNC_ID_KEY)
          }
        )
        .isFalse()
    }

  @Test
  fun `sync calls replaceDataAvailabilityIntervals when no date gaps exist`(): Unit = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    // Set up done blobs at model-line paths with no gaps
    val modelLineId = "modelLine1"
    val edpPath = "edp/edpa_edp"
    for (date in listOf("2026-03-13", "2026-03-14", "2026-03-15")) {
      val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
      File(tempFolder.root, dataPath).parentFile.mkdirs()
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
      val donePath = "$edpPath/model-line/$modelLineId/$date/done"
      storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
    }

    // Seed metadata in the sync trigger folder
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        edpPath,
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf(edpPath),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    // replaceDataAvailabilityIntervals should be called since no gaps
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    assertThat(
        logRecords.none { it.message.startsWith("event=edpa.data_availability.gap_decision") }
      )
      .isTrue()
  }

  /**
   * Writes a `done` blob (and, when [withData], a data file) under the model-line path so the gap
   * monitor sees [date] as either finalized (with a "done" blob) or unfinalized (data but no "done"
   * blob). [seedBlobDetails] always finalizes 2026-03-15 for modelLine1, so scenarios are built
   * around that fixed finalized date.
   */
  private suspend fun writeModelLineDate(
    storageClient: StorageClient,
    edpPath: String,
    date: String,
    finalized: Boolean,
    withData: Boolean = true,
  ) {
    val modelLineId = "modelLine1"
    if (withData) {
      val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
      File(tempFolder.root, dataPath).parentFile.mkdirs()
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    }
    if (finalized) {
      val donePath = "$edpPath/model-line/$modelLineId/$date/done"
      File(tempFolder.root, donePath).parentFile.mkdirs()
      storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
    }
  }

  private fun newGapTestSync(
    storageClient: BlobMetadataStorageClient,
    edpPath: String,
    metrics: DataAvailabilitySyncMetrics = DataAvailabilitySyncMetrics(),
    availabilityImpressionPaths: List<String> = listOf(edpPath),
  ) =
    DataAvailabilitySync(
      edpPath,
      storageClient,
      dataProvidersStub,
      impressionMetadataStub,
      "dataProviders/dataProvider123",
      MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
      impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
      modelLineMap = emptyMap(),
      errorIfGapsExist = true,
      managedDoneObjectResolver = {
        ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
      },
      publishEventGroupActivities = null,
      metrics = metrics,
      availabilityImpressionPaths = availabilityImpressionPaths,
    )

  @Test
  fun `internal synchronization accepts a missing date finalized under the external root`() =
    runBlocking {
      val storageClient = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
      val internalPath = "edp/internal"
      val externalPath = "edp/external"
      val selectedFolder = "$internalPath/model-line/modelLine1/2026-03-15/"
      seedBlobDetails(
        storageClient,
        selectedFolder,
        listOf(300L to 400L),
        edpImpressionPath = internalPath,
      )
      writeModelLineDate(storageClient, internalPath, "2026-03-13", finalized = true)
      writeModelLineDate(storageClient, externalPath, "2026-03-14", finalized = true)
      storageClient.writeBlob(
        "$externalPath/model-line/modelLine1/2026-03-14/metadata.binpb",
        externalBlobDetails("unused-external.recordio").toByteString(),
      )

      val outcome =
        multiRootGapSync(storageClient, internalPath, listOf(internalPath, externalPath))
          .sync("$bucket/" + selectedFolder + "done", DONE_BLOB_GENERATION)

      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      verifyBlocking(dataProvidersServiceMock) { replaceDataAvailabilityIntervals(any()) }
      val request = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchCreateImpressionMetadata(request.capture())
      }
      assertThat(request.firstValue.requestsList.single().impressionMetadata.blobUri)
        .isEqualTo("$bucket/" + selectedFolder + "metadata-0.binpb")
    }

  @Test
  fun `internal synchronization blocks an unfinalized date under the external root`() =
    runBlocking {
      val storageClient = FakeBlobMetadataStorageClient(FileSystemStorageClient(tempFolder.root))
      val internalPath = "edp/internal"
      val externalPath = "edp/external"
      val selectedFolder = "$internalPath/model-line/modelLine1/2026-03-15/"
      seedBlobDetails(
        storageClient,
        selectedFolder,
        listOf(300L to 400L),
        edpImpressionPath = internalPath,
      )
      writeModelLineDate(storageClient, internalPath, "2026-03-13", finalized = true)
      writeModelLineDate(storageClient, externalPath, "2026-03-14", finalized = false)

      val outcome =
        multiRootGapSync(storageClient, internalPath, listOf(internalPath, externalPath))
          .sync("$bucket/" + selectedFolder + "done", DONE_BLOB_GENERATION)

      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      verifyBlocking(dataProvidersServiceMock, never()) { replaceDataAvailabilityIntervals(any()) }
    }

  private fun multiRootGapSync(
    storageClient: BlobMetadataStorageClient,
    discoveryPath: String,
    paths: List<String>,
  ) =
    DataAvailabilitySync(
      edpImpressionPath = discoveryPath,
      storageClient = storageClient,
      dataProvidersStub = dataProvidersStub,
      impressionMetadataServiceStub = impressionMetadataStub,
      dataProviderName = "dataProviders/dataProvider123",
      throttler = MinimumIntervalThrottler(Clock.systemUTC(), Duration.ZERO),
      impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
      modelLineMap = emptyMap(),
      errorIfGapsExist = true,
      managedDoneObjectResolver = {
        ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
      },
      publishEventGroupActivities = null,
      availabilityImpressionPaths = paths,
    )

  @Test
  fun `sync blocks a missing date across both impression paths`(): Unit = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val externalPath = "edp/edpa_edp"
    val internalPath = "vid-labeled-impressions/edp/edpa_edp"
    writeModelLineDate(storageClient, internalPath, "2026-03-13", finalized = true)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val outcome =
      newGapTestSync(
          storageClient,
          externalPath,
          availabilityImpressionPaths = listOf(externalPath, internalPath),
        )
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync publishes when both impression paths together fill the date range`(): Unit =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val externalPath = "edp/edpa_edp"
      val internalPath = "vid-labeled-impressions/edp/edpa_edp"
      writeModelLineDate(storageClient, externalPath, "2026-03-13", finalized = true)
      writeModelLineDate(storageClient, internalPath, "2026-03-14", finalized = true)
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val outcome =
        newGapTestSync(
            storageClient,
            externalPath,
            availabilityImpressionPaths = listOf(externalPath, internalPath),
          )
          .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.PUBLISHED)
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync blocks an unfinalized date within the range of both impression paths`(): Unit =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val externalPath = "edp/edpa_edp"
      val internalPath = "vid-labeled-impressions/edp/edpa_edp"
      writeModelLineDate(storageClient, internalPath, "2026-03-13", finalized = true)
      writeModelLineDate(storageClient, internalPath, "2026-03-14", finalized = false)
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val outcome =
        newGapTestSync(
            storageClient,
            externalPath,
            availabilityImpressionPaths = listOf(externalPath, internalPath),
          )
          .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      assertThat(outcome).isEqualTo(DataAvailabilitySync.Outcome.BLOCKED_GAPS)
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync skips replaceDataAvailabilityIntervals when an in-range date has no done blob`(): Unit =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val edpPath = "edp/edpa_edp"

      // Finalized 03-13 and 03-15 (03-15 finalized by seedBlobDetails); 03-14 has data but no
      // "done" blob, so it is unfinalized *inside* the finalized range [03-13, 03-15].
      writeModelLineDate(storageClient, edpPath, "2026-03-13", finalized = true)
      writeModelLineDate(storageClient, edpPath, "2026-03-14", finalized = false)
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      newGapTestSync(storageClient, edpPath)
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      // No true gap exists, but the in-range unfinalized date blocks publishing.
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync calls replaceDataAvailabilityIntervals when an unfinalized date trails the range`():
    Unit = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val edpPath = "edp/edpa_edp"

    // Finalized range is [03-13, 03-15] (03-15 from seedBlobDetails). 03-16 has data but no "done"
    // blob, trailing *after* the finalized range, so it must not block publishing.
    writeModelLineDate(storageClient, edpPath, "2026-03-13", finalized = true)
    writeModelLineDate(storageClient, edpPath, "2026-03-14", finalized = true)
    writeModelLineDate(storageClient, edpPath, "2026-03-16", finalized = false)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val metricsEnv = createMetricsEnvironment()
    try {
      newGapTestSync(storageClient, edpPath, metricsEnv.metrics)
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }

      // Publish proceeds, but the trailing unfinalized date is still surfaced to operators.
      metricsEnv.metricReader.forceFlush()
      val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems
      assertThat(
          getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB)
        )
        .isEqualTo(1)
    } finally {
      metricsEnv.close()
    }
  }

  @Test
  fun `sync calls replaceDataAvailabilityIntervals when an unfinalized date leads the range`():
    Unit = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val edpPath = "edp/edpa_edp"

    // Finalized range is [03-13, 03-15] (03-15 from seedBlobDetails). 03-12 has data but no "done"
    // blob, leading *before* the finalized range, so it must not block publishing.
    writeModelLineDate(storageClient, edpPath, "2026-03-12", finalized = false)
    writeModelLineDate(storageClient, edpPath, "2026-03-13", finalized = true)
    writeModelLineDate(storageClient, edpPath, "2026-03-14", finalized = true)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val metricsEnv = createMetricsEnvironment()
    try {
      newGapTestSync(storageClient, edpPath, metricsEnv.metrics)
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }

      // Publish proceeds, but the leading-edge unfinalized date is still surfaced to operators.
      metricsEnv.metricReader.forceFlush()
      val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems
      assertThat(
          getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB)
        )
        .isEqualTo(1)
    } finally {
      metricsEnv.close()
    }
  }

  @Test
  fun `sync skips replaceDataAvailabilityIntervals when a date is entirely missing`(): Unit =
    runBlocking {
      val storageClient =
        FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
      val edpPath = "edp/edpa_edp"

      // Finalized 03-13 and 03-15 (03-15 from seedBlobDetails); 03-14 is absent entirely, a true
      // gap between two finalized dates.
      writeModelLineDate(storageClient, edpPath, "2026-03-13", finalized = true)
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      newGapTestSync(storageClient, edpPath)
        .sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync calls replaceDataAvailabilityIntervals when all dates are finalized and contiguous`():
    Unit = runBlocking {
    val storageClient =
      FakeBlobMetadataStorageClient(FileSystemStorageClient(File(tempFolder.root.toString())))
    val edpPath = "edp/edpa_edp"

    // 03-13, 03-14, 03-15 all finalized and contiguous (03-15 from seedBlobDetails); no gaps and no
    // unfinalized dates.
    writeModelLineDate(storageClient, edpPath, "2026-03-13", finalized = true)
    writeModelLineDate(storageClient, edpPath, "2026-03-14", finalized = true)
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    newGapTestSync(storageClient, edpPath).sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync emits monitor gap metrics when date gaps are detected`(): Unit = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    val modelLineId = "modelLine1"
    val edpPath = "edp/edpa_edp"
    // Set up done blobs with a gap (missing 2026-03-14)
    for (date in listOf("2026-03-13", "2026-03-15")) {
      val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
      File(tempFolder.root, dataPath).parentFile.mkdirs()
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
      val donePath = "$edpPath/model-line/$modelLineId/$date/done"
      storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
    }

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val metricsEnv = createMetricsEnvironment()
    try {
      val dataAvailabilitySync =
        DataAvailabilitySync(
          edpPath,
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          metrics = metricsEnv.metrics,
          availabilityImpressionPaths = listOf(edpPath),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      metricsEnv.metricReader.forceFlush()
      val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems

      assertThat(getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_GAP))
        .isEqualTo(1)
      assertThat(
          getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_ZERO_IMPRESSION)
        )
        .isNull()
      assertThat(
          getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB)
        )
        .isNull()
    } finally {
      metricsEnv.close()
    }
  }

  @Test
  fun `sync does not emit gap metrics when no issues exist`(): Unit = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    val modelLineId = "modelLine1"
    val edpPath = "edp/edpa_edp"
    for (date in listOf("2026-03-13", "2026-03-14", "2026-03-15")) {
      val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
      File(tempFolder.root, dataPath).parentFile.mkdirs()
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
      val donePath = "$edpPath/model-line/$modelLineId/$date/done"
      storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
    }

    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val metricsEnv = createMetricsEnvironment()
    try {
      val dataAvailabilitySync =
        DataAvailabilitySync(
          edpPath,
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          metrics = metricsEnv.metrics,
          availabilityImpressionPaths = listOf(edpPath),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      metricsEnv.metricReader.forceFlush()
      val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems

      assertThat(getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_HEALTHY))
        .isEqualTo(3)
      assertThat(getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_GAP)).isNull()
      assertThat(
          getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_ZERO_IMPRESSION)
        )
        .isNull()
      assertThat(
          getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB)
        )
        .isNull()
    } finally {
      metricsEnv.close()
    }
  }

  @Test
  fun `sync does not throw when errorIfGapsExist is false and gaps exist`(): Unit = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    // Set up done blobs at model-line paths with a gap (missing 2026-03-14)
    val modelLineId = "modelLine1"
    val edpPath = "edp/edpa_edp"
    for (date in listOf("2026-03-13", "2026-03-15")) {
      val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
      File(tempFolder.root, dataPath).parentFile.mkdirs()
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
      val donePath = "$edpPath/model-line/$modelLineId/$date/done"
      storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
    }

    // Seed metadata in the sync trigger folder
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        edpPath,
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = false,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf(edpPath),
      )

    // Should NOT throw despite gaps
    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    // Impression metadata should still be saved
    verifyBlocking(impressionMetadataServiceMock, times(1)) { batchCreateImpressionMetadata(any()) }

    // Model line bounds should still be computed
    verifyBlocking(impressionMetadataServiceMock, times(1)) { computeModelLineBounds(any()) }

    // replaceDataAvailabilityIntervals should still be called despite gaps
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    val gapDecision =
      logRecords.single { it.message.startsWith("event=edpa.data_availability.gap_decision") }
    assertThat(gapDecision.message)
      .contains(
        "xmm.model_line.name=modelProviders/provider1/modelSuites/suite1/" + "modelLines/modelLine1"
      )
    assertThat(gapDecision.message).contains("xmm.lifecycle.stage=data_availability_publish")
    assertThat(gapDecision.message).contains("xmm.outcome=allowed")
  }

  @Test
  fun `sync calls replaceDataAvailabilityIntervals when errorIfGapsExist is false and no gaps exist`():
    Unit = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    // Set up done blobs at model-line paths with no gaps
    val modelLineId = "modelLine1"
    val edpPath = "edp/edpa_edp"
    for (date in listOf("2026-03-13", "2026-03-14", "2026-03-15")) {
      val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
      File(tempFolder.root, dataPath).parentFile.mkdirs()
      storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
      val donePath = "$edpPath/model-line/$modelLineId/$date/done"
      storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
    }

    // Seed metadata in the sync trigger folder
    seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

    val dataAvailabilitySync =
      DataAvailabilitySync(
        edpPath,
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = false,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf(edpPath),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    // replaceDataAvailabilityIntervals should be called since no gaps
    verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync emits success metrics when errorIfGapsExist is false and gaps exist`(): Unit =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      // Set up done blobs with a gap (missing 2026-03-14)
      val modelLineId = "modelLine1"
      val edpPath = "edp/edpa_edp"
      for (date in listOf("2026-03-13", "2026-03-15")) {
        val dataPath = "$edpPath/model-line/$modelLineId/$date/data_campaign_1"
        File(tempFolder.root, dataPath).parentFile.mkdirs()
        storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
        val donePath = "$edpPath/model-line/$modelLineId/$date/done"
        storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
      }

      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val metricsEnv = createMetricsEnvironment()
      try {
        val dataAvailabilitySync =
          DataAvailabilitySync(
            edpPath,
            storageClient,
            dataProvidersStub,
            impressionMetadataStub,
            "dataProviders/dataProvider123",
            MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
            impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
            modelLineMap = emptyMap(),
            errorIfGapsExist = false,
            managedDoneObjectResolver = {
              ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
            },
            publishEventGroupActivities = null,
            metrics = metricsEnv.metrics,
            availabilityImpressionPaths = listOf(edpPath),
          )

        dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

        metricsEnv.metricReader.forceFlush()
        val metricData: List<MetricData> = metricsEnv.metricExporter.finishedMetricItems

        // Should record success (not failure) since errorIfGapsExist=false prevents the throw
        val durationPoint =
          metricData
            .associateBy { it.name }
            .getValue(SYNC_DURATION_METRIC)
            .histogramData
            .points
            .single()
        assertThat(durationPoint.attributes.get(syncStatusAttributeKey)).isEqualTo("success")

        // Gap metrics should still be emitted
        assertThat(getDateStatusCount(metricData, DataAvailabilityMonitorMetrics.STATUS_GAP))
          .isEqualTo(1)
      } finally {
        metricsEnv.close()
      }
    }

  @Test
  fun `BlobDetails with only event_group_reference_id propagates ref id and empty entity_keys`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      // seedBlobDetails populates event_group_reference_id by default and no entity_keys.
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(batchCaptor.capture())
      }
      val createdMetadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(createdMetadata.eventGroupReferenceId).isEqualTo("some-event-group-reference-id")
      assertThat(createdMetadata.entityKeysList).isEmpty()
      // Data availability is updated regardless of which selectors BlobDetails carries.
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `BlobDetails with only entity_keys flattens entity_keys and leaves ref id empty`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      val entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
            entityIds += "campaign-2"
          },
          entityKeyGroup {
            entityType = "ad"
            entityIds += "ad-1"
          },
        )

      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        entityKeyGroups = entityKeyGroups,
        populateEventGroupReferenceId = false,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(batchCaptor.capture())
      }
      val createdMetadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(createdMetadata.eventGroupReferenceId).isEmpty()
      assertThat(createdMetadata.entityKeysList)
        .containsExactly(
          entityKey {
            entityType = "campaign"
            entityId = "campaign-1"
          },
          entityKey {
            entityType = "campaign"
            entityId = "campaign-2"
          },
          entityKey {
            entityType = "ad"
            entityId = "ad-1"
          },
        )
        .inOrder()
      // Data availability is updated regardless of which selectors BlobDetails carries.
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync throws when BlobDetails has neither event_group_reference_id nor entity_keys`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        populateEventGroupReferenceId = false,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      assertFailsWith<IllegalArgumentException> {
        dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
      }
      // Neither metadata persistence nor data availability should happen on validation failure.
      verifyBlocking(impressionMetadataServiceMock, times(0)) {
        batchCreateImpressionMetadata(any())
      }
      verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync throws when EntityKeyGroup has empty entity_type`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(300L to 400L),
      entityKeyGroups =
        listOf(
          entityKeyGroup {
            // entity_type intentionally left empty.
            entityIds += "campaign-1"
          }
        ),
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<IllegalArgumentException> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync throws when EntityKeyGroup has empty entity_ids`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(300L to 400L),
      entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            // entity_ids intentionally left empty.
          }
        ),
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<IllegalArgumentException> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `sync throws when EntityKeyGroup has an empty entity_id`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(300L to 400L),
      entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
            // Second id intentionally empty.
            entityIds += ""
          }
        ),
    )

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    assertFailsWith<IllegalArgumentException> {
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)
    }
    verifyBlocking(impressionMetadataServiceMock, times(0)) { batchCreateImpressionMetadata(any()) }
    verifyBlocking(dataProvidersServiceMock, times(0)) { replaceDataAvailabilityIntervals(any()) }
  }

  @Test
  fun `BlobDetails with both event_group_reference_id and entity_keys propagates both`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      val entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
            entityIds += "campaign-2"
          },
          entityKeyGroup {
            entityType = "ad"
            entityIds += "ad-1"
          },
        )

      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        entityKeyGroups = entityKeyGroups,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(batchCaptor.capture())
      }
      val createdMetadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(createdMetadata.eventGroupReferenceId).isEqualTo("some-event-group-reference-id")
      assertThat(createdMetadata.entityKeysList)
        .containsExactly(
          entityKey {
            entityType = "campaign"
            entityId = "campaign-1"
          },
          entityKey {
            entityType = "campaign"
            entityId = "campaign-2"
          },
          entityKey {
            entityType = "ad"
            entityId = "ad-1"
          },
        )
        .inOrder()
      // Data availability is updated regardless of which selectors BlobDetails carries.
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync parses JSON-encoded BlobDetails with event_group_reference_id and entity_keys and propagates both`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      val entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
            entityIds += "campaign-2"
          },
          entityKeyGroup {
            entityType = "ad"
            entityIds += "ad-1"
          },
        )

      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        encoding = BlobEncoding.JSON,
        entityKeyGroups = entityKeyGroups,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(batchCaptor.capture())
      }
      val createdMetadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(createdMetadata.eventGroupReferenceId).isEqualTo("some-event-group-reference-id")
      assertThat(createdMetadata.entityKeysList)
        .containsExactly(
          entityKey {
            entityType = "campaign"
            entityId = "campaign-1"
          },
          entityKey {
            entityType = "campaign"
            entityId = "campaign-2"
          },
          entityKey {
            entityType = "ad"
            entityId = "ad-1"
          },
        )
        .inOrder()
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync parses JSON-encoded BlobDetails without event_group_reference_id and propagates only entity_keys`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      val entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
            entityIds += "campaign-2"
          },
          entityKeyGroup {
            entityType = "ad"
            entityIds += "ad-1"
          },
        )

      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        encoding = BlobEncoding.JSON,
        entityKeyGroups = entityKeyGroups,
        populateEventGroupReferenceId = false,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(batchCaptor.capture())
      }
      val createdMetadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(createdMetadata.eventGroupReferenceId).isEmpty()
      assertThat(createdMetadata.entityKeysList)
        .containsExactly(
          entityKey {
            entityType = "campaign"
            entityId = "campaign-1"
          },
          entityKey {
            entityType = "campaign"
            entityId = "campaign-2"
          },
          entityKey {
            entityType = "ad"
            entityId = "ad-1"
          },
        )
        .inOrder()
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync parses JSON-encoded BlobDetails with only event_group_reference_id and propagates ref id and empty entity_keys`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      // No entity_keys; legacy-style blob with only event_group_reference_id.
      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        encoding = BlobEncoding.JSON,
      )

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val batchCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(batchCaptor.capture())
      }
      val createdMetadata = batchCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(createdMetadata.eventGroupReferenceId).isEqualTo("some-event-group-reference-id")
      assertThat(createdMetadata.entityKeysList).isEmpty()
      verifyBlocking(dataProvidersServiceMock, times(1)) { replaceDataAvailabilityIntervals(any()) }
    }

  @Test
  fun `sync creates new, updates changed, and skips unchanged metadata`() = runBlocking {
    val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
    val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

    val entityKeyGroups =
      listOf(
        entityKeyGroup {
          entityType = "campaign"
          entityIds += "campaign-1"
        }
      )

    // Seed 3 intervals — all with entity_keys.
    seedBlobDetails(
      storageClient,
      folderPrefix,
      listOf(100L to 200L, 200L to 300L, 300L to 400L),
      entityKeyGroups = entityKeyGroups,
    )

    // Set up list mock to simulate three cases:
    //   100-200: returned WITH entity_keys (matches scan → skip)
    //   200-300: returned WITHOUT entity_keys (differs from scan → update)
    //   300-400: not returned (not found → create)
    wheneverBlocking {
        impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
      }
      .thenAnswer { invocation ->
        val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
        val filterBlobUris = request.filter.blobUrisList
        val existing =
          listOf(
            // 100-200: matches scan (has entity_keys) → will be skipped
            impressionMetadata {
              name = "dataProviders/dataProvider123/impressionMetadata/im-0"
              blobUri = "$bucket/${folderPrefix}metadata-0.binpb"
              blobTypeUrl =
                "type.googleapis.com/wfa.measurement.securecomputation.impressions.BlobDetails"
              eventGroupReferenceId = "some-event-group-reference-id"
              modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
              interval = interval {
                startTime = timestamp { seconds = 100 }
                endTime = timestamp { seconds = 200 }
              }
              entityKeys +=
                entityKeyGroups.flatMap { group ->
                  group.entityIdsList.map { id ->
                    entityKey {
                      entityType = group.entityType
                      entityId = id
                    }
                  }
                }
              outputDoneBlobGeneration = DONE_BLOB_GENERATION
            },
            // 200-300: differs from scan (no entity_keys) → will be updated
            impressionMetadata {
              name = "dataProviders/dataProvider123/impressionMetadata/im-1"
              blobUri = "$bucket/${folderPrefix}metadata-1.binpb"
              blobTypeUrl =
                "type.googleapis.com/wfa.measurement.securecomputation.impressions.BlobDetails"
              eventGroupReferenceId = "some-event-group-reference-id"
              modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
              interval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              // No entity_keys — differs from scan
              rawImpressionUpload = existingRawImpressionUpload
              outputDoneBlobGeneration = DONE_BLOB_GENERATION
            },
            // 300-400: not in list → will be created
          )
        val matching =
          if (filterBlobUris.isEmpty()) existing
          else existing.filter { it.blobUri in filterBlobUris }
        listImpressionMetadataResponse { impressionMetadata += matching }
      }

    val dataAvailabilitySync =
      DataAvailabilitySync(
        "edp/edpa_edp",
        storageClient,
        dataProvidersStub,
        impressionMetadataStub,
        "dataProviders/dataProvider123",
        MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
        impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
        modelLineMap = emptyMap(),
        errorIfGapsExist = true,
        managedDoneObjectResolver = {
          ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
        },
        publishEventGroupActivities = null,
        availabilityImpressionPaths = listOf("edp/edpa_edp"),
      )

    dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

    // Verify batchCreate has only the NEW entry (300-400).
    val createCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchCreateImpressionMetadata(createCaptor.capture())
    }
    val created = createCaptor.firstValue.requestsList.map { it.impressionMetadata }
    assertThat(created).hasSize(1)
    assertThat(created.single().interval.startTime.seconds).isEqualTo(300)
    assertThat(created.single().outputDoneBlobGeneration).isEqualTo(DONE_BLOB_GENERATION)

    // Verify batchUpdate has only the CHANGED entry (200-300).
    val updateCaptor = argumentCaptor<BatchUpdateImpressionMetadataRequest>()
    verifyBlocking(impressionMetadataServiceMock, times(1)) {
      batchUpdateImpressionMetadata(updateCaptor.capture())
    }
    val updated = updateCaptor.firstValue.requestsList.map { it.impressionMetadata }
    assertThat(updated).hasSize(1)
    assertThat(updated.single().interval.startTime.seconds).isEqualTo(200)
    assertThat(updated.single().outputDoneBlobGeneration).isEqualTo(DONE_BLOB_GENERATION)
    assertThat(updated.single().name)
      .isEqualTo("dataProviders/dataProvider123/impressionMetadata/im-1")
    assertThat(updated.single().entityKeysList).isNotEmpty()
    assertThat(updated.single().rawImpressionUpload).isEqualTo(existingRawImpressionUpload)
  }

  @Test
  fun `overwriting blob_details with entity_keys sends batchUpdate with updated metadata`() =
    runBlocking {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)

      // Step 1: Seed with only event_group_reference_id (no entity_keys) — legacy format.
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      // First sync — List returns empty, so all entries are new -> batchCreate is called.
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val firstCaptor = argumentCaptor<BatchCreateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchCreateImpressionMetadata(firstCaptor.capture())
      }
      val firstMetadata = firstCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(firstMetadata.eventGroupReferenceId).isEqualTo("some-event-group-reference-id")
      assertThat(firstMetadata.entityKeysList).isEmpty()

      val firstRequestId = firstCaptor.firstValue.requestsList.single().requestId

      // Step 2: Override listImpressionMetadata mock to return the entries created in step 1.
      val createdBlobUri = firstMetadata.blobUri
      wheneverBlocking {
          impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          val filterBlobUris = request.filter.blobUrisList
          if (filterBlobUris.isEmpty() || filterBlobUris.contains(createdBlobUri)) {
            listImpressionMetadataResponse {
              impressionMetadata +=
                firstMetadata.copy { name = "${request.parent}/impressionMetadata/im-0" }
            }
          } else {
            listImpressionMetadataResponse {}
          }
        }

      // Overwrite the blob_details with entity_keys added.
      val entityKeyGroups =
        listOf(
          entityKeyGroup {
            entityType = "campaign"
            entityIds += "campaign-1"
          },
          entityKeyGroup {
            entityType = "ad"
            entityIds += "ad-1"
          },
        )
      seedBlobDetails(
        storageClient,
        folderPrefix,
        listOf(300L to 400L),
        entityKeyGroups = entityKeyGroups,
      )

      // Second sync — List returns existing entries, diff finds changed content -> batchUpdate.
      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val secondCaptor = argumentCaptor<BatchUpdateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock, times(1)) {
        batchUpdateImpressionMetadata(secondCaptor.capture())
      }
      val secondMetadata = secondCaptor.firstValue.requestsList.single().impressionMetadata
      assertThat(secondMetadata.eventGroupReferenceId).isEqualTo("some-event-group-reference-id")
      assertThat(secondMetadata.entityKeysList)
        .containsExactly(
          entityKey {
            entityType = "campaign"
            entityId = "campaign-1"
          },
          entityKey {
            entityType = "ad"
            entityId = "ad-1"
          },
        )
        .inOrder()

      // The request IDs should differ because entity_keys changed.
      val secondRequestId = secondCaptor.firstValue.requestsList.single().requestId
      assertThat(secondRequestId).isNotEqualTo(firstRequestId)
    }

  @Test
  fun `sync restores deleted impression metadata at the same blob URI`() =
    runBlocking<Unit> {
      val fileSystemClient = FileSystemStorageClient(File(tempFolder.root.toString()))
      val storageClient = FakeBlobMetadataStorageClient(fileSystemClient)
      seedBlobDetails(storageClient, folderPrefix, listOf(300L to 400L))

      var updatedBeforeRestore = false
      wheneverBlocking {
          impressionMetadataServiceMock.listImpressionMetadata(any<ListImpressionMetadataRequest>())
        }
        .thenAnswer { invocation ->
          val request = invocation.getArgument<ListImpressionMetadataRequest>(0)
          assertThat(request.showDeleted).isTrue()
          listImpressionMetadataResponse {
            impressionMetadata += impressionMetadata {
              name = "dataProviders/dataProvider123/impressionMetadata/im-deleted"
              blobUri = "$bucket/${folderPrefix}metadata-0.binpb"
              blobTypeUrl =
                "type.googleapis.com/wfa.measurement.securecomputation.impressions.BlobDetails"
              eventGroupReferenceId = "some-event-group-reference-id"
              modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
              interval = interval {
                startTime = timestamp { seconds = 200 }
                endTime = timestamp { seconds = 300 }
              }
              state = org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata.State.DELETED
            }
          }
        }
      wheneverBlocking {
          impressionMetadataServiceMock.batchUpdateImpressionMetadata(
            any<BatchUpdateImpressionMetadataRequest>()
          )
        }
        .thenAnswer { invocation ->
          updatedBeforeRestore = true
          val request = invocation.getArgument<BatchUpdateImpressionMetadataRequest>(0)
          batchUpdateImpressionMetadataResponse {
            impressionMetadata += request.requestsList.map { it.impressionMetadata }
          }
        }
      wheneverBlocking {
          impressionMetadataServiceMock.batchUndeleteImpressionMetadata(
            any<BatchUndeleteImpressionMetadataRequest>()
          )
        }
        .thenAnswer {
          assertThat(updatedBeforeRestore).isTrue()
          batchUndeleteImpressionMetadataResponse {
            impressionMetadata += impressionMetadata {
              name = "dataProviders/dataProvider123/impressionMetadata/im-deleted"
              blobUri = "$bucket/${folderPrefix}metadata-0.binpb"
              modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
              interval = interval {
                startTime = timestamp { seconds = 300 }
                endTime = timestamp { seconds = 400 }
              }
            }
          }
        }

      val dataAvailabilitySync =
        DataAvailabilitySync(
          "edp/edpa_edp",
          storageClient,
          dataProvidersStub,
          impressionMetadataStub,
          "dataProviders/dataProvider123",
          MinimumIntervalThrottler(Clock.systemUTC(), Duration.ofMillis(1000)),
          impressionMetadataBatchSize = DEFAULT_BATCH_SIZE,
          modelLineMap = emptyMap(),
          errorIfGapsExist = true,
          managedDoneObjectResolver = {
            ManagedDoneObjectResolver { _, _, _ -> ManagedDoneObjectDisposition.CURRENT }
          },
          publishEventGroupActivities = null,
          availabilityImpressionPaths = listOf("edp/edpa_edp"),
        )

      dataAvailabilitySync.sync("$bucket/${folderPrefix}done", DONE_BLOB_GENERATION)

      val undeleteCaptor = argumentCaptor<BatchUndeleteImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchUndeleteImpressionMetadata(undeleteCaptor.capture())
      }
      assertThat(undeleteCaptor.firstValue.namesList.single())
        .isEqualTo("dataProviders/dataProvider123/impressionMetadata/im-deleted")
      val updateCaptor = argumentCaptor<BatchUpdateImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataServiceMock) {
        batchUpdateImpressionMetadata(updateCaptor.capture())
      }
      assertThat(
          updateCaptor.firstValue.requestsList
            .single()
            .impressionMetadata
            .interval
            .startTime
            .seconds
        )
        .isEqualTo(300)
      val actionLogs =
        logRecords.filter {
          it.message.contains("event=edpa.data_availability.impression_metadata ") &&
            it.message.contains(
              "xmm.edpa.impression_metadata.name=" +
                "dataProviders/dataProvider123/impressionMetadata/im-deleted"
            )
        }
      assertThat(
          actionLogs.mapNotNull {
            when {
              it.message.contains("xmm.edpa.impression_metadata.action=updated") -> "updated"
              it.message.contains("xmm.edpa.impression_metadata.action=restored") -> "restored"
              else -> null
            }
          }
        )
        .containsExactly("updated", "restored")
    }

  /**
   * Seeds a directory (prefix) with BlobDetails files, one per interval. Returns the blob keys
   * written.
   */
  suspend fun seedBlobDetails(
    storageClient: StorageClient,
    prefix: String,
    intervals: List<Pair<Long?, Long?>>,
    encoding: BlobEncoding = BlobEncoding.PROTO,
    createImpressionFile: Boolean = true,
    edpImpressionPath: String = "edp/edpa_edp",
    entityKeyGroups: List<EntityKeyGroup> = emptyList(),
    populateEventGroupReferenceId: Boolean = true,
  ): List<String> {
    require(prefix.isEmpty() || prefix.endsWith("/")) { "prefix should end with '/'" }

    val written = mutableListOf<String>()

    intervals.forEachIndexed { index, (startSeconds, endSeconds) ->
      val blobUri = "$bucket/${folderPrefix}some_blob_uri_$index"
      val objectKey = "${folderPrefix}some_blob_uri_$index"
      val details = blobDetails {
        this.blobUri = blobUri
        if (populateEventGroupReferenceId) {
          eventGroupReferenceId = "some-event-group-reference-id"
        }
        modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
        interval = interval {
          if (startSeconds != null) {
            startTime = timestamp {
              seconds = startSeconds
              nanos = 0
            }
          }
          if (endSeconds != null) {
            endTime = timestamp {
              seconds = endSeconds
              nanos = 0
            }
          }
        }
        entityKeys += entityKeyGroups
      }

      val filename =
        when (encoding) {
          BlobEncoding.PROTO -> "metadata-$index.binpb"
          BlobEncoding.JSON -> "metadata-$index.json"
          BlobEncoding.EMPTY -> "metadata-$index"
        }
      val key = "$prefix$filename"

      val bytes = details.serialize(encoding)
      storageClient.writeBlob(key, bytes)
      if (createImpressionFile) {
        storageClient.writeBlob(objectKey, emptyFlow())
      }

      written += key
    }

    // Create a genuinely empty finalized date for gap checking.
    val donePrefix = if (edpImpressionPath.isEmpty()) "" else "$edpImpressionPath/"
    val donePath = "${donePrefix}model-line/modelLine1/2026-03-15/done"
    storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))

    return written
  }

  private suspend fun seedBlobDetailsWithModelLine(
    storageClient: StorageClient,
    prefix: String,
    intervals: List<Pair<Long?, Long?>>,
    modelLine: String,
    encoding: BlobEncoding = BlobEncoding.PROTO,
    createImpressionFile: Boolean = true,
    gapCheckDate: String = "2026-03-15",
  ) {
    require(prefix.isEmpty() || prefix.endsWith("/")) { "prefix should end with '/'" }

    intervals.forEachIndexed { index, (startSeconds, endSeconds) ->
      val blobUri = "$bucket/${prefix}some_blob_uri_$index"
      val objectKey = "${prefix}some_blob_uri_$index"
      val details = blobDetails {
        this.blobUri = blobUri
        eventGroupReferenceId = "some-event-group-reference-id"
        this.modelLine = modelLine
        interval = interval {
          if (startSeconds != null) {
            startTime = timestamp {
              seconds = startSeconds
              nanos = 0
            }
          }
          if (endSeconds != null) {
            endTime = timestamp {
              seconds = endSeconds
              nanos = 0
            }
          }
        }
      }

      val filename =
        when (encoding) {
          BlobEncoding.PROTO -> "metadata-$index.binpb"
          BlobEncoding.JSON -> "metadata-$index.json"
          BlobEncoding.EMPTY -> "metadata-$index"
        }
      val key = "$prefix$filename"

      val bytes = details.serialize(encoding)
      storageClient.writeBlob(key, bytes)
      if (createImpressionFile) {
        storageClient.writeBlob(objectKey, emptyFlow())
      }
    }

    // Create done blob and data file at model-line path for gap checking
    val edpImpressionPath = "edp/edpa_edp"
    val modelLineId = modelLine.substringAfterLast("/")
    val donePath = "$edpImpressionPath/model-line/$modelLineId/$gapCheckDate/done"
    val dataPath = "$edpImpressionPath/model-line/$modelLineId/$gapCheckDate/data_campaign_1"
    storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
  }

  private fun BlobDetails.serialize(encoding: BlobEncoding): ByteString =
    when (encoding) {
      BlobEncoding.PROTO -> ByteString.copyFrom(this.toByteArray())
      BlobEncoding.JSON -> ByteString.copyFromUtf8(JsonFormat.printer().print(this))
      BlobEncoding.EMPTY -> ByteString.copyFrom(this.toByteArray())
    }

  private class VersionedBlobMetadataStorageClient :
    BlobMetadataStorageClient, ConditionalOperationStorageClient {
    data class MetadataUpdate(
      val blobKey: String,
      val generation: Long,
      val customCreateTime: Instant?,
      val metadata: Map<String, String>,
    )

    private data class Version(
      val generation: Long,
      val createTime: Instant,
      val updateTime: Instant,
      val content: ByteString,
      val metadata: Map<String, String> = emptyMap(),
    )

    private val versions = linkedMapOf<String, MutableList<Version>>()
    private var nextGeneration = 1L
    val metadataUpdates = mutableListOf<MetadataUpdate>()
    var beforeMetadataUpdate: ((MetadataUpdate) -> Unit)? = null
    var afterBlobLookup: ((String, StorageClient.Blob?) -> Unit)? = null

    val generationMatchedMetadataUpdater =
      GenerationMatchedBlobMetadataUpdater { blobKey, generation, customCreateTime, metadata ->
        updateBlobMetadata(blobKey, generation, customCreateTime, metadata)
      }

    fun writeVersion(blobKey: String, content: ByteString, createTime: Instant): TestBlob {
      val version =
        Version(
          generation = nextGeneration++,
          createTime = createTime,
          updateTime = createTime,
          content = content,
        )
      versions.getOrPut(blobKey) { mutableListOf() } += version
      return TestBlob(blobKey, version)
    }

    fun currentGeneration(blobKey: String): Long =
      checkNotNull(versions[blobKey]?.last()).generation

    fun currentMetadata(blobKey: String): Map<String, String> =
      checkNotNull(versions[blobKey]?.last()).metadata

    override suspend fun writeBlob(blobKey: String, content: Flow<ByteString>): StorageClient.Blob =
      writeVersion(
        blobKey,
        content.toList().fold(ByteString.EMPTY, ByteString::concat),
        Instant.now(),
      )

    override suspend fun getBlob(blobKey: String): StorageClient.Blob? {
      val blob = versions[blobKey]?.lastOrNull()?.let { TestBlob(blobKey, it) }
      afterBlobLookup?.invoke(blobKey, blob)
      return blob
    }

    override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> = flow {
      for ((blobKey, history) in versions) {
        if (prefix.isNullOrEmpty() || blobKey.startsWith(prefix)) {
          emit(TestBlob(blobKey, history.last()))
        }
      }
    }

    override suspend fun updateBlobMetadata(
      blobKey: String,
      customCreateTime: Instant?,
      metadata: Map<String, String>,
    ) {
      updateBlobMetadata(blobKey, currentGeneration(blobKey), customCreateTime, metadata)
    }

    private fun updateBlobMetadata(
      blobKey: String,
      generation: Long,
      customCreateTime: Instant?,
      metadata: Map<String, String>,
    ) {
      val update = MetadataUpdate(blobKey, generation, customCreateTime, metadata)
      beforeMetadataUpdate?.invoke(update)
      val history = checkNotNull(versions[blobKey])
      val current = history.last()
      if (current.generation != generation) {
        throw ExternalDataAvailabilitySnapshotChangedException()
      }
      history[history.lastIndex] =
        current.copy(updateTime = Instant.now(), metadata = current.metadata + metadata)
      metadataUpdates += update
    }

    override suspend fun getFreshnessToken(blobKey: String): String? =
      versions[blobKey]?.lastOrNull()?.generation?.toString()

    override suspend fun writeBlobIfUnchanged(
      blobKey: String,
      freshnessToken: String,
      content: Flow<ByteString>,
    ): StorageClient.Blob {
      val current = versions[blobKey]?.lastOrNull()
      if (current?.generation != freshnessToken.toLongOrNull()) {
        throw BlobChangedException("Blob changed")
      }
      return writeVersion(
        blobKey,
        content.toList().fold(ByteString.EMPTY, ByteString::concat),
        Instant.now(),
      )
    }

    override suspend fun writeBlobIfUnchanged(
      blob: StorageClient.Blob,
      content: Flow<ByteString>,
    ): StorageClient.Blob {
      val versionedBlob = blob as TestBlob
      return writeBlobIfUnchanged(blob.blobKey, versionedBlob.freshnessToken, content)
    }

    override suspend fun writeBlobIfNotFound(
      blobKey: String,
      content: Flow<ByteString>,
    ): StorageClient.Blob {
      if (blobKey in versions) throw BlobChangedException("Blob already exists")
      return writeVersion(
        blobKey,
        content.toList().fold(ByteString.EMPTY, ByteString::concat),
        Instant.now(),
      )
    }

    inner class TestBlob(override val blobKey: String, private val version: Version) :
      ConditionalOperationStorageClient.Blob {
      val generation: Long
        get() = version.generation

      override val storageClient: StorageClient
        get() = this@VersionedBlobMetadataStorageClient

      override val freshnessToken: String
        get() = version.generation.toString()

      override val size: Long
        get() = version.content.size().toLong()

      override val createTime: Instant
        get() = version.createTime

      override val updateTime: Instant
        get() = version.updateTime

      override val metadata: Map<String, String>
        get() = version.metadata

      override fun read(): Flow<ByteString> = flowOf(version.content)

      override suspend fun delete() {
        versions.remove(blobKey)
      }
    }
  }

  /**
   * Seeds a directory with BlobDetails files where the blob_uri points to a custom path.
   *
   * This is useful for testing that the impressions blob key is taken from BlobDetails.blob_uri
   * rather than being inferred from the metadata file path.
   */
  private suspend fun seedBlobDetailsWithCustomImpressionsPath(
    storageClient: StorageClient,
    prefix: String,
    intervals: List<Pair<Long, Long>>,
    impressionsBlobKey: String,
    encoding: BlobEncoding = BlobEncoding.PROTO,
  ) {
    require(prefix.isEmpty() || prefix.endsWith("/")) { "prefix should end with '/'" }

    intervals.forEachIndexed { index, (startSeconds, endSeconds) ->
      // The blob_uri in BlobDetails points to the custom impressions path
      val blobUri = "$bucket/$impressionsBlobKey"
      val details = blobDetails {
        this.blobUri = blobUri
        eventGroupReferenceId = "some-event-group-reference-id"
        modelLine = "modelProviders/provider1/modelSuites/suite1/modelLines/modelLine1"
        interval = interval {
          startTime = timestamp {
            seconds = startSeconds
            nanos = 0
          }
          endTime = timestamp {
            seconds = endSeconds
            nanos = 0
          }
        }
      }

      val filename =
        when (encoding) {
          BlobEncoding.PROTO -> "metadata-$index.binpb"
          BlobEncoding.JSON -> "metadata-$index.json"
          BlobEncoding.EMPTY -> "metadata-$index"
        }
      val metadataKey = "$prefix$filename"

      val bytes = details.serialize(encoding)
      storageClient.writeBlob(metadataKey, bytes)
      // Create the impressions file at the custom path
      storageClient.writeBlob(impressionsBlobKey, emptyFlow())
    }

    // Create done blob and data file at model-line path for gap checking
    val edpImpPath = "edp/edpa_edp"
    val donePath = "$edpImpPath/model-line/modelLine1/2026-03-15/done"
    val dataPath = "$edpImpPath/model-line/modelLine1/2026-03-15/data_campaign_1"
    storageClient.writeBlob(dataPath, ByteString.copyFromUtf8("data"))
    storageClient.writeBlob(donePath, ByteString.copyFromUtf8("done"))
  }

  private class RecordingThrottler : Throttler {
    val isReady = AtomicBoolean()
    var onReadyCalls: Int = 0

    override suspend fun <T> onReady(block: suspend () -> T): T {
      onReadyCalls++
      isReady.set(true)
      try {
        return block()
      } finally {
        isReady.set(false)
      }
    }
  }

  /**
   * Fake implementation of [BlobMetadataStorageClient] for testing.
   *
   * Wraps a [FileSystemStorageClient] and records all [updateBlobMetadata] calls for verification.
   */
  private class FakeBlobMetadataStorageClient(private val delegate: FileSystemStorageClient) :
    BlobMetadataStorageClient, StorageClient by delegate {

    data class UpdateBlobMetadataCall(
      val blobKey: String,
      val customCreateTime: java.time.Instant?,
      val metadata: Map<String, String>,
    )

    val updateBlobMetadataCalls = mutableListOf<UpdateBlobMetadataCall>()
    val blobMetadata = mutableMapOf<String, MutableMap<String, String>>()
    val listedPrefixes = java.util.Collections.synchronizedList(mutableListOf<String?>())

    private fun withDoneMetadata(blob: StorageClient.Blob): StorageClient.Blob =
      if (DataAvailabilityBlobs.isDoneBlob(blob.blobKey)) {
        object : StorageClient.Blob by blob {
          override val metadata: Map<String, String>
            get() = blobMetadata[blob.blobKey].orEmpty()
        }
      } else blob

    override suspend fun getBlob(blobKey: String): StorageClient.Blob? =
      delegate.getBlob(blobKey)?.let(::withDoneMetadata)

    override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> {
      listedPrefixes.add(prefix)
      return delegate.listBlobs(prefix).map(::withDoneMetadata)
    }

    suspend fun markExistingDoneBlobsSynced() {
      delegate
        .listBlobs(null)
        .toList()
        .filter { DataAvailabilityBlobs.isDoneBlob(it.blobKey) }
        .forEach {
          mergeBlobMetadata(
            it.blobKey,
            mapOf(DataAvailabilityBlobs.SYNCED_BY_KEY to DataAvailabilityBlobs.SYNCED_BY_VALUE),
          )
        }
    }

    fun mergeBlobMetadata(blobKey: String, metadata: Map<String, String>) {
      blobMetadata.getOrPut(blobKey) { mutableMapOf() }.putAll(metadata)
    }

    override suspend fun updateBlobMetadata(
      blobKey: String,
      customCreateTime: java.time.Instant?,
      metadata: Map<String, String>,
    ) {
      updateBlobMetadataCalls.add(UpdateBlobMetadataCall(blobKey, customCreateTime, metadata))
      mergeBlobMetadata(blobKey, metadata)
    }
  }
}
