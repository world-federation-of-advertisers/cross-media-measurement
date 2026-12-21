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

package org.wfanet.measurement.edpaggregator.vidlabeler

import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.protobuf.ByteString
import com.google.protobuf.Message
import com.google.protobuf.Parser
import com.google.protobuf.timestamp
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import java.time.Instant
import java.time.LocalDate
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger
import java.util.logging.SimpleFormatter
import kotlin.test.assertFailsWith
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.schema.MessageTypeParser
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.clearInvocations
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.stub
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.person
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.crypto.tink.withEnvelopeEncryption
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.telemetry.XmmTraceAttributes
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.VidLabelingRpcThrottlers
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileMetadata
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.EncryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpression
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledImpressionKt
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRawImpressionUploadModelLineAvailabilitySyncingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkVidLabelingJobSucceededRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkVidLabelingJobSucceededResponseKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ScalarColumn
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJob
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ageBucket
import org.wfanet.measurement.edpaggregator.v1alpha.ageRange
import org.wfanet.measurement.edpaggregator.v1alpha.bucketLookup
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.enumLookup
import org.wfanet.measurement.edpaggregator.v1alpha.labelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.markVidLabelingJobSucceededResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexMap
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.scalarColumn
import org.wfanet.measurement.edpaggregator.v1alpha.uploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelingJob
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItems
import org.wfanet.measurement.edpaggregator.vidlabeling.RequestIds
import org.wfanet.measurement.edpaggregator.vidlabeling.WorkItemIds
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.GetWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttempt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.copy
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.getWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItemAttempt
import org.wfanet.measurement.storage.MesosRecordIoStorageClient
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetStorageClient
import org.wfanet.measurement.storage.ParquetValue
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.parquetRow
import org.wfanet.measurement.storage.parquetValue
import org.wfanet.measurement.storage.testing.InMemoryStorageClient
import org.wfanet.virtualpeople.common.LabelerInput
import org.wfanet.virtualpeople.common.LabelerOutput
import org.wfanet.virtualpeople.common.VirtualPersonActivity

@RunWith(JUnit4::class)
class VidLabelerAppTest {

  private val workItemsService: WorkItemsGrpcKt.WorkItemsCoroutineImplBase = mockService()
  private val workItemAttemptsService: WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineImplBase =
    mockService()
  private val vidLabelingJobsService:
    VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineImplBase =
    mockService()
  private val rawImpressionUploadModelLinesService:
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineImplBase =
    mockService {
      // Inline these unary handlers so virtual time cannot advance while a response waits on
      // Dispatchers.Default.
      on { context } doReturn Dispatchers.Unconfined
    }
  private val rankIndexBlobsService:
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase =
    mockService()
  private val rawImpressionUploadFilesService:
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase =
    mockService()
  private val rawImpressionUploadsService:
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase =
    mockService()
  private val uploadHealingOperationsService:
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineImplBase =
    mockService()

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(workItemsService)
    addService(workItemAttemptsService)
    addService(vidLabelingJobsService)
    addService(rawImpressionUploadModelLinesService)
    addService(rankIndexBlobsService)
    addService(rawImpressionUploadFilesService)
    addService(rawImpressionUploadsService)
    addService(uploadHealingOperationsService)
  }

  @get:Rule val tempFolder = TemporaryFolder()

  private val workItemsStub by lazy {
    WorkItemsGrpcKt.WorkItemsCoroutineStub(grpcTestServerRule.channel)
  }
  private val workItemAttemptsStub by lazy {
    WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub(grpcTestServerRule.channel)
  }
  private val vidLabelingJobsStub by lazy {
    VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val rawImpressionUploadModelLinesStub by lazy {
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val rankIndexBlobsStub by lazy {
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(grpcTestServerRule.channel)
  }
  private val rawImpressionUploadFilesStub by lazy {
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val rawImpressionUploadsStub by lazy {
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }
  private val uploadHealingOperationsStub by lazy {
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(
      grpcTestServerRule.channel
    )
  }

  // Real KMS + vid-rank-map storage so MemoizedRankIndex.load resolves the output KEK from a seeded
  // RankIndexBlob (the KEK accessor reads encrypted_dek.kek_uri off the loaded blobs).
  private val kekUri = FakeKmsClient.KEY_URI_PREFIX + "key1"
  private lateinit var kmsClient: FakeKmsClient
  private lateinit var vidRankMapStorageClient: InMemoryStorageClient
  private lateinit var rankStore: RankIndexStore
  private lateinit var encryptedDek: EncryptedDek
  private lateinit var openTelemetry: OpenTelemetrySdk
  private lateinit var spanExporter: InMemorySpanExporter
  private val logRecords = CopyOnWriteArrayList<LogRecord>()
  private val rootLogger = Logger.getLogger("")
  private val logHandler =
    object : Handler() {
      override fun publish(record: LogRecord) {
        logRecords += record
      }

      override fun flush() {}

      override fun close() {}
    }

  private val mockQueueSubscriber: QueueSubscriber = mock()
  private val mockParquetStorageClient: ParquetStorageClient = mock()
  private val mockVidAssigner: VidAssigner = mock()

  @Before
  fun setUp() {
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
    spanExporter = InMemorySpanExporter.create()
    openTelemetry =
      OpenTelemetrySdk.builder()
        .setTracerProvider(
          SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        )
        .buildAndRegisterGlobal()
    logRecords.clear()
    rootLogger.addHandler(logHandler)
    rawImpressionUploadsService.stub {
      onBlocking { getRawImpressionUpload(any()) } doReturn rawImpressionUpload { name = UPLOAD }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
        rawImpressionUploadModelLine {
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        }
    }
    AeadConfig.register()
    kmsClient =
      FakeKmsClient().apply {
        setAead(
          kekUri,
          KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM")).getPrimitive(Aead::class.java),
        )
      }
    vidRankMapStorageClient = InMemoryStorageClient()
    rankStore = RankIndexStore(vidRankMapStorageClient, kmsClient)
    encryptedDek = rankStore.generateDek(kekUri)
  }

  @After
  fun tearDown() {
    rootLogger.removeHandler(logHandler)
    openTelemetry.close()
    GlobalOpenTelemetry.resetForTest()
    Instrumentation.resetForTest()
  }

  /** Seeds one DAY_ONLY RankIndexBlob and stubs the service to return its row. */
  private fun seedRankIndexBlob() = runBlocking {
    val checksum =
      rankStore.writeBlob(
        RANK_BLOB_KEY,
        encryptedDek,
        flowOf(
          rankIndexMap {
            poolOffset = 0L
            rankedSize = 1000
            fingerprints = ByteString.copyFrom(ByteArray(12))
            ranks += 0
          }
        ),
      )
    val row = rankIndexBlob {
      name = "$UPLOAD/rankIndexBlobs/daily-pool0"
      poolOffset = 0L
      blobType = RankIndexBlob.BlobType.DAY_ONLY
      cmmsModelLine = MODEL_LINE
      blobUri = RANK_BLOB_KEY
      encryptedDek = this@VidLabelerAppTest.encryptedDek
      blobChecksum = checksum
      createTime = timestamp { seconds = 1L }
    }
    rankIndexBlobsService.stub {
      onBlocking { listRankIndexBlobs(any()) } doReturn
        listRankIndexBlobsResponse { rankIndexBlobs += row }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.LABELING
            poolOffsets += 0L
            etag = "parent-etag"
          }
        }
    }
  }

  private fun createApp(
    kmsClients: Map<String, KmsClient> = mapOf(DATA_PROVIDER_NAME to kmsClient),
    encryptKekUris: Map<String, String> = mapOf(DATA_PROVIDER_NAME to kekUri),
    loadAssigner: suspend (modelStorageConfig: StorageConfig, modelBlobUri: String) -> VidAssigner =
      { _, _ ->
        mockVidAssigner
      },
    converter: ImpressionConverter = ImpressionConverter { _, _ ->
      error("impressionConverter should not be invoked")
    },
    metrics: VidLabelerAppMetrics = VidLabelerAppMetrics(),
    queueSubscriber: QueueSubscriber = mockQueueSubscriber,
    parquetStorageClient: ParquetStorageClient = mockParquetStorageClient,
    rpcThrottlers: VidLabelingRpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
    writeGcsObject: suspend (String?, BlobInfo, ByteArray, Long) -> Long = { _, _, _, _ ->
      error("writeGcsObject should not be invoked")
    },
    getGcsObjectGeneration: suspend (String?, String, String) -> Long? = { _, _, _ -> null },
    getGcsObjectCreateTime: suspend (String?, String, String, Long) -> Instant? = { _, _, _, _ ->
      DONE_OBJECT_CREATE_TIME
    },
  ): VidLabelerApp {
    return VidLabelerApp(
      subscriptionId = "test-subscription",
      queueSubscriber = queueSubscriber,
      parser = WorkItem.parser(),
      workItemsClient = workItemsStub,
      workItemAttemptsClient = workItemAttemptsStub,
      kmsClients = kmsClients,
      encryptKekUris = encryptKekUris,
      getStorageConfig = {
        StorageConfig(rootDirectory = tempFolder.root, projectId = it.gcsProjectId)
      },
      vidLabelingJobsStub = vidLabelingJobsStub,
      rawImpressionUploadModelLinesStub = rawImpressionUploadModelLinesStub,
      rankIndexBlobsStub = rankIndexBlobsStub,
      rawImpressionUploadFilesStub = rawImpressionUploadFilesStub,
      rawImpressionUploadsStub = rawImpressionUploadsStub,
      uploadHealingOperationsStub = uploadHealingOperationsStub,
      buildParquetStorageClient = { _, _ -> parquetStorageClient },
      buildVidRankMapStorageClient = { vidRankMapStorageClient },
      loadAssigner = loadAssigner,
      buildImpressionConverter = { _, _ -> converter },
      rpcThrottlers = rpcThrottlers,
      writeGcsObject = writeGcsObject,
      getGcsObjectGeneration = getGcsObjectGeneration,
      getGcsObjectCreateTime = getGcsObjectCreateTime,
      metrics = metrics,
    )
  }

  private fun memoizedParams(): VidLabelerParams = vidLabelerParams {
    dataProvider = DATA_PROVIDER_NAME
    rawImpressionsStorageParams =
      VidLabelerParamsKt.storageParams {
        gcsProjectId = "test-project"
        impressionsBlobPrefix = "file:///raw-bucket/impressions"
      }
    vidLabeledImpressionsStorageParams =
      VidLabelerParamsKt.storageParams {
        gcsProjectId = "test-project"
        impressionsBlobPrefix = "file:///output-bucket/labeled"
      }
    modelLineConfigs.put(
      MODEL_LINE,
      VidLabelerParamsKt.modelLineConfig {
        labelerInputFieldMapping +=
          LabelerInputFieldMapping.newBuilder()
            .setFieldPath("event_id.id")
            .setScalar(ScalarColumn.newBuilder().setColumn("event_id_column"))
            .build()
        labelerInputFieldMapping +=
          LabelerInputFieldMapping.newBuilder()
            .setFieldPath("profile_info.proprietary_id_space_1_user_info.user_id")
            .setScalar(ScalarColumn.newBuilder().setColumn("person_id_column"))
            .build()
      },
    )
    // Shared payload is top-level; MemoizedParams carries only the rank-index storage.
    rawImpressionUpload = UPLOAD
    vidLabelingJob = VID_LABELING_JOB
    modelLines += MODEL_LINE
    modelBlobPaths.put(MODEL_LINE, "file:///models/model.binpb")
    modelStorageParams =
      VidLabelerParamsKt.storageParams {
        gcsProjectId = "test-model-project"
        impressionsBlobPrefix = "file:///models"
      }
    memoizedParams =
      VidLabelerParamsKt.memoizedParams {
        vidRankMapStorageParams =
          VidLabelerParamsKt.storageParams {
            gcsProjectId = "test-project"
            impressionsBlobPrefix = "file:///rank-map/blobs"
          }
      }
  }

  /** Non-memoized (hash-only) params: top-level `vid_labeling_job` + bundled `model_lines`. */
  private fun nonMemoizedParams(): VidLabelerParams = vidLabelerParams {
    dataProvider = DATA_PROVIDER_NAME
    rawImpressionsStorageParams =
      VidLabelerParamsKt.storageParams {
        gcsProjectId = "test-project"
        impressionsBlobPrefix = "file:///raw-bucket/impressions"
      }
    vidLabeledImpressionsStorageParams =
      VidLabelerParamsKt.storageParams {
        gcsProjectId = "test-project"
        impressionsBlobPrefix = "file:///output-bucket/labeled"
      }
    modelLineConfigs.put(
      MODEL_LINE,
      VidLabelerParamsKt.modelLineConfig {
        labelerInputFieldMapping +=
          LabelerInputFieldMapping.newBuilder()
            .setFieldPath("event_id.id")
            .setScalar(ScalarColumn.newBuilder().setColumn("event_id_column"))
            .build()
      },
    )
    modelLines += MODEL_LINE
    modelBlobPaths.put(MODEL_LINE, "file:///models/model.binpb")
    modelStorageParams =
      VidLabelerParamsKt.storageParams {
        gcsProjectId = "test-model-project"
        impressionsBlobPrefix = "file:///models"
      }
    vidLabelingJob = VID_LABELING_JOB
  }

  private fun buildMessage(params: VidLabelerParams): com.google.protobuf.Any {
    return workItemParams { appParams = params.pack() }.pack()
  }

  private fun taskParams(): VidLabelerParams =
    memoizedParams().copy {
      vidLabeledImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "output-project"
          impressionsBlobPrefix = "gs://output-bucket/labeled"
        }
    }

  private fun stubLastOutWithEventDate() {
    val inputFile = "$UPLOAD/files/file-1"
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.SUCCEEDED
          etag = "etag-1"
          rawImpressionUploadFiles += inputFile
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
    )
    rawImpressionUploadFilesService.stub {
      onBlocking { getRawImpressionUploadFile(any()) } doReturn
        rawImpressionUploadFile {
          name = inputFile
          blobUri = "gs://raw-bucket/input.parquet"
          blobGeneration = 123L
        }
    }
    val parquetBlob =
      mock<ParquetStorageClient.ParquetBlob> {
        onBlocking { readKeyValueMetadata() } doReturn
          mapOf(RawImpressionFileMetadata.EVENT_DATE_KEY to "2026-06-30")
      }
    mockParquetStorageClient.stub { onBlocking { getBlob(any()) } doReturn parquetBlob }
  }

  private fun stubRegisteredEventDate() {
    rawImpressionUploadFilesService.stub {
      onBlocking { listRawImpressionUploadFiles(any()) } doReturn
        listRawImpressionUploadFilesResponse {
          rawImpressionUploadFiles += rawImpressionUploadFile {
            name = "$UPLOAD/files/file-1"
            eventDate =
              com.google.type.date {
                year = 2026
                month = 6
                day = 30
              }
          }
        }
    }
    workItemsService.stub {
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
        { invocation ->
          invocation.getArgument<CreateWorkItemRequest>(0).workItem
        }
    }
  }

  @Test
  fun `run excludes enum lookup input from encrypted Parquet failure diagnostics`() = runBlocking {
    assertParquetFailure(
      labelerInputFieldMapping {
        fieldPath = PRIVATE_GENDER_PATH
        enumLookup = enumLookup {
          column = "input"
          lookupTable["M"] = "GENDER_MALE"
        }
      },
      parquetValue { stringValue = PRIVATE_VALUE },
      PRIVATE_VALUE,
    )
  }

  @Test
  fun `run excludes age bucket input from encrypted Parquet failure diagnostics`() = runBlocking {
    assertParquetFailure(
      labelerInputFieldMapping {
        fieldPath = PRIVATE_AGE_PATH
        ageRange = ageRange {
          bucketLookup = bucketLookup {
            column = "input"
            bucketTable["18-24"] = ageBucket {
              minAge = 18
              maxAge = 24
            }
          }
        }
      },
      parquetValue { stringValue = PRIVATE_VALUE },
      PRIVATE_VALUE,
    )
  }

  @Test
  fun `run excludes scalar enum input from encrypted Parquet failure diagnostics`() = runBlocking {
    assertParquetFailure(
      privateScalar(PRIVATE_GENDER_PATH),
      parquetValue { stringValue = PRIVATE_VALUE },
      PRIVATE_VALUE,
    )
  }

  @Test
  fun `run excludes numeric input from encrypted Parquet failure diagnostics`() = runBlocking {
    assertParquetFailure(
      privateScalar("geo.country_id"),
      parquetValue { int64Value = 9876543210L },
      "9876543210",
    )
  }

  @Test
  fun `run excludes numeric age from encrypted Parquet failure diagnostics`() = runBlocking {
    assertParquetFailure(
      labelerInputFieldMapping {
        fieldPath = PRIVATE_AGE_PATH
        ageRange = ageRange { singleAgeColumn = "input" }
      },
      parquetValue { int64Value = -9876543210L },
      "-9876543210",
    )
  }

  @Test
  fun `run excludes wrapped dependency text after decrypting Parquet`() = runBlocking {
    assertParquetFailure(
      privateScalar("timestamp_usec"),
      parquetValue { int64Value = 1_500L },
      PRIVATE_VALUE,
      converterOverride =
        ImpressionConverter { _, _ ->
          throw IllegalStateException("Processing failed", IllegalArgumentException(PRIVATE_VALUE))
            .apply { addSuppressed(IllegalArgumentException(PRIVATE_VALUE)) }
        },
    )
  }

  @Test
  fun `run reports configured missing path before processing encrypted Parquet input`() =
    runBlocking {
      assertParquetFailure(
        privateScalar("CONFIGURED_MISSING_FIELD"),
        parquetValue { stringValue = PRIVATE_VALUE },
        PRIVATE_VALUE,
        expectedConfiguration = "CONFIGURED_MISSING_FIELD",
      )
    }

  private suspend fun assertParquetFailure(
    mapping: LabelerInputFieldMapping,
    value: ParquetValue,
    marker: String,
    converterOverride: ImpressionConverter? = null,
    expectedConfiguration: String? = null,
  ) = coroutineScope {
    val configuration =
      Configuration().apply {
        set("parquet.encryption.footer.key", "footer")
        set("parquet.encryption.column.keys", "column:input")
        set("parquet.encryption.plaintext.footer", "true")
      }
    val parquet =
      ParquetStorageClient(
        configuration,
        Path(tempFolder.root.toURI()),
        encryptionConfig =
          ParquetEncryptionConfig(
            kmsProvider = { kmsClient },
            keyMapping = mapOf("footer" to kekUri, "column" to kekUri),
          ),
      )
    val file = tempFolder.root.resolve("private-row.parquet")
    val row = parquetRow {
      columns["event_id_column"] = parquetValue { stringValue = "event-1" }
      columns["entity"] = parquetValue { stringValue = "campaign-1" }
      columns["input"] = value
    }
    parquet.writeBlob(file.name, flowOf(row.toByteString()), mapOf("event_date" to "2020-01-01"))
    val physicalBytes = file.readBytes().toString(Charsets.ISO_8859_1)
    assertThat(physicalBytes).doesNotContain(marker)
    val inputFile = rawImpressionUploadFile {
      name = "$UPLOAD/files/private-row"
      blobUri = file.toURI().toString()
      sizeBytes = file.length()
      blobGeneration = 1L
      eventDate =
        com.google.type.date {
          year = 2020
          month = 1
          day = 1
        }
    }
    rawImpressionUploadFilesService.stub {
      onBlocking { getRawImpressionUploadFile(any()) } doReturn inputFile
    }
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
          rawImpressionUploadFiles += inputFile.name
        }
    }
    val attempt = workItemAttempt {
      name = "workItems/private-parquet/workItemAttempts/attempt"
      state = WorkItemAttempt.State.ACTIVE
    }
    val stored = AtomicReference(attempt)
    workItemAttemptsService.stub {
      onBlocking { createWorkItemAttempt(any()) } doReturn attempt
      onBlocking { failWorkItemAttempt(any()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<FailWorkItemAttemptRequest>(0)
          stored.set(
            attempt.copy {
              state = WorkItemAttempt.State.FAILED
              errorMessage = request.errorMessage
            }
          )
          stored.get()
        }
      onBlocking { getWorkItemAttempt(any()) } doAnswer { stored.get() }
    }
    val messages = Channel<QueueSubscriber.QueueMessage<WorkItem>>(1)
    val subscriber =
      object : QueueSubscriber {
        @Suppress("UNCHECKED_CAST")
        override fun <T : Message> subscribe(
          subscriptionId: String,
          parser: Parser<T>,
        ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> =
          messages as ReceiveChannel<QueueSubscriber.QueueMessage<T>>

        override fun close() {
          messages.close()
        }
      }
    val populationWriter =
      PopulationAttributeWriter(
        TestEvent.getDescriptor(),
        populationSpec {
          subpopulations +=
            PopulationSpecKt.subPopulation {
              attributes +=
                com.google.protobuf.Any.pack(
                  person {
                    gender = Person.Gender.FEMALE
                    ageGroup = Person.AgeGroup.YEARS_35_TO_54
                    socialGradeGroup = Person.SocialGradeGroup.C2_D_E
                  }
                )
              vidRanges +=
                PopulationSpecKt.vidRange {
                  startVid = 1L
                  endVidInclusive = 1_000L
                }
            }
        },
      )
    val converted = AtomicBoolean(false)
    val delegate =
      converterOverride ?: ParquetImpressionConverter(TestEvent.getDescriptor(), populationWriter)
    val app =
      createApp(
        queueSubscriber = subscriber,
        parquetStorageClient = parquet,
        converter =
          ImpressionConverter { event, config ->
            converted.set(true)
            assertThat(event.row.getValue("input")).isEqualTo(value)
            delegate.convert(event, config)
          },
      )
    val params =
      nonMemoizedParams().copy {
        modelLineConfigs[MODEL_LINE] =
          modelLineConfigs.getValue(MODEL_LINE).copy {
            eventTemplateVersion = 1
            labelerInputFieldMapping += mapping
            requiredEntityKeyFieldMapping["campaign"] = "entity"
          }
      }
    val disposition = CompletableDeferred<String>()
    val consumer =
      object : MessageConsumer {
        override fun ack() {
          disposition.complete("ack")
        }

        override fun nack() {
          disposition.complete("nack")
        }
      }
    messages.send(
      QueueSubscriber.QueueMessage(
        body =
          workItem {
            name = "workItems/private-parquet"
            generation = 1L
            workItemParams = buildMessage(params)
          },
        consumer = consumer,
        ackId = "private-parquet",
      )
    )
    val job = launch { app.run() }
    try {
      assertThat(disposition.await()).isEqualTo("nack")
    } finally {
      job.cancelAndJoin()
      subscriber.close()
    }
    val request = argumentCaptor<FailWorkItemAttemptRequest>()
    verifyBlocking(workItemAttemptsService) { failWorkItemAttempt(request.capture()) }
    if (expectedConfiguration == null) {
      assertThat(converted.get()).isTrue()
    } else {
      assertThat(converted.get()).isFalse()
    }
    assertThat(request.firstValue.errorMessage).doesNotContain(marker)
    assertThat(request.firstValue.errorMessage).isNotEmpty()
    if (converterOverride == null) {
      assertThat(request.firstValue.errorMessage).contains("ValidationFailure")
      if (expectedConfiguration == null) {
        assertThat(request.firstValue.errorMessage).contains("field=")
      } else {
        assertThat(request.firstValue.errorMessage).contains(expectedConfiguration)
        assertThat(request.firstValue.errorMessage).contains("missing_segment=")
      }
    } else {
      assertThat(request.firstValue.errorMessage).contains("IllegalStateException")
    }
    val readBack =
      workItemAttemptsStub.getWorkItemAttempt(getWorkItemAttemptRequest { name = attempt.name })
    assertThat(readBack.errorMessage).isEqualTo(request.firstValue.errorMessage)
    assertThat(readBack.errorMessage).doesNotContain(marker)
    if (expectedConfiguration != null) {
      assertThat(readBack.errorMessage).contains(expectedConfiguration)
      assertThat(logRecords.joinToString("\n") { SimpleFormatter().format(it) })
        .contains(expectedConfiguration)
    }

    assertThat(logRecords.joinToString("\n") { SimpleFormatter().format(it) })
      .doesNotContain(marker)
    assertThat(logRecords.joinToString("\n") { SimpleFormatter().format(it) })
      .contains("Error processing message")
    assertThat(spanExporter.finishedSpanItems.joinToString()).doesNotContain(marker)
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobFailed(any()) }
  }

  private fun privateScalar(path: String): LabelerInputFieldMapping = labelerInputFieldMapping {
    fieldPath = path
    scalar = scalarColumn { column = "input" }
  }

  private fun stringInputFooter() =
    ParquetStorageClient.ParquetFooter(
      keyValueMetadata = mapOf(RawImpressionFileMetadata.EVENT_DATE_KEY to "2026-06-30"),
      schema =
        MessageTypeParser.parseMessageType(
          """
          message impressions {
            required binary event_id_column (STRING);
            required binary person_id_column (STRING);
          }
          """
            .trimIndent()
        ),
    )

  private fun stubCollisionParquetInput() {
    val columns =
      mapOf(
        "event_id_column" to parquetValue { stringValue = "event" },
        "person_id_column" to parquetValue { stringValue = "person" },
      )
    val blob =
      mock<ParquetStorageClient.ParquetBlob> {
        on { readRows() } doReturn flowOf(columns)
        onBlocking { readSchema() } doReturn columns.mapValues { it.value.kindCase }
      }
    mockParquetStorageClient.stub {
      onBlocking { getBlob(any()) } doReturn blob
      onBlocking { readFooter(any()) } doReturn stringInputFooter()
    }
  }

  @Test
  fun `sidecar collisions replay Mark without sibling scans while partial jobs finish`() =
    runBlocking<Unit> {
      val expectedRequestId = RequestIds.forMarkVidLabelingJobSucceeded(VID_LABELING_JOB)
      for (memoized in listOf(false, true)) {
        clearInvocations(vidLabelingJobsService, workItemsService)
        if (memoized) seedRankIndexBlob()
        tempFolder.root.resolve("output-bucket").mkdirs()
        val fileName = "$UPLOAD/rawImpressionUploadFiles/file1"
        val eventDate =
          com.google.type.date {
            year = 2026
            month = 6
            day = 30
          }
        stubCollisionParquetInput()
        rawImpressionUploadFilesService.stub {
          onBlocking { getRawImpressionUploadFile(any()) } doReturn
            rawImpressionUploadFile {
              name = fileName
              blobUri = "file:///raw-bucket/input.parquet"
              this.eventDate = eventDate
            }
        }
        val writer =
          mock<PopulationAttributeWriter> {
            on { apply(any(), any()) } doReturn
              com.google.protobuf.Any.pack(TestEvent.getDefaultInstance())
          }
        val converter = ImpressionConverter { _, _ ->
          ConvertedImpression(
            LabelerInput.newBuilder()
              .setTimestampUsec(Instant.parse("2026-06-30T00:00:01Z").epochSecond * 1_000_000L)
              .build(),
            { TestEvent.getDefaultInstance() },
            listOf(
              LabeledImpressionKt.entityKey {
                entityType = "household"
                entityId = "h1"
              }
            ),
            writer,
          )
        }
        mockVidAssigner.stub {
          on { assign(any()) } doReturn
            LabelerOutput.newBuilder()
              .addPeople(VirtualPersonActivity.newBuilder().setVirtualPersonId(42L))
              .build()
        }
        fun job(stateValue: VidLabelingJob.State) = vidLabelingJob {
          name = VID_LABELING_JOB
          state = stateValue
          etag = "etag"
          createTime = com.google.protobuf.util.Timestamps.fromSeconds(10L)
          updateTime = com.google.protobuf.util.Timestamps.fromSeconds(20L)
          rawImpressionUploadFiles += fileName
        }
        vidLabelingJobsService.stub {
          onBlocking { getVidLabelingJob(any()) } doReturn job(VidLabelingJob.State.CREATED)
          onBlocking { markVidLabelingJobSucceeded(any()) } doAnswer
            {
              val request = it.getArgument<MarkVidLabelingJobSucceededRequest>(0)
              check(request.name == VID_LABELING_JOB && request.requestId == expectedRequestId) {
                "Only the original successful Mark request can be replayed"
              }
              markVidLabelingJobSucceededResponse {}
            }
        }
        val params = if (memoized) memoizedParams() else nonMemoizedParams()
        createApp(converter = converter).runWork(buildMessage(params))
        val originalMark = argumentCaptor<MarkVidLabelingJobSucceededRequest>()
        verifyBlocking(vidLabelingJobsService) {
          markVidLabelingJobSucceeded(originalMark.capture())
        }
        val originalRequest = originalMark.firstValue
        assertThat(originalRequest.requestId).isEqualTo(expectedRequestId)
        for (completed in listOf(true, false)) {
          clearInvocations(vidLabelingJobsService)
          var gets = 0
          vidLabelingJobsService.stub {
            onBlocking { getVidLabelingJob(any()) } doAnswer
              {
                job(
                  if (gets++ == 0 || !completed) VidLabelingJob.State.CREATED
                  else VidLabelingJob.State.SUCCEEDED
                )
              }
          }
          rawImpressionUploadModelLinesService.stub {
            onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
              listRawImpressionUploadModelLinesResponse {
                rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                  name = PARENT_NAME
                  cmmsModelLine = MODEL_LINE
                  state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
                  poolOffsets += 0L
                }
              }
          }
          createApp(converter = converter).runWork(buildMessage(params))
          val replayMark = argumentCaptor<MarkVidLabelingJobSucceededRequest>()
          verifyBlocking(vidLabelingJobsService, times(1)) {
            markVidLabelingJobSucceeded(replayMark.capture())
          }
          assertThat(replayMark.firstValue.requestId).isEqualTo(originalRequest.requestId)
          assertThat(replayMark.firstValue.name).isEqualTo(originalRequest.name)
          assertThat(gets).isEqualTo(2)
          verifyBlocking(vidLabelingJobsService, never()) { listVidLabelingJobs(any()) }
        }
        // Siblings may finish after the first mark. The saved Mark response remains empty;
        // the worker must use it without enumerating siblings or guessing from their timestamps.
        vidLabelingJobsService.stub {
          onBlocking { listVidLabelingJobs(any()) } doAnswer
            {
              error("Collision replay must not list sibling jobs")
            }
        }
        for (completed in listOf(true, false)) {
          clearInvocations(vidLabelingJobsService)
          var gets = 0
          vidLabelingJobsService.stub {
            onBlocking { getVidLabelingJob(any()) } doAnswer
              {
                job(
                  if (gets++ == 0 || !completed) VidLabelingJob.State.CREATED
                  else VidLabelingJob.State.SUCCEEDED
                )
              }
          }
          rawImpressionUploadModelLinesService.stub {
            onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
              listRawImpressionUploadModelLinesResponse {
                rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                  name = PARENT_NAME
                  cmmsModelLine = MODEL_LINE
                  state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
                  poolOffsets += 0L
                }
              }
          }
          val collisionConverter = ImpressionConverter { _, _ ->
            throw org.wfanet.measurement.storage.BlobChangedException("immutable data collision")
          }
          if (completed) createApp(converter = collisionConverter).runWork(buildMessage(params))
          else
            assertFailsWith<org.wfanet.measurement.storage.BlobChangedException> {
              createApp(converter = collisionConverter).runWork(buildMessage(params))
            }
          verifyBlocking(vidLabelingJobsService, times(if (completed) 1 else 0)) {
            markVidLabelingJobSucceeded(any())
          }
          verifyBlocking(vidLabelingJobsService, never()) { listVidLabelingJobs(any()) }
          verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobFailed(any()) }
        }
        // Original last-out responsibility cannot revive a parent that subsequently failed.
        clearInvocations(
          vidLabelingJobsService,
          workItemsService,
          rawImpressionUploadModelLinesService,
        )
        var failedParentGets = 0
        vidLabelingJobsService.stub {
          onBlocking { getVidLabelingJob(any()) } doAnswer
            {
              job(
                if (failedParentGets++ == 0) VidLabelingJob.State.CREATED
                else VidLabelingJob.State.SUCCEEDED
              )
            }
          onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
            markVidLabelingJobSucceededResponse {
              vidLabelingJob = job(VidLabelingJob.State.SUCCEEDED)
              lastVidLabelingJobResult =
                MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
                  completedModelLines += MODEL_LINE
                }
            }
        }
        rawImpressionUploadModelLinesService.stub {
          onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
            listRawImpressionUploadModelLinesResponse {
              rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                name = PARENT_NAME
                cmmsModelLine = MODEL_LINE
                etag = "failed-parent-etag"
                state = RawImpressionUploadModelLine.State.FAILED
                poolOffsets += 0L
              }
            }
        }
        createApp(converter = converter).runWork(buildMessage(params))
        val failedReplay = argumentCaptor<MarkVidLabelingJobSucceededRequest>()
        verifyBlocking(vidLabelingJobsService) {
          markVidLabelingJobSucceeded(failedReplay.capture())
        }
        assertThat(failedReplay.firstValue.requestId).isEqualTo(originalRequest.requestId)
        assertThat(failedParentGets).isEqualTo(2)
        verifyBlocking(vidLabelingJobsService, never()) { listVidLabelingJobs(any()) }
        verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
        verifyBlocking(rawImpressionUploadModelLinesService, never()) {
          markRawImpressionUploadModelLineAvailabilitySyncing(any())
        }
        assertThat(
            tempFolder.root
              .walkTopDown()
              .filter { it.isFile && (it.name == "done" || it.name.startsWith("done-")) }
              .toList()
          )
          .isEmpty()

        // A decryptable pair with unusable metadata cannot complete an unfinished job.
        val metadataFile =
          tempFolder.root.walkTopDown().single { it.isFile && it.name.endsWith(".metadata.binpb") }
        val original =
          org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails.parseFrom(
            metadataFile.readBytes()
          )
        metadataFile.writeBytes(original.toBuilder().clearInterval().build().toByteArray())
        clearInvocations(vidLabelingJobsService)
        vidLabelingJobsService.stub {
          onBlocking { getVidLabelingJob(any()) } doReturn job(VidLabelingJob.State.CREATED)
        }
        assertFailsWith<IllegalArgumentException> {
          createApp(converter = converter).runWork(buildMessage(params))
        }
        verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
        metadataFile.writeBytes(original.toByteArray())
      }
    }

  @Test
  fun `runWork marks job succeeded`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
        }
    }

    val app = createApp()
    app.runWork(buildMessage(memoizedParams()))

    val captor = argumentCaptor<MarkVidLabelingJobSucceededRequest>()
    verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(captor.capture()) }
    assertThat(captor.firstValue.name).isEqualTo(VID_LABELING_JOB)
    assertThat(captor.firstValue.etag).isEqualTo("etag-1")
    assertThat(captor.firstValue.requestId).isNotEmpty()
    // Not last-job-out: no model line completed, so no transition and no done blob.
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    val span = spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label" }
    assertThat(span.attributes.get(VidLabelingTraceAttributes.PIPELINE_PHASE)).isEqualTo("phase2")
    assertThat(span.attributes.get(VidLabelingTraceAttributes.VID_LABELING_JOB_NAME))
      .isEqualTo(VID_LABELING_JOB)
    assertThat(span.attributes.get(VidLabelingTraceAttributes.LABEL_ROUTE)).isEqualTo("memoized")
    assertThat(span.attributes.get(VidLabelingTraceAttributes.MODEL_LINE_NAMES))
      .containsExactly(MODEL_LINE)
    assertThat(span.attributes.get(VidLabelingTraceAttributes.LABEL_INPUT_FILE_COUNT)).isEqualTo(0L)
    assertThat(span.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("succeeded")
    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    assertThat(finalizeSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("not_last_out")
    val jobEvent = finalizeSpan.events.single { it.name == "edpa.vid_labeling.label.job_succeeded" }
    assertThat(jobEvent.attributes.get(VidLabelingTraceAttributes.VID_LABELING_JOB_NAME))
      .isEqualTo(VID_LABELING_JOB)
    val completionLog =
      logRecords.single { it.message.contains("event=edpa.vid_labeling.label_completed ") }
    assertThat(completionLog.message).contains("xmm.lifecycle.stage=label")
  }

  @Test
  fun `runWork accepts completed zero membership labeling without rank indexes`() = runBlocking {
    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.LABELING
            poolAssignmentComplete = true
          }
        }
    }
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob { name = VID_LABELING_JOB }
        }
    }
    createApp().runWork(buildMessage(memoizedParams()))
    verifyBlocking(rankIndexBlobsService, never()) { listRankIndexBlobs(any()) }
    verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(any()) }
  }

  private fun stubCompletedPhase0(
    offsets: List<Long> = emptyList(),
    state: RawImpressionUploadModelLine.State = RawImpressionUploadModelLine.State.LABELING,
    withDate: Boolean = false,
    withCompletion: Boolean = true,
  ) {
    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            this.state = state
            poolOffsets += offsets
            poolAssignmentComplete = withCompletion
            if (withDate)
              maxEventDate =
                com.google.type.date {
                  year = 2026
                  month = 6
                  day = 30
                }
          }
        }
    }
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          this.state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob { name = VID_LABELING_JOB }
        }
    }
  }

  @Test
  fun `runWork encrypts ordinary output with the configured labeled-output KEK`() =
    runBlocking<Unit> {
      stubCompletedPhase0()
      val inputFile = "$UPLOAD/files/ordinary"
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doReturn
          vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.CREATED
            etag = "etag-1"
            rawImpressionUploadFiles += inputFile
          }
      }
      rawImpressionUploadFilesService.stub {
        onBlocking { getRawImpressionUploadFile(any()) } doReturn
          rawImpressionUploadFile {
            name = inputFile
            blobUri = "gs://raw-bucket/ordinary.parquet"
            blobGeneration = 1L
          }
      }
      val row = parquetRow {
        columns["event_id_column"] = parquetValue { stringValue = "ordinary-event" }
        columns["person_id_column"] = parquetValue { stringValue = "ordinary" }
      }
      val blob =
        mock<ParquetStorageClient.ParquetBlob> {
          onBlocking { readSchema() } doReturn
            mapOf(
              "event_id_column" to ParquetValue.KindCase.STRING_VALUE,
              "person_id_column" to ParquetValue.KindCase.STRING_VALUE,
            )
          onBlocking { readRows() } doReturn flowOf(row.columnsMap)
        }
      mockParquetStorageClient.stub {
        onBlocking { getBlob(any()) } doReturn blob
        onBlocking { readFooter(any()) } doReturn stringInputFooter()
      }
      val attributes =
        PopulationAttributeWriter(
          TestEvent.getDescriptor(),
          populationSpec {
            subpopulations +=
              PopulationSpecKt.subPopulation {
                attributes +=
                  com.google.protobuf.Any.pack(
                    person {
                      gender = Person.Gender.FEMALE
                      ageGroup = Person.AgeGroup.YEARS_35_TO_54
                      socialGradeGroup = Person.SocialGradeGroup.C2_D_E
                    }
                  )
                vidRanges +=
                  PopulationSpecKt.vidRange {
                    startVid = 1L
                    endVidInclusive = 100L
                  }
              }
          },
        )
      val converter = ImpressionConverter { _, _ ->
        ConvertedImpression(
          labelerInput = LabelerInput.newBuilder().setTimestampUsec(1782777600000000L).build(),
          buildEvent = { TestEvent.getDefaultInstance() },
          entityKeys =
            listOf(
              LabeledImpressionKt.entityKey {
                entityType = "person"
                entityId = "ordinary"
              }
            ),
          populationAttributeWriter = attributes,
        )
      }
      val assigner =
        object : VidAssigner {
          override fun assign(input: LabelerInput): LabelerOutput {
            assertThat(input.rankAssignmentsCount).isEqualTo(0)
            return LabelerOutput.newBuilder()
              .addPeople(VirtualPersonActivity.newBuilder().setVirtualPersonId(42L))
              .build()
          }
        }
      tempFolder.root.resolve("output-bucket").mkdirs()
      createApp(converter = converter, loadAssigner = { _, _ -> assigner })
        .runWork(buildMessage(memoizedParams()))
      val metadataFile =
        tempFolder.root.walkTopDown().single { it.isFile && it.name.endsWith(".metadata.binpb") }
      val details = BlobDetails.parseFrom(metadataFile.readBytes())
      assertThat(details.encryptedDek.kekUri).isEqualTo(kekUri)
      val parsed = SelectedStorageClient.parseBlobUri(details.blobUri)
      val client =
        SelectedStorageClient(parsed, tempFolder.root, null)
          .withEnvelopeEncryption(kmsClient, kekUri, details.encryptedDek.ciphertext)
      val impressions =
        MesosRecordIoStorageClient(client).getBlob(parsed.key)!!.read().toList().map {
          LabeledImpression.parseFrom(it)
        }
      assertThat(impressions).hasSize(1)
      assertThat(impressions.single().vid).isEqualTo(42L)
      assertThat(impressions.single().entityKeysList.single().entityId).isEqualTo("ordinary")
      verifyBlocking(rankIndexBlobsService, never()) { listRankIndexBlobs(any()) }
    }

  @Test
  fun `runWork completes empty work without merged encryption material`() = runBlocking {
    stubCompletedPhase0()
    createApp().runWork(buildMessage(memoizedParams()))
    verifyBlocking(rankIndexBlobsService, never()) { listRankIndexBlobs(any()) }
    verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork rejects empty completion with no configured output KEK`() = runBlocking {
    stubCompletedPhase0()
    val error =
      assertFailsWith<IllegalArgumentException> {
        createApp(encryptKekUris = emptyMap()).runWork(buildMessage(memoizedParams()))
      }
    assertThat(error).hasMessageThat().contains("encrypt KEK URI not found")
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork rejects empty configured output KEK`() = runBlocking {
    stubCompletedPhase0()
    val error =
      assertFailsWith<IllegalArgumentException> {
        createApp(encryptKekUris = mapOf(DATA_PROVIDER_NAME to ""))
          .runWork(buildMessage(memoizedParams()))
      }
    assertThat(error).hasMessageThat().contains("KEK URI")
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork rejects empty completion with an inconsistent ranked date`() = runBlocking {
    stubCompletedPhase0(withDate = true)
    val error =
      assertFailsWith<IllegalStateException> { createApp().runWork(buildMessage(memoizedParams())) }
    assertThat(error).hasMessageThat().contains("ranked event date")
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork waits for the empty completion parent to enter labeling`() = runBlocking {
    stubCompletedPhase0(state = RawImpressionUploadModelLine.State.POOL_ASSIGNING)
    val error =
      assertFailsWith<IllegalStateException> { createApp().runWork(buildMessage(memoizedParams())) }
    assertThat(error).hasMessageThat().contains("requires LABELING")
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork does not label a failed empty completion`() = runBlocking {
    stubCompletedPhase0(state = RawImpressionUploadModelLine.State.FAILED)
    assertFailsWith<IllegalStateException> { createApp().runWork(buildMessage(memoizedParams())) }
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork does not infer empty completion from absent rank indexes`() = runBlocking {
    stubCompletedPhase0(withCompletion = false)
    val error =
      assertFailsWith<IllegalStateException> { createApp().runWork(buildMessage(memoizedParams())) }
    assertThat(error).hasMessageThat().contains("No expected ranked subpools")
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
  }

  @Test
  fun `runWork rejects a missing daily index even when another expected subpool is present`() =
    runBlocking {
      seedRankIndexBlob()
      stubCompletedPhase0(offsets = listOf(0L, 7L), withDate = true)
      val error =
        assertFailsWith<IllegalStateException> {
          createApp().runWork(buildMessage(memoizedParams()))
        }
      assertThat(error)
        .hasMessageThat()
        .contains("Missing DAY_ONLY rank-index blobs for pool offsets [7]")
      verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
    }

  @Test
  fun `runWork checks required offsets before reusing the cached index`() =
    runBlocking<Unit> {
      seedRankIndexBlob()
      stubCompletedPhase0(offsets = listOf(0L), withDate = true)
      val app = createApp()
      app.runWork(buildMessage(memoizedParams()))
      stubCompletedPhase0(offsets = listOf(0L, 7L), withDate = true)
      val error =
        assertFailsWith<IllegalStateException> { app.runWork(buildMessage(memoizedParams())) }
      assertThat(error)
        .hasMessageThat()
        .contains("Missing DAY_ONLY rank-index blobs for pool offsets [7]")
      verifyBlocking(vidLabelingJobsService, times(1)) { markVidLabelingJobSucceeded(any()) }
    }

  @Test
  fun `runWork labels the non-memoized path and marks job succeeded`() =
    runBlocking<Unit> {
      // No rank index is seeded: the non-memoized (hash-only) path reads no RankIndexBlob and wraps
      // its labeled output with the EDP's KEK from encryptKekUris instead.
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doReturn
          vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.CREATED
            etag = "etag-1"
          }
        onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
          markVidLabelingJobSucceededResponse {
            vidLabelingJob = vidLabelingJob {
              name = VID_LABELING_JOB
              state = VidLabelingJob.State.SUCCEEDED
            }
          }
      }
      val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()

      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { meterProvider ->
        val app =
          createApp(
            rpcThrottlers = recordingThrottlers.throttlers,
            metrics = VidLabelerAppMetrics(meterProvider.get("test")),
          )
        app.runWork(buildMessage(nonMemoizedParams()))

        assertWorkItemDurationMetrics(reader.collectAllMetrics().associateBy { it.name }, null)
      }

      val captor = argumentCaptor<MarkVidLabelingJobSucceededRequest>()
      verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(captor.capture()) }
      assertThat(captor.firstValue.name).isEqualTo(VID_LABELING_JOB)
      assertThat(captor.firstValue.etag).isEqualTo("etag-1")
      assertThat(captor.firstValue.requestId).isNotEmpty()
      // Not last-job-out: no model line completed, so no transition.
      verifyBlocking(rawImpressionUploadModelLinesService, never()) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
      assertThat(recordingThrottlers.kingdom.invocationCount).isEqualTo(0)
      assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(1)
      assertThat(recordingThrottlers.metadataWrite.invocationCount).isEqualTo(1)
      assertThat(recordingThrottlers.controlPlane.invocationCount).isEqualTo(0)
      val span = spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label" }
      assertThat(span.attributes.get(VidLabelingTraceAttributes.LABEL_ROUTE))
        .isEqualTo("non_memoized")
      assertThat(span.attributes.get(VidLabelingTraceAttributes.MODEL_LINE_NAMES))
        .containsExactly(MODEL_LINE)
    }

  @Test
  fun `runWork on last-job-out completes model line`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
    )
    stubRegisteredEventDate()

    // FileSystemStorageClient requires the bucket directory to pre-exist (GCS buckets always do).
    tempFolder.root.resolve("output-bucket").mkdirs()
    val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()

    val app =
      createApp(
        rpcThrottlers = recordingThrottlers.throttlers,
        writeGcsObject = { _, _, _, _ -> 321L },
      )
    app.runWork(buildMessage(taskParams()))

    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    assertThat(recordingThrottlers.kingdom.invocationCount).isEqualTo(0)
    assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(6)
    assertThat(recordingThrottlers.metadataWrite.invocationCount).isEqualTo(2)
    assertThat(recordingThrottlers.controlPlane.invocationCount).isEqualTo(1)
  }

  @Test
  fun `runWork records GCS done object generation`() = runBlocking {
    stubLastOutWithEventDate()
    val app = createApp(writeGcsObject = { _, _, _, _ -> 321L })

    app.runWork(buildMessage(taskParams()))

    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    val doneEvent = finalizeSpan.events.single { it.name == "edpa.vid_labeling.label.done_object" }
    assertThat(doneEvent.attributes.get(VidLabelingTraceAttributes.GCS_OBJECT_GENERATION))
      .isEqualTo(321L)
    val doneLog =
      logRecords.single {
        it.message.contains("event=edpa.vid_labeling.label.done_object ") &&
          it.message.contains("xmm.outcome=written")
      }
    assertThat(doneLog.message).contains("xmm.gcs.object.generation=321")
    assertThat(doneLog.message).doesNotContain("gs://output-bucket")
    val doneUri =
      LabeledImpressionsBlobKeys.forDoneUri(
        "gs://output-bucket/labeled",
        UPLOAD,
        MODEL_LINE,
        LocalDate.of(2026, 6, 30),
      )
    val ordinaryLog = logRecords.single { it.message.startsWith("Wrote done marker path_hash=") }
    assertThat(ordinaryLog.message).contains(VidLabelingTraceAttributes.gcsObjectPathHash(doneUri))
    assertThat(ordinaryLog.message).contains("generation=321")
    assertThat(logRecords.any { doneUri in it.message }).isFalse()
  }

  @Test
  fun `runWork omits done URI when object creation time is unavailable`() = runBlocking {
    stubLastOutWithEventDate()
    val doneUri =
      LabeledImpressionsBlobKeys.forDoneUri(
        "gs://output-bucket/labeled",
        UPLOAD,
        MODEL_LINE,
        LocalDate.of(2026, 6, 30),
      )

    val error =
      assertFailsWith<IllegalArgumentException> {
        createApp(
            writeGcsObject = { _, _, _, _ -> 321L },
            getGcsObjectCreateTime = { _, _, _, _ -> null },
          )
          .runWork(buildMessage(taskParams()))
      }

    assertThat(error).hasMessageThat().contains("generation 321")
    assertThat(error)
      .hasMessageThat()
      .contains(VidLabelingTraceAttributes.gcsObjectPathHash(doneUri))
    assertThat(error).hasMessageThat().doesNotContain(doneUri)
    assertThat(logRecords.any { doneUri in it.message }).isFalse()
  }

  @Test
  fun `runWork preserves a filesystem marker after its committed handoff response is lost`() =
    runBlocking<Unit> {
      stubLastOutWithEventDate()
      tempFolder.root.resolve("output-bucket").mkdirs()
      val requests = mutableListOf<CreateWorkItemRequest>()
      var existing: WorkItem? = null
      workItemsService.stub {
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<CreateWorkItemRequest>(0)
            requests += request
            if (existing != null) throw Status.ALREADY_EXISTS.asException()
            existing =
              request.workItem.copy {
                name = "workItems/" + request.workItemId
                state = WorkItem.State.QUEUED
                generation = 1L
              }
            throw Status.UNAVAILABLE.asException()
          }
        onBlocking { getWorkItem(any()) } doAnswer
          {
            existing ?: throw Status.NOT_FOUND.asException()
          }
      }
      val app = createApp()
      assertFailsWith<StatusException> { app.runWork(buildMessage(memoizedParams())) }
      val marker =
        tempFolder.root.resolve(
          "output-bucket/labeled/" +
            LabeledImpressionsBlobKeys.forDone(UPLOAD, MODEL_LINE, LocalDate.of(2026, 6, 30))
        )
      assertThat(marker.exists()).isTrue()
      val generation = marker.lastModified()
      assertThat(generation).isGreaterThan(0L)
      val original = checkNotNull(existing)

      stubLastOutWithEventDate()
      app.runWork(buildMessage(memoizedParams()))

      assertThat(marker.lastModified()).isEqualTo(generation)
      assertThat(existing).isEqualTo(original)
      assertThat(requests).hasSize(2)
      assertThat(requests.map { it.workItemId }.toSet()).hasSize(1)
      assertThat(
          requests.map {
            it.workItem.workItemParams
              .unpack(WorkItem.WorkItemParams::class.java)
              .dataPathParams
              .generation
          }
        )
        .containsExactly(generation, generation)
      assertThat(logRecords.count { it.message.startsWith("Wrote done marker ") }).isEqualTo(1)
    }

  @Test
  fun `runWork preserves a GCS marker while a committed handoff lookup is unavailable`() =
    runBlocking<Unit> {
      stubLastOutWithEventDate()
      var existing: WorkItem? = null
      var generation: Long? = null
      var unavailableLookup = false
      var writes = 0
      val requests = mutableListOf<CreateWorkItemRequest>()
      workItemsService.stub {
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<CreateWorkItemRequest>(0)
            requests += request
            if (existing != null) throw Status.ALREADY_EXISTS.asException()
            existing =
              request.workItem.copy {
                name = "workItems/" + request.workItemId
                state = WorkItem.State.QUEUED
                this.generation = 1L
              }
            throw Status.UNAVAILABLE.asException()
          }
        onBlocking { getWorkItem(any()) } doAnswer
          {
            if (unavailableLookup) throw Status.UNAVAILABLE.asException()
            existing ?: throw Status.NOT_FOUND.asException()
          }
      }
      val app =
        createApp(
          getGcsObjectGeneration = { _, _, _ -> generation },
          writeGcsObject = { _, _, _, expected ->
            assertThat(expected).isEqualTo(0L)
            writes++
            generation = 321L
            321L
          },
        )
      assertFailsWith<StatusException> { app.runWork(buildMessage(taskParams())) }
      val original = checkNotNull(existing)
      unavailableLookup = true
      stubLastOutWithEventDate()
      assertFailsWith<StatusException> { app.runWork(buildMessage(taskParams())) }

      unavailableLookup = false
      stubLastOutWithEventDate()
      app.runWork(buildMessage(taskParams()))

      assertThat(writes).isEqualTo(1)
      assertThat(generation).isEqualTo(321L)
      assertThat(existing).isEqualTo(original)
      assertThat(requests).hasSize(2)
      assertThat(requests.map { it.workItemId }.toSet()).hasSize(1)
      assertThat(
          requests.map {
            it.workItem.workItemParams
              .unpack(WorkItem.WorkItemParams::class.java)
              .dataPathParams
              .generation
          }
        )
        .containsExactly(321L, 321L)
    }

  @Test
  fun `runWork records file-system done object generation`() = runBlocking {
    stubLastOutWithEventDate()
    tempFolder.root.resolve("output-bucket").mkdirs()
    val app = createApp()

    app.runWork(buildMessage(memoizedParams()))

    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    val doneEvent = finalizeSpan.events.single { it.name == "edpa.vid_labeling.label.done_object" }
    assertThat(doneEvent.attributes.get(VidLabelingTraceAttributes.GCS_OBJECT_GENERATION))
      .isGreaterThan(0L)
  }

  @Test
  fun `runWork skips relabel but still marks succeeded when job already SUCCEEDED`() = runBlocking {
    // No seedRankIndexBlob(): the already-SUCCEEDED branch skips label(), so MemoizedRankIndex.load
    // is never invoked. The idempotent mark + last-job-out recovery must still run.
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.SUCCEEDED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
    )

    tempFolder.root.resolve("output-bucket").mkdirs()

    val app = createApp()
    app.runWork(buildMessage(memoizedParams()))

    // The (mocked) converter would throw if label() ran; reaching here proves relabel was skipped.
    verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    val span = spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label" }
    assertThat(span.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("missing")
    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    assertThat(finalizeSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("missing")
    assertThat(finalizeSpan.attributes.get(VidLabelingTraceAttributes.LABEL_EXPECTED_FINALIZATIONS))
      .isEqualTo(1L)
    assertThat(finalizeSpan.attributes.get(VidLabelingTraceAttributes.LABEL_DONE_OBJECTS_WRITTEN))
      .isEqualTo(0L)
    assertThat(finalizeSpan.attributes.get(VidLabelingTraceAttributes.LABEL_PARENTS_COMPLETED))
      .isEqualTo(0L)
  }

  @Test
  fun `runWork ensures availability WorkItem for GCS done object`() = runBlocking {
    stubLastOutWithEventDate()
    val capturedProject = AtomicReference<String?>()
    val capturedBlobInfo = AtomicReference<BlobInfo>()
    val capturedContent = AtomicReference<ByteArray>()
    val workItemEnsured = AtomicBoolean(false)
    val availabilitySyncing = AtomicBoolean(false)
    val params = taskParams()
    workItemsService.stub {
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
        { invocation ->
          check(availabilitySyncing.get())
          val request = invocation.getArgument<CreateWorkItemRequest>(0)
          workItemEnsured.set(true)
          request.workItem
            .toBuilder()
            .setName("workItems/${request.workItemId}")
            .setState(WorkItem.State.QUEUED)
            .setGeneration(1L)
            .build()
        }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doAnswer
        {
          check(capturedBlobInfo.get() != null)
          check(!workItemEnsured.get())
          availabilitySyncing.set(true)
          rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          }
        }
    }
    val app =
      createApp(
        writeGcsObject = { projectId, blobInfo, content, _ ->
          capturedProject.set(projectId)
          capturedBlobInfo.set(blobInfo)
          capturedContent.set(content)
          321L
        }
      )

    app.runWork(buildMessage(params))

    val doneBlobUri =
      LabeledImpressionsBlobKeys.forDoneUri(
        "gs://output-bucket/labeled",
        UPLOAD,
        MODEL_LINE,
        LocalDate.of(2026, 6, 30),
      )
    assertThat(capturedProject.get()).isEqualTo("output-project")
    val blobInfo = capturedBlobInfo.get()
    assertThat(blobInfo.blobId.bucket).isEqualTo("output-bucket")
    assertThat(blobInfo.blobId.name).isEqualTo(doneBlobUri.substringAfter("gs://output-bucket/"))
    assertThat(capturedContent.get()).isEmpty()
    assertThat(blobInfo.metadata.orEmpty()).isEmpty()
    val request = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService) { createWorkItem(request.capture()) }
    val pathHash = VidLabelingTraceAttributes.gcsObjectPathHash(doneBlobUri)
    val expectedWorkItemId = WorkItemIds.forDataAvailabilitySync(pathHash, 321L)
    assertThat(request.firstValue.workItemId).isEqualTo(expectedWorkItemId)
    assertThat(request.firstValue.workItem.queue).isEqualTo("data-availability-sync-queue")
    assertThat(request.firstValue.workItem.serializationKey)
      .isEqualTo("data-availability:$DATA_PROVIDER_NAME")
    val workItemParams =
      request.firstValue.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
    assertThat(workItemParams.dataPathParams.dataPath).isEqualTo(doneBlobUri)
    assertThat(workItemParams.dataPathParams.generation).isEqualTo(321L)
    assertThat(workItemParams.traceContextMap).containsKey("traceparent")
    val appParams = workItemParams.appParams.unpack(DataAvailabilitySyncParams::class.java)
    assertThat(appParams.dataProvider).isEqualTo(DATA_PROVIDER_NAME)
    assertThat(appParams.triggeringRawImpressionUpload).isEqualTo(UPLOAD)
    assertThat(appParams.rawImpressionUploadModelLine).isEqualTo(PARENT_NAME)
    assertThat(appParams.modelLine).isEqualTo(MODEL_LINE)
    assertThat(appParams.eventDate)
      .isEqualTo(
        com.google.type.date {
          year = 2026
          month = 6
          day = 30
        }
      )
    assertThat(workItemEnsured.get()).isTrue()
    val workItemLog =
      logRecords.single {
        it.message.contains("event=edpa.data_availability_sync_work_item.create ")
      }
    assertThat(workItemLog.message).contains("xmm.lifecycle.stage=availability_work_item_create")
    assertThat(workItemLog.message).contains("xmm.outcome=created")
    assertThat(workItemLog.message).contains("xmm.work_item.name=workItems/$expectedWorkItemId")
    assertThat(workItemLog.message).contains("xmm.gcs.object.generation=321")
    assertThat(workItemLog.message).doesNotContain("gs://output-bucket")
    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    val doneEvent = finalizeSpan.events.single { it.name == "edpa.vid_labeling.label.done_object" }
    assertThat(doneEvent.attributes.get(VidLabelingTraceAttributes.GCS_OBJECT_GENERATION))
      .isEqualTo(321L)
    assertThat(doneEvent.attributes.get(VidLabelingTraceAttributes.GCS_OBJECT_PATH_HASH))
      .isEqualTo(VidLabelingTraceAttributes.gcsObjectPathHash(doneBlobUri))
  }

  @Test
  fun `runWork ensures availability WorkItems for every upload event date`() = runBlocking {
    val lastWorkItemFile = "$UPLOAD/files/file-2"
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.SUCCEEDED
          etag = "etag-1"
          rawImpressionUploadFiles += lastWorkItemFile
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
    )
    rawImpressionUploadFilesService.stub {
      onBlocking { listRawImpressionUploadFiles(any()) } doReturn
        listRawImpressionUploadFilesResponse {
          rawImpressionUploadFiles += rawImpressionUploadFile {
            name = "$UPLOAD/files/file-1"
            eventDate =
              com.google.type.date {
                year = 2026
                month = 6
                day = 29
              }
          }
          rawImpressionUploadFiles += rawImpressionUploadFile {
            name = lastWorkItemFile
            eventDate =
              com.google.type.date {
                year = 2026
                month = 6
                day = 30
              }
          }
        }
    }
    val workItemRequests = mutableListOf<CreateWorkItemRequest>()
    val availabilitySyncing = AtomicBoolean(false)
    workItemsService.stub {
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<CreateWorkItemRequest>(0)
          check(availabilitySyncing.get())
          workItemRequests += request
          request.workItem
        }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doAnswer
        { invocation ->
          check(workItemRequests.isEmpty())
          val request =
            invocation.getArgument<MarkRawImpressionUploadModelLineAvailabilitySyncingRequest>(0)
          check(request.pendingAvailabilityDatesList.map { it.day } == listOf(29, 30))
          availabilitySyncing.set(true)
          rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          }
        }
    }
    val writtenDoneKeys = mutableListOf<String>()
    var nextGeneration = 321L
    val app =
      createApp(
        writeGcsObject = { _, blobInfo, _, _ ->
          writtenDoneKeys += blobInfo.blobId.name
          val generation = nextGeneration
          nextGeneration++
          generation
        }
      )

    app.runWork(buildMessage(taskParams()))

    val expectedDoneUris =
      listOf(LocalDate.of(2026, 6, 29), LocalDate.of(2026, 6, 30)).map {
        LabeledImpressionsBlobKeys.forDoneUri("gs://output-bucket/labeled", UPLOAD, MODEL_LINE, it)
      }
    assertThat(writtenDoneKeys)
      .containsExactlyElementsIn(expectedDoneUris.map { it.substringAfter("gs://output-bucket/") })
      .inOrder()
    val workItemParams =
      workItemRequests.map {
        it.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      }
    assertThat(workItemParams.map { it.dataPathParams.dataPath })
      .containsExactlyElementsIn(expectedDoneUris)
      .inOrder()
    assertThat(workItemParams.map { it.dataPathParams.generation })
      .containsExactly(321L, 322L)
      .inOrder()
    assertThat(
        workItemParams.map { it.appParams.unpack(DataAvailabilitySyncParams::class.java).eventDate }
      )
      .containsExactly(
        com.google.type.date {
          year = 2026
          month = 6
          day = 29
        },
        com.google.type.date {
          year = 2026
          month = 6
          day = 30
        },
      )
      .inOrder()
    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    assertThat(finalizeSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("recovered")
    assertThat(finalizeSpan.attributes.get(VidLabelingTraceAttributes.LABEL_DONE_OBJECTS_WRITTEN))
      .isEqualTo(2L)
    assertThat(finalizeSpan.attributes.get(VidLabelingTraceAttributes.LABEL_PARENTS_COMPLETED))
      .isEqualTo(1L)
    verifyBlocking(rawImpressionUploadFilesService) { listRawImpressionUploadFiles(any()) }
    verifyBlocking(rawImpressionUploadFilesService, never()) { getRawImpressionUploadFile(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork defers availability WorkItem while upload healing is active`() = runBlocking {
    stubLastOutWithEventDate()
    val doneObjectWritten = AtomicBoolean(false)
    rawImpressionUploadsService.stub {
      onBlocking { getRawImpressionUpload(any()) } doReturn
        rawImpressionUpload {
          name = UPLOAD
          uploadHealingOperation = HEALING_OPERATION
        }
    }
    uploadHealingOperationsService.stub {
      onBlocking { getUploadHealingOperation(any()) } doReturn
        uploadHealingOperation {
          name = HEALING_OPERATION
          state = UploadHealingOperation.State.DRAINING
        }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
        rawImpressionUploadModelLine {
          poolOffsets += 0L
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        }
    }

    createApp(
        writeGcsObject = { _, _, _, _ ->
          doneObjectWritten.set(true)
          321L
        }
      )
      .runWork(buildMessage(taskParams()))

    assertThat(doneObjectWritten.get()).isTrue()
    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `runWork defers availability WorkItem while model line eviction is active`() = runBlocking {
    stubLastOutWithEventDate()
    rawImpressionUploadsService.stub {
      onBlocking { getRawImpressionUpload(any()) } doReturn rawImpressionUpload { name = UPLOAD }
    }
    uploadHealingOperationsService.stub {
      onBlocking { getUploadHealingOperation(any()) } doReturn
        uploadHealingOperation {
          name = HEALING_OPERATION
          state = UploadHealingOperation.State.DRAINING
        }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
        rawImpressionUploadModelLine {
          poolOffsets += 0L
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          evictionOperationId = HEALING_OPERATION_ID
        }
    }

    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.LABELING
            evictionOperationId = HEALING_OPERATION_ID
          }
        }
    }

    createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))

    verifyBlocking(uploadHealingOperationsService) { getUploadHealingOperation(any()) }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `runWork reuses deferred done object after upload healing completes`() = runBlocking {
    stubLastOutWithEventDate()
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING),
    )
    rawImpressionUploadsService.stub {
      onBlocking { getRawImpressionUpload(any()) } doReturn
        rawImpressionUpload {
          name = UPLOAD
          uploadHealingOperation = HEALING_OPERATION
        }
    }
    uploadHealingOperationsService.stub {
      onBlocking { getUploadHealingOperation(any()) } doReturn
        uploadHealingOperation {
          name = HEALING_OPERATION
          state = UploadHealingOperation.State.COMPLETE
        }
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
        rawImpressionUploadModelLine {
          poolOffsets += 0L
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
        }
    }
    workItemsService.stub {
      onBlocking { getWorkItem(any()) } doThrow Status.NOT_FOUND.asRuntimeException()
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
        { invocation ->
          invocation.getArgument<CreateWorkItemRequest>(0).workItem
        }
    }

    createApp(
        getGcsObjectGeneration = { _, _, _ -> 321L },
        writeGcsObject = { _, _, _, _ -> error("existing done object must be reused") },
      )
      .runWork(buildMessage(taskParams()))

    val request = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService) { createWorkItem(request.capture()) }
    assertThat(request.firstValue.workItemId)
      .isEqualTo(
        WorkItemIds.forDataAvailabilitySync(
          VidLabelingTraceAttributes.gcsObjectPathHash(
            LabeledImpressionsBlobKeys.forDoneUri(
              "gs://output-bucket/labeled",
              UPLOAD,
              MODEL_LINE,
              LocalDate.of(2026, 6, 30),
            )
          ),
          321L,
        )
      )
  }

  @Test
  fun `runWork retries original failed availability execution without changing its source`() =
    runBlocking<Unit> {
      stubLastOutWithEventDate()
      rawImpressionUploadModelLinesService.stub {
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
          rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          }
      }
      val failedWorkItem =
        availabilityWorkItem(UPLOAD, 321L)
          .toBuilder()
          .setState(WorkItem.State.FAILED)
          .setUpdateTime(
            timestamp {
              seconds = 7L
              nanos = 8
            }
          )
          .build()
      val requests = mutableListOf<CreateWorkItemRequest>()
      val retries = mutableListOf<RetryWorkItemRequest>()
      var retried: WorkItem? = null
      workItemsService.stub {
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<CreateWorkItemRequest>(0)
            requests += request
            throw Status.ALREADY_EXISTS.asException()
          }
        onBlocking { getWorkItem(any()) } doReturn failedWorkItem
        onBlocking { retryWorkItem(any<RetryWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<RetryWorkItemRequest>(0)
            retries += request
            failedWorkItem
              .copy {
                generation = request.expectedWorkItemGeneration + 1L
                state = WorkItem.State.QUEUED
              }
              .also { retried = it }
          }
      }

      createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))

      assertThat(requests).hasSize(1)
      assertThat(retries.single().name).isEqualTo(failedWorkItem.name)
      assertThat(retries.single().expectedWorkItemGeneration).isEqualTo(1L)
      assertThat(checkNotNull(retried).generation).isEqualTo(2L)
      assertThat(checkNotNull(retried).workItemParams).isEqualTo(failedWorkItem.workItemParams)
      assertThat(
          checkNotNull(retried)
            .workItemParams
            .unpack(WorkItem.WorkItemParams::class.java)
            .dataPathParams
            .generation
        )
        .isEqualTo(321L)
    }

  @OptIn(ExperimentalCoroutinesApi::class)
  @Test
  fun `runWork times out waiting for ranking and replays finalization without relabeling`() =
    runTest {
      stubLastOutWithEventDate()
      stubRegisteredEventDate()
      val ranking = RawImpressionUploadModelLine.State.RANKING
      val labeling = RawImpressionUploadModelLine.State.LABELING
      val pollTimes = mutableListOf<Long>()
      val listedParent = rawImpressionUploadModelLine {
        name = PARENT_NAME
        cmmsModelLine = MODEL_LINE
        state = ranking
        etag = "ranking-etag"
      }
      val parent = AtomicReference(listedParent)
      rawImpressionUploadModelLinesService.stub {
        onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
          listRawImpressionUploadModelLinesResponse {
            rawImpressionUploadModelLines += listedParent
          }
        onBlocking { getRawImpressionUploadModelLine(any()) } doAnswer
          {
            pollTimes += currentTime
            parent.get()
          }
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doAnswer
          {
            parent.get().copy { state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING }
          }
      }
      val writes = AtomicInteger()
      val app =
        createApp(
          writeGcsObject = { _, _, _, _ ->
            writes.incrementAndGet()
            321L
          }
        )
      val work = buildMessage(taskParams())

      val error = assertFailsWith<IllegalStateException> { app.runWork(work) }

      assertThat(error).hasMessageThat().contains("Timed out waiting for model line")
      assertThat(currentTime).isEqualTo(30_000L)
      assertThat(pollTimes)
        .containsExactlyElementsIn(listOf(500L) + (1_500L..29_500L step 2_000L))
        .inOrder()
      assertThat(writes.get()).isEqualTo(0)
      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      verifyBlocking(rawImpressionUploadModelLinesService, never()) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }

      parent.set(
        parent.get().copy {
          state = labeling
          etag = "labeling-etag"
        }
      )
      app.runWork(work)

      assertThat(writes.get()).isEqualTo(1)
      val transition = argumentCaptor<MarkRawImpressionUploadModelLineAvailabilitySyncingRequest>()
      verifyBlocking(rawImpressionUploadModelLinesService) {
        markRawImpressionUploadModelLineAvailabilitySyncing(transition.capture())
      }
      assertThat(transition.firstValue.etag).isEqualTo("labeling-etag")
      verifyBlocking(workItemsService) { createWorkItem(any()) }
      verifyBlocking(mockParquetStorageClient, never()) { getBlob(any()) }
    }

  @Test
  fun `runWork stops polling a failed model line before writing markers`() = runTest {
    assertNoHandoffAfterStalePoll(RawImpressionUploadModelLine.State.FAILED, "original")
  }

  @Test
  fun `runWork stops polling when a new attempt is still ranking`() = runTest {
    assertNoHandoffAfterStalePoll(RawImpressionUploadModelLine.State.RANKING, "replacement")
  }

  private suspend fun assertNoHandoffAfterStalePoll(
    polledState: RawImpressionUploadModelLine.State,
    polledAttemptId: String,
  ) {
    stubLastOutWithEventDate()
    stubRegisteredEventDate()
    val listedParent = rawImpressionUploadModelLine {
      name = PARENT_NAME
      cmmsModelLine = MODEL_LINE
      state = RawImpressionUploadModelLine.State.RANKING
      failureAttemptId = "original"
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
        listRawImpressionUploadModelLinesResponse { rawImpressionUploadModelLines += listedParent }
      onBlocking { getRawImpressionUploadModelLine(any()) } doReturn
        listedParent.copy {
          state = polledState
          failureAttemptId = polledAttemptId
        }
    }
    val writes = AtomicInteger()
    val app =
      createApp(
        writeGcsObject = { _, _, _, _ ->
          writes.incrementAndGet()
          321L
        }
      )

    app.runWork(buildMessage(taskParams()))

    assertThat(writes.get()).isEqualTo(0)
    verifyBlocking(rawImpressionUploadModelLinesService) { getRawImpressionUploadModelLine(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `runWork does not publish when checkpoint replay returns a failed parent`() = runBlocking {
    assertNoPublicationAfterStaleCheckpoint(RawImpressionUploadModelLine.State.FAILED, "")
  }

  @Test
  fun `runWork does not publish when checkpoint replay returns a different completed attempt`() =
    runBlocking {
      assertNoPublicationAfterStaleCheckpoint(
        RawImpressionUploadModelLine.State.COMPLETED,
        "replacement",
      )
    }

  private suspend fun assertNoPublicationAfterStaleCheckpoint(
    state: RawImpressionUploadModelLine.State,
    attemptId: String,
  ) {
    stubLastOutWithEventDate()
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
        rawImpressionUploadModelLine {
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          this.state = state
          failureAttemptId = attemptId
        }
    }

    createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))

    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
  }

  @Test
  fun `runWork does not retry the checkpoint write for a different failure attempt`() =
    runBlocking {
      stubLastOutWithEventDate()
      rawImpressionUploadModelLinesService.stub {
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doThrow
          Status.ABORTED.asRuntimeException()
        onBlocking { getRawImpressionUploadModelLine(any()) } doReturn
          rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.LABELING
            etag = "replacement-etag"
            failureAttemptId = "replacement"
          }
      }

      createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))

      verifyBlocking(rawImpressionUploadModelLinesService, times(1)) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
    }

  @Test
  fun `runWork checkpoints availability before waiting for retry of a failed sync WorkItem`() =
    runBlocking<Unit> {
      stubLastOutWithEventDate()
      rawImpressionUploadModelLinesService.stub {
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
          rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          }
      }
      val original = availabilityWorkItem(UPLOAD, 321L).copy { state = WorkItem.State.FAILED }
      val entered = CompletableDeferred<Unit>()
      val release = CompletableDeferred<Unit>()
      val retries = mutableListOf<RetryWorkItemRequest>()
      workItemsService.stub {
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doThrow
          Status.ALREADY_EXISTS.asRuntimeException()
        onBlocking { getWorkItem(any()) } doReturn original
        onBlocking { retryWorkItem(any<RetryWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<RetryWorkItemRequest>(0)
            retries += request
            runBlocking {
              entered.complete(Unit)
              release.await()
              original.copy {
                generation = request.expectedWorkItemGeneration + 1L
                state = WorkItem.State.QUEUED
              }
            }
          }
      }
      val pending = async {
        createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))
      }
      try {
        entered.await()
        verifyBlocking(rawImpressionUploadModelLinesService) {
          markRawImpressionUploadModelLineAvailabilitySyncing(any())
        }
      } finally {
        release.complete(Unit)
      }
      pending.await()
      assertThat(retries.single().name).isEqualTo(original.name)
      assertThat(retries.single().expectedWorkItemGeneration).isEqualTo(1L)
    }

  @Test
  fun `runWork preserves an availability checkpoint when its pinned marker generation vanishes`() =
    runBlocking<Unit> {
      stubLastOutWithEventDate()
      stubModelLineList(
        preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING),
        postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING),
      )
      val failure =
        assertFailsWith<IllegalStateException> {
          createApp(
              getGcsObjectGeneration = { _, _, _ -> 321L },
              getGcsObjectCreateTime = { _, _, _, _ -> null },
            )
            .runWork(buildMessage(taskParams()))
        }
      assertThat(failure)
        .hasMessageThat()
        .contains("Observed done-marker generation is no longer available")
      verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
      verifyBlocking(rawImpressionUploadModelLinesService, never()) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
    }

  @Test
  fun `runWork recovers the missing handoff when another upload date is already durable`() =
    runBlocking {
      val existingDate = LocalDate.of(2026, 6, 29)
      val missingDate = LocalDate.of(2026, 6, 30)
      val lastWorkItemFile = "$UPLOAD/files/file-2"
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doReturn
          vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
            etag = "etag-1"
            rawImpressionUploadFiles += lastWorkItemFile
          }
        onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
          markVidLabelingJobSucceededResponse {
            vidLabelingJob = vidLabelingJob {
              name = VID_LABELING_JOB
              state = VidLabelingJob.State.SUCCEEDED
            }
            lastVidLabelingJobResult =
              MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
                completedModelLines += MODEL_LINE
              }
          }
      }
      stubModelLineList(
        preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING),
        postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING),
      )
      rawImpressionUploadFilesService.stub {
        onBlocking { listRawImpressionUploadFiles(any()) } doReturn
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              name = "$UPLOAD/files/file-1"
              eventDate =
                com.google.type.date {
                  year = existingDate.year
                  month = existingDate.monthValue
                  day = existingDate.dayOfMonth
                }
            }
            rawImpressionUploadFiles += rawImpressionUploadFile {
              name = lastWorkItemFile
              eventDate =
                com.google.type.date {
                  year = missingDate.year
                  month = missingDate.monthValue
                  day = missingDate.dayOfMonth
                }
            }
          }
      }
      val existingWorkItem = availabilityWorkItem(UPLOAD, 321L, existingDate)
      val workItemRequests = mutableListOf<CreateWorkItemRequest>()
      workItemsService.stub {
        onBlocking { getWorkItem(any<GetWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<GetWorkItemRequest>(0)
            if (request.name == existingWorkItem.name) {
              existingWorkItem
            } else {
              throw Status.NOT_FOUND.asException()
            }
          }
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<CreateWorkItemRequest>(0)
            workItemRequests += request
            if (request.workItemId == existingWorkItem.name.substringAfter("workItems/")) {
              throw Status.ALREADY_EXISTS.asException()
            }
            request.workItem
          }
      }
      rawImpressionUploadModelLinesService.stub {
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doReturn
          rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          }
      }
      val writtenDoneKeys = mutableListOf<String>()
      val existingDoneUri =
        LabeledImpressionsBlobKeys.forDoneUri(
          "gs://output-bucket/labeled",
          UPLOAD,
          MODEL_LINE,
          existingDate,
        )
      val missingDoneUri =
        LabeledImpressionsBlobKeys.forDoneUri(
          "gs://output-bucket/labeled",
          UPLOAD,
          MODEL_LINE,
          missingDate,
        )

      createApp(
          getGcsObjectGeneration = { _, _, key ->
            if (key == existingDoneUri.substringAfter("gs://output-bucket/")) 321L else null
          },
          writeGcsObject = { _, blobInfo, _, _ ->
            writtenDoneKeys += blobInfo.blobId.name
            322L
          },
        )
        .runWork(buildMessage(taskParams()))

      assertThat(writtenDoneKeys)
        .containsExactly(missingDoneUri.substringAfter("gs://output-bucket/"))
      assertThat(workItemRequests.map { it.workItemId })
        .containsExactly(
          existingWorkItem.name.substringAfter("workItems/"),
          WorkItemIds.forDataAvailabilitySync(
            VidLabelingTraceAttributes.gcsObjectPathHash(missingDoneUri),
            322L,
          ),
        )
        .inOrder()
      val handoffs =
        workItemRequests.map {
          it.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
        }
      assertThat(handoffs.map { it.dataPathParams.generation })
        .containsExactly(321L, 322L)
        .inOrder()
      assertThat(
          handoffs.map { it.appParams.unpack(DataAvailabilitySyncParams::class.java).eventDate }
        )
        .containsExactly(
          com.google.type.date {
            year = existingDate.year
            month = existingDate.monthValue
            day = existingDate.dayOfMonth
          },
          com.google.type.date {
            year = missingDate.year
            month = missingDate.monthValue
            day = missingDate.dayOfMonth
          },
        )
        .inOrder()
      verifyBlocking(rawImpressionUploadModelLinesService) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
    }

  @Test
  fun `runWork logs availability WorkItem failure after checkpointing the parent`() = runBlocking {
    stubLastOutWithEventDate()
    workItemsService.stub {
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doThrow
        StatusRuntimeException(Status.UNAVAILABLE)
    }

    assertFailsWith<StatusException> {
      createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))
    }

    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    val failureLog =
      logRecords.single {
        it.message.contains("event=edpa.data_availability_sync_work_item.create ") &&
          it.message.contains("xmm.outcome=failed")
      }
    assertThat(failureLog.message).contains("xmm.lifecycle.stage=availability_work_item_create")
    assertThat(failureLog.message).contains("xmm.error.code=grpc.UNAVAILABLE")
    assertThat(failureLog.message).doesNotContain("gs://output-bucket")
  }

  @Test
  fun `runWork reuses existing done generation after a lost response`() = runBlocking {
    stubLastOutWithEventDate()
    val existing = availabilityWorkItem(UPLOAD, 321L)
    workItemsService.stub {
      onBlocking { getWorkItem(any()) } doReturn existing
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doThrow
        StatusRuntimeException(Status.ALREADY_EXISTS)
    }
    rawImpressionUploadModelLinesService.stub {
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doAnswer
        {
          rawImpressionUploadModelLine {
            poolOffsets += 0L
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.COMPLETED
          }
        }
    }

    createApp(getGcsObjectGeneration = { _, _, _ -> 321L }).runWork(buildMessage(taskParams()))

    val request = argumentCaptor<CreateWorkItemRequest>()
    verifyBlocking(workItemsService) { createWorkItem(request.capture()) }
    val workItemParams =
      request.firstValue.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
    assertThat(workItemParams.dataPathParams.generation).isEqualTo(321L)
    assertThat(workItemParams.dataPathParams.createTime.toInstant())
      .isEqualTo(DONE_OBJECT_CREATE_TIME)
    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork writes a new done generation for a later upload of the same model date`() =
    runBlocking {
      stubLastOutWithEventDate()
      workItemsService.stub {
        onBlocking { getWorkItem(any()) } doReturn
          availabilityWorkItem("$DATA_PROVIDER_NAME/rawImpressionUploads/previous", 321L)
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
          { invocation ->
            invocation.getArgument<CreateWorkItemRequest>(0).workItem
          }
      }
      rawImpressionUploadModelLinesService.stub {
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doAnswer
          {
            rawImpressionUploadModelLine {
              poolOffsets += 0L
              name = PARENT_NAME
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.COMPLETED
            }
          }
      }
      val doneObjectWritten = AtomicBoolean(false)

      createApp(
          getGcsObjectGeneration = { _, _, _ -> 321L },
          writeGcsObject = { _, _, _, expectedGeneration ->
            assertThat(expectedGeneration).isEqualTo(321L)
            doneObjectWritten.set(true)
            322L
          },
        )
        .runWork(buildMessage(taskParams()))

      assertThat(doneObjectWritten.get()).isTrue()
      val doneUri =
        LabeledImpressionsBlobKeys.forDoneUri(
          "gs://output-bucket/labeled",
          UPLOAD,
          MODEL_LINE,
          LocalDate.of(2026, 6, 30),
        )
      val replacementLog =
        logRecords.single { it.message.startsWith("Replacing done marker path_hash=") }
      assertThat(replacementLog.message)
        .contains(VidLabelingTraceAttributes.gcsObjectPathHash(doneUri))
      assertThat(replacementLog.message).contains("generation=321")
      assertThat(logRecords.any { doneUri in it.message }).isFalse()
      val request = argumentCaptor<CreateWorkItemRequest>()
      verifyBlocking(workItemsService) { createWorkItem(request.capture()) }
      val params =
        request.firstValue.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      assertThat(params.dataPathParams.generation).isEqualTo(322L)
      assertThat(params.dataPathParams.createTime.toInstant()).isEqualTo(DONE_OBJECT_CREATE_TIME)
      assertThat(
          params.appParams
            .unpack(DataAvailabilitySyncParams::class.java)
            .triggeringRawImpressionUpload
        )
        .isEqualTo(UPLOAD)
      verifyBlocking(rawImpressionUploadModelLinesService) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
    }

  @Test
  fun `runWork rejects an existing WorkItem with different handoff identity`() = runBlocking {
    stubLastOutWithEventDate()
    workItemsService.stub {
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doThrow
        StatusRuntimeException(Status.ALREADY_EXISTS)
      onBlocking { getWorkItem(any()) } doReturn
        availabilityWorkItem("$DATA_PROVIDER_NAME/rawImpressionUploads/previous", 321L)
    }

    val error =
      assertFailsWith<IllegalStateException> {
        createApp(writeGcsObject = { _, _, _, _ -> 321L }).runWork(buildMessage(taskParams()))
      }

    assertThat(error).hasMessageThat().contains("does not match the current availability handoff")
    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork recovers a marker created before its WorkItem and parent transition`() =
    runBlocking {
      stubLastOutWithEventDate()
      workItemsService.stub {
        onBlocking { getWorkItem(any()) } doThrow Status.NOT_FOUND.asRuntimeException()
      }
      createApp(getGcsObjectGeneration = { _, _, _ -> 321L }).runWork(buildMessage(taskParams()))

      val request = argumentCaptor<CreateWorkItemRequest>()
      verifyBlocking(workItemsService) { createWorkItem(request.capture()) }
      val params =
        request.firstValue.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      assertThat(params.dataPathParams.generation).isEqualTo(321L)
      verifyBlocking(rawImpressionUploadModelLinesService) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
    }

  @Test
  fun `runWork creates an absent marker with a zero generation precondition`() = runBlocking {
    stubLastOutWithEventDate()
    createApp(
        writeGcsObject = { _, _, _, expectedGeneration ->
          assertThat(expectedGeneration).isEqualTo(0L)
          321L
        }
      )
      .runWork(buildMessage(taskParams()))
  }

  @Test(timeout = 30000)
  fun `runWork concurrent finalizers replace one generation and reuse the winning handoff`() =
    runBlocking {
      stubLastOutWithEventDate()
      val generation = AtomicLong(321L)
      val attempts = AtomicInteger()
      val writes = AtomicInteger()
      val atWrite = CompletableDeferred<Unit>()
      val published = CompletableDeferred<Unit>()
      val workItems = ConcurrentHashMap<String, WorkItem>()
      val stale = availabilityWorkItem("$DATA_PROVIDER_NAME/rawImpressionUploads/previous", 321L)
      workItemsService.stub {
        onBlocking { getWorkItem(any()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<GetWorkItemRequest>(0)
            workItems[request.name] ?: stale
          }
        onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
          { invocation ->
            val request = invocation.getArgument<CreateWorkItemRequest>(0)
            val item =
              request.workItem.copy {
                name = "workItems/${request.workItemId}"
                state = WorkItem.State.QUEUED
              }
            if (workItems.putIfAbsent(item.name, item) != null) {
              throw Status.ALREADY_EXISTS.asRuntimeException()
            }
            published.complete(Unit)
            item
          }
      }
      val write: suspend (String?, BlobInfo, ByteArray, Long) -> Long = { _, _, _, expected ->
        assertThat(expected).isEqualTo(321L)
        if (attempts.incrementAndGet() == 2) atWrite.complete(Unit)
        atWrite.await()
        if (generation.compareAndSet(expected, 322L)) {
          writes.incrementAndGet()
          322L
        } else {
          published.await()
          throw StorageException(412, "generation precondition failed")
        }
      }
      listOf(
          async {
            createApp(
                getGcsObjectGeneration = { _, _, _ -> generation.get() },
                writeGcsObject = write,
              )
              .runWork(buildMessage(taskParams()))
          },
          async {
            createApp(
                getGcsObjectGeneration = { _, _, _ -> generation.get() },
                writeGcsObject = write,
              )
              .runWork(buildMessage(taskParams()))
          },
        )
        .awaitAll()

      assertThat(writes.get()).isEqualTo(1)
      assertThat(attempts.get()).isEqualTo(2)
      assertThat(workItems).hasSize(1)
      val params =
        workItems.values.single().workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      assertThat(params.dataPathParams.generation).isEqualTo(322L)
      verifyBlocking(rawImpressionUploadModelLinesService, times(2)) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
    }

  @Test
  fun `runWork retries a lost marker race when the winner has no durable WorkItem`() = runBlocking {
    stubLastOutWithEventDate()
    val generation = AtomicLong(321L)
    val writes = AtomicInteger()
    workItemsService.stub {
      onBlocking { getWorkItem(any()) } doAnswer
        {
          if (generation.get() == 321L) {
            availabilityWorkItem("$DATA_PROVIDER_NAME/rawImpressionUploads/previous", 321L)
          } else {
            throw Status.NOT_FOUND.asRuntimeException()
          }
        }
    }
    assertFailsWith<IllegalStateException> {
      createApp(
          getGcsObjectGeneration = { _, _, _ -> generation.get() },
          writeGcsObject = { _, _, _, expected ->
            assertThat(expected).isEqualTo(321L)
            writes.incrementAndGet()
            generation.set(322L)
            throw StorageException(412, "generation precondition failed")
          },
        )
        .runWork(buildMessage(taskParams()))
    }
    assertThat(writes.get()).isEqualTo(1)
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork checkpoints every date even when a second dated handoff fails`() = runBlocking {
    stubLastOutWithEventDate()
    val dates = listOf(LocalDate.of(2026, 6, 29), LocalDate.of(2026, 6, 30))
    rawImpressionUploadFilesService.stub {
      onBlocking { listRawImpressionUploadFiles(any()) } doReturn
        listRawImpressionUploadFilesResponse {
          for ((index, value) in dates.withIndex()) {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              name = "$UPLOAD/files/file-$index"
              eventDate =
                com.google.type.date {
                  year = value.year
                  month = value.monthValue
                  day = value.dayOfMonth
                }
            }
          }
        }
    }
    val requests = mutableListOf<CreateWorkItemRequest>()
    workItemsService.stub {
      onBlocking { getWorkItem(any()) } doThrow Status.NOT_FOUND.asRuntimeException()
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<CreateWorkItemRequest>(0)
          requests += request
          if (requests.size == 2) throw Status.UNAVAILABLE.asRuntimeException()
          request.workItem
        }
    }
    assertFailsWith<StatusException> {
      createApp(getGcsObjectGeneration = { _, _, _ -> 321L }).runWork(buildMessage(taskParams()))
    }
    assertThat(requests).hasSize(2)
    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork retries when the observed marker disappears during metadata lookup`() = runBlocking {
    stubLastOutWithEventDate()
    assertFailsWith<IllegalStateException> {
      createApp(
          getGcsObjectGeneration = { _, _, _ -> 321L },
          getGcsObjectCreateTime = { _, _, _, _ -> null },
        )
        .runWork(buildMessage(taskParams()))
    }
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork propagates storage failures other than a generation precondition`() = runBlocking {
    stubLastOutWithEventDate()
    val attempts = AtomicInteger()
    val error =
      assertFailsWith<StorageException> {
        createApp(
            writeGcsObject = { _, _, _, _ ->
              attempts.incrementAndGet()
              throw StorageException(403, "write rejected")
            }
          )
          .runWork(buildMessage(taskParams()))
      }
    assertThat(error.code).isEqualTo(403)
    assertThat(attempts.get()).isEqualTo(1)
    verifyBlocking(workItemsService, never()) { createWorkItem(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  @Test
  fun `runWork does not reuse a marker when any immutable handoff field differs`() = runBlocking {
    stubLastOutWithEventDate()
    val original = availabilityWorkItem(UPLOAD, 321L)
    val params = original.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
    val appParams = params.appParams.unpack(DataAvailabilitySyncParams::class.java)
    val variants =
      listOf(
        params.copy {
          this.appParams =
            appParams
              .copy {
                triggeringRawImpressionUpload = "$DATA_PROVIDER_NAME/rawImpressionUploads/other"
              }
              .pack()
        },
        params.copy {
          this.appParams =
            appParams
              .copy { rawImpressionUploadModelLine = "$UPLOAD/rawImpressionUploadModelLines/other" }
              .pack()
        },
        params.copy { this.appParams = appParams.copy { modelLine = "$MODEL_LINE-other" }.pack() },
        params.copy {
          this.appParams =
            appParams
              .copy {
                eventDate =
                  com.google.type.date {
                    year = 2026
                    month = 6
                    day = 29
                  }
              }
              .pack()
        },
        params.copy { dataPathParams = dataPathParams.copy { dataPath = "$dataPath-other" } },
        params.copy { dataPathParams = dataPathParams.copy { generation = 322L } },
        params.copy {
          dataPathParams = dataPathParams.copy { createTime = timestamp { seconds = 1L } }
        },
      )
    val requests = mutableListOf<CreateWorkItemRequest>()
    workItemsService.stub {
      onBlocking { createWorkItem(any<CreateWorkItemRequest>()) } doAnswer
        { invocation ->
          val request = invocation.getArgument<CreateWorkItemRequest>(0)
          requests += request
          request.workItem
        }
    }
    val writes = mutableListOf<Long>()
    for (variant in variants) {
      workItemsService.stub {
        onBlocking { getWorkItem(any()) } doReturn original.copy { workItemParams = variant.pack() }
      }
      createApp(
          getGcsObjectGeneration = { _, _, _ -> 321L },
          writeGcsObject = { _, _, _, expected ->
            writes += expected
            322L
          },
        )
        .runWork(buildMessage(taskParams()))
    }
    assertThat(writes).containsExactlyElementsIn(List(variants.size) { 321L })
    assertThat(requests).hasSize(variants.size)
    for (request in requests) {
      val actual = request.workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      assertThat(actual.appParams.unpack(DataAvailabilitySyncParams::class.java))
        .isEqualTo(appParams)
      assertThat(actual.dataPathParams.dataPath).isEqualTo(params.dataPathParams.dataPath)
      assertThat(actual.dataPathParams.generation).isEqualTo(322L)
    }
  }

  private fun availabilityWorkItem(
    rawImpressionUpload: String,
    generation: Long,
    eventDate: LocalDate = LocalDate.of(2026, 6, 30),
  ): WorkItem {
    val request =
      DataAvailabilitySyncWorkItems.createRequest(
        DATA_PROVIDER_NAME,
        rawImpressionUpload,
        PARENT_NAME,
        MODEL_LINE,
        eventDate,
        LabeledImpressionsBlobKeys.forDoneUri(
          "gs://output-bucket/labeled",
          rawImpressionUpload,
          MODEL_LINE,
          eventDate,
        ),
        generation,
        DONE_OBJECT_CREATE_TIME,
        emptyMap(),
      )
    return request.workItem
      .toBuilder()
      .setName("workItems/${request.workItemId}")
      .setState(WorkItem.State.QUEUED)
      .setGeneration(1L)
      .build()
  }

  @Test
  fun `runWork reports already completed when replay has no finalization`() = runBlocking {
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.SUCCEEDED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
        }
    }

    createApp().runWork(buildMessage(memoizedParams()))

    val span = spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label" }
    assertThat(span.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("already_completed")
  }

  @Test
  fun `runWork reports missing when replay cannot resolve the parent model line`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.SUCCEEDED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    // getParent finds nothing for the completed model line.
    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doReturn
        listRawImpressionUploadModelLinesResponse {}
    }

    tempFolder.root.resolve("output-bucket").mkdirs()

    val app = createApp()
    // No throw: a missing parent is logged and skipped.
    app.runWork(buildMessage(memoizedParams()))

    // Mark succeeded still happens; no completion transition is attempted for the absent parent.
    verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(any()) }
    verifyBlocking(rawImpressionUploadModelLinesService, never()) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
    val rootSpan = spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label" }
    assertThat(rootSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("missing")
    val finalizeSpan =
      spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
    assertThat(finalizeSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("missing")
    assertThat(finalizeSpan.attributes.get(VidLabelingTraceAttributes.LABEL_PARENTS_COMPLETED))
      .isEqualTo(0L)
    val missingParentLog =
      logRecords.single {
        it.message.contains("event=edpa.vid_labeling.label.parent_transition ") &&
          it.message.contains("xmm.outcome=missing")
      }
    assertThat(missingParentLog.message).contains("xmm.lifecycle.stage=label_finalize")
  }

  @Test
  fun `runWork swallows FAILED_PRECONDITION from markRawImpressionUploadModelLineAvailabilitySyncing`() =
    runBlocking {
      seedRankIndexBlob()
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doReturn
          vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.CREATED
            etag = "etag-1"
          }
        onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
          markVidLabelingJobSucceededResponse {
            vidLabelingJob = vidLabelingJob {
              name = VID_LABELING_JOB
              state = VidLabelingJob.State.SUCCEEDED
            }
            lastVidLabelingJobResult =
              MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
                completedModelLines += MODEL_LINE
              }
          }
      }
      stubModelLineList(
        preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
        postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
      )
      stubRegisteredEventDate()
      // The parent already advanced: the transition is a benign already-advanced race.
      rawImpressionUploadModelLinesService.stub {
        onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doThrow
          StatusRuntimeException(Status.FAILED_PRECONDITION)
      }

      tempFolder.root.resolve("output-bucket").mkdirs()

      val app = createApp(writeGcsObject = { _, _, _, _ -> 321L })
      // No throw: FAILED_PRECONDITION on the completion transition is treated as already-done.
      app.runWork(buildMessage(taskParams()))

      verifyBlocking(rawImpressionUploadModelLinesService) {
        markRawImpressionUploadModelLineAvailabilitySyncing(any())
      }
    }

  @Test
  fun `collision replay finalizes a healthy model line without reviving a failed sibling`() =
    runBlocking<Unit> {
      val params =
        taskParams().copy {
          clearMemoizedParams()
          modelLines += SIBLING_MODEL_LINE
          modelLineConfigs[SIBLING_MODEL_LINE] = modelLineConfigs.getValue(MODEL_LINE)
          modelBlobPaths[SIBLING_MODEL_LINE] = modelBlobPaths.getValue(MODEL_LINE)
        }
      var gets = 0
      fun job(stateValue: VidLabelingJob.State) = vidLabelingJob {
        name = VID_LABELING_JOB
        state = stateValue
        etag = "etag"
        cmmsModelLines += listOf(MODEL_LINE, SIBLING_MODEL_LINE)
        rawImpressionUploadFiles += "$UPLOAD/rawImpressionUploadFiles/file1"
      }
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doAnswer
          {
            job(if (gets++ == 0) VidLabelingJob.State.CREATED else VidLabelingJob.State.SUCCEEDED)
          }
        onBlocking { markVidLabelingJobSucceeded(any()) } doAnswer
          {
            val request = it.getArgument<MarkVidLabelingJobSucceededRequest>(0)
            check(request.requestId == RequestIds.forMarkVidLabelingJobSucceeded(VID_LABELING_JOB))
            markVidLabelingJobSucceededResponse {
              vidLabelingJob = job(VidLabelingJob.State.SUCCEEDED)
              lastVidLabelingJobResult =
                MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
                  completedModelLines += listOf(MODEL_LINE, SIBLING_MODEL_LINE)
                }
            }
          }
      }
      stubCollisionParquetInput()
      rawImpressionUploadFilesService.stub {
        onBlocking { getRawImpressionUploadFile(any()) } doReturn
          rawImpressionUploadFile {
            name = "$UPLOAD/rawImpressionUploadFiles/file1"
            blobUri = "file:///raw-bucket/input.parquet"
          }
      }
      stubModelLineList(
        preMark =
          listOf(
            MODEL_LINE to RawImpressionUploadModelLine.State.LABELING,
            SIBLING_MODEL_LINE to RawImpressionUploadModelLine.State.FAILED,
          ),
        postMark =
          listOf(
            MODEL_LINE to RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING,
            SIBLING_MODEL_LINE to RawImpressionUploadModelLine.State.FAILED,
          ),
      )
      stubRegisteredEventDate()
      val doneKeys = mutableListOf<String>()
      val app =
        createApp(
          converter =
            ImpressionConverter { _, _ ->
              throw org.wfanet.measurement.storage.BlobChangedException("immutable data collision")
            },
          writeGcsObject = { _, info, _, _ ->
            doneKeys += info.name
            321L
          },
        )
      app.runWork(buildMessage(params))
      assertThat(gets).isEqualTo(2)
      verifyBlocking(vidLabelingJobsService) { markVidLabelingJobSucceeded(any()) }
      verifyBlocking(vidLabelingJobsService, never()) { listVidLabelingJobs(any()) }
      assertThat(doneKeys).hasSize(1)
      assertThat(doneKeys.single()).contains("/model-line/ml1/")
      val transition = argumentCaptor<MarkRawImpressionUploadModelLineAvailabilitySyncingRequest>()
      verifyBlocking(rawImpressionUploadModelLinesService) {
        markRawImpressionUploadModelLineAvailabilitySyncing(transition.capture())
      }
      assertThat(transition.firstValue.name).isEqualTo(PARENT_NAME)
      val publication = argumentCaptor<CreateWorkItemRequest>()
      verifyBlocking(workItemsService) { createWorkItem(publication.capture()) }
      val availabilityParams =
        publication.firstValue.workItem.workItemParams
          .unpack(WorkItem.WorkItemParams::class.java)
          .appParams
          .unpack(
            org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncParams::class.java
          )
      assertThat(availabilityParams.modelLine).isEqualTo(MODEL_LINE)
    }

  @Test
  fun `runWork completes the model line even while a sibling is still labeling`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    // This WorkItem's model line reached last-job-out (the service returns it in
    // completedModelLines) while a sibling of the same upload is still LABELING. Per-model-line
    // finalization: only the completed line is transitioned to COMPLETED (and, in production, only
    // it gets a done marker); the still-labeling sibling is untouched.
    stubModelLineList(
      preMark =
        listOf(
          MODEL_LINE to RawImpressionUploadModelLine.State.LABELING,
          SIBLING_MODEL_LINE to RawImpressionUploadModelLine.State.LABELING,
        ),
      postMark =
        listOf(
          MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED,
          SIBLING_MODEL_LINE to RawImpressionUploadModelLine.State.LABELING,
        ),
    )
    stubRegisteredEventDate()

    tempFolder.root.resolve("output-bucket").mkdirs()

    val app = createApp(writeGcsObject = { _, _, _, _ -> 321L })
    app.runWork(buildMessage(taskParams()))

    // The job's own model line is transitioned to COMPLETED; the still-LABELING sibling is not in
    // completedModelLines, so it is neither transitioned nor given a done marker. (The done
    // marker for the completed line is written from the footer event_date — not exercised here;
    // see the TODO in VidLabelerApp.resolveSharedEventDate.)
    verifyBlocking(rawImpressionUploadModelLinesService) {
      markRawImpressionUploadModelLineAvailabilitySyncing(any())
    }
  }

  /**
   * Stubs [listRawImpressionUploadModelLines] for the unfiltered List call a last-job-out makes in
   * `VidLabelerApp.markSucceededAndTransition` to resolve the parent rows to transition: the first
   * call returns [preMark]; any subsequent call returns [postMark]. Each entry is a `(model line,
   * state)` pair.
   */
  private fun stubModelLineList(
    preMark: List<Pair<String, RawImpressionUploadModelLine.State>>,
    postMark: List<Pair<String, RawImpressionUploadModelLine.State>>,
  ) {
    val callCount = AtomicInteger(0)
    rawImpressionUploadModelLinesService.stub {
      onBlocking { listRawImpressionUploadModelLines(any()) } doAnswer
        {
          val rankLookup =
            it
              .getArgument<ListRawImpressionUploadModelLinesRequest>(0)
              .filter
              .cmmsModelLine
              .isNotEmpty()
          val rows = if (rankLookup || callCount.getAndIncrement() == 0) preMark else postMark
          listRawImpressionUploadModelLinesResponse {
            for ((modelLine, modelLineState) in rows) {
              rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                poolOffsets += 0L
                name = PARENT_NAME
                cmmsModelLine = modelLine
                state = modelLineState
                etag = "parent-etag"
              }
            }
          }
        }
      onBlocking { getRawImpressionUploadModelLine(any()) } doReturn
        rawImpressionUploadModelLine {
          poolOffsets += 0L
          name = PARENT_NAME
          cmmsModelLine = postMark.first().first
          state = postMark.first().second
          etag = "parent-etag"
        }
    }
  }

  @Test
  fun `runWork propagates failure without marking the job FAILED`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      // The work fails: mark-succeeded throws a non-cancellation StatusRuntimeException. Use
      // StatusRuntimeException (not a checked StatusException) because Mockito rejects a checked
      // exception on the suspend stub.
      onBlocking { markVidLabelingJobSucceeded(any()) } doThrow
        StatusRuntimeException(Status.FAILED_PRECONDITION)
    }

    val app = createApp()
    // The failure propagates so the framework nacks and Pub/Sub retries. The worker never marks the
    // job FAILED itself — the DLQ listener owns the terminal FAILED transition on retry exhaustion.
    assertFailsWith<StatusException> { app.runWork(buildMessage(memoizedParams())) }

    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobFailed(any()) }
  }

  @Test
  fun `runWork throws when raw_impressions_storage_params is not set`() = runBlocking {
    val app = createApp()
    val params = vidLabelerParams {
      dataProvider = DATA_PROVIDER_NAME
      vidLabeledImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "file:///output-bucket/labeled"
        }
    }

    val exception = assertFailsWith<IllegalArgumentException> { app.runWork(buildMessage(params)) }
    assertThat(exception).hasMessageThat().contains("raw_impressions_storage_params must be set")
  }

  @Test
  fun `runWork throws when vid_labeled_impressions_storage_params is not set`() = runBlocking {
    val app = createApp()
    val params = vidLabelerParams {
      dataProvider = DATA_PROVIDER_NAME
      rawImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "file:///raw-bucket/impressions"
        }
    }

    val exception = assertFailsWith<IllegalArgumentException> { app.runWork(buildMessage(params)) }
    assertThat(exception)
      .hasMessageThat()
      .contains("vid_labeled_impressions_storage_params must be set")
  }

  @Test
  fun `runWork throws when neither memoized_params nor vid_labeling_job is set`() = runBlocking {
    // No memoized_params routes to the non-memoized path, which requires a top-level
    // vid_labeling_job.
    val app = createApp()
    val params = vidLabelerParams {
      dataProvider = DATA_PROVIDER_NAME
      rawImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "file:///raw-bucket/impressions"
        }
      vidLabeledImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "file:///output-bucket/labeled"
        }
    }

    val exception = assertFailsWith<IllegalArgumentException> { app.runWork(buildMessage(params)) }
    assertThat(exception).hasMessageThat().contains("vid_labeling_job must be set")
  }

  @Test
  fun `runWork throws when KMS client not found for data provider`() = runBlocking {
    val app = createApp(kmsClients = emptyMap())
    val exception =
      assertFailsWith<IllegalArgumentException> { app.runWork(buildMessage(memoizedParams())) }
    assertThat(exception).hasMessageThat().contains("KMS client not found")
    assertThat(exception).hasMessageThat().contains(DATA_PROVIDER_NAME)
  }

  @Test
  fun `runWork throws when data_provider is empty`() = runBlocking {
    val app = createApp()
    val params = vidLabelerParams {
      rawImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "file:///raw-bucket/impressions"
        }
      vidLabeledImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = "test-project"
          impressionsBlobPrefix = "file:///output-bucket/labeled"
        }
    }

    val exception = assertFailsWith<IllegalArgumentException> { app.runWork(buildMessage(params)) }
    assertThat(exception).hasMessageThat().contains("data_provider must not be empty")
  }

  @Test
  fun `runWork loads the compiled model once across WorkItems`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
        }
    }

    val loadCount = AtomicInteger(0)
    val app =
      createApp(
        loadAssigner = { _, _ ->
          loadCount.incrementAndGet()
          mockVidAssigner
        }
      )

    // Two WorkItems for the same model blob: the shared VidModelLoader caches the compiled
    // model, so it is loaded from storage exactly once across both calls.
    app.runWork(buildMessage(memoizedParams()))
    app.runWork(buildMessage(memoizedParams()))

    assertThat(loadCount.get()).isEqualTo(1)
  }

  @Test
  fun `runWork records work-item and duration metrics on success`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
    )
    tempFolder.root.resolve("output-bucket").mkdirs()

    val reader = InMemoryMetricReader.create()
    val meter = SdkMeterProvider.builder().registerMetricReader(reader).build().get("test")
    val app =
      createApp(writeGcsObject = { _, _, _, _ -> 321L }, metrics = VidLabelerAppMetrics(meter))

    app.runWork(buildMessage(memoizedParams()))

    val collected = reader.collectAllMetrics().associateBy { it.name }
    assertThat(
        collected.getValue("edpa.vid_labeler_app.work_items_processed").longSumData.points.map {
          it.value
        }
      )
      .containsExactly(1L)
    // The done_blobs_written counter is incremented in VidLabelerApp.writeDoneBlob, which needs the
    // footer event_date; this WorkItem carries no input files so no marker (and no increment) is
    // produced. See the TODO in VidLabelerApp.resolveSharedEventDate.
    assertWorkItemDurationMetrics(collected, MODEL_LINE)
  }

  @Test
  fun `duration telemetry distinguishes three and five hours only in the extended histogram`() {
    val reader = InMemoryMetricReader.create()
    SdkMeterProvider.builder().registerMetricReader(reader).build().use { meterProvider ->
      val metrics = VidLabelerAppMetrics(meterProvider.get("test"))
      metrics.recordWorkItemDuration(10_800.0, Attributes.empty())
      metrics.recordWorkItemDuration(18_000.0, Attributes.empty())

      val collected = reader.collectAllMetrics().associateBy { it.name }
      val legacy = collected.getValue("edpa.vid_labeler_app.work_item_duration")
      val oldPoint = legacy.histogramData.points.single()
      assertThat(oldPoint.boundaries.last()).isEqualTo(10_000.0)
      assertThat(oldPoint.counts.last()).isEqualTo(2L)

      val extended = collected.getValue("edpa.vid_labeler_app.work_item_duration_v2")
      val newPoint = extended.histogramData.points.single()
      val thresholdBucket = newPoint.boundaries.indexOf(14_400.0)
      assertThat(thresholdBucket).isAtLeast(0)
      assertThat(newPoint.counts.take(thresholdBucket + 1).sum()).isEqualTo(1L)
      assertThat(newPoint.counts.drop(thresholdBucket + 1).sum()).isEqualTo(1L)
      assertThat(newPoint.counts.last()).isEqualTo(0L)
    }
  }

  @Test
  fun `runWork records mark-succeeded failure metric and does not count the work item`() =
    runBlocking {
      seedRankIndexBlob()
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doReturn
          vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.CREATED
            etag = "etag-1"
          }
        onBlocking { markVidLabelingJobSucceeded(any()) } doThrow
          StatusRuntimeException(Status.INTERNAL)
      }

      val reader = InMemoryMetricReader.create()
      val meter = SdkMeterProvider.builder().registerMetricReader(reader).build().get("test")
      val app = createApp(metrics = VidLabelerAppMetrics(meter))

      assertFailsWith<StatusException> { app.runWork(buildMessage(memoizedParams())) }

      val collected = reader.collectAllMetrics().associateBy { it.name }
      assertThat(
          collected
            .getValue("edpa.vid_labeler_app.mark_succeeded_failures")
            .longSumData
            .points
            .map { it.value }
        )
        .containsExactly(1L)
      // The failed WorkItem is not counted as processed, but its duration is still recorded.
      assertThat(
          collected["edpa.vid_labeler_app.work_items_processed"]?.longSumData?.points?.sumOf {
            it.value
          } ?: 0L
        )
        .isEqualTo(0L)
      assertWorkItemDurationMetrics(collected, MODEL_LINE)
      val failureLog =
        logRecords.single {
          it.message.contains("event=edpa.vid_labeling.label.job_succeeded ") &&
            it.message.contains("xmm.outcome=failed")
        }
      assertThat(failureLog.message).contains("xmm.lifecycle.stage=label_finalize")
      assertThat(failureLog.message).contains("xmm.error.code=grpc.INTERNAL")
      val finalizeSpan =
        spanExporter.finishedSpanItems.single { it.name == "edpa.vid_labeling.label.finalize" }
      assertThat(finalizeSpan.attributes.get(XmmTraceAttributes.OUTCOME)).isEqualTo("failed")
    }

  @Test
  fun `runWork counts a direct availability syncing failure`() = runBlocking {
    checkAvailabilitySyncingMetric(
      writeErrors = listOf(Status.INTERNAL),
      refreshedState = RawImpressionUploadModelLine.State.LABELING,
      expectedFailure = Status.Code.INTERNAL,
      expectedWrites = 1,
    )
  }

  @Test
  fun `runWork counts a failed availability syncing retry once`() = runBlocking {
    checkAvailabilitySyncingMetric(
      writeErrors = listOf(Status.ABORTED, Status.INTERNAL),
      refreshedState = RawImpressionUploadModelLine.State.LABELING,
      expectedFailure = Status.Code.INTERNAL,
      expectedWrites = 2,
    )
  }

  @Test
  fun `runWork does not count a successful availability syncing retry`() = runBlocking {
    checkAvailabilitySyncingMetric(
      writeErrors = listOf(Status.ABORTED),
      refreshedState = RawImpressionUploadModelLine.State.LABELING,
      expectedFailure = null,
      expectedWrites = 2,
    )
  }

  @Test
  fun `runWork does not count an availability syncing conflict resolved by rereading`() =
    runBlocking {
      checkAvailabilitySyncingMetric(
        writeErrors = listOf(Status.ABORTED),
        refreshedState = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING,
        expectedFailure = null,
        expectedWrites = 1,
      )
    }

  private suspend fun checkAvailabilitySyncingMetric(
    writeErrors: List<Status>,
    refreshedState: RawImpressionUploadModelLine.State,
    expectedFailure: Status.Code?,
    expectedWrites: Int,
  ) {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "etag-1"
        }
      onBlocking { markVidLabelingJobSucceeded(any()) } doReturn
        markVidLabelingJobSucceededResponse {
          vidLabelingJob = vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
          }
          lastVidLabelingJobResult =
            MarkVidLabelingJobSucceededResponseKt.lastVidLabelingJobResult {
              completedModelLines += MODEL_LINE
            }
        }
    }
    stubModelLineList(
      preMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.LABELING),
      postMark = listOf(MODEL_LINE to RawImpressionUploadModelLine.State.COMPLETED),
    )
    stubRegisteredEventDate()
    val writes = AtomicInteger()
    rawImpressionUploadModelLinesService.stub {
      onBlocking { getRawImpressionUploadModelLine(any()) } doReturn
        rawImpressionUploadModelLine {
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = refreshedState
          etag = "refreshed-etag"
        }
      onBlocking { markRawImpressionUploadModelLineAvailabilitySyncing(any()) } doAnswer
        {
          val error = writeErrors.getOrNull(writes.getAndIncrement())
          if (error != null) throw error.asRuntimeException()
          rawImpressionUploadModelLine {
            name = PARENT_NAME
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
          }
        }
    }

    val reader = InMemoryMetricReader.create()
    val meter = SdkMeterProvider.builder().registerMetricReader(reader).build().get("test")
    val metrics = VidLabelerAppMetrics(meter)
    val app = createApp(writeGcsObject = { _, _, _, _ -> 321L }, metrics = metrics)
    val message = buildMessage(taskParams())

    if (expectedFailure == null) {
      app.runWork(message)
    } else {
      val error = assertFailsWith<StatusException> { app.runWork(message) }
      assertThat(error.status.code).isEqualTo(expectedFailure)
      val failureLog =
        logRecords.single {
          it.message.contains("event=edpa.vid_labeling.label.parent_transition ") &&
            it.message.contains("xmm.outcome=failed")
        }
      assertThat(failureLog.message).contains("xmm.lifecycle.stage=label_finalize")
      assertThat(failureLog.message).contains("xmm.error.code=grpc.${expectedFailure.name}")
    }

    val transitions = argumentCaptor<MarkRawImpressionUploadModelLineAvailabilitySyncingRequest>()
    verifyBlocking(rawImpressionUploadModelLinesService, times(expectedWrites)) {
      markRawImpressionUploadModelLineAvailabilitySyncing(transitions.capture())
    }
    if (expectedWrites == 2) {
      assertThat(transitions.lastValue.etag).isEqualTo("refreshed-etag")
      assertThat(transitions.lastValue.requestId).isEqualTo(transitions.firstValue.requestId)
      assertThat(transitions.lastValue.pendingAvailabilityDatesList)
        .isEqualTo(transitions.firstValue.pendingAvailabilityDatesList)
    }

    val collected = reader.collectAllMetrics().associateBy { it.name }
    assertThat(collected.keys).doesNotContain("edpa.vid_labeler_app.mark_completed_failures")
    val failurePoints =
      collected["edpa.vid_labeler_app.mark_availability_syncing_failures"]
        ?.longSumData
        ?.points
        .orEmpty()
    if (expectedFailure == null) {
      assertThat(failurePoints).isEmpty()
    } else {
      val point = failurePoints.single()
      assertThat(point.value).isEqualTo(1L)
      assertThat(point.attributes.get(metrics.DATA_PROVIDER_ATTR)).isEqualTo(DATA_PROVIDER_NAME)
      assertThat(point.attributes.get(metrics.MODEL_LINE_ATTR)).isEqualTo(MODEL_LINE)
    }
  }

  @Test
  fun `runWork rejects a memoized WorkItem with no upload`() = runBlocking {
    assertMemoizedUploadRejected(taskParams().copy { clearRawImpressionUpload() })
  }

  @Test
  fun `runWork rejects a different upload before finalizing a succeeded memoized job`() =
    runBlocking {
      vidLabelingJobsService.stub {
        onBlocking { getVidLabelingJob(any()) } doReturn
          vidLabelingJob {
            name = VID_LABELING_JOB
            state = VidLabelingJob.State.SUCCEEDED
            etag = "job-etag"
          }
      }

      assertMemoizedUploadRejected(taskParams().copy { rawImpressionUpload = "$UPLOAD-other" })
    }

  private fun assertWorkItemDurationMetrics(
    collected: Map<String, MetricData>,
    modelLine: String?,
  ) {
    val legacy = collected.getValue("edpa.vid_labeler_app.work_item_duration")
    val extended = collected.getValue("edpa.vid_labeler_app.work_item_duration_v2")
    assertThat(legacy.unit).isEqualTo("s")
    assertThat(extended.unit).isEqualTo("s")

    val oldPoint = legacy.histogramData.points.single()
    val newPoint = extended.histogramData.points.single()
    assertThat(oldPoint.count).isEqualTo(1L)
    assertThat(newPoint.count).isEqualTo(1L)
    assertThat(newPoint.sum).isEqualTo(oldPoint.sum)
    assertThat(newPoint.attributes).isEqualTo(oldPoint.attributes)
    assertThat(
        oldPoint.attributes.get(AttributeKey.stringKey("edpa.vid_labeler_app.data_provider"))
      )
      .isEqualTo(DATA_PROVIDER_NAME)
    assertThat(oldPoint.attributes.get(AttributeKey.stringKey("edpa.vid_labeler_app.model_line")))
      .isEqualTo(modelLine)
  }

  private suspend fun assertMemoizedUploadRejected(params: VidLabelerParams) {
    val error =
      assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }

    assertThat(error).hasMessageThat().contains("raw_impression_upload")
    verifyBlocking(vidLabelingJobsService, never()) { getVidLabelingJob(any()) }
    verifyBlocking(vidLabelingJobsService, never()) { markVidLabelingJobSucceeded(any()) }
    verifyBlocking(rankIndexBlobsService, never()) { listRankIndexBlobs(any()) }
  }

  @Test
  fun `runWork rejects a labeling job from another data provider`() = runBlocking {
    seedRankIndexBlob()
    vidLabelingJobsService.stub {
      onBlocking { getVidLabelingJob(any()) } doReturn
        vidLabelingJob {
          name = VID_LABELING_JOB
          state = VidLabelingJob.State.CREATED
          etag = "job-etag"
        }
    }
    val error =
      assertFailsWith<IllegalArgumentException> {
        createApp()
          .runWork(
            buildMessage(
              taskParams().copy {
                rawImpressionUpload = "dataProviders/other/rawImpressionUploads/up1"
                vidLabelingJob = "dataProviders/other/rawImpressionUploads/up1/vidLabelingJobs/job"
              }
            )
          )
      }
    assertThat(error.message).contains("does not belong")
  }

  companion object {
    private const val PRIVATE_VALUE = "SYNTHETIC_PRIVATE_VALUE"
    private const val PRIVATE_GENDER_PATH = "profile_info.email_user_info.demo.demo_bucket.gender"
    private const val PRIVATE_AGE_PATH = "profile_info.email_user_info.demo.demo_bucket.age"
    private const val DATA_PROVIDER_NAME = "dataProviders/edp123"
    private const val UPLOAD = "dataProviders/edp123/rawImpressionUploads/up1"
    private const val VID_LABELING_JOB =
      "dataProviders/edp123/rawImpressionUploads/up1/vidLabelingJobs/vlj-0"
    private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml1"
    private const val SIBLING_MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml2"
    private const val PARENT_NAME =
      "dataProviders/edp123/rawImpressionUploads/up1/rawImpressionUploadModelLines/rl1"
    private const val HEALING_OPERATION_ID = "healing-1"
    private const val HEALING_OPERATION =
      "dataProviders/edp123/uploadHealingOperations/$HEALING_OPERATION_ID"
    private const val RANK_BLOB_KEY = "rank-index/dayOnly/pool0"
    private val DONE_OBJECT_CREATE_TIME: Instant = Instant.parse("2026-06-30T00:00:00Z")
  }
}
