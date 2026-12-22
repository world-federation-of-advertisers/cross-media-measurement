// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.service.v1alpha

import com.google.auth.oauth2.IdTokenProvider
import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.aead.AeadConfig
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.Any as ProtoAny
import com.google.protobuf.ByteString
import com.google.protobuf.Descriptors
import com.google.protobuf.Message
import com.google.protobuf.Parser
import com.google.protobuf.Struct
import com.google.protobuf.util.Timestamps
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpHandler
import com.sun.net.httpserver.HttpServer
import io.grpc.ForwardingServerCall
import io.grpc.ForwardingServerCallListener
import io.grpc.Metadata
import io.grpc.ServerCall
import io.grpc.ServerCallHandler
import io.grpc.ServerInterceptor
import io.grpc.ServerInterceptors
import io.grpc.Status
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.net.URI
import java.nio.file.Paths
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FSDataInputStream
import org.apache.hadoop.fs.FileStatus
import org.apache.hadoop.fs.Path
import org.apache.hadoop.fs.RawLocalFileSystem
import org.junit.After
import org.junit.Before
import org.junit.ClassRule
import org.junit.Rule
import org.junit.rules.TemporaryFolder
import org.junit.rules.TestRule
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.wfanet.measurement.api.v2alpha.DataProvider
import org.wfanet.measurement.api.v2alpha.DataProvidersGrpcKt
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.api.v2alpha.GetDataProviderRequest
import org.wfanet.measurement.api.v2alpha.GetModelLineRequest
import org.wfanet.measurement.api.v2alpha.ListModelLinesRequest
import org.wfanet.measurement.api.v2alpha.ListModelRolloutsRequest
import org.wfanet.measurement.api.v2alpha.ListModelShardsRequest
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelRolloutsGrpcKt
import org.wfanet.measurement.api.v2alpha.ModelShardKt.modelBlob
import org.wfanet.measurement.api.v2alpha.ModelShardsGrpcKt
import org.wfanet.measurement.api.v2alpha.PopulationSpec
import org.wfanet.measurement.api.v2alpha.PopulationSpecKt
import org.wfanet.measurement.api.v2alpha.ReplaceDataAvailabilityIntervalsRequest
import org.wfanet.measurement.api.v2alpha.dataProvider
import org.wfanet.measurement.api.v2alpha.event_templates.testing.Person
import org.wfanet.measurement.api.v2alpha.event_templates.testing.TestEvent
import org.wfanet.measurement.api.v2alpha.event_templates.testing.person
import org.wfanet.measurement.api.v2alpha.listModelLinesResponse
import org.wfanet.measurement.api.v2alpha.listModelRolloutsResponse
import org.wfanet.measurement.api.v2alpha.listModelShardsResponse
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.api.v2alpha.modelRollout
import org.wfanet.measurement.api.v2alpha.modelShard
import org.wfanet.measurement.api.v2alpha.populationSpec
import org.wfanet.measurement.common.edpaggregator.VidLabelingDispatchWorkItems
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toLocalDate
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.securecomputation.WatchedPathKt.controlPlaneQueueSink
import org.wfanet.measurement.config.securecomputation.WatchedPathKt.httpEndpointSink
import org.wfanet.measurement.config.securecomputation.watchedPath
import org.wfanet.measurement.edpaggregator.EncryptedStorage
import org.wfanet.measurement.edpaggregator.ModelLineCutover
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilityBlobs
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySync
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySyncLeaseRunner
import org.wfanet.measurement.edpaggregator.dataavailability.ExternalDataAvailabilitySnapshotChangedException
import org.wfanet.measurement.edpaggregator.dataavailability.GenerationMatchedBlobMetadataUpdater
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcDataAvailabilitySyncLeaseClient
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcManagedDoneObjectResolver
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilitySyncWorkItem
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilitySyncWorkItemProcessor
import org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.validateWorkItemDoneObjectGeneration
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.InternalApiServices as EdpaInternalApiServices
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata as EdpaSchemata
import org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling.testing.VidLabelingDispatchWorkItemTestRunner
import org.wfanet.measurement.edpaggregator.rawimpressions.GENERATION_PATH_PREFIX
import org.wfanet.measurement.edpaggregator.rawimpressions.RankIndexStore
import org.wfanet.measurement.edpaggregator.rawimpressions.RawImpressionFileMetadata
import org.wfanet.measurement.edpaggregator.rawimpressions.SubpoolFingerprintsStore
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor
import org.wfanet.measurement.edpaggregator.rawimpressions.readEventDateFromFooter
import org.wfanet.measurement.edpaggregator.resultsfulfiller.StorageEventReader
import org.wfanet.measurement.edpaggregator.service.UploadHealingOperationKey
import org.wfanet.measurement.edpaggregator.subpoolassigner.SubpoolAssignerApp
import org.wfanet.measurement.edpaggregator.subpoolassigner.VirtualPeoplePoolEmitLabeler
import org.wfanet.measurement.edpaggregator.telemetry.VidLabelingTraceAttributes
import org.wfanet.measurement.edpaggregator.testing.TestEncryptedStorage
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.tools.DispatchFailer
import org.wfanet.measurement.edpaggregator.tools.FailedDispatchRetrier
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.SubpoolAssignerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidRankBuilderParams
import org.wfanet.measurement.edpaggregator.v1alpha.ageBucket
import org.wfanet.measurement.edpaggregator.v1alpha.ageRange
import org.wfanet.measurement.edpaggregator.v1alpha.approveUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.bucketLookup
import org.wfanet.measurement.edpaggregator.v1alpha.enumLookup
import org.wfanet.measurement.edpaggregator.v1alpha.externalDataAvailabilitySyncParams
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadCorrectionCandidateRequest
import org.wfanet.measurement.edpaggregator.v1alpha.labelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadCorrectionCandidatesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineAvailabilitySynchronizedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.retryUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.scalarColumn
import org.wfanet.measurement.edpaggregator.v1alpha.subpoolAssignerParams
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.vidLabelingDispatcherParams
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys
import org.wfanet.measurement.edpaggregator.vidlabeler.ParquetImpressionConverter
import org.wfanet.measurement.edpaggregator.vidlabeler.PopulationAttributeWriter
import org.wfanet.measurement.edpaggregator.vidlabeler.VidLabelerApp
import org.wfanet.measurement.edpaggregator.vidlabeler.VirtualPeopleVidAssigner
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItemPublisher
import org.wfanet.measurement.edpaggregator.vidlabeling.DataAvailabilitySyncWorkItems
import org.wfanet.measurement.edpaggregator.vidlabeling.RawImpressionBlobMetadata
import org.wfanet.measurement.edpaggregator.vidlabeling.RawImpressionUploadManifestClassifier
import org.wfanet.measurement.edpaggregator.vidlabeling.RequestIds
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatchSequencer
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatcher
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMetadataReader
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMonitor
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMonitorMetrics
import org.wfanet.measurement.edpaggregator.vidlabeling.WorkItemIds
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneBlobReplayer
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneObjectMetadata
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneObjectMetadataReader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.EvictUploader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.GrpcCorrectionCandidateCleaner
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.GrpcHealingOperationStore
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.RawImpressionUploadCorrectionPlanner
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.RecoverUploader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.VidLabelingHealingController
import org.wfanet.measurement.edpaggregator.vidrankbuilder.LastSeenDayBytes
import org.wfanet.measurement.edpaggregator.vidrankbuilder.SubpoolRanker
import org.wfanet.measurement.edpaggregator.vidrankbuilder.SubpoolRetention
import org.wfanet.measurement.edpaggregator.vidrankbuilder.UserIdDigestBytes
import org.wfanet.measurement.edpaggregator.vidrankbuilder.VidRankBuilder
import org.wfanet.measurement.edpaggregator.vidrankbuilder.VidRankBuilderApp
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidate as InternalCandidate
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidateServiceGrpcKt as InternalCorrectionCandidateServiceGrpcKt
import org.wfanet.measurement.internal.edpaggregator.createQuarantinedRawImpressionUploadRequest
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUpload as internalRawImpressionUpload
import org.wfanet.measurement.internal.edpaggregator.rawImpressionUploadCorrectionCandidate as internalCandidate
import org.wfanet.measurement.internal.edpaggregator.registerDetectedRawImpressionUploadCorrectionCandidateRequest
import org.wfanet.measurement.queue.MessageConsumer
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CompleteWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.EnsureWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.FailWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.GetWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.RenewWorkItemAttemptRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.RetryWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem.WorkItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttempt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt
import org.wfanet.measurement.securecomputation.datawatcher.DataWatcher
import org.wfanet.measurement.securecomputation.datawatcher.WatchedBlobs
import org.wfanet.measurement.securecomputation.datawatcher.testing.DataWatcherSubscribingStorageClient
import org.wfanet.measurement.securecomputation.deploy.gcloud.testing.TestIdTokenProvider
import org.wfanet.measurement.securecomputation.service.WorkItemGenerationMismatchException
import org.wfanet.measurement.securecomputation.service.WorkItemInvalidStateException
import org.wfanet.measurement.storage.BlobChangedException
import org.wfanet.measurement.storage.BlobMetadataStorageClient
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.ParquetEncryptionConfig
import org.wfanet.measurement.storage.ParquetStorageClient
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.filesystem.FileSystemStorageClient
import org.wfanet.measurement.storage.parquetRow
import org.wfanet.measurement.storage.parquetValue
import org.wfanet.virtualpeople.common.Gender

data class PipelineHarnessConfig(
  val dataProviderName: String = "dataProviders/dp1",
  val eventDescriptor: Descriptors.Descriptor = TestEvent.getDescriptor(),
  val populationSpec: PopulationSpec? = null,
  val eventTemplateFieldMapping: Map<String, String> = emptyMap(),
  val fixedDoubleColumns: Map<String, Double> = emptyMap(),
  val fixedStringColumns: Map<String, String> = emptyMap(),
  val additionalEntityKeyColumns: Map<String, String> = emptyMap(),
  val getModelLine: (suspend (GetModelLineRequest) -> ModelLine)? = null,
  val extraModelLines: List<ModelLineFixture> = emptyList(),
  val includeDefaultModelLines: Boolean = true,
  val externalModelLines: Set<String> = emptySet(),
  val publishAvailability: (suspend (ReplaceDataAvailabilityIntervalsRequest) -> Unit)? = null,
  val initiallyVisibleModelLines: Set<String>? = null,
  val numberOfShards: Int = 1,
  val rankStripes: Int = 1,
  val redeliveryDelayMillis: Long = 1_000L,
  val maxDeliveryAttempts: Int = 5,
  val maxFileBatchSizeBytes: Long = 10_000_000L,
  val retentionDays: Int = 30,
  val errorIfGapsExist: Boolean = false,
  val modelLineCutovers: List<ModelLineCutover> = emptyList(),
  val modelLineMap: Map<String, List<String>> = emptyMap(),
  val modelLineActiveStarts: Map<String, Instant> = emptyMap(),
  val modelLineActiveEnds: Map<String, Instant> = emptyMap(),
  val dispatcherClockUsesToday: Boolean = false,
  val queuedDispatch: Boolean = false,
  val workItemClock: Clock = Clock.systemUTC(),
  val initialToday: LocalDate = LocalDate.of(2026, 9, 3),
)

data class ModelLineFixture(
  val name: String,
  val release: String,
  val memoized: Boolean,
  val activeStart: Instant,
  val activeEnd: Instant? = null,
  val populationSpec: PopulationSpec? = null,
)

data class RawEventFixture(
  val eventId: String,
  val personId: String,
  val eventDate: LocalDate,
  val gender: String = "MALE",
  val ageGroup: String = "YEARS_18_TO_34",
  val timestampMicros: Long? = null,
)

data class RankEntryFixture(
  val digest: UserIdDigest,
  val poolOffset: Long,
  val rank: Int,
  val lastSeen: LocalDate,
)

@RunWith(JUnit4::class)
abstract class VidLabelingPipelineTestHarness(
  protected val pipelineConfig: PipelineHarnessConfig = PipelineHarnessConfig()
) {
  protected val providerName: String = pipelineConfig.dataProviderName
  protected val tempFolder = TemporaryFolder()
  protected val edpaDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, EdpaSchemata.EDP_AGGREGATOR_CHANGELOG_PATH)
  protected val workItemTransport =
    InProcessWorkItemTransport(
      pipelineConfig.redeliveryDelayMillis,
      pipelineConfig.maxDeliveryAttempts,
      pipelineConfig.workItemClock,
    )
  protected val edpaInternalServer = GrpcTestServerRule {
    EdpaInternalApiServices.build(edpaDatabase.databaseClient, EmptyCoroutineContext)
      .toList()
      .forEach { addService(it) }
  }

  protected val comparisonPopulationSpec: PopulationSpec
    get() = pipelineConfig.populationSpec ?: POPULATION_SPEC

  protected val modelLineFixtures =
    (if (pipelineConfig.includeDefaultModelLines)
      listOf(
        ModelLineFixture(
          MEMOIZED_MODEL_LINE,
          MEMOIZED_RELEASE,
          memoized = true,
          pipelineConfig.modelLineActiveStarts[MEMOIZED_MODEL_LINE]
            ?: EVENT_DATE.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant(),
          EVENT_DATE.plusDays(10).atStartOfDay(ZoneOffset.UTC).toInstant(),
        ),
        ModelLineFixture(
          DIRECT_MODEL_LINE,
          DIRECT_RELEASE,
          memoized = false,
          pipelineConfig.modelLineActiveStarts[DIRECT_MODEL_LINE]
            ?: EVENT_DATE.minusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant(),
          pipelineConfig.modelLineActiveEnds[DIRECT_MODEL_LINE]
            ?: EVENT_DATE.plusDays(10).atStartOfDay(ZoneOffset.UTC).toInstant(),
        ),
      )
    else emptyList()) + pipelineConfig.extraModelLines
  protected val visibleModelLineNames = ConcurrentHashMap.newKeySet<String>()
  protected val today = AtomicReference(pipelineConfig.initialToday)
  protected val modelLines =
    modelLineFixtures.map { fixture ->
      modelLine {
        name = fixture.name
        type = ModelLine.Type.PROD
        activeStartTime = fixture.activeStart.toProtoTime()
        fixture.activeEnd?.let { activeEndTime = it.toProtoTime() }
      }
    }
  protected val modelLinesService =
    object : ModelLinesGrpcKt.ModelLinesCoroutineImplBase() {
      override suspend fun listModelLines(request: ListModelLinesRequest) = listModelLinesResponse {
        modelLines +=
          this@VidLabelingPipelineTestHarness.modelLines.filter {
            it.name in visibleModelLineNames &&
              checkNotNull(ModelLineKey.fromName(it.name)).parentKey.toName() == request.parent
          }
      }

      override suspend fun getModelLine(request: GetModelLineRequest): ModelLine =
        pipelineConfig.getModelLine?.invoke(request)
          ?: modelLines.single { it.name == request.name }
    }
  protected val modelRolloutsService =
    object : ModelRolloutsGrpcKt.ModelRolloutsCoroutineImplBase() {
      override suspend fun listModelRollouts(request: ListModelRolloutsRequest) =
        listModelRolloutsResponse {
          modelRollouts += modelRollout {
            modelRelease = modelLineFixtures.single { it.name == request.parent }.release
          }
        }
    }
  protected val modelShardsService =
    object : ModelShardsGrpcKt.ModelShardsCoroutineImplBase() {
      override suspend fun listModelShards(request: ListModelShardsRequest) =
        listModelShardsResponse {
          modelShards +=
            modelLineFixtures.map { fixture ->
              modelShard {
                name = "$providerName/modelShards/${fixture.name.substringAfterLast('/')}"
                modelRelease = fixture.release
                modelBlob = modelBlob { modelBlobPath = modelBlobUri }
                memoizedVidAssignmentEnabled = fixture.memoized
              }
            }
        }
    }
  protected val dataProvidersService =
    RecordingDataProvidersService(pipelineConfig.publishAvailability)
  protected val edpaBeforeCallFaults = BeforeCallFaultInterceptor()
  protected val edpaPublicServer = GrpcTestServerRule {
    Services.build(edpaInternalServer.channel).toList().forEach {
      addService(ServerInterceptors.intercept(it, edpaBeforeCallFaults))
    }
    addService(modelLinesService)
    addService(modelRolloutsService)
    addService(modelShardsService)
    addService(dataProvidersService)
  }
  protected val workItemRpcFaults = BeforeCallFaultInterceptor()
  protected val workItemPublicServer = GrpcTestServerRule {
    addService(ServerInterceptors.intercept(workItemTransport.workItemsService, workItemRpcFaults))
    addService(
      ServerInterceptors.intercept(workItemTransport.workItemAttemptsService, workItemRpcFaults)
    )
  }

  @get:Rule
  val ruleChain: TestRule =
    chainRulesSequentially(
      tempFolder,
      edpaDatabase,
      edpaInternalServer,
      edpaPublicServer,
      workItemPublicServer,
    )

  protected lateinit var rootKey: String
  protected lateinit var fileBucket: String
  protected lateinit var fileStorageRoot: File
  protected lateinit var rawPrefix: String
  protected lateinit var outputPrefix: String
  protected lateinit var externalOutputPrefix: String
  protected lateinit var modelBlobUri: String
  protected lateinit var kekUri: String
  protected lateinit var fileStorage: GenerationEnforcingStorageClient
  protected lateinit var mapStorage: UriNormalizingStorageClient
  protected lateinit var rawEventStorage: DataWatcherSubscribingStorageClient
  protected lateinit var outputEventStorage: DataWatcherSubscribingStorageClient
  protected lateinit var metadataStorage: RecordingBlobMetadataStorageClient
  protected lateinit var kmsClient: KmsClient
  protected lateinit var rawWatcher: DataWatcher
  protected lateinit var outputWatcher: DataWatcher
  protected lateinit var httpServer: HttpServer
  protected lateinit var appScope: CoroutineScope
  protected val appJobs = mutableListOf<Job>()
  protected val endpointFailure = AtomicReference<Throwable?>()
  protected val externalAvailabilityDeliveries = AtomicInteger()
  private val externalAvailabilityStagePause = AtomicReference<AvailabilityStagePause?>()
  private val outputDeleteHook = AtomicReference<OutputDeleteHook?>()

  protected lateinit var uploadsStub:
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
  protected lateinit var filesStub:
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
  protected lateinit var modelLineRowsStub:
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
  protected lateinit var rankIndexBlobsStub:
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
  protected lateinit var impressionMetadataStub:
    ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
  protected lateinit var correctionDetectionStub:
    InternalCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineStub
  protected lateinit var correctionCandidatesStub:
    RawImpressionUploadCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineStub
  protected lateinit var operationsStub:
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub
  protected lateinit var workItemsStub: WorkItemsGrpcKt.WorkItemsCoroutineStub
  protected lateinit var workItemAttemptsStub: WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
  protected lateinit var dispatchSequencer: VidLabelingDispatchSequencer
  protected lateinit var dispatchWorkItemProcessor: VidLabelingDispatchWorkItemTestRunner
  protected lateinit var internalDataAvailabilitySync: DataAvailabilitySync
  protected lateinit var externalDataAvailabilitySync: DataAvailabilitySync
  private lateinit var availabilityWorkItemProcessor: DataAvailabilitySyncWorkItemProcessor

  private data class ManagedAvailabilityPause(
    val upload: String,
    val modelLine: String,
    val pause: AvailabilityStagePause,
  )

  private val managedAvailabilityStagePause =
    java.util.concurrent.atomic.AtomicReference<ManagedAvailabilityPause?>()

  protected fun pauseManagedAvailabilityStage(
    upload: String,
    modelLine: String,
    stage: DataAvailabilitySync.Stage,
  ): AvailabilityStagePause {
    val pause = AvailabilityStagePause(stage)
    check(
      managedAvailabilityStagePause.compareAndSet(
        null,
        ManagedAvailabilityPause(upload, modelLine, pause),
      )
    )
    return pause
  }

  private fun pauseManagedAvailabilityStage(
    upload: String,
    modelLine: String,
    stage: DataAvailabilitySync.Stage,
    onStage: (DataAvailabilitySync.Stage) -> Unit,
  ) {
    onStage(stage)
    val selected = managedAvailabilityStagePause.get() ?: return
    if (
      selected.upload != upload ||
        selected.modelLine != modelLine ||
        selected.pause.stage != stage ||
        !managedAvailabilityStagePause.compareAndSet(selected, null)
    )
      return
    selected.pause.reached.complete(Unit)
    runBlocking { selected.pause.resume.await() }
  }

  protected class AvailabilityStagePause
  internal constructor(
    internal val stage: DataAvailabilitySync.Stage,
    internal val reached: CompletableDeferred<Unit> = CompletableDeferred(),
    internal val resume: CompletableDeferred<Unit> = CompletableDeferred(),
  ) {
    suspend fun awaitReached() = reached.await()

    fun release() {
      resume.complete(Unit)
    }
  }

  protected fun pauseNextExternalAvailabilityStage(
    stage: DataAvailabilitySync.Stage
  ): AvailabilityStagePause {
    val pause = AvailabilityStagePause(stage)
    check(externalAvailabilityStagePause.compareAndSet(null, pause))
    return pause
  }

  private fun pauseExternalAvailabilityStage(stage: DataAvailabilitySync.Stage) {
    val pause = externalAvailabilityStagePause.get() ?: return
    if (pause.stage != stage || !externalAvailabilityStagePause.compareAndSet(pause, null)) return
    pause.reached.complete(Unit)
    runBlocking { pause.resume.await() }
  }

  @Before
  fun setUp() {
    AeadConfig.register()
    GenerationMatchedTestHadoopFileSystem.resetRecordedReads()
    visibleModelLineNames.clear()
    visibleModelLineNames +=
      pipelineConfig.initiallyVisibleModelLines ?: modelLineFixtures.map { it.name }
    today.set(pipelineConfig.initialToday)
    val absoluteRoot = tempFolder.root.toPath().toAbsolutePath().toString().removePrefix("/")
    fileBucket = absoluteRoot.substringBefore('/')
    rootKey = absoluteRoot.substringAfter('/')
    fileStorageRoot = File("/$fileBucket")
    rawPrefix = "gs://$fileBucket/$rootKey/raw"
    outputPrefix = "file:///$fileBucket/$rootKey/output"
    externalOutputPrefix = "gs://$fileBucket/$rootKey/output/external"
    modelBlobUri = "file:///$fileBucket/$rootKey/models/model.riegeli"
    kekUri = "fake-kms://vid-labeling/$rootKey"
    fileStorage =
      GenerationEnforcingStorageClient(
        FileSystemStorageClient(fileStorageRoot),
        fileStorageRoot,
        tempFolder.newFolder("rank-storage"),
      )
    mapStorage = UriNormalizingStorageClient(fileStorage)
    metadataStorage = RecordingBlobMetadataStorageClient(fileStorage)
    kmsClient = TestEncryptedStorage.buildFakeKmsClient(kekUri, keyTemplate = "AES128_GCM")

    runBlocking {
      val modelPath =
        Paths.get(
          Runfiles.preload()
            .unmapped()
            .rlocation(
              "_main/src/main/resources/testing/labeler/" +
                "memoized_reference_test_model_riegeli_list"
            )
        )
      fileStorage.writeBlob(
        SelectedStorageClient.parseBlobUri(modelBlobUri).key,
        flowOf(ByteString.copyFrom(java.nio.file.Files.readAllBytes(modelPath))),
      )
    }

    uploadsStub =
      RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(
        edpaPublicServer.channel
      )
    filesStub =
      RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(
        edpaPublicServer.channel
      )
    modelLineRowsStub =
      RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
        edpaPublicServer.channel
      )
    rankIndexBlobsStub =
      RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(edpaPublicServer.channel)
    impressionMetadataStub =
      ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub(
        edpaPublicServer.channel
      )
    correctionDetectionStub =
      InternalCorrectionCandidateServiceGrpcKt
        .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(edpaInternalServer.channel)
    correctionCandidatesStub =
      RawImpressionUploadCorrectionCandidateServiceGrpcKt
        .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(edpaPublicServer.channel)
    operationsStub =
      UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(
        edpaPublicServer.channel
      )
    workItemsStub = WorkItemsGrpcKt.WorkItemsCoroutineStub(workItemPublicServer.channel)
    workItemAttemptsStub =
      WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub(workItemPublicServer.channel)

    val configsByModelLine =
      modelLineFixtures.associate { fixture ->
        fixture.name to
          modelLineConfig()
            .toBuilder()
            .apply {
              if (fixture.populationSpec != null) {
                populationSpecBlobUri = populationSpecUri(fixture)
              }
            }
            .build()
      }
    dispatchSequencer =
      VidLabelingDispatchSequencer(
        rawImpressionUploadStub = uploadsStub,
        rawImpressionUploadModelLineStub = modelLineRowsStub,
        rankIndexBlobStub = rankIndexBlobsStub,
        uploadHealingOperationStub = operationsStub,
        workItemsStub = workItemsStub,
        poolAssignmentJobStub =
          PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
            edpaPublicServer.channel
          ),
        modelRolloutsStub =
          ModelRolloutsGrpcKt.ModelRolloutsCoroutineStub(edpaPublicServer.channel),
        modelShardsStub = ModelShardsGrpcKt.ModelShardsCoroutineStub(edpaPublicServer.channel),
        modelLinesStub = ModelLinesGrpcKt.ModelLinesCoroutineStub(edpaPublicServer.channel),
        dataProviderName = providerName,
        vidLabelerParamsTemplate = vidLabelerParamsTemplate(),
        subpoolAssignerParamsTemplate = subpoolAssignerParamsTemplate(),
        queueName = VID_LABELER_QUEUE,
        poolAssignerQueueName = POOL_ASSIGNER_QUEUE,
        numberOfShards = pipelineConfig.numberOfShards,
        modelLineConfigs = configsByModelLine,
        validateEventTemplateVersion = { _, version ->
          EventTemplates.getPopulationFields(pipelineConfig.eventDescriptor, version)
        },
        rawImpressionUploadFileStub = filesStub,
        vidLabelingJobStub =
          VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(edpaPublicServer.channel),
        maxFileBatchSizeBytes = pipelineConfig.maxFileBatchSizeBytes,
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )

    val dispatcherFactory = { overrides: List<String>, source: String?, operation: String? ->
      VidLabelingDispatcher(
        storageClient = fileStorage,
        rawImpressionUploadStub = uploadsStub,
        rawImpressionUploadFilesStub = filesStub,
        correctionDetectionStub = correctionCandidatesStub,
        rawImpressionUploadModelLineStub = modelLineRowsStub,
        rankIndexBlobStub = rankIndexBlobsStub,
        modelLinesStub = ModelLinesGrpcKt.ModelLinesCoroutineStub(edpaPublicServer.channel),
        dispatchSequencer = dispatchSequencer,
        dataProviderName = providerName,
        modelSuiteName =
          checkNotNull(ModelLineKey.fromName(modelLineFixtures.first().name)).parentKey.toName(),
        overrideModelLines = overrides,
        recoverySourceUpload = source,
        recoveryOperationId = operation,
        modelLineConfigs = configsByModelLine,
        readEventDate = { uri -> readEventDate(uri) },
        readBlobMetadata = { key -> blobMetadata(key) },
        readBlobVersionMetadata = { key, generation -> blobVersionMetadata(key, generation) },
        getHealingOperation = { name -> readHealingOperation(name) },
        getCorrectionCandidate = { name -> getCorrectionCandidate(name) },
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
        clock =
          Clock.fixed(
            if (pipelineConfig.dispatcherClockUsesToday)
              today.get().atStartOfDay(ZoneOffset.UTC).toInstant()
            else NOW,
            ZoneOffset.UTC,
          ),
      )
    }

    dispatchWorkItemProcessor =
      VidLabelingDispatchWorkItemTestRunner(
        workItemsStub,
        workItemAttemptsStub,
        { app, source, guard ->
          guard()
          dispatcherFactory(
              emptyList(),
              app.recovery.sourceUpload.takeIf { it.isNotEmpty() },
              UploadHealingOperationKey.fromName(app.recovery.uploadHealingOperation)
                ?.uploadHealingOperationId,
            )
            .upload(source.dataPath, source.generation)
        },
      )

    internalDataAvailabilitySync =
      DataAvailabilitySync(
        edpImpressionPath = SelectedStorageClient.parseBlobUri(outputPrefix).key,
        storageClient = metadataStorage,
        dataProvidersStub =
          DataProvidersGrpcKt.DataProvidersCoroutineStub(edpaPublicServer.channel),
        impressionMetadataServiceStub = impressionMetadataStub,
        dataProviderName = providerName,
        throttler = ImmediateThrottler,
        impressionMetadataBatchSize = 100,
        modelLineMap = pipelineConfig.modelLineMap,
        modelLineCutovers = pipelineConfig.modelLineCutovers,
        modelLineDataSources =
          pipelineConfig.modelLineCutovers
            .flatMap { listOf(it.historicalModelLine, it.replacementModelLine) }
            .associateWith {
              DataAvailabilitySync.ModelLineDataSource(
                metadataStorage,
                SelectedStorageClient.parseBlobUri(
                    if (it in pipelineConfig.externalModelLines) externalOutputPrefix
                    else outputPrefix
                  )
                  .key,
              )
            },
        managedDoneObjectResolver = {
          GrpcManagedDoneObjectResolver(
            providerName,
            uploadsStub,
            modelLineRowsStub,
            filesStub,
            VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(
              edpaPublicServer.channel
            ),
            ImmediateThrottler,
          )
        },
        errorIfGapsExist = pipelineConfig.errorIfGapsExist,
        publishEventGroupActivities = null,
        availabilityImpressionPaths =
          listOf(
            SelectedStorageClient.parseBlobUri(outputPrefix).key,
            SelectedStorageClient.parseBlobUri(externalOutputPrefix).key,
          ),
      )
    externalDataAvailabilitySync =
      DataAvailabilitySync(
        edpImpressionPath = SelectedStorageClient.parseBlobUri(externalOutputPrefix).key,
        storageClient = metadataStorage,
        dataProvidersStub =
          DataProvidersGrpcKt.DataProvidersCoroutineStub(edpaPublicServer.channel),
        impressionMetadataServiceStub = impressionMetadataStub,
        dataProviderName = providerName,
        throttler = ImmediateThrottler,
        impressionMetadataBatchSize = 100,
        modelLineMap = pipelineConfig.modelLineMap,
        modelLineCutovers = pipelineConfig.modelLineCutovers,
        modelLineDataSources =
          pipelineConfig.modelLineCutovers
            .flatMap { listOf(it.historicalModelLine, it.replacementModelLine) }
            .associateWith {
              DataAvailabilitySync.ModelLineDataSource(
                metadataStorage,
                SelectedStorageClient.parseBlobUri(
                    if (it in pipelineConfig.externalModelLines) externalOutputPrefix
                    else outputPrefix
                  )
                  .key,
              )
            },
        managedDoneObjectResolver = {
          GrpcManagedDoneObjectResolver(
            providerName,
            uploadsStub,
            modelLineRowsStub,
            filesStub,
            VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(
              edpaPublicServer.channel
            ),
            ImmediateThrottler,
          )
        },
        errorIfGapsExist = pipelineConfig.errorIfGapsExist,
        publishEventGroupActivities = null,
        generationMatchedMetadataUpdater = metadataStorage.generationMatchedMetadataUpdater,
        availabilityImpressionPaths =
          listOf(
            SelectedStorageClient.parseBlobUri(outputPrefix).key,
            SelectedStorageClient.parseBlobUri(externalOutputPrefix).key,
          ),
      )

    httpServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    httpServer.createContext(
      "/raw",
      SuspendingHttpHandler(endpointFailure::set) { exchange ->
        dispatcherFactory(
            exchange.requestHeaders.getFirst(OVERRIDE_MODEL_LINES_HEADER)?.split(',').orEmpty(),
            exchange.requestHeaders.getFirst(RECOVERY_SOURCE_UPLOAD_HEADER),
            exchange.requestHeaders.getFirst(EVICTION_OPERATION_ID_HEADER),
          )
          .upload(
            checkNotNull(exchange.requestHeaders.getFirst(DATA_WATCHER_PATH_HEADER)),
            checkNotNull(exchange.requestHeaders.getFirst(DATA_WATCHER_GENERATION_HEADER)).toLong(),
          )
      },
    )
    httpServer.start()

    val endpoint = "http://127.0.0.1:${httpServer.address.port}"
    val idTokenProvider: IdTokenProvider = TestIdTokenProvider()
    rawWatcher =
      DataWatcher(
        workItemsStub,
        listOf(
          watchedPath {
            identifier = "raw-upload"
            sourcePathRegex = "${Regex.escape(rawPrefix)}/.+/done"
            if (pipelineConfig.queuedDispatch) {
              controlPlaneQueueSink = controlPlaneQueueSink {
                queue = VidLabelingDispatchWorkItems.QUEUE
                appParams = vidLabelingDispatcherParams { dataProvider = providerName }.pack()
              }
            } else {
              httpEndpointSink = httpEndpointSink {
                endpointUri = "$endpoint/raw"
                appParams = Struct.getDefaultInstance()
              }
            }
          }
        ),
        idTokenProvider = idTokenProvider,
      )
    outputWatcher =
      DataWatcher(
        workItemsStub,
        listOf(
          watchedPath {
            identifier = "labeled-output"
            sourcePathRegex = "${Regex.escape(externalOutputPrefix)}/model-line/.+/done"
            controlPlaneQueueSink = controlPlaneQueueSink {
              queue = DataAvailabilitySyncWorkItems.QUEUE
              serializationKey = "data-availability:$providerName"
              appParams =
                ProtoAny.pack(externalDataAvailabilitySyncParams { dataProvider = providerName })
            }
          }
        ),
        idTokenProvider = idTokenProvider,
      )
    rawEventStorage = DataWatcherSubscribingStorageClient(fileStorage, "gs://$fileBucket/")
    outputEventStorage = DataWatcherSubscribingStorageClient(fileStorage, "gs://$fileBucket/")
    rawEventStorage.subscribe(rawWatcher)
    outputEventStorage.subscribe(outputWatcher)

    availabilityWorkItemProcessor =
      DataAvailabilitySyncWorkItemProcessor(
        workItemsStub,
        workItemAttemptsStub,
        DataAvailabilitySyncLeaseRunner(
          GrpcDataAvailabilitySyncLeaseClient(
            DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub(
              edpaPublicServer.channel
            )
          ),
          renewalDelay = { delay(it) },
        ),
        synchronize = { workItem, lease, onStage ->
          if (workItem.isExternal) {
            externalAvailabilityDeliveries.incrementAndGet()
            externalDataAvailabilitySync.sync(
              workItem.doneBlobUri,
              dataAvailabilitySyncLease = lease.name,
              doneBlobGeneration = workItem.doneBlobGeneration,
              externalDoneBlobCreateTime = workItem.doneBlobCreateTime,
              onStage = { stage ->
                onStage(stage)
                pauseExternalAvailabilityStage(stage)
              },
              ensureLeaseActive = lease::invoke,
            )
          } else {
            val rawImpressionBlobUris =
              listUploadFiles(workItem.appParams.triggeringRawImpressionUpload)
                .filter { it.eventDate.toLocalDate() == workItem.eventDate }
                .map { it.blobUri }
            check(rawImpressionBlobUris.isNotEmpty())
            internalDataAvailabilitySync.sync(
              workItem.doneBlobUri,
              dataAvailabilitySyncLease = lease.name,
              doneBlobGeneration = workItem.doneBlobGeneration,
              discoveryMode =
                DataAvailabilitySync.DiscoveryMode.VidLabelerOutputs(
                  rawImpressionUpload = workItem.appParams.triggeringRawImpressionUpload,
                  rawImpressionBlobUris = rawImpressionBlobUris,
                  modelLine = workItem.appParams.modelLine,
                  eventDate = workItem.eventDate,
                ),
              onStage = { stage ->
                pauseManagedAvailabilityStage(
                  workItem.appParams.triggeringRawImpressionUpload,
                  workItem.appParams.modelLine,
                  stage,
                  onStage,
                )
              },
              ensureLeaseActive = lease::invoke,
            )
          }
        },
        verifyDoneObject = { workItem ->
          val key = SelectedStorageClient.parseBlobUri(workItem.doneBlobUri).key
          val actualGeneration = fileStorage.getFreshnessToken(key)?.toLong()
          validateWorkItemDoneObjectGeneration(actualGeneration, workItem.doneBlobGeneration)
        },
        markAvailabilitySynchronized = { workItem ->
          modelLineRowsStub.markRawImpressionUploadModelLineAvailabilitySynchronized(
            markRawImpressionUploadModelLineAvailabilitySynchronizedRequest {
              name = workItem.rawImpressionUploadModelLineName
              eventDate = workItem.appParams.eventDate
              requestId =
                RequestIds.forMarkRawImpressionUploadModelLineAvailabilitySynchronized(
                  workItem.rawImpressionUploadModelLineName,
                  workItem.eventDate.toString(),
                )
            }
          )
        },
        activeAttemptRetryDelay = { delay(1L) },
        attemptLeaseRenewalDelay = { delay(1_000L) },
        attemptUpdateRetryDelay = {},
      )

    startApplications()
  }

  @After
  fun tearDown() = runBlocking {
    appJobs.forEach { it.cancelAndJoin() }
    workItemTransport.close()
    if (::httpServer.isInitialized) {
      httpServer.stop(0)
    }
  }

  protected fun buildHealingController(
    correctionRetention: Duration = Duration.ofDays(3650),
    dataProviderNames: List<String> = listOf(providerName),
    clock: Clock = Clock.systemUTC(),
  ): VidLabelingHealingController {
    val evictUploader =
      EvictUploader(
        uploadsStub,
        modelLineRowsStub,
        rankIndexBlobsStub,
        filesStub,
        impressionMetadataStub,
        outputPrefix,
        getBlobGeneration = { blobUri ->
          fileStorage.getFreshnessToken(blobKey(blobUri))?.toLong()
        },
        deleteBlob = { blobUri, generation ->
          val key = blobKey(blobUri)
          val blob = fileStorage.getBlob(key) as? ConditionalOperationStorageClient.Blob
          if (blob?.freshnessToken?.toLong() != generation) {
            false
          } else {
            outputDeleteHook
              .get()
              ?.takeIf { it.blobUri == blobUri }
              ?.let { hook -> if (outputDeleteHook.compareAndSet(hook, null)) hook.block() }
            try {
              blob.delete()
              true
            } catch (_: BlobChangedException) {
              false
            }
          }
        },
        readBlobDetails = { uri, generation ->
          val key = blobKey(uri)
          val blob = fileStorage.getBlob(key) as? ConditionalOperationStorageClient.Blob
          if (blob == null || blob.freshnessToken.toLong() != generation) {
            null
          } else {
            val bytes = blob.read().flatten()
            if (fileStorage.getFreshnessToken(key)?.toLong() != generation) null
            else BlobDetails.parseFrom(bytes)
          }
        },
        listBlobGenerations = { prefixUri ->
          val prefixKey = blobKey(prefixUri)
          val root = prefixUri.removeSuffix(prefixKey)
          buildMap {
            fileStorage.listBlobs(prefixKey).collect { blob ->
              val generation = fileStorage.getFreshnessToken(blob.blobKey)?.toLong()
              if (generation != null) put(root + blob.blobKey, generation)
            }
          }
        },
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )
    val operationStore =
      GrpcHealingOperationStore(
        operationsStub,
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )
    val recoverUploader =
      RecoverUploader(
        uploadsStub,
        modelLineRowsStub,
        rankIndexBlobsStub,
        getHealingOperation = { name -> readHealingOperation(name) },
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      ) { doneBlobUri, expectedGeneration, metadata ->
        val key = blobKey(doneBlobUri)
        check(fileStorage.getFreshnessToken(key)?.toLong() == expectedGeneration)
        val blob = fileStorage.writeBlob(key, flowOf(ByteString.EMPTY))
        val generation =
          checkNotNull((blob as? ConditionalOperationStorageClient.Blob)?.freshnessToken).toLong()
        // Storage notifications are asynchronous in production, so a notification that arrives
        // before the recovery checkpoint is retried there; the controller's replay delivers it.
        try {
          rawWatcher.receivePath(
            doneBlobUri,
            metadata + (DataWatcher.GENERATION_METADATA_KEY to generation.toString()),
          )
        } catch (e: Exception) {
          endpointFailure.set(null)
        }
        generation
      }
    return VidLabelingHealingController(
      dataProviderNames.map { dataProviderName ->
        VidLabelingHealingController.DataProviderConfig(
          dataProviderName,
          if (dataProviderName == providerName) outputPrefix
          else "$outputPrefix/${dataProviderName.substringAfterLast('/')}",
          correctionRetention,
        )
      },
      correctionCandidatesStub,
      GrpcCorrectionCandidateCleaner(
        correctionCandidatesStub,
        VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      ),
      operationStore,
      uploadsStub,
      filesStub,
      modelLineRowsStub,
      rankIndexBlobsStub,
      plannerFactory = {
        RawImpressionUploadCorrectionPlanner(
          planCorrection = { owners, cutoff, operationId ->
            evictUploader.planCorrection(owners, cutoff, operationId)
          }
        )
      },
      evictionExecutorFactory = {
        object :
          org.wfanet.measurement.edpaggregator.vidlabeling.healing.EvictionExecutor by evictUploader {
          override suspend fun evict(
            plan: EvictUploader.EvictionPlan,
            reason: String,
            onEntryEvicted: suspend (EvictUploader.CascadeEntry) -> Unit,
          ): EvictUploader.EvictionResult {
            beforeEvictionHook.getAndSet(null)?.invoke()
            return evictUploader.evict(plan, reason, onEntryEvicted)
          }
        }
      },
      manifestReader =
        object : org.wfanet.measurement.edpaggregator.vidlabeling.healing.CorrectionManifestReader {
          override suspend fun read(
            doneBlobUri: String,
            doneBlobGeneration: Long,
            persistedManifest: Collection<RawImpressionUploadManifestClassifier.File>,
          ): Collection<RawImpressionUploadManifestClassifier.File> {
            val doneKey = blobKey(doneBlobUri)
            check(generationOf(doneBlobUri) == doneBlobGeneration)
            val prefix =
              doneKey.substringBeforeLast('/', missingDelimiterValue = "").let {
                if (it.isEmpty()) "" else "$it/"
              }
            val persistedByIdentity =
              persistedManifest.associateBy { it.blobUri to it.blobGeneration }
            val manifest =
              fileStorage
                .listBlobs(prefix)
                .toList()
                .filterNot { it.blobKey.substringAfterLast('/').equals("done", ignoreCase = true) }
                .map { blob ->
                  val blobUri = "gs://$fileBucket/${blob.blobKey}"
                  val generation =
                    checkNotNull((blob as? ConditionalOperationStorageClient.Blob)?.freshnessToken)
                      .toLong()
                  RawImpressionUploadManifestClassifier.File(
                    blobUri,
                    generation,
                    persistedByIdentity[blobUri to generation]?.eventDate
                      ?: com.google.type.Date.getDefaultInstance(),
                  )
                }
            check(generationOf(doneBlobUri) == doneBlobGeneration)
            return manifest
          }

          override suspend fun readPersisted(
            doneBlobUri: String,
            doneBlobGeneration: Long,
            persistedManifest: Collection<RawImpressionUploadManifestClassifier.File>,
          ): Collection<RawImpressionUploadManifestClassifier.File> {
            val marker = blobVersionMetadata(blobKey(doneBlobUri), doneBlobGeneration)
            for (file in persistedManifest) {
              val version = blobVersionMetadata(blobKey(file.blobUri), file.blobGeneration)
              check(version.createTime <= marker.createTime)
            }
            return persistedManifest
          }
        },
      doneBlobReplayerFactory = {
        DoneBlobReplayer { request ->
          val operationId = request.uploadHealingOperation.substringAfterLast('/')
          rawWatcher.receivePath(
            request.doneBlobUri,
            mapOf(
              DataWatcher.GENERATION_METADATA_KEY to request.doneBlobGeneration.toString(),
              DataWatcher.CREATE_TIME_METADATA_KEY to
                blobVersionMetadata(
                    SelectedStorageClient.parseBlobUri(request.doneBlobUri).key,
                    request.doneBlobGeneration,
                  )
                  .createTime
                  .toString(),
              DataWatcher.EVENT_TYPE_METADATA_KEY to DataWatcher.FINALIZED_EVENT_TYPE,
              WatchedBlobs.OVERRIDE_MODEL_LINES_KEY to request.cmmsModelLines.joinToString(","),
              WatchedBlobs.RECOVERY_SOURCE_UPLOAD_KEY to request.sourceRawImpressionUpload,
              WatchedBlobs.EVICTION_OPERATION_ID_KEY to operationId,
            ),
          )
        }
      },
      recoveryExecutorFactory = { recoverUploader },
      dataAvailabilitySyncWorkItemPublisher =
        DataAvailabilitySyncWorkItemPublisher(
          createWorkItem = { _, request -> workItemsStub.createWorkItem(request) },
          retryWorkItem = { _, request -> workItemsStub.retryWorkItem(request) },
          getWorkItem = { _, name ->
            workItemsStub.getWorkItem(GetWorkItemRequest.newBuilder().setName(name).build())
          },
        ),
      doneObjectMetadataReader =
        DoneObjectMetadataReader { uri ->
          val blob = metadataStorage.getBlob(blobKey(uri)) ?: return@DoneObjectMetadataReader null
          val generation =
            checkNotNull((blob as? ConditionalOperationStorageClient.Blob)?.freshnessToken).toLong()
          DoneObjectMetadata(generation, blob.createTime)
        },
      rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      clock = clock,
    )
  }

  protected fun beforeOutputDelete(blobUri: String, block: suspend () -> Unit) {
    check(outputDeleteHook.compareAndSet(null, OutputDeleteHook(blobUri, block)))
  }

  private val beforeEvictionHook = AtomicReference<(suspend () -> Unit)?>(null)

  protected fun beforeEviction(block: suspend () -> Unit) {
    check(beforeEvictionHook.compareAndSet(null, block))
  }

  protected fun buildVidLabelingMonitor(
    stalenessThreshold: Duration = Duration.ZERO,
    rawInputQuietPeriod: Duration = Duration.ZERO,
    clock: Clock = Clock.systemUTC(),
    metrics: VidLabelingMonitorMetrics = VidLabelingMonitorMetrics(),
  ): VidLabelingMonitor =
    VidLabelingMonitor(
      rawImpressionUploadStub = uploadsStub,
      rawImpressionUploadModelLineStub = modelLineRowsStub,
      correctionCandidateStub = correctionCandidatesStub,
      dispatchSequencer = dispatchSequencer,
      dataProviderName = providerName,
      stalenessThreshold = stalenessThreshold,
      rawImpressionsStorageRootUri = "gs://$fileBucket/",
      rawImpressionsBlobPrefix = "$rootKey/raw",
      rawInputQuietPeriod = rawInputQuietPeriod,
      rawImpressionsExcludedBlobPrefixes =
        setOf("$rootKey/output", "$rootKey/rank", "$rootKey/models", "$rootKey/tmp"),
      rawImpressionsStorageClientProvider = { fileStorage },
      rawImpressionUploadFileStub = filesStub,
      vidLabeledImpressionsStorageClientProvider = { metadataStorage },
      poolAssignmentJobStub =
        PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
          edpaPublicServer.channel
        ),
      rankerJobStub =
        RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel),
      vidLabelingJobStub =
        VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(edpaPublicServer.channel),
      workItemsStub = workItemsStub,
      uploadHealingOperationStub = operationsStub,
      vidLabeledImpressionsBlobPrefix = outputPrefix,
      clock = clock,
      metrics = metrics,
      rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
    )

  protected fun buildDispatchFailer(): DispatchFailer =
    DispatchFailer(uploadsStub, modelLineRowsStub)

  protected fun buildFailedDispatchRetrier(): FailedDispatchRetrier =
    FailedDispatchRetrier(
      modelLineRowsStub,
      PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
        edpaPublicServer.channel
      ),
      RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel),
      VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(edpaPublicServer.channel),
      workItemsStub,
      VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      uploadsStub,
    )

  protected suspend fun seedCompletedRankerSiblings(workItem: WorkItem) {
    val params =
      workItem.workItemParams
        .unpack(WorkItemParams::class.java)
        .appParams
        .unpack(VidRankBuilderParams::class.java)
    val jobs = RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel)
    for (offset in listOf(100L, 200L)) {
      val created =
        jobs.createRankerJob(
          org.wfanet.measurement.edpaggregator.v1alpha.createRankerJobRequest {
            parent = params.rawImpressionUpload
            requestId = java.util.UUID.randomUUID().toString()
            rankerJob =
              org.wfanet.measurement.edpaggregator.v1alpha.rankerJob {
                cmmsModelLine = params.modelLine
                poolOffsets += offset
              }
          }
        )
      val completed =
        jobs.markRankerJobSucceeded(
          org.wfanet.measurement.edpaggregator.v1alpha.markRankerJobSucceededRequest {
            name = created.name
            etag = created.etag
            requestId = java.util.UUID.randomUUID().toString()
          }
        )
      check(!completed.isLastJob)
    }
  }

  protected suspend fun rankerStatesFor(workItem: WorkItem): Map<String, String> {
    val params =
      workItem.workItemParams
        .unpack(WorkItemParams::class.java)
        .appParams
        .unpack(VidRankBuilderParams::class.java)
    val jobs = RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel)
    return jobs
      .listRankerJobs(
        org.wfanet.measurement.edpaggregator.v1alpha.listRankerJobsRequest {
          parent = params.rawImpressionUpload
          filter =
            org.wfanet.measurement.edpaggregator.v1alpha.ListRankerJobsRequestKt.filter {
              cmmsModelLine = params.modelLine
            }
          pageSize = 100
        }
      )
      .rankerJobsList
      .associate { it.name to it.state.name }
  }

  protected suspend fun runPoolAssignerDirect(workItem: WorkItem) {
    val rawParquetClient = { storageConfig: StorageConfig, kms: KmsClient ->
      parquetClient(
        kms,
        if (storageConfig.blobPrefix?.startsWith("gs://") == true) Path("gs://$fileBucket/")
        else Path("file:///$fileBucket"),
      )
    }
    SubpoolAssignerApp(
        subscriptionId = POOL_ASSIGNER_QUEUE,
        queueSubscriber = workItemTransport,
        parser = WorkItem.parser(),
        workItemsClient = workItemsStub,
        workItemAttemptsClient = workItemAttemptsStub,
        vidRankBuilderQueue = RANK_BUILDER_QUEUE,
        vidLabelerQueue = VID_LABELER_QUEUE,
        vidLabelingJobsStub =
          VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(edpaPublicServer.channel),
        kmsClients = mapOf(providerName to kmsClient),
        getSubpoolMapStorageConfig = {
          StorageConfig(rootDirectory = fileStorageRoot, blobPrefix = it.blobPrefix)
        },
        getRawImpressionsStorageConfig = {
          StorageConfig(rootDirectory = fileStorageRoot, blobPrefix = it.blobPrefix)
        },
        getModelStorageConfig = {
          StorageConfig(rootDirectory = fileStorageRoot, blobPrefix = it.blobPrefix)
        },
        rawImpressionUploadsStub = uploadsStub,
        rawImpressionUploadModelLinesStub = modelLineRowsStub,
        rankerJobsStub =
          RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel),
        poolAssignmentJobsStub =
          PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
            edpaPublicServer.channel
          ),
        rawImpressionUploadFilesStub = filesStub,
        buildParquetStorageClient = rawParquetClient,
        buildSubpoolMapStorageClient = { mapStorage },
        loadPoolEmitLabeler = { _, uri ->
          VirtualPeoplePoolEmitLabeler.fromCompiledNodeBlob(
            checkNotNull(fileStorage.getBlob(SelectedStorageClient.parseBlobUri(uri).key))
              .read()
              .flatten()
          )
        },
        getSubpoolMapKekUri = { kekUri },
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )
      .runWork(workItem.workItemParams)
  }

  protected suspend fun poisonLosingShard(
    workItem: WorkItem,
    mark: org.wfanet.measurement.edpaggregator.v1alpha.MarkPoolAssignmentJobSucceededRequest,
  ): List<String> {
    val params =
      workItem.workItemParams
        .unpack(WorkItemParams::class.java)
        .appParams
        .unpack(org.wfanet.measurement.edpaggregator.v1alpha.SubpoolAssignerParams::class.java)
    val client =
      EncryptedStorage.buildEncryptedMesosStorageClient(
        mapStorage,
        kmsClient,
        mark.encryptedDek.kekUri,
        mark.encryptedDek,
      )
    return mark.poolOffsetsList.map { pool ->
      val key =
        SubpoolFingerprintsStore.shardSubpoolKey(
          SelectedStorageClient.parseBlobUri(params.subpoolMapStorageParams.blobPrefix).key,
          params.rawImpressionUpload,
          params.modelLine,
          params.shardIndex,
          pool,
          mark.encryptedDek,
        )
      client.writeBlob(
        key,
        flowOf(
          org.wfanet.measurement.edpaggregator.v1alpha
            .subpoolFingerprints {
              poolOffset = pool
              fingerprints = ByteString.copyFrom(ByteArray(12) { 0x7f.toByte() })
            }
            .toByteString()
        ),
      )
      key
    }
  }

  protected suspend fun winningPoolJob(
    mark: org.wfanet.measurement.edpaggregator.v1alpha.MarkPoolAssignmentJobSucceededRequest
  ): org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJob =
    PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(edpaPublicServer.channel)
      .getPoolAssignmentJob(
        org.wfanet.measurement.edpaggregator.v1alpha.getPoolAssignmentJobRequest {
          name = mark.name
        }
      )

  protected suspend fun assertNoShardObjects(keys: List<String>) {
    for (key in keys) assertThat(mapStorage.getBlob(key)).isNull()
  }

  protected suspend fun runRankBuilderDirect(workItem: WorkItem): VidRankBuilder.Result {
    val params =
      workItem.workItemParams
        .unpack(WorkItemParams::class.java)
        .appParams
        .unpack(VidRankBuilderParams::class.java)
    val throttlers = VidLabelingRpcThrottlersTestHelper.alwaysReady()
    val rankIndexStore = RankIndexStore(mapStorage, kmsClient)
    val runDate = today.get()
    val retention =
      SubpoolRetention(
        rankIndexBlobsStub,
        rankIndexStore,
        params.dataProvider,
        params.modelLine,
        pipelineConfig.retentionDays,
        runDate,
        throttlers,
        rawImpressionUploadModelLinesStub = modelLineRowsStub,
      )
    val subpoolRanker =
      SubpoolRanker(
        SubpoolFingerprintsStore(mapStorage, kmsClient),
        rankIndexStore,
        rankIndexBlobsStub,
        modelLineRowsStub,
        params.dataProvider,
        params.rawImpressionUpload,
        params.modelLine,
        params.allowedPriorSnapshotRawImpressionUploadsList.toSet(),
        params.vidRankMapStorageParams.blobPrefix,
        params.encryptedSubpoolMapsDek.kekUri,
        params.encryptedSubpoolMapsDek,
        params.maxEventDate,
        pipelineConfig.retentionDays,
        runDate,
        throttlers,
        workerDispatcher = Dispatchers.Default,
        stripes = pipelineConfig.rankStripes,
        maxInFlightRecords = 2,
      )
    return VidRankBuilder(
        subpoolRanker,
        retention::deleteAgedBlobs,
        RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel),
        modelLineRowsStub,
        VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(edpaPublicServer.channel),
        uploadsStub,
        filesStub,
        workItemsStub,
        params.rawImpressionUpload,
        params.modelLine,
        params.rankerJob,
        params.subpoolMapBlobUrisMap,
        params.subpoolRankedSizesMap,
        vidLabelerParamsFromRankBuilder(params),
        VID_LABELER_QUEUE,
        params.maxFileBatchSizeBytes,
        throttlers,
      )
      .run()
  }

  private fun vidLabelerParamsFromRankBuilder(params: VidRankBuilderParams): VidLabelerParams =
    vidLabelerParams {
      dataProvider = params.dataProvider
      rawImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = params.rawImpressionStorageParams.gcsProjectId
          impressionsBlobPrefix = params.rawImpressionStorageParams.blobPrefix
        }
      vidLabeledImpressionsStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = params.vidLabeledImpressionsStorageParams.gcsProjectId
          impressionsBlobPrefix = params.vidLabeledImpressionsStorageParams.blobPrefix
        }
      modelLineConfigs[params.modelLine] =
        VidLabelerParamsKt.modelLineConfig {
          labelerInputFieldMapping.addAll(params.labelerInputFieldMappingList)
          eventTemplateFieldMapping.putAll(params.eventTemplateFieldMappingMap)
          eventTemplateDescriptorBlobUri = params.eventTemplateDescriptorBlobUri
          eventTemplateType = params.eventTemplateType
          eventTemplateVersion = params.eventTemplateVersion
          populationSpecBlobUri = params.populationSpecBlobUri
          requiredEntityKeyFieldMapping.putAll(params.requiredEntityKeyFieldMappingMap)
          optionalEntityKeyFieldMapping.putAll(params.optionalEntityKeyFieldMappingMap)
          if (params.hasActiveStartTime()) activeStartTime = params.activeStartTime
          if (params.hasActiveEndTime()) activeEndTime = params.activeEndTime
        }
      modelLines += params.modelLine
      modelBlobPaths[params.modelLine] = params.modelBlobPath
      modelStorageParams =
        VidLabelerParamsKt.storageParams {
          gcsProjectId = params.modelStorageParams.gcsProjectId
          impressionsBlobPrefix = params.modelStorageParams.blobPrefix
        }
      memoizedParams =
        VidLabelerParamsKt.memoizedParams {
          vidRankMapStorageParams =
            VidLabelerParamsKt.storageParams {
              gcsProjectId = params.vidRankMapStorageParams.gcsProjectId
              impressionsBlobPrefix = params.vidRankMapStorageParams.blobPrefix
            }
        }
    }

  protected suspend fun listHealingOperations(
    dataProviderName: String = providerName
  ): List<UploadHealingOperation> = buildList {
    var pageToken = ""
    do {
      val page =
        operationsStub.listUploadHealingOperations(
          listUploadHealingOperationsRequest {
            parent = dataProviderName
            this.pageToken = pageToken
          }
        )
      for (operation in page.uploadHealingOperationsList) {
        add(VidLabelingMetadataReader.withHealingSteps(operationsStub, operation))
      }
      pageToken = page.nextPageToken
    } while (pageToken.isNotEmpty())
  }

  protected suspend fun listCorrectionCandidates(
    dataProviderName: String = providerName
  ): List<RawImpressionUploadCorrectionCandidate> =
    correctionCandidatesStub
      .listRawImpressionUploadCorrectionCandidates(
        listRawImpressionUploadCorrectionCandidatesRequest { parent = dataProviderName }
      )
      .rawImpressionUploadCorrectionCandidatesList

  protected suspend fun registerSyntheticCorrectionCandidate(
    dataProviderResourceId: String,
    candidateId: String,
  ) {
    val doneBlobUri = "gs://synthetic-$dataProviderResourceId/raw/done"
    val quarantined =
      correctionDetectionStub.createQuarantinedRawImpressionUpload(
        createQuarantinedRawImpressionUploadRequest {
          this.dataProviderResourceId = dataProviderResourceId
          rawImpressionUpload = internalRawImpressionUpload {
            this.doneBlobUri = doneBlobUri
            doneBlobGeneration = 2L
            doneBlobCreateTime = Clock.systemUTC().instant().toProtoTime()
          }
          rawImpressionUploadCorrectionCandidateId = candidateId
          requestId = UUID.randomUUID().toString()
        }
      )
    val blobUri = "gs://synthetic-$dataProviderResourceId/raw/input.parquet"
    val eventDate =
      com.google.type.date {
        year = EVENT_DATE.year
        month = EVENT_DATE.monthValue
        day = EVENT_DATE.dayOfMonth
      }
    val prior =
      org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidateKt
        .manifestEntry {
          this.blobUri = blobUri
          blobGeneration = 1L
          this.eventDate = eventDate
          outputSourceRawImpressionUploadResourceId = "prior-$candidateId"
        }
    val current =
      org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidateKt
        .manifestEntry {
          this.blobUri = blobUri
          blobGeneration = 2L
          this.eventDate = eventDate
          outputSourceRawImpressionUploadResourceId = quarantined.rawImpressionUploadResourceId
        }
    val comparison =
      org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidateKt
        .manifestComparison {
          priorManifest += prior
          currentManifest += current
          differences +=
            org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadCorrectionCandidateKt
              .manifestDifference {
                type = InternalCandidate.ManifestDifference.Type.TYPE_EDITED
                this.prior = prior
                this.current = current
              }
        }
    correctionDetectionStub.registerDetectedRawImpressionUploadCorrectionCandidate(
      registerDetectedRawImpressionUploadCorrectionCandidateRequest {
        this.dataProviderResourceId = dataProviderResourceId
        rawImpressionUploadCorrectionCandidateId = candidateId
        rawImpressionUploadCorrectionCandidate = internalCandidate {
          rawImpressionUploadResourceId = quarantined.rawImpressionUploadResourceId
          classification = InternalCandidate.Classification.CLASSIFICATION_EDITED
          priorManifestDigest =
            RawImpressionUploadManifestClassifier()
              .digest(listOf(RawImpressionUploadManifestClassifier.File(blobUri, 1L, eventDate)))
          currentManifestDigest =
            RawImpressionUploadManifestClassifier()
              .digest(listOf(RawImpressionUploadManifestClassifier.File(blobUri, 2L, eventDate)))
          manifestComparison = comparison
          expireTime = Clock.systemUTC().instant().plus(Duration.ofDays(1)).toProtoTime()
        }
        requestId = UUID.randomUUID().toString()
      }
    )
  }

  protected suspend fun getCorrectionCandidate(
    name: String
  ): RawImpressionUploadCorrectionCandidate =
    correctionCandidatesStub.getRawImpressionUploadCorrectionCandidate(
      getRawImpressionUploadCorrectionCandidateRequest { this.name = name }
    )

  protected suspend fun approveHealingOperation(
    operation: UploadHealingOperation,
    decision: RawImpressionUploadCorrectionCandidate.Decision,
  ): UploadHealingOperation =
    approveHealingOperation(
      operation,
      operation.rawImpressionUploadCorrectionCandidatesList.associateWith { decision },
    )

  protected suspend fun retryHealingOperation(
    operation: UploadHealingOperation,
    requestId: String = "123e4567-e89b-42d3-a456-426614174092",
  ): UploadHealingOperation =
    operationsStub.retryUploadHealingOperation(
      retryUploadHealingOperationRequest {
        name = operation.name
        etag = operation.etag
        this.requestId = requestId
      }
    )

  protected suspend fun approveHealingOperation(
    operation: UploadHealingOperation,
    decisions: Map<String, RawImpressionUploadCorrectionCandidate.Decision>,
    requestId: String = "123e4567-e89b-42d3-a456-426614174099",
    etag: String = operation.etag,
  ): UploadHealingOperation =
    operationsStub.approveUploadHealingOperation(
      approveUploadHealingOperationRequest {
        name = operation.name
        candidateDecisions +=
          decisions.map { (candidate, decision) ->
            org.wfanet.measurement.edpaggregator.v1alpha.ApproveUploadHealingOperationRequestKt
              .candidateDecision {
                rawImpressionUploadCorrectionCandidate = candidate
                this.decision = decision
              }
          }
        this.etag = etag
        this.requestId = requestId
      }
    )

  protected suspend fun advanceHealingUntilComplete(
    controller: VidLabelingHealingController,
    operationName: String,
  ) {
    repeat(20) {
      if (
        listHealingOperations().single { it.name == operationName }.state ==
          UploadHealingOperation.State.COMPLETE
      ) {
        return
      }
      assertThat(controller.run().failedDataProviders).isEqualTo(0)
      awaitPipelineIdle()
    }
    assertThat(listHealingOperations().single { it.name == operationName }.state)
      .isEqualTo(UploadHealingOperation.State.COMPLETE)
  }

  private fun populationSpecUri(fixture: ModelLineFixture): String =
    "file:///population-spec/" + fixture.name

  protected fun startApplications() {
    val rawParquetClient = { storageConfig: StorageConfig, kms: KmsClient ->
      parquetClient(
        kms,
        if (storageConfig.blobPrefix?.startsWith("gs://") == true) {
          Path("gs://$fileBucket/")
        } else {
          Path("file:///$fileBucket")
        },
      )
    }
    val modelBytes: suspend (String) -> ByteString = { uri ->
      val key = SelectedStorageClient.parseBlobUri(uri).key
      checkNotNull(fileStorage.getBlob(key)).read().flatten()
    }
    val throttlers = VidLabelingRpcThrottlersTestHelper.alwaysReady()
    val apps =
      listOf(
        SubpoolAssignerApp(
          subscriptionId = POOL_ASSIGNER_QUEUE,
          queueSubscriber = workItemTransport,
          parser = WorkItem.parser(),
          workItemsClient = workItemsStub,
          workItemAttemptsClient = workItemAttemptsStub,
          vidRankBuilderQueue = RANK_BUILDER_QUEUE,
          vidLabelerQueue = VID_LABELER_QUEUE,
          kmsClients = mapOf(providerName to kmsClient),
          getSubpoolMapStorageConfig = {
            StorageConfig(rootDirectory = fileStorageRoot, blobPrefix = it.blobPrefix)
          },
          getRawImpressionsStorageConfig = {
            StorageConfig(rootDirectory = fileStorageRoot, blobPrefix = it.blobPrefix)
          },
          getModelStorageConfig = {
            StorageConfig(rootDirectory = fileStorageRoot, blobPrefix = it.blobPrefix)
          },
          rawImpressionUploadsStub = uploadsStub,
          rawImpressionUploadModelLinesStub = modelLineRowsStub,
          rankerJobsStub =
            RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel),
          vidLabelingJobsStub =
            VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(
              edpaPublicServer.channel
            ),
          poolAssignmentJobsStub =
            PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub(
              edpaPublicServer.channel
            ),
          rawImpressionUploadFilesStub = filesStub,
          buildParquetStorageClient = rawParquetClient,
          buildSubpoolMapStorageClient = { mapStorage },
          loadPoolEmitLabeler = { _, uri ->
            VirtualPeoplePoolEmitLabeler.fromCompiledNodeBlob(modelBytes(uri))
          },
          getSubpoolMapKekUri = { kekUri },
          rpcThrottlers = throttlers,
        ),
        VidRankBuilderApp(
          subscriptionId = RANK_BUILDER_QUEUE,
          queueSubscriber = workItemTransport,
          parser = WorkItem.parser(),
          workItemsClient = workItemsStub,
          workItemAttemptsClient = workItemAttemptsStub,
          kmsClients = mapOf(providerName to kmsClient),
          retentionDaysByDataProvider = mapOf(providerName to pipelineConfig.retentionDays),
          rankerJobsStub =
            RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub(edpaPublicServer.channel),
          rankIndexBlobsStub = rankIndexBlobsStub,
          rawImpressionUploadModelLinesStub = modelLineRowsStub,
          vidLabelingJobsStub =
            VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(
              edpaPublicServer.channel
            ),
          rawImpressionUploadsStub = uploadsStub,
          rawImpressionUploadFilesStub = filesStub,
          vidLabelerQueue = VID_LABELER_QUEUE,
          rpcThrottlers = throttlers,
          buildSubpoolMapStorageClient = { mapStorage },
          buildVidRankMapStorageClient = { mapStorage },
          today = today::get,
          rankStripes = pipelineConfig.rankStripes,
          maxInFlightRecords = 2,
        ),
        VidLabelerApp(
          subscriptionId = VID_LABELER_QUEUE,
          queueSubscriber = workItemTransport,
          parser = WorkItem.parser(),
          workItemsClient = workItemsStub,
          workItemAttemptsClient = workItemAttemptsStub,
          kmsClients = mapOf(providerName to kmsClient),
          encryptKekUris = mapOf(providerName to kekUri),
          getStorageConfig = {
            StorageConfig(rootDirectory = File("/"), blobPrefix = it.impressionsBlobPrefix)
          },
          vidLabelingJobsStub =
            VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub(
              edpaPublicServer.channel
            ),
          rawImpressionUploadModelLinesStub = modelLineRowsStub,
          rankIndexBlobsStub = rankIndexBlobsStub,
          rawImpressionUploadFilesStub = filesStub,
          rawImpressionUploadsStub = uploadsStub,
          uploadHealingOperationsStub = operationsStub,
          buildParquetStorageClient = rawParquetClient,
          buildVidRankMapStorageClient = { mapStorage },
          loadAssigner = { _, uri ->
            VirtualPeopleVidAssigner.fromCompiledNodeBlob(modelBytes(uri))
          },
          buildImpressionConverter = { _, config ->
            val population =
              modelLineFixtures
                .firstOrNull { populationSpecUri(it) == config.populationSpecBlobUri }
                ?.populationSpec ?: comparisonPopulationSpec
            ParquetImpressionConverter(
              pipelineConfig.eventDescriptor,
              PopulationAttributeWriter(
                pipelineConfig.eventDescriptor,
                population,
                config.eventTemplateVersion,
              ),
            )
          },
          rpcThrottlers = throttlers,
        ),
      )
    appScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    appJobs += apps.map { appScope.launch { it.run() } }
    if (pipelineConfig.queuedDispatch)
      appJobs +=
        appScope.launch {
          val messages =
            workItemTransport.subscribe(VidLabelingDispatchWorkItems.QUEUE, WorkItem.parser())
          for (message in messages) {
            try {
              dispatchWorkItemProcessor.process(message.body)
              message.ack()
            } catch (e: CancellationException) {
              throw e
            } catch (_: Exception) {
              message.nack()
            }
          }
        }

    appJobs +=
      appScope.launch {
        val messages =
          workItemTransport.subscribe(DataAvailabilitySyncWorkItems.QUEUE, WorkItem.parser())
        for (message in messages) {
          try {
            availabilityWorkItemProcessor.process(DataAvailabilitySyncWorkItem.parse(message.body))
            message.ack()
          } catch (e: CancellationException) {
            throw e
          } catch (_: Exception) {
            message.nack()
          }
        }
      }
  }

  protected suspend fun writeRawFile(
    folder: String,
    fileName: String,
    personIds: List<String>,
    eventDate: LocalDate = EVENT_DATE,
    gender: String = "MALE",
    ageGroup: String = "YEARS_18_TO_34",
  ): String =
    writeRawEvents(
      folder,
      fileName,
      personIds.mapIndexed { index, personId ->
        // Event IDs are unique across files so a person's ranks cannot be reused by event ID.
        RawEventFixture("$folder/$fileName/$personId-$index", personId, eventDate, gender, ageGroup)
      },
    )

  protected suspend fun writeRawEvents(
    folder: String,
    fileName: String,
    events: List<RawEventFixture>,
  ): String {
    require(events.isNotEmpty())
    val eventDates = events.mapTo(mutableSetOf()) { it.eventDate }
    require(eventDates.size == 1) { "one Parquet file must have exactly one event date" }
    val eventDate = eventDates.single()
    val key = "$rootKey/raw/$folder/$fileName"
    GenerationMatchedTestHadoopFileSystem.retainVersion(File(fileStorageRoot, key))
    val eventTimeMicros = eventDate.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli() * 1_000L
    parquetClient(kmsClient)
      .writeBlob(
        key,
        flow {
          for ((index, event) in events.withIndex()) {
            emit(
              parquetRow {
                  columns[EVENT_ID_COLUMN] = parquetValue { stringValue = event.eventId }
                  columns[EVENT_TIME_COLUMN] = parquetValue {
                    int64Value = event.timestampMicros ?: (eventTimeMicros + index)
                  }
                  columns[PERSON_ID_COLUMN] = parquetValue { stringValue = event.personId }
                  columns[GENDER_COLUMN] = parquetValue { stringValue = event.gender }
                  columns[AGE_GROUP_COLUMN] = parquetValue { stringValue = event.ageGroup }
                  for ((column, value) in pipelineConfig.fixedStringColumns) {
                    columns[column] = parquetValue { stringValue = value }
                  }
                  for ((column, value) in pipelineConfig.fixedDoubleColumns) {
                    columns[column] = parquetValue { doubleValue = value }
                  }
                }
                .toByteString()
            )
          }
        },
        mapOf(RawImpressionFileMetadata.EVENT_DATE_KEY to eventDate.toString()),
      )
    GenerationMatchedTestHadoopFileSystem.retainVersion(File(fileStorageRoot, key))
    return "gs://$fileBucket/$key"
  }

  protected fun allPhaseWorkItems(): List<WorkItem> =
    listOf(POOL_ASSIGNER_QUEUE, RANK_BUILDER_QUEUE, VID_LABELER_QUEUE)
      .flatMap(workItemTransport::workItemsForQueue)

  protected fun withholdNextPoolAssignmentPublications(count: Int = 1) {
    workItemTransport.dropNextPublications(POOL_ASSIGNER_QUEUE, count)
  }

  protected fun loseNextVidLabelerPublicationResponse() {
    workItemTransport.loseNextPublicationResponse(VID_LABELER_QUEUE)
  }

  protected fun withholdNextVidLabelerPublications(count: Int = 1) {
    workItemTransport.dropNextPublications(VID_LABELER_QUEUE, count)
  }

  protected fun withholdNextRankBuilderPublications(count: Int = 1) {
    workItemTransport.dropNextPublications(RANK_BUILDER_QUEUE, count)
  }

  protected fun withholdNextAvailabilityPublications(count: Int = 1) {
    workItemTransport.dropNextPublications(DataAvailabilitySyncWorkItems.QUEUE, count)
  }

  protected suspend fun republishQueuedPoolAssignments() {
    workItemTransport.republishQueuedWorkItems(POOL_ASSIGNER_QUEUE)
  }

  protected suspend fun republishQueuedVidLabelers() {
    workItemTransport.republishQueuedWorkItems(VID_LABELER_QUEUE)
  }

  protected suspend fun republishQueuedRankBuilders() {
    workItemTransport.republishQueuedWorkItems(RANK_BUILDER_QUEUE)
  }

  protected suspend fun republishQueuedAvailability() {
    workItemTransport.republishQueuedWorkItems(DataAvailabilitySyncWorkItems.QUEUE)
  }

  protected fun duplicateNextPoolAssignmentDelivery() {
    workItemTransport.duplicateNextDelivery(POOL_ASSIGNER_QUEUE)
  }

  protected fun duplicateNextRankBuilderDelivery() {
    workItemTransport.duplicateNextDelivery(RANK_BUILDER_QUEUE)
  }

  protected fun duplicateNextVidLabelerDelivery() {
    workItemTransport.duplicateNextDelivery(VID_LABELER_QUEUE)
  }

  protected fun holdNextPoolAssignmentRedelivery() {
    workItemTransport.holdNextRedelivery(POOL_ASSIGNER_QUEUE)
  }

  protected suspend fun awaitHeldPoolAssignmentRedelivery() {
    workItemTransport.awaitHeldRedelivery()
  }

  protected fun releaseHeldPoolAssignmentRedelivery() {
    workItemTransport.releaseHeldRedelivery()
  }

  protected fun holdNextRankBuilderRedelivery() {
    workItemTransport.holdNextRedelivery(RANK_BUILDER_QUEUE)
  }

  protected suspend fun awaitHeldRankBuilderRedelivery() {
    workItemTransport.awaitHeldRedelivery()
  }

  protected fun releaseHeldRankBuilderRedelivery() {
    workItemTransport.releaseHeldRedelivery()
  }

  protected fun holdNextVidLabelerRedelivery() {
    workItemTransport.holdNextRedelivery(VID_LABELER_QUEUE)
  }

  protected suspend fun awaitHeldVidLabelerRedelivery() {
    workItemTransport.awaitHeldRedelivery()
  }

  protected fun releaseHeldVidLabelerRedelivery() {
    workItemTransport.releaseHeldRedelivery()
  }

  protected fun setVisibleModelLines(vararg modelLineNames: String) {
    require(modelLineNames.all { requested -> modelLineFixtures.any { it.name == requested } })
    visibleModelLineNames.clear()
    visibleModelLineNames += modelLineNames
  }

  protected fun setToday(date: LocalDate) {
    today.set(date)
  }

  protected suspend fun finalizeRawUpload(folder: String): Long {
    val key = "$rootKey/raw/$folder/done"
    val blob =
      try {
        rawEventStorage.writeBlob(key, flowOf(ByteString.EMPTY))
      } catch (e: Exception) {
        // DataWatcher rethrows retryable endpoint failures, so consume the recorded failure here.
        throw AssertionError(
          "Finalized-object delivery failed",
          endpointFailure.getAndSet(null) ?: e,
        )
      }
    endpointFailure.getAndSet(null)?.let {
      throw AssertionError("Finalized-object delivery failed", it)
    }
    return (blob as ConditionalOperationStorageClient.Blob).freshnessToken.toLong()
  }

  protected fun parquetClient(
    kms: KmsClient,
    root: Path = Path("file:///$fileBucket"),
  ): ParquetStorageClient =
    ParquetStorageClient(
      Configuration().apply {
        set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        set("fs.gs.impl", GenerationMatchedTestHadoopFileSystem::class.java.name)
        setBoolean("fs.gs.impl.disable.cache", true)
        set("parquet.encryption.uniform.key", kekUri)
        setBoolean("parquet.encryption.plaintext.footer", true)
      },
      root,
      encryptionConfig = ParquetEncryptionConfig(kmsProvider = { kms }),
    )

  protected suspend fun readEventDate(blobUri: String): LocalDate =
    readEventDateFromFooter(parquetClient(kmsClient, Path("gs://$fileBucket/")), blobUri)

  protected suspend fun blobMetadata(key: String): RawImpressionBlobMetadata {
    val blob = checkNotNull(fileStorage.getBlob(key))
    val generation =
      checkNotNull((blob as? ConditionalOperationStorageClient.Blob)?.freshnessToken).toLong()
    // Each FileSystem overwrite is a new logical object generation. Its update time therefore
    // models GCS's per-generation create time rather than the inode's original create time.
    return RawImpressionBlobMetadata(generation, blob.size, blob.updateTime)
  }

  protected fun retainRawObjectVersions() {
    GenerationMatchedTestHadoopFileSystem.enableRetention(tempFolder.newFolder("retained-versions"))
  }

  private suspend fun readHealingOperation(name: String): UploadHealingOperation? {
    return try {
      VidLabelingMetadataReader.getHealingOperationWithSteps(operationsStub, name)
    } catch (e: io.grpc.StatusException) {
      if (e.status.code == io.grpc.Status.Code.NOT_FOUND) null else throw e
    }
  }

  protected suspend fun blobVersionMetadata(
    key: String,
    generation: Long,
  ): RawImpressionBlobMetadata {
    val current = fileStorage.getBlob(key)
    if (
      (current as? ConditionalOperationStorageClient.Blob)?.freshnessToken?.toLong() == generation
    ) {
      return RawImpressionBlobMetadata(generation, current.size, current.updateTime)
    }
    val version =
      GenerationMatchedTestHadoopFileSystem.retainedVersion(File(fileStorageRoot, key), generation)
        ?: throw IOException("Retained object version is missing: $key#$generation")
    return RawImpressionBlobMetadata(generation, version.length(), Instant.ofEpochMilli(generation))
  }

  protected suspend fun generationOf(blobUri: String): Long =
    checkNotNull(fileStorage.getFreshnessToken(SelectedStorageClient.parseBlobUri(blobUri).key))
      .toLong()

  protected suspend fun listUploads(): List<RawImpressionUpload> = buildList {
    var pageToken = ""
    do {
      val response =
        uploadsStub.listRawImpressionUploads(
          listRawImpressionUploadsRequest {
            parent = providerName
            filter = ListRawImpressionUploadsRequestKt.filter {}
            this.pageToken = pageToken
          }
        )
      addAll(response.rawImpressionUploadsList)
      pageToken = response.nextPageToken
    } while (pageToken.isNotEmpty())
  }

  protected suspend fun listUploadFiles(upload: String): List<RawImpressionUploadFile> = buildList {
    var pageToken = ""
    do {
      val response =
        filesStub.listRawImpressionUploadFiles(
          listRawImpressionUploadFilesRequest {
            parent = upload
            this.pageToken = pageToken
          }
        )
      addAll(response.rawImpressionUploadFilesList)
      pageToken = response.nextPageToken
    } while (pageToken.isNotEmpty())
  }

  protected suspend fun listModelLines(upload: String): List<RawImpressionUploadModelLine> =
    buildList {
      var pageToken = ""
      do {
        val response =
          modelLineRowsStub.listRawImpressionUploadModelLines(
            listRawImpressionUploadModelLinesRequest {
              parent = upload
              this.pageToken = pageToken
            }
          )
        addAll(response.rawImpressionUploadModelLinesList)
        pageToken = response.nextPageToken
      } while (pageToken.isNotEmpty())
    }

  protected suspend fun listRankIndexBlobs(
    upload: String,
    showDeleted: Boolean = false,
  ): List<RankIndexBlob> = buildList {
    var pageToken = ""
    do {
      val response =
        rankIndexBlobsStub.listRankIndexBlobs(
          listRankIndexBlobsRequest {
            parent = upload
            this.showDeleted = showDeleted
            this.pageToken = pageToken
          }
        )
      addAll(response.rankIndexBlobsList)
      pageToken = response.nextPageToken
    } while (pageToken.isNotEmpty())
  }

  protected suspend fun rankEntries(
    upload: RawImpressionUpload,
    blobType: RankIndexBlob.BlobType,
  ): List<RankEntryFixture> {
    val store = RankIndexStore(mapStorage, kmsClient)
    return buildList {
      for (blob in listRankIndexBlobs(upload.name).filter { it.blobType == blobType }) {
        store.readBlob(blob.blobUri, blob.encryptedDek, blob.blobChecksum).collect { record ->
          repeat(record.ranksCount) { index ->
            val digestOffset = index * UserIdDigestBytes.WIDTH
            add(
              RankEntryFixture(
                UserIdDigest(
                  UserIdDigestBytes.readHi(record.fingerprints, digestOffset),
                  UserIdDigestBytes.readLo(record.fingerprints, digestOffset + 8),
                ),
                record.poolOffset,
                record.getRanks(index),
                LocalDate.ofEpochDay(
                  LastSeenDayBytes.read(record.lastSeenDays, index * LastSeenDayBytes.WIDTH)
                    .toLong()
                ),
              )
            )
          }
        }
      }
    }
  }

  /** The memoized rank key of [personId]: the digest of the mapped user ID. */
  protected fun digest(personId: String): UserIdDigest =
    UserIdDigestExtractor().extract(ByteString.copyFromUtf8(personId))

  protected suspend fun assertSnapshotsEvicted(upload: String, originals: List<RankIndexBlob>) {
    val afterEviction = listRankIndexBlobs(upload, showDeleted = true).associateBy { it.name }
    assertThat(afterEviction.keys).containsExactlyElementsIn(originals.map { it.name })
    for (original in originals) {
      val current = afterEviction.getValue(original.name)
      if (original.blobType == RankIndexBlob.BlobType.SNAPSHOT) {
        assertThat(current.hasDeleteTime()).isTrue()
      } else {
        assertThat(current.hasDeleteTime()).isFalse()
      }
    }
  }

  protected suspend fun listMetadata(showDeleted: Boolean = false): List<ImpressionMetadata> =
    buildList {
      var pageToken = ""
      do {
        val response =
          impressionMetadataStub.listImpressionMetadata(
            listImpressionMetadataRequest {
              parent = providerName
              this.showDeleted = showDeleted
              this.pageToken = pageToken
            }
          )
        addAll(response.impressionMetadataList)
        pageToken = response.nextPageToken
      } while (pageToken.isNotEmpty())
    }

  protected fun listAvailabilityTasks(upload: String): List<AvailabilityWorkItemRecord> =
    workItemTransport
      .workItemsForQueue(DataAvailabilitySyncWorkItems.QUEUE)
      .map { workItem ->
        val input = DataAvailabilitySyncWorkItem.parse(workItem)
        AvailabilityWorkItemRecord(
          workItem = workItem,
          attemptCount = workItemTransport.attemptCount(workItem.name),
          cmmsModelLine = input.appParams.modelLine,
          rawImpressionUpload = input.appParams.triggeringRawImpressionUpload,
          doneBlobUri = input.doneBlobUri,
          doneBlobGeneration = input.doneBlobGeneration,
          eventDate = input.appParams.eventDate,
        )
      }
      .filter { it.rawImpressionUpload == upload }

  protected fun listExternalAvailabilityTasks(): List<ExternalAvailabilityWorkItemRecord> =
    workItemTransport.workItemsForQueue(DataAvailabilitySyncWorkItems.QUEUE).mapNotNull { workItem
      ->
      val input = DataAvailabilitySyncWorkItem.parse(workItem)
      if (!input.isExternal) return@mapNotNull null
      ExternalAvailabilityWorkItemRecord(
        workItem = workItem,
        attemptCount = workItemTransport.attemptCount(workItem.name),
        doneBlobUri = input.doneBlobUri,
        doneBlobGeneration = input.doneBlobGeneration,
      )
    }

  protected fun poolAssignmentWorkItems(): List<WorkItem> =
    workItemTransport.workItemsForQueue(POOL_ASSIGNER_QUEUE)

  protected fun rankBuilderWorkItems(): List<WorkItem> =
    workItemTransport.workItemsForQueue(RANK_BUILDER_QUEUE)

  protected fun vidLabelerWorkItems(): List<WorkItem> =
    workItemTransport.workItemsForQueue(VID_LABELER_QUEUE)

  protected suspend fun processAvailabilityTask(task: AvailabilityWorkItemRecord) {
    availabilityWorkItemProcessor.process(DataAvailabilitySyncWorkItem.parse(task.workItem))
  }

  protected suspend fun processExternalAvailabilityTask(task: ExternalAvailabilityWorkItemRecord) {
    availabilityWorkItemProcessor.process(DataAvailabilitySyncWorkItem.parse(task.workItem))
  }

  protected suspend fun assertAvailabilityTaskIdentities(
    upload: RawImpressionUpload,
    eventDate: LocalDate,
  ) {
    val tasks = listAvailabilityTasks(upload.name)
    for (task in tasks) {
      val expectedDoneUri =
        LabeledImpressionsBlobKeys.forDoneUri(
          outputPrefix,
          upload.name,
          task.cmmsModelLine,
          eventDate,
        )
      val expectedGeneration =
        checkNotNull(fileStorage.getFreshnessToken(blobKey(expectedDoneUri))).toLong()
      val expectedPathHash = VidLabelingTraceAttributes.gcsObjectPathHash(expectedDoneUri)
      val expectedId = WorkItemIds.forDataAvailabilitySync(expectedPathHash, expectedGeneration)
      assertThat(task.name).isEqualTo("workItems/$expectedId")
      assertThat(task.doneBlobUri).isEqualTo(expectedDoneUri)
      assertThat(task.doneBlobGeneration).isEqualTo(expectedGeneration)
      assertThat(task.doneBlobPathHash).isEqualTo(expectedPathHash)
      assertThat(task.eventDate.year).isEqualTo(eventDate.year)
      assertThat(task.eventDate.month).isEqualTo(eventDate.monthValue)
      assertThat(task.eventDate.day).isEqualTo(eventDate.dayOfMonth)
    }
  }

  protected suspend fun assertEveryRegisteredRawGenerationWasRead() {
    val registeredFiles = listUploads().flatMap { listUploadFiles(it.name) }
    for (file in registeredFiles) {
      assertThat(GenerationMatchedTestHadoopFileSystem.recordedGenerations(file.blobUri))
        .contains(file.blobGeneration)
    }
  }

  protected fun sidecarUri(inputBlobUri: String, modelLine: String, eventDate: LocalDate): String =
    LabeledImpressionsBlobKeys.forInputUri(outputPrefix, inputBlobUri, modelLine, eventDate) +
      ".metadata.binpb"

  protected fun blobKey(blobUri: String): String = SelectedStorageClient.parseBlobUri(blobUri).key

  /** Returns the data URI that the sidecar of [canonicalUri] references, if the sidecar exists. */
  protected suspend fun sidecarDataUri(canonicalUri: String): String? =
    fileStorage.getBlob(blobKey("$canonicalUri.metadata.binpb"))?.let {
      BlobDetails.parseFrom(it.read().flatten()).blobUri
    }

  protected suspend fun snapshotOutputArtifacts(
    metadata: Collection<ImpressionMetadata>
  ): Map<String, OutputArtifact> = metadata.associate { it.blobUri to snapshotOutputArtifact(it) }

  protected suspend fun snapshotOutputArtifact(metadata: ImpressionMetadata): OutputArtifact {
    val sidecarBlob = checkNotNull(fileStorage.getBlob(blobKey(metadata.blobUri)))
    val dataUri = BlobDetails.parseFrom(sidecarBlob.read().flatten()).blobUri
    return OutputArtifact(
      dataUri,
      checkNotNull(fileStorage.getFreshnessToken(blobKey(metadata.blobUri))),
      checkNotNull(fileStorage.getFreshnessToken(blobKey(dataUri))),
    )
  }

  protected suspend fun assertMetadataMatchesSidecar(metadata: ImpressionMetadata) {
    val details =
      BlobDetails.parseFrom(
        checkNotNull(fileStorage.getBlob(blobKey(metadata.blobUri))).read().flatten()
      )
    assertThat(metadata.modelLine).isEqualTo(details.modelLine)
    assertThat(metadata.interval).isEqualTo(details.interval)
    assertThat(metadata.eventGroupReferenceId).isEqualTo(details.eventGroupReferenceId)
    assertThat(metadata.entityKeysList.map { it.entityType to it.entityId })
      .containsExactlyElementsIn(
        details.entityKeysList.flatMap { group ->
          group.entityIdsList.map { entityId -> group.entityType to entityId }
        }
      )
  }

  protected suspend fun assertOutputIntervalsContainEveryImpression() {
    for (metadata in listMetadata()) {
      val details =
        BlobDetails.parseFrom(
          checkNotNull(fileStorage.getBlob(blobKey(metadata.blobUri))).read().flatten()
        )
      val impressions =
        StorageEventReader(
            blobGeneration = 0L,
            blobDetails = details,
            kmsClient = kmsClient,
            impressionsStorageConfig = StorageConfig(rootDirectory = File("/")),
            descriptor = pipelineConfig.eventDescriptor,
          )
          .readEvents()
          .toList()
          .flatten()
      assertThat(impressions).isNotEmpty()
      val startTime = details.interval.startTime.toInstant()
      val endTime = details.interval.endTime.toInstant()
      for (impression in impressions) {
        assertThat(impression.timestamp.isBefore(startTime)).isFalse()
        assertThat(impression.timestamp.isBefore(endTime)).isTrue()
      }
    }
  }

  protected suspend fun assertAvailabilityPublished(
    modelLines: Set<String>,
    eventDates: Set<LocalDate>,
  ) {
    assertThat(dataProvidersService.requests).isNotEmpty()
    assertThat(dataProvidersService.requests.map { it.name }.toSet()).containsExactly(providerName)
    val publishedIntervals =
      dataProvidersService.requests.last().dataAvailabilityIntervalsList.associate {
        it.key to it.value
      }
    assertThat(publishedIntervals.keys).containsExactlyElementsIn(modelLines)
    val metadata = listMetadata().filter { it.modelLine in modelLines }
    val expectedStart = metadata.minBy { it.interval.startTime.toInstant() }.interval.startTime
    val expectedEnd = metadata.maxBy { it.interval.endTime.toInstant() }.interval.endTime
    for (modelLine in modelLines) {
      val interval = publishedIntervals.getValue(modelLine)
      assertThat(interval.startTime).isEqualTo(expectedStart)
      assertThat(interval.endTime).isEqualTo(expectedEnd)
    }

    val expectedPairs =
      modelLines.flatMap { modelLine -> eventDates.map { modelLine to it } }.toSet()
    val modelRowsByUpload = mutableMapOf<String, List<RawImpressionUploadModelLine>>()
    val availabilityInputs =
      workItemTransport
        .workItemsForQueue(DataAvailabilitySyncWorkItems.QUEUE)
        .map(DataAvailabilitySyncWorkItem::parse)
        .filter { (it.appParams.modelLine to it.eventDate) in expectedPairs }
        .filter { input ->
          val upload = input.appParams.triggeringRawImpressionUpload
          val rows =
            modelRowsByUpload[upload]
              ?: listModelLines(upload).also { modelRowsByUpload[upload] = it }
          rows.any { row ->
            row.name == input.rawImpressionUploadModelLineName &&
              row.state in
                setOf(
                  RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING,
                  RawImpressionUploadModelLine.State.COMPLETED,
                )
          }
        }
    assertThat(availabilityInputs.map { it.appParams.modelLine to it.eventDate }.toSet())
      .containsAtLeastElementsIn(expectedPairs)
    for (input in availabilityInputs) {
      val doneBlob = checkNotNull(metadataStorage.getBlob(blobKey(input.doneBlobUri)))
      assertThat(DataAvailabilityBlobs.isSynced(doneBlob)).isTrue()
      assertThat(DataAvailabilityBlobs.isDataAvailabilityPublished(doneBlob)).isTrue()
    }
    for (metadata in listMetadata()) {
      val sidecarBlob = checkNotNull(metadataStorage.getBlob(blobKey(metadata.blobUri)))
      assertThat(sidecarBlob.metadata)
        .containsEntry(WatchedBlobs.IMPRESSION_METADATA_RESOURCE_ID_KEY, metadata.name)
      assertThat(DataAvailabilityBlobs.isSynced(sidecarBlob)).isTrue()
    }
  }

  protected suspend fun assertCompletedForBothPaths(upload: RawImpressionUpload) {
    assertThat(listModelLines(upload.name).associate { it.cmmsModelLine to it.state })
      .containsExactly(
        MEMOIZED_MODEL_LINE,
        RawImpressionUploadModelLine.State.COMPLETED,
        DIRECT_MODEL_LINE,
        RawImpressionUploadModelLine.State.COMPLETED,
      )
    assertThat(
        rankIndexBlobsStub
          .listRankIndexBlobs(listRankIndexBlobsRequest { parent = upload.name })
          .rankIndexBlobsList
          .map { it.cmmsModelLine }
      )
      .contains(MEMOIZED_MODEL_LINE)
  }

  protected suspend fun assertReadablePeople(modelLine: String, expectedPeople: Set<String>) {
    val labeledPeople = readLabeledPeople(modelLine)
    assertThat(labeledPeople.map { it.personId }).containsExactlyElementsIn(expectedPeople)
    assertThat(labeledPeople.all { it.vid in EXPECTED_VID_RANGE }).isTrue()
  }

  protected suspend fun readLabeledPeople(modelLine: String): List<LabeledPersonImpression> {
    val metadata = listMetadata().filter { it.modelLine == modelLine }
    return metadata
      .flatMap { row ->
        val sidecarKey = SelectedStorageClient.parseBlobUri(row.blobUri).key
        val details =
          BlobDetails.parseFrom(checkNotNull(fileStorage.getBlob(sidecarKey)).read().flatten())
        StorageEventReader(
            blobGeneration = 0L,
            blobDetails = details,
            kmsClient = kmsClient,
            impressionsStorageConfig = StorageConfig(rootDirectory = File("/")),
            descriptor = pipelineConfig.eventDescriptor,
          )
          .readEvents()
          .toList()
          .flatten()
      }
      .flatMap { event ->
        event.entityKeys
          .filter { it.entityType == "person" }
          .map { entityKey ->
            LabeledPersonImpression(
              personId = entityKey.entityId,
              vid = event.vid,
              eventDate = event.timestamp.atZone(ZoneOffset.UTC).toLocalDate(),
            )
          }
      }
  }

  protected suspend fun awaitPipelineIdle(allowFailures: Boolean = false) {
    workItemTransport.awaitIdle(allowFailures)
    endpointFailure.getAndSet(null)?.let {
      throw AssertionError("Finalized-object delivery failed", it)
    }
  }

  protected suspend fun drainSequencer() {
    do {
      val result = dispatchSequencer.dispatchNext()
      awaitPipelineIdle()
    } while (result.dispatchedUpload != null || result.queuedUploads > 0)
  }

  protected suspend fun outputGenerations(modelLine: String): Map<String, String> =
    listMetadata()
      .filter { it.modelLine == modelLine }
      .associate { row ->
        val dataUri =
          BlobDetails.parseFrom(
              checkNotNull(fileStorage.getBlob(SelectedStorageClient.parseBlobUri(row.blobUri).key))
                .read()
                .flatten()
            )
            .blobUri
        dataUri to
          checkNotNull(
            fileStorage.getFreshnessToken(SelectedStorageClient.parseBlobUri(dataUri).key)
          )
      }

  protected suspend fun labeledOutputGeneration(
    inputBlobUri: String,
    modelLine: String,
    eventDate: LocalDate,
  ): String {
    val details =
      BlobDetails.parseFrom(
        checkNotNull(fileStorage.getBlob(blobKey(sidecarUri(inputBlobUri, modelLine, eventDate))))
          .read()
          .flatten()
      )
    return checkNotNull(
      fileStorage.getFreshnessToken(SelectedStorageClient.parseBlobUri(details.blobUri).key)
    )
  }

  protected fun vidLabelerParamsTemplate(): VidLabelerParams = vidLabelerParams {
    dataProvider = providerName
    rawImpressionsStorageParams =
      VidLabelerParamsKt.storageParams { impressionsBlobPrefix = rawPrefix }
    vidLabeledImpressionsStorageParams =
      VidLabelerParamsKt.storageParams { impressionsBlobPrefix = outputPrefix }
    modelStorageParams =
      VidLabelerParamsKt.storageParams {
        impressionsBlobPrefix = modelBlobUri.substringBeforeLast('/')
      }
  }

  protected fun subpoolAssignerParamsTemplate() = subpoolAssignerParams {
    dataProvider = providerName
    rawImpressionStorageParams = SubpoolAssignerParamsKt.storageParams { blobPrefix = rawPrefix }
    vidLabeledImpressionsStorageParams =
      SubpoolAssignerParamsKt.storageParams { blobPrefix = outputPrefix }
    subpoolMapStorageParams =
      SubpoolAssignerParamsKt.storageParams { blobPrefix = "file:///$fileBucket/$rootKey/subpool" }
    vidRankMapStorageParams =
      SubpoolAssignerParamsKt.storageParams { blobPrefix = "gs://fixture-rank" }
    modelStorageParams =
      SubpoolAssignerParamsKt.storageParams { blobPrefix = modelBlobUri.substringBeforeLast('/') }
    maxFileBatchSizeBytes = pipelineConfig.maxFileBatchSizeBytes
  }

  protected fun modelLineConfig(): VidLabelerParams.ModelLineConfig =
    VidLabelerParamsKt.modelLineConfig {
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "event_id.id"
        scalar = scalarColumn { column = EVENT_ID_COLUMN }
      }
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "timestamp_usec"
        scalar = scalarColumn { column = EVENT_TIME_COLUMN }
      }
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "profile_info.proprietary_id_space_1_user_info.user_id"
        scalar = scalarColumn { column = PERSON_ID_COLUMN }
      }
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "profile_info.proprietary_id_space_1_user_info.demo.demo_bucket.gender"
        enumLookup = enumLookup {
          column = GENDER_COLUMN
          lookupTable["MALE"] = Gender.GENDER_MALE.name
          lookupTable["FEMALE"] = Gender.GENDER_FEMALE.name
        }
      }
      labelerInputFieldMapping += labelerInputFieldMapping {
        fieldPath = "profile_info.proprietary_id_space_1_user_info.demo.demo_bucket.age"
        ageRange = ageRange {
          bucketLookup = bucketLookup {
            column = AGE_GROUP_COLUMN
            bucketTable["YEARS_18_TO_34"] = ageBucket {
              minAge = 16
              maxAge = 34
            }
            bucketTable["YEARS_35_TO_54"] = ageBucket {
              minAge = 35
              maxAge = 54
            }
            bucketTable["YEARS_55_PLUS"] = ageBucket {
              minAge = 55
              maxAge = 99
            }
          }
        }
      }
      optionalEntityKeyFieldMapping["person"] = PERSON_ID_COLUMN
      optionalEntityKeyFieldMapping.putAll(pipelineConfig.additionalEntityKeyColumns)
      populationSpecBlobUri = "file:///unused/population-spec"
      eventTemplateDescriptorBlobUri = "file:///unused/event-template-descriptor"
      eventTemplateType = pipelineConfig.eventDescriptor.fullName
      eventTemplateVersion = 1
      eventTemplateFieldMapping.putAll(pipelineConfig.eventTemplateFieldMapping)
    }

  protected class RecordingDataProvidersService(
    private val publishAvailability: (suspend (ReplaceDataAvailabilityIntervalsRequest) -> Unit)? =
      null
  ) : DataProvidersGrpcKt.DataProvidersCoroutineImplBase() {
    val requests = mutableListOf<ReplaceDataAvailabilityIntervalsRequest>()
    private val lostResponsesAfterCommit = AtomicInteger()

    fun loseNextResponseAfterCommit() {
      lostResponsesAfterCommit.incrementAndGet()
    }

    override suspend fun getDataProvider(request: GetDataProviderRequest): DataProvider =
      dataProvider {
        name = request.name
        synchronized(requests) {
          requests.lastOrNull()?.let {
            dataAvailabilityIntervals += it.dataAvailabilityIntervalsList
          }
        }
      }

    override suspend fun replaceDataAvailabilityIntervals(
      request: ReplaceDataAvailabilityIntervalsRequest
    ): DataProvider {
      publishAvailability?.invoke(request)
      synchronized(requests) { requests += request }
      if (lostResponsesAfterCommit.getAndUpdate { count -> maxOf(0, count - 1) } > 0) {
        throw Status.UNAVAILABLE.withDescription("injected response loss after commit")
          .asRuntimeException()
      }
      return dataProvider {
        name = request.name
        dataAvailabilityIntervals += request.dataAvailabilityIntervalsList
      }
    }
  }

  protected class BeforeCallFaultInterceptor : ServerInterceptor {
    class HeldCall(val fullMethodName: String) {
      val held = CompletableDeferred<Unit>()
      val requests = java.util.concurrent.CopyOnWriteArrayList<Any>()
      private val released = java.util.concurrent.CountDownLatch(1)

      fun release() {
        released.countDown()
      }

      fun awaitRelease() {
        check(released.await(60, java.util.concurrent.TimeUnit.SECONDS)) {
          "verification gate timed out"
        }
      }
    }

    private var heldCall: HeldCall? = null
    private var observedCall: HeldCall? = null

    @Synchronized
    fun holdNextCall(fullMethodName: String): HeldCall {
      check(heldCall == null)
      return HeldCall(fullMethodName).also {
        heldCall = it
        observedCall = it
      }
    }

    private enum class Stage {
      BEFORE_HANDLER,
      AFTER_COMMIT_BEFORE_RESPONSE,
    }

    private data class Fault(
      val fullMethodName: String,
      val stage: Stage,
      var skip: Int,
      var remaining: Int,
    )

    private var fault: Fault? = null

    @Synchronized
    fun arm(fullMethodName: String, skip: Int = 0, count: Int = 1) {
      arm(fullMethodName, Stage.BEFORE_HANDLER, skip, count)
    }

    @Synchronized
    fun armAfterCommit(fullMethodName: String, skip: Int = 0, count: Int = 1) {
      arm(fullMethodName, Stage.AFTER_COMMIT_BEFORE_RESPONSE, skip, count)
    }

    private fun arm(fullMethodName: String, stage: Stage, skip: Int, count: Int) {
      require(skip >= 0)
      require(count > 0)
      check(fault == null)
      fault = Fault(fullMethodName, stage, skip, count)
    }

    @Synchronized
    fun clear() {
      fault = null
    }

    override fun <ReqT : Any, RespT : Any> interceptCall(
      call: ServerCall<ReqT, RespT>,
      headers: Metadata,
      next: ServerCallHandler<ReqT, RespT>,
    ): ServerCall.Listener<ReqT> {
      val pause =
        synchronized(this) {
          heldCall
            ?.takeIf { it.fullMethodName == call.methodDescriptor.fullMethodName }
            ?.also { heldCall = null }
        }
      val stage =
        synchronized(this) {
          val current = fault
          when {
            current == null || current.fullMethodName != call.methodDescriptor.fullMethodName ->
              null
            current.skip > 0 -> {
              current.skip--
              null
            }
            else -> {
              current.remaining--
              if (current.remaining == 0) fault = null
              current.stage
            }
          }
        }
      val listener =
        when (stage) {
          null -> next.startCall(call, headers)
          Stage.BEFORE_HANDLER -> {
            call.close(
              Status.UNAVAILABLE.withDescription("injected before-call failure"),
              Metadata(),
            )
            object : ServerCall.Listener<ReqT>() {}
          }
          Stage.AFTER_COMMIT_BEFORE_RESPONSE -> {
            val forwardingCall =
              object : ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT>(call) {
                override fun close(status: Status, trailers: Metadata) {
                  if (status.isOk) {
                    super.close(
                      Status.UNAVAILABLE.withDescription("injected response loss after commit"),
                      trailers,
                    )
                  } else {
                    super.close(status, trailers)
                  }
                }
              }
            next.startCall(forwardingCall, headers)
          }
        }
      val observer =
        synchronized(this) {
          observedCall?.takeIf { it.fullMethodName == call.methodDescriptor.fullMethodName }
        }
      if (observer != null) {
        return object :
          ForwardingServerCallListener.SimpleForwardingServerCallListener<ReqT>(listener) {
          override fun onMessage(message: ReqT) {
            observer.requests += message
            if (pause != null) {
              pause.held.complete(Unit)
              pause.awaitRelease()
            }
            super.onMessage(message)
          }
        }
      }
      return listener
    }
  }

  protected data class OutputArtifact(
    val dataUri: String,
    val sidecarGeneration: String,
    val dataGeneration: String,
  )

  private data class OutputDeleteHook(val blobUri: String, val block: suspend () -> Unit)

  protected data class LabeledPersonImpression(
    val personId: String,
    val vid: Long,
    val eventDate: LocalDate,
  )

  protected data class AvailabilityWorkItemRecord(
    val workItem: WorkItem,
    val attemptCount: Int,
    val cmmsModelLine: String,
    val rawImpressionUpload: String,
    val doneBlobUri: String,
    val doneBlobGeneration: Long,
    val eventDate: com.google.type.Date,
  ) {
    val name: String
      get() = workItem.name

    val state: WorkItem.State
      get() = workItem.state

    val doneBlobPathHash: String
      get() = VidLabelingTraceAttributes.gcsObjectPathHash(doneBlobUri)
  }

  protected data class ExternalAvailabilityWorkItemRecord(
    val workItem: WorkItem,
    val attemptCount: Int,
    val doneBlobUri: String,
    val doneBlobGeneration: Long,
  ) {
    val state: WorkItem.State
      get() = workItem.state
  }

  protected class RecordingBlobMetadataStorageClient(
    private val delegate: ConditionalOperationStorageClient
  ) : BlobMetadataStorageClient, ConditionalOperationStorageClient by delegate {
    private data class BlobVersion(val blobKey: String, val freshnessToken: String)

    private val metadata = ConcurrentHashMap<BlobVersion, Map<String, String>>()
    private val pauseNextSyncStart = AtomicBoolean()
    private var pausedSyncStart = CompletableDeferred<Unit>()
    private var pausedSyncRelease = CompletableDeferred<Unit>()

    val generationMatchedMetadataUpdater =
      GenerationMatchedBlobMetadataUpdater { blobKey, generation, customCreateTime, metadata ->
        val currentGeneration = delegate.getFreshnessToken(blobKey)?.toLongOrNull()
        if (currentGeneration != generation) {
          throw ExternalDataAvailabilitySnapshotChangedException()
        }
        updateBlobMetadata(blobKey, customCreateTime, metadata)
      }

    fun pauseNextSyncStart() {
      check(pauseNextSyncStart.compareAndSet(false, true))
      pausedSyncStart = CompletableDeferred()
      pausedSyncRelease = CompletableDeferred()
    }

    suspend fun awaitPausedSyncStart() {
      pausedSyncStart.await()
    }

    fun releasePausedSyncStart() {
      pausedSyncRelease.complete(Unit)
    }

    override suspend fun getBlob(blobKey: String): StorageClient.Blob? =
      delegate.getBlob(blobKey)?.let(::withMetadata)

    override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> =
      delegate.listBlobs(prefix).map(::withMetadata)

    override suspend fun updateBlobMetadata(
      blobKey: String,
      customCreateTime: Instant?,
      metadata: Map<String, String>,
    ) {
      if (
        DataAvailabilityBlobs.SYNC_ID_KEY in metadata &&
          pauseNextSyncStart.compareAndSet(true, false)
      ) {
        pausedSyncStart.complete(Unit)
        pausedSyncRelease.await()
      }
      val blob = checkNotNull(delegate.getBlob(blobKey)) { "Blob does not exist: $blobKey" }
      this.metadata.compute(versionOf(blob)) { _, current -> current.orEmpty() + metadata }
    }

    private fun withMetadata(blob: StorageClient.Blob): StorageClient.Blob {
      val versionedBlob = blob as ConditionalOperationStorageClient.Blob
      return object : ConditionalOperationStorageClient.Blob, StorageClient.Blob by blob {
        override val storageClient: StorageClient
          get() = this@RecordingBlobMetadataStorageClient

        override val freshnessToken: String
          get() = versionedBlob.freshnessToken

        override val metadata: Map<String, String>
          get() = this@RecordingBlobMetadataStorageClient.metadata[versionOf(blob)].orEmpty()
      }
    }

    private fun versionOf(blob: StorageClient.Blob): BlobVersion =
      BlobVersion(
        blob.blobKey,
        (blob as? ConditionalOperationStorageClient.Blob)?.freshnessToken
          ?: "${blob.createTime}:${blob.updateTime}",
      )
  }

  /** Adds generation-precondition semantics to the single-process filesystem test backend. */
  protected class GenerationEnforcingStorageClient(
    private val delegate: ConditionalOperationStorageClient,
    private val rootDirectory: File,
    private val rankDirectory: File,
  ) : ConditionalOperationStorageClient {
    // Metadata Storage returns bucket-relative rank keys. This synthetic bucket is local to
    // each fixture, including when a test accesses rank data through the shared client.
    private val rankStorage = FileSystemStorageClient(rankDirectory)

    private fun isRankKey(key: String): Boolean = key.startsWith("upload/")

    private fun storageFor(key: String): ConditionalOperationStorageClient =
      if (isRankKey(key)) rankStorage else delegate

    private fun directoryFor(key: String): File =
      if (isRankKey(key)) rankDirectory else rootDirectory

    private val failNextDeletes = ConcurrentHashMap.newKeySet<String>()

    private val createTimeOverrides = ConcurrentHashMap<BlobVersion, Instant>()

    private data class BlobVersion(val blobKey: String, val freshnessToken: String)

    /** Overrides creation time for subsequent observations of [blob]'s exact version. */
    fun setCreateTime(blob: StorageClient.Blob, createTime: Instant) {
      require(blob is ConditionalOperationStorageClient.Blob && blob.storageClient === this)
      createTimeOverrides[BlobVersion(blob.blobKey, blob.freshnessToken)] = createTime
    }

    fun failNextDelete(blobKey: String) {
      check(failNextDeletes.add(blobKey)) { "Delete failure already armed for $blobKey" }
    }

    override suspend fun writeBlob(blobKey: String, content: Flow<ByteString>): StorageClient.Blob {
      val storage = storageFor(blobKey)
      storage.getBlob(blobKey)?.let {
        GenerationMatchedTestHadoopFileSystem.retainVersion(File(directoryFor(blobKey), it.blobKey))
      }
      return wrap(storage.writeBlob(blobKey, content))
    }

    override suspend fun getBlob(blobKey: String): StorageClient.Blob? =
      storageFor(blobKey).getBlob(blobKey)?.let { wrap(it) }

    /** Lists like an object store: a prefix naming no existing path never walks the root. */
    override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> {
      val storage = storageFor(prefix.orEmpty())
      val directory = directoryFor(prefix.orEmpty())
      if (prefix.isNullOrEmpty() || File(directory, prefix).exists()) {
        return storage.listBlobs(prefix).map { wrap(it) }
      }
      val parent = prefix.substringBeforeLast('/', missingDelimiterValue = "")
      if (parent.isEmpty() || !File(directory, parent).isDirectory) return emptyFlow()
      return storage.listBlobs("$parent/").filter { it.blobKey.startsWith(prefix) }.map { wrap(it) }
    }

    override suspend fun listBlobKeysAndPrefixes(prefix: String): Flow<String> =
      storageFor(prefix).listBlobKeysAndPrefixes(prefix)

    override suspend fun getFreshnessToken(blobKey: String): String? =
      storageFor(blobKey).getFreshnessToken(blobKey)

    override suspend fun writeBlobIfUnchanged(
      blob: StorageClient.Blob,
      content: Flow<ByteString>,
    ): StorageClient.Blob {
      require(blob is ConditionalOperationStorageClient.Blob && blob.storageClient === this)
      return writeBlobIfUnchanged(blob.blobKey, blob.freshnessToken, content)
    }

    override suspend fun writeBlobIfUnchanged(
      blobKey: String,
      freshnessToken: String,
      content: Flow<ByteString>,
    ): StorageClient.Blob =
      wrap(storageFor(blobKey).writeBlobIfUnchanged(blobKey, freshnessToken, content))

    override suspend fun writeBlobIfNotFound(
      blobKey: String,
      content: Flow<ByteString>,
    ): StorageClient.Blob = wrap(storageFor(blobKey).writeBlobIfNotFound(blobKey, content))

    private suspend fun wrap(blob: StorageClient.Blob): StorageClient.Blob {
      val freshnessToken = (blob as ConditionalOperationStorageClient.Blob).freshnessToken
      val wrapped =
        object : ConditionalOperationStorageClient.Blob {
          override val storageClient: StorageClient
            get() = this@GenerationEnforcingStorageClient

          override val blobKey: String = blob.blobKey
          override val size: Long = blob.size
          // Managed done objects are immutable and uniquely named for each upload/date.
          // Match the FileSystemStorageClient used by the producer for their creation timestamp;
          // other objects use updateTime to model a new GCS generation after an overwrite.
          override val createTime: Instant =
            if (blob.blobKey.substringAfterLast("/").startsWith("done-")) blob.createTime
            else blob.updateTime
          override val updateTime: Instant = blob.updateTime
          override val metadata: Map<String, String> = blob.metadata
          override val freshnessToken: String = freshnessToken

          override fun read(): Flow<ByteString> = flow {
            verifyGeneration()
            emitAll(blob.read())
          }

          override suspend fun delete() {
            verifyGeneration()
            if (failNextDeletes.remove(blobKey)) {
              throw IOException("injected storage deletion failure")
            }
            blob.delete()
          }

          private suspend fun verifyGeneration() {
            val current = storageFor(blobKey).getFreshnessToken(blobKey)
            if (current != freshnessToken) {
              throw BlobChangedException(
                "Blob $blobKey is at generation $current, not $freshnessToken"
              )
            }
          }
        }
      val createTimeOverride =
        createTimeOverrides[BlobVersion(blob.blobKey, freshnessToken)] ?: return wrapped
      return object : ConditionalOperationStorageClient.Blob by wrapped {
        override val createTime: Instant = createTimeOverride
      }
    }
  }

  protected class UriNormalizingStorageClient(
    private val delegate: ConditionalOperationStorageClient
  ) : ConditionalOperationStorageClient {
    override suspend fun writeBlob(blobKey: String, content: Flow<ByteString>): StorageClient.Blob =
      delegate.writeBlob(normalize(blobKey), content)

    override suspend fun getBlob(blobKey: String): StorageClient.Blob? =
      delegate.getBlob(normalize(blobKey))

    override suspend fun listBlobs(prefix: String?): Flow<StorageClient.Blob> =
      delegate.listBlobs(prefix?.let(::normalize))

    override suspend fun getFreshnessToken(blobKey: String): String? =
      delegate.getFreshnessToken(normalize(blobKey))

    override suspend fun writeBlobIfUnchanged(
      blob: StorageClient.Blob,
      content: Flow<ByteString>,
    ): StorageClient.Blob =
      delegate.writeBlobIfUnchanged(
        normalize(blob.blobKey),
        (blob as ConditionalOperationStorageClient.Blob).freshnessToken,
        content,
      )

    override suspend fun writeBlobIfUnchanged(
      blobKey: String,
      freshnessToken: String,
      content: Flow<ByteString>,
    ): StorageClient.Blob =
      delegate.writeBlobIfUnchanged(normalize(blobKey), freshnessToken, content)

    override suspend fun writeBlobIfNotFound(
      blobKey: String,
      content: Flow<ByteString>,
    ): StorageClient.Blob = delegate.writeBlobIfNotFound(normalize(blobKey), content)

    private fun normalize(blobKey: String): String =
      if ("://" in blobKey) SelectedStorageClient.parseBlobUri(blobKey).key else blobKey
  }

  protected class SuspendingHttpHandler(
    private val onFailure: (Throwable) -> Unit,
    private val block: suspend (HttpExchange) -> Unit,
  ) : HttpHandler {
    override fun handle(exchange: HttpExchange) {
      try {
        runBlocking { block(exchange) }
        exchange.sendResponseHeaders(200, -1)
      } catch (e: Exception) {
        onFailure(e)
        exchange.sendResponseHeaders(500, 0)
        exchange.responseBody.use { it.write(e.stackTraceToString().toByteArray()) }
        return
      }
      exchange.close()
    }
  }

  protected class InProcessWorkItemTransport(
    private val redeliveryDelayMillis: Long = REDELIVERY_DELAY_MILLIS,
    private val maxDeliveryAttempts: Int = 3,
    private val clock: Clock = Clock.systemUTC(),
  ) : QueueSubscriber {
    private data class RedeliveryGate(
      val queueName: String,
      val held: CompletableDeferred<Unit> = CompletableDeferred(),
      val release: CompletableDeferred<Unit> = CompletableDeferred(),
    )

    private val stateMutex = Mutex()
    private val redeliveryScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val channels =
      ConcurrentHashMap<String, Channel<QueueSubscriber.QueueMessage<WorkItem>>>()
    private val workItems = ConcurrentHashMap<String, WorkItem>()
    private val sourceGenerations = ConcurrentHashMap<Pair<String, String>, Long>()
    private val attempts = ConcurrentHashMap<String, WorkItemAttempt>()
    private val attemptParents = ConcurrentHashMap<String, String>()
    private val currentAttemptByWorkItem = ConcurrentHashMap<String, String>()
    private val failures = ConcurrentHashMap<String, String>()
    private val pending = AtomicInteger()
    private val changes = MutableStateFlow(0L)
    private val sequence = AtomicInteger()
    private val forceAcknowledgementRedelivery = AtomicInteger()
    private val forcedRetries = AtomicInteger()
    private val forcedRetryWorkItems = ConcurrentHashMap.newKeySet<String>()
    private val droppedPublications = ConcurrentHashMap<String, AtomicInteger>()
    private val lostPublicationResponses = ConcurrentHashMap<String, AtomicInteger>()
    private val duplicatedDeliveries = ConcurrentHashMap<String, AtomicInteger>()
    private val withheldWorkItems = ConcurrentHashMap.newKeySet<String>()
    private val deliveryCounts = ConcurrentHashMap<String, AtomicInteger>()
    private val lostResponseWorkItemNames = ConcurrentHashMap.newKeySet<String>()
    private val beforeNextRedelivery = AtomicReference<(suspend () -> Unit)?>(null)
    private val redeliveryGate = AtomicReference<RedeliveryGate?>()
    val publishedCount: Int
      get() = sequence.get()

    val forcedRetryCount: Int
      get() = forcedRetries.get()

    val forcedRetryWorkItemNames: Set<String>
      get() = forcedRetryWorkItems.toSet()

    fun forceNextAcknowledgementRedelivery() {
      check(forceAcknowledgementRedelivery.compareAndSet(0, 1))
    }

    private val heldPublicationQueues = ConcurrentHashMap.newKeySet<String>()

    /** Holds new deliveries while retaining their real WorkItem records. */
    fun holdPublications(queueName: String) {
      heldPublicationQueues += queueName
    }

    fun dropNextPublications(queueName: String, count: Int = 1) {
      check(count > 0)
      droppedPublications.computeIfAbsent(queueName) { AtomicInteger() }.addAndGet(count)
    }

    fun loseNextPublicationResponse(queueName: String, count: Int = 1) {
      check(count > 0)
      lostPublicationResponses.computeIfAbsent(queueName) { AtomicInteger() }.addAndGet(count)
    }

    fun duplicateNextDelivery(queueName: String, count: Int = 1) {
      check(count > 0)
      duplicatedDeliveries.computeIfAbsent(queueName) { AtomicInteger() }.addAndGet(count)
    }

    fun beforeNextRedelivery(block: suspend () -> Unit) {
      check(beforeNextRedelivery.compareAndSet(null, block))
    }

    fun holdNextRedelivery(queueName: String) {
      check(redeliveryGate.compareAndSet(null, RedeliveryGate(queueName)))
    }

    suspend fun awaitHeldRedelivery() {
      checkNotNull(redeliveryGate.get()).held.await()
    }

    fun releaseHeldRedelivery() {
      checkNotNull(redeliveryGate.get()).release.complete(Unit)
    }

    fun workItemsForQueue(queueName: String): List<WorkItem> =
      workItems.values
        .filter { it.queue == queueName }
        .sortedWith(
          compareBy<WorkItem> {
              val params = publicationDataPathParams(it)
              Timestamps.toNanos(if (params.hasCreateTime()) params.createTime else it.createTime)
            }
            .thenBy { publicationDataPathParams(it).dataPath }
            .thenBy { publicationDataPathParams(it).generation }
            .thenBy { it.name }
        )

    private fun publicationDataPathParams(workItem: WorkItem) =
      if (workItem.workItemParams.`is`(WorkItem.WorkItemParams::class.java))
        workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java).dataPathParams
      else WorkItem.WorkItemParams.DataPathParams.getDefaultInstance()

    fun attemptErrors(workItemName: String): List<String> =
      attempts.values
        .filter {
          attemptParents[it.name] == workItemName && it.state == WorkItemAttempt.State.FAILED
        }
        .sortedBy { it.attemptNumber }
        .map { it.errorMessage }

    fun attemptCount(workItemName: String): Int = attemptParents.values.count { it == workItemName }

    fun deliveryCount(workItemName: String): Int = deliveryCounts[workItemName]?.get() ?: 0

    fun lostResponseWorkItemNames(): Set<String> = lostResponseWorkItemNames.toSet()

    suspend fun republishWorkItem(workItemName: String) {
      val workItem = checkNotNull(workItems[workItemName])
      check(workItem.state == WorkItem.State.QUEUED)
      withheldWorkItems.remove(workItemName)
      publish(workItem.queue, workItem)
    }

    suspend fun redeliverWorkItem(workItemName: String) {
      val workItem = checkNotNull(workItems[workItemName])
      publish(workItem.queue, workItem)
    }

    suspend fun republishQueuedWorkItems(queueName: String) {
      for (workItem in workItemsForQueue(queueName).filter { it.state == WorkItem.State.QUEUED }) {
        republishWorkItem(workItem.name)
      }
    }

    private fun validateSourceObjectContract(workItem: WorkItem) {
      if (
        !workItem.hasWorkItemParams() ||
          !workItem.workItemParams.`is`(WorkItem.WorkItemParams::class.java)
      ) {
        return
      }
      val params = workItem.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
      if (!params.hasDataPathParams()) return
      val dataPathParams = params.dataPathParams
      val sourceMetadataRequired =
        workItem.serializationKey.isNotEmpty() ||
          dataPathParams.hasGeneration() ||
          dataPathParams.hasCreateTime()
      if (!sourceMetadataRequired) return
      if (
        dataPathParams.dataPath.isEmpty() ||
          !dataPathParams.hasGeneration() ||
          dataPathParams.generation <= 0L ||
          !dataPathParams.hasCreateTime()
      ) {
        throw Status.INVALID_ARGUMENT.withDescription("Incomplete source-object identity")
          .asRuntimeException()
      }
    }

    val workItemsService =
      object : WorkItemsGrpcKt.WorkItemsCoroutineImplBase() {
        override suspend fun createWorkItem(request: CreateWorkItemRequest): WorkItem {
          validateSourceObjectContract(request.workItem)
          val name = "workItems/${request.workItemId}"
          val created =
            request.workItem
              .toBuilder()
              .setName(name)
              .setState(WorkItem.State.QUEUED)
              .setGeneration(1L)
              .build()
          if (workItems.putIfAbsent(name, created) != null) {
            throw Status.ALREADY_EXISTS.asRuntimeException()
          }
          return publishNewSourceWorkItem(created)
        }

        override suspend fun ensureWorkItem(request: EnsureWorkItemRequest): WorkItem {
          validateSourceObjectContract(request.workItem)
          val name = "workItems/${request.workItemId}"
          var created = false
          val ensured =
            checkNotNull(
              workItems.compute(name) { _, existing ->
                existing
                  ?: request.workItem
                    .toBuilder()
                    .setName(name)
                    .setState(WorkItem.State.QUEUED)
                    .setGeneration(1L)
                    .build()
                    .also { created = true }
              }
            )
          if (
            ensured.queue != request.workItem.queue ||
              ensured.workItemParams != request.workItem.workItemParams ||
              ensured.serializationKey != request.workItem.serializationKey
          ) {
            throw Status.ALREADY_EXISTS.withDescription("WorkItem immutable fields do not match")
              .asRuntimeException()
          }
          return if (created) publishNewSourceWorkItem(ensured) else ensured
        }

        override suspend fun retryWorkItem(request: RetryWorkItemRequest): WorkItem {
          val retried =
            stateMutex.withLock {
              val item = workItems[request.name] ?: throw Status.NOT_FOUND.asRuntimeException()
              val expected =
                if (request.hasExpectedWorkItemGeneration()) {
                  request.expectedWorkItemGeneration
                } else 1L
              if (expected != item.generation) {
                throw WorkItemGenerationMismatchException(
                    item.name,
                    expected.toString(),
                    item.generation.toString(),
                  )
                  .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
              }
              if (item.state != WorkItem.State.FAILED) {
                throw WorkItemInvalidStateException(item.name, item.state.name)
                  .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
              }
              currentAttemptByWorkItem.remove(item.name)
              item
                .toBuilder()
                .setGeneration(item.generation + 1L)
                .setState(WorkItem.State.QUEUED)
                .build()
                .also { workItems[item.name] = it }
            }
          publishCreatedWorkItem(retried)
          return retried
        }

        override suspend fun getWorkItem(request: GetWorkItemRequest): WorkItem =
          workItems[request.name] ?: throw Status.NOT_FOUND.asRuntimeException()

        override suspend fun failWorkItem(request: FailWorkItemRequest): WorkItem {
          return stateMutex.withLock {
            val item = workItems[request.name] ?: throw Status.NOT_FOUND.asRuntimeException()
            if (
              request.hasExpectedWorkItemGeneration() &&
                request.expectedWorkItemGeneration != item.generation
            ) {
              throw WorkItemGenerationMismatchException(
                  item.name,
                  request.expectedWorkItemGeneration.toString(),
                  item.generation.toString(),
                )
                .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
            }
            currentAttemptByWorkItem.remove(item.name)?.let { attemptName ->
              attempts.computeIfPresent(attemptName) { _, attempt ->
                attempt
                  .toBuilder()
                  .setState(WorkItemAttempt.State.FAILED)
                  .setUpdateTime(clock.instant().toProtoTime())
                  .build()
              }
            }
            item.toBuilder().setState(WorkItem.State.FAILED).build().also {
              workItems[request.name] = it
            }
          }
        }
      }

    // The real Control Plane does not enqueue a new ID for a source generation it already knows.
    // RetryWorkItem deliberately bypasses this admission check and creates a new execution instead.
    private suspend fun publishNewSourceWorkItem(created: WorkItem): WorkItem {
      if (
        created.hasWorkItemParams() &&
          created.workItemParams.`is`(WorkItem.WorkItemParams::class.java)
      ) {
        val params = created.workItemParams.unpack(WorkItem.WorkItemParams::class.java)
        if (params.hasDataPathParams() && params.dataPathParams.hasGeneration()) {
          val source = created.queue to params.dataPathParams.dataPath
          val generation = params.dataPathParams.generation
          var admitted = false
          sourceGenerations.compute(source) { _, current ->
            if (current == null || generation > current) {
              admitted = true
              generation
            } else current
          }
          if (!admitted) {
            return created.toBuilder().setState(WorkItem.State.SUCCEEDED).build().also {
              workItems[it.name] = it
            }
          }
        }
      }
      publishCreatedWorkItem(created)
      return created
    }

    private suspend fun publishCreatedWorkItem(created: WorkItem) {
      if (created.queue in heldPublicationQueues || consume(droppedPublications, created.queue)) {
        withheldWorkItems += created.name
      } else {
        publish(created.queue, created)
      }
      if (consume(lostPublicationResponses, created.queue)) {
        lostResponseWorkItemNames += created.name
        throw Status.UNAVAILABLE.withDescription("injected lost publication response")
          .asRuntimeException()
      }
    }

    val workItemAttemptsService =
      object : WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineImplBase() {
        override suspend fun createWorkItemAttempt(
          request: CreateWorkItemAttemptRequest
        ): WorkItemAttempt =
          stateMutex.withLock {
            val item = workItems[request.parent] ?: throw Status.NOT_FOUND.asRuntimeException()
            if (
              request.hasExpectedWorkItemGeneration() &&
                request.expectedWorkItemGeneration != item.generation
            ) {
              throw WorkItemGenerationMismatchException(
                  item.name,
                  request.expectedWorkItemGeneration.toString(),
                  item.generation.toString(),
                )
                .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
            }
            val now = clock.instant()
            val activeAttemptName = currentAttemptByWorkItem[item.name]
            val activeAttempt = activeAttemptName?.let { attempts[it] }
            if (
              activeAttempt != null &&
                activeAttempt.state == WorkItemAttempt.State.ACTIVE &&
                activeAttempt.leaseExpirationTime.toInstant().isAfter(now)
            ) {
              throw WorkItemInvalidStateException(item.name, WorkItem.State.RUNNING.name)
                .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
            }
            if (activeAttempt != null && activeAttempt.state == WorkItemAttempt.State.ACTIVE) {
              attempts[activeAttempt.name] =
                activeAttempt
                  .toBuilder()
                  .setState(WorkItemAttempt.State.FAILED)
                  .setUpdateTime(now.toProtoTime())
                  .build()
              currentAttemptByWorkItem.remove(item.name, activeAttempt.name)
            }
            if (item.state !in setOf(WorkItem.State.QUEUED, WorkItem.State.RUNNING)) {
              if (item.state == WorkItem.State.SUCCEEDED && item.name in forcedRetryWorkItems) {
                forcedRetries.incrementAndGet()
              }
              throw WorkItemInvalidStateException(item.name, item.state.name)
                .asStatusRuntimeException(Status.Code.FAILED_PRECONDITION)
            }
            workItems[request.parent] = item.toBuilder().setState(WorkItem.State.RUNNING).build()
            val attempt =
              WorkItemAttempt.newBuilder()
                .setName("${request.parent}/workItemAttempts/${request.workItemAttemptId}")
                .setState(WorkItemAttempt.State.ACTIVE)
                .setAttemptNumber(attemptParents.values.count { it == request.parent } + 1)
                .setCreateTime(now.toProtoTime())
                .setUpdateTime(now.toProtoTime())
                .setLeaseExpirationTime(now.plus(WORK_ITEM_ATTEMPT_LEASE_DURATION).toProtoTime())
                .build()
            attempts[attempt.name] = attempt
            attemptParents[attempt.name] = request.parent
            currentAttemptByWorkItem[request.parent] = attempt.name
            attempt
          }

        override suspend fun completeWorkItemAttempt(
          request: CompleteWorkItemAttemptRequest
        ): WorkItemAttempt =
          stateMutex.withLock {
            val attempt = requireActiveAttempt(request.name, requireUnexpired = true)
            val parent = checkNotNull(attemptParents[request.name])
            if (currentAttemptByWorkItem[parent] != request.name) {
              throw Status.FAILED_PRECONDITION.withDescription("WorkItemAttempt is not current")
                .asRuntimeException()
            }
            val completed =
              attempt
                .toBuilder()
                .setState(WorkItemAttempt.State.SUCCEEDED)
                .setUpdateTime(clock.instant().toProtoTime())
                .build()
            attempts[request.name] = completed
            currentAttemptByWorkItem.remove(parent, request.name)
            val item = workItems[parent] ?: throw Status.NOT_FOUND.asRuntimeException()
            workItems[parent] = item.toBuilder().setState(WorkItem.State.SUCCEEDED).build()
            completed
          }

        override suspend fun renewWorkItemAttempt(
          request: RenewWorkItemAttemptRequest
        ): WorkItemAttempt =
          stateMutex.withLock {
            val attempt = requireActiveAttempt(request.name, requireUnexpired = true)
            val parent = checkNotNull(attemptParents[request.name])
            if (currentAttemptByWorkItem[parent] != request.name) {
              throw Status.FAILED_PRECONDITION.withDescription("WorkItemAttempt is not current")
                .asRuntimeException()
            }
            val now = clock.instant()
            attempt
              .toBuilder()
              .setUpdateTime(now.toProtoTime())
              .setLeaseExpirationTime(now.plus(WORK_ITEM_ATTEMPT_LEASE_DURATION).toProtoTime())
              .build()
              .also { attempts[request.name] = it }
          }

        override suspend fun failWorkItemAttempt(
          request: FailWorkItemAttemptRequest
        ): WorkItemAttempt =
          stateMutex.withLock {
            val attempt = attempts[request.name] ?: throw Status.NOT_FOUND.asRuntimeException()
            if (attempt.state == WorkItemAttempt.State.FAILED) return@withLock attempt
            if (attempt.state != WorkItemAttempt.State.ACTIVE) {
              throw Status.FAILED_PRECONDITION.withDescription("WorkItemAttempt is not ACTIVE")
                .asRuntimeException()
            }
            val failed =
              attempt
                .toBuilder()
                .setState(WorkItemAttempt.State.FAILED)
                .setErrorMessage(request.errorMessage)
                .setUpdateTime(clock.instant().toProtoTime())
                .build()
            attempts[request.name] = failed
            val parent = checkNotNull(attemptParents[request.name])
            currentAttemptByWorkItem.remove(parent, request.name)
            failures[parent] = request.errorMessage
            failed
          }

        private fun requireActiveAttempt(
          attemptName: String,
          requireUnexpired: Boolean,
        ): WorkItemAttempt {
          val attempt = attempts[attemptName] ?: throw Status.NOT_FOUND.asRuntimeException()
          if (attempt.state != WorkItemAttempt.State.ACTIVE) {
            throw Status.FAILED_PRECONDITION.withDescription("WorkItemAttempt is not ACTIVE")
              .asRuntimeException()
          }
          if (
            requireUnexpired && !attempt.leaseExpirationTime.toInstant().isAfter(clock.instant())
          ) {
            throw Status.FAILED_PRECONDITION.withDescription("WorkItemAttempt lease expired")
              .asRuntimeException()
          }
          return attempt
        }
      }

    private suspend fun publish(queueName: String, workItem: WorkItem) {
      enqueue(queueName, workItem)
      if (consume(duplicatedDeliveries, queueName)) {
        enqueue(queueName, workItem)
      }
    }

    @Suppress("UNCHECKED_CAST")
    override fun <T : Message> subscribe(
      subscriptionId: String,
      parser: Parser<T>,
    ): ReceiveChannel<QueueSubscriber.QueueMessage<T>> =
      channel(subscriptionId) as ReceiveChannel<QueueSubscriber.QueueMessage<T>>

    private fun enqueue(queueName: String, workItem: WorkItem) {
      pending.incrementAndGet()
      deliveryCounts.computeIfAbsent(workItem.name) { AtomicInteger() }.incrementAndGet()
      val ackId = "in-process-${sequence.incrementAndGet()}"
      val consumer =
        object : MessageConsumer {
          private val failedDeliveries = AtomicInteger()

          override fun ack() {
            if (forceAcknowledgementRedelivery.compareAndSet(1, 0)) {
              forcedRetryWorkItems += workItem.name
              scheduleRedelivery(queueName, workItem, "$ackId-forced-retry", this)
              return
            }
            failures.remove(workItem.name)
            pending.decrementAndGet()
            signalChange()
          }

          override fun nack() {
            if (failedDeliveries.incrementAndGet() >= maxDeliveryAttempts) {
              redeliveryScope.launch {
                stateMutex.withLock {
                  workItems.computeIfPresent(workItem.name) { _, item ->
                    item.toBuilder().setState(WorkItem.State.FAILED).build()
                  }
                  currentAttemptByWorkItem.remove(workItem.name)
                }
                pending.decrementAndGet()
                signalChange()
              }
            } else {
              scheduleRedelivery(queueName, workItem, "$ackId-retry", this)
            }
            signalChange()
          }
        }
      channel(queueName).trySend(QueueSubscriber.QueueMessage(workItem, ackId, consumer))
      signalChange()
    }

    private fun scheduleRedelivery(
      queueName: String,
      workItem: WorkItem,
      ackId: String,
      consumer: MessageConsumer,
    ) {
      redeliveryScope.launch {
        beforeNextRedelivery.getAndSet(null)?.invoke()
        redeliveryGate
          .get()
          ?.takeIf { it.queueName == queueName }
          ?.let { gate ->
            gate.held.complete(Unit)
            gate.release.await()
            redeliveryGate.compareAndSet(gate, null)
          }
        delay(redeliveryDelayMillis)
        deliveryCounts.computeIfAbsent(workItem.name) { AtomicInteger() }.incrementAndGet()
        channel(queueName).send(QueueSubscriber.QueueMessage(workItem, ackId, consumer))
        signalChange()
      }
    }

    private fun consume(counters: ConcurrentHashMap<String, AtomicInteger>, key: String): Boolean {
      val counter = counters[key] ?: return false
      while (true) {
        val current = counter.get()
        if (current <= 0) return false
        if (counter.compareAndSet(current, current - 1)) return true
      }
    }

    private fun channel(queueName: String) =
      channels.computeIfAbsent(queueName) { Channel(Channel.UNLIMITED) }

    private fun signalChange() {
      changes.update { it + 1L }
    }

    suspend fun awaitSucceeded(workItemName: String) {
      withTimeout(30_000L) {
        while (true) {
          val observed = changes.value
          val item = checkNotNull(workItems[workItemName])
          check(item.state != WorkItem.State.FAILED) { "WorkItem failed: $workItemName" }
          if (item.state == WorkItem.State.SUCCEEDED) break
          changes.first { it != observed }
        }
      }
    }

    suspend fun awaitIdle(allowFailures: Boolean = false) {
      withTimeout(120_000L) {
        while (true) {
          val observed = changes.value
          if (pending.get() == 0) break
          changes.first { it != observed }
        }
      }
      if (!allowFailures) {
        check(failures.isEmpty()) { failures.values.joinToString(separator = "\n") }
      }
    }

    override fun close() {
      redeliveryScope.cancel()
      channels.values.forEach { it.close() }
    }

    companion object {
      private val WORK_ITEM_ATTEMPT_LEASE_DURATION = Duration.ofMinutes(5)
    }
  }

  protected object ImmediateThrottler : Throttler {
    override suspend fun <T> onReady(block: suspend () -> T): T = block()
  }

  companion object {
    init {
      AeadConfig.register()
    }

    @ClassRule @JvmField val spannerEmulator = SpannerEmulatorRule()

    private const val MODEL_SUITE = "modelProviders/mp1/modelSuites/ms1"
    const val MEMOIZED_MODEL_LINE = "$MODEL_SUITE/modelLines/memoized"
    const val DIRECT_MODEL_LINE = "$MODEL_SUITE/modelLines/direct"
    private const val MEMOIZED_RELEASE = "$MODEL_SUITE/modelReleases/memoized"
    private const val DIRECT_RELEASE = "$MODEL_SUITE/modelReleases/direct"
    private const val POOL_ASSIGNER_QUEUE = "queues/pool-assigner"
    private const val RANK_BUILDER_QUEUE = "queues/rank-builder"
    private const val VID_LABELER_QUEUE = "queues/vid-labeler"
    private const val EVENT_ID_COLUMN = "event_id"
    private const val EVENT_TIME_COLUMN = "event_time_usec"
    private const val PERSON_ID_COLUMN = "person_id"
    private const val GENDER_COLUMN = "person_gender"
    private const val AGE_GROUP_COLUMN = "person_age_group"
    private const val DATA_WATCHER_PATH_HEADER = "X-DataWatcher-Path"
    private const val DATA_WATCHER_GENERATION_HEADER = "X-DataWatcher-Generation"
    private const val OVERRIDE_MODEL_LINES_HEADER = "X-Override-Model-Lines"
    private const val RECOVERY_SOURCE_UPLOAD_HEADER = "X-Recovery-Source-Upload"
    private const val EVICTION_OPERATION_ID_HEADER = "X-Eviction-Operation-Id"
    private const val REDELIVERY_DELAY_MILLIS = 50L
    private val EXPECTED_VID_RANGE = 10_000L..10_099L
    val EVENT_DATE: LocalDate = LocalDate.of(2026, 9, 1)
    private val NOW: Instant = EVENT_DATE.plusDays(2).atStartOfDay(ZoneOffset.UTC).toInstant()

    private val POPULATION_SPEC: PopulationSpec = populationSpec {
      val buckets =
        listOf(
          Triple(Person.Gender.MALE, Person.AgeGroup.YEARS_18_TO_34, 10_000L),
          Triple(Person.Gender.MALE, Person.AgeGroup.YEARS_35_TO_54, 10_100L),
          Triple(Person.Gender.MALE, Person.AgeGroup.YEARS_55_PLUS, 10_200L),
          Triple(Person.Gender.FEMALE, Person.AgeGroup.YEARS_18_TO_34, 10_300L),
          Triple(Person.Gender.FEMALE, Person.AgeGroup.YEARS_35_TO_54, 10_400L),
          Triple(Person.Gender.FEMALE, Person.AgeGroup.YEARS_55_PLUS, 10_500L),
        )
      for ((gender, age, start) in buckets) {
        subpopulations +=
          PopulationSpecKt.subPopulation {
            attributes +=
              ProtoAny.pack(
                person {
                  this.gender = gender
                  ageGroup = age
                  socialGradeGroup = Person.SocialGradeGroup.A_B_C1
                }
              )
            vidRanges +=
              PopulationSpecKt.vidRange {
                startVid = start
                endVidInclusive = start + 99L
              }
          }
      }
    }
  }
}

/**
 * Test-only `gs://` filesystem that maps the bucket to a local root and enforces the generation
 * qualifier used by the production raw-impression readers.
 */
class GenerationMatchedTestHadoopFileSystem : RawLocalFileSystem() {
  protected val localFileSystem = RawLocalFileSystem()
  protected var fileSystemUri: URI? = null

  override fun initialize(name: URI, configuration: Configuration) {
    fileSystemUri = URI(name.scheme, name.authority, "/", null, null)
    super.initialize(URI.create("file:///"), configuration)
    localFileSystem.initialize(URI.create("file:///"), configuration)
  }

  override fun getUri(): URI = fileSystemUri ?: URI.create("gs:///")

  override fun open(path: Path, bufferSize: Int): FSDataInputStream =
    localFileSystem.open(toLocalPath(path), bufferSize)

  override fun getFileStatus(path: Path): FileStatus =
    localFileSystem.getFileStatus(toLocalPath(path)).also { it.path = path }

  override fun pathToFile(path: Path): File = toLocalPath(path).toUri().let(::File)

  protected fun toLocalPath(path: Path): Path {
    val uri = path.toUri()
    if (uri.scheme == "file") return path
    val rawPath = uri.path
    val generationAndPath =
      rawPath.takeIf { it.startsWith(GENERATION_PATH_PREFIX) }?.removePrefix(GENERATION_PATH_PREFIX)
        ?: throw IOException("Raw-impression read is missing a generation qualifier: $path")
    val generation = generationAndPath.substringBefore('/').toLongOrNull()
    val objectPath = generationAndPath.substringAfter('/', missingDelimiterValue = "")
    if (generation == null || generation <= 0L || objectPath.isEmpty()) {
      throw IOException("Invalid raw-impression generation in path: $path")
    }
    val blobUri = "gs://${checkNotNull(uri.authority)}/$objectPath"
    generationReads.computeIfAbsent(blobUri) { ConcurrentHashMap.newKeySet() }.add(generation)
    val currentFile = File("/${checkNotNull(uri.authority)}/${objectPath.trimStart('/')}")
    val file =
      if (currentFile.lastModified() == generation) currentFile
      else retainedVersion(currentFile, generation)
    if (file == null || file.lastModified() != generation) {
      throw IOException(
        "Raw-impression object $currentFile no longer matches its registered generation $generation"
      )
    }
    return Path(file.toURI())
  }

  companion object {
    private val generationReads = ConcurrentHashMap<String, MutableSet<Long>>()
    private val retainedVersions = ConcurrentHashMap<Pair<String, Long>, File>()
    private var retentionRoot: File? = null

    fun enableRetention(root: File) {
      retentionRoot = root
    }

    fun retainVersion(file: File) {
      val root = retentionRoot ?: return
      if (!file.isFile) return
      val generation = file.lastModified()
      val key = file.absolutePath to generation
      retainedVersions.computeIfAbsent(key) {
        File.createTempFile("generation-", ".blob", root).also { version ->
          file.copyTo(version, overwrite = true)
          check(version.setLastModified(generation))
        }
      }
    }

    fun retainedVersion(file: File, generation: Long): File? =
      retainedVersions[file.absolutePath to generation]

    fun resetRecordedReads() {
      generationReads.clear()
      retainedVersions.clear()
      retentionRoot = null
    }

    fun recordedGenerations(blobUri: String): Set<Long> = generationReads[blobUri].orEmpty()
  }
}
