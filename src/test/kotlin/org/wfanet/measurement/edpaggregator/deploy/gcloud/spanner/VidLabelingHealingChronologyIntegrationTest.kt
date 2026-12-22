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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.ByteString
import com.google.type.date
import com.google.type.interval
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.runBlocking
import org.junit.Before
import org.junit.ClassRule
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TestRule
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import org.mockito.kotlin.stub
import org.wfanet.measurement.api.v2alpha.ListModelLinesRequest
import org.wfanet.measurement.api.v2alpha.ModelLine
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt
import org.wfanet.measurement.api.v2alpha.listModelLinesResponse
import org.wfanet.measurement.api.v2alpha.modelLine
import org.wfanet.measurement.common.flatten
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.testing.chainRulesSequentially
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.db.insertUploadHealingOperation
import org.wfanet.measurement.edpaggregator.deploy.gcloud.spanner.testing.Schemata
import org.wfanet.measurement.edpaggregator.service.v1alpha.Services
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.ApproveUploadHealingOperationRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidate
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadCorrectionCandidateServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperation
import org.wfanet.measurement.edpaggregator.v1alpha.UploadHealingOperationServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingEvictionFenceState
import org.wfanet.measurement.edpaggregator.v1alpha.acquireDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.acquireRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.admitRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.advanceRawImpressionUploadEvictionFenceRequest
import org.wfanet.measurement.edpaggregator.v1alpha.approveUploadHealingOperationRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchUndeleteImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.createImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexBlobRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRankIndexPublicationAttemptRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadFileRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.encryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.getImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadCorrectionCandidateRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadModelLineRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRawImpressionUploadRequest
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadCorrectionCandidatesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listUploadHealingOperationsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineCompletedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineLabelingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLinePoolAssigningRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadModelLineRankingRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markRawImpressionUploadRegistrationCompleteRequest
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexPublicationAttempt
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.releaseDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys
import org.wfanet.measurement.edpaggregator.vidlabeling.RawImpressionBlobMetadata
import org.wfanet.measurement.edpaggregator.vidlabeling.RawImpressionUploadManifestClassifier
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatchSequencer
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingDispatcher
import org.wfanet.measurement.edpaggregator.vidlabeling.VidLabelingMetadataReader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.AdvanceUploadHealingOperationCommand
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.AdvanceUploadHealingStepCommand
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.CorrectionCandidateCleaner
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.CorrectionManifestReader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.DoneBlobReplayer
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.EvictUploader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.GrpcHealingOperationStore
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.RawImpressionUploadCorrectionPlanner
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.RecoverUploader
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.UploadHealingStepAction
import org.wfanet.measurement.edpaggregator.vidlabeling.healing.VidLabelingHealingController
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorDatabaseRule
import org.wfanet.measurement.gcloud.spanner.testing.SpannerEmulatorRule
import org.wfanet.measurement.internal.edpaggregator.LabeledOutputManifestKt as InternalManifestKt
import org.wfanet.measurement.internal.edpaggregator.RawImpressionUploadModelLineRecoveryAction as InternalAction
import org.wfanet.measurement.internal.edpaggregator.UploadHealingOperation as InternalOperation
import org.wfanet.measurement.internal.edpaggregator.labeledOutputManifest as internalManifest
import org.wfanet.measurement.internal.edpaggregator.uploadHealingOperation as internalOperation
import org.wfanet.measurement.internal.edpaggregator.uploadHealingStep as internalStep
import org.wfanet.measurement.securecomputation.datawatcher.WatchedBlobs
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

@RunWith(JUnit4::class)
class VidLabelingHealingChronologyIntegrationTest {
  private val spannerDatabase =
    SpannerEmulatorDatabaseRule(spannerEmulator, Schemata.EDP_AGGREGATOR_CHANGELOG_PATH)
  private val internalServer = GrpcTestServerRule {
    InternalApiServices.build(spannerDatabase.databaseClient, EmptyCoroutineContext)
      .toList()
      .forEach { addService(it) }
  }
  private val modelLinesService =
    object : ModelLinesGrpcKt.ModelLinesCoroutineImplBase() {
      override suspend fun listModelLines(request: ListModelLinesRequest) = listModelLinesResponse {
        modelLines += ACTIVE_MODEL_LINE
      }
    }
  private val publicServer = GrpcTestServerRule {
    Services.build(internalServer.channel).toList().forEach { addService(it) }
    addService(modelLinesService)
  }

  @get:Rule
  val ruleChain: TestRule = chainRulesSequentially(spannerDatabase, internalServer, publicServer)

  private lateinit var uploadsStub:
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
  private lateinit var filesStub:
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
  private lateinit var modelLinesStub:
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
  private lateinit var rankIndexBlobsStub:
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
  private lateinit var impressionMetadataStub:
    ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
  private lateinit var leasesStub:
    DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
  private lateinit var operationsStub:
    UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub
  private lateinit var operationStore: GrpcHealingOperationStore
  private lateinit var correctionDetectionStub:
    RawImpressionUploadCorrectionCandidateServiceGrpcKt.RawImpressionUploadCorrectionCandidateServiceCoroutineStub
  private lateinit var dispatchSequencer: VidLabelingDispatchSequencer

  private val rawStorage = InMemoryStorageClient()
  private val blobMetadata = mutableMapOf<String, RawImpressionBlobMetadata>()
  private val eventDates = mutableMapOf<String, LocalDate>()
  private val outputBlobUris = mutableSetOf<String>()
  private val recoveryMetadataByDoneBlobUri = mutableMapOf<String, Map<String, String>>()
  private val recoveredSources = mutableListOf<String>()
  private var nextDoneGeneration = 900L
  private var nextDoneCreateTime = BASE_TIME.plusSeconds(100)

  @Before
  fun setUp() {
    val channel = publicServer.channel
    uploadsStub = RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(channel)
    filesStub =
      RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(channel)
    modelLinesStub =
      RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
        channel
      )
    rankIndexBlobsStub = RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(channel)
    impressionMetadataStub =
      ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub(channel)
    leasesStub =
      DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub(channel)
    operationsStub =
      UploadHealingOperationServiceGrpcKt.UploadHealingOperationServiceCoroutineStub(channel)
    operationStore =
      GrpcHealingOperationStore(
        operationsStub,
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )
    correctionDetectionStub =
      RawImpressionUploadCorrectionCandidateServiceGrpcKt
        .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(publicServer.channel)
    dispatchSequencer = mock()
    dispatchSequencer.stub {
      onBlocking { resolveShardInfo(any()) } doReturn
        VidLabelingDispatchSequencer.ResolvedShardInfo(
          modelBlobPath = "gs://models/model",
          memoizationEnabled = true,
        )
      onBlocking { dispatchNext() } doReturn
        VidLabelingDispatchSequencer.DispatchResult(dispatchedUpload = null, queuedUploads = 0)
    }
  }

  @Test
  fun `healing workflow recovers noncontiguous uploads in chronological order`() = runBlocking {
    val uploads = (1..5).map { createCompletedUpload(it) }
    val d1 = uploads[0]
    val d2 = uploads[1]
    val d3 = uploads[2]
    val d4 = uploads[3]
    val d5 = uploads[4]
    val retainedRawBlobs =
      uploads
        .flatMap { listOf(it.doneKey, it.rawFileKey) }
        .associateWith { blobKey -> checkNotNull(rawStorage.getBlob(blobKey)).read().flatten() }
    val requestedBlobDeletions = mutableListOf<String>()
    val evictUploader =
      EvictUploader(
        uploadsStub,
        modelLinesStub,
        rankIndexBlobsStub,
        filesStub,
        impressionMetadataStub,
        LABELED_OUTPUT_PREFIX,
        getBlobGeneration = { blobUri -> if (blobUri in outputBlobUris) 100L else null },
        deleteBlob = { blobUri, _ ->
          requestedBlobDeletions += blobUri
          check(blobUri.startsWith("$LABELED_OUTPUT_PREFIX/")) {
            "Eviction attempted to delete a blob outside the labeled-output prefix: $blobUri"
          }
          outputBlobUris.remove(blobUri)
        },
        readBlobDetails = { uri, _ ->
          blobDetails { blobUri = uri.removeSuffix(".metadata.binpb") }
        },
        listBlobGenerations = { prefix ->
          outputBlobUris.filter { it.startsWith(prefix) }.associateWith { 100L }
        },
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )
    val recoverUploader =
      RecoverUploader(
        uploadsStub,
        modelLinesStub,
        rankIndexBlobsStub,
        rewriteDoneBlob = ::rewriteDoneBlob,
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )

    val plan = evictUploader.planCorrection(listOf(d2.upload.name, d4.upload.name), Instant.EPOCH)

    assertThat(plan.cascade.map { it.uploadName })
      .containsExactly(d2.upload.name, d3.upload.name, d4.upload.name, d5.upload.name)
      .inOrder()
    val prepared = evictUploader.finalizeOutputManifests(plan)
    val operationName = "$DATA_PROVIDER/uploadHealingOperations/${prepared.evictionOperationId}"
    spannerDatabase.databaseClient.readWriteTransaction().run { txn ->
      txn.insertUploadHealingOperation(
        internalOperation {
          dataProviderResourceId = DATA_PROVIDER.substringAfterLast('/')
          uploadHealingOperationId = prepared.evictionOperationId
          state = InternalOperation.State.UPLOAD_HEALING_OPERATION_STATE_EVICTING
          planFormatVersion = 1
          outputManifestState =
            InternalOperation.OutputManifestState.UPLOAD_HEALING_OUTPUT_MANIFEST_STATE_FINALIZED

          reason = "invalid raw impressions"
          labeledImpressionsBlobPrefix = LABELED_OUTPUT_PREFIX
          steps +=
            prepared.cascade.mapIndexed { index, entry ->
              internalStep {
                uploadHealingStepId = index.toLong() + 1
                sequenceNumber = index.toLong()
                sourceRawImpressionUploadResourceId = entry.uploadName.substringAfterLast('/')
                rawImpressionUploadModelLineResourceId = entry.modelLineName.substringAfterLast('/')
                cmmsModelLine = entry.cmmsModelLine
                memoized = entry.memoized
                recoveryAction = InternalAction.forNumber(entry.recoveryAction.number)
                recoveryPredecessorRawImpressionUploadResourceId =
                  entry.recoveryPredecessorUploadName.substringAfterLast('/')
                recoveryTarget = true
                labeledOutputManifest = internalManifest {
                  blobs +=
                    entry.labeledOutputManifest.blobsList.map { value ->
                      InternalManifestKt.blobVersion {
                        blobUri = value.blobUri
                        if (value.hasGeneration()) generation = value.generation
                      }
                    }
                }
              }
            }
        },
        UUID.randomUUID().toString(),
      )
    }
    val evictionResult =
      evictUploader.evict(prepared, "invalid raw impressions") { entry ->
        val step =
          getOperation(operationName).stepsList.single {
            it.rawImpressionUploadModelLine == entry.modelLineName
          }
        operationStore.advanceUploadHealingStep(
          AdvanceUploadHealingStepCommand(
            step.name,
            step.etag,
            UploadHealingStepAction.CONFIRM_EVICTION,
            requestId = UUID.randomUUID().toString(),
          )
        )
      }
    val controller =
      VidLabelingHealingController(
        listOf(
          VidLabelingHealingController.DataProviderConfig(
            DATA_PROVIDER,
            LABELED_OUTPUT_PREFIX,
            Duration.ofDays(30),
          )
        ),
        RawImpressionUploadCorrectionCandidateServiceGrpcKt
          .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(publicServer.channel),
        CorrectionCandidateCleaner { _ -> },
        operationStore,
        uploadsStub,
        filesStub,
        modelLinesStub,
        rankIndexBlobsStub,
        plannerFactory = { error("unexpected planning") },
        evictionExecutorFactory = { evictUploader },
        manifestReader =
          CorrectionManifestReader { doneUri, _, _ ->
            val source = uploads.single { it.upload.doneBlobUri == doneUri }
            val metadata = blobMetadata.getValue(source.rawFileKey)
            listOf(
              RawImpressionUploadManifestClassifier.File(
                "$RAW_INPUT_PREFIX/${source.rawFileKey}",
                metadata.generation,
                date {
                  year = eventDates.getValue(source.rawFileKey).year
                  month = eventDates.getValue(source.rawFileKey).monthValue
                  day = eventDates.getValue(source.rawFileKey).dayOfMonth
                },
              )
            )
          },
        doneBlobReplayerFactory = {
          DoneBlobReplayer { request ->
            val source = uploads.single { it.upload.name == request.sourceRawImpressionUpload }
            registerCurrentDoneBlob(source)
            Unit
          }
        },
        recoveryExecutorFactory = { recoverUploader },
        clock = Clock.fixed(NOW, ZoneOffset.UTC),
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      )

    assertThat(evictionResult.deletedSnapshots).isEqualTo(4)
    assertThat(evictionResult.deletedImpressionMetadata).isEqualTo(4)
    assertThat(evictionResult.deletedOutputBlobs).isEqualTo(8)
    for (source in listOf(d2, d3, d4, d5)) {
      val failed = getModelLine(source.modelLine.name)
      assertThat(failed.state).isEqualTo(RawImpressionUploadModelLine.State.FAILED)
      assertThat(failed.failureReason)
        .isEqualTo(RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT)
      assertThat(getMetadata(source.metadata.name).state)
        .isEqualTo(ImpressionMetadata.State.DELETED)
      assertThat(listSnapshots(source.upload.name, showDeleted = true).single().hasDeleteTime())
        .isTrue()
      assertThat(outputBlobUris.intersect(source.outputBlobUris)).isEmpty()
    }
    assertThat(requestedBlobDeletions)
      .containsExactlyElementsIn(listOf(d2, d3, d4, d5).flatMap { it.outputBlobUris })
    for ((blobKey, contents) in retainedRawBlobs) {
      assertThat(checkNotNull(rawStorage.getBlob(blobKey)).read().flatten()).isEqualTo(contents)
    }

    beginCorrection(operationName, d2)
    val d2Replacement = completeReplacement(d2, registerCurrentDoneBlob(d2))
    assertThat(controller.run().failedDataProviders).isEqualTo(0)
    val afterD2 = getOperation(operationName)

    assertThat(afterD2.state).isEqualTo(UploadHealingOperation.State.RECOVERING)
    assertThat(recoveredSources).containsExactly(d3.upload.name)
    val d3RecoveryGeneration =
      afterD2.stepsList
        .single { it.sourceRawImpressionUpload == d3.upload.name }
        .recoveryDoneBlobGeneration
    val d3RevisionCount = listRevisions(d3.upload.doneBlobUri).size

    assertThat(controller.run().failedDataProviders).isEqualTo(0)
    val repeatedWhileD3Pending = getOperation(operationName)

    assertThat(repeatedWhileD3Pending.state).isEqualTo(UploadHealingOperation.State.RECOVERING)
    assertThat(recoveredSources).containsExactly(d3.upload.name)
    assertThat(blobMetadata.getValue(d3.doneKey).generation).isEqualTo(d3RecoveryGeneration)
    assertThat(listRevisions(d3.upload.doneBlobUri)).hasSize(d3RevisionCount)
    assertThat(
        repeatedWhileD3Pending.stepsList
          .single { it.sourceRawImpressionUpload == d3.upload.name }
          .recoveryDoneBlobGeneration
      )
      .isEqualTo(d3RecoveryGeneration)

    val d3Replacement = completeReplacement(d3, registerRecovery(d3))
    val d3Step =
      getOperation(operationName).stepsList.single {
        it.sourceRawImpressionUpload == d3.upload.name
      }
    operationStore.advanceUploadHealingStep(
      AdvanceUploadHealingStepCommand(
        d3Step.name,
        d3Step.etag,
        UploadHealingStepAction.CONFIRM_REPLACEMENT,
        replacementRawImpressionUpload = d3Replacement.upload.name,
        requestId = UUID.randomUUID().toString(),
      )
    )
    beginCorrection(operationName, d4)

    val d4Replacement = completeReplacement(d4, registerCurrentDoneBlob(d4))
    assertThat(controller.run().failedDataProviders).isEqualTo(0)
    assertThat(getOperation(operationName).state).isEqualTo(UploadHealingOperation.State.RECOVERING)
    assertThat(recoveredSources).containsExactly(d3.upload.name, d5.upload.name).inOrder()

    val d5Replacement = completeReplacement(d5, registerRecovery(d5))
    assertThat(controller.run().failedDataProviders).isEqualTo(0)
    val completed = getOperation(operationName)

    assertThat(completed.state).isEqualTo(UploadHealingOperation.State.COMPLETE)
    withSynchronizationLease { leaseName ->
      impressionMetadataStub.batchUndeleteImpressionMetadata(
        batchUndeleteImpressionMetadataRequest {
          parent = DATA_PROVIDER
          dataAvailabilitySyncLease = leaseName
          names += listOf(d2, d3, d4, d5).map { it.metadata.name }
        }
      )
    }
    assertThat(
        completed.stepsList.associate {
          it.sourceRawImpressionUpload to it.replacementRawImpressionUpload
        }
      )
      .containsExactly(
        d2.upload.name,
        d2Replacement.upload.name,
        d3.upload.name,
        d3Replacement.upload.name,
        d4.upload.name,
        d4Replacement.upload.name,
        d5.upload.name,
        d5Replacement.upload.name,
      )
    for (replacement in listOf(d2Replacement, d3Replacement, d4Replacement, d5Replacement)) {
      assertThat(replacement.upload.state).isEqualTo(RawImpressionUpload.State.COMPLETED)
      assertThat(replacement.modelLine.state)
        .isEqualTo(RawImpressionUploadModelLine.State.COMPLETED)
      assertThat(listSnapshots(replacement.upload.name)).hasSize(1)
    }
    for (source in listOf(d1, d2, d3, d4, d5)) {
      assertThat(getMetadata(source.metadata.name).state).isEqualTo(ImpressionMetadata.State.ACTIVE)
      assertThat(outputBlobUris).containsAtLeastElementsIn(source.outputBlobUris)
    }
    Unit
  }

  @Test
  fun `manifest mismatch before eviction reopens the plan after a newer correction`() =
    runBlocking {
      val source = createCompletedUpload(1)
      val candidates =
        RawImpressionUploadCorrectionCandidateServiceGrpcKt
          .RawImpressionUploadCorrectionCandidateServiceCoroutineStub(publicServer.channel)
      var deletedOutputs = 0
      var replayedCorrections = 0
      val evictUploader =
        EvictUploader(
          uploadsStub,
          modelLinesStub,
          rankIndexBlobsStub,
          filesStub,
          impressionMetadataStub,
          LABELED_OUTPUT_PREFIX,
          getBlobGeneration = { uri -> if (uri in outputBlobUris) 100L else null },
          deleteBlob = { _, _ ->
            deletedOutputs++
            true
          },
          readBlobDetails = { uri, _ ->
            blobDetails { blobUri = uri.removeSuffix(".metadata.binpb") }
          },
          listBlobGenerations = { prefix ->
            outputBlobUris.filter { it.startsWith(prefix) }.associateWith { 100L }
          },
          rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
        )
      fun controller() =
        VidLabelingHealingController(
          listOf(
            VidLabelingHealingController.DataProviderConfig(
              DATA_PROVIDER,
              LABELED_OUTPUT_PREFIX,
              Duration.ofDays(30),
            )
          ),
          candidates,
          CorrectionCandidateCleaner { _ -> },
          operationStore,
          uploadsStub,
          filesStub,
          modelLinesStub,
          rankIndexBlobsStub,
          plannerFactory = {
            RawImpressionUploadCorrectionPlanner(
              planCorrection = { owners, cutoff, operationId ->
                evictUploader.planCorrection(owners, cutoff, operationId)
              }
            )
          },
          evictionExecutorFactory = { evictUploader },
          manifestReader =
            CorrectionManifestReader { uri, generation, _ ->
              check(uri == source.upload.doneBlobUri)
              check(blobMetadata.getValue(source.doneKey).generation == generation)
              val metadata = blobMetadata.getValue(source.rawFileKey)
              listOf(
                RawImpressionUploadManifestClassifier.File(
                  "$RAW_INPUT_PREFIX/${source.rawFileKey}",
                  metadata.generation,
                  date {
                    year = BASE_EVENT_DATE.year
                    month = BASE_EVENT_DATE.monthValue
                    day = BASE_EVENT_DATE.dayOfMonth
                  },
                )
              )
            },
          doneBlobReplayerFactory = { DoneBlobReplayer { replayedCorrections++ } },
          recoveryExecutorFactory = { error("Recovery must wait for approval") },
          clock = Clock.fixed(NOW, ZoneOffset.UTC),
          rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
        )
      suspend fun candidateFor(upload: RawImpressionUpload) =
        candidates
          .listRawImpressionUploadCorrectionCandidates(
            listRawImpressionUploadCorrectionCandidatesRequest { parent = DATA_PROVIDER }
          )
          .rawImpressionUploadCorrectionCandidatesList
          .single { it.rawImpressionUpload == upload.name }
      suspend fun currentFence(operation: UploadHealingOperation) =
        uploadsStub.acquireRawImpressionUploadEvictionFence(
          acquireRawImpressionUploadEvictionFenceRequest {
            parent = DATA_PROVIDER
            evictionOperationId = operation.name.substringAfterLast('/')
            state = VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING
            requestId = UUID.randomUUID().toString()
          }
        )

      rawStorage.writeBlob(source.rawFileKey, ByteString.copyFromUtf8("approved correction"))
      blobMetadata[source.rawFileKey] =
        blobMetadata
          .getValue(source.rawFileKey)
          .copy(generation = 3_001L, createTime = nextDoneCreateTime.minusSeconds(1))
      rewriteDoneBlob(source.upload.doneBlobUri, source.upload.doneBlobGeneration, emptyMap())
      val approvedUpload = registerCurrentDoneBlob(source)
      val approvedCandidate = candidateFor(approvedUpload)
      assertThat(approvedUpload.state).isEqualTo(RawImpressionUpload.State.CORRECTION_REQUIRED)
      assertThat(controller().run().failedDataProviders).isEqualTo(0)
      val draft =
        operationsStub
          .listUploadHealingOperations(
            listUploadHealingOperationsRequest { parent = DATA_PROVIDER }
          )
          .uploadHealingOperationsList
          .single()
      val approved =
        operationsStub.approveUploadHealingOperation(
          approveUploadHealingOperationRequest {
            name = draft.name
            etag = draft.etag
            requestId = UUID.randomUUID().toString()
            candidateDecisions +=
              ApproveUploadHealingOperationRequestKt.candidateDecision {
                rawImpressionUploadCorrectionCandidate = approvedCandidate.name
                decision = RawImpressionUploadCorrectionCandidate.Decision.DECISION_APPLY_CANDIDATE
              }
          }
        )
      assertThat(approved.state).isEqualTo(UploadHealingOperation.State.DRAINING)
      val drainingFence = currentFence(approved)
      uploadsStub.advanceRawImpressionUploadEvictionFence(
        advanceRawImpressionUploadEvictionFenceRequest {
          parent = DATA_PROVIDER
          evictionOperationId = approved.name.substringAfterLast('/')
          etag = drainingFence.etag
          state = VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING
          requestId = UUID.randomUUID().toString()
        }
      )
      rawStorage.writeBlob(source.rawFileKey, ByteString.copyFromUtf8("new unfinalized correction"))
      blobMetadata[source.rawFileKey] =
        blobMetadata
          .getValue(source.rawFileKey)
          .copy(generation = 3_002L, createTime = nextDoneCreateTime)
      assertThat(controller().run().failedDataProviders).isEqualTo(0)
      val attention = getOperation(approved.name)
      assertThat(attention.state).isEqualTo(UploadHealingOperation.State.NEEDS_ATTENTION)
      assertThat(attention.resumeState).isEqualTo(UploadHealingOperation.State.DRAINING)
      assertThat(currentFence(attention).state)
        .isEqualTo(VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_EVICTING)
      assertThat(deletedOutputs).isEqualTo(0)
      assertThat(replayedCorrections).isEqualTo(0)
      assertThat(getModelLine(source.modelLine.name).state)
        .isEqualTo(RawImpressionUploadModelLine.State.COMPLETED)
      assertThat(getMetadata(source.metadata.name).state).isEqualTo(ImpressionMetadata.State.ACTIVE)
      assertThat(listSnapshots(source.upload.name, showDeleted = true).single().hasDeleteTime())
        .isFalse()

      rewriteDoneBlob(
        source.upload.doneBlobUri,
        blobMetadata.getValue(source.doneKey).generation,
        emptyMap(),
      )
      val newerUpload = registerCurrentDoneBlob(source)
      val newerCandidate = candidateFor(newerUpload)
      assertThat(newerCandidate.state)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.State.PENDING)
      val superseded =
        candidates.getRawImpressionUploadCorrectionCandidate(
          getRawImpressionUploadCorrectionCandidateRequest { name = approvedCandidate.name }
        )
      assertThat(superseded.state)
        .isEqualTo(RawImpressionUploadCorrectionCandidate.State.SUPERSEDED)
      assertThat(superseded.supersedingRawImpressionUploadCorrectionCandidate)
        .isEqualTo(newerCandidate.name)
      assertThat(newerUpload.processingDeferred).isTrue()
      assertThat(
          modelLinesStub
            .listRawImpressionUploadModelLines(
              listRawImpressionUploadModelLinesRequest { parent = newerUpload.name }
            )
            .rawImpressionUploadModelLinesList
        )
        .isEmpty()

      assertThat(controller().run().failedDataProviders).isEqualTo(0)
      val reopened = getOperation(approved.name)
      assertThat(reopened.state).isEqualTo(UploadHealingOperation.State.APPROVAL_REQUIRED)
      assertThat(currentFence(reopened).state)
        .isEqualTo(VidLabelingEvictionFenceState.VID_LABELING_EVICTION_FENCE_STATE_APPROVAL_PENDING)
      assertThat(controller().run().failedDataProviders).isEqualTo(0)
      val replanned = getOperation(approved.name)
      assertThat(replanned.rawImpressionUploadCorrectionCandidatesList)
        .containsExactly(newerCandidate.name)
      assertThat(replanned.state).isEqualTo(UploadHealingOperation.State.APPROVAL_REQUIRED)
      assertThat(deletedOutputs).isEqualTo(0)
      assertThat(replayedCorrections).isEqualTo(0)
    }

  private suspend fun createCompletedUpload(index: Int): UploadFixture {
    val doneKey = "day-$index/done"
    val doneBlobUri = "$RAW_INPUT_PREFIX/$doneKey"
    val fileKey = "day-$index/raw-impressions.parquet"
    val fileBlobUri = "$RAW_INPUT_PREFIX/$fileKey"
    val eventDate = BASE_EVENT_DATE.plusDays(index.toLong() - 1L)
    val doneCreateTime = BASE_TIME.plusSeconds(index.toLong())
    rawStorage.writeBlob(doneKey, ByteString.copyFromUtf8("done-$index"))
    rawStorage.writeBlob(fileKey, ByteString.copyFromUtf8("raw-$index"))
    blobMetadata[doneKey] =
      RawImpressionBlobMetadata(
        generation = 1_000L + index,
        sizeBytes = 0L,
        createTime = doneCreateTime,
      )
    blobMetadata[fileKey] =
      RawImpressionBlobMetadata(
        generation = 2_000L + index,
        sizeBytes = 100L,
        createTime = doneCreateTime.minusSeconds(1),
      )
    eventDates[fileKey] = eventDate
    val upload =
      uploadsStub.createRawImpressionUpload(
        createRawImpressionUploadRequest {
          parent = DATA_PROVIDER
          rawImpressionUpload = rawImpressionUpload {
            this.doneBlobUri = doneBlobUri
            doneBlobGeneration = blobMetadata.getValue(doneKey).generation
            doneBlobCreateTime = doneCreateTime.toProtoTime()
          }
          requestId = UUID.randomUUID().toString()
        }
      )
    filesStub.createRawImpressionUploadFile(
      createRawImpressionUploadFileRequest {
        parent = upload.name
        rawImpressionUploadFile = rawImpressionUploadFile {
          blobUri = fileBlobUri
          blobGeneration = blobMetadata.getValue(fileKey).generation
          sizeBytes = 100L
          this.eventDate = date {
            year = eventDate.year
            month = eventDate.monthValue
            day = eventDate.dayOfMonth
          }
        }
        requestId = UUID.randomUUID().toString()
      }
    )
    val modelLine =
      modelLinesStub.createRawImpressionUploadModelLine(
        createRawImpressionUploadModelLineRequest {
          parent = upload.name
          rawImpressionUploadModelLine = rawImpressionUploadModelLine { cmmsModelLine = MODEL_LINE }
          requestId = UUID.randomUUID().toString()
        }
      )
    uploadsStub.markRawImpressionUploadRegistrationComplete(
      markRawImpressionUploadRegistrationCompleteRequest {
        name = upload.name
        etag = upload.etag
        requestId = UUID.randomUUID().toString()
      }
    )
    val completedModelLine = completeModelLine(modelLine, upload.name)
    val completedUpload =
      uploadsStub.getRawImpressionUpload(getRawImpressionUploadRequest { name = upload.name })
    val outputUri =
      LabeledImpressionsBlobKeys.forInputUri(
        LABELED_OUTPUT_PREFIX,
        fileBlobUri,
        MODEL_LINE,
        eventDate,
      )
    val outputBlobUris = setOf(outputUri, outputUri + METADATA_SUFFIX)
    this.outputBlobUris += outputBlobUris
    val metadata = withSynchronizationLease { leaseName ->
      impressionMetadataStub.createImpressionMetadata(
        createImpressionMetadataRequest {
          parent = DATA_PROVIDER
          dataAvailabilitySyncLease = leaseName
          impressionMetadata = impressionMetadata {
            blobUri = outputUri + METADATA_SUFFIX
            blobTypeUrl = "type.googleapis.com/wfa.measurement.LabeledImpressionsMetadata"
            eventGroupReferenceId = "event-group-$index"
            this.modelLine = MODEL_LINE
            interval = interval {
              startTime = BASE_TIME.plusSeconds(index.toLong()).toProtoTime()
              endTime = BASE_TIME.plusSeconds(index.toLong() + 1L).toProtoTime()
            }
          }
          requestId = UUID.randomUUID().toString()
        }
      )
    }
    return UploadFixture(
      upload = completedUpload,
      modelLine = completedModelLine,
      metadata = metadata,
      doneKey = doneKey,
      rawFileKey = fileKey,
      outputBlobUris = outputBlobUris,
    )
  }

  private suspend fun getOperation(name: String): UploadHealingOperation =
    VidLabelingMetadataReader.getHealingOperationWithSteps(operationsStub, name)

  private suspend fun beginCorrection(operationName: String, source: UploadFixture) {
    val generation =
      rewriteDoneBlob(source.upload.doneBlobUri, source.upload.doneBlobGeneration, emptyMap())
    var operation = getOperation(operationName)
    if (operation.state != UploadHealingOperation.State.REPLAYING) {
      operation =
        operationStore.advanceUploadHealingOperation(
          AdvanceUploadHealingOperationCommand(
            operation.name,
            operation.etag,
            UploadHealingOperation.State.REPLAYING,
            UUID.randomUUID().toString(),
          )
        )
    }
    val step = operation.stepsList.single { it.sourceRawImpressionUpload == source.upload.name }
    operationStore.advanceUploadHealingStep(
      AdvanceUploadHealingStepCommand(
        step.name,
        step.etag,
        UploadHealingStepAction.RECORD_RECOVERY,
        recoveryDoneBlobGeneration = generation,
        requestId = UUID.randomUUID().toString(),
      )
    )
  }

  private suspend fun registerRecovery(source: UploadFixture): RawImpressionUpload {
    assertThat(recoveryMetadataByDoneBlobUri).containsKey(source.upload.doneBlobUri)
    return registerCurrentDoneBlob(source)
  }

  private suspend fun registerCurrentDoneBlob(source: UploadFixture): RawImpressionUpload {
    val recoveryMetadata = recoveryMetadataByDoneBlobUri[source.upload.doneBlobUri].orEmpty()
    val overrideModelLines =
      recoveryMetadata[WatchedBlobs.OVERRIDE_MODEL_LINES_KEY]
        ?.split(',')
        ?.filter { it.isNotEmpty() }
        .orEmpty()
    val dispatcher =
      VidLabelingDispatcher(
        storageClient = rawStorage,
        rawImpressionUploadStub = uploadsStub,
        rawImpressionUploadFilesStub = filesStub,
        correctionDetectionStub = correctionDetectionStub,
        rawImpressionUploadModelLineStub = modelLinesStub,
        rankIndexBlobStub = rankIndexBlobsStub,
        modelLinesStub = ModelLinesGrpcKt.ModelLinesCoroutineStub(publicServer.channel),
        dispatchSequencer = dispatchSequencer,
        dataProviderName = DATA_PROVIDER,
        modelSuiteName = MODEL_SUITE,
        overrideModelLines = overrideModelLines,
        recoverySourceUpload = recoveryMetadata[WatchedBlobs.RECOVERY_SOURCE_UPLOAD_KEY],
        recoveryOperationId = recoveryMetadata[WatchedBlobs.EVICTION_OPERATION_ID_KEY],
        modelLineConfigs =
          mapOf(MODEL_LINE to VidLabelerParams.ModelLineConfig.getDefaultInstance()),
        readEventDate = { generationMatchedBlobUri ->
          val fileKey =
            generationMatchedBlobUri.substringAfter("/.wfa-generation-match/").substringAfter('/')
          eventDates.getValue(fileKey)
        },
        readBlobMetadata = { blobMetadata.getValue(it) },
        rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
        getHealingOperation = { name -> getOperation(name) },
        clock = Clock.fixed(NOW, ZoneOffset.UTC),
      )
    val generation = blobMetadata.getValue(source.doneKey).generation
    dispatcher.upload(source.upload.doneBlobUri, generation)
    return listRevisions(source.upload.doneBlobUri).single {
      it.doneBlobGeneration == generation && it.name != source.upload.name
    }
  }

  private suspend fun completeReplacement(
    source: UploadFixture,
    replacement: RawImpressionUpload,
  ): ReplacementFixture {
    val createdModelLine =
      modelLinesStub
        .listRawImpressionUploadModelLines(
          listRawImpressionUploadModelLinesRequest { parent = replacement.name }
        )
        .rawImpressionUploadModelLinesList
        .single()
    val completedModelLine = completeModelLine(createdModelLine, replacement.name)
    outputBlobUris += source.outputBlobUris
    val completedUpload =
      uploadsStub.getRawImpressionUpload(getRawImpressionUploadRequest { name = replacement.name })
    return ReplacementFixture(completedUpload, completedModelLine)
  }

  private suspend fun <T> withSynchronizationLease(block: suspend (String) -> T): T {
    val lease =
      leasesStub.acquireDataAvailabilitySyncLease(
        acquireDataAvailabilitySyncLeaseRequest {
          name = "$DATA_PROVIDER/dataAvailabilitySyncLeases/${UUID.randomUUID()}"
          requestId = UUID.randomUUID().toString()
        }
      )
    return try {
      block(lease.name)
    } finally {
      leasesStub.releaseDataAvailabilitySyncLease(
        releaseDataAvailabilitySyncLeaseRequest {
          name = lease.name
          etag = lease.etag
          requestId = UUID.randomUUID().toString()
        }
      )
    }
  }

  private suspend fun completeModelLine(
    created: RawImpressionUploadModelLine,
    uploadName: String,
  ): RawImpressionUploadModelLine {
    val poolAssigning =
      modelLinesStub.markRawImpressionUploadModelLinePoolAssigning(
        markRawImpressionUploadModelLinePoolAssigningRequest {
          name = created.name
          etag = created.etag
          requestId = UUID.randomUUID().toString()
        }
      )
    val ranking =
      modelLinesStub.markRawImpressionUploadModelLineRanking(
        markRawImpressionUploadModelLineRankingRequest {
          name = poolAssigning.name
          etag = poolAssigning.etag
          requestId = UUID.randomUUID().toString()
        }
      )
    createSnapshot(uploadName)
    val labeling =
      modelLinesStub.markRawImpressionUploadModelLineLabeling(
        markRawImpressionUploadModelLineLabelingRequest {
          name = ranking.name
          etag = ranking.etag
          requestId = UUID.randomUUID().toString()
        }
      )
    return modelLinesStub.markRawImpressionUploadModelLineCompleted(
      markRawImpressionUploadModelLineCompletedRequest {
        name = labeling.name
        etag = labeling.etag
        requestId = UUID.randomUUID().toString()
      }
    )
  }

  private suspend fun createSnapshot(uploadName: String): RankIndexBlob {
    val attempt =
      rankIndexBlobsStub.createRankIndexPublicationAttempt(
        createRankIndexPublicationAttemptRequest {
          parent = uploadName
          requestId = UUID.randomUUID().toString()
          rankIndexPublicationAttempt = rankIndexPublicationAttempt {
            cmmsModelLine = MODEL_LINE
            poolOffset = 0L
            storageRoot = "gs://rank-index"
          }
        }
      )
    rankIndexBlobsStub.admitRankIndexPublicationAttempt(
      admitRankIndexPublicationAttemptRequest {
        name = attempt.name
        requestId = UUID.randomUUID().toString()
      }
    )
    val snapshot = rankIndexBlob {
      blobType = RankIndexBlob.BlobType.SNAPSHOT
      cmmsModelLine = MODEL_LINE
      poolOffset = 0L
      blobUri = attempt.snapshotUri.removePrefix("gs://rank-index/")
      blobChecksum = ByteString.copyFromUtf8("checksum")
      encryptedDek = encryptedDek {
        kekUri = "kms://kek"
        ciphertext = ByteString.copyFromUtf8("ciphertext")
      }
      maxEventDate = date {
        year = BASE_EVENT_DATE.year
        month = BASE_EVENT_DATE.monthValue
        day = BASE_EVENT_DATE.dayOfMonth
      }
    }
    return rankIndexBlobsStub
      .batchCreateRankIndexBlobs(
        batchCreateRankIndexBlobsRequest {
          parent = uploadName
          publicationAttempt = attempt.name
          requests += createRankIndexBlobRequest {
            requestId = UUID.randomUUID().toString()
            rankIndexBlob = snapshot
          }
          requests += createRankIndexBlobRequest {
            requestId = UUID.randomUUID().toString()
            rankIndexBlob =
              snapshot.copy {
                blobType = RankIndexBlob.BlobType.DAY_ONLY
                blobUri = attempt.dayOnlyUri.removePrefix("gs://rank-index/")
              }
          }
        }
      )
      .rankIndexBlobsList
      .single { it.blobType == RankIndexBlob.BlobType.SNAPSHOT }
  }

  private suspend fun rewriteDoneBlob(
    doneBlobUri: String,
    expectedGeneration: Long,
    metadata: Map<String, String>,
  ): Long {
    val doneKey = doneBlobUri.removePrefix("$RAW_INPUT_PREFIX/")
    val current = blobMetadata.getValue(doneKey)
    check(current.generation == expectedGeneration)
    val newGeneration = nextDoneGeneration--
    rawStorage.writeBlob(doneKey, ByteString.copyFromUtf8("done-$newGeneration"))
    blobMetadata[doneKey] =
      RawImpressionBlobMetadata(
        generation = newGeneration,
        sizeBytes = 0L,
        createTime = nextDoneCreateTime,
      )
    nextDoneCreateTime = nextDoneCreateTime.plusSeconds(1)
    recoveryMetadataByDoneBlobUri[doneBlobUri] = metadata
    metadata[WatchedBlobs.RECOVERY_SOURCE_UPLOAD_KEY]?.let { recoveredSources += it }
    return newGeneration
  }

  private suspend fun listRevisions(doneBlobUri: String): List<RawImpressionUpload> {
    return uploadsStub
      .listRawImpressionUploads(
        listRawImpressionUploadsRequest {
          parent = DATA_PROVIDER
          filter = ListRawImpressionUploadsRequestKt.filter { this.doneBlobUri = doneBlobUri }
        }
      )
      .rawImpressionUploadsList
  }

  private suspend fun getModelLine(name: String): RawImpressionUploadModelLine =
    modelLinesStub.getRawImpressionUploadModelLine(
      getRawImpressionUploadModelLineRequest { this.name = name }
    )

  private suspend fun getMetadata(name: String): ImpressionMetadata =
    impressionMetadataStub.getImpressionMetadata(getImpressionMetadataRequest { this.name = name })

  private suspend fun listSnapshots(
    uploadName: String,
    showDeleted: Boolean = false,
  ): List<RankIndexBlob> =
    rankIndexBlobsStub
      .listRankIndexBlobs(
        listRankIndexBlobsRequest {
          parent = uploadName
          this.showDeleted = showDeleted
          filter =
            ListRankIndexBlobsRequestKt.filter {
              blobType = RankIndexBlob.BlobType.SNAPSHOT
              cmmsModelLine = MODEL_LINE
            }
        }
      )
      .rankIndexBlobsList

  private data class UploadFixture(
    val upload: RawImpressionUpload,
    val modelLine: RawImpressionUploadModelLine,
    val metadata: ImpressionMetadata,
    val doneKey: String,
    val rawFileKey: String,
    val outputBlobUris: Set<String>,
  )

  private data class ReplacementFixture(
    val upload: RawImpressionUpload,
    val modelLine: RawImpressionUploadModelLine,
  )

  companion object {
    @get:ClassRule @JvmStatic val spannerEmulator = SpannerEmulatorRule()

    private const val DATA_PROVIDER = "dataProviders/dp"
    private const val MODEL_SUITE = "modelProviders/mp/modelSuites/ms"
    private const val MODEL_LINE = "$MODEL_SUITE/modelLines/ml"
    private const val RAW_INPUT_PREFIX = "gs://input"
    private const val LABELED_OUTPUT_PREFIX = "gs://output/vid"
    private const val METADATA_SUFFIX = ".metadata.binpb"
    private val NOW = Instant.parse("2026-01-10T00:00:00Z")
    private val BASE_TIME = Instant.parse("2026-01-01T00:00:00Z")
    private val BASE_EVENT_DATE = LocalDate.parse("2026-01-01")
    private val ACTIVE_MODEL_LINE: ModelLine = modelLine {
      name = MODEL_LINE
      type = ModelLine.Type.PROD
      activeStartTime = NOW.minusSeconds(86_400L).toProtoTime()
      activeEndTime = NOW.plusSeconds(86_400L).toProtoTime()
    }
  }
}
