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

package org.wfanet.measurement.edpaggregator.vidrankbuilder

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.Aead
import com.google.crypto.tink.KeyTemplates
import com.google.crypto.tink.KeysetHandle
import com.google.crypto.tink.KmsClient
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.aead.AeadConfig
import com.google.protobuf.Any
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp
import com.google.type.date
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.wfanet.measurement.common.crypto.tink.testing.FakeKmsClient
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.edpaggregator.rawimpressions.SubpoolFingerprintsStore
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.BatchCreateVidLabelingJobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ScalarColumn
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelerParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.VidRankBuilderParams
import org.wfanet.measurement.edpaggregator.v1alpha.VidRankBuilderParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateVidLabelingJobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.encryptedDek
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.markRankerJobSucceededResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexPublicationAttempt
import org.wfanet.measurement.edpaggregator.v1alpha.rankerJob
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.vidRankBuilderParams
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem.WorkItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.workItem
import org.wfanet.measurement.storage.BlobChangedException
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.StorageClient
import org.wfanet.measurement.storage.testing.InMemoryStorageClient

private const val DATA_PROVIDER = "dataProviders/dp"
private const val UPLOAD = "dataProviders/dp/rawImpressionUploads/up1"
private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml1"
private const val RANKER_JOB = "dataProviders/dp/rawImpressionUploads/up1/rankerJobs/rj7"
private const val PARENT_NAME =
  "dataProviders/dp/rawImpressionUploads/up1/rawImpressionUploadModelLines/rl1"
private const val QUEUE = "queues/vid-labeler"
private const val POPULATION_SPEC_BLOB_URI = "gs://configs/population-spec.textproto"

/**
 * Unit tests for [VidRankBuilderApp.runWork] — the Phase-1 TEE adapter that unpacks
 * [VidRankBuilderParams], validates them, resolves the per-WorkItem dependencies, and delegates to
 * [VidRankBuilder].
 *
 * Ranking itself is exercised by `VidRankBuilderTest`/`SubpoolRankerTest`; here
 * `subpool_map_blob_uris` is left empty so `runWork` skips ranking and we can focus on (1) param
 * validation and (2) the `max_file_batch_size_bytes` resolution + memoized-`VidLabelerParams`
 * template assembly that this class owns.
 */
@RunWith(JUnit4::class)
class VidRankBuilderAppTest {

  private fun rankerJobsMock(isLastJob: Boolean = true): RankerJobServiceCoroutineStub = mock {
    onBlocking { getRankerJob(any(), any()) } doReturn
      rankerJob {
        name = RANKER_JOB
        state = RankerJob.State.CREATED
        etag = "etag-1"
      }
    onBlocking { markRankerJobSucceeded(any(), any()) } doReturn
      markRankerJobSucceededResponse {
        rankerJob = rankerJob { name = RANKER_JOB }
        this.isLastJob = isLastJob
      }
  }

  private fun modelLinesMock(): RawImpressionUploadModelLineServiceCoroutineStub = mock {
    onBlocking { listRawImpressionUploadModelLines(any(), any()) } doReturn
      listRawImpressionUploadModelLinesResponse {
        rawImpressionUploadModelLines += rawImpressionUploadModelLine {
          name = PARENT_NAME
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.RANKING
        }
      }
    onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doReturn
      rawImpressionUploadModelLine { name = PARENT_NAME }
  }

  private fun vidLabelingJobsMock(): VidLabelingJobServiceCoroutineStub = mock {
    onBlocking { batchCreateVidLabelingJobs(any(), any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<BatchCreateVidLabelingJobsRequest>(0)
        batchCreateVidLabelingJobsResponse {
          request.requestsList.forEachIndexed { i, createRequest ->
            vidLabelingJobs +=
              createRequest.vidLabelingJob.copy { name = "${request.parent}/vidLabelingJobs/job$i" }
          }
        }
      }
  }

  /** Three 100-byte files, mirroring `VidRankBuilderTest`. */
  private fun filesMock(): RawImpressionUploadFileServiceCoroutineStub = mock {
    onBlocking { listRawImpressionUploadFiles(any(), any()) } doReturn
      listRawImpressionUploadFilesResponse {
        rawImpressionUploadFiles += rawImpressionUploadFile {
          name = "$UPLOAD/files/0"
          sizeBytes = 100
        }
        rawImpressionUploadFiles += rawImpressionUploadFile {
          name = "$UPLOAD/files/1"
          sizeBytes = 100
        }
        rawImpressionUploadFiles += rawImpressionUploadFile {
          name = "$UPLOAD/files/2"
          sizeBytes = 100
        }
      }
  }

  private fun recordingWorkItems(into: MutableList<CreateWorkItemRequest>): WorkItemsCoroutineStub =
    mock {
      onBlocking { createWorkItem(any(), any()) } doAnswer
        {
          into.add(it.getArgument(0))
          workItem {}
        }
    }

  private fun publishedParams(request: CreateWorkItemRequest): VidLabelerParams =
    request.workItem.workItemParams
      .unpack(WorkItemParams::class.java)
      .appParams
      .unpack(VidLabelerParams::class.java)

  /** Records every `BatchCreateVidLabelingJobs` request into [into], otherwise like the mock. */
  private fun recordingVidLabelingJobs(
    into: MutableList<BatchCreateVidLabelingJobsRequest>
  ): VidLabelingJobServiceCoroutineStub = mock {
    onBlocking { batchCreateVidLabelingJobs(any(), any()) } doAnswer
      { invocation ->
        val request = invocation.getArgument<BatchCreateVidLabelingJobsRequest>(0)
        into.add(request)
        batchCreateVidLabelingJobsResponse {
          request.requestsList.forEachIndexed { i, createRequest ->
            vidLabelingJobs +=
              createRequest.vidLabelingJob.copy { name = "${request.parent}/vidLabelingJobs/job$i" }
          }
        }
      }
  }

  /** The `raw_impression_upload_files` of every `VidLabelingJob` created across [requests]. */
  private fun createdFileBatches(
    requests: List<BatchCreateVidLabelingJobsRequest>
  ): List<List<String>> =
    requests.flatMap { request ->
      request.requestsList.map { it.vidLabelingJob.rawImpressionUploadFilesList }
    }

  private fun storageParams(prefix: String) =
    VidRankBuilderParamsKt.storageParams {
      gcsProjectId = "test-project"
      blobPrefix = "gs://test-bucket/$prefix"
    }

  /** A fully-populated, valid [VidRankBuilderParams] with no subpools (so ranking is skipped). */
  private fun validParams(): VidRankBuilderParams = vidRankBuilderParams {
    dataProvider = DATA_PROVIDER
    encryptedSubpoolMapsDek = encryptedDek { kekUri = "kek-uri" }
    subpoolMapStorageParams = storageParams("subpool-map")
    vidRankMapStorageParams = storageParams("vid-rank-map")
    rawImpressionStorageParams = storageParams("raw-impressions")
    vidLabeledImpressionsStorageParams = storageParams("vid-labeled")
    rawImpressionUpload = UPLOAD
    modelLine = MODEL_LINE
    modelBlobPath = "model/blob"
    modelStorageParams = storageParams("model")
    rankerJob = RANKER_JOB
    totalShards = 1
    labelerInputFieldMapping +=
      LabelerInputFieldMapping.newBuilder()
        .setFieldPath("event_id.id")
        .setScalar(ScalarColumn.newBuilder().setColumn("raw_event_id"))
        .build()
    eventTemplateFieldMapping.put("banner_ad.viewable", "raw_viewable")
    populationSpecBlobUri = POPULATION_SPEC_BLOB_URI
    eventTemplateVersion = 1
    maxFileBatchSizeBytes = 1_000_000_000
    activeStartTime = timestamp { seconds = 1000 }
    activeEndTime = timestamp { seconds = 2000 }
    // subpool_map_blob_uris intentionally empty -> runWork skips ranking.
  }

  private fun buildMessage(params: VidRankBuilderParams): Any =
    workItemParams { appParams = params.pack() }.pack()

  private fun createApp(
    kmsClients: Map<String, KmsClient> = mapOf(DATA_PROVIDER to mock<KmsClient>()),
    retentionDays: Map<String, Int> = mapOf(DATA_PROVIDER to 30),
    rankerJobsStub: RankerJobServiceCoroutineStub = rankerJobsMock(),
    modelLinesStub: RawImpressionUploadModelLineServiceCoroutineStub = modelLinesMock(),
    vidLabelingJobsStub: VidLabelingJobServiceCoroutineStub = vidLabelingJobsMock(),
    filesStub: RawImpressionUploadFileServiceCoroutineStub = filesMock(),
    workItemsStub: WorkItemsCoroutineStub = mock(),
    rankIndexBlobsStub: RankIndexBlobServiceCoroutineStub = mock(),
    subpoolStorage: ConditionalOperationStorageClient = mock(),
    rankStorage: ConditionalOperationStorageClient = mock(),
  ): VidRankBuilderApp =
    VidRankBuilderApp(
      subscriptionId = "test-subscription",
      queueSubscriber = mock<QueueSubscriber>(),
      parser = WorkItem.parser(),
      workItemsClient = workItemsStub,
      workItemAttemptsClient = mock<WorkItemAttemptsCoroutineStub>(),
      kmsClients = kmsClients,
      retentionDaysByDataProvider = retentionDays,
      rankerJobsStub = rankerJobsStub,
      rankIndexBlobsStub = rankIndexBlobsStub,
      rawImpressionUploadModelLinesStub = modelLinesStub,
      vidLabelingJobsStub = vidLabelingJobsStub,
      rawImpressionUploadsStub =
        mock<RawImpressionUploadServiceCoroutineStub> {
          onBlocking { getRawImpressionUpload(any(), any()) } doReturn
            rawImpressionUpload { registrationComplete = true }
        },
      rawImpressionUploadFilesStub = filesStub,
      vidLabelerQueue = QUEUE,
      rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
      buildSubpoolMapStorageClient = { subpoolStorage },
      buildVidRankMapStorageClient = { rankStorage },
    )

  @Test
  fun `runWork returns for a completed rank storage loser and throws for unfinished work`() =
    runBlocking<Unit> {
      AeadConfig.register()
      val kekUri = FakeKmsClient.KEY_URI_PREFIX + "rank-app"
      val kms =
        FakeKmsClient().apply {
          setAead(
            kekUri,
            KeysetHandle.generateNew(KeyTemplates.get("AES128_GCM"))
              .getPrimitive(RegistryConfiguration.get(), Aead::class.java),
          )
        }
      val input = InMemoryStorageClient()
      val store = SubpoolFingerprintsStore(input, kms)
      val dek = store.generateDek(kekUri)
      store.writeBlob("input", dek, 7L, flowOf(ByteString.copyFrom(ByteArray(12) { 1 })))
      val baseParams = validParams()
      val rankStorageRoot = baseParams.vidRankMapStorageParams.blobPrefix
      val attempt = rankIndexPublicationAttempt {
        name = "${baseParams.rawImpressionUpload}/rankIndexPublicationAttempts/test-attempt"
        snapshotUri = "$rankStorageRoot/snapshot/test-attempt"
        dayOnlyUri = "$rankStorageRoot/dayOnly/test-attempt"
      }
      val blobs =
        mock<RankIndexBlobServiceCoroutineStub> {
          onBlocking { listRankIndexBlobs(any(), any()) } doReturn listRankIndexBlobsResponse {}
          onBlocking { createRankIndexPublicationAttempt(any(), any()) } doReturn attempt
          onBlocking { admitRankIndexPublicationAttempt(any(), any()) } doReturn attempt
        }
      for (completed in listOf(true, false)) {
        var reads = 0
        val jobs =
          mock<RankerJobServiceCoroutineStub> {
            onBlocking { getRankerJob(any(), any()) } doAnswer
              {
                rankerJob {
                  name = RANKER_JOB
                  etag = "etag"
                  state =
                    if (reads++ == 0 || !completed) RankerJob.State.CREATED
                    else RankerJob.State.SUCCEEDED
                }
              }
          }
        var parentReads = 0
        val lines =
          mock<RawImpressionUploadModelLineServiceCoroutineStub> {
            onBlocking { listRawImpressionUploadModelLines(any(), any()) } doAnswer
              {
                listRawImpressionUploadModelLinesResponse {
                  rawImpressionUploadModelLines += rawImpressionUploadModelLine {
                    name = PARENT_NAME
                    cmmsModelLine = MODEL_LINE
                    state =
                      if (parentReads++ == 0) RawImpressionUploadModelLine.State.RANKING
                      else RawImpressionUploadModelLine.State.LABELING
                  }
                }
              }
            // The same RankerJob already owns the handoff, and Phase 2 has since completed.
            onBlocking { markRawImpressionUploadModelLineLabeling(any(), any()) } doReturn
              rawImpressionUploadModelLine {
                name = PARENT_NAME
                cmmsModelLine = MODEL_LINE
                state = RawImpressionUploadModelLine.State.COMPLETED
              }
          }
        var writes = 0
        val output =
          object : ConditionalOperationStorageClient by InMemoryStorageClient() {
            override suspend fun writeBlobIfNotFound(
              blobKey: String,
              content: Flow<ByteString>,
            ): StorageClient.Blob {
              writes++
              throw BlobChangedException("concurrent rank output")
            }
          }
        val app =
          createApp(
            kmsClients = mapOf(DATA_PROVIDER to kms),
            rankerJobsStub = jobs,
            modelLinesStub = lines,
            rankIndexBlobsStub = blobs,
            subpoolStorage = input,
            rankStorage = output,
          )
        val params =
          baseParams.copy {
            encryptedSubpoolMapsDek = dek
            maxEventDate = date {
              year = 2026
              month = 11
              day = 19
            }
            subpoolMapBlobUris[7L] = "input"
            subpoolRankedSizes[7L] = 100
          }
        if (completed) app.runWork(buildMessage(params))
        else assertFailsWith<BlobChangedException> { app.runWork(buildMessage(params)) }
        assertThat(writes).isEqualTo(1)
        assertThat(reads).isEqualTo(2)
        verifyBlocking(jobs, never()) { markRankerJobSucceeded(any(), any()) }
        verifyBlocking(lines, times(if (completed) 1 else 0)) {
          markRawImpressionUploadModelLineLabeling(any(), any())
        }
      }
    }

  @Test
  fun `runWork rejects empty data_provider`() = runBlocking {
    val params = validParams().toBuilder().setDataProvider("").build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork rejects missing subpool_map_storage_params`() = runBlocking {
    val params = validParams().toBuilder().clearSubpoolMapStorageParams().build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork rejects missing vid_rank_map_storage_params`() = runBlocking {
    val params = validParams().toBuilder().clearVidRankMapStorageParams().build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork rejects missing encrypted_subpool_maps_dek`() = runBlocking {
    val params = validParams().toBuilder().clearEncryptedSubpoolMapsDek().build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork rejects non-positive total_shards`() = runBlocking {
    val params = validParams().toBuilder().setTotalShards(0).build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork fails when no KMS client is configured for the data provider`() = runBlocking {
    assertFailsWith<IllegalArgumentException> {
      createApp(kmsClients = emptyMap()).runWork(buildMessage(validParams()))
    }
    Unit
  }

  @Test
  fun `runWork fails when no retention is configured for the data provider`() = runBlocking {
    assertFailsWith<IllegalArgumentException> {
      createApp(retentionDays = emptyMap()).runWork(buildMessage(validParams()))
    }
    Unit
  }

  @Test
  fun `runWork fails when retention_days is not positive for the data provider`() = runBlocking {
    // The runner leaves retention_days unvalidated (the shared config also lists non-memoized EDPs
    // that leave it 0); a memoized RankerJob for a DataProvider with a non-positive window must
    // fail
    // at the point of use.
    assertFailsWith<IllegalArgumentException> {
      createApp(retentionDays = mapOf(DATA_PROVIDER to 0)).runWork(buildMessage(validParams()))
    }
    Unit
  }

  @Test
  fun `runWork rejects missing model_blob_path`() = runBlocking {
    val params = validParams().toBuilder().clearModelBlobPath().build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork rejects missing raw_impression_storage_params`() = runBlocking {
    val params = validParams().toBuilder().clearRawImpressionStorageParams().build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork rejects missing vid_labeled_impressions_storage_params`() = runBlocking {
    val params = validParams().toBuilder().clearVidLabeledImpressionsStorageParams().build()
    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork forwards max_file_batch_size_bytes from the params into bin-packing`() =
    runBlocking<Unit> {
      val published = mutableListOf<CreateWorkItemRequest>()
      val jobRequests = mutableListOf<BatchCreateVidLabelingJobsRequest>()
      // 3 files at 100 bytes; a 250-byte cap packs [0,1] then [2] -> two WorkItems.
      val params = validParams().toBuilder().setMaxFileBatchSizeBytes(250).build()

      createApp(
          vidLabelingJobsStub = recordingVidLabelingJobs(jobRequests),
          workItemsStub = recordingWorkItems(published),
        )
        .runWork(buildMessage(params))

      assertThat(published).hasSize(2)
      val fileSets = createdFileBatches(jobRequests).map { it.toSet() }
      assertThat(fileSets)
        .containsExactly(setOf("$UPLOAD/files/0", "$UPLOAD/files/1"), setOf("$UPLOAD/files/2"))
    }

  @Test
  fun `runWork rejects an unset max_file_batch_size_bytes`() = runBlocking {
    // max_file_batch_size_bytes is REQUIRED (no built-in default); 0/unset must fail at the
    // VidRankBuilder boundary rather than silently picking a cap.
    val params = validParams().toBuilder().setMaxFileBatchSizeBytes(0).build()

    assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
    Unit
  }

  @Test
  fun `runWork carries the queued version and other pass-through fields into VidLabelerParams`() =
    runBlocking<Unit> {
      val published = mutableListOf<CreateWorkItemRequest>()
      val queuedParams =
        buildMessage(
          validParams().copy {
            eventTemplateVersion = 3
            referenceBucketColumns.addAll(listOf("bucket_a", "bucket_b"))
          }
        )

      createApp(workItemsStub = recordingWorkItems(published)).runWork(queuedParams)

      val labelerParams = publishedParams(published.single())
      assertThat(labelerParams.dataProvider).isEqualTo(DATA_PROVIDER)
      assertThat(labelerParams.rawImpressionUpload).isEqualTo(UPLOAD)
      assertThat(labelerParams.vidLabelingJob.substringBeforeLast("/vidLabelingJobs/"))
        .isEqualTo(labelerParams.rawImpressionUpload)
      assertThat(labelerParams.modelLinesList).containsExactly(MODEL_LINE)
      assertThat(labelerParams.referenceBucketColumnsList).containsExactly("bucket_a", "bucket_b")
      assertThat(labelerParams.modelBlobPathsMap.getValue(MODEL_LINE)).isEqualTo("model/blob")
      assertThat(labelerParams.modelStorageParams.gcsProjectId).isEqualTo("test-project")
      assertThat(labelerParams.vidLabelingJob).isNotEmpty()
      val modelLineConfig = labelerParams.modelLineConfigsMap.getValue(MODEL_LINE)
      assertThat(modelLineConfig.labelerInputFieldMappingList)
        .containsExactly(
          LabelerInputFieldMapping.newBuilder()
            .setFieldPath("event_id.id")
            .setScalar(ScalarColumn.newBuilder().setColumn("raw_event_id"))
            .build()
        )
      assertThat(modelLineConfig.eventTemplateFieldMappingMap)
        .containsExactly("banner_ad.viewable", "raw_viewable")
      // Active-window forwarded Phase-0 -> Phase-1 -> Phase-2 ModelLineConfig.
      assertThat(modelLineConfig.activeStartTime).isEqualTo(timestamp { seconds = 1000 })
      assertThat(modelLineConfig.activeEndTime).isEqualTo(timestamp { seconds = 2000 })
      // Phase-2 rejects a WorkItem whose ModelLineConfig omits this, so the memoized fan-out has
      // to carry it the same way it carries the descriptor and the active window.
      assertThat(modelLineConfig.populationSpecBlobUri).isEqualTo(POPULATION_SPEC_BLOB_URI)
      assertThat(modelLineConfig.eventTemplateVersion).isEqualTo(3)
    }

  @Test
  fun `runWork fails when population_spec_blob_uri was dropped upstream`() =
    runBlocking<Unit> {
      // Guards the Phase-0 -> Phase-1 pass-through: without this the omission surfaces only as a
      // Phase-2 TEE crash-looping on every fan-out WorkItem.
      val params = validParams().copy { clearPopulationSpecBlobUri() }

      val exception =
        assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
      assertThat(exception).hasMessageThat().contains("population_spec_blob_uri")
    }

  @Test
  fun `runWork fails when event_template_version was dropped upstream`() =
    runBlocking<Unit> {
      val params = validParams().copy { clearEventTemplateVersion() }

      val exception =
        assertFailsWith<IllegalArgumentException> { createApp().runWork(buildMessage(params)) }
      assertThat(exception).hasMessageThat().contains("event_template_version")
    }
}
