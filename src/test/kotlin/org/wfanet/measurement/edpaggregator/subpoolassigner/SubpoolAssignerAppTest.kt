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

package org.wfanet.measurement.edpaggregator.subpoolassigner

import com.google.common.truth.Truth.assertThat
import com.google.crypto.tink.KmsClient
import com.google.protobuf.timestamp
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.kotlin.any
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.mock
import org.mockito.kotlin.verifyNoInteractions
import org.wfanet.measurement.common.pack
import org.wfanet.measurement.edpaggregator.StorageConfig
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.LabelerInputFieldMapping
import org.wfanet.measurement.edpaggregator.v1alpha.PoolAssignmentJobServiceGrpcKt.PoolAssignmentJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RankerJobServiceGrpcKt.RankerJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ScalarColumn
import org.wfanet.measurement.edpaggregator.v1alpha.SubpoolAssignerParams
import org.wfanet.measurement.edpaggregator.v1alpha.SubpoolAssignerParamsKt
import org.wfanet.measurement.edpaggregator.v1alpha.VidLabelingJobServiceGrpcKt.VidLabelingJobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.subpoolAssignerParams
import org.wfanet.measurement.queue.QueueSubscriber
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemAttemptsGrpcKt.WorkItemAttemptsCoroutineStub
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemKt.workItemParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItemsGrpcKt.WorkItemsCoroutineStub
import org.wfanet.measurement.storage.ConditionalOperationStorageClient
import org.wfanet.measurement.storage.ParquetStorageClient

private const val DATA_PROVIDER = "dataProviders/dp"
private const val UPLOAD = "dataProviders/dp/rawImpressionUploads/up1"
private const val ALLOWED_PRIOR_UPLOAD = "dataProviders/dp/rawImpressionUploads/up0"
private const val MODEL_LINE = "modelProviders/mp/modelSuites/ms/modelLines/ml1"
private val EVENT_ID_MAPPING: LabelerInputFieldMapping =
  LabelerInputFieldMapping.newBuilder()
    .setFieldPath("event_id.id")
    .setScalar(ScalarColumn.newBuilder().setColumn("raw_event_id"))
    .build()
private val USER_ID_MAPPING: LabelerInputFieldMapping =
  LabelerInputFieldMapping.newBuilder()
    .setFieldPath("profile_info.proprietary_id_space_1_user_info.user_id")
    .setScalar(ScalarColumn.newBuilder().setColumn("raw_person_id"))
    .build()

/** Tests Phase-0 model validation and the Phase-1 params template. */
@RunWith(JUnit4::class)
class SubpoolAssignerAppTest {

  private fun storageParams(prefix: String) =
    SubpoolAssignerParamsKt.storageParams {
      gcsProjectId = "test-project"
      blobPrefix = prefix
    }

  private fun validParams(): SubpoolAssignerParams = subpoolAssignerParams {
    dataProvider = DATA_PROVIDER
    rawImpressionStorageParams = storageParams("raw-impressions")
    vidLabeledImpressionsStorageParams = storageParams("vid-labeled")
    subpoolMapStorageParams = storageParams("subpool-map")
    modelStorageParams = storageParams("model")
    vidRankMapStorageParams = storageParams("vid-rank-map")
    rawImpressionUpload = UPLOAD
    modelLine = MODEL_LINE
    modelBlobPath = "model/blob"
    labelerInputFieldMapping += EVENT_ID_MAPPING
    labelerInputFieldMapping += USER_ID_MAPPING
    eventTemplateFieldMapping.put("banner_ad.viewable", "raw_viewable")
    eventTemplateDescriptorBlobUri = "descriptor/event-template.pb"
    eventTemplateType = "wfa.measurement.api.v2alpha.event_templates.testing.TestEvent"
    populationSpecBlobUri = "gs://configs/population-spec.textproto"
    eventTemplateVersion = 1
    requiredEntityKeyFieldMapping.put("household", "hh_col")
    optionalEntityKeyFieldMapping.put("creative", "cr_col")
    allowedPriorSnapshotRawImpressionUploads += ALLOWED_PRIOR_UPLOAD
    totalShards = 4
    maxFileBatchSizeBytes = 777
    activeStartTime = timestamp { seconds = 1000 }
    activeEndTime = timestamp { seconds = 2000 }
  }

  @Test
  fun `runWork rejects an invalid model before reading raw impressions`() =
    runBlocking<Unit> {
      val modelFailure = IllegalArgumentException("Model has no ranked pools")
      val filesStub =
        mock<RawImpressionUploadFileServiceCoroutineStub> {
          onBlocking { listRawImpressionUploadFiles(any(), any()) } doAnswer
            {
              error("Raw impression files must not be read for an invalid model")
            }
        }
      val parquetStorageClient = mock<ParquetStorageClient>()
      val app = buildApp(filesStub, parquetStorageClient) { throw modelFailure }
      val message = workItemParams { appParams = validParams().pack() }.pack()

      val exception = assertFailsWith<IllegalArgumentException> { app.runWork(message) }

      assertThat(exception).isSameInstanceAs(modelFailure)
      verifyNoInteractions(filesStub, parquetStorageClient)
    }

  @Test
  fun `runWork rejects an ambiguous user id mapping before reading raw impressions`() =
    runBlocking<Unit> {
      val filesStub = mock<RawImpressionUploadFileServiceCoroutineStub>()
      val parquetStorageClient = mock<ParquetStorageClient>()
      val app = buildApp(filesStub, parquetStorageClient) { error("Model must not be loaded") }
      val params =
        validParams().copy {
          labelerInputFieldMapping +=
            LabelerInputFieldMapping.newBuilder()
              .setFieldPath("profile_info.email_user_info.user_id")
              .setScalar(ScalarColumn.newBuilder().setColumn("raw_email"))
              .build()
        }
      val message = workItemParams { appParams = params.pack() }.pack()

      val exception = assertFailsWith<IllegalArgumentException> { app.runWork(message) }

      assertThat(exception).hasMessageThat().contains("exactly one profile_info user_id field")
      verifyNoInteractions(filesStub, parquetStorageClient)
    }

  @Test
  fun `rejects an empty labeling queue before starting work`() {
    val filesStub = mock<RawImpressionUploadFileServiceCoroutineStub>()
    val parquetStorageClient = mock<ParquetStorageClient>()
    assertFailsWith<IllegalArgumentException> {
      buildApp(filesStub, parquetStorageClient, vidLabelerQueue = "") {
        error("Model loader must not run")
      }
    }
    verifyNoInteractions(filesStub, parquetStorageClient)
  }

  private fun buildApp(
    filesStub: RawImpressionUploadFileServiceCoroutineStub,
    parquetStorageClient: ParquetStorageClient,
    vidLabelerQueue: String = "queues/vid-labeler",
    loadPoolEmitLabeler: () -> PoolEmitLabeler,
  ) =
    SubpoolAssignerApp(
      subscriptionId = "subpool-assigner-subscription",
      queueSubscriber = mock<QueueSubscriber>(),
      parser = WorkItem.parser(),
      workItemsClient = mock<WorkItemsCoroutineStub>(),
      workItemAttemptsClient = mock<WorkItemAttemptsCoroutineStub>(),
      vidRankBuilderQueue = "queues/vid-rank-builder",
      vidLabelerQueue = vidLabelerQueue,
      kmsClients = mapOf(DATA_PROVIDER to mock<KmsClient>()),
      getSubpoolMapStorageConfig = { StorageConfig(blobPrefix = it.blobPrefix) },
      getRawImpressionsStorageConfig = { StorageConfig(blobPrefix = it.blobPrefix) },
      getModelStorageConfig = { StorageConfig(blobPrefix = it.blobPrefix) },
      rawImpressionUploadsStub = mock<RawImpressionUploadServiceCoroutineStub>(),
      rawImpressionUploadModelLinesStub = mock<RawImpressionUploadModelLineServiceCoroutineStub>(),
      rankerJobsStub = mock<RankerJobServiceCoroutineStub>(),
      vidLabelingJobsStub = mock<VidLabelingJobServiceCoroutineStub>(),
      poolAssignmentJobsStub = mock<PoolAssignmentJobServiceCoroutineStub>(),
      rawImpressionUploadFilesStub = filesStub,
      buildParquetStorageClient = { _, _ -> parquetStorageClient },
      buildSubpoolMapStorageClient = { mock<ConditionalOperationStorageClient>() },
      loadPoolEmitLabeler = { _, _ -> loadPoolEmitLabeler() },
      getSubpoolMapKekUri = { "kms://test-key" },
      rpcThrottlers = VidLabelingRpcThrottlersTestHelper.alwaysReady(),
    )

  @Test
  fun `forwards max_file_batch_size_bytes verbatim into the template`() {
    val template = SubpoolAssignerApp.buildVidRankBuilderParamsTemplate(validParams())

    assertThat(template.maxFileBatchSizeBytes).isEqualTo(777)
  }

  @Test
  fun `requires max_file_batch_size_bytes to be set`() {
    // REQUIRED contract: the dispatcher must set it; an unset (0) value fails at this boundary
    // rather than being forwarded for Phase-1 to silently default.
    val params = validParams().toBuilder().clearMaxFileBatchSizeBytes().build()

    assertFailsWith<IllegalArgumentException> {
      SubpoolAssignerApp.buildVidRankBuilderParamsTemplate(params)
    }
  }

  @Test
  fun `maps the static pass-through fields including the queued event template version`() {
    val queuedParams = validParams().copy { eventTemplateVersion = 3 }.toByteArray()
    val template =
      SubpoolAssignerApp.buildVidRankBuilderParamsTemplate(
        SubpoolAssignerParams.parseFrom(queuedParams)
      )

    assertThat(template.dataProvider).isEqualTo(DATA_PROVIDER)
    assertThat(template.rawImpressionUpload).isEqualTo(UPLOAD)
    assertThat(template.modelLine).isEqualTo(MODEL_LINE)
    assertThat(template.modelBlobPath).isEqualTo("model/blob")
    assertThat(template.totalShards).isEqualTo(4)
    assertThat(template.labelerInputFieldMappingList)
      .containsExactly(EVENT_ID_MAPPING, USER_ID_MAPPING)
    assertThat(template.eventTemplateFieldMappingMap)
      .containsExactly("banner_ad.viewable", "raw_viewable")
    // Event-template descriptor forwarded so the Phase-1 last-out can stamp it on Phase-2, which
    // requires it to build the labeled output.
    assertThat(template.eventTemplateDescriptorBlobUri).isEqualTo("descriptor/event-template.pb")
    assertThat(template.eventTemplateType)
      .isEqualTo("wfa.measurement.api.v2alpha.event_templates.testing.TestEvent")
    assertThat(template.populationSpecBlobUri).isEqualTo("gs://configs/population-spec.textproto")
    assertThat(template.eventTemplateVersion).isEqualTo(3)
    // Per-impression entity-key columns forwarded for the Phase-2 fan-out.
    assertThat(template.requiredEntityKeyFieldMappingMap).containsExactly("household", "hh_col")
    assertThat(template.optionalEntityKeyFieldMappingMap).containsExactly("creative", "cr_col")
    assertThat(template.allowedPriorSnapshotRawImpressionUploadsList)
      .containsExactly(ALLOWED_PRIOR_UPLOAD)
    // Active-window timestamps forwarded verbatim from Phase-0 for the Phase-2 fan-out.
    assertThat(template.activeStartTime).isEqualTo(timestamp { seconds = 1000 })
    assertThat(template.activeEndTime).isEqualTo(timestamp { seconds = 2000 })
    // Storage params copy the {gcs_project_id, blob_prefix} shape across the two protos.
    assertThat(template.rawImpressionStorageParams.gcsProjectId).isEqualTo("test-project")
    assertThat(template.rawImpressionStorageParams.blobPrefix).isEqualTo("raw-impressions")
    assertThat(template.vidLabeledImpressionsStorageParams.blobPrefix).isEqualTo("vid-labeled")
    assertThat(template.subpoolMapStorageParams.blobPrefix).isEqualTo("subpool-map")
    assertThat(template.vidRankMapStorageParams.blobPrefix).isEqualTo("vid-rank-map")
  }

  @Test
  fun `requires vid_labeled_impressions_storage_params`() {
    val params = validParams().toBuilder().clearVidLabeledImpressionsStorageParams().build()

    assertFailsWith<IllegalArgumentException> {
      SubpoolAssignerApp.buildVidRankBuilderParamsTemplate(params)
    }
  }

  @Test
  fun `requires vid_rank_map_storage_params`() {
    val params = validParams().toBuilder().clearVidRankMapStorageParams().build()

    assertFailsWith<IllegalArgumentException> {
      SubpoolAssignerApp.buildVidRankBuilderParamsTemplate(params)
    }
  }
}
