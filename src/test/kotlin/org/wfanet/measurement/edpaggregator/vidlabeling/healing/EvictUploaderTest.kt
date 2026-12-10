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

package org.wfanet.measurement.edpaggregator.vidlabeling.healing

import com.google.common.truth.Truth.assertThat
import com.google.protobuf.timestamp
import com.google.type.date
import java.time.Instant
import java.time.LocalDate
import java.util.UUID
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4
import org.mockito.Mockito.mockingDetails
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.grpc.testing.mockService
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.testing.VidLabelingRpcThrottlersTestHelper
import org.wfanet.measurement.edpaggregator.v1alpha.BlobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.LabeledOutputManifestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadModelLinesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.MarkRawImpressionUploadModelLineFailedRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadModelLineServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt
import org.wfanet.measurement.edpaggregator.v1alpha.acquireRawImpressionUploadEvictionFenceResponse
import org.wfanet.measurement.edpaggregator.v1alpha.batchDeleteImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.blobDetails
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.labeledOutputManifest
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadModelLinesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadModelLine
import org.wfanet.measurement.edpaggregator.vidlabeler.LabeledImpressionsBlobKeys

@RunWith(JUnit4::class)
class EvictUploaderTest {
  private val recordingThrottlers = VidLabelingRpcThrottlersTestHelper.recording()

  @After
  fun verifyRpcPacing() {
    val calls =
      listOf(
          uploadService,
          modelLineService,
          rankIndexBlobService,
          rawImpressionUploadFileService,
          impressionMetadataService,
        )
        .flatMap { mockingDetails(it).invocations }
        .filter { it.method.parameterCount == 2 }
        .filter {
          it.method.name.startsWith("get") ||
            it.method.name.startsWith("list") ||
            it.method.name.startsWith("acquire") ||
            it.method.name.startsWith("advance") ||
            it.method.name.startsWith("release") ||
            it.method.name.startsWith("mark") ||
            it.method.name.startsWith("delete") ||
            it.method.name.startsWith("batchDelete") ||
            it.method.name.startsWith("reconcile") ||
            it.method.name.startsWith("finalize")
        }
    val reads =
      calls.count { it.method.name.startsWith("get") || it.method.name.startsWith("list") }
    assertThat(recordingThrottlers.metadataRead.invocationCount).isEqualTo(reads)
    assertThat(recordingThrottlers.metadataWrite.invocationCount).isEqualTo(calls.size - reads)
    assertThat(recordingThrottlers.kingdom.invocationCount).isEqualTo(0)
    assertThat(recordingThrottlers.controlPlane.invocationCount).isEqualTo(0)
  }

  private val uploadService:
    RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase =
    mockService()
  private val modelLineService:
    RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineImplBase =
    mockService()
  private val rankIndexBlobService:
    RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase =
    mockService()
  private val rawImpressionUploadFileService:
    RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase =
    mockService()
  private val impressionMetadataService:
    ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineImplBase =
    mockService()
  private val deletedBlobUris = mutableListOf<String>()
  private val deletedBlobVersions = mutableListOf<Pair<String, Long>>()
  private val blobGenerations = mutableMapOf<String, Long?>()
  private val sidecarDetails = mutableMapOf<String, BlobDetails>()

  @get:Rule
  val grpcTestServerRule = GrpcTestServerRule {
    addService(uploadService)
    addService(modelLineService)
    addService(rankIndexBlobService)
    addService(rawImpressionUploadFileService)
    addService(impressionMetadataService)
  }

  private val evictUploader: EvictUploader by lazy {
    val channel = grpcTestServerRule.channel
    EvictUploader(
      RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub(channel),
      RawImpressionUploadModelLineServiceGrpcKt.RawImpressionUploadModelLineServiceCoroutineStub(
        channel
      ),
      RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub(channel),
      RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub(channel),
      ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub(channel),
      LABELED_IMPRESSIONS_BLOB_PREFIX,
      getBlobGeneration = { blobUri -> blobGenerations.getOrDefault(blobUri, DEFAULT_GENERATION) },
      deleteBlob = { blobUri, generation ->
        deletedBlobVersions += blobUri to generation
        deletedBlobUris.add(blobUri)
      },
      readBlobDetails = { uri, _ ->
        sidecarDetails[uri] ?: blobDetails { blobUri = uri.removeSuffix(".metadata.binpb") }
      },
      listBlobGenerations = { prefix ->
        blobGenerations
          .filter { (uri, generation) -> uri.startsWith(prefix) && generation != null }
          .mapValues { checkNotNull(it.value) }
      },
      rpcThrottlers = recordingThrottlers.throttlers,
    )
  }

  @Before
  fun stubServices(): Unit = runBlocking {
    whenever(uploadService.acquireRawImpressionUploadEvictionFence(any()))
      .thenReturn(acquireRawImpressionUploadEvictionFenceResponse { newlyAcquired = true })
    deletedBlobUris.clear()
    deletedBlobVersions.clear()
    blobGenerations.clear()
    sidecarDetails.clear()
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(listRawImpressionUploadFilesResponse {})
    whenever(impressionMetadataService.listImpressionMetadata(any()))
      .thenReturn(listImpressionMetadataResponse {})
    whenever(impressionMetadataService.batchDeleteImpressionMetadata(any()))
      .thenReturn(batchDeleteImpressionMetadataResponse {})
  }

  private fun uploadName(id: String) = "$DATA_PROVIDER/rawImpressionUploads/$id"

  private fun modelLineName(uploadId: String, id: String = "rml") =
    "${uploadName(uploadId)}/rawImpressionUploadModelLines/$id"

  private fun snapshotName(uploadId: String, id: String = "snapshot") =
    "${uploadName(uploadId)}/rankIndexBlobs/$id"

  private suspend fun stubModelLineRows(vararg uploadIds: String) {
    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      val selectedIds =
        if (request.parent.endsWith("/rawImpressionUploads/-")) uploadIds.toList()
        else uploadIds.filter { uploadName(it) == request.parent }
      listRawImpressionUploadModelLinesResponse {
        for (id in selectedIds) {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = modelLineName(id)
            cmmsModelLine = MODEL_LINE
            etag = "etag-$id"
            state = RawImpressionUploadModelLine.State.COMPLETED
          }
        }
      }
    }
  }

  /**
   * Stubs [replacementId] as still `CREATED` when planning lists its upload, then `COMPLETED` when
   * planning lists every row of the model line.
   */
  private suspend fun stubReplacementCompletingDuringPlanning(
    badId: String,
    replacementId: String,
  ) {
    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      val acrossUploads = request.parent.endsWith("/rawImpressionUploads/-")
      val selectedIds =
        if (acrossUploads) listOf(badId, replacementId)
        else listOf(badId, replacementId).filter { uploadName(it) == request.parent }
      listRawImpressionUploadModelLinesResponse {
        for (id in selectedIds) {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = modelLineName(id)
            cmmsModelLine = MODEL_LINE
            etag = "etag-$id"
            state =
              if (id == replacementId && !acrossUploads) {
                RawImpressionUploadModelLine.State.CREATED
              } else {
                RawImpressionUploadModelLine.State.COMPLETED
              }
          }
        }
      }
    }
  }

  private suspend fun stubSnapshotRows(vararg uploadIds: String) {
    whenever(rankIndexBlobService.listRankIndexBlobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRankIndexBlobsRequest>(0)
      val selectedIds =
        if (request.parent.endsWith("/rawImpressionUploads/-")) uploadIds.toList()
        else uploadIds.filter { uploadName(it) == request.parent }
      listRankIndexBlobsResponse {
        for (id in selectedIds) {
          rankIndexBlobs += rankIndexBlob {
            name = snapshotName(id)
            blobType = RankIndexBlob.BlobType.SNAPSHOT
            cmmsModelLine = MODEL_LINE
          }
        }
      }
    }
  }

  /** Executes [plan] as the healing controller does: finalize output versions, then evict. */
  private suspend fun finalizeAndEvict(
    plan: EvictUploader.EvictionPlan,
    reason: String,
  ): EvictUploader.EvictionResult =
    evictUploader.evict(evictUploader.finalizeOutputManifests(plan), reason) {}

  @Test
  fun `finalization captures the sidecar selected attempt and supports replay`() =
    runBlocking<Unit> {
      val rawUri = "gs://raw/day/file.parquet"
      val eventDate = LocalDate.of(2026, 7, 1)
      val canonical =
        LabeledImpressionsBlobKeys.forInputUri(
          LABELED_IMPRESSIONS_BLOB_PREFIX,
          rawUri,
          MODEL_LINE,
          eventDate,
        )
      val metadata = "$canonical.metadata.binpb"
      val data =
        LabeledImpressionsBlobKeys.forAttemptUri(
          canonical,
          UUID.fromString("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any()))
        .thenReturn(listRawImpressionUploadModelLinesResponse {})
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenReturn(
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              blobUri = rawUri
              this.eventDate = date {
                year = 2026
                month = 7
                day = 1
              }
            }
          }
        )
      blobGenerations[metadata] = 42L
      blobGenerations[canonical] = null
      blobGenerations[data] = 84L
      sidecarDetails[metadata] = blobDetails { blobUri = data }
      val entry =
        EvictUploader.CascadeEntry(
          uploadName("up1"),
          modelLineName("up1"),
          MODEL_LINE,
          memoized = false,
          RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_EDP_CORRECTION,
          recoveryPredecessorUploadName = "",
          labeledOutputManifest =
            labeledOutputManifest {
              blobs += LabeledOutputManifestKt.blobVersion { blobUri = metadata }
              blobs += LabeledOutputManifestKt.blobVersion { blobUri = canonical }
            },
        )
      val plan =
        EvictUploader.EvictionPlan(
          listOf(entry),
          emptyList(),
          emptySet(),
          setOf(MODEL_LINE),
          listOf(uploadName("up1")),
          "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
          emptyList(),
          outputManifestsFinalized = false,
        )
      val finalized = evictUploader.finalizeOutputManifests(plan)
      assertThat(finalized.cascade.single().labeledOutputManifest.blobsList)
        .containsExactly(
          LabeledOutputManifestKt.blobVersion {
            blobUri = metadata
            generation = 42L
          },
          LabeledOutputManifestKt.blobVersion {
            blobUri = data
            generation = 84L
          },
        )
        .inOrder()
      assertThat(evictUploader.finalizeOutputManifests(finalized)).isEqualTo(finalized)

      for (invalidGeneration in listOf(null, 0L, -1L)) {
        blobGenerations[data] = invalidGeneration
        val failure =
          assertFailsWith<IllegalStateException> { evictUploader.finalizeOutputManifests(plan) }
        assertThat(failure).hasMessageThat().contains(data)
        assertThat(failure).hasMessageThat().contains("no positive generation")
      }

      val removal =
        plan.copy(
          cascade =
            listOf(
              entry.copy(
                recoveryAction =
                  RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_NO_REPLACEMENT
              )
            )
        )
      for (invalidGeneration in listOf(0L, -1L)) {
        blobGenerations[data] = invalidGeneration
        assertFailsWith<IllegalStateException> { evictUploader.finalizeOutputManifests(removal) }
      }

      blobGenerations[data] = null
      val finalizedRemoval = evictUploader.finalizeOutputManifests(removal)
      assertThat(finalizedRemoval.cascade.single().labeledOutputManifest.blobsList)
        .containsExactly(
          LabeledOutputManifestKt.blobVersion {
            blobUri = metadata
            generation = 42L
          },
          LabeledOutputManifestKt.blobVersion { blobUri = data },
        )
        .inOrder()

      blobGenerations[data] = 85L
      val reappeared =
        assertFailsWith<IllegalStateException> { evictUploader.evict(finalizedRemoval, REASON) {} }
      assertThat(reappeared).hasMessageThat().contains("changed after plan approval")
      assertThat(reappeared).hasMessageThat().contains(data)

      sidecarDetails[metadata] = blobDetails { blobUri = "gs://foreign/other" }
      assertFailsWith<IllegalArgumentException> { evictUploader.finalizeOutputManifests(plan) }
      assertThat(deletedBlobUris).isEmpty()
    }

  @Test
  fun `planCorrection builds a forward cascade and evict fails them and soft-deletes snapshots`() {
    val planAndResult = runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
              doneBlobUri = "gs://raw/up1/done"
              doneBlobGeneration = 1L
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2")
              createTime = T2.toProtoTime()
              doneBlobUri = "gs://raw/up2/done"
              doneBlobGeneration = 1L
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up3")
              createTime = T3.toProtoTime()
              doneBlobUri = "gs://raw/up3/done"
              doneBlobGeneration = 1L
            }
          }
        )
      stubModelLineRows("up1", "up2", "up3")
      whenever(modelLineService.markRawImpressionUploadModelLineFailed(any())).thenAnswer {
        rawImpressionUploadModelLine { state = RawImpressionUploadModelLine.State.FAILED }
      }
      stubSnapshotRows("up1", "up2", "up3")
      whenever(rankIndexBlobService.deleteRankIndexBlob(any())).thenAnswer { rankIndexBlob {} }

      val plan = evictUploader.planCorrection(listOf(uploadName("up2")), cutoffTime = T0)
      val result = finalizeAndEvict(plan, REASON)
      plan to result
    }

    val (plan, result) = planAndResult
    // Cascade starts at the earliest bad upload (up2) and includes everything after it (up3).
    assertThat(plan.cascade.map { it.uploadName })
      .containsExactly(uploadName("up2"), uploadName("up3"))
      .inOrder()
    assertThat(plan.extraUploads).containsExactly(uploadName("up3"))
    assertThat(plan.recoveryTargets)
      .containsExactly(EvictUploader.RecoveryTarget(uploadName("up3"), listOf(MODEL_LINE)))
    assertThat(plan.cascade.map { it.recoveryAction })
      .containsExactly(
        RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_EDP_CORRECTION,
        RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_OPERATOR_RECOVERY,
      )
      .inOrder()
    assertThat(plan.cascade.map { it.recoveryPredecessorUploadName })
      .containsExactly(uploadName("up1"), uploadName("up2"))
      .inOrder()
    assertThat(plan.memoizedModelLines).containsExactly(MODEL_LINE)
    assertThat(plan.nonMemoizedModelLines).isEmpty()
    // Both cascade model lines are failed and each has its SNAPSHOT soft-deleted.
    assertThat(result.failedModelLines).containsExactly(modelLineName("up2"), modelLineName("up3"))
    assertThat(result.deletedSnapshots).isEqualTo(2)
    val requestCaptor = argumentCaptor<MarkRawImpressionUploadModelLineFailedRequest>()
    verifyBlocking(modelLineService, times(2)) {
      markRawImpressionUploadModelLineFailed(requestCaptor.capture())
    }
    for (request in requestCaptor.allValues) {
      assertThat(request.requestId).isNotEmpty()
      assertThat(request.failureReason)
        .isEqualTo(RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT)
      assertThat(request.evictionOperationId).isEqualTo(plan.evictionOperationId)
    }
    assertThat(requestCaptor.allValues.map { it.recoveryAction })
      .containsExactly(
        RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_EDP_CORRECTION,
        RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_OPERATOR_RECOVERY,
      )
      .inOrder()
    assertThat(requestCaptor.allValues.map { it.requestId }).containsNoDuplicates()
  }

  @Test
  fun `recovery targets include only latest revision for each later done path`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
              doneBlobUri = "gs://raw/d1/done"
              doneBlobGeneration = 1L
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2-old")
              createTime = T2.toProtoTime()
              doneBlobUri = "gs://raw/d2/done"
              doneBlobGeneration = 200L
              doneBlobCreateTime = T2.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2-new")
              createTime = T3.toProtoTime()
              doneBlobUri = "gs://raw/d2/done"
              doneBlobGeneration = 100L
              doneBlobCreateTime = T3.toProtoTime()
              replacesRawImpressionUpload = uploadName("up2-old")
            }
          }
        )
      stubModelLineRows("up1", "up2-old", "up2-new")
      stubSnapshotRows("up1", "up2-old", "up2-new")

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

      assertThat(plan.recoveryTargets)
        .containsExactly(EvictUploader.RecoveryTarget(uploadName("up2-new"), listOf(MODEL_LINE)))
      assertThat(
          plan.cascade
            .single { it.uploadName == uploadName("up2-new") }
            .recoveryPredecessorUploadName
        )
        .isEqualTo(uploadName("up1"))
    }

  @Test
  fun `planCorrection keeps recovery dependencies in chronological order`(): Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          for ((id, time) in
            listOf("up1" to T1, "up2" to T2, "up3" to T3, "up4" to T4, "up5" to T5)) {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName(id)
              createTime = time.toProtoTime()
              doneBlobUri = "gs://raw/$id/done"
              doneBlobGeneration = 1L
            }
          }
        }
      )
    stubModelLineRows("up1", "up2", "up3", "up4", "up5")
    stubSnapshotRows("up1", "up2", "up3", "up4", "up5")

    val plan =
      evictUploader.planCorrection(listOf(uploadName("up2"), uploadName("up4")), cutoffTime = T0)
    val entries = plan.cascade.associateBy { it.uploadName }

    assertThat(entries.getValue(uploadName("up2")).recoveryAction)
      .isEqualTo(RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_EDP_CORRECTION)
    assertThat(entries.getValue(uploadName("up2")).recoveryPredecessorUploadName)
      .isEqualTo(uploadName("up1"))
    assertThat(entries.getValue(uploadName("up4")).recoveryAction)
      .isEqualTo(RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_EDP_CORRECTION)
    assertThat(entries.getValue(uploadName("up4")).recoveryPredecessorUploadName)
      .isEqualTo(uploadName("up3"))
    assertThat(entries.getValue(uploadName("up3")).recoveryAction)
      .isEqualTo(RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_OPERATOR_RECOVERY)
    assertThat(entries.getValue(uploadName("up3")).recoveryPredecessorUploadName)
      .isEqualTo(uploadName("up2"))
    assertThat(entries.getValue(uploadName("up5")).recoveryAction)
      .isEqualTo(RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_OPERATOR_RECOVERY)
    assertThat(entries.getValue(uploadName("up5")).recoveryPredecessorUploadName)
      .isEqualTo(uploadName("up4"))
  }

  @Test
  fun `planCorrection preserves eviction ordering when done creation times tie`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
              doneBlobUri = "gs://raw/d1/done"
              doneBlobGeneration = 1L
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2-old")
              createTime = T2.toProtoTime()
              doneBlobUri = "gs://raw/d2/done"
              doneBlobGeneration = 200L
              doneBlobCreateTime = T2.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2-new")
              createTime = T3.toProtoTime()
              doneBlobUri = "gs://raw/d2/done"
              doneBlobGeneration = 100L
              doneBlobCreateTime = T2.toProtoTime()
              replacesRawImpressionUpload = uploadName("up2-old")
            }
          }
        )
      stubModelLineRows("up1", "up2-old", "up2-new")
      stubSnapshotRows("up1", "up2-old", "up2-new")

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

      assertThat(plan.recoveryTargets)
        .containsExactly(EvictUploader.RecoveryTarget(uploadName("up2-old"), listOf(MODEL_LINE)))
    }

  @Test
  fun `planCorrection skips a previously removed upload when selecting the first predecessor`():
    Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          for ((id, time) in listOf("up1" to T1, "up2" to T2, "up3" to T3)) {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName(id)
              createTime = time.toProtoTime()
              doneBlobUri = "gs://raw/$id/done"
              doneBlobGeneration = 1L
            }
          }
        }
      )
    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      val ids = listOf("up1", "up2", "up3")
      val selected =
        if (request.parent.endsWith("/rawImpressionUploads/-")) ids
        else ids.filter { uploadName(it) == request.parent }
      listRawImpressionUploadModelLinesResponse {
        for (id in selected) {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = modelLineName(id)
            cmmsModelLine = MODEL_LINE
            state =
              if (id == "up2") {
                RawImpressionUploadModelLine.State.FAILED
              } else {
                RawImpressionUploadModelLine.State.COMPLETED
              }
            if (id == "up2") {
              failureReason = RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
              evictionOperationId = "00000000-0000-4000-8000-000000000001"
              recoveryAction =
                RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_NO_REPLACEMENT
            }
          }
        }
      }
    }
    whenever(rankIndexBlobService.listRankIndexBlobs(any()))
      .thenReturn(
        listRankIndexBlobsResponse {
          rankIndexBlobs += rankIndexBlob {
            name = snapshotName("up1")
            blobType = RankIndexBlob.BlobType.SNAPSHOT
            cmmsModelLine = MODEL_LINE
          }
          rankIndexBlobs += rankIndexBlob {
            name = snapshotName("up2")
            blobType = RankIndexBlob.BlobType.SNAPSHOT
            cmmsModelLine = MODEL_LINE
            deleteTime = timestamp { seconds = 1 }
          }
          rankIndexBlobs += rankIndexBlob {
            name = snapshotName("up3")
            blobType = RankIndexBlob.BlobType.SNAPSHOT
            cmmsModelLine = MODEL_LINE
          }
        }
      )

    val plan = evictUploader.planCorrection(listOf(uploadName("up3")), cutoffTime = T0)

    assertThat(plan.cascade.single().recoveryPredecessorUploadName).isEqualTo(uploadName("up1"))
  }

  @Test
  fun `planCorrection resolves an evicted predecessor to its live replacement`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
              doneBlobUri = "gs://raw/up1/done"
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2")
              createTime = T2.toProtoTime()
              doneBlobUri = "gs://raw/up2/done"
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2-replacement")
              createTime = T3.toProtoTime()
              doneBlobUri = "gs://raw/up2/done"
              replacesRawImpressionUpload = uploadName("up2")
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up3")
              createTime = T4.toProtoTime()
              doneBlobUri = "gs://raw/up3/done"
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
        val ids = listOf("up1", "up2", "up2-replacement", "up3")
        val selected =
          if (request.parent.endsWith("/rawImpressionUploads/-")) ids
          else ids.filter { uploadName(it) == request.parent }
        listRawImpressionUploadModelLinesResponse {
          for (id in selected) {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = modelLineName(id)
              cmmsModelLine = MODEL_LINE
              state =
                when (id) {
                  "up2" -> RawImpressionUploadModelLine.State.FAILED
                  "up2-replacement" -> RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
                  else -> RawImpressionUploadModelLine.State.COMPLETED
                }
              if (id == "up2") {
                failureReason = RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
                evictionOperationId = "00000000-0000-4000-8000-000000000001"
                recoveryAction =
                  RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_OPERATOR_RECOVERY
              }
            }
          }
        }
      }
      whenever(rankIndexBlobService.listRankIndexBlobs(any()))
        .thenReturn(
          listRankIndexBlobsResponse {
            for (id in listOf("up1", "up2", "up2-replacement", "up3")) {
              rankIndexBlobs += rankIndexBlob {
                name = snapshotName(id)
                blobType = RankIndexBlob.BlobType.SNAPSHOT
                cmmsModelLine = MODEL_LINE
                if (id == "up2") deleteTime = timestamp { seconds = 1L }
              }
            }
          }
        )

      val plan = evictUploader.planCorrection(listOf(uploadName("up3")), cutoffTime = T0)

      assertThat(plan.cascade.single().recoveryPredecessorUploadName)
        .isEqualTo(uploadName("up2-replacement"))
    }

  @Test
  fun `planCorrection preserves its evicted predecessor when the same operation resumes`(): Unit =
    runBlocking {
      val operationId = "00000000-0000-4000-8000-000000000002"
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            for ((id, time) in listOf("up1" to T1, "up2" to T2, "up3" to T3)) {
              rawImpressionUploads += rawImpressionUpload {
                name = uploadName(id)
                createTime = time.toProtoTime()
                doneBlobUri = "gs://raw/$id/done"
              }
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
        val ids = listOf("up1", "up2", "up3")
        val selected =
          if (request.parent.endsWith("/rawImpressionUploads/-")) ids
          else ids.filter { uploadName(it) == request.parent }
        listRawImpressionUploadModelLinesResponse {
          for (id in selected) {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = modelLineName(id)
              cmmsModelLine = MODEL_LINE
              state =
                if (id == "up2") {
                  RawImpressionUploadModelLine.State.FAILED
                } else {
                  RawImpressionUploadModelLine.State.COMPLETED
                }
              if (id == "up2") {
                failureReason = RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
                evictionOperationId = operationId
                recoveryAction =
                  RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_OPERATOR_RECOVERY
              }
            }
          }
        }
      }
      whenever(rankIndexBlobService.listRankIndexBlobs(any()))
        .thenReturn(
          listRankIndexBlobsResponse {
            for (id in listOf("up1", "up2", "up3")) {
              rankIndexBlobs += rankIndexBlob {
                name = snapshotName(id)
                blobType = RankIndexBlob.BlobType.SNAPSHOT
                cmmsModelLine = MODEL_LINE
                if (id == "up2") deleteTime = timestamp { seconds = 1L }
              }
            }
          }
        )

      val plan =
        evictUploader.planCorrection(
          listOf(uploadName("up3")),
          cutoffTime = T0,
          evictionOperationId = operationId,
        )

      assertThat(plan.cascade.single().recoveryPredecessorUploadName).isEqualTo(uploadName("up2"))
    }

  @Test
  fun `planCorrection skips a processing-failed upload with an active snapshot as predecessor`():
    Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          for ((id, time) in listOf("up1" to T1, "up2" to T2, "up3" to T3)) {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName(id)
              createTime = time.toProtoTime()
              doneBlobUri = "gs://raw/$id/done"
              doneBlobGeneration = 1L
            }
          }
        }
      )
    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      val ids = listOf("up1", "up2", "up3")
      val selected =
        if (request.parent.endsWith("/rawImpressionUploads/-")) ids
        else ids.filter { uploadName(it) == request.parent }
      listRawImpressionUploadModelLinesResponse {
        for (id in selected) {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = modelLineName(id)
            cmmsModelLine = MODEL_LINE
            state =
              if (id == "up2") {
                RawImpressionUploadModelLine.State.FAILED
              } else {
                RawImpressionUploadModelLine.State.COMPLETED
              }
            if (id == "up2") {
              failureReason = RawImpressionUploadModelLine.FailureReason.PROCESSING_FAILURE
            }
          }
        }
      }
    }
    stubSnapshotRows("up1", "up2", "up3")

    val plan = evictUploader.planCorrection(listOf(uploadName("up3")), cutoffTime = T0)

    assertThat(plan.cascade.single().recoveryPredecessorUploadName).isEqualTo(uploadName("up1"))
  }

  @Test
  fun `planCorrection throws when a bad upload is outside the retention window`() {
    val error =
      assertFailsWith<IllegalArgumentException> {
        runBlocking {
          whenever(uploadService.listRawImpressionUploads(any()))
            .thenReturn(
              listRawImpressionUploadsResponse {
                rawImpressionUploads += rawImpressionUpload {
                  name = uploadName("up1")
                  createTime = T1.toProtoTime()
                }
              }
            )
          // Cutoff is after up1's create time, so up1 is out of the retention window.
          evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T2)
        }
      }
    assertThat(error).hasMessageThat().contains("retention window")
  }

  @Test
  fun `planCorrection throws when a requested upload has no model-line rows`() {
    val error =
      assertFailsWith<IllegalArgumentException> {
        runBlocking {
          whenever(uploadService.listRawImpressionUploads(any()))
            .thenReturn(
              listRawImpressionUploadsResponse {
                rawImpressionUploads += rawImpressionUpload {
                  name = uploadName("up1")
                  createTime = T1.toProtoTime()
                }
                rawImpressionUploads += rawImpressionUpload {
                  name = uploadName("up2")
                  createTime = T2.toProtoTime()
                }
              }
            )
          // Only up1 has a row for MODEL_LINE; up2 is a valid, in-window upload with none.
          stubModelLineRows("up1")
          evictUploader.planCorrection(
            listOf(uploadName("up1"), uploadName("up2")),
            cutoffTime = T0,
          )
        }
      }
    assertThat(error).hasMessageThat().contains("no model-line rows")
  }

  @Test
  fun `planCorrection rejects bad uploads spanning multiple DataProviders`() {
    val error =
      assertFailsWith<IllegalArgumentException> {
        runBlocking {
          evictUploader.planCorrection(
            listOf(uploadName("up1"), "dataProviders/dp2/rawImpressionUploads/up2"),
            cutoffTime = T0,
          )
        }
      }
    assertThat(error).hasMessageThat().contains("same DataProvider")
  }

  @Test
  fun `evict skips an already-evicted model line but still soft-deletes its snapshots`() {
    val result = runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
          }
        )
      stubModelLineRows("up1")
      stubSnapshotRows("up1")
      whenever(rankIndexBlobService.deleteRankIndexBlob(any())).thenAnswer { rankIndexBlob {} }

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
      val entry = plan.cascade.single()
      // evict() re-fetches current state before marking. This row already has this operation's
      // complete recovery metadata, so Mark is skipped.
      whenever(modelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          rawImpressionUploadModelLine {
            name = modelLineName("up1")
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.FAILED
            failureReason = RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
            evictionOperationId = plan.evictionOperationId
            recoveryAction = entry.recoveryAction
            recoveryPredecessorRawImpressionUpload = entry.recoveryPredecessorUploadName
          }
        )
      finalizeAndEvict(plan, REASON)
    }

    assertThat(result.failedModelLines).isEmpty()
    assertThat(result.deletedSnapshots).isEqualTo(1)
    verifyBlocking(modelLineService, never()) { markRawImpressionUploadModelLineFailed(any()) }
  }

  @Test
  fun `evict reclassifies a processing failure before deleting snapshots`() {
    val result = runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any()))
        .thenReturn(
          listRawImpressionUploadModelLinesResponse {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = modelLineName("up1")
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.FAILED
              failureReason = RawImpressionUploadModelLine.FailureReason.PROCESSING_FAILURE
            }
          }
        )
      whenever(modelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          rawImpressionUploadModelLine {
            name = modelLineName("up1")
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.FAILED
            failureReason = RawImpressionUploadModelLine.FailureReason.PROCESSING_FAILURE
            etag = "etag-up1"
          }
        )
      whenever(modelLineService.markRawImpressionUploadModelLineFailed(any()))
        .thenReturn(
          rawImpressionUploadModelLine {
            state = RawImpressionUploadModelLine.State.FAILED
            failureReason = RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT
          }
        )
      whenever(rankIndexBlobService.listRankIndexBlobs(any()))
        .thenReturn(listRankIndexBlobsResponse {})

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
      finalizeAndEvict(plan, REASON)
    }

    assertThat(result.failedModelLines).containsExactly(modelLineName("up1"))
    val requestCaptor = argumentCaptor<MarkRawImpressionUploadModelLineFailedRequest>()
    verifyBlocking(modelLineService) {
      markRawImpressionUploadModelLineFailed(requestCaptor.capture())
    }
    assertThat(requestCaptor.firstValue.failureReason)
      .isEqualTo(RawImpressionUploadModelLine.FailureReason.EVICTED_OUTPUT)
    assertThat(requestCaptor.firstValue.etag).isEqualTo("etag-up1")
  }

  @Test
  fun `non-memoized model line evicts only requested upload`(): Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up2")
            createTime = T2.toProtoTime()
          }
        }
      )
    stubModelLineRows("up1", "up2")
    whenever(rankIndexBlobService.listRankIndexBlobs(any()))
      .thenReturn(listRankIndexBlobsResponse {})
    whenever(modelLineService.getRawImpressionUploadModelLine(any()))
      .thenReturn(
        rawImpressionUploadModelLine {
          name = modelLineName("up1")
          cmmsModelLine = MODEL_LINE
          state = RawImpressionUploadModelLine.State.COMPLETED
          etag = "etag-up1"
        }
      )
    whenever(modelLineService.markRawImpressionUploadModelLineFailed(any()))
      .thenReturn(
        rawImpressionUploadModelLine { state = RawImpressionUploadModelLine.State.FAILED }
      )

    val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
    val result = finalizeAndEvict(plan, REASON)

    assertThat(plan.cascade.map { it.uploadName }).containsExactly(uploadName("up1"))
    assertThat(plan.memoizedModelLines).isEmpty()
    assertThat(plan.nonMemoizedModelLines).containsExactly(MODEL_LINE)
    assertThat(result.deletedSnapshots).isEqualTo(0)
  }

  @Test
  fun `planCorrection rejects a non-memoized replacement that completes during planning`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2")
              createTime = T2.toProtoTime()
              replacesRawImpressionUpload = uploadName("up1")
            }
          }
        )
      stubReplacementCompletingDuringPlanning("up1", "up2")
      whenever(rankIndexBlobService.listRankIndexBlobs(any()))
        .thenReturn(listRankIndexBlobsResponse {})

      val error =
        assertFailsWith<IllegalArgumentException> {
          evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
        }

      assertThat(error).hasMessageThat().contains("completed replacement rows")
      assertThat(error).hasMessageThat().contains(modelLineName("up2"))
    }

  @Test
  fun `correction plan includes completed superseding revisions`(): Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up2")
            createTime = T2.toProtoTime()
            replacesRawImpressionUpload = uploadName("up1")
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up3")
            createTime = T3.toProtoTime()
            replacesRawImpressionUpload = uploadName("up2")
          }
        }
      )
    stubModelLineRows("up1", "up2")
    whenever(rankIndexBlobService.listRankIndexBlobs(any()))
      .thenReturn(listRankIndexBlobsResponse {})

    val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

    assertThat(plan.badUploads).containsExactly(uploadName("up1"), uploadName("up2")).inOrder()
    assertThat(plan.cascade.map { it.recoveryAction }.distinct())
      .containsExactly(RawImpressionUploadModelLine.RecoveryAction.RECOVERY_ACTION_EDP_CORRECTION)
  }

  @Test
  fun `correction plan replaces only latest completed revision`(): Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
            doneBlobUri = "gs://raw/done"
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up2")
            createTime = T2.toProtoTime()
            doneBlobUri = "gs://raw/done"
            replacesRawImpressionUpload = uploadName("up1")
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up3")
            createTime = T3.toProtoTime()
            doneBlobUri = "gs://raw/done"
            replacesRawImpressionUpload = uploadName("up2")
            state = RawImpressionUpload.State.CORRECTION_REQUIRED
          }
        }
      )
    stubModelLineRows("up1", "up2")
    whenever(rankIndexBlobService.listRankIndexBlobs(any()))
      .thenReturn(listRankIndexBlobsResponse {})

    val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

    assertThat(plan.replacementTargets)
      .containsExactly(EvictUploader.RecoveryTarget(uploadName("up2"), listOf(MODEL_LINE)))
  }

  @Test
  fun `planCorrection rejects a memoized replacement that completes during planning`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2")
              createTime = T2.toProtoTime()
              replacesRawImpressionUpload = uploadName("up1")
            }
          }
        )
      stubReplacementCompletingDuringPlanning("up1", "up2")
      stubSnapshotRows("up1", "up2")

      val error =
        assertFailsWith<IllegalArgumentException> {
          evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
        }

      assertThat(error).hasMessageThat().contains("completed replacement rows")
      assertThat(error).hasMessageThat().contains(modelLineName("up2"))
    }

  @Test
  fun `memoized cascade includes every later row for the affected model line`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2")
              createTime = T2.toProtoTime()
            }
          }
        )
      stubModelLineRows("up1", "up2")
      stubSnapshotRows("up1")

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

      assertThat(plan.cascade.map { it.uploadName })
        .containsExactly(uploadName("up1"), uploadName("up2"))
        .inOrder()
    }

  @Test
  fun `correction scope excludes queued created rows from a memoized cascade`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up2")
              createTime = T2.toProtoTime()
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = modelLineName("up1")
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.COMPLETED
          }
          if (request.parent.endsWith("/rawImpressionUploads/-")) {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = modelLineName("up2")
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.CREATED
            }
          }
        }
      }
      stubSnapshotRows("up1")

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

      assertThat(plan.cascade.map { it.uploadName }).containsExactly(uploadName("up1"))
    }

  @Test
  fun `planCorrection discovers snapshots with one paginated wildcard lookup per model line`():
    Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up2")
            createTime = T2.toProtoTime()
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up3")
            createTime = T3.toProtoTime()
          }
        }
      )
    stubModelLineRows("up1", "up2", "up3")
    whenever(rankIndexBlobService.listRankIndexBlobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRankIndexBlobsRequest>(0)
      check(request.parent == "$DATA_PROVIDER/rawImpressionUploads/-")
      if (request.pageToken.isEmpty()) {
        listRankIndexBlobsResponse {
          rankIndexBlobs += rankIndexBlob {
            name = snapshotName("up1")
            blobType = RankIndexBlob.BlobType.SNAPSHOT
            cmmsModelLine = MODEL_LINE
          }
          nextPageToken = "page-2"
        }
      } else {
        listRankIndexBlobsResponse {
          rankIndexBlobs += rankIndexBlob {
            name = snapshotName("up2")
            blobType = RankIndexBlob.BlobType.SNAPSHOT
            cmmsModelLine = MODEL_LINE
          }
        }
      }
    }

    val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

    assertThat(plan.cascade.map { it.uploadName })
      .containsExactly(uploadName("up1"), uploadName("up2"), uploadName("up3"))
      .inOrder()
    val requests = argumentCaptor<ListRankIndexBlobsRequest>()
    verifyBlocking(rankIndexBlobService, times(2)) { listRankIndexBlobs(requests.capture()) }
    assertThat(requests.allValues.map { it.parent })
      .containsExactly(
        "$DATA_PROVIDER/rawImpressionUploads/-",
        "$DATA_PROVIDER/rawImpressionUploads/-",
      )
    assertThat(requests.allValues.map { it.pageToken }).containsExactly("", "page-2").inOrder()
    assertThat(requests.allValues.all { it.showDeleted }).isTrue()
  }

  @Test
  fun `one upload can mix memoized and non-memoized model lines`(): Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
          }
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up2")
            createTime = T2.toProtoTime()
          }
        }
      )
    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      val uploadIds =
        if (request.parent.endsWith("/rawImpressionUploads/-")) {
          listOf("up1", "up2")
        } else {
          listOf("up1", "up2").filter { uploadName(it) == request.parent }
        }
      val modelLines =
        if (request.filter.cmmsModelLine.isEmpty()) {
          listOf(MEMOIZED_MODEL_LINE, NON_MEMOIZED_MODEL_LINE)
        } else {
          listOf(request.filter.cmmsModelLine)
        }
      listRawImpressionUploadModelLinesResponse {
        for (uploadId in uploadIds) {
          for (cmmsModelLine in modelLines) {
            val id = if (cmmsModelLine == MEMOIZED_MODEL_LINE) "memoized" else "non-memoized"
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = modelLineName(uploadId, id)
              this.cmmsModelLine = cmmsModelLine
              state = RawImpressionUploadModelLine.State.COMPLETED
              etag = "etag-$uploadId-$id"
            }
          }
        }
      }
    }
    whenever(rankIndexBlobService.listRankIndexBlobs(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRankIndexBlobsRequest>(0)
      if (request.filter.cmmsModelLine != MEMOIZED_MODEL_LINE) {
        listRankIndexBlobsResponse {}
      } else {
        val uploadIds =
          if (request.parent.endsWith("/rawImpressionUploads/-")) {
            listOf("up1", "up2")
          } else {
            listOf("up1", "up2").filter { uploadName(it) == request.parent }
          }
        listRankIndexBlobsResponse {
          for (uploadId in uploadIds) {
            rankIndexBlobs += rankIndexBlob {
              name = snapshotName(uploadId, "memoized")
              blobType = RankIndexBlob.BlobType.SNAPSHOT
              cmmsModelLine = MEMOIZED_MODEL_LINE
            }
          }
        }
      }
    }
    whenever(modelLineService.getRawImpressionUploadModelLine(any())).thenAnswer { invocation ->
      val request =
        invocation.getArgument<
          org.wfanet.measurement.edpaggregator.v1alpha.GetRawImpressionUploadModelLineRequest
        >(
          0
        )
      rawImpressionUploadModelLine {
        name = request.name
        cmmsModelLine =
          if (request.name.endsWith("/memoized")) MEMOIZED_MODEL_LINE else NON_MEMOIZED_MODEL_LINE
        state = RawImpressionUploadModelLine.State.COMPLETED
        etag = "etag-${request.name}"
      }
    }
    whenever(modelLineService.markRawImpressionUploadModelLineFailed(any()))
      .thenReturn(
        rawImpressionUploadModelLine { state = RawImpressionUploadModelLine.State.FAILED }
      )
    whenever(rankIndexBlobService.deleteRankIndexBlob(any())).thenReturn(rankIndexBlob {})

    val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
    val result = finalizeAndEvict(plan, REASON)

    assertThat(plan.memoizedModelLines).containsExactly(MEMOIZED_MODEL_LINE)
    assertThat(plan.nonMemoizedModelLines).containsExactly(NON_MEMOIZED_MODEL_LINE)
    assertThat(plan.cascade.map { it.modelLineName })
      .containsExactly(
        modelLineName("up1", "memoized"),
        modelLineName("up1", "non-memoized"),
        modelLineName("up2", "memoized"),
      )
    assertThat(result.failedModelLines).hasSize(3)
    assertThat(result.deletedSnapshots).isEqualTo(2)
  }

  @Test
  fun `planCorrection accepts unrelated processing work and leaves draining to execution`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("active")
              createTime = T2.toProtoTime()
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name =
              if (request.filter.stateInList.isNotEmpty()) {
                modelLineName("active")
              } else {
                modelLineName("up1")
              }
            cmmsModelLine =
              if (request.filter.stateInList.isNotEmpty()) {
                "modelProviders/mp1/modelSuites/ms1/modelLines/unrelated"
              } else {
                MODEL_LINE
              }
            state =
              if (request.filter.stateInList.isNotEmpty()) {
                RawImpressionUploadModelLine.State.LABELING
              } else {
                RawImpressionUploadModelLine.State.COMPLETED
              }
            etag = "etag-1"
          }
        }
      }
      stubSnapshotRows()

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

      assertThat(plan.badUploads).containsExactly(uploadName("up1"))
      val requests = argumentCaptor<ListRawImpressionUploadModelLinesRequest>()
      verifyBlocking(modelLineService, times(3)) {
        listRawImpressionUploadModelLines(requests.capture())
      }
      val queued = requests.allValues.single { it.filter.stateInList.isNotEmpty() }
      assertThat(queued.parent).isEqualTo("$DATA_PROVIDER/rawImpressionUploads/-")
      assertThat(queued.filter.stateInList)
        .containsExactly(
          RawImpressionUploadModelLine.State.CREATED,
          RawImpressionUploadModelLine.State.POOL_ASSIGNING,
          RawImpressionUploadModelLine.State.RANKING,
          RawImpressionUploadModelLine.State.LABELING,
        )
    }

  @Test
  fun `planCorrection includes active work with provisional exact URI scope`(): Unit = runBlocking {
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
          }
        }
      )
    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      listRawImpressionUploadModelLinesResponse {
        rawImpressionUploadModelLines += rawImpressionUploadModelLine {
          name = modelLineName("up1")
          cmmsModelLine = MODEL_LINE
          state =
            if (request.filter.stateInList.isNotEmpty()) {
              RawImpressionUploadModelLine.State.LABELING
            } else {
              RawImpressionUploadModelLine.State.COMPLETED
            }
          etag = "etag-1"
        }
      }
    }
    stubSnapshotRows()
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(
        listRawImpressionUploadFilesResponse {
          rawImpressionUploadFiles += rawImpressionUploadFile {
            name = "${uploadName("up1")}/files/input"
            blobUri = "gs://raw/input.parquet"
            eventDate = date {
              year = 2026
              month = 7
              day = 1
            }
          }
        }
      )

    val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

    assertThat(plan.cascade.map { it.modelLineName }).containsExactly(modelLineName("up1"))
    assertThat(plan.outputManifestsFinalized).isFalse()
    assertThat(plan.cascade.single().labeledOutputManifest.blobsList).hasSize(2)
    assertThat(plan.cascade.single().labeledOutputManifest.blobsList.all { !it.hasGeneration() })
      .isTrue()
    val provisionalError =
      assertFailsWith<IllegalArgumentException> { evictUploader.evict(plan, REASON) {} }
    assertThat(provisionalError).hasMessageThat().contains("provisional")

    whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
      val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
      if (request.filter.stateInList.isNotEmpty()) {
        listRawImpressionUploadModelLinesResponse {}
      } else {
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name = modelLineName("up1")
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.COMPLETED
            etag = "etag-2"
          }
        }
      }
    }
    for (blob in plan.cascade.single().labeledOutputManifest.blobsList) {
      blobGenerations[blob.blobUri] = 7L
    }

    val finalized = evictUploader.finalizeOutputManifests(plan)

    assertThat(finalized.outputManifestsFinalized).isTrue()
    assertThat(finalized.cascade.single().labeledOutputManifest.blobsList.map { it.generation })
      .containsExactly(7L, 7L)
  }

  @Test
  fun `planCorrection rejects active non-memoized work with overlapping output`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("active")
              createTime = T2.toProtoTime()
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any())).thenAnswer { invocation ->
        val request = invocation.getArgument<ListRawImpressionUploadModelLinesRequest>(0)
        listRawImpressionUploadModelLinesResponse {
          rawImpressionUploadModelLines += rawImpressionUploadModelLine {
            name =
              if (request.filter.stateInList.isNotEmpty()) {
                modelLineName("active")
              } else {
                modelLineName("up1")
              }
            cmmsModelLine = MODEL_LINE
            state =
              if (request.filter.stateInList.isNotEmpty()) {
                RawImpressionUploadModelLine.State.LABELING
              } else {
                RawImpressionUploadModelLine.State.COMPLETED
              }
            etag = "etag-1"
          }
        }
      }
      stubSnapshotRows()
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenReturn(
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              name = "${uploadName("up1")}/files/shared"
              blobUri = "gs://raw/shared.parquet"
              eventDate = date {
                year = 2026
                month = 7
                day = 1
              }
            }
          }
        )

      val error =
        assertFailsWith<IllegalArgumentException> {
          evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
        }

      assertThat(error).hasMessageThat().contains("omits active model-line work")
      assertThat(error).hasMessageThat().contains(modelLineName("active"))
    }

  @Test
  fun `planCorrection accepts output waiting for availability synchronization`(): Unit =
    runBlocking {
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
              doneBlobUri = "gs://raw/up1/done"
              doneBlobGeneration = 1L
            }
          }
        )
      whenever(modelLineService.listRawImpressionUploadModelLines(any()))
        .thenReturn(
          listRawImpressionUploadModelLinesResponse {
            rawImpressionUploadModelLines += rawImpressionUploadModelLine {
              name = modelLineName("up1")
              cmmsModelLine = MODEL_LINE
              state = RawImpressionUploadModelLine.State.AVAILABILITY_SYNCING
              etag = "etag-up1"
            }
          }
        )
      stubSnapshotRows("up1")

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)

      assertThat(plan.cascade.map { it.modelLineName }).containsExactly(modelLineName("up1"))
    }

  @Test
  fun `evict soft deletes metadata and removes output and sidecar but retains raw input`(): Unit =
    runBlocking {
      val rawBlobUri = "gs://raw-bucket/day/file.parquet"
      val eventDate = LocalDate.of(2026, 7, 1)
      val outputKey = LabeledImpressionsBlobKeys.forInput(rawBlobUri, MODEL_LINE, eventDate)
      val outputUri = "$LABELED_IMPRESSIONS_BLOB_PREFIX/$outputKey"
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
          }
        )
      stubModelLineRows("up1")
      whenever(rankIndexBlobService.listRankIndexBlobs(any()))
        .thenReturn(listRankIndexBlobsResponse {})
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenReturn(
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              name = "${uploadName("up1")}/files/file1"
              blobUri = rawBlobUri
              this.eventDate = date {
                year = eventDate.year
                month = eventDate.monthValue
                day = eventDate.dayOfMonth
              }
            }
          }
        )
      whenever(impressionMetadataService.listImpressionMetadata(any()))
        .thenReturn(
          listImpressionMetadataResponse {
            impressionMetadata += impressionMetadata {
              name = "$DATA_PROVIDER/impressionMetadata/im1"
              blobUri = "$outputUri.metadata.binpb"
              modelLine = MODEL_LINE
              state = org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata.State.ACTIVE
            }
          }
        )
      whenever(modelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          rawImpressionUploadModelLine {
            name = modelLineName("up1")
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.COMPLETED
            etag = "etag-up1"
          }
        )
      whenever(modelLineService.markRawImpressionUploadModelLineFailed(any()))
        .thenReturn(
          rawImpressionUploadModelLine { state = RawImpressionUploadModelLine.State.FAILED }
        )

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
      val result = finalizeAndEvict(plan, REASON)

      assertThat(result.deletedImpressionMetadata).isEqualTo(1)
      assertThat(result.deletedOutputBlobs).isEqualTo(2)
      assertThat(deletedBlobUris).containsExactly("$outputUri.metadata.binpb", outputUri).inOrder()
      assertThat(deletedBlobVersions)
        .containsExactly(
          "$outputUri.metadata.binpb" to DEFAULT_GENERATION,
          outputUri to DEFAULT_GENERATION,
        )
        .inOrder()
      val requestCaptor = argumentCaptor<ListImpressionMetadataRequest>()
      verifyBlocking(impressionMetadataService) { listImpressionMetadata(requestCaptor.capture()) }
      assertThat(requestCaptor.firstValue.filter.blobUrisList)
        .containsExactly("$outputUri.metadata.binpb")
      assertThat(requestCaptor.firstValue.pageSize).isEqualTo(1000)
      assertThat(requestCaptor.firstValue.showDeleted).isTrue()
    }

  @Test
  fun `evict removes deterministic outputs before metadata has been registered`(): Unit =
    runBlocking {
      val rawBlobUri = "gs://raw-bucket/day/file.parquet"
      val eventDate = LocalDate.of(2026, 7, 1)
      val outputKey = LabeledImpressionsBlobKeys.forInput(rawBlobUri, MODEL_LINE, eventDate)
      val outputUri = "$LABELED_IMPRESSIONS_BLOB_PREFIX/$outputKey"
      whenever(uploadService.listRawImpressionUploads(any()))
        .thenReturn(
          listRawImpressionUploadsResponse {
            rawImpressionUploads += rawImpressionUpload {
              name = uploadName("up1")
              createTime = T1.toProtoTime()
            }
          }
        )
      stubModelLineRows("up1")
      whenever(rankIndexBlobService.listRankIndexBlobs(any()))
        .thenReturn(listRankIndexBlobsResponse {})
      whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
        .thenReturn(
          listRawImpressionUploadFilesResponse {
            rawImpressionUploadFiles += rawImpressionUploadFile {
              name = "${uploadName("up1")}/files/file1"
              blobUri = rawBlobUri
              this.eventDate = date {
                year = eventDate.year
                month = eventDate.monthValue
                day = eventDate.dayOfMonth
              }
            }
          }
        )
      whenever(modelLineService.getRawImpressionUploadModelLine(any()))
        .thenReturn(
          rawImpressionUploadModelLine {
            name = modelLineName("up1")
            cmmsModelLine = MODEL_LINE
            state = RawImpressionUploadModelLine.State.COMPLETED
            etag = "etag-up1"
          }
        )
      whenever(modelLineService.markRawImpressionUploadModelLineFailed(any()))
        .thenReturn(
          rawImpressionUploadModelLine { state = RawImpressionUploadModelLine.State.FAILED }
        )

      val plan = evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
      val result = finalizeAndEvict(plan, REASON)

      assertThat(result.deletedImpressionMetadata).isEqualTo(0)
      assertThat(result.deletedOutputBlobs).isEqualTo(2)
      assertThat(deletedBlobUris).containsExactly("$outputUri.metadata.binpb", outputUri).inOrder()
    }

  @Test
  fun `evict rejects a changed output generation before mutating state`(): Unit = runBlocking {
    val rawBlobUri = "gs://raw-bucket/day/file.parquet"
    val eventDate = LocalDate.of(2026, 7, 1)
    val outputKey = LabeledImpressionsBlobKeys.forInput(rawBlobUri, MODEL_LINE, eventDate)
    val outputUri = "$LABELED_IMPRESSIONS_BLOB_PREFIX/$outputKey"
    whenever(uploadService.listRawImpressionUploads(any()))
      .thenReturn(
        listRawImpressionUploadsResponse {
          rawImpressionUploads += rawImpressionUpload {
            name = uploadName("up1")
            createTime = T1.toProtoTime()
          }
        }
      )
    stubModelLineRows("up1")
    whenever(rankIndexBlobService.listRankIndexBlobs(any()))
      .thenReturn(listRankIndexBlobsResponse {})
    whenever(rawImpressionUploadFileService.listRawImpressionUploadFiles(any()))
      .thenReturn(
        listRawImpressionUploadFilesResponse {
          rawImpressionUploadFiles += rawImpressionUploadFile {
            name = "${uploadName("up1")}/files/file1"
            blobUri = rawBlobUri
            this.eventDate = date {
              year = eventDate.year
              month = eventDate.monthValue
              day = eventDate.dayOfMonth
            }
          }
        }
      )

    val plan =
      evictUploader.finalizeOutputManifests(
        evictUploader.planCorrection(listOf(uploadName("up1")), cutoffTime = T0)
      )
    blobGenerations[outputUri] = DEFAULT_GENERATION + 1L

    val error = assertFailsWith<IllegalStateException> { evictUploader.evict(plan, REASON) {} }

    assertThat(error).hasMessageThat().contains("changed after plan approval")
    assertThat(deletedBlobVersions).isEmpty()
    verifyBlocking(modelLineService, never()) { markRawImpressionUploadModelLineFailed(any()) }
    verifyBlocking(rankIndexBlobService, never()) { deleteRankIndexBlob(any()) }
    verifyBlocking(impressionMetadataService, never()) { batchDeleteImpressionMetadata(any()) }
  }

  companion object {
    private const val DATA_PROVIDER = "dataProviders/dp1"
    private const val LABELED_IMPRESSIONS_BLOB_PREFIX = "gs://output-bucket/prefix"
    private const val MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/ml1"
    private const val MEMOIZED_MODEL_LINE = "modelProviders/mp1/modelSuites/ms1/modelLines/memoized"
    private const val NON_MEMOIZED_MODEL_LINE =
      "modelProviders/mp1/modelSuites/ms1/modelLines/non-memoized"
    private const val REASON = "bad data"
    private const val DEFAULT_GENERATION = 100L
    private val T0: Instant = Instant.parse("2026-06-30T00:00:00Z")
    private val T1: Instant = Instant.parse("2026-07-01T00:00:00Z")
    private val T2: Instant = Instant.parse("2026-07-02T00:00:00Z")
    private val T3: Instant = Instant.parse("2026-07-03T00:00:00Z")
    private val T4: Instant = Instant.parse("2026-07-04T00:00:00Z")
    private val T5: Instant = Instant.parse("2026-07-05T00:00:00Z")
  }
}
