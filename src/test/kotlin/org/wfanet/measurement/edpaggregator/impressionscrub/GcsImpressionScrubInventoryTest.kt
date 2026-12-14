// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import com.google.api.gax.paging.Page
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Bucket
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Timestamp
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Rule
import org.junit.Test
import org.mockito.kotlin.mock
import org.mockito.kotlin.verifyNoInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ListRankIndexBlobsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.listRankIndexBlobsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rankIndexBlob
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile

class GcsImpressionScrubInventoryTest {
  private val storage: Storage = mock()
  private var complete = true
  private var rankPages = listOf<List<RankIndexBlob>>()
  private val metadataCalls = CopyOnWriteArrayList<String>()
  private val metadataReadThrottler =
    object : Throttler {
      override suspend fun <T> onReady(block: suspend () -> T): T {
        metadataCalls += "permit"
        return block()
      }
    }

  @get:Rule
  val metadata =
    GrpcTestServerRule(logAllRequests = false) {
      addService(
        object : RankIndexBlobServiceCoroutineImplBase() {
          override suspend fun listRankIndexBlobs(request: ListRankIndexBlobsRequest) =
            listRankIndexBlobsResponse {
              check(request.parent == "$PROVIDER/rawImpressionUploads/-")
              metadataCalls += "ranks:${request.showDeleted}:${request.pageToken}"
              val page = request.pageToken.toIntOrNull() ?: 0
              rankIndexBlobs +=
                rankPages[page].filter { request.showDeleted || !it.hasDeleteTime() }
              if (page < rankPages.lastIndex) nextPageToken = (page + 1).toString()
            }
        }
      )
      addService(
        object : RawImpressionUploadServiceCoroutineImplBase() {
          override suspend fun listRawImpressionUploads(request: ListRawImpressionUploadsRequest) =
            listRawImpressionUploadsResponse {
              metadataCalls += "uploads:${request.pageToken}"
              if (request.pageToken.isEmpty()) {
                rawImpressionUploads += rawImpressionUpload {
                  name = "$PROVIDER/rawImpressionUploads/upload"
                  registrationComplete = complete
                }
                nextPageToken = "next-upload"
              }
            }
        }
      )
      addService(
        object : RawImpressionUploadFileServiceCoroutineImplBase() {
          override suspend fun listRawImpressionUploadFiles(
            request: ListRawImpressionUploadFilesRequest
          ) = listRawImpressionUploadFilesResponse {
            metadataCalls += "files:${request.pageToken}"
            if (request.pageToken.isEmpty()) {
              if (!request.parent.endsWith("/-")) {
                for (generation in listOf(5L, 9L)) {
                  rawImpressionUploadFiles += rawImpressionUploadFile {
                    blobUri = "gs://fixture/raw/file.parquet"
                    blobGeneration = generation
                  }
                }
              }
              nextPageToken = "next-file"
            }
          }
        }
      )
    }

  @Test
  fun `inventory refuses a missing archived generation even when the live generation is registered`() {
    val live = blob(9L)
    val versions: Page<Blob> = mock()
    whenever(versions.iterateAll()).thenReturn(listOf(live))
    val softDeleted: Page<Blob> = mock()
    whenever(softDeleted.iterateAll()).thenReturn(emptyList())
    val prefix = Storage.BlobListOption.prefix("raw/")
    whenever(storage.list("fixture", prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(versions)
    whenever(storage.list("fixture", prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(softDeleted)
    whenever(storage.get(BlobId.of("fixture", "raw/file.parquet"))).thenReturn(live)
    val inventory = inventory()

    val failure =
      assertFailsWith<IllegalStateException> { runBlocking { inventory.plannedFiles() } }
    assertThat(failure)
      .hasMessageThat()
      .isEqualTo("A registered archived impression generation is missing or unreadable")

    assertThat(metadataCalls)
      .containsExactly(
        "permit",
        "uploads:",
        "permit",
        "files:",
        "permit",
        "files:next-file",
        "permit",
        "uploads:next-upload",
      )
      .inOrder()

    val archived = blob(5L)
    whenever(storage.get(BlobId.of("fixture", "raw/file.parquet", 5L))).thenReturn(archived)
    assertThat(runBlocking { inventory.plannedFiles() }.single().pinned).containsExactly(5L)
  }

  @Test
  fun `inventory refuses an incomplete upload manifest`() {
    complete = false
    val inventory = inventory()
    val failure =
      assertFailsWith<IllegalStateException> { runBlocking { inventory.plannedFiles() } }
    assertThat(failure)
      .hasMessageThat()
      .isEqualTo("A raw impression upload is still registering files")
  }

  @Test
  fun `inventory accepts an absent soft delete policy on an independently verified bucket`() =
    runBlocking<Unit> {
      val live = blob(9L)
      val archived = blob(5L)
      val versions: Page<Blob> = mock()
      whenever(versions.iterateAll()).thenReturn(listOf(live, archived))
      val prefix = Storage.BlobListOption.prefix("raw/")
      whenever(storage.list("fixture", prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(versions)
      whenever(storage.list("fixture", prefix, Storage.BlobListOption.softDeleted(true)))
        .thenThrow(StorageException(400, "No soft delete policy"))
      val bucket: Bucket = mock()
      whenever(storage.get("fixture")).thenReturn(bucket)
      whenever(storage.get(BlobId.of("fixture", "raw/file.parquet"))).thenReturn(live)
      whenever(storage.get(BlobId.of("fixture", "raw/file.parquet", 5L))).thenReturn(archived)

      assertThat(inventory(setOf("fixture")).plannedFiles().single().pinned).containsExactly(5L)
    }

  @Test
  fun `streaming inventory waits for a permit for every metadata page`() = runBlocking {
    val empty: Page<Blob> = mock()
    whenever(empty.iterateAll()).thenReturn(emptyList())
    val prefix = Storage.BlobListOption.prefix("raw/")
    whenever(storage.list("fixture", prefix)).thenReturn(empty)
    whenever(storage.list("fixture", prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(empty)
    whenever(storage.list("fixture", prefix, Storage.BlobListOption.softDeleted(true)))
      .thenReturn(empty)

    assertThat(inventory().streamRawFileFamilies().toList()).isEmpty()

    assertThat(metadataCalls)
      .containsExactly("permit", "files:", "permit", "files:next-file")
      .inOrder()
  }

  @Test
  fun `streaming inventory skips soft delete listing only for independently verified buckets`() =
    runBlocking<Unit> {
      val empty: Page<Blob> = mock()
      whenever(empty.iterateAll()).thenReturn(emptyList())
      val prefix = Storage.BlobListOption.prefix("raw/")
      whenever(storage.list("fixture", prefix)).thenReturn(empty)
      whenever(storage.list("fixture", prefix, Storage.BlobListOption.versions(true)))
        .thenReturn(empty)
      whenever(storage.list("fixture", prefix, Storage.BlobListOption.softDeleted(true)))
        .thenThrow(StorageException(400, "No soft delete policy"))
      val bucket: Bucket = mock()
      whenever(storage.get("fixture")).thenReturn(bucket)

      assertThat(inventory(setOf("fixture")).streamRawFileFamilies().toList()).isEmpty()
      assertFailsWith<StorageException> { inventory().streamRawFileFamilies().toList() }
    }

  @Test
  fun `rank preflight validates all active model lines using paged metadata alone`() =
    runBlocking<Unit> {
      rankPages =
        listOf(
          listOf(rank("a", MODEL_LINE_A)),
          listOf(rank("b", MODEL_LINE_B), rank("c", "retired", retired = true)),
        )
      val inventory = inventory(purgeRankMaps = true)
      val versions: GcsImpressionScrubVersions = mock()

      assertThat(inventory.firstUnmappedRankModelLine(setOf(MODEL_LINE_A, MODEL_LINE_B), versions))
        .isNull()
      assertThat(metadataCalls)
        .containsExactly("permit", "ranks:false:", "permit", "ranks:false:1")
        .inOrder()
      verifyNoInteractions(storage, versions)
    }

  @Test
  fun `rank preflight stops on an unmapped active model line`() =
    runBlocking<Unit> {
      rankPages =
        listOf(
          listOf(rank("a", MODEL_LINE_A)),
          listOf(rank("b", MODEL_LINE_B)),
          listOf(rank("c", MODEL_LINE_A)),
        )
      val inventory = inventory(purgeRankMaps = true)
      val versions: GcsImpressionScrubVersions = mock()

      assertThat(inventory.firstUnmappedRankModelLine(setOf(MODEL_LINE_A), versions))
        .isEqualTo(MODEL_LINE_B)
      assertThat(metadataCalls)
        .containsExactly("permit", "ranks:false:", "permit", "ranks:false:1")
        .inOrder()
      verifyNoInteractions(storage, versions)
    }

  @Test
  fun `rank preflight requires a mapping for a retired rank when preserving recoverable archives`() =
    runBlocking<Unit> {
      rankPages = listOf(listOf(rank("b", MODEL_LINE_B, retired = true)))
      val inventory =
        inventory(purgeRankMaps = true, archiveAction = ArchivedFilesAction.PURGE_ARCHIVED_FILES)
      val versions: GcsImpressionScrubVersions = mock()
      whenever(versions.hasRetiredRankVersions(RETIRED_RANK_URI, null)).thenReturn(true)

      assertThat(inventory.firstUnmappedRankModelLine(emptySet(), versions)).isEqualTo(MODEL_LINE_B)
      assertThat(metadataCalls).containsExactly("permit", "ranks:true:").inOrder()
    }

  @Test
  fun `rank preflight checks saved archives for retired registrations`() =
    runBlocking<Unit> {
      rankPages = listOf(listOf(rank("b", MODEL_LINE_B, retired = true)))
      val inventory =
        inventory(purgeRankMaps = true, archiveAction = ArchivedFilesAction.PURGE_ARCHIVED_FILES)
      val versions: GcsImpressionScrubVersions = mock()
      val archive = "gs://fixture/archives/ranks/saved-b"
      whenever(versions.hasRetiredRankVersions(RETIRED_RANK_URI, null)).thenReturn(false)
      whenever(versions.archiveUris("gs://fixture/archives/ranks")).thenReturn(emptyFlow())

      assertThat(inventory.firstUnmappedRankModelLine(emptySet(), versions)).isNull()

      whenever(versions.archiveUris("gs://fixture/archives/ranks")).thenReturn(flowOf(archive))
      whenever(versions.currentArchive(archive))
        .thenReturn(
          GcsImpressionScrubVersions.Archive(
            ScrubObjectVersion(archive, 7),
            mapOf(GcsImpressionScrubVersions.ARCHIVE_ORIGIN to "$RETIRED_RANK_URI#3"),
          )
        )
      assertThat(inventory.firstUnmappedRankModelLine(emptySet(), versions)).isEqualTo(MODEL_LINE_B)
    }

  private fun inventory(
    verifiedBuckets: Set<String> = emptySet(),
    purgeRankMaps: Boolean = false,
    archiveAction: ArchivedFilesAction = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
  ) =
    GcsImpressionScrubInventory(
      scope =
        ImpressionScrubScope.ReferenceBuckets(
          dataProvider = PROVIDER,
          column = "bucket",
          purgeRankMaps = purgeRankMaps,
          archiveAction = archiveAction,
        ),
      source = ObjectPrefix("fixture", "raw"),
      staging = ObjectPrefix("fixture", "stage"),
      storage = storage,
      uploads = RawImpressionUploadServiceCoroutineStub(metadata.channel),
      files = RawImpressionUploadFileServiceCoroutineStub(metadata.channel),
      ranks = RankIndexBlobServiceCoroutineStub(metadata.channel),
      rankSource = ObjectPrefix("fixture", "ranks"),
      eventIdColumns = emptySet(),
      verifiedNoSoftDeletedCopies = verifiedBuckets,
      archives = ObjectPrefix("fixture", "archives"),
      metadataReadThrottler = metadataReadThrottler,
    )

  private fun rank(id: String, modelLine: String, retired: Boolean = false) = rankIndexBlob {
    name = "$PROVIDER/rawImpressionUploads/upload/rankIndexBlobs/$id"
    blobUri = "gs://fixture/ranks/$id"
    cmmsModelLine = modelLine
    if (retired) deleteTime = Timestamp.newBuilder().setSeconds(1).build()
  }

  private fun blob(generation: Long): Blob {
    val blob: Blob = mock()
    whenever(blob.bucket).thenReturn("fixture")
    whenever(blob.name).thenReturn("raw/file.parquet")
    whenever(blob.generation).thenReturn(generation)
    return blob
  }

  companion object {
    private const val PROVIDER = "dataProviders/edp"
    private const val MODEL_LINE_A = "modelProviders/mp/modelSuites/ms/modelLines/a"
    private const val MODEL_LINE_B = "modelProviders/mp/modelSuites/ms/modelLines/b"
    private const val RETIRED_RANK_URI = "gs://fixture/ranks/b"
  }
}
