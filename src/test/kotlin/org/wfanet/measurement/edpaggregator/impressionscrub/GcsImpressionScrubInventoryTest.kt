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
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.junit.Rule
import org.junit.Test
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest
import org.wfanet.measurement.edpaggregator.v1alpha.RankIndexBlobServiceGrpcKt.RankIndexBlobServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadFileServiceGrpcKt.RawImpressionUploadFileServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineImplBase
import org.wfanet.measurement.edpaggregator.v1alpha.RawImpressionUploadServiceGrpcKt.RawImpressionUploadServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadFilesResponse
import org.wfanet.measurement.edpaggregator.v1alpha.listRawImpressionUploadsResponse
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUpload
import org.wfanet.measurement.edpaggregator.v1alpha.rawImpressionUploadFile

class GcsImpressionScrubInventoryTest {
  private val storage: Storage = mock()
  private var complete = true

  @get:Rule
  val metadata =
    GrpcTestServerRule(logAllRequests = false) {
      addService(
        object : RawImpressionUploadServiceCoroutineImplBase() {
          override suspend fun listRawImpressionUploads(request: ListRawImpressionUploadsRequest) =
            listRawImpressionUploadsResponse {
              rawImpressionUploads += rawImpressionUpload {
                name = "$PROVIDER/rawImpressionUploads/upload"
                registrationComplete = complete
              }
            }
        }
      )
      addService(
        object : RawImpressionUploadFileServiceCoroutineImplBase() {
          override suspend fun listRawImpressionUploadFiles(
            request: ListRawImpressionUploadFilesRequest
          ) = listRawImpressionUploadFilesResponse {
            for (generation in listOf(5L, 9L)) {
              rawImpressionUploadFiles += rawImpressionUploadFile {
                blobUri = "gs://fixture/raw/file.parquet"
                blobGeneration = generation
              }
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

  private fun inventory(verifiedBuckets: Set<String> = emptySet()) =
    GcsImpressionScrubInventory(
      scope =
        ImpressionScrubScope.ReferenceBuckets(
          dataProvider = PROVIDER,
          column = "bucket",
          purgeRankMaps = false,
          archiveAction = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
        ),
      source = ObjectPrefix("fixture", "raw"),
      staging = ObjectPrefix("fixture", "stage"),
      storage = storage,
      uploads = RawImpressionUploadServiceCoroutineStub(metadata.channel),
      files = RawImpressionUploadFileServiceCoroutineStub(metadata.channel),
      ranks = RankIndexBlobServiceCoroutineStub(metadata.channel),
      rankSource = null,
      eventIdColumns = emptySet(),
      verifiedNoSoftDeletedCopies = verifiedBuckets,
    )

  private fun blob(generation: Long): Blob {
    val blob: Blob = mock()
    whenever(blob.bucket).thenReturn("fixture")
    whenever(blob.name).thenReturn("raw/file.parquet")
    whenever(blob.generation).thenReturn(generation)
    return blob
  }

  companion object {
    private const val PROVIDER = "dataProviders/edp"
  }
}
