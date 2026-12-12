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
import com.google.cloud.storage.Storage
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Timestamp
import java.time.Instant
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Rule
import org.junit.Test
import org.mockito.kotlin.mock
import org.mockito.kotlin.verifyNoInteractions
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.grpc.testing.GrpcTestServerRule
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.edpaggregator.impressionscrub.GcsImpressionScrubFiles.ObjectPrefix
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadFilesRequest
import org.wfanet.measurement.edpaggregator.v1alpha.ListRawImpressionUploadsRequest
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
  private var inventoryPermits = 0
  private val throttler =
    object : Throttler {
      override suspend fun <T> onReady(block: suspend () -> T): T {
        inventoryPermits++
        return block()
      }
    }
  private var complete = true
  private val fileRequests = mutableListOf<ListRawImpressionUploadFilesRequest>()
  private var unknownLateGeneration = false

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
            fileRequests += request
            val interval = request.filter.createTimeIn
            val generations =
              when {
                interval.hasStartTime() && unknownLateGeneration -> listOf(11L)
                interval.hasStartTime() -> listOf(5L, 9L)
                interval.hasEndTime() && request.pageToken.isEmpty() -> {
                  nextPageToken = "older"
                  listOf(5L)
                }
                interval.hasEndTime() -> listOf(9L)
                else -> listOf(5L, 9L)
              }
            for (generation in generations) {
              rawImpressionUploadFiles += rawImpressionUploadFile {
                blobUri = "gs://fixture/raw/file.parquet"
                blobGeneration = generation
                sizeBytes = generation * 10
                if (interval.hasStartTime() && !unknownLateGeneration) {
                  sourceBlobCreateTime =
                    Timestamp.newBuilder().setSeconds(if (generation == 5L) 10 else 30).build()
                }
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
    val prefix = Storage.BlobListOption.prefix("raw/")
    whenever(storage.list("fixture", prefix, Storage.BlobListOption.versions(true)))
      .thenReturn(versions)
    whenever(storage.get(BlobId.of("fixture", "raw/file.parquet"))).thenReturn(live)
    val inventory = inventory()

    val failure =
      assertThrows(IllegalStateException::class.java) { runBlocking { inventory.plannedFiles() } }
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
      assertThrows(IllegalStateException::class.java) { runBlocking { inventory.plannedFiles() } }
    assertThat(failure)
      .hasMessageThat()
      .isEqualTo("A raw impression upload is still registering files")
  }

  @Test
  fun `planning pages through exact registrations without touching GCS`() =
    runBlocking<Unit> {
      val files = inventory().registeredBefore(Instant.ofEpochSecond(20)).toList()
      assertThat(inventoryPermits).isEqualTo(2)
      assertThat(files.map { it.version.generation to it.sizeBytes })
        .containsExactly(5L to 50L, 9L to 90L)
        .inOrder()
      assertThat(fileRequests.map { it.pageToken }).containsExactly("", "older").inOrder()
      assertThat(fileRequests.map { it.filter.createTimeIn.endTime.seconds })
        .containsExactly(20L, 20L)
      verifyNoInteractions(storage)
    }

  @Test
  fun `cutover only queries late registrations and skips verified new uploads`() =
    runBlocking<Unit> {
      val files = inventory().registeredDuringDeletion(Instant.ofEpochSecond(20)).toList()
      assertThat(files.map { it.generation }).containsExactly(5L)
      assertThat(fileRequests.single().filter.createTimeIn.startTime.seconds).isEqualTo(20L)
      verifyNoInteractions(storage)
    }

  @Test
  fun `a late registration with unknown time and missing generation fails closed`() {
    unknownLateGeneration = true
    val failure =
      assertThrows(IllegalStateException::class.java) {
        runBlocking { inventory().registeredDuringDeletion(Instant.ofEpochSecond(20)).toList() }
      }
    assertThat(failure).hasMessageThat().contains("registered impression generation is missing")
  }

  private fun inventory() =
    GcsImpressionScrubInventory(
      ImpressionScrubScope.ReferenceBuckets(
        PROVIDER,
        "bucket",
        purgeRankMaps = false,
        archiveAction = ArchivedFilesAction.DELETE_ARCHIVED_FILES,
      ),
      ObjectPrefix("fixture", "raw"),
      ObjectPrefix("fixture", "stage"),
      storage,
      RawImpressionUploadServiceCoroutineStub(metadata.channel),
      RawImpressionUploadFileServiceCoroutineStub(metadata.channel),
      ranks = mock(),
      rankSource = null,
      eventIdColumns = emptySet(),
      metadataReadThrottler = throttler,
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
