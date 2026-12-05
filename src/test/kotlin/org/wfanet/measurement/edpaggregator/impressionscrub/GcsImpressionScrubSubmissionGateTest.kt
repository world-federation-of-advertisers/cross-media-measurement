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

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import com.google.protobuf.Timestamp
import java.security.MessageDigest
import java.util.Base64
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction
import org.wfanet.measurement.edpaggregator.v1alpha.impressionScrubParams
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.CreateWorkItemRequest
import org.wfanet.measurement.securecomputation.controlplane.v1alpha.WorkItem

class GcsImpressionScrubSubmissionGateTest {
  private val storage: Storage = mock()
  private val gate = GcsImpressionScrubSubmissionGate(storage, "fixture", "requests")
  private val marker = BlobId.of("fixture", "requests-deletion-control/edp")
  private var current: Blob? = null
  private var nextMetageneration = 1L

  init {
    whenever(storage.get(marker)).thenAnswer { current }
    whenever(
        storage.create(
          any<BlobInfo>(),
          any<ByteArray>(),
          eq(Storage.BlobTargetOption.doesNotExist()),
        )
      )
      .thenAnswer {
        check(current == null)
        save(it.getArgument(0))
      }
    whenever(
        storage.update(
          any<BlobInfo>(),
          eq(Storage.BlobTargetOption.generationMatch(17L)),
          any<Storage.BlobTargetOption>(),
        )
      )
      .thenAnswer {
        assertThat(it.getArgument<Storage.BlobTargetOption>(2))
          .isEqualTo(Storage.BlobTargetOption.metagenerationMatch(nextMetageneration - 1))
        save(it.getArgument(0))
      }
  }

  @Test
  fun `second request is blocked until the first succeeds and an old message cannot use the new gate`() {
    val first = submission("first", 21)
    val second = submission("second", 22)
    var predecessor: WorkItem? = null
    suspend fun lookup(name: String): WorkItem? {
      assertThat(name).isEqualTo("workItems/first")
      return predecessor
    }

    runBlocking { gate.reserve(first, ::lookup) }
    for (state in
      listOf(null, WorkItem.State.QUEUED, WorkItem.State.RUNNING, WorkItem.State.FAILED)) {
      predecessor = state?.let { previous(first, it) }
      val failure =
        assertThrows(IllegalStateException::class.java) {
          runBlocking { gate.reserve(second, ::lookup) }
        }
      assertThat(failure).hasMessageThat().contains("must succeed")
      runBlocking { checkActive(first) }
    }
    // A lost submission response is retried using the same reservation.
    runBlocking {
      gate.reserve(first) { error("No predecessor lookup expected for an exact retry") }
    }

    predecessor = previous(first, WorkItem.State.SUCCEEDED)
    runBlocking {
      gate.reserve(second, ::lookup)
      checkActive(second)
    }
    assertThrows(IllegalStateException::class.java) { runBlocking { checkActive(first) } }
    assertThrows(IllegalStateException::class.java) {
      runBlocking { checkActive(second, name = "workItems/not-the-reserved-work-item") }
    }
  }

  @Test
  fun `a concurrent reservation cannot bypass a failed predecessor check`() {
    val first = submission("first", 21)
    val second = submission("second", 22)
    val competitor = submission("third", 23)
    runBlocking { gate.reserve(first) { null } }
    whenever(
        storage.update(
          any<BlobInfo>(),
          eq(Storage.BlobTargetOption.generationMatch(17L)),
          any<Storage.BlobTargetOption>(),
        )
      )
      .thenAnswer {
        val attempt = it.getArgument<BlobInfo>(0)
        val won =
          BlobInfo.newBuilder(marker)
            .setMetadata(
              attempt.metadata.orEmpty() +
                mapOf(
                  "edpa-deletion-work-item" to "workItems/third",
                  "edpa-deletion-params-sha256" to
                    Base64.getUrlEncoder()
                      .withoutPadding()
                      .encodeToString(
                        MessageDigest.getInstance("SHA-256")
                          .digest(competitor.workItem.workItemParams.toByteArray())
                      ),
                )
            )
            .build()
        save(won)
        throw StorageException(412, "metageneration changed")
      }
    val blocked =
      assertThrows(IllegalStateException::class.java) {
        runBlocking {
          gate.reserve(second) { name ->
            when (name) {
              "workItems/first" -> previous(first, WorkItem.State.SUCCEEDED)
              "workItems/third" -> previous(competitor, WorkItem.State.RUNNING)
              else -> error("Unexpected predecessor")
            }
          }
        }
      }
    assertThat(blocked).hasMessageThat().contains("workItems/third")
  }

  private fun save(info: BlobInfo): Blob {
    val record: Blob = mock()
    whenever(record.blobId).thenReturn(BlobId.of(marker.bucket, marker.name, 17L))
    whenever(record.generation).thenReturn(17L)
    whenever(record.metageneration).thenReturn(nextMetageneration++)
    whenever(record.metadata).thenReturn(info.metadata)
    current = record
    return record
  }

  private suspend fun checkActive(
    item: CreateWorkItemRequest,
    name: String = "workItems/" + item.workItemId,
  ) {
    val params = item.workItem.workItemParams
    gate.checkActive(name, ImpressionScrubWorkItems.parse(params), params)
  }

  private fun previous(request: CreateWorkItemRequest, state: WorkItem.State): WorkItem =
    request.workItem.toBuilder().setName("workItems/" + request.workItemId).setState(state).build()

  private fun submission(id: String, generation: Long) =
    ImpressionScrubWorkItems.createRequest(
      id,
      impressionScrubParams {
        dataProvider = "dataProviders/edp"
        referenceBucketColumn = "bucket"
        inputFormat = InputFormat.PLAINTEXT
      },
      ScrubObjectVersion("gs://fixture/requests/edp/$id", generation),
      Timestamp.newBuilder().setSeconds(1).build(),
      ArchivedFilesAction.DELETE_ARCHIVED_FILES,
    )
}
