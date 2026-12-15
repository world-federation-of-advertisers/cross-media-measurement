// Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling

import com.google.api.gax.paging.Page
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import java.time.Instant
import java.time.ZoneOffset
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever

class GcsVidIntermediateCleanupStoreTest {
  @Test
  fun replacementGenerationIsNotTheDeleteTarget() {
    val storage = mock<Storage>()
    val original = BlobId.of("data", "upload/name", 5L)
    val replacement = BlobId.of("data", "upload/name", 6L)
    val precondition = Storage.BlobSourceOption.generationMatch(5L)
    whenever(storage.delete(original, precondition)).thenReturn(true, false)
    val store = GcsVidIntermediateCleanupStore(storage, "checkpoint", false)
    val archived = mock<Blob>()
    whenever(archived.name).thenReturn(original.name)
    whenever(archived.generation).thenReturn(5L)
    whenever(archived.createTimeOffsetDateTime).thenReturn(Instant.EPOCH.atOffset(ZoneOffset.UTC))
    val page = mock<Page<Blob>>()
    val sibling = mock<Blob>()
    whenever(sibling.name).thenReturn(original.name + "-suffix")
    whenever(page.values).thenReturn(listOf(archived), listOf(sibling))
    whenever(
        storage.list(
          "data",
          Storage.BlobListOption.prefix(original.name),
          Storage.BlobListOption.versions(true),
          Storage.BlobListOption.pageSize(1),
        )
      )
      .thenReturn(page)
    val candidate = checkNotNull(store.findGeneration("data", original.name))
    assertThat(store.findGeneration("data", original.name)).isNull()
    assertThat(store.delete("data", candidate)).isTrue()
    assertThat(store.delete("data", candidate)).isFalse()
    verify(storage, never()).delete(eq(replacement), any<Storage.BlobSourceOption>())
    verify(storage, never())
      .delete(eq(BlobId.of("data", original.name)), any<Storage.BlobSourceOption>())
  }

  @Test
  fun staleCheckpointCannotOverwriteAnotherInvocation() {
    val storage = mock<Storage>()
    val condition = Storage.BlobTargetOption.generationMatch(17L)
    whenever(storage.create(any<BlobInfo>(), any<ByteArray>(), eq(condition)))
      .thenThrow(StorageException(412, "precondition"))
    GcsVidIntermediateCleanupStore(storage, "checkpoint", false)
      .saveCursor("partition", IntermediateCursor("old", 17L), "next")
    verify(storage).create(any<BlobInfo>(), any<ByteArray>(), eq(condition))
  }
}
