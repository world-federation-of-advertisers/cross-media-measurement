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

package org.wfanet.measurement.edpaggregator.tools

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.StorageException
import com.google.common.truth.Truth.assertThat
import org.junit.Assert.assertThrows
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import picocli.CommandLine

class ImpressionScrubCommandTest {
  @get:Rule val temporaryFolder = TemporaryFolder()
  private val storage: Storage = mock()
  private val id = BlobId.of("test-staging", "test-prefix/edp/request")
  private val current: Blob = mock()

  @Test
  fun `stages plaintext and ciphertext byte for byte`() {
    whenever(storage.create(any<BlobInfo>(), any<ByteArray>(), any<Storage.BlobTargetOption>()))
      .thenReturn(current)
    val plaintext = "vid\n12345\n".encodeToByteArray()
    val ciphertext = byteArrayOf(0, -1, 24, 32, 0, 4)

    assertThat(stageImpressionScrubFile(storage, id, input(plaintext), InputFormat.PLAINTEXT))
      .isSameInstanceAs(current)
    assertThat(stageImpressionScrubFile(storage, id, input(ciphertext), InputFormat.EDP_KMS))
      .isSameInstanceAs(current)

    val contents = argumentCaptor<ByteArray>()
    verify(storage, times(2))
      .create(any<BlobInfo>(), contents.capture(), eq(Storage.BlobTargetOption.doesNotExist()))
    assertThat(contents.firstValue).isEqualTo(plaintext)
    assertThat(contents.secondValue).isEqualTo(ciphertext)
  }

  @Test
  fun `only identical staged bytes may reuse a request ID`() {
    val existingId = BlobId.of(id.bucket, id.name, 17L)
    val plaintext = "vid\n12345\n".encodeToByteArray()
    whenever(storage.create(any<BlobInfo>(), any<ByteArray>(), any<Storage.BlobTargetOption>()))
      .thenThrow(StorageException(412, "Object exists"))
    whenever(storage.get(id)).thenReturn(current)
    whenever(current.size).thenReturn(plaintext.size.toLong())
    whenever(current.blobId).thenReturn(existingId)
    whenever(storage.readAllBytes(existingId, Storage.BlobSourceOption.generationMatch()))
      .thenReturn(plaintext)

    assertThat(stageImpressionScrubFile(storage, id, input(plaintext), InputFormat.PLAINTEXT))
      .isSameInstanceAs(current)
    assertThrows(IllegalArgumentException::class.java) {
      stageImpressionScrubFile(
        storage,
        id,
        input("vid\n98765\n".encodeToByteArray()),
        InputFormat.PLAINTEXT,
      )
    }
  }

  @Test
  fun `requires exactly one scrub target`() {
    val options =
      arrayOf(
        "--tls-cert-file=cert.pem",
        "--tls-key-file=key.pem",
        "--cert-collection-file=roots.pem",
        "--secure-computation-public-api-target=localhost:8443",
        "--data-provider=dataProviders/edp1",
        "--input-file=ids.csv",
        "--input-format=plaintext",
        "--staging-prefix=gs://sample/staging",
        "--request-id=2dad4cd7-007b-4e64-a59b-e3b2ecad109e",
      )
    val column = "--reference-bucket-column=reference_bucket"
    val removedModelFlag = "--model-line=modelProviders/mp/modelSuites/ms/modelLines/ml"

    val purgeArchives = "--purge-archived-files"
    val deleteArchives = "--delete-archived-files"
    assertThrows(CommandLine.MissingParameterException::class.java) {
      CommandLine(ImpressionScrubCommand()).parseArgs(*options, column)
    }
    CommandLine(ImpressionScrubCommand())
      .parseArgs(*options, column, "--purge-rank-maps", purgeArchives)
    CommandLine(ImpressionScrubCommand()).parseArgs(*options, column, purgeArchives)
    CommandLine(ImpressionScrubCommand()).parseArgs(*options, column, deleteArchives)
    assertThrows(CommandLine.MutuallyExclusiveArgsException::class.java) {
      CommandLine(ImpressionScrubCommand())
        .parseArgs(*options, column, purgeArchives, deleteArchives)
    }
    assertThrows(CommandLine.ParameterException::class.java) {
      CommandLine(ImpressionScrubCommand())
        .parseArgs(*options, column, purgeArchives, removedModelFlag)
    }
    assertThrows(CommandLine.ParameterException::class.java) {
      CommandLine(ImpressionScrubCommand()).parseArgs(*options, deleteArchives)
    }
  }

  private fun input(contents: ByteArray) =
    temporaryFolder.newFile().apply { writeBytes(contents) }.toPath()
}
