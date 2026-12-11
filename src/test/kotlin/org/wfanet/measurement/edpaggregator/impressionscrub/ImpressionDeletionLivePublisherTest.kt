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

import com.google.common.truth.Truth.assertThat
import java.time.LocalDate
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction.DELETE_ARCHIVED_FILES

class ImpressionDeletionLivePublisherTest {
  @Test
  fun reusesReceiptForUnchangedFileAndRestagesChangedGeneration() =
    runBlocking<Unit> {
      val first = family("a", 1)
      val stagedFirst = version(first).copy(uri = "gs://staging/first", generation = 101)
      val oldSecond = family("b", 2)
      val stagedOldSecond = version(oldSecond).copy(uri = "gs://staging/second", generation = 102)
      val currentSecond = family("b", 3)
      val prepared = mutableListOf<ScrubObjectVersion>()
      val files =
        object : ImpressionScrubFiles {
          override suspend fun readIdFile(request: ImpressionScrubRequest) =
            "reference_bucket\nexample\n".encodeToByteArray()

          override suspend fun stageParquet(
            original: ScrubObjectVersion,
            scope: ImpressionScrubScope.ReferenceBuckets,
            buckets: Set<String>,
            attempt: ImpressionScrubAttempt,
          ): ScrubObjectVersion {
            prepared += original
            return original.copy(uri = "gs://staging/delta", generation = 103)
          }
        }
      val manifestStorage =
        object : ImpressionDeletionManifests.Objects {
          private val values = mutableMapOf<String, ByteArray>()

          override suspend fun read(key: String): ByteArray? = values[key]

          override suspend fun create(key: String, value: ByteArray): ByteArray =
            values.getOrPut(key) { value }
        }
      val manifests = ImpressionDeletionManifests(manifestStorage)
      val plan = manifests.seal(1, ImpressionDeletionBatchConfiguration(), flowOf(first, oldSecond))
      val stagedBatch = manifests.loadBatch(plan, 0)
      manifests.recordReceipt(
        plan,
        stagedBatch,
        listOf(
          StagedReplacement(version(first), stagedFirst),
          StagedReplacement(version(oldSecond), stagedOldSecond),
        ),
      )

      val published = mutableListOf<Pair<ScrubObjectVersion, ScrubObjectVersion>>()
      val session =
        object : ImpressionScrubCatalog.Session {
          override val eventIdColumns = emptySet<String>()

          override fun activeFiles() = emptyFlow<ScrubObjectVersion>()

          override suspend fun publish(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ) {
            error("Batch publication needs exact generation checks")
          }

          override suspend fun purgeRetiredVersions(): Long =
            error("This test only publishes live files")

          override suspend fun publishIfCurrent(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ): Boolean {
            if (original == version(oldSecond)) return false
            published += original to replacement
            return true
          }
        }
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/sample",
            "bucket",
            false,
            DELETE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://input/sample", 1),
          InputFormat.PLAINTEXT,
        )
      ImpressionDeletionLivePublisher(files, 2)
        .publish(
          request,
          ImpressionScrubAttempt(request, 1),
          plan,
          manifests,
          flowOf(first, currentSecond),
          session,
        )

      assertThat(prepared).containsExactly(version(currentSecond))
      assertThat(published)
        .containsExactly(
          version(currentSecond) to ScrubObjectVersion("gs://staging/delta", 103),
          version(first) to stagedFirst,
        )
        .inOrder()
    }

  private fun family(path: String, generation: Long) =
    ImpressionScrubFileFamily(
      "gs://raw/scope/$path.parquet",
      LocalDate.of(2026, 12, 2),
      Generation(generation, 100),
      emptyList(),
    )

  private fun version(family: ImpressionScrubFileFamily) =
    ScrubObjectVersion(family.uri, requireNotNull(family.live).number)
}
