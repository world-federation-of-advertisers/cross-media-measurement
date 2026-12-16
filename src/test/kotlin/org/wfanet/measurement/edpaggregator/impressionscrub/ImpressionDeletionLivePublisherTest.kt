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
import java.util.concurrent.ConcurrentLinkedQueue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionManifests.StagedReplacement
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat

class ImpressionDeletionLivePublisherTest {
  @Test
  fun reusesReceiptsAndScansOnlyLateRegistrations() =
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
      val manifestStorage = MemoryImpressionDeletionManifestObjects()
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
          ImpressionScrubScope.ReferenceBuckets("dataProviders/sample", "bucket", false),
          ScrubObjectVersion("gs://input/sample", 1),
          InputFormat.PLAINTEXT,
        )
      ImpressionDeletionLivePublisher(files, 2, maxPublicationsInParallel = 1)
        .publish(
          request,
          ImpressionScrubAttempt(request, 1),
          plan,
          manifests,
          flowOf(version(currentSecond)),
          stillRegistered = { it.filterNot { file -> file == version(oldSecond) }.toSet() },
          session = session,
        )

      assertThat(prepared).containsExactly(version(currentSecond))
      assertThat(published)
        .containsExactly(
          version(first) to stagedFirst,
          version(currentSecond) to ScrubObjectVersion("gs://staging/delta", 103),
        )
        .inOrder()
    }

  @Test
  fun `publishes different names concurrently and serializes generations of one name`() =
    runBlocking<Unit> {
      val first = family("a", 1)
      val next = family("a", 2)
      val peer = family("b", 3)
      val originals = listOf(first, next, peer)
      val manifests = ImpressionDeletionManifests(MemoryImpressionDeletionManifestObjects())
      val plan =
        manifests.seal(1, ImpressionDeletionBatchConfiguration(), flowOf(first, next, peer))
      manifests.recordReceipt(
        plan,
        manifests.loadBatch(plan, 0),
        originals.mapIndexed { index, file ->
          StagedReplacement(version(file), ScrubObjectVersion("gs://staging/$index", 100L + index))
        },
      )

      val firstStarted = CompletableDeferred<Unit>()
      val peerStarted = CompletableDeferred<Unit>()
      val firstFinished = CompletableDeferred<Unit>()
      val published = ConcurrentLinkedQueue<ScrubObjectVersion>()
      val session =
        object : ImpressionScrubCatalog.Session {
          override val eventIdColumns = emptySet<String>()

          override suspend fun publishIfCurrent(
            original: ScrubObjectVersion,
            replacement: ScrubObjectVersion,
          ): Boolean {
            published.add(original)
            when (original) {
              version(first) -> {
                firstStarted.complete(Unit)
                peerStarted.await()
                firstFinished.complete(Unit)
              }
              version(peer) -> {
                firstStarted.await()
                peerStarted.complete(Unit)
              }
              version(next) -> check(firstFinished.isCompleted)
              else -> error("Unexpected version $original")
            }
            return true
          }
        }
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets("dataProviders/sample", "bucket", false),
          ScrubObjectVersion("gs://input/sample", 1),
          InputFormat.PLAINTEXT,
        )
      withTimeout(5000L) {
        ImpressionDeletionLivePublisher(
            object : ImpressionScrubFiles {
              override suspend fun readIdFile(request: ImpressionScrubRequest): ByteArray =
                error("The saved receipts should not need to read the CSV")

              override suspend fun stageParquet(
                original: ScrubObjectVersion,
                scope: ImpressionScrubScope.ReferenceBuckets,
                buckets: Set<String>,
                attempt: ImpressionScrubAttempt,
              ): ScrubObjectVersion? = error("The saved receipts should not need to stage files")
            },
            maxFilesInParallel = 1,
            maxPublicationsInParallel = 2,
          )
          .publish(
            request,
            ImpressionScrubAttempt(request, 1),
            plan,
            manifests,
            emptyFlow(),
            stillRegistered = { it.toSet() },
            session = session,
          )
      }
      assertThat(published).containsExactly(version(first), version(next), version(peer))
      assertThat(published.filter { it.uri == first.version.uri })
        .containsExactly(version(first), version(next))
        .inOrder()
    }

  private fun family(path: String, generation: Long) =
    RegisteredImpressionFile(ScrubObjectVersion("gs://raw/scope/$path.parquet", generation), 100)

  private fun version(file: RegisteredImpressionFile) = file.version
}
