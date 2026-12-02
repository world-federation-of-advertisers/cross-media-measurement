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
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertThrows
import org.junit.Test
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verifyBlocking
import org.mockito.kotlin.whenever
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.Publication
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RetainedFile
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubPublicationStore.RetiredOnlyFile
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubParams.InputFormat
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionScrubRequestParams.ArchivedFilesAction

class GcsImpressionScrubCatalogTest {
  @Test
  fun `reconciles a prepared publication before a retry scans or purges the scope`() =
    runBlocking<Unit> {
      val old = ScrubObjectVersion("gs://test/raw/object", 11L)
      val staged = ScrubObjectVersion("gs://staging/scrubbed", 21L)
      val installed = old.copy(generation = 16L)
      val unchanged = ScrubObjectVersion("gs://test/raw/unchanged", 10L)
      val retiredOnly = "gs://test/raw/retired-only"
      val request =
        ImpressionScrubRequest(
          ImpressionScrubScope.ReferenceBuckets(
            "dataProviders/edp",
            "bucket",
            false,
            ArchivedFilesAction.DELETE_ARCHIVED_FILES,
          ),
          ScrubObjectVersion("gs://staging/edp/input", 24L),
          InputFormat.PLAINTEXT,
        )
      val versions: GcsImpressionScrubVersions = mock()
      whenever(versions.publish(old, staged)).thenReturn(installed)
      whenever(versions.reconcile(old, staged)).thenReturn(installed)
      whenever(versions.purgeRetired(installed, emptySet())).thenReturn(0L)
      whenever(versions.purgeRetired(unchanged, setOf(9L))).thenReturn(1L)

      whenever(versions.purgeRetiredOnly(retiredOnly, emptySet())).thenReturn(2L)

      val store = Store(old, unchanged, retiredOnly)
      val prefix = "gs://staging/private-stage"
      val attempt = ImpressionScrubAttempt(request, 1)
      val catalog = GcsImpressionScrubCatalog(store, versions, stagingPrefixFor = { prefix })
      assertThrows(IllegalStateException::class.java) {
        runBlocking { catalog.withScope(request, attempt) { it.publish(old, staged) } }
      }
      assertThat(store.active).isEqualTo(old)
      assertThat(store.prepared).isEqualTo(Publication(old, staged))
      verifyBlocking(versions, never()) {
        purgeStagedReplacements(prefix + "/" + attempt.operationId, 1)
      }

      store.gateBlocked = true
      val pinned =
        assertThrows(IllegalStateException::class.java) {
          runBlocking {
            catalog.withScope(request, attempt) { error("Must recheck before processing files") }
          }
        }
      assertThat(pinned).hasMessageThat().isEqualTo("Still pinned")
      assertThat(store.prepared).isNull()
      store.gateBlocked = false
      catalog.withScope(request, attempt) {
        assertThat(it.activeFiles().single()).isEqualTo(installed)
        assertThat(store.prepared).isNull()
        assertThat(it.purgeRetiredVersions()).isEqualTo(3L)
      }

      verifyBlocking(versions) { purgeStagedReplacements(prefix + "/" + attempt.operationId, 1) }
      verifyBlocking(versions) { publish(old, staged) }
      verifyBlocking(versions) { reconcile(old, staged) }
      verifyBlocking(versions) { purgeRetired(installed, emptySet()) }
      verifyBlocking(versions) { purgeRetired(unchanged, setOf(9L)) }
      verifyBlocking(versions) { purgeRetiredOnly(retiredOnly, emptySet()) }
    }

  private class Store(
    var active: ScrubObjectVersion,
    val unchanged: ScrubObjectVersion,
    val retiredOnly: String,
  ) : ImpressionScrubPublicationStore, ImpressionScrubPublicationStore.Scope {
    var prepared: Publication? = null
    var gateBlocked = false
    private var failFirstCommit = true
    override val eventIdColumns: Set<String> = setOf("event_id")

    override suspend fun withFencedScope(
      request: ImpressionScrubRequest,
      attempt: ImpressionScrubAttempt,
      block: suspend (ImpressionScrubPublicationStore.Scope) -> Unit,
    ) = block(this)

    override fun activeFiles() = listOf(active).asFlow()

    override fun pendingPublications() =
      listOfNotNull(prepared)
        .also { check(it.isNotEmpty() || !gateBlocked) { "Still pinned" } }
        .asFlow()

    override suspend fun prepare(publication: Publication) {
      check(prepared == null && publication.original == active)
      prepared = publication
    }

    override suspend fun commit(publication: Publication, published: ScrubObjectVersion) {
      check(publication == prepared)
      if (failFirstCommit) {
        failFirstCommit = false
        error("Catalog commit was unavailable")
      }
      active = published
      prepared = null
    }

    override fun retainedFiles() =
      listOf(RetainedFile(active, emptySet()), RetainedFile(unchanged, setOf(9L))).asFlow()

    override fun retiredOnlyFiles() = listOf(RetiredOnlyFile(retiredOnly, emptySet())).asFlow()
  }
}
