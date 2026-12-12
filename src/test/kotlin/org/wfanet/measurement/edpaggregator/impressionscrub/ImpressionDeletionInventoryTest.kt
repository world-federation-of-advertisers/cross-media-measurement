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
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.api.metrics.MeterProvider
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import java.time.Instant
import java.time.LocalDate
import kotlin.test.assertFailsWith
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionInventory.ListedGeneration
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionInventory.Registration
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionDeletionInventory.View
import org.wfanet.measurement.edpaggregator.impressionscrub.ImpressionScrubFileFamily.Generation

class ImpressionDeletionInventoryTest {
  @Test
  fun `all exact generations travel together using the live event date`() =
    runBlocking<Unit> {
      val result =
        inventory(
            live = listOf(ListedGeneration(A, 4, 400)),
            versioned =
              listOf(
                ListedGeneration(A, 4, 400),
                ListedGeneration(A, 3, 300),
                ListedGeneration(B, 2, 200),
              ),
            softDeleted = listOf(ListedGeneration(A, 1, 100), ListedGeneration(C, 5, 90)),
            registered = listOf(Registration(A, 3, DAY.minusDays(1)), Registration(A, 4, DAY)),
          )
          .list()
          .toList()

      assertThat(result)
        .containsExactly(
          ImpressionScrubFileFamily(
            A,
            DAY,
            Generation(4, 400),
            listOf(Generation(1, 100, true), Generation(3, 300)),
            pinnedArchivedGenerations = setOf(3L),
          ),
          ImpressionScrubFileFamily(B, null, null, listOf(Generation(2, 200))),
          ImpressionScrubFileFamily(C, null, null, listOf(Generation(5, 90, true))),
        )
        .inOrder()
    }

  @Test
  fun `cutoff includes old versions even under a new live object but skips new uploads and archives`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val after = cutoff.plusSeconds(1)
      val before = cutoff.minusSeconds(1)
      val newLiveAtOldPath = ListedGeneration(A, 1, 400, after)
      val old = ListedGeneration(A, 400, 100, cutoff)
      val newArchive = ListedGeneration(A, 2, 200, after)
      val unregisteredNewLive = ListedGeneration(B, 5, 100, after)
      val unregisteredOldLive = ListedGeneration(C, 10, 100, before)
      val result =
        inventory(
            live = listOf(newLiveAtOldPath, unregisteredNewLive),
            versioned = listOf(newLiveAtOldPath, old, newArchive, unregisteredNewLive),
            softDeleted = listOf(ListedGeneration(A, 3, 300, after)),
            registered = listOf(Registration(A, 400, DAY, registeredAt = before)),
          )
          .list(cutoff)
          .toList()
      assertThat(result)
        .containsExactly(
          ImpressionScrubFileFamily(
            A,
            null,
            null,
            listOf(Generation(400, 100)),
            pinnedArchivedGenerations = setOf(400L),
          )
        )
      assertFailsWith<IllegalStateException> {
        inventory(
            live = listOf(unregisteredOldLive),
            versioned = listOf(unregisteredOldLive),
            registered = emptyList(),
          )
          .list(cutoff)
          .collect {}
      }
      Unit
    }

  @Test
  fun `an exact archived generation stays pinned despite a newer registration timestamp`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val later = cutoff.plusSeconds(1)
      val archived = ListedGeneration(A, 3, 300, cutoff.minusSeconds(1))
      val result =
        inventory(
            live = emptyList(),
            versioned = listOf(archived),
            registered = listOf(Registration(A, 3, DAY, later, later)),
          )
          .list(cutoff)
          .toList()

      val family = result.single()
      assertThat(family.live).isNull()
      assertThat(family.archived).containsExactly(Generation(3, 300))
      assertThat(family.pinnedArchivedGenerations).containsExactly(3L)
    }

  @Test
  fun `a later registration outside the storage listing does not invalidate the old snapshot`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val old = ListedGeneration(A, 1, 100, cutoff.minusSeconds(1))
      val later = cutoff.plusSeconds(1)
      val result =
        inventory(
            live = listOf(old),
            versioned = listOf(old),
            registered =
              listOf(
                Registration(A, 1, DAY, registeredAt = cutoff),
                Registration(B, 2, DAY, registeredAt = later, sourceCreatedAt = later),
              ),
          )
          .list(cutoff)
          .toList()
      assertThat(result)
        .containsExactly(ImpressionScrubFileFamily(A, DAY, Generation(1, 100), emptyList()))
    }

  @Test
  fun `a newer soft-deleted generation is outside the cutoff even for a legacy registration`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val newer = cutoff.plusSeconds(1)
      val result =
        inventory(
            live = emptyList(),
            versioned = listOf(ListedGeneration(A, 1, 100, cutoff)),
            softDeleted = listOf(ListedGeneration(A, 2, 200, newer)),
            registered =
              listOf(
                Registration(A, 1, DAY, registeredAt = cutoff),
                Registration(A, 2, DAY, registeredAt = newer),
              ),
          )
          .list(cutoff)
          .toList()

      val family = result.single()
      assertThat(family.archived).containsExactly(Generation(1, 100))
      assertThat(family.pinnedArchivedGenerations).containsExactly(1L)
    }

  @Test
  fun `unregistered generations created after the cutoff do not count as inventory anomalies`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { provider ->
        val newLive = ListedGeneration(A, 1, 100, cutoff.plusSeconds(1))
        val newArchive = ListedGeneration(B, 2, 200, cutoff.plusSeconds(1))
        val result =
          inventory(
              live = listOf(newLive),
              versioned = listOf(newLive, newArchive),
              registered = emptyList(),
              meter = provider.get("test"),
            )
            .list(cutoff)
            .toList()

        assertThat(result).isEmpty()
        assertThat(reader.counterValues()).isEmpty()
      }
    }

  @Test
  fun `does not count a registration twice when an earlier family moves to a later page`() =
    runBlocking<Unit> {
      val cutoff = Instant.parse("2026-12-03T17:00:00Z")
      val later = cutoff.plusSeconds(1)
      val original = ListedGeneration(A, 3, 100, cutoff)
      val relocated = ListedGeneration("gs://z-managed/edp/a.parquet", 7, 100, later)
      // Fill a registration lookup so that the managed location is reconciled on a later page.
      val fillers =
        (1..500).map { ListedGeneration("gs://raw/edp/filler-$it.parquet", 1, 100, later) }
      val moved = mutableSetOf<ScrubObjectVersion>()
      val source =
        ImpressionDeletionInventory(
          objects =
            ImpressionDeletionInventory.Objects { view, start, end ->
              val entries =
                when (view) {
                  View.LIVE -> fillers + relocated
                  View.VERSIONED -> fillers + original + relocated
                  View.SOFT_DELETED -> emptyList()
                }
              entries
                .sortedBy { it.uri }
                .filter { (start == null || it.uri >= start) && (end == null || it.uri < end) }
                .iterator()
            },
          registrations =
            object : ImpressionDeletionInventory.Registrations {
              override fun list(uris: List<String>): Flow<Registration> {
                val entry = if (moved.isEmpty()) original else relocated
                return if (uris.isEmpty() || entry.uri in uris)
                  flowOf(Registration(entry.uri, entry.generation, DAY, registeredAt = cutoff))
                else flowOf()
              }
            },
        )
      val emitted = mutableListOf<ImpressionScrubFileFamily>()
      source.list(cutoff, moved::contains).collect { family ->
        emitted += family
        moved.add(ScrubObjectVersion(relocated.uri, relocated.generation))
      }
      assertThat(emitted.single().pinnedArchivedGenerations).containsExactly(original.generation)
    }

  @Test
  fun `inventory discovers an unregistered archive that becomes soft deleted during listing`() =
    runBlocking<Unit> {
      for (visibleInVersioned in listOf(false, true)) {
        var moved = false
        val archive = ListedGeneration(B, 2, 200)
        val source =
          ImpressionDeletionInventory(
            objects =
              ImpressionDeletionInventory.Objects { view, _, _ ->
                when (view) {
                  View.LIVE -> emptyList<ListedGeneration>().iterator()
                  View.VERSIONED ->
                    sequence {
                        yield(ListedGeneration(A, 1, 100))
                        if (visibleInVersioned) yield(archive)
                        moved = true
                      }
                      .iterator()
                  View.SOFT_DELETED -> listOfNotNull(archive.takeIf { moved }).iterator()
                }
              },
            registrations =
              object : ImpressionDeletionInventory.Registrations {
                override fun list(uris: List<String>): Flow<Registration> =
                  emptyList<Registration>().asFlow()
              },
          )

        val result = source.list().toList()

        assertThat(result.single { it.uri == B }.archived)
          .containsExactly(Generation(2, 200, isSoftDeleted = true))
      }
    }

  @Test
  fun `unregistered archive only files are counted once regardless of number of generations`() =
    runBlocking<Unit> {
      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { provider ->
        val active = ListedGeneration(A, 4, 400)

        val result =
          inventory(
              live = listOf(active),
              versioned = listOf(active, ListedGeneration(B, 3, 300)),
              softDeleted = listOf(ListedGeneration(B, 2, 200)),
              registered = listOf(Registration(A, 4, DAY)),
              meter = provider.get("test"),
            )
            .list()
            .toList()

        assertThat(result.map { it.uri }).containsExactly(A, B)
        assertThat(reader.counterValues())
          .containsExactly("edpa.impression_deletion.unregistered_archive_only_raw_files", 1L)
      }
    }

  @Test
  fun `unregistered live files are counted before inventory stops`() =
    runBlocking<Unit> {
      val reader = InMemoryMetricReader.create()
      SdkMeterProvider.builder().registerMetricReader(reader).build().use { provider ->
        val live = listOf(ListedGeneration(A, 1, 100), ListedGeneration(B, 2, 200))
        val inventory =
          inventory(
            live = live,
            versioned = live + ListedGeneration(C, 3, 300),
            registered = emptyList(),
            meter = provider.get("test"),
          )

        assertFailsWith<IllegalStateException> { inventory.list().collect {} }

        assertThat(reader.counterValues())
          .containsExactly(
            "edpa.impression_deletion.unregistered_live_raw_files",
            2L,
            "edpa.impression_deletion.unregistered_archive_only_raw_files",
            1L,
          )
      }
    }

  @Test
  fun `a changed live generation cannot be accepted using an older registration`() =
    runBlocking<Unit> {
      val active = ListedGeneration(A, 2, 200)
      assertFailsWith<IllegalStateException> {
        inventory(
            live = listOf(active),
            versioned = listOf(active, ListedGeneration(A, 1, 100)),
            registered = listOf(Registration(A, 1, DAY)),
          )
          .list()
          .collect {}
      }
    }

  @Test
  fun `a missing registered object fails validation even if none of its versions appear`() =
    runBlocking<Unit> {
      val active = ListedGeneration(A, 2, 200)
      assertFailsWith<IllegalStateException> {
        inventory(
            live = listOf(active),
            versioned = listOf(active),
            registered = listOf(Registration(A, 2, DAY), Registration(B, 1, DAY)),
          )
          .list()
          .collect {}
      }
    }

  @Test
  fun `registration lookups stay bounded by the number of object families`() =
    runBlocking<Unit> {
      val entries =
        (1..1207).map {
          ListedGeneration(
            "gs://bucket/" + it.toString().padStart(4, '0') + ".parquet",
            it.toLong(),
            100,
          )
        }
      val lookups = mutableListOf<List<String>>()
      val result =
        inventory(
            live = entries,
            versioned = entries,
            registered = entries.map { Registration(it.uri, it.generation, DAY) },
            lookups = lookups,
          )
          .list()
          .toList()

      assertThat(result.map { it.uri }).containsExactlyElementsIn(entries.map { it.uri }).inOrder()
      assertThat(lookups.map { it.size }).containsExactly(500, 500, 207, 0).inOrder()
    }

  private fun InMemoryMetricReader.counterValues(): Map<String, Long> =
    collectAllMetrics().associate { it.name to it.longSumData.points.single().value }

  @Test
  fun `reports new or promoted generations for restaging at cutover`() =
    runBlocking<Unit> {
      val previouslyLive = Generation(4, 400)
      val previouslyArchived = Generation(3, 300)
      val softDeleted = Generation(6, 600, isSoftDeleted = true)
      val unchanged = ImpressionScrubFileFamily(C, DAY, Generation(2, 200), emptyList())
      val baseline =
        flowOf(
          ImpressionScrubFileFamily(A, DAY, previouslyLive, listOf(previouslyArchived)),
          unchanged,
        )
      val latest =
        flowOf(
          ImpressionScrubFileFamily(
            A,
            DAY,
            previouslyArchived,
            listOf(previouslyLive, softDeleted),
          ),
          ImpressionScrubFileFamily(B, DAY, Generation(7, 700), emptyList()),
          unchanged,
        )

      assertThat(baseline.unstagedImpressionGenerations(latest).toList())
        .containsExactly(
          UnstagedImpressionGeneration(ScrubObjectVersion(A, 3), false, false),
          UnstagedImpressionGeneration(ScrubObjectVersion(A, 6), true, true),
          UnstagedImpressionGeneration(ScrubObjectVersion(B, 7), false, false),
        )
        .inOrder()
    }

  @Test
  fun `planning sizes do not affect which generations need another scan`() =
    runBlocking<Unit> {
      val recorded = ImpressionScrubFileFamily(A, DAY, Generation(2, 0), listOf(Generation(1, 0)))
      val listed = recorded.copy(live = Generation(2, 200), archived = listOf(Generation(1, 100)))

      assertThat(flowOf(recorded).unstagedImpressionGenerations(flowOf(listed)).toList()).isEmpty()
    }

  private fun inventory(
    live: List<ListedGeneration>,
    versioned: List<ListedGeneration>,
    softDeleted: List<ListedGeneration> = emptyList(),
    registered: List<Registration>,
    lookups: MutableList<List<String>> = mutableListOf(),
    meter: Meter = MeterProvider.noop().get("test"),
  ) =
    ImpressionDeletionInventory(
      meter = meter,
      objects =
        ImpressionDeletionInventory.Objects { view, startUri, endUri ->
          when (view) {
              View.LIVE -> live
              View.VERSIONED -> versioned
              View.SOFT_DELETED -> softDeleted
            }
            .asSequence()
            .filter {
              (startUri == null || it.uri >= startUri) && (endUri == null || it.uri < endUri)
            }
            .iterator()
        },
      registrations =
        object : ImpressionDeletionInventory.Registrations {
          override fun list(uris: List<String>): Flow<Registration> {
            lookups += uris
            return registered.filter { uris.isEmpty() || it.uri in uris }.asFlow()
          }
        },
    )

  private companion object {
    private const val A = "gs://bucket/a.parquet"
    private const val B = "gs://bucket/b.parquet"
    private const val C = "gs://bucket/c.parquet"
    private val DAY = LocalDate.of(2026, 12, 2)
  }
}
