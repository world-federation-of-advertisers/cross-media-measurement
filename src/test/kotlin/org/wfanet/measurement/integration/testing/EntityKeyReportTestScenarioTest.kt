/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.integration.testing

import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import java.nio.file.Paths
import java.time.LocalDate
import java.time.temporal.ChronoUnit
import kotlin.test.assertFailsWith
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.parseTextProto
import org.wfanet.measurement.config.edpaggregator.EventDataProviderConfigs
import org.wfanet.measurement.config.edpaggregator.RequisitionFetcherConfig
import org.wfanet.measurement.config.edpaggregator.copy

@RunWith(Parameterized::class)
class EntityKeyReportTestScenarioTest(private val environment: String) {
  private val config =
    parseTextProto(
      configPath("event-data-provider-configs.textproto").toFile(),
      EventDataProviderConfigs.getDefaultInstance(),
    )
  private val scenario = EntityKeyReportTestScenario.multiEdp(config)

  @Test
  fun `all three selected DataProviders have fetcher and fulfiller configuration`() {
    val fetcher =
      parseTextProto(
          configPath("requisition-fetcher-config.textproto").toFile(),
          RequisitionFetcherConfig.getDefaultInstance(),
        )
        .configsList
        .associateBy { it.dataProvider }
    assertThat(scenario.dataProviders).hasSize(3)
    assertThat(scenario.dataProviders.map { it.name }.toSet()).hasSize(3)
    for (provider in scenario.dataProviders) {
      val configured = fetcher.getValue(provider.name)
      assertThat(configured.cmmsConnection.certFilePath)
        .endsWith("/${provider.certificatePrefix}_tls.pem")
      assertThat(configured.workItemDispatch.resultsFulfillerParams.dataProvider)
        .isEqualTo(provider.name)
      assertThat(provider.kekUri).startsWith("gcp-kms://")
    }
  }

  @Test
  fun `all selected provider TLS credentials are packaged and parse successfully`() {
    val files =
      checkNotNull(
        RUNFILES.getRuntimePath(
          Paths.get("wfa_measurement_system/src/main/k8s/testing/secretfiles")
        )
      )
    for (provider in scenario.dataProviders) {
      SigningCerts.fromPemFiles(
        files.resolve("${provider.certificatePrefix}_tls.pem").toFile(),
        files.resolve("${provider.certificatePrefix}_tls.key").toFile(),
        files.resolve("kingdom_root.pem").toFile(),
      )
    }
  }

  @Test
  fun `three provider fixture covers exactly 1500 ads and 6750 daily campaign files`() {
    assertThat(scenario.adsPerProvider).isEqualTo(500)
    assertThat(scenario.totalAds).isEqualTo(1500)
    assertThat(scenario.dates).hasSize(90)
    assertThat(scenario.filesPerProvider).isEqualTo(2250)
    assertThat(scenario.totalFiles).isEqualTo(6750)
    assertThat(scenario.expectedImpressions).isEqualTo(13_500_000L)
    assertThat(scenario.expectedReach).isEqualTo(4_500_000L)
    assertThat(scenario.sharedReach).isEqualTo(1_125_000L)
    assertThat(scenario.expectedAverageFrequency).isEqualTo(3.0f)
  }

  @Test
  fun `fixture paths and entity keys are separate for every provider`() {
    assertThat(scenario.dataProviders.map { scenario.entityPrefix(it) }.toSet()).hasSize(3)
    assertThat(scenario.dataProviders.map { scenario.storagePrefix(it, "test-model-line") }.toSet())
      .hasSize(3)
    for (provider in scenario.dataProviders) {
      assertThat(scenario.storagePrefix(provider, "test-model-line"))
        .contains("/test-model-line/${provider.certificatePrefix}")
    }
  }

  @Test
  fun `enumerated impressions have half shared audiences and the expected frequency distribution`() {
    val small =
      scenario.copy(
        campaignsPerProvider = 1,
        adsPerCampaign = 2,
        impressionsPerAdPerDay = 4,
        reportEnd = scenario.reportStart.plusDays(1),
      )
    val impressionsByProvider =
      small.dataProviders.indices.map { provider ->
        (0 until small.impressionsPerProvider).map { small.personIndex(provider, it) }
      }
    val audiences = impressionsByProvider.map { it.toSet() }
    for (audience in audiences) assertThat(audience).hasSize(4)
    assertThat(audiences.reduce { shared, next -> shared intersect next }).containsExactly(0L, 4L)
    val frequencyByPerson = impressionsByProvider.flatten().groupingBy { it }.eachCount()
    assertThat(frequencyByPerson).hasSize(8)
    assertThat(frequencyByPerson.values.count { it == 6 }).isEqualTo(2)
    assertThat(frequencyByPerson.values.count { it == 2 }).isEqualTo(6)
    val kPlusReach = (1..5).map { k -> frequencyByPerson.values.count { it >= k }.toLong() }
    assertThat(kPlusReach).containsExactly(8L, 8L, 2L, 2L, 2L).inOrder()
    assertThat(kPlusReach).containsExactlyElementsIn(small.expectedKPlusReach).inOrder()
    assertThat(impressionsByProvider.flatten()).hasSize(small.expectedImpressions.toInt())
    assertThat(frequencyByPerson.size.toLong()).isEqualTo(small.expectedReach)
  }

  @Test
  fun `qualified impressions preserve publisher overlap and unique reach in every window`() {
    val small =
      scenario.copy(
        campaignsPerProvider = 1,
        adsPerCampaign = 2,
        impressionsPerAdPerDay = 4,
        reportEnd = scenario.reportStart.plusDays(9),
      )
    // Enumerate stored impressions independently of the closed-form expectations,
    // checking a partial week, a later window, and the full interval.
    for ((startDay, endDay) in listOf(0 to 4, 4 to 9, 0 to 9)) {
      for (mrc in listOf(false, true)) {
        val byProvider =
          small.dataProviders.indices.map { provider ->
            (0 until small.impressionsPerProvider)
              .filter { index ->
                val day = (index / small.impressionsPerAdPerDay % small.dates.size).toInt()
                day in startDay until endDay && (!mrc || small.qualifiesForMrc(index))
              }
              .map { small.personIndex(provider, it) }
          }
        val audiences = byProvider.map { it.toSet() }
        val counts = byProvider.flatten().groupingBy { it }.eachCount()
        val expected = small.expectedMetrics(endDay - startDay, mrc)
        assertThat(counts.size.toLong()).isEqualTo(expected.reach)
        assertThat(byProvider.flatten().size.toLong()).isEqualTo(expected.impressions)
        assertThat((1..5).map { k -> counts.values.count { it >= k }.toLong() })
          .containsExactlyElementsIn(expected.kPlusReach)
          .inOrder()
        for (i in audiences.indices) {
          val others = audiences.filterIndexed { j, _ -> i != j }.flatten().toSet()
          assertThat((audiences[i] - others).size.toLong())
            .isEqualTo(small.expectedUniqueReach(endDay - startDay, mrc))
        }
        var seen = emptySet<Long>()
        val increments =
          audiences.map { audience ->
            val increment = (audience - seen).size.toLong()
            seen = seen + audience
            increment
          }
        assertThat(increments)
          .containsExactlyElementsIn(small.expectedStackedIncrementalReach(endDay - startDay, mrc))
          .inOrder()
      }
    }
    val mrc = scenario.expectedMetrics(90, mrc = true)
    assertThat(mrc.reach).isEqualTo(2_250_000L)
    assertThat(mrc.impressions).isEqualTo(6_750_000L)
    assertThat(mrc.kPlusReach)
      .containsExactly(2_250_000L, 2_250_000L, 562_500L, 562_500L, 562_500L)
      .inOrder()
  }

  @Test
  fun `weekly periods cover all 90 days exactly including partial first and last weeks`() {
    val periods = scenario.weeklyPeriods
    assertThat(periods).hasSize(14)
    assertThat(periods.first()).isEqualTo(LocalDate.of(2026, 4, 2) to LocalDate.of(2026, 4, 6))
    assertThat(periods.last()).isEqualTo(LocalDate.of(2026, 6, 29) to LocalDate.of(2026, 7, 1))
    assertThat(periods.sumOf { ChronoUnit.DAYS.between(it.first, it.second) }).isEqualTo(90L)
    for ((previous, next) in periods.zipWithNext()) assertThat(previous.second)
      .isEqualTo(next.first)
    for (period in periods.drop(1).dropLast(1)) {
      assertThat(ChronoUnit.DAYS.between(period.first, period.second)).isEqualTo(7L)
    }
  }

  @Test
  fun `single provider fixture keeps its existing storage identity and audience`() {
    val provider = scenario.dataProviders.first()
    val single = EntityKeyReportTestScenario.singleEdp(provider.name, provider.kekUri)
    assertThat(single.totalAds).isEqualTo(1000)
    assertThat(single.totalFiles).isEqualTo(4500)
    assertThat(single.expectedImpressions).isEqualTo(9_000_000L)
    assertThat(single.expectedReach).isEqualTo(4_500_000L)
    assertThat(single.expectedAverageFrequency).isEqualTo(2.0f)
    assertThat(single.entityPrefix(single.dataProviders.single())).isEqualTo("entity-key-report-v1")
    assertThat(single.storagePrefix(single.dataProviders.single(), "test-model-line"))
      .isEqualTo("entity-key-report/v1/test-model-line")
    assertThat(single.personIndex(0, 0)).isEqualTo(0L)
    assertThat(single.personIndex(0, 1)).isEqualTo(0L)
    assertThat(single.personIndex(0, single.impressionsPerProvider - 1)).isEqualTo(4_499_999L)
  }

  @Test
  fun `missing aggregator provider is rejected before any cloud seeding`() {
    val incomplete =
      config.copy {
        eventDataProviderConfig.clear()
        eventDataProviderConfig +=
          config.eventDataProviderConfigList.filterNot {
            it.tlsConfig.tlsPemLocalPath.endsWith("/edpa_retail_pub_tls.pem")
          }
      }
    assertFailsWith<IllegalStateException> { EntityKeyReportTestScenario.multiEdp(incomplete) }
  }

  private fun configPath(file: String) =
    checkNotNull(
      RUNFILES.getRuntimePath(
        Paths.get("wfa_measurement_system/src/main/terraform/gcloud/cmms/envs/$environment/$file")
      )
    )

  companion object {
    private val RUNFILES = Runfiles.preload().withSourceRepository("")

    @JvmStatic
    @Parameterized.Parameters(name = "{0}")
    fun environments() = listOf(arrayOf("dev"), arrayOf("head"), arrayOf("qa"))
  }
}
