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

import java.nio.file.Paths
import java.time.LocalDate
import org.wfanet.measurement.config.edpaggregator.EventDataProviderConfig
import org.wfanet.measurement.config.edpaggregator.EventDataProviderConfigs

/** Counts and audience membership for the single- and three-DataProvider cloud fixtures. */
data class EntityKeyReportTestScenario(
  val dataProviders: List<DataProvider>,
  val campaignsPerProvider: Int,
  val fixtureName: String,
  val reportStart: LocalDate = LocalDate.of(2026, 4, 2),
  val reportEnd: LocalDate = LocalDate.of(2026, 7, 1),
  val adsPerCampaign: Int = 20,
  val impressionsPerAdPerDay: Int = 100,
) {
  data class DataProvider(val name: String, val certificatePrefix: String, val kekUri: String)

  init {
    require(dataProviders.size == 1 || dataProviders.size == 3)
    require(dataProviders.map { it.name }.toSet().size == dataProviders.size)
    require(campaignsPerProvider > 0 && adsPerCampaign > 0 && impressionsPerAdPerDay > 0)
    require(reportEnd.isAfter(reportStart))
    val days = java.time.temporal.ChronoUnit.DAYS.between(reportStart, reportEnd)
    val impressions = days * campaignsPerProvider * adsPerCampaign * impressionsPerAdPerDay
    require(impressions % (if (dataProviders.size == 1) 2 else 4) == 0L)
    if (dataProviders.size == 3) {
      require(campaignsPerProvider * adsPerCampaign % 2 == 0)
      require(impressionsPerAdPerDay % 4 == 0)
    }
  }

  val dates: List<LocalDate> =
    generateSequence(reportStart) { it.plusDays(1) }.takeWhile { it.isBefore(reportEnd) }.toList()
  /** Monday-ended weekly intervals, including the partial first and last weeks. */
  val weeklyPeriods: List<Pair<LocalDate, LocalDate>> = buildList {
    var start = reportStart
    while (start < reportEnd) {
      val monday = start.with(java.time.temporal.TemporalAdjusters.next(java.time.DayOfWeek.MONDAY))
      val end = minOf(monday, reportEnd)
      add(start to end)
      start = end
    }
  }

  val adsPerProvider: Int = campaignsPerProvider * adsPerCampaign
  val totalAds: Int = adsPerProvider * dataProviders.size
  val filesPerProvider: Int = dates.size * campaignsPerProvider
  val totalFiles: Int = filesPerProvider * dataProviders.size
  val impressionsPerProvider: Long = dates.size.toLong() * adsPerProvider * impressionsPerAdPerDay
  val reachPerProvider: Long = impressionsPerProvider / IMPRESSIONS_PER_PERSON
  val sharedReach: Long = if (dataProviders.size == 1) 0 else reachPerProvider / 2
  val expectedReach: Long = if (dataProviders.size == 1) reachPerProvider else reachPerProvider * 2
  val expectedImpressions: Long = impressionsPerProvider * dataProviders.size
  val expectedAverageFrequency: Float = expectedImpressions.toFloat() / expectedReach
  val expectedKPlusReach: List<Long> =
    List(MAX_FREQUENCY) { index ->
      when {
        index < IMPRESSIONS_PER_PERSON -> expectedReach
        dataProviders.size == 3 -> sharedReach
        else -> 0
      }
    }

  /** Two impressions per person; half of each three-provider audience is shared by all three. */
  fun personIndex(providerIndex: Int, impressionIndex: Long): Long {
    require(providerIndex in dataProviders.indices)
    require(impressionIndex in 0 until impressionsPerProvider)
    val person = impressionIndex / IMPRESSIONS_PER_PERSON
    if (dataProviders.size == 1) return person
    // Interleave the common and three exclusive cohorts across the VID population.
    return if (person < sharedReach) person * 4 else (person - sharedReach) * 4 + providerIndex + 1
  }

  /** MRC display impressions reach half the people, with both impressions qualified per person. */
  fun qualifiesForMrc(impressionIndex: Long): Boolean =
    impressionIndex / IMPRESSIONS_PER_PERSON % 2 == 0L

  data class ExpectedMetrics(val reach: Long, val impressions: Long, val kPlusReach: List<Long>) {
    val averageFrequency: Float
      get() = if (reach == 0L) 0.0f else impressions.toFloat() / reach
  }

  /**
   * The fixture reaches new people each day. Within a day, half of every publisher's audience is
   * common to all three; the other half is exclusive to that publisher.
   */
  fun expectedMetrics(
    days: Int,
    mrc: Boolean = false,
    providerCount: Int = dataProviders.size,
  ): ExpectedMetrics {
    require(days in 0..dates.size)
    require(providerCount in 1..dataProviders.size)
    require(!mrc || dataProviders.size == 3)
    val qualificationDivisor = if (mrc) 2 else 1
    val impressions = days.toLong() * adsPerProvider * impressionsPerAdPerDay / qualificationDivisor
    val providerReach = impressions / IMPRESSIONS_PER_PERSON
    val commonReach = if (dataProviders.size == 3) providerReach / 2 else 0L
    val reach = commonReach + providerCount * (providerReach - commonReach)
    return ExpectedMetrics(
      reach,
      impressions * providerCount,
      List(MAX_FREQUENCY) { index ->
        when {
          index < IMPRESSIONS_PER_PERSON -> reach
          index < IMPRESSIONS_PER_PERSON * providerCount -> commonReach
          else -> 0L
        }
      },
    )
  }

  fun expectedUniqueReach(days: Int, mrc: Boolean = false): Long {
    val providerReach = expectedMetrics(days, mrc, providerCount = 1).reach
    return if (dataProviders.size == 3) providerReach / 2 else providerReach
  }

  fun expectedStackedIncrementalReach(days: Int, mrc: Boolean = false): List<Long> =
    dataProviders.indices.map { index ->
      if (index == 0) expectedMetrics(days, mrc, providerCount = 1).reach
      else expectedUniqueReach(days, mrc)
    }

  fun entityPrefix(provider: DataProvider): String =
    if (dataProviders.size == 1) "entity-key-report-v1"
    else "multi-edp-entity-key-report-v2-${provider.certificatePrefix}"

  fun storagePrefix(provider: DataProvider, modelLineId: String): String =
    if (dataProviders.size == 1) "$fixtureName/v1/$modelLineId"
    else "$fixtureName/v2/$modelLineId/${provider.certificatePrefix}"

  companion object {
    const val IMPRESSIONS_PER_PERSON = 2
    const val MAX_FREQUENCY = 5

    fun singleEdp(dataProvider: String, kekUri: String) =
      EntityKeyReportTestScenario(
        listOf(DataProvider(dataProvider, "edp7", kekUri)),
        campaignsPerProvider = 50,
        fixtureName = "entity-key-report",
      )

    /** Uses the three GCP-KMS DataProviders already configured in dev, head and qa. */
    fun multiEdp(config: EventDataProviderConfigs): EntityKeyReportTestScenario {
      val byCertificate =
        config.eventDataProviderConfigList.associateBy {
          Paths.get(it.tlsConfig.tlsPemLocalPath).fileName.toString().removeSuffix("_tls.pem")
        }
      val providers =
        listOf("edp7", "edpa_video_pub", "edpa_retail_pub").map { certificate ->
          val provider =
            checkNotNull(byCertificate[certificate]) {
              "$certificate must be configured for the multi-EDP report"
            }
          require(provider.kmsConfig.kmsType == EventDataProviderConfig.KmsConfig.KmsType.GCP)
          require(provider.kmsConfig.kekUri.startsWith("gcp-kms://"))
          DataProvider(provider.dataProvider, certificate, provider.kmsConfig.kekUri)
        }
      return EntityKeyReportTestScenario(
        providers,
        campaignsPerProvider = 25,
        fixtureName = "multi-edp-entity-key-report",
      )
    }
  }
}
