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

package org.wfanet.measurement.integration.k8s

import com.google.common.truth.Truth.assertThat
import com.google.devtools.build.runfiles.Runfiles
import com.google.protobuf.timestamp
import com.google.type.interval
import io.grpc.ManagedChannel
import java.nio.file.Paths
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.AfterClass
import org.junit.BeforeClass
import org.junit.Test
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.common.grpc.withDefaultDeadline
import org.wfanet.measurement.edpaggregator.dataavailability.DataAvailabilitySyncLeaseRunner
import org.wfanet.measurement.edpaggregator.dataavailability.GrpcDataAvailabilitySyncLeaseClient
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKey
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataView
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest

/** Public-API scale regression against the deployed Spanner-backed EDPA service. */
class ImpressionMetadataQueryScaleTest {
  @Test
  fun `listImpressionMetadata paginates accounts with a year of campaign-day history`(): Unit =
    runBlocking {
      // The largest account has 128 campaigns' daily history. Narrow windows and later pages
      // must still finish within the fulfiller's per-RPC deadline.
      for (day in listOf(0, DAYS / 2, DAYS - 1)) {
        list(
          "dense account, day $day",
          listOf(accountKey(DISTRIBUTED_ACCOUNTS)),
          DISTRIBUTED_CAMPAIGNS until CAMPAIGNS,
          day = day,
          days = 1,
          pageSize = 64,
        )
      }
      list(
        "smaller account",
        listOf(accountKey(0)),
        0 until CAMPAIGNS_PER_ACCOUNT,
        days = 1,
        pageSize = 4,
      )
      list("all accounts", (0..DISTRIBUTED_ACCOUNTS).map(::accountKey), 0 until CAMPAIGNS, days = 1)
    }

  @Test
  fun `listImpressionMetadata paginates tens of distributed accounts`(): Unit = runBlocking {
    for (count in listOf(10, 20, 50)) {
      for (days in listOf(1, REPORT_DAYS)) {
        list(
          "$count distributed accounts, $days days",
          (0 until count).map(::accountKey),
          0 until count * CAMPAIGNS_PER_ACCOUNT,
          days = days,
          pageSize = if (days == 1) 64 else 1000,
        )
      }
    }
  }

  @Test
  fun `listImpressionMetadata paginates selective campaigns across narrow and long windows`():
    Unit = runBlocking {
    for (days in listOf(1, REPORT_DAYS, DAYS)) {
      list("one campaign, $days days", listOf(campaignKey(0)), 0..0, days = days)
    }
    for (count in listOf(50, 64, 100, 200, 500)) {
      for (days in listOf(1, REPORT_DAYS)) {
        list(
          "$count campaigns, $days days",
          (0 until count).map(::campaignKey),
          0 until count,
          days = days,
          pageSize = if (days == 1) 64 else 1000,
        )
      }
    }
  }

  @Test
  fun `listImpressionMetadata deduplicates adsets sharing files including 1000 selectors`(): Unit =
    runBlocking {
      list("one adset", listOf(adsetKey(0, 0)), 0..0, days = 1)
      list("20 adsets sharing one file", adsetKeys(0), 0..0, days = 1)
      list("20 adsets over 90 days", adsetKeys(0), 0..0, days = REPORT_DAYS)
      list(
        "1000 adsets over 90 days",
        (0 until 50).flatMap(::adsetKeys),
        0 until 50,
        days = REPORT_DAYS,
      )
      // Select ten adsets in each of 100 campaigns: this returns the same files as ten accounts
      // or 100 campaign selectors, while exercising 1,000 distinct keys.
      for (days in listOf(1, REPORT_DAYS)) {
        list(
          "1000 adsets across 100 campaigns, $days days",
          (0 until 100).flatMap { campaign ->
            (0 until 10).map { adset -> adsetKey(campaign, adset) }
          },
          0 until 100,
          days = days,
          pageSize = if (days == 1) 64 else 1000,
        )
      }
    }

  @Test
  fun `listImpressionMetadata preserves typed OR selectors and both views`(): Unit = runBlocking {
    val keys = keysForCampaign(0)
    val selectors = keys.filter { it.entityType != "account" }
    list(
      "overlapping and duplicate campaign and adsets",
      selectors + selectors,
      0..0,
      days = REPORT_DAYS,
    )

    // An account, a campaign outside that account, and an adset in a third campaign are an OR,
    // rather than an intersection. All three selector types can coexist in one request.
    list(
      "mixed account campaign and adset",
      listOf(
        accountKey(0),
        campaignKey(CAMPAIGNS_PER_ACCOUNT),
        adsetKey(CAMPAIGNS_PER_ACCOUNT + 1, 0),
      ),
      0 until CAMPAIGNS_PER_ACCOUNT + 2,
      days = 1,
      pageSize = 4,
    )
    list(
      "same IDs with the wrong type",
      keys.map { key ->
        entityKey {
          entityType = "unrequested-type"
          entityId = key.entityId
        }
      },
      IntRange.EMPTY,
      days = DAYS,
    )
    val full =
      list(
        "full view",
        listOf(campaignKey(0)),
        0..0,
        days = REPORT_DAYS,
        pageSize = 64,
        view = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_FULL,
      )
    for (metadata in full) {
      assertThat(metadata.entityKeysList).containsExactlyElementsIn(keys)
    }
  }

  private suspend fun list(
    case: String,
    keys: List<EntityKey>,
    campaigns: IntRange,
    day: Int = 0,
    days: Int,
    pageSize: Int = 1000,
    view: ImpressionMetadataView = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC,
  ): List<ImpressionMetadata> {
    val expectedUris =
      campaigns.flatMap { campaign -> (day until day + days).map { blobUri(campaign * DAYS + it) } }
    val results = mutableListOf<ImpressionMetadata>()
    val tokens = mutableSetOf<String>()
    val timer = TimeSource.Monotonic.markNow()
    var maxPageDuration = 0.seconds
    var pageToken = ""
    var page = 0
    do {
      // No retries: a slow page must fail this regression, as it would in the fulfiller.
      // Change the second page's size to check that the continuation preserves its position.
      val requestedSize = if (page == 1) 137 else pageSize
      val pageTimer = TimeSource.Monotonic.markNow()
      val response =
        stub
          .withDeadlineAfter(LIST_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
          .listImpressionMetadata(
            listImpressionMetadataRequest {
              parent = PARENT
              this.pageSize = requestedSize
              this.pageToken = pageToken
              this.view = view
              filter =
                ListImpressionMetadataRequestKt.filter {
                  modelLine = MODEL_LINE
                  intervalOverlaps = intervalForDays(day, days)
                  entityKeys += keys
                }
            }
          )
      val duration = pageTimer.elapsedNow()
      maxPageDuration = maxOf(maxPageDuration, duration)
      logger.info(
        "Query case=$case page=$page rows=${response.impressionMetadataCount} elapsed=$duration"
      )
      assertThat(response.impressionMetadataCount).isAtMost(requestedSize)
      results += response.impressionMetadataList
      assertThat(results.size).isAtMost(expectedUris.size)
      pageToken = response.nextPageToken
      if (pageToken.isNotEmpty()) {
        assertThat(tokens.add(pageToken)).isTrue()
        assertThat(response.impressionMetadataList).isNotEmpty()
      }
      page++
      // Allow the changed second page and an empty final page; reject looping continuations.
      assertThat(page).isAtMost((expectedUris.size + pageSize - 1) / pageSize + 2)
    } while (pageToken.isNotEmpty())
    assertThat(results.map { it.blobUri }).containsExactlyElementsIn(expectedUris)
    assertThat(results.map { it.name }).isInOrder()
    assertThat(results.map { it.name }.toSet()).hasSize(expectedUris.size)
    if (view == ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC) {
      assertThat(results.all { it.entityKeysCount == 0 }).isTrue()
    }
    logger.info(
      "Listed case=$case blobs=${results.size} pages=$page keys=${keys.size} days=$days " +
        "elapsed=${timer.elapsedNow()} slowestPage=$maxPageDuration"
    )
    return results
  }

  companion object {
    private val logger = Logger.getLogger(ImpressionMetadataQueryScaleTest::class.java.name)
    // A reserved synthetic provider/model line isolates this metadata-only inventory. Versioned
    // IDs and URIs keep reruns idempotent without changing the previous fixture's immutable rows.
    private const val PARENT = "dataProviders/impression-metadata-query-test"
    private const val MODEL_LINE =
      "modelProviders/query-test/modelSuites/query-test/modelLines/query-test-v3"
    private const val CONTROL_MODEL_LINE =
      "modelProviders/query-test/modelSuites/query-test/modelLines/query-test-v3-control"
    private const val DAYS = 365
    private const val REPORT_DAYS = 90
    private const val DISTRIBUTED_ACCOUNTS = 100
    private const val CAMPAIGNS_PER_ACCOUNT = 10
    private const val DISTRIBUTED_CAMPAIGNS = DISTRIBUTED_ACCOUNTS * CAMPAIGNS_PER_ACCOUNT
    private const val DENSE_ACCOUNT_CAMPAIGNS = 128
    private const val CAMPAIGNS = DISTRIBUTED_CAMPAIGNS + DENSE_ACCOUNT_CAMPAIGNS
    private const val ADSETS_PER_CAMPAIGN = 20
    private const val TOTAL_ROWS = CAMPAIGNS * DAYS
    private const val BATCH_SIZE = 100
    private const val SEED_CONCURRENCY = 8
    private val LIST_RPC_TIMEOUT = 20.seconds
    private val MUTATION_RPC_TIMEOUT = 60.seconds
    private val LEASE_RENEWAL_INTERVAL = 5.minutes
    private const val START_SECONDS = 1735689600L
    private const val DAY_SECONDS = 86400L
    private var channel: ManagedChannel? = null
    private lateinit var stub: ImpressionMetadataServiceCoroutineStub

    @BeforeClass
    @JvmStatic
    fun seedFixture(): Unit = runBlocking {
      val target = checkNotNull(System.getenv("EDPA_PUBLIC_API_TARGET"))
      val secretFiles =
        checkNotNull(
          Runfiles.preload()
            .withSourceRepository("")
            .getRuntimePath(Paths.get("wfa_measurement_system/src/main/k8s/testing/secretfiles"))
        )
      val certs =
        SigningCerts.fromPemFiles(
          secretFiles.resolve("data_availability_tls.pem").toFile(),
          secretFiles.resolve("data_availability_tls.key").toFile(),
          secretFiles.resolve("edp_aggregator_root.pem").toFile(),
        )
      val managedChannel = buildMutualTlsChannel(target, certs, "localhost")
      channel = managedChannel
      stub = ImpressionMetadataServiceCoroutineStub(managedChannel)
      // The interceptor gives each lease RPC a fresh deadline, including cleanup calls.
      val leaseChannel =
        managedChannel.withDefaultDeadline(MUTATION_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
      val leaseRunner =
        DataAvailabilitySyncLeaseRunner(
          GrpcDataAvailabilitySyncLeaseClient(
            DataAvailabilitySyncLeaseServiceCoroutineStub(leaseChannel)
          ),
          renewalDelay = { delay(it) },
          renewalInterval = LEASE_RENEWAL_INTERVAL,
        )
      leaseRunner.run(PARENT) { lease ->
        coroutineScope {
          val completed = AtomicInteger()
          (0 until SEED_CONCURRENCY)
            .map { worker ->
              async {
                // One extra row has the same keys and interval under a different model line.
                val batchCount = (TOTAL_ROWS + 1 + BATCH_SIZE - 1) / BATCH_SIZE
                for (batch in worker until batchCount step SEED_CONCURRENCY) {
                  val first = batch * BATCH_SIZE
                  val last = minOf(first + BATCH_SIZE, TOTAL_ROWS + 1)
                  val response =
                    stub
                      .withDeadlineAfter(MUTATION_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
                      .batchCreateImpressionMetadata(
                        batchCreateImpressionMetadataRequest {
                          parent = PARENT
                          dataAvailabilitySyncLease = lease.name
                          for (row in first until last) {
                            requests += createImpressionMetadataRequest {
                              parent = PARENT
                              dataAvailabilitySyncLease = lease.name
                              requestId =
                                "50680003-0000-4000-8000-${row.toString().padStart(12, '0')}"
                              impressionMetadata = impressionMetadata {
                                blobUri = blobUri(row)
                                blobTypeUrl =
                                  "type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.BlobDetails"
                                modelLine =
                                  if (row == TOTAL_ROWS) CONTROL_MODEL_LINE else MODEL_LINE
                                interval =
                                  intervalForDays(if (row == TOTAL_ROWS) 0 else row % DAYS, 1)
                                entityKeys +=
                                  keysForCampaign(if (row == TOTAL_ROWS) 0 else row / DAYS)
                              }
                            }
                          }
                        }
                      )
                  assertThat(response.impressionMetadataCount).isEqualTo(last - first)
                  for ((offset, metadata) in response.impressionMetadataList.withIndex()) {
                    val row = first + offset
                    val day = if (row == TOTAL_ROWS) 0 else row % DAYS
                    val campaign = if (row == TOTAL_ROWS) 0 else row / DAYS
                    assertThat(metadata.state).isEqualTo(ImpressionMetadata.State.ACTIVE)
                    assertThat(metadata.modelLine)
                      .isEqualTo(if (row == TOTAL_ROWS) CONTROL_MODEL_LINE else MODEL_LINE)
                    assertThat(metadata.blobUri).isEqualTo(blobUri(row))
                    assertThat(metadata.interval.startTime.seconds)
                      .isEqualTo(START_SECONDS + day * DAY_SECONDS)
                    assertThat(metadata.interval.endTime.seconds)
                      .isEqualTo(START_SECONDS + (day + 1) * DAY_SECONDS)
                    assertThat(metadata.entityKeysList)
                      .containsExactlyElementsIn(keysForCampaign(campaign))
                  }
                  val count = completed.addAndGet(last - first)
                  if (count % 25000 < BATCH_SIZE || count == TOTAL_ROWS + 1) {
                    logger.info("Seeded $count / ${TOTAL_ROWS + 1} isolated metadata rows")
                  }
                }
              }
            }
            .awaitAll()
        }
      }
    }

    @AfterClass
    @JvmStatic
    fun closeChannel() {
      channel?.shutdownNow()
    }

    private fun blobUri(row: Int): String = "gs://impression-metadata-query-test/v3/metadata-$row"

    private fun intervalForDays(day: Int, days: Int) = interval {
      startTime = timestamp { seconds = START_SECONDS + day * DAY_SECONDS }
      endTime = timestamp { seconds = START_SECONDS + (day + days) * DAY_SECONDS }
    }

    private fun accountKey(account: Int): EntityKey = entityKey {
      entityType = "account"
      entityId = "v3-account-$account"
    }

    private fun campaignKey(campaign: Int): EntityKey = entityKey {
      entityType = "campaign"
      entityId = "v3-campaign-$campaign"
    }

    private fun adsetKey(campaign: Int, adset: Int): EntityKey = entityKey {
      entityType = "adset"
      entityId = "v3-campaign-$campaign-adset-$adset"
    }

    private fun adsetKeys(campaign: Int): List<EntityKey> =
      (0 until ADSETS_PER_CAMPAIGN).map { adsetKey(campaign, it) }

    private fun keysForCampaign(campaign: Int): List<EntityKey> =
      listOf(
        accountKey(
          if (campaign < DISTRIBUTED_CAMPAIGNS) campaign / CAMPAIGNS_PER_ACCOUNT
          else DISTRIBUTED_ACCOUNTS
        ),
        campaignKey(campaign),
      ) + adsetKeys(campaign)
  }
}
