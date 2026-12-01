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
import java.nio.file.Paths
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.getRuntimePath
import org.wfanet.measurement.common.grpc.buildMutualTlsChannel
import org.wfanet.measurement.edpaggregator.v1alpha.DataAvailabilitySyncLeaseServiceGrpcKt.DataAvailabilitySyncLeaseServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.EntityKey
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataView
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.acquireDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.createImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.entityKey
import org.wfanet.measurement.edpaggregator.v1alpha.impressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.releaseDataAvailabilitySyncLeaseRequest
import org.wfanet.measurement.edpaggregator.v1alpha.renewDataAvailabilitySyncLeaseRequest

/** Public-API scale regression against the deployed Spanner-backed EDPA service. */
class ImpressionMetadataQueryScaleTest {
  @Test
  fun `listImpressionMetadata paginates selective entity keys within the RPC deadline`() =
    runBlocking {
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
      val channel = buildMutualTlsChannel(target, certs, "localhost")
      try {
        val stub = ImpressionMetadataServiceCoroutineStub(channel)
        seed(stub, DataAvailabilitySyncLeaseServiceCoroutineStub(channel))

        for (campaignCount in listOf(1, 50, TARGET_CAMPAIGNS)) {
          val keys = (0 until campaignCount).flatMap { keysForCampaign(it) }
          for (days in listOf(70, DAYS)) {
            val expectedUris =
              (0 until campaignCount).flatMap { campaign ->
                (0 until days).map { day -> blobUri(campaign * DAYS + day) }
              }
            val result = list(stub, keys, days)
            assertThat(result.map { it.blobUri }).containsExactlyElementsIn(expectedUris)
            assertThat(result.map { it.name }).isInOrder()
            assertThat(result.map { it.name }.toSet()).hasSize(expectedUris.size)
            assertThat(result.all { it.entityKeysCount == 0 }).isTrue()
          }
        }

        // Repeated selectors and two keys matching each blob must not duplicate results.
        val keys = keysForCampaign(0)
        assertThat(list(stub, keys + keys, DAYS).map { it.blobUri })
          .containsExactlyElementsIn((0 until DAYS).map(::blobUri))

        // A same-ID/different-type key must not match, even across the large inventory.
        val missingKeys =
          (0 until TARGET_CAMPAIGNS).map { campaign ->
            entityKey {
              entityType = "unrequested-type"
              entityId = "campaign-$campaign"
            }
          }
        assertThat(list(stub, missingKeys, DAYS)).isEmpty()

        val full = list(stub, keys, DAYS, ImpressionMetadataView.IMPRESSION_METADATA_VIEW_FULL)
        assertThat(full.map { it.blobUri }).containsExactlyElementsIn((0 until DAYS).map(::blobUri))
        for (metadata in full) {
          assertThat(metadata.entityKeysList).containsExactlyElementsIn(keys)
        }
      } finally {
        channel.shutdownNow()
      }
    }

  private suspend fun list(
    stub: ImpressionMetadataServiceCoroutineStub,
    keys: List<EntityKey>,
    days: Int,
    view: ImpressionMetadataView = ImpressionMetadataView.IMPRESSION_METADATA_VIEW_BASIC,
  ): List<ImpressionMetadata> {
    val results = mutableListOf<ImpressionMetadata>()
    val tokens = mutableSetOf<String>()
    val timer = TimeSource.Monotonic.markNow()
    var maxPageDuration = 0.seconds
    var pageToken = ""
    var page = 0
    do {
      // No retries: a slow page must fail this regression, as it would in the fulfiller.
      val pageTimer = TimeSource.Monotonic.markNow()
      val response =
        stub
          .withDeadlineAfter(LIST_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
          .listImpressionMetadata(
            listImpressionMetadataRequest {
              parent = PARENT
              pageSize = if (page == 1) 137 else 1000
              this.pageToken = pageToken
              this.view = view
              filter =
                ListImpressionMetadataRequestKt.filter {
                  modelLine = MODEL_LINE
                  intervalOverlaps = intervalForDays(0, days)
                  entityKeys += keys
                }
            }
          )
      maxPageDuration = maxOf(maxPageDuration, pageTimer.elapsedNow())
      assertThat(response.impressionMetadataCount).isAtMost(if (page == 1) 137 else 1000)
      results += response.impressionMetadataList
      pageToken = response.nextPageToken
      if (pageToken.isNotEmpty()) {
        assertThat(tokens.add(pageToken)).isTrue()
        assertThat(response.impressionMetadataList).isNotEmpty()
      }
      check(results.size <= TARGET_CAMPAIGNS * DAYS) { "Unexpected metadata outside the fixture" }
      page++
    } while (pageToken.isNotEmpty())
    assertThat(page).isAtMost(8)
    logger.info(
      "Listed ${results.size} blobs in $page pages for ${keys.size} keys over $days days; " +
        "elapsed=${timer.elapsedNow()}, slowestPage=$maxPageDuration"
    )
    return results
  }

  private suspend fun seed(
    stub: ImpressionMetadataServiceCoroutineStub,
    leases: DataAvailabilitySyncLeaseServiceCoroutineStub,
  ) {
    var lease =
      leases
        .withDeadlineAfter(MUTATION_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
        .acquireDataAvailabilitySyncLease(
          acquireDataAvailabilitySyncLeaseRequest {
            name = "$PARENT/dataAvailabilitySyncLeases/${UUID.randomUUID()}"
            requestId = UUID.randomUUID().toString()
          }
        )
    try {
      coroutineScope {
        val renewal = launch {
          while (true) {
            delay(LEASE_RENEWAL_INTERVAL)
            lease =
              leases
                .withDeadlineAfter(MUTATION_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
                .renewDataAvailabilitySyncLease(
                  renewDataAvailabilitySyncLeaseRequest {
                    name = lease.name
                    etag = lease.etag
                    requestId = UUID.randomUUID().toString()
                  }
                )
          }
        }
        try {
          val completed = AtomicInteger()
          (0 until SEED_CONCURRENCY)
            .map { worker ->
              async {
                val batchCount = (TOTAL_ROWS + BATCH_SIZE - 1) / BATCH_SIZE
                for (batch in worker until batchCount step SEED_CONCURRENCY) {
                  val first = batch * BATCH_SIZE
                  val last = minOf(first + BATCH_SIZE, TOTAL_ROWS)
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
                              // Stable UUID4 request IDs reuse this isolated fixture on subsequent
                              // runs.
                              requestId =
                                "50680000-0000-4000-8000-${row.toString().padStart(12, '0')}"
                              impressionMetadata = impressionMetadata {
                                blobUri = blobUri(row)
                                blobTypeUrl =
                                  "type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.BlobDetails"
                                modelLine = MODEL_LINE
                                interval = intervalForDays(row % DAYS, 1)
                                entityKeys += keysForCampaign(row / DAYS)
                              }
                            }
                          }
                        }
                      )
                  assertThat(response.impressionMetadataCount).isEqualTo(last - first)
                  for ((offset, metadata) in response.impressionMetadataList.withIndex()) {
                    val row = first + offset
                    assertThat(metadata.state).isEqualTo(ImpressionMetadata.State.ACTIVE)
                    assertThat(metadata.modelLine).isEqualTo(MODEL_LINE)
                    assertThat(metadata.blobUri).isEqualTo(blobUri(row))
                    assertThat(metadata.interval.startTime.seconds)
                      .isEqualTo(START_SECONDS + (row % DAYS) * DAY_SECONDS)
                    assertThat(metadata.interval.endTime.seconds)
                      .isEqualTo(START_SECONDS + (row % DAYS + 1) * DAY_SECONDS)
                    assertThat(metadata.entityKeysList)
                      .containsExactlyElementsIn(keysForCampaign(row / DAYS))
                  }
                  val count = completed.addAndGet(last - first)
                  if (count % 25000 < BATCH_SIZE || count == TOTAL_ROWS) {
                    logger.info("Seeded $count / $TOTAL_ROWS isolated metadata rows")
                  }
                }
              }
            }
            .awaitAll()
        } finally {
          renewal.cancelAndJoin()
        }
      }
    } finally {
      leases
        .withDeadlineAfter(MUTATION_RPC_TIMEOUT.inWholeSeconds, TimeUnit.SECONDS)
        .releaseDataAvailabilitySyncLease(
          releaseDataAvailabilitySyncLeaseRequest {
            name = lease.name
            etag = lease.etag
            requestId = UUID.randomUUID().toString()
          }
        )
    }
  }

  companion object {
    private val logger = Logger.getLogger(ImpressionMetadataQueryScaleTest::class.java.name)
    // A reserved synthetic provider/model line keeps the reusable inventory outside real reports.
    private const val PARENT = "dataProviders/impression-metadata-query-test"
    private const val MODEL_LINE =
      "modelProviders/query-test/modelSuites/query-test/modelLines/query-test"
    private const val DAYS = 90
    private const val TARGET_CAMPAIGNS = 64
    private const val BACKGROUND_CAMPAIGNS = 4500
    private const val TOTAL_ROWS = (TARGET_CAMPAIGNS + BACKGROUND_CAMPAIGNS) * DAYS
    private const val BATCH_SIZE = 100
    private const val SEED_CONCURRENCY = 8
    private val LIST_RPC_TIMEOUT = 20.seconds
    private val MUTATION_RPC_TIMEOUT = 60.seconds
    private val LEASE_RENEWAL_INTERVAL = 5.minutes
    private const val START_SECONDS = 1735689600L
    private const val DAY_SECONDS = 86400L

    private fun blobUri(row: Int): String = "gs://impression-metadata-query-test/v1/metadata-$row"

    private fun intervalForDays(day: Int, days: Int) = interval {
      startTime = timestamp { seconds = START_SECONDS + day * DAY_SECONDS }
      endTime = timestamp { seconds = START_SECONDS + (day + days) * DAY_SECONDS }
    }

    private fun keysForCampaign(campaign: Int): List<EntityKey> =
      listOf("campaign", "adset").map { type ->
        entityKey {
          entityType = type
          entityId = "campaign-$campaign"
        }
      }
  }
}
