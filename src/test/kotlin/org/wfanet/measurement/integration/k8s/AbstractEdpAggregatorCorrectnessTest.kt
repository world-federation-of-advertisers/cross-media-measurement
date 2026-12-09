/*
 * Copyright 2025 The Cross-Media Measurement Authors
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
import com.google.common.truth.Truth.assertWithMessage
import java.nio.file.Path
import java.nio.file.Paths
import java.time.Duration
import java.time.Instant
import kotlin.math.roundToLong
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.runBlocking
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupsGrpcKt.EventGroupsCoroutineStub
import org.wfanet.measurement.api.v2alpha.ListEventGroupsRequestKt
import org.wfanet.measurement.api.v2alpha.MeasurementSpecKt.vidSamplingInterval
import org.wfanet.measurement.api.v2alpha.ProtocolConfig
import org.wfanet.measurement.api.v2alpha.differentialPrivacyParams
import org.wfanet.measurement.api.v2alpha.listEventGroupsRequest
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.crypto.PrivateKeyHandle
import org.wfanet.measurement.common.crypto.SigningCerts
import org.wfanet.measurement.common.crypto.SigningKeyHandle
import org.wfanet.measurement.integration.common.loadEncryptionPrivateKey
import org.wfanet.measurement.integration.common.loadSigningKey
import org.wfanet.measurement.integration.testing.GaussianReachAndFrequencyBounds
import org.wfanet.measurement.loadtest.measurementconsumer.MeasurementConsumerSimulator

abstract class AbstractEdpAggregatorCorrectnessTest(
  private val measurementSystem: MeasurementSystem
) {

  private val mcSimulator: MeasurementConsumerSimulator
    get() = measurementSystem.mcSimulator

  protected abstract val EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS:
    ((EventGroup) -> Boolean)?
  protected abstract val EVENT_GROUP_FILTERING_LAMBDA_CROSS_PUB: ((EventGroup) -> Boolean)?

  // TODO(@marcopremier): Enable HMMS tests by adding a new EDP

  @Test
  fun `create a direct RF measurement and check the result is equal to the expected result`() =
    runBlocking {
      // Use frontend simulator to create a direct reach and frequency measurement and verify its
      // result.
      mcSimulator.testDirectReachAndFrequency(
        "1233",
        1,
        eventGroupFilter = EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS,
      )
    }

  @Test
  fun `create a direct reach-only measurement and check the result is equal to the expected result`() =
    runBlocking {
      // Use frontend simulator to create a direct reach and frequency measurement and verify its
      // result.
      mcSimulator.testDirectReachOnly(
        "1234",
        1,
        eventGroupFilter = EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS,
      )
    }

  @Test
  fun `create incremental direct reach only measurements in same report and check the result is equal to the expected result`() =
    runBlocking {
      // Use frontend simulator to create N incremental direct reach and frequency measurements and
      // verify its result.
      mcSimulator.testDirectReachOnly(
        runId = "1235",
        numMeasurements = 3,
        eventGroupFilter = EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS,
      )
    }

  @Test
  fun `create a impression measurement and check the result is equal to the expected result`() =
    runBlocking {
      // Use frontend simulator to create an impression measurement and verify its
      // result.
      mcSimulator.testImpression(
        "1236",
        resultPollingTimeout = IMPRESSION_RESULT_POLLING_TIMEOUT,
        eventGroupFilter = EVENT_GROUP_FILTERING_LAMBDA_DIRECT_MEASUREMENTS,
      )
    }

  @Test
  fun `create a TrusTee reach-only measurement and check the result is equal to the expected result`() =
    runBlocking {
      mcSimulator.testReachOnly(
        "1237",
        ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE,
        eventGroupFilter = EVENT_GROUP_FILTERING_LAMBDA_CROSS_PUB,
      )
    }

  protected open suspend fun verifyTrusTeeWorkItems(measurement: String, startedAt: Instant) {}

  @Test
  fun `create a TrusTee RF measurement and check the result is equal to the expected result`() =
    runBlocking {
      val startedAt = Instant.now()
      // Use every fixture VID to isolate aggregation from sampling noise.
      val result =
        mcSimulator.executeReachAndFrequency(
          "1238",
          ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE,
          vidSamplingInterval = vidSamplingInterval { width = 1.0f },
          eventGroupFilter = EVENT_GROUP_FILTERING_LAMBDA_CROSS_PUB,
        )
      val requisitions = result.measurementInfo.requisitions
      assertThat(requisitions).hasSize(2)
      assertThat(requisitions.flatMap { it.eventGroups }.map { it.eventGroupReferenceId })
        .containsExactly(EDP7_DIRECT_EVENT_GROUP_REF_ID, EDPA_META_EVENT_GROUP_REF_ID)
      val protocol = result.measurementInfo.measurement.protocolConfig.protocolsList.single()
      assertThat(protocol.protocolCase).isEqualTo(ProtocolConfig.Protocol.ProtocolCase.TRUS_TEE)
      assertThat(protocol.trusTee.noiseMechanism)
        .isEqualTo(ProtocolConfig.NoiseMechanism.CONTINUOUS_GAUSSIAN)
      assertThat(protocol.trusTee.hasResultMinimumThresholds()).isFalse()

      val spec = result.measurementInfo.measurementSpec.reachAndFrequency
      // Fixed counts for the two publishers of the clean synthetic fixture.
      val fixtureCounts = longArrayOf(0, 944, 0, 883, 0, 40, 0, 21, 0, 1)
      assertThat(spec.maximumFrequency).isEqualTo(fixtureCounts.size)
      val expectedReach = result.expectedResult.reach.value
      assertWithMessage("Clean fixture reach").that(expectedReach).isEqualTo(fixtureCounts.sum())
      val expectedFrequencies = result.expectedResult.frequency.relativeFrequencyDistributionMap
      val expectedCounts =
        LongArray(spec.maximumFrequency) { index ->
          (expectedFrequencies.getOrDefault(index + 1L, 0.0) * expectedReach).roundToLong()
        }
      assertWithMessage("Clean fixture frequency counts")
        .that(expectedCounts.asList())
        .containsExactlyElementsIn(fixtureCounts.asList())
        .inOrder()
      val bounds =
        GaussianReachAndFrequencyBounds.fromExpectedCounts(
          fixtureCounts,
          spec.reachPrivacyParams.epsilon,
          spec.reachPrivacyParams.delta,
          spec.frequencyPrivacyParams.epsilon,
          spec.frequencyPrivacyParams.delta,
        )
      assertWithMessage("Reach below bound (fixture: %s)", expectedReach)
        .that(result.actualResult.reach.value)
        .isAtLeast(bounds.reach.first)
      assertWithMessage("Reach above bound (fixture: %s)", expectedReach)
        .that(result.actualResult.reach.value)
        .isAtMost(bounds.reach.last)
      val actualFrequencies = result.actualResult.frequency.relativeFrequencyDistributionMap
      assertThat(actualFrequencies.keys)
        .containsExactlyElementsIn(1L..spec.maximumFrequency.toLong())
      assertThat(actualFrequencies.values.sum()).isWithin(1e-9).of(1.0)
      for ((index, band) in bounds.frequencies.withIndex()) {
        val frequency = index + 1L
        val actual = actualFrequencies.getValue(frequency)
        assertWithMessage(
            "Frequency %s relative share (fixture count: %s)",
            frequency,
            expectedCounts[index],
          )
          .that(actual)
          .isAtLeast(band.start)
        assertWithMessage(
            "Frequency %s relative share (fixture count: %s)",
            frequency,
            expectedCounts[index],
          )
          .that(actual)
          .isAtMost(band.endInclusive)
      }
      verifyTrusTeeWorkItems(result.measurementInfo.measurement.name, startedAt)
    }

  @Test
  fun `EDPA EventGroup with non-default entity_type round-trips via the CMMS public API`() =
    runBlocking {
      val creativeId =
        listFixtureEventGroups(listOf("campaign", "creative-id")).first {
          it.eventGroupReferenceId == CREATIVE_ID_EVENT_GROUP_REF_ID
        }
      assertThat(creativeId.entityKey.entityType).isEqualTo("creative-id")
      assertThat(creativeId.entityKey.entityId).isEqualTo(CREATIVE_ID_ENTITY_ID)
      assertThat(creativeId.eventGroupMetadata.entityMetadata.fieldsMap).containsKey("placement")
    }

  @Test
  fun `direct measurement with creative-id entity-key-only event groups succeeds`() = runBlocking {
    mcSimulator.testDirectReachAndFrequency(
      "1241",
      1,
      eventGroupFilter = { it.eventGroupReferenceId == CREATIVE_ID_EVENT_GROUP_REF_ID },
      reportId = ENTITY_KEY_REPORT_ID,
    )
  }

  @Test
  fun `direct measurement with multi-entity-key blob filtering to one entity key succeeds`() =
    runBlocking {
      val missing = MULTI_CREATIVE_REF_IDS.toMutableSet()
      listFixtureEventGroups(listOf("creative-id")).firstOrNull {
        missing.remove(it.eventGroupReferenceId)
        missing.isEmpty()
      }
      assertThat(missing).isEmpty()

      mcSimulator.testDirectReachAndFrequency(
        "1242",
        1,
        eventGroupFilter = { it.eventGroupReferenceId in MULTI_CREATIVE_REF_IDS },
        reportId = ENTITY_KEY_REPORT_ID,
      )
    }

  @OptIn(ExperimentalCoroutinesApi::class) // For flattenConcat.
  private fun listFixtureEventGroups(entityTypes: List<String>): Flow<EventGroup> {
    return measurementSystem.publicEventGroupsStub
      .withAuthenticationKey(measurementSystem.apiAuthenticationKey)
      .listResources { pageToken: String ->
        val response =
          listEventGroups(
            listEventGroupsRequest {
              parent = measurementSystem.measurementConsumerName
              pageSize = 100
              this.pageToken = pageToken
              filter =
                ListEventGroupsRequestKt.filter {
                  dataProviderIn += measurementSystem.dataProviderNames
                  entityTypeIn += entityTypes
                }
            }
          )
        ResourceList(response.eventGroupsList, response.nextPageToken)
      }
      .flattenConcat()
  }

  interface MeasurementSystem {
    val runId: String
    val mcSimulator: MeasurementConsumerSimulator
    val publicEventGroupsStub: EventGroupsCoroutineStub
    val measurementConsumerName: String
    val apiAuthenticationKey: String
    val dataProviderNames: List<String>
  }

  companion object {
    // Allow cloud fulfillment to cold-start while still surfacing a stalled pipeline promptly.
    private val IMPRESSION_RESULT_POLLING_TIMEOUT = Duration.ofMinutes(15)

    private const val MC_ENCRYPTION_PRIVATE_KEY_NAME = "mc_enc_private.tink"
    private const val MC_CS_CERT_DER_NAME = "mc_cs_cert.der"
    private const val MC_CS_PRIVATE_KEY_DER_NAME = "mc_cs_private.der"

    // edp7's single-entity-key event group measured by the direct (single-publisher) measurements.
    // Its CMMS event_group_reference_id is derived from its `creative-id` entity key (see
    // impression_test_data_config.textproto + createEventGroups).
    const val EDP7_DIRECT_ENTITY_ID = "edpa-eg-direct-creative"
    val EDP7_DIRECT_EVENT_GROUP_REF_ID = "creative-id-$EDP7_DIRECT_ENTITY_ID"
    const val CREATIVE_ID_ENTITY_ID = "edpa-eg-creative-id-1"
    val CREATIVE_ID_EVENT_GROUP_REF_ID = "creative-id-$CREATIVE_ID_ENTITY_ID"
    const val MULTI_CREATIVE_A_ENTITY_ID = "edpa-eg-multi-creative-1"
    const val MULTI_CREATIVE_B_ENTITY_ID = "edpa-eg-multi-creative-2"
    val MULTI_CREATIVE_A_REF_ID = "creative-id-$MULTI_CREATIVE_A_ENTITY_ID"
    val MULTI_CREATIVE_B_REF_ID = "creative-id-$MULTI_CREATIVE_B_ENTITY_ID"
    val MULTI_CREATIVE_REF_IDS = setOf(MULTI_CREATIVE_A_REF_ID, MULTI_CREATIVE_B_REF_ID)
    // edpa_meta's single-entity-key event group (second publisher for the cross-publisher
    // measurement); its CMMS event_group_reference_id is derived from its `creative-id` entity key.
    const val EDPA_META_ENTITY_ID = "edpa-meta-creative"
    val EDPA_META_EVENT_GROUP_REF_ID = "creative-id-$EDPA_META_ENTITY_ID"

    // Entity-key measurements must not share a report with reference-id measurements: the
    // requisition fetcher groups requisitions by report and the results fulfiller rejects a group
    // that mixes reference-id and entity-key event groups. Route entity-key measurements to their
    // own report so each report's group is single-kind.
    const val ENTITY_KEY_REPORT_ID = "some-entity-key-report-id"

    val OUTPUT_DP_PARAMS = differentialPrivacyParams {
      epsilon = 0.1
      delta = 0.000001
    }

    val MC_ENCRYPTION_PRIVATE_KEY: PrivateKeyHandle by lazy {
      loadEncryptionPrivateKey(MC_ENCRYPTION_PRIVATE_KEY_NAME)
    }

    val SECRET_FILES_PATH: Path = Paths.get("src", "main", "k8s", "testing", "secretfiles")

    val MC_SIGNING_KEY: SigningKeyHandle by lazy {
      loadSigningKey(MC_CS_CERT_DER_NAME, MC_CS_PRIVATE_KEY_DER_NAME)
    }

    val MEASUREMENT_CONSUMER_SIGNING_CERTS: SigningCerts by lazy {
      val secretFiles = getRuntimePath(SECRET_FILES_PATH)
      val trustedCerts = secretFiles.resolve("mc_trusted_certs.pem").toFile()
      val cert = secretFiles.resolve("mc_tls.pem").toFile()
      val key = secretFiles.resolve("mc_tls.key").toFile()
      SigningCerts.fromPemFiles(cert, key, trustedCerts)
    }

    private val WORKSPACE_PATH: Path = Paths.get("wfa_measurement_system")

    fun getRuntimePath(workspaceRelativePath: Path): Path {
      return checkNotNull(
        org.wfanet.measurement.common.getRuntimePath(WORKSPACE_PATH.resolve(workspaceRelativePath))
      )
    }
  }
}
