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

import com.google.crypto.tink.aead.AeadConfig
import com.google.crypto.tink.streamingaead.StreamingAeadConfig
import java.io.File
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.EventGroupKt
import org.wfanet.measurement.api.v2alpha.MediaType
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.createEventGroupRequest
import org.wfanet.measurement.api.v2alpha.updateEventGroupRequest
import org.wfanet.measurement.aws.kms.AwsKmsClientFactory
import org.wfanet.measurement.common.crypto.tink.AwsWebIdentityCredentials
import org.wfanet.measurement.edpaggregator.v1alpha.ResultsFulfillerParams.ImpressionValidationParams
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.FIXTURE_NAME
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.HIGH_OVERLAP_ENTITY_TYPES
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.RPC_DEADLINE_SECONDS
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.environment
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.impressionValidationParams
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.retryKingdom
import org.wfanet.measurement.integration.testing.ImpressionValidationCases

/**
 * Seeds the fixtures [ImpressionValidationCloudTest] runs against, for a real Meta campaign whose
 * impression count is known.
 *
 * It creates or updates the campaign's EventGroup with the campaign's interval, writes encrypted
 * impressions of the campaign with its own count, a count in the warning band and a count past the
 * failure band, registers them as inactive impression metadata, and then records where each fixture
 * is in a manifest.
 *
 * When `IMPRESSION_VALIDATION_ONLY_IF_NEEDED` is `true`, as before each EDPA reporting integration
 * test, it reuses the fixtures if the manifest matches the campaign, its interval, its count, the
 * `DataProvider`'s impression validation bands and the fixture format. Otherwise, as when the Seed
 * Impression Validation Fixtures workflow forces a refresh, it checks every fixture, writes any
 * missing day files and rewrites the manifest. Both make sure the campaign's EventGroup is current.
 *
 * Never log the campaign or its counts: they are advertiser data and the test log is public. The
 * impressions writer does log each date it writes, which reveals the campaign's flight dates but
 * not its identity.
 */
class SeedImpressionValidationFixturesCloudTest {
  private val target =
    ImpressionValidationTarget(File(environment("IMPRESSION_VALIDATION_TARGET_FILE")))
  private val deployment = ImpressionValidationEnvironment()
  private val validationParams: ImpressionValidationParams =
    impressionValidationParams(deployment.dataProvider)
  /** Whether to reuse fixtures whose manifest is current. */
  private val onlyIfNeeded: Boolean =
    when (val value = System.getenv("IMPRESSION_VALIDATION_ONLY_IF_NEEDED").orEmpty()) {
      "",
      "false" -> false
      "true" -> true
      else -> error("IMPRESSION_VALIDATION_ONLY_IF_NEEDED must be true or false, not $value")
    }

  @Test
  fun `seed PASS, WARNING and FAIL impression validation fixtures`(): Unit = runBlocking {
    // Name the requirement, not the value, so the secret is not logged.
    check(target.string("entity_type") == ImpressionValidationCampaign.ENTITY_TYPE) {
      "The impression validation target must be a ${ImpressionValidationCampaign.ENTITY_TYPE}"
    }
    val campaign = ImpressionValidationCampaign(target.string("entity_id"), target.interval())
    // Fail before writing anything if a BasicReport cannot cover the interval.
    campaign.reportingInterval()
    val counts =
      ImpressionValidationCases.fulfilledCounts(
        target.long("expected_impressions"),
        validationParams,
      )
    val bands = ImpressionValidationBands.of(validationParams)
    val expectedManifest =
      ImpressionValidationManifest(
        counts.mapValues { (verdict, count) -> deployment.fixturePrefix(campaign, verdict, count) },
        bands,
      )
    deployment.use {
      withTimeout(SEED_TIMEOUT) {
        ensureEventGroup(campaign)
        if (onlyIfNeeded && readManifestOrNull(campaign) == expectedManifest) {
          logger.info("Reusing the PASS, WARNING and FAIL impression validation fixtures")
          return@withTimeout
        }
        val prefixes =
          counts.mapValues { (verdict, count) ->
            deployment.ensureFixture(
              campaign,
              verdict,
              count,
              kmsClient,
              environment("EDPA_META_KEK_URI"),
            )
          }
        // Keep the campaign's synthetic impressions out of fulfillment until the cloud test
        // activates one fixture at a time.
        deployment.activateOnly(deployment.fixtureRoot(campaign), emptySet())
        deployment.writeManifest(campaign, ImpressionValidationManifest(prefixes, bands))
        logger.info("Seeded the PASS, WARNING and FAIL impression validation fixtures")
      }
    }
  }

  /** Returns the campaign's manifest, or null if there is none or it cannot be read as current. */
  private suspend fun readManifestOrNull(
    campaign: ImpressionValidationCampaign
  ): ImpressionValidationManifest? =
    try {
      deployment.readManifest(campaign)
    } catch (e: IllegalStateException) {
      // Such as a manifest from before the bands were recorded, which needs reseeding.
      logger.info("Reseeding the impression validation fixtures: ${e.message}")
      null
    }

  /**
   * Makes sure the campaign's EventGroup exists with the campaign's interval and media types.
   *
   * The Kingdom allows one EventGroup per entity key, so an existing one is updated, such as after
   * the interval changes.
   */
  private suspend fun ensureEventGroup(campaign: ImpressionValidationCampaign): EventGroup {
    val groups =
      deployment.listEventGroups(
        setOf(ImpressionValidationCampaign.ENTITY_TYPE) + HIGH_OVERLAP_ENTITY_TYPES
      )
    val existing = campaignEventGroup(groups, campaign.entityId)
    if (existing != null) {
      check(existing.state == EventGroup.State.ACTIVE) { "The campaign's EventGroup is not active" }
      if (
        existing.dataAvailabilityInterval == campaign.interval &&
          existing.mediaTypesList.toSet() == EVENT_GROUP_MEDIA_TYPES
      ) {
        return existing
      }
      logger.info("Updating the campaign's EventGroup")
      return retryKingdom {
        deployment.eventGroups
          .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
          .updateEventGroup(
            updateEventGroupRequest {
              eventGroup =
                existing.copy {
                  dataAvailabilityInterval = campaign.interval
                  mediaTypes.clear()
                  mediaTypes += EVENT_GROUP_MEDIA_TYPES
                }
            }
          )
      }
    }

    // Copy a high overlap EventGroup for the metadata the Kingdom requires, such as ad_metadata.
    val source =
      checkNotNull(groups.firstOrNull { it.entityKey.entityId.startsWith("high-overlap-") }) {
        "The high overlap EventGroups must be seeded first"
      }
    val requestId = UUID.randomUUID().toString()
    logger.info("Creating the campaign's EventGroup")
    return retryKingdom {
      deployment.eventGroups
        .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
        .createEventGroup(
          createEventGroupRequest {
            parent = deployment.dataProvider
            this.requestId = requestId
            eventGroup =
              source.copy {
                name = ""
                clearState()
                eventGroupReferenceId = "$FIXTURE_NAME-${campaign.digest}"
                dataAvailabilityInterval = campaign.interval
                // Describe the campaign, not the synthetic EventGroup this was copied from.
                eventGroupMetadata = eventGroupMetadata.copy { clearEntityMetadata() }
                // AMI then covers every declared media type, so it is validated unfiltered.
                mediaTypes.clear()
                mediaTypes += EVENT_GROUP_MEDIA_TYPES
                aggregatedActivities.clear()
                entityKey =
                  EventGroupKt.entityKey {
                    entityType = ImpressionValidationCampaign.ENTITY_TYPE
                    entityId = campaign.entityId
                  }
              }
          }
        )
    }
  }

  private val kmsClient by lazy {
    AwsKmsClientFactory()
      .getKmsClient(
        AwsWebIdentityCredentials(
          roleArn = environment("EDPA_META_AWS_ROLE_ARN"),
          webIdentityTokenFilePath = environment("AWS_WEB_IDENTITY_TOKEN_FILE"),
          roleSessionName = AWS_ROLE_SESSION_NAME,
          region = environment("EDPA_META_AWS_REGION"),
        )
      )
  }

  companion object {
    init {
      // The KMS key encryption key is an Aead and the data encryption key is a StreamingAead.
      AeadConfig.register()
      StreamingAeadConfig.register()
    }

    private val logger =
      Logger.getLogger(SeedImpressionValidationFixturesCloudTest::class.java.name)
    private const val AWS_ROLE_SESSION_NAME = "impression-validation-fixtures"
    private val EVENT_GROUP_MEDIA_TYPES: Set<MediaType> = setOf(MediaType.DISPLAY, MediaType.VIDEO)
    private val SEED_TIMEOUT = 90.minutes
  }
}
