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

import com.google.crypto.tink.InsecureSecretKeyAccess
import com.google.crypto.tink.RegistryConfiguration
import com.google.crypto.tink.TinkProtoKeysetFormat
import com.google.protobuf.ListValue
import com.google.protobuf.Struct
import com.google.protobuf.Value
import com.google.protobuf.util.JsonFormat
import java.io.File
import java.nio.file.Paths
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.Test
import org.wfanet.measurement.api.v2alpha.EventGroup
import org.wfanet.measurement.api.v2alpha.ListMeasurementsRequestKt
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.MeasurementsGrpcKt.MeasurementsCoroutineStub
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.listMeasurementsRequest
import org.wfanet.measurement.api.v2alpha.listRequisitionsRequest
import org.wfanet.measurement.api.v2alpha.unpack
import org.wfanet.measurement.api.withAuthenticationKey
import org.wfanet.measurement.common.grpc.testing.OpenIdProvider
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.config.access.OpenIdProvidersConfig
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.CONFIG
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.FIXTURE_NAME
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.LIST_DEADLINE_SECONDS
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.environment
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.impressionValidationParams
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.retryKingdom
import org.wfanet.measurement.integration.k8s.ImpressionValidationEnvironment.Companion.runtimePath
import org.wfanet.measurement.integration.testing.ImpressionValidationCases.Verdict
import org.wfanet.measurement.reporting.v2alpha.BasicReport
import org.wfanet.measurement.reporting.v2alpha.BasicReportsGrpcKt.BasicReportsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.Metric
import org.wfanet.measurement.reporting.v2alpha.MetricsGrpcKt.MetricsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ReportingSetKt
import org.wfanet.measurement.reporting.v2alpha.ReportingSetsGrpcKt.ReportingSetsCoroutineStub
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpecKt
import org.wfanet.measurement.reporting.v2alpha.basicReport
import org.wfanet.measurement.reporting.v2alpha.createBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.createReportingSetRequest
import org.wfanet.measurement.reporting.v2alpha.dimensionSpec
import org.wfanet.measurement.reporting.v2alpha.getBasicReportRequest
import org.wfanet.measurement.reporting.v2alpha.getMetricRequest
import org.wfanet.measurement.reporting.v2alpha.metricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.reportingImpressionQualificationFilter
import org.wfanet.measurement.reporting.v2alpha.reportingSet
import org.wfanet.measurement.reporting.v2alpha.reportingUnit
import org.wfanet.measurement.reporting.v2alpha.resultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.resultGroupSpec

/**
 * Runs one ungrouped BasicReport per impression validation verdict against the deployed Meta
 * impression-query function.
 *
 * The only input is the Meta campaign the cloud test targets. Its EventGroup supplies the interval,
 * and the fixtures that [SeedImpressionValidationFixturesCloudTest] seeded before it supply
 * impressions with the campaign's own count, a count in the warning band and a count past the
 * failure band. Each BasicReport's requisitions carry the EventGroup, interval and filter, and
 * Results Fulfiller is the only caller of the function. Its AMI requisition's filter only checks
 * for media types the campaign's EventGroup declares, so Results Fulfiller asks the function for an
 * unfiltered count and compares it. Its MRC requisition's viewability filter is skipped with
 * `FILTER_NOT_SUPPORTED`.
 *
 * Results Fulfiller selects impressions by entity key, so the three fixtures share the campaign's
 * key and only the current case's metadata is active. This test checks that the AMI Measurement of
 * the FAIL case is refused and the others succeed; the workflow checks the exported validation
 * metrics after it for the PASS and WARNING verdicts. Never log the campaign: it is advertiser data
 * and the test log is public.
 */
class ImpressionValidationCloudTest {
  private val deployment = ImpressionValidationEnvironment()
  private val dataProvider = deployment.dataProvider
  private val entityId: String =
    ImpressionValidationTarget(File(environment("IMPRESSION_VALIDATION_TARGET_FILE")))
      .string("entity_id")

  @Test
  fun `impression validation rates fulfilled counts as PASS, WARNING and FAIL`(): Unit =
    runBlocking {
      var fixtureRoot: String? = null
      var failure: Throwable? = null
      try {
        withTimeout(TEST_TIMEOUT) {
          val eventGroup =
            checkNotNull(
              campaignEventGroup(
                deployment.listEventGroups(setOf(ImpressionValidationCampaign.ENTITY_TYPE)),
                entityId,
              )
            ) {
              "The campaign has no EventGroup. $SEED_HINT"
            }
          check(eventGroup.state == EventGroup.State.ACTIVE) {
            "The campaign's EventGroup is not active"
          }
          val campaign = ImpressionValidationCampaign(entityId, eventGroup.dataAvailabilityInterval)
          val root = deployment.fixtureRoot(campaign)
          fixtureRoot = root
          val manifest =
            checkNotNull(deployment.readManifest(campaign)) {
              "No fixtures are seeded for the campaign's interval. $SEED_HINT"
            }
          manifest.checkCurrent(
            ImpressionValidationBands.of(impressionValidationParams(dataProvider))
          )
          val fixtures: Map<Verdict, Set<String>> =
            Verdict.entries.associateWith { verdict ->
              deployment.metadataBlobUris(manifest.prefixes.getValue(verdict)).also {
                check(it.isNotEmpty()) { "The $verdict fixture has no metadata. $SEED_HINT" }
              }
            }

          val reporting = Reporting()
          val kingdom = deployment.channel(CONFIG.kingdomPublicApiTarget, "mc_tls", "kingdom_root")
          val measurements =
            MeasurementsCoroutineStub(kingdom).withAuthenticationKey(CONFIG.apiAuthenticationKey)
          val requisitions =
            RequisitionsCoroutineStub(kingdom).withAuthenticationKey(CONFIG.apiAuthenticationKey)
          val expectations = ListValue.newBuilder()
          val runId = UUID.randomUUID().toString().take(8)
          val startTime = Instant.now()
          val campaignGroup = reporting.createCampaignGroup(eventGroup.name, runId)
          for (verdict in Verdict.entries) {
            deployment.activateOnly(root, fixtures.getValue(verdict))
            val basicReport =
              reporting.runBasicReport(campaign, campaignGroup, "$runId-${verdict.slug}")
            val (amiMeasurement, mrcMeasurement) =
              impressionMeasurements(measurements, reporting, basicReport.name, startTime)
            expectations.addValues(
              expectedOutcome(metaRequisition(requisitions, amiMeasurement), verdict.name)
            )
            expectations.addValues(
              expectedOutcome(
                metaRequisition(requisitions, mrcMeasurement),
                "SKIPPED",
                skipReason = "FILTER_NOT_SUPPORTED",
              )
            )
            // Written after each report, so the other suites' check can exclude these requisitions
            // even if a later report fails.
            writeExpectations(expectations)
            // A failure band refusal refuses the AMI requisition, which fails the BasicReport.
            if (verdict == Verdict.FAIL) {
              check(
                amiMeasurement.state == Measurement.State.FAILED &&
                  amiMeasurement.failure.reason == Measurement.Failure.Reason.REQUISITION_REFUSED
              ) {
                "The FAIL AMI Measurement ended ${amiMeasurement.state} " +
                  "(${amiMeasurement.failure.reason}), expected a refused requisition"
              }
              check(basicReport.state == BasicReport.State.FAILED) {
                "The FAIL BasicReport ended ${basicReport.state}, expected FAILED"
              }
            } else {
              check(amiMeasurement.state == Measurement.State.SUCCEEDED) {
                "The $verdict AMI Measurement ended ${amiMeasurement.state}, expected SUCCEEDED"
              }
              check(basicReport.state == BasicReport.State.SUCCEEDED) {
                "The $verdict BasicReport ended ${basicReport.state}, expected SUCCEEDED"
              }
            }
            logger.info(
              "The $verdict BasicReport ended ${basicReport.state} and its AMI Measurement " +
                "${amiMeasurement.state}"
            )
          }
        }
      } catch (e: Throwable) {
        failure = e
        throw e
      } finally {
        // Clean up even when cancelled, without hiding the failure that got here.
        withContext(NonCancellable) {
          try {
            // Keep the real campaign's synthetic impressions out of any later fulfillment.
            fixtureRoot?.let { deployment.activateOnly(it, emptySet()) }
          } catch (e: Exception) {
            failure?.addSuppressed(e) ?: throw e
          } finally {
            deployment.close()
          }
        }
      }
    }

  /**
   * Returns the AMI impression Measurement of [basicReport], whose requisition impression
   * validation compares.
   *
   * The MRC Measurement's filter also checks viewability, while the AMI filter only checks media
   * types.
   */
  private suspend fun impressionMeasurements(
    measurements: MeasurementsCoroutineStub,
    reporting: Reporting,
    basicReport: String,
    startTime: Instant,
  ): Pair<Measurement, Measurement> {
    val impressionMeasurements = mutableListOf<Measurement>()
    var pageToken = ""
    do {
      val page =
        retryKingdom(readOnly = true) {
          measurements
            .withDeadlineAfter(LIST_DEADLINE_SECONDS, TimeUnit.SECONDS)
            .withMaxInboundMessageSize(MAX_MEASUREMENTS_PAGE_BYTES)
            .listMeasurements(
              listMeasurementsRequest {
                parent = CONFIG.measurementConsumer
                pageSize = MEASUREMENTS_PAGE_SIZE
                this.pageToken = pageToken
                filter = ListMeasurementsRequestKt.filter { updatedAfter = startTime.toProtoTime() }
              }
            )
        }
      impressionMeasurements +=
        page.measurementsList.filter {
          val spec = it.measurementSpec.unpack<MeasurementSpec>()
          spec.hasImpression() && spec.reportingMetadata.basicReport == basicReport
        }
      pageToken = page.nextPageToken
      if (pageToken.isNotEmpty()) delay(KINGDOM_PAGE_INTERVAL)
    } while (pageToken.isNotEmpty())

    val (ami, mrc) =
      impressionMeasurements.partition { measurement ->
        val metric = measurement.measurementSpec.unpack<MeasurementSpec>().reportingMetadata.metric
        reporting.getMetric(metric).filtersList.all { MEDIA_PRESENCE_ONLY.matches(it) }
      }
    check(ami.size == 1 && mrc.size == 1) {
      "Expected one AMI and one MRC impression Measurement, found ${ami.size} and ${mrc.size}"
    }
    return ami.single() to mrc.single()
  }

  private suspend fun metaRequisition(
    requisitions: RequisitionsCoroutineStub,
    measurement: Measurement,
  ): String {
    val matches = mutableListOf<String>()
    var pageToken = ""
    do {
      val page =
        retryKingdom(readOnly = true) {
          requisitions
            .withDeadlineAfter(LIST_DEADLINE_SECONDS, TimeUnit.SECONDS)
            .listRequisitions(
              listRequisitionsRequest {
                parent = measurement.name
                pageSize = 50
                this.pageToken = pageToken
              }
            )
        }
      matches +=
        page.requisitionsList
          .filter {
            it.measurement == measurement.name && it.name.startsWith("$dataProvider/requisitions/")
          }
          .map { it.name }
      pageToken = page.nextPageToken
    } while (pageToken.isNotEmpty())
    check(matches.size == 1) { "Expected one Meta Requisition, found ${matches.size}" }
    return matches.single()
  }

  /** Writes the expected outcomes of the requisitions so far to the workflow's file. */
  private fun writeExpectations(expectations: ListValue.Builder) {
    val expected =
      Struct.newBuilder()
        .putFields("outcomes", Value.newBuilder().setListValue(expectations.build()).build())
        .build()
    File(environment("IMPRESSION_VALIDATION_EXPECTATIONS_FILE"))
      .writeText(JsonFormat.printer().omittingInsignificantWhitespace().print(expected))
  }

  private fun expectedOutcome(
    requisition: String,
    verdict: String,
    skipReason: String? = null,
  ): Value {
    val expectation =
      Struct.newBuilder()
        .putFields("requisition", Value.newBuilder().setStringValue(requisition).build())
        .putFields("verdict", Value.newBuilder().setStringValue(verdict).build())
    if (skipReason != null) {
      expectation.putFields("skip_reason", Value.newBuilder().setStringValue(skipReason).build())
    }
    return Value.newBuilder().setStructValue(expectation).build()
  }

  /** Reporting API calls as the MeasurementConsumer user the reporting suites use. */
  private inner class Reporting {
    private val channel =
      deployment.channel(CONFIG.reportingPublicApiTarget, "mc_tls", "reporting_root")
    private val credentials = run {
      val root = runtimePath(SECRET_FILES)
      val providers =
        OpenIdProvidersConfig.newBuilder()
          .also {
            JsonFormat.parser()
              .ignoringUnknownFields()
              .merge(runtimePath(OPEN_ID_PROVIDERS_CONFIG).toFile().readText(), it)
          }
          .build()
      OpenIdProvider(
          providers.providerConfigByIssuerMap.keys.first(),
          TinkProtoKeysetFormat.parseKeyset(
            root.resolve("open_id_provider.tink").toFile().readBytes(),
            InsecureSecretKeyAccess.get(),
            RegistryConfiguration.get(),
          ),
        )
        .generateCredentials(
          audience = CONFIG.reportingTokenAudience,
          subject = REPORTING_SUBJECT,
          // CreateBasicReport creates Reports, Metrics and MetricCalculationSpecs on the caller's
          // behalf.
          scopes =
            setOf(
              "reporting.reportingSets.createPrimitive",
              "reporting.basicReports.create",
              "reporting.basicReports.get",
              "reporting.reports.create",
              "reporting.metricCalculationSpecs.create",
              "reporting.metrics.create",
              "reporting.metrics.get",
            ),
          ttl = Duration.ofHours(3),
        )
    }
    private val reportingSets = ReportingSetsCoroutineStub(channel).withCallCredentials(credentials)
    private val basicReports = BasicReportsCoroutineStub(channel).withCallCredentials(credentials)
    private val metrics = MetricsCoroutineStub(channel).withCallCredentials(credentials)

    /** Creates a campaign group of the campaign's EventGroup. */
    suspend fun createCampaignGroup(eventGroup: String, runId: String): String {
      val reportingSetId = "$FIXTURE_NAME-$runId"
      return reportingSets
        .withDeadlineAfter(1, TimeUnit.MINUTES)
        .createReportingSet(
          createReportingSetRequest {
            parent = CONFIG.measurementConsumer
            this.reportingSetId = reportingSetId
            reportingSet = reportingSet {
              displayName = "Impression validation campaign"
              primitive = ReportingSetKt.primitive { cmmsEventGroups += eventGroup }
              campaignGroup = "${CONFIG.measurementConsumer}/reportingSets/$reportingSetId"
            }
          }
        )
        .name
    }

    /**
     * Runs an ungrouped BasicReport of the campaign's AMI and MRC impressions over its interval and
     * returns it once it ends.
     */
    suspend fun runBasicReport(
      campaign: ImpressionValidationCampaign,
      campaignGroup: String,
      basicReportId: String,
    ): BasicReport {
      val created =
        basicReports
          .withDeadlineAfter(5, TimeUnit.MINUTES)
          .createBasicReport(
            createBasicReportRequest {
              parent = CONFIG.measurementConsumer
              this.basicReportId = "$FIXTURE_NAME-$basicReportId"
              requestId = UUID.randomUUID().toString()
              basicReport = basicReport {
                title = "Impression validation"
                this.campaignGroup = campaignGroup
                modelLine = CONFIG.modelLine
                reportingInterval = campaign.reportingInterval()
                for (filter in listOf(AMI_FILTER, MRC_FILTER)) {
                  impressionQualificationFilters += reportingImpressionQualificationFilter {
                    impressionQualificationFilter = filter
                  }
                }
                resultGroupSpecs += resultGroupSpec {
                  title = "Impressions"
                  reportingUnit = reportingUnit { components += dataProvider }
                  metricFrequency = metricFrequencySpec { total = true }
                  dimensionSpec = dimensionSpec {}
                  resultGroupMetricSpec = resultGroupMetricSpec {
                    reportingUnit =
                      ResultGroupMetricSpecKt.reportingUnitMetricSetSpec {
                        cumulative =
                          ResultGroupMetricSpecKt.basicMetricSetSpec { impressions = true }
                      }
                  }
                }
              }
            }
          )
      while (true) {
        val basicReport =
          basicReports
            .withDeadlineAfter(1, TimeUnit.MINUTES)
            .getBasicReport(getBasicReportRequest { name = created.name })
        when (basicReport.state) {
          BasicReport.State.SUCCEEDED,
          BasicReport.State.FAILED -> return basicReport
          BasicReport.State.INVALID -> error("The BasicReport is INVALID")
          else -> delay(REPORT_POLL_INTERVAL)
        }
      }
    }

    suspend fun getMetric(name: String): Metric =
      metrics
        .withDeadlineAfter(1, TimeUnit.MINUTES)
        .getMetric(getMetricRequest { this.name = name })
  }

  companion object {
    private val logger = Logger.getLogger(ImpressionValidationCloudTest::class.java.name)
    private val SECRET_FILES = Paths.get("src/main/k8s/testing/secretfiles")
    private val OPEN_ID_PROVIDERS_CONFIG =
      Paths.get("src/main/k8s/local/open_id_providers_config.json")
    private const val SEED_HINT = "Run the Seed Impression Validation Fixtures workflow."
    private const val REPORTING_SUBJECT = "mc-user@example.com"
    private const val AMI_FILTER = "impressionQualificationFilters/ami"
    private const val MRC_FILTER = "impressionQualificationFilters/mrc"

    /** A filter of only event template presence checks, as the AMI filter is. */
    private val MEDIA_PRESENCE_ONLY =
      Regex("""^[\s(]*\w+\s*!=\s*null[\s)]*(\|\|[\s(]*\w+\s*!=\s*null[\s)]*)*$""")
    /**
     * Measurements of the other suites running alongside this one share the measurement consumer
     * and can be large, so pages stay small.
     */
    private const val MEASUREMENTS_PAGE_SIZE = 10
    private const val MAX_MEASUREMENTS_PAGE_BYTES = 32 * 1024 * 1024
    private val KINGDOM_PAGE_INTERVAL = 1.seconds
    private val REPORT_POLL_INTERVAL = 30.seconds
    private val TEST_TIMEOUT = 150.minutes
  }
}
