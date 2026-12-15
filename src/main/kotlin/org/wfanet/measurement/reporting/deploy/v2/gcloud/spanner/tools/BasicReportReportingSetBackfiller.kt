/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.tools

import com.google.protobuf.Timestamp
import com.google.protobuf.util.Timestamps
import java.time.Instant
import java.util.UUID
import java.util.logging.Logger
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.flow.toList
import org.wfanet.measurement.common.db.r2dbc.postgres.PostgresDatabaseClient
import org.wfanet.measurement.common.identity.IdGenerator
import org.wfanet.measurement.common.identity.InternalId
import org.wfanet.measurement.gcloud.spanner.AsyncDatabaseClient
import org.wfanet.measurement.gcloud.spanner.statement
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.BasicReportResultDetails
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsPageTokenKt
import org.wfanet.measurement.internal.reporting.v2.ListBasicReportsRequestKt
import org.wfanet.measurement.internal.reporting.v2.ReportingSet
import org.wfanet.measurement.internal.reporting.v2.ReportingSetKt
import org.wfanet.measurement.internal.reporting.v2.ReportingUnit
import org.wfanet.measurement.internal.reporting.v2.StreamReportingSetsRequestKt
import org.wfanet.measurement.internal.reporting.v2.batchGetReportingSetsRequest
import org.wfanet.measurement.internal.reporting.v2.createReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.ensureSynthesizedCampaignGroupReportingSetRequest
import org.wfanet.measurement.internal.reporting.v2.listBasicReportsPageToken
import org.wfanet.measurement.internal.reporting.v2.reportingSet as internalReportingSet
import org.wfanet.measurement.internal.reporting.v2.streamReportingSetsRequest
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.BasicReportResult
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.readBasicReports
import org.wfanet.measurement.reporting.deploy.v2.gcloud.spanner.db.updateBasicReportResultDetails
import org.wfanet.measurement.reporting.deploy.v2.postgres.readers.EventGroupReader
import org.wfanet.measurement.reporting.deploy.v2.postgres.readers.ReportingSetReader
import org.wfanet.measurement.reporting.deploy.v2.postgres.writers.CreateReportingSet
import org.wfanet.measurement.reporting.deploy.v2.postgres.writers.EnsureSynthesizedCampaignGroupReportingSet
import org.wfanet.measurement.reporting.service.internal.CampaignGroupInvalidException
import org.wfanet.measurement.reporting.service.internal.ReportingSetNotFoundException

/**
 * Repairs Campaign Group references and component ReportingSet IDs on stored `BasicReport`s.
 *
 * Every SUCCEEDED `BasicReport`, across all `MeasurementConsumer`s, is examined. Each component
 * summary missing the field is resolved to the Campaign Group child `ReportingSet` whose membership
 * equals the component's `event_group_summaries`; a `ReportingSet` is created for a membership that
 * has no match.
 *
 * No Campaign Group or component `ReportingSet` is created and no `BasicReport` is updated unless
 * all of its component summaries resolve. Campaign Group synthesis is idempotent.
 *
 * Concurrent invocations are not safe. Each run builds its own in-memory view of the existing
 * `ReportingSet`s, and the minted IDs are random, so two runs against the same environment can
 * create duplicate `ReportingSet`s with identical membership without either reporting an error.
 *
 * @param dryRun when true, no write is issued to either database
 */
class BasicReportReportingSetBackfiller(
  private val spannerClient: AsyncDatabaseClient,
  private val postgresClient: PostgresDatabaseClient,
  private val idGenerator: IdGenerator,
  private val dryRun: Boolean,
  /** When set, only BasicReports created after this are examined. */
  private val createTimeAfter: Timestamp? = null,
  /** Restores partial recorded scopes and explicitly supported missing provider identities. */
  private val allowPartialLegacyResults: Boolean = false,
) {
  /** Identifies a Campaign Group. `ReportingSet` IDs are unique per `MeasurementConsumer`. */
  private data class CampaignGroupKey(
    val cmmsMeasurementConsumerId: String,
    val externalCampaignGroupId: String,
  )

  private data class CampaignGroupResolution(
    val effectiveKey: CampaignGroupKey,
    val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
    val reportingSetIdsByMembership: MutableMap<Set<ReportingSet.Primitive.EventGroupKey>, String>,
  )

  private data class CampaignGroupResolutionKey(
    val originalKey: CampaignGroupKey,
    val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  )

  private data class CampaignGroupUniverseKey(
    val cmmsMeasurementConsumerId: String,
    val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  )

  private data class CampaignGroupSource(
    val originalKey: CampaignGroupKey,
    val measurementConsumerId: InternalId,
    val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
    val requiresExactComponentMatch: Boolean,
    val reportingSetResult: ReportingSetReader.Result?,
  )

  private data class ComponentMembershipResolution(
    val membership: Set<ReportingSet.Primitive.EventGroupKey>?,
    val reason: String?,
  )

  private data class ComponentMembershipsResolution(
    val memberships: List<ComponentMembershipResolution>,
    val requiresProviderInferenceOptIn: Boolean,
  )

  private data class ComponentIdentityResolution(
    val externalReportingSetId: String?,
    val dataProviderEvidenceIds: Set<String>?,
    val reason: String?,
  )

  private data class EffectiveCampaignGroup(
    val key: CampaignGroupKey,
    val dryRunReportingSet: ReportingSet?,
  )

  /** Creation times of the scanned BasicReports in one anonymous blocking scenario. */
  data class UnmatchedScenarioCreateTimeRange(
    val earliestCreateTime: Timestamp,
    val latestCreateTime: Timestamp,
  )

  /** Outcome counts for a single [run]. */
  data class Result(
    val dryRun: Boolean,
    val allowPartialLegacyResults: Boolean,
    val optInReports: Int,
    val optInReportsBackfilled: Int,
    val optInReportsSkipped: Int,
    val providerInferenceReports: Int,
    val providerInferenceReportsBackfilled: Int,
    val providerInferenceReportsSkipped: Int,
    /** Aggregate blocked shapes with anonymous labels; contains no resource IDs. */
    val unmatchedScenarioHints: Map<String, Int>,
    val unmatchedScenarioCreateTimeRanges: Map<String, UnmatchedScenarioCreateTimeRange>,
    val examined: Int,
    val alreadyValid: Int,
    val updated: Int,
    /** Updated reports whose repairs used stored results without request specs. */
    val backfilledWithoutRequestSpecs: Int,
    /** Partial legacy reports needing repair that pass all other identity and membership checks. */
    val partialLegacyReports: Int,
    /** Partial legacy reports updated, or proposed for update in dry-run mode. */
    val partialLegacyReportsBackfilled: Int,
    /** Eligible partial legacy reports skipped because the opt-in is disabled. */
    val partialLegacyReportsSkipped: Int,
    /** Eligible partial reports with a group lacking one complete saved reference. */
    val complementaryPartialLegacyReports: Int,
    val complementaryPartialLegacyReportsBackfilled: Int,
    val complementaryPartialLegacyReportsSkipped: Int,
    val skipped: Int,
    val componentSummariesFilled: Int,
    val reportingSetsReused: Int,
    val reportingSetsCreated: Int,
    val unresolvedComponents: Int,
    val unresolvableMetricSetComponents: Int,
    val metricSetIdentityConflicts: Int,
    val dataProviderIdsFilled: Int,
    val primitiveCampaignGroupsMigrated: Int,
    val compositeCampaignGroupsMigrated: Int,
    val unresolvableCampaignGroupReferences: Int,
    val linkedResultsBlocking: Int,
    /** Whether the temporary read-path fallback can be removed after this run. */
    val readyToRemoveReadPathFallback: Boolean,
    /** Earliest create_time among the backfilled BasicReports, if any. */
    val earliestCreateTime: Timestamp?,
    /** Latest create_time among the backfilled BasicReports, if any. */
    val latestCreateTime: Timestamp?,
  ) {
    val referencedPartialLegacyReports: Int
      get() = partialLegacyReports - complementaryPartialLegacyReports

    val referencedPartialLegacyReportsBackfilled: Int
      get() = partialLegacyReportsBackfilled - complementaryPartialLegacyReportsBackfilled

    val referencedPartialLegacyReportsSkipped: Int
      get() = partialLegacyReportsSkipped - complementaryPartialLegacyReportsSkipped

    val standardReportsBackfilled: Int
      get() = updated - optInReportsBackfilled

    val otherReportsSkipped: Int
      get() = skipped - optInReportsSkipped

    /** Proposed BasicReport writes suppressed by dry-run, separate from blocking skips. */
    val reportWritesSuppressedByDryRun: Int
      get() = if (dryRun) updated else 0

    // Timestamp's own toString is multi-line, which would break this onto several lines.
    override fun toString(): String =
      "Result(dryRun=$dryRun, allowPartialLegacyResults=$allowPartialLegacyResults, " +
        "optInReports=$optInReports, " +
        "optInReportsBackfilled=$optInReportsBackfilled, " +
        "optInReportsSkipped=$optInReportsSkipped, " +
        "providerInferenceReports=$providerInferenceReports, " +
        "providerInferenceReportsBackfilled=$providerInferenceReportsBackfilled, " +
        "providerInferenceReportsSkipped=$providerInferenceReportsSkipped, " +
        "unmatchedScenarioTypes=${unmatchedScenarioHints.size}, " +
        "examined=$examined, alreadyValid=$alreadyValid, updated=$updated, " +
        "backfilledWithoutRequestSpecs=$backfilledWithoutRequestSpecs, " +
        "standardReportsBackfilled=$standardReportsBackfilled, " +
        "partialLegacyReports=$partialLegacyReports, " +
        "partialLegacyReportsBackfilled=$partialLegacyReportsBackfilled, " +
        "partialLegacyReportsSkipped=$partialLegacyReportsSkipped, " +
        "referencedPartialLegacyReports=$referencedPartialLegacyReports, " +
        "referencedPartialLegacyReportsBackfilled=$referencedPartialLegacyReportsBackfilled, " +
        "referencedPartialLegacyReportsSkipped=$referencedPartialLegacyReportsSkipped, " +
        "complementaryPartialLegacyReports=$complementaryPartialLegacyReports, " +
        "complementaryPartialLegacyReportsBackfilled=$complementaryPartialLegacyReportsBackfilled, " +
        "complementaryPartialLegacyReportsSkipped=$complementaryPartialLegacyReportsSkipped, " +
        "otherReportsSkipped=$otherReportsSkipped, " +
        "reportWritesSuppressedByDryRun=$reportWritesSuppressedByDryRun, " +
        "skipped=$skipped, componentSummariesFilled=$componentSummariesFilled, " +
        "reportingSetsReused=$reportingSetsReused, " +
        "reportingSetsCreated=$reportingSetsCreated, " +
        "unresolvedComponents=$unresolvedComponents, " +
        "unresolvableMetricSetComponents=$unresolvableMetricSetComponents, " +
        "metricSetIdentityConflicts=$metricSetIdentityConflicts, " +
        "dataProviderIdsFilled=$dataProviderIdsFilled, " +
        "primitiveCampaignGroupsMigrated=$primitiveCampaignGroupsMigrated, " +
        "compositeCampaignGroupsMigrated=$compositeCampaignGroupsMigrated, " +
        "unresolvableCampaignGroupReferences=$unresolvableCampaignGroupReferences, " +
        "linkedResultsBlocking=$linkedResultsBlocking, " +
        "readyToRemoveReadPathFallback=$readyToRemoveReadPathFallback, " +
        "earliestCreateTime=${formatTime(earliestCreateTime)}, " +
        "latestCreateTime=${formatTime(latestCreateTime)})"
  }

  private val unmatchedScenarioHints = mutableMapOf<String, Int>()
  private val unmatchedScenarioCreateTimeRanges =
    mutableMapOf<String, UnmatchedScenarioCreateTimeRange>()
  private var skipCategory = "other-check"
  private var optInReports = 0
  private var optInReportsBackfilled = 0
  private var optInReportsSkipped = 0
  private var providerInferenceReports = 0
  private var providerInferenceReportsBackfilled = 0
  private var providerInferenceReportsSkipped = 0
  private var alreadyValid = 0
  private var updated = 0
  private var backfilledWithoutRequestSpecs = 0
  private var partialLegacyReports = 0
  private var partialLegacyReportsBackfilled = 0
  private var partialLegacyReportsSkipped = 0
  private var complementaryPartialLegacyReports = 0
  private var complementaryPartialLegacyReportsBackfilled = 0
  private var complementaryPartialLegacyReportsSkipped = 0
  private var skipped = 0
  private var componentSummariesFilled = 0
  private val reusedReportingSetIds = mutableSetOf<String>()
  private val mintedReportingSetIds = mutableSetOf<String>()
  private var reportingSetsCreated = 0
  private var unresolvedComponents = 0
  private var unresolvableMetricSetComponents = 0
  private var metricSetIdentityConflicts = 0
  private var dataProviderIdsFilled = 0
  private var primitiveCampaignGroupsMigrated = 0
  private var compositeCampaignGroupsMigrated = 0
  private var unresolvableCampaignGroupReferences = 0
  private var linkedResultsBlocking = 0
  private var earliestCreateTime: Timestamp? = null
  private var latestCreateTime: Timestamp? = null
  private var examined = 0

  private val campaignGroupSources = mutableMapOf<CampaignGroupKey, CampaignGroupSource>()

  private val campaignGroupResolutionsBySource =
    mutableMapOf<CampaignGroupResolutionKey, CampaignGroupResolution>()

  /** Effective Campaign Group per complete EventGroup universe. */
  private val effectiveCampaignGroupsByUniverse =
    mutableMapOf<CampaignGroupUniverseKey, EffectiveCampaignGroup>()

  /** ReportingSet membership index shared by every source resolving to the Campaign Group. */
  private val campaignGroupResolutionsByEffectiveKey =
    mutableMapOf<CampaignGroupKey, CampaignGroupResolution>()

  private val unresolvableCampaignGroupKeys = mutableSetOf<CampaignGroupKey>()

  suspend fun run(): Result {
    // BasicReports is interleaved in MeasurementConsumers, so scoping each query to a
    // MeasurementConsumer turns a full table scan into a key-range read.
    val cmmsMeasurementConsumerIds: List<String> =
      spannerClient.readOnlyTransaction().use { txn ->
        txn
          .executeQuery(statement("SELECT CmmsMeasurementConsumerId FROM MeasurementConsumers"))
          .map { it.getString("CmmsMeasurementConsumerId") }
          .toList()
      }
    logger.info { "Scanning ${cmmsMeasurementConsumerIds.size} MeasurementConsumer(s)" }

    for (cmmsMeasurementConsumerId in cmmsMeasurementConsumerIds) {
      backfillMeasurementConsumer(cmmsMeasurementConsumerId)
      // Campaign Groups belong to a single MeasurementConsumer.
      campaignGroupSources.clear()
      campaignGroupResolutionsBySource.clear()
      effectiveCampaignGroupsByUniverse.clear()
      campaignGroupResolutionsByEffectiveKey.clear()
    }

    val result =
      Result(
        dryRun = dryRun,
        allowPartialLegacyResults = allowPartialLegacyResults,
        optInReports = optInReports,
        optInReportsBackfilled = optInReportsBackfilled,
        optInReportsSkipped = optInReportsSkipped,
        providerInferenceReports = providerInferenceReports,
        providerInferenceReportsBackfilled = providerInferenceReportsBackfilled,
        providerInferenceReportsSkipped = providerInferenceReportsSkipped,
        unmatchedScenarioHints = unmatchedScenarioHints.toMap(),
        unmatchedScenarioCreateTimeRanges = unmatchedScenarioCreateTimeRanges.toMap(),
        examined = examined,
        alreadyValid = alreadyValid,
        updated = updated,
        backfilledWithoutRequestSpecs = backfilledWithoutRequestSpecs,
        partialLegacyReports = partialLegacyReports,
        partialLegacyReportsBackfilled = partialLegacyReportsBackfilled,
        partialLegacyReportsSkipped = partialLegacyReportsSkipped,
        complementaryPartialLegacyReports = complementaryPartialLegacyReports,
        complementaryPartialLegacyReportsBackfilled = complementaryPartialLegacyReportsBackfilled,
        complementaryPartialLegacyReportsSkipped = complementaryPartialLegacyReportsSkipped,
        skipped = skipped,
        componentSummariesFilled = componentSummariesFilled,
        reportingSetsReused = reusedReportingSetIds.size,
        reportingSetsCreated = reportingSetsCreated,
        unresolvedComponents = unresolvedComponents,
        unresolvableMetricSetComponents = unresolvableMetricSetComponents,
        metricSetIdentityConflicts = metricSetIdentityConflicts,
        dataProviderIdsFilled = dataProviderIdsFilled,
        primitiveCampaignGroupsMigrated = primitiveCampaignGroupsMigrated,
        compositeCampaignGroupsMigrated = compositeCampaignGroupsMigrated,
        unresolvableCampaignGroupReferences = unresolvableCampaignGroupReferences,
        linkedResultsBlocking = linkedResultsBlocking,
        readyToRemoveReadPathFallback =
          createTimeAfter == null &&
            skipped == 0 &&
            unresolvableMetricSetComponents == 0 &&
            metricSetIdentityConflicts == 0 &&
            (!dryRun ||
              (updated == 0 &&
                primitiveCampaignGroupsMigrated == 0 &&
                compositeCampaignGroupsMigrated == 0)),
        earliestCreateTime = earliestCreateTime,
        latestCreateTime = latestCreateTime,
      )
    printSummary(result)
    if (result.unmatchedScenarioHints.isNotEmpty()) {
      println("Unmatched scenario hints (anonymous labels reset for each BasicReport):")
      val hints =
        result.unmatchedScenarioHints.entries.sortedWith(
          compareByDescending<Map.Entry<String, Int>> { it.value }.thenBy { it.key }
        )
      for ((hint, count) in hints.take(20)) {
        val range = result.unmatchedScenarioCreateTimeRanges.getValue(hint)
        println(
          "  $count BasicReport(s): $hint; " +
            "createTimeFrom=${formatTime(range.earliestCreateTime)}; " +
            "createTimeTo=${formatTime(range.latestCreateTime)}"
        )
      }
      if (hints.size > 20)
        println(
          "  ${hints.drop(20).sumOf { it.value }} BasicReport(s) in ${hints.size - 20} other scenario types"
        )
    }
    logger.info { result.toString() }
    return result
  }

  /** Pages through one MeasurementConsumer's SUCCEEDED BasicReports. */
  private suspend fun backfillMeasurementConsumer(measurementConsumerId: String) {
    var pageToken: ListBasicReportsPageToken? = null
    do {
      val page: List<BasicReportResult> =
        spannerClient.readOnlyTransaction().use { txn ->
          txn
            .readBasicReports(
              filter =
                ListBasicReportsRequestKt.filter {
                  cmmsMeasurementConsumerId = measurementConsumerId
                  state = BasicReport.State.SUCCEEDED
                  if (this@BasicReportReportingSetBackfiller.createTimeAfter != null) {
                    createTimeAfter = this@BasicReportReportingSetBackfiller.createTimeAfter
                  }
                },
              limit = PAGE_SIZE + 1,
              pageToken = pageToken,
            )
            .toList()
        }

      val hasNextPage = page.size == PAGE_SIZE + 1
      val basicReportResults = if (hasNextPage) page.subList(0, PAGE_SIZE) else page
      for (basicReportResult in basicReportResults) {
        examined++
        val skippedBefore = skipped
        val optInSkippedBefore = optInReportsSkipped
        skipCategory = "other-check"
        backfillBasicReport(basicReportResult)
        if (skipped > skippedBefore && optInReportsSkipped == optInSkippedBefore) {
          recordUnmatchedScenarioHint(basicReportResult.basicReport, skipCategory)
        }
      }

      pageToken =
        if (hasNextPage) {
          val last = basicReportResults.last().basicReport
          listBasicReportsPageToken {
            lastBasicReport =
              ListBasicReportsPageTokenKt.previousPageEnd {
                createTime = last.createTime
                cmmsMeasurementConsumerId = last.cmmsMeasurementConsumerId
                externalBasicReportId = last.externalBasicReportId
              }
          }
        } else {
          null
        }
    } while (pageToken != null)
  }

  private suspend fun backfillBasicReport(basicReportResult: BasicReportResult) {
    val basicReport: BasicReport = basicReportResult.basicReport
    val externalBasicReportId: String = basicReport.externalBasicReportId

    val unresolvableComponents: Int =
      basicReport.resultDetails.resultGroupsList.sumOf { resultGroup ->
        resultGroup.resultsList.sumOf { result ->
          result.metricSet.reportingSetComponentsList.count { it.externalReportingSetId.isEmpty() }
        }
      }
    if (unresolvableComponents > 0) {
      logger.warning {
        "BasicReport $externalBasicReportId has $unresolvableComponents " +
          "metric_set.reporting_set_components entries without external_reporting_set_id. " +
          "These carry no membership and cannot be backfilled."
      }
      unresolvableMetricSetComponents += unresolvableComponents
    }
    val metricIdentityConflicts =
      countMetricIdentityConflicts(
        basicReport,
        basicReport.resultDetails,
        deferBlankSummaryProviderIds = true,
      )
    metricSetIdentityConflicts += metricIdentityConflicts
    val customSummaryCountMismatches = countCustomSummaryCountMismatches(basicReport)
    val providerSummaryCoverageMismatches =
      countDataProviderSummaryCoverageMismatches(
        basicReport,
        basicReport.resultDetails,
        deferBlankSummaryProviderIds = true,
      )
    val legacyReportingUnits = checkLegacyReportingUnits(basicReport)
    unresolvedComponents +=
      customSummaryCountMismatches +
        providerSummaryCoverageMismatches +
        legacyReportingUnits.conflictingGroups
    if (
      unresolvableComponents > 0 ||
        metricIdentityConflicts > 0 ||
        customSummaryCountMismatches > 0 ||
        providerSummaryCoverageMismatches > 0 ||
        legacyReportingUnits.conflictingGroups > 0
    ) {
      skipCategory =
        buildList {
            if (unresolvableComponents > 0) add("missing-metric-identity")
            if (metricIdentityConflicts > 0) add("metric-identity-conflict")
            if (customSummaryCountMismatches > 0) add("custom-summary-count")
            if (providerSummaryCoverageMismatches > 0) add("missing-provider-summary")
            if (legacyReportingUnits.conflictingGroups > 0) add("unsupported-legacy-shape")
          }
          .joinToString("+")
      skipped++
      return
    }

    val resultDetailsBuilder: BasicReportResultDetails.Builder =
      basicReport.resultDetails.toBuilder()
    val componentSummaries =
      resultDetailsBuilder.resultGroupsBuilderList
        .flatMap { it.resultsBuilderList }
        .flatMap {
          it.metadataBuilder.reportingUnitSummaryBuilder.reportingUnitComponentSummaryBuilderList
        }
    val componentIdentityResolutions = resolveComponentIdentities(basicReport)
    check(componentIdentityResolutions.size == componentSummaries.size)
    skipCategory = "component-identity"
    val invalidIdentities = componentIdentityResolutions.filter { it.reason != null }
    if (invalidIdentities.isNotEmpty()) {
      for (identity in invalidIdentities) {
        logger.warning {
          "BasicReport $externalBasicReportId cannot resolve a component: ${identity.reason}."
        }
      }
      unresolvedComponents += invalidIdentities.size
      skipped++
      return
    }
    val componentIndexesNeedingRepair =
      componentSummaries.indices.filter {
        componentSummaries[it].externalReportingSetId.isEmpty() ||
          (componentSummaries[it].cmmsDataProviderId.isEmpty() &&
            componentIdentityResolutions[it].dataProviderEvidenceIds != null)
      }
    skipCategory = "campaign-group"
    val campaignGroupKey =
      CampaignGroupKey(basicReport.cmmsMeasurementConsumerId, basicReport.externalCampaignGroupId)
    if (campaignGroupKey in unresolvableCampaignGroupKeys) {
      recordUnresolvableCampaignGroup(externalBasicReportId, campaignGroupKey)
      return
    }
    val campaignGroupSource =
      try {
        campaignGroupSources.getOrPut(campaignGroupKey) {
          readCampaignGroupSource(campaignGroupKey)
        }
      } catch (e: CampaignGroupInvalidException) {
        recordUnresolvableCampaignGroup(externalBasicReportId, campaignGroupKey)
        return
      } catch (e: ReportingSetNotFoundException) {
        recordUnresolvableCampaignGroup(externalBasicReportId, campaignGroupKey)
        return
      }

    skipCategory = "migration-without-request-evidence"
    val campaignGroupChanged = campaignGroupSource.reportingSetResult != null
    val hasStoredResultGroupSpecs = basicReport.details.resultGroupSpecsCount > 0
    if (
      campaignGroupChanged &&
        !hasStoredResultGroupSpecs &&
        componentSummaries.any { it.externalReportingSetId.isNotEmpty() }
    ) {
      unresolvedComponents++
      skipped++
      logger.warning {
        "BasicReport $externalBasicReportId has populated component ReportingSet IDs without " +
          "stored request evidence. Not updating its Campaign Group."
      }
      return
    }
    skipCategory = "missing-result-metadata"
    if (
      (campaignGroupChanged || !hasStoredResultGroupSpecs) &&
        ((hasStoredResultGroupSpecs &&
          basicReport.details.resultGroupSpecsCount !=
            basicReport.resultDetails.resultGroupsCount) ||
          basicReport.resultDetails.resultGroupsCount == 0 ||
          basicReport.resultDetails.resultGroupsList.any { group ->
            group.resultsCount == 0 ||
              (!hasStoredResultGroupSpecs &&
                group.resultsList.any {
                  it.metadata.reportingUnitSummary.reportingUnitComponentSummaryCount == 0
                })
          })
    ) {
      unresolvedComponents++
      skipped++
      logger.warning {
        "BasicReport $externalBasicReportId has missing or empty result groups or component " +
          "summaries. Not updating."
      }
      return
    }

    skipCategory = "linked-results-migration"
    if (campaignGroupChanged && basicReportResult.reportResultId != null) {
      linkedResultsBlocking++
      skipped++
      logger.warning {
        "BasicReport $externalBasicReportId has linked ReportingSetResults. Its Campaign Group " +
          "cannot be changed without also migrating those ReportingSet references; not updating."
      }
      return
    }

    // Validate every component, including populated IDs, before deciding which fields to repair.
    val componentIndexesToResolve: List<Int> = componentSummaries.indices.toList()
    val componentSummariesToResolve = componentIndexesToResolve.map { componentSummaries[it] }
    val componentIdentitiesToResolve =
      componentIndexesToResolve.map { componentIdentityResolutions[it] }

    // Resolution is separated from minting so that the Postgres writes are gated on the same
    // all-or-nothing guarantee as the Spanner write. Minting inline would leave a ReportingSet
    // orphaned whenever a later component summary in the same BasicReport turns out
    // unresolvable, since the BasicReport itself is then skipped.
    //
    // The component's own EventGroups are what the BasicReport was computed over. Prefer a
    // populated DataProvider. A blank identity needs explicit request or metric evidence.
    // Ambiguous directory ownership additionally requires a stored request and the legacy opt-in.
    val dataProviderComponents =
      componentSummariesToResolve.zip(componentIdentitiesToResolve).filter { (_, identity) ->
        identity.externalReportingSetId == null && identity.reason == null
      }
    val dataProviderMemberships =
      resolveComponentMemberships(
        campaignGroupSource.measurementConsumerId,
        dataProviderComponents.map { (componentSummary, _) ->
          @Suppress("DEPRECATION") // Only source of membership for these BasicReports.
          ComponentEventGroups(
            componentSummary.cmmsDataProviderId,
            componentSummary.eventGroupSummariesList.map { it.cmmsEventGroupId },
          )
        },
        dataProviderComponents.map { (_, identity) -> identity.dataProviderEvidenceIds },
        allowAmbiguousOwnership = hasStoredResultGroupSpecs,
      )
    val requiresProviderInferenceOptIn =
      dataProviderMemberships.requiresProviderInferenceOptIn ||
        (!hasStoredResultGroupSpecs &&
          dataProviderComponents.any { (summary, identity) ->
            summary.cmmsDataProviderId.isEmpty() && identity.dataProviderEvidenceIds != null
          })
    val dataProviderMembershipResolutions = dataProviderMemberships.memberships.iterator()
    val customMembershipsByReportingSetId = mutableMapOf<String, ComponentMembershipResolution>()
    val providerMembershipsByReportingSetId = mutableMapOf<String, ComponentMembershipResolution>()
    val membershipResolutions: List<ComponentMembershipResolution> = buildList {
      for ((componentIndex, identity) in componentIdentitiesToResolve.withIndex()) {
        val customReportingSetId = identity.externalReportingSetId
        val resolution =
          when {
            identity.reason != null -> ComponentMembershipResolution(null, identity.reason)
            customReportingSetId != null ->
              customMembershipsByReportingSetId.getOrPut(customReportingSetId) {
                resolveCustomComponentMembership(
                  basicReport.cmmsMeasurementConsumerId,
                  customReportingSetId,
                )
              }
            else -> dataProviderMembershipResolutions.next()
          }
        val membership = resolution.membership
        val metadataValidatedResolution =
          if (membership == null) {
            resolution
          } else if (customReportingSetId == null) {
            val componentSummary = componentSummariesToResolve[componentIndex]
            val providerIds = membership.map { it.cmmsDataProviderId }.toSet()
            val requestedProviderIds = identity.dataProviderEvidenceIds
            if (
              providerIds.size != 1 ||
                (requestedProviderIds != null && !requestedProviderIds.containsAll(providerIds))
            ) {
              ComponentMembershipResolution(
                null,
                "its EventGroups do not identify one requested DataProvider",
              )
            } else if (componentSummary.externalReportingSetId.isNotEmpty()) {
              val referencedMembership =
                providerMembershipsByReportingSetId.getOrPut(
                  componentSummary.externalReportingSetId
                ) {
                  resolveDataProviderReportingSetMembership(
                    basicReport.cmmsMeasurementConsumerId,
                    componentSummary.externalReportingSetId,
                  )
                }
              when {
                referencedMembership.membership == null -> referencedMembership
                referencedMembership.membership != membership ->
                  ComponentMembershipResolution(
                    null,
                    "its recorded EventGroups do not match DataProvider ReportingSet " +
                      componentSummary.externalReportingSetId,
                  )
                else -> resolution
              }
            } else {
              resolution
            }
          } else {
            val componentSummary = componentSummariesToResolve[componentIndex]
            @Suppress("DEPRECATION") // Only stored record of legacy component membership.
            val recordedEventGroupCounts: Map<String, Int> =
              componentSummary.eventGroupSummariesList
                .groupingBy { it.cmmsEventGroupId }
                .eachCount()
            val reportingSetEventGroupCounts: Map<String, Int> =
              membership.groupingBy { it.cmmsEventGroupId }.eachCount()
            if (recordedEventGroupCounts == reportingSetEventGroupCounts) {
              resolution
            } else {
              ComponentMembershipResolution(
                null,
                "its recorded EventGroups do not match custom ReportingSet " + customReportingSetId,
              )
            }
          }
        add(
          if (
            !campaignGroupChanged &&
              metadataValidatedResolution.membership != null &&
              !campaignGroupSource.eventGroupKeys.containsAll(
                metadataValidatedResolution.membership
              )
          ) {
            ComponentMembershipResolution(
              null,
              "its EventGroups are not all in the Campaign Group universe",
            )
          } else {
            metadataValidatedResolution
          }
        )
      }
    }

    skipCategory = "component-membership"
    var unresolved = 0
    for ((componentSummary, resolution) in componentSummariesToResolve.zip(membershipResolutions)) {
      if (resolution.membership == null) {
        logger.warning {
          "BasicReport $externalBasicReportId has an unresolvable component summary for " +
            "DataProvider ${componentSummary.cmmsDataProviderId}: ${resolution.reason}."
        }
        unresolved++
      }
    }

    unresolvedComponents += unresolved
    if (unresolved > 0) {
      skipCategory =
        membershipResolutions
          .filter { it.membership == null }
          .map { resolution ->
            val reason = resolution.reason.orEmpty()
            when {
              "multiple" in reason || "ambiguous" in reason -> "ambiguous-provider-or-membership"
              "not known" in reason || "not found" in reason || "no EventGroups" in reason ->
                "missing-membership"
              "Campaign Group universe" in reason -> "outside-campaign-group"
              else -> "component-membership-conflict"
            }
          }
          .distinct()
          .sorted()
          .joinToString("+")
      logger.warning {
        "BasicReport $externalBasicReportId left with $unresolved unresolved component(s); " +
          "not updating."
      }
      skipped++
      return
    }

    // Resolve blank provider identities before validating metric coverage or creating resources.
    val componentIndexesMissingDataProviderId =
      componentSummariesToResolve.indices
        .filter {
          componentSummariesToResolve[it].cmmsDataProviderId.isEmpty() &&
            componentIdentitiesToResolve[it].externalReportingSetId == null
        }
        .toSet()
    for (componentIndex in componentIndexesMissingDataProviderId) {
      checkNotNull(componentIdentitiesToResolve[componentIndex].dataProviderEvidenceIds)
      componentSummariesToResolve[componentIndex].cmmsDataProviderId =
        checkNotNull(membershipResolutions[componentIndex].membership).first().cmmsDataProviderId
    }
    val resolvedResultDetails: BasicReportResultDetails = resultDetailsBuilder.build()
    val resolvedMetricIdentityConflicts =
      countMetricIdentityConflicts(
        basicReport,
        resolvedResultDetails,
        deferBlankSummaryProviderIds = false,
      )
    metricSetIdentityConflicts += resolvedMetricIdentityConflicts
    val resolvedProviderSummaryCoverageMismatches =
      countDataProviderSummaryCoverageMismatches(
        basicReport,
        resolvedResultDetails,
        deferBlankSummaryProviderIds = false,
      )
    unresolvedComponents += resolvedProviderSummaryCoverageMismatches
    skipCategory =
      if (resolvedMetricIdentityConflicts > 0) "metric-identity-conflict"
      else "missing-provider-summary"
    if (resolvedMetricIdentityConflicts > 0 || resolvedProviderSummaryCoverageMismatches > 0) {
      skipped++
      return
    }

    skipCategory = "campaign-group-universe"
    val targetCampaignGroupEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey> =
      if (campaignGroupChanged) {
        membershipResolutions.flatMap { checkNotNull(it.membership) }.toSet()
      } else {
        campaignGroupSource.eventGroupKeys
      }
    if (
      campaignGroupChanged &&
        !targetCampaignGroupEventGroupKeys.containsAll(campaignGroupSource.eventGroupKeys)
    ) {
      unresolvableCampaignGroupReferences++
      skipped++
      logger.warning {
        "BasicReport $externalBasicReportId does not contain every EventGroup from ReportingSet " +
          "${campaignGroupKey.externalCampaignGroupId}; not updating."
      }
      return
    }
    if (
      campaignGroupChanged &&
        campaignGroupSource.requiresExactComponentMatch &&
        membershipResolutions.none { it.membership == campaignGroupSource.eventGroupKeys }
    ) {
      unresolvableCampaignGroupReferences++
      skipped++
      logger.warning {
        "BasicReport $externalBasicReportId does not contain a component matching ReportingSet " +
          "${campaignGroupKey.externalCampaignGroupId}; not updating."
      }
      return
    }

    if (!campaignGroupChanged && componentIndexesNeedingRepair.isEmpty()) {
      alreadyValid++
      return
    }

    val requiresOptIn = legacyReportingUnits.hasPartialResults || requiresProviderInferenceOptIn
    if (requiresOptIn) {
      optInReports++
      if (requiresProviderInferenceOptIn) providerInferenceReports++
      if (legacyReportingUnits.hasPartialResults) {
        partialLegacyReports++
        if (legacyReportingUnits.hasComplementaryResults) complementaryPartialLegacyReports++
      }
      if (!allowPartialLegacyResults) {
        optInReportsSkipped++
        if (requiresProviderInferenceOptIn) providerInferenceReportsSkipped++
        if (legacyReportingUnits.hasPartialResults) {
          partialLegacyReportsSkipped++
          if (legacyReportingUnits.hasComplementaryResults)
            complementaryPartialLegacyReportsSkipped++
        }
        unresolvedComponents++
        skipped++
        logger.warning {
          "BasicReport $externalBasicReportId has eligible legacy repairs requiring " +
            "--allow-partial-legacy-results (partial=${legacyReportingUnits.hasPartialResults}, " +
            "providerInference=$requiresProviderInferenceOptIn). Not updating."
        }
        return
      }
      logger.info {
        "BasicReport $externalBasicReportId is restoring recorded scopes and inferred provider " +
          "identities under --allow-partial-legacy-results."
      }
    }

    skipCategory = "campaign-group-materialization"
    val campaignGroupResolutionKey =
      CampaignGroupResolutionKey(campaignGroupKey, targetCampaignGroupEventGroupKeys)
    val campaignGroupResolution =
      try {
        campaignGroupResolutionsBySource.getOrPut(campaignGroupResolutionKey) {
          materializeCampaignGroup(campaignGroupSource, targetCampaignGroupEventGroupKeys)
        }
      } catch (e: CampaignGroupInvalidException) {
        recordUnresolvableCampaignGroup(externalBasicReportId, campaignGroupKey)
        return
      } catch (e: ReportingSetNotFoundException) {
        recordUnresolvableCampaignGroup(externalBasicReportId, campaignGroupKey)
        return
      }
    val effectiveCampaignGroupKey = campaignGroupResolution.effectiveKey
    val reportingSetIdsByMembership = campaignGroupResolution.reportingSetIdsByMembership

    // A Campaign Group change remaps provider IDs; otherwise preserve validated populated IDs.
    val componentIndexesToUpdate =
      if (campaignGroupChanged) componentIndexesToResolve else componentIndexesNeedingRepair
    for (componentIndex in componentIndexesToUpdate) {
      val componentSummary = componentSummariesToResolve[componentIndex]
      val identity = componentIdentitiesToResolve[componentIndex]
      val customReportingSetId = identity.externalReportingSetId
      if (customReportingSetId != null) {
        if (componentSummary.externalReportingSetId != customReportingSetId) {
          componentSummary.externalReportingSetId = customReportingSetId
          componentSummariesFilled++
        }
        continue
      }
      val resolution = membershipResolutions[componentIndex]
      val membership: Set<ReportingSet.Primitive.EventGroupKey> =
        checkNotNull(resolution.membership)
      if (componentIndex in componentIndexesMissingDataProviderId) {
        dataProviderIdsFilled++
      }
      if (!campaignGroupChanged && componentSummary.externalReportingSetId.isNotEmpty()) {
        continue
      }
      val existingId: String? = reportingSetIdsByMembership[membership]
      if (existingId != null) {
        componentSummary.externalReportingSetId = existingId
        componentSummariesFilled++
        // A ReportingSet this run created and then found again in the index is not a reuse.
        if (existingId !in mintedReportingSetIds) {
          reusedReportingSetIds.add(existingId)
        }
        continue
      }

      val mintedId: String = mintReportingSet(effectiveCampaignGroupKey, membership)
      reportingSetIdsByMembership[membership] = mintedId
      componentSummary.externalReportingSetId = mintedId
      componentSummariesFilled++
      mintedReportingSetIds.add(mintedId)
      reportingSetsCreated++
    }

    recordCreateTime(basicReport.createTime)
    if (!dryRun) {
      val resultDetails: BasicReportResultDetails = resultDetailsBuilder.build()
      spannerClient.readWriteTransaction().run { txn ->
        txn.updateBasicReportResultDetails(
          measurementConsumerId = basicReportResult.measurementConsumerId,
          basicReportId = basicReportResult.basicReportId,
          externalCampaignGroupId = effectiveCampaignGroupKey.externalCampaignGroupId,
          resultDetails = resultDetails,
        )
      }
    }
    updated++
    if (requiresOptIn) optInReportsBackfilled++
    if (requiresProviderInferenceOptIn) providerInferenceReportsBackfilled++
    if (legacyReportingUnits.hasPartialResults) {
      partialLegacyReportsBackfilled++
      if (legacyReportingUnits.hasComplementaryResults) {
        complementaryPartialLegacyReportsBackfilled++
      }
    }
    if (!hasStoredResultGroupSpecs) {
      backfilledWithoutRequestSpecs++
    }
  }

  private fun recordUnresolvableCampaignGroup(
    externalBasicReportId: String,
    campaignGroupKey: CampaignGroupKey,
  ) {
    unresolvableCampaignGroupKeys.add(campaignGroupKey)
    unresolvableCampaignGroupReferences++
    skipped++
    logger.warning {
      "BasicReport $externalBasicReportId references ReportingSet " +
        "${campaignGroupKey.externalCampaignGroupId} as its Campaign Group, but it cannot be " +
        "repaired automatically. Leaving the BasicReport unchanged and marking the environment " +
        "not ready to remove the read-path fallback."
    }
  }

  private fun recordCreateTime(createTime: Timestamp) {
    val earliest = earliestCreateTime
    if (earliest == null || Timestamps.compare(createTime, earliest) < 0) {
      earliestCreateTime = createTime
    }
    val latest = latestCreateTime
    if (latest == null || Timestamps.compare(createTime, latest) > 0) {
      latestCreateTime = createTime
    }
  }

  private data class ComponentEventGroups(
    val cmmsDataProviderId: String,
    val cmmsEventGroupIds: List<String>,
  )

  private data class LegacyReportingUnitCheck(
    val conflictingGroups: Int,
    val hasPartialResults: Boolean,
    val hasComplementaryResults: Boolean,
  )

  private fun checkLegacyReportingUnits(basicReport: BasicReport): LegacyReportingUnitCheck {
    if (basicReport.details.resultGroupSpecsCount > 0) {
      return LegacyReportingUnitCheck(0, false, false)
    }
    var mismatches = 0
    var hasPartialResults = false
    var hasComplementaryResults = false
    for ((groupIndex, group) in basicReport.resultDetails.resultGroupsList.withIndex()) {
      val reportingUnits =
        group.resultsList.map { result ->
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.map { summary ->
            ComponentEventGroups(
              summary.cmmsDataProviderId,
              // EventGroup membership is a set: order and repeated IDs do not change it.
              // Component order defines stacked reach.
              summary.eventGroupSummariesList.map { it.cmmsEventGroupId }.distinct().sorted(),
            )
          }
        }
      val hasStackedReach =
        group.resultsList.any { it.metricSet.reportingUnit.stackedIncrementalReachCount > 0 }
      val componentCounts = reportingUnits.map { unit -> unit.groupingBy { it }.eachCount() }
      // Full non-stacked matches compare exact component identities and occurrence counts.
      val fullReportingUnitsMatch =
        if (hasStackedReach) {
          reportingUnits.distinct().size <= 1
        } else {
          componentCounts.distinct().size <= 1
        }
      if (fullReportingUnitsMatch) {
        continue
      }
      val isRestorablePartial =
        if (!hasStackedReach) {
          // A saved result must contain every exact scope; repeated copies reuse its reference.
          val reference = checkNotNull(componentCounts.maxByOrNull { it.size })
          componentCounts.all { unit -> unit.isNotEmpty() && reference.keys.containsAll(unit.keys) }
        } else {
          // Stacked partial restoration retains unique-provider and position checks.
          val reference = checkNotNull(reportingUnits.maxByOrNull { it.size })
          val hasUniqueProviders =
            reference.map { it.cmmsDataProviderId }.toSet().size == reference.size
          hasUniqueProviders &&
            group.resultsList.zip(reportingUnits).all { (result, unit) ->
              val providerIds = unit.map { it.cmmsDataProviderId }.toSet()
              val stackedReachCount = result.metricSet.reportingUnit.stackedIncrementalReachCount
              // Indexed metrics require a retained prefix so missing components cannot
              // shift positions.
              unit.isNotEmpty() &&
                reference.filter { it.cmmsDataProviderId in providerIds } == unit &&
                (stackedReachCount == 0 ||
                  (stackedReachCount == unit.size && reference.take(unit.size) == unit))
            }
        }
      if (isRestorablePartial) {
        hasPartialResults = true
      } else if (!hasStackedReach && reportingUnits.all { it.isNotEmpty() }) {
        // Restore each recorded scope independently; differing memberships stay distinct.
        hasPartialResults = true
        hasComplementaryResults = true
      } else {
        mismatches++
        logger.warning {
          "BasicReport ${basicReport.externalBasicReportId} result group $groupIndex has " +
            "conflicting DataProvider identities, component order, EventGroup membership, " +
            "or stacked metric positions without stored request specs. Not updating."
        }
      }
    }
    return LegacyReportingUnitCheck(mismatches, hasPartialResults, hasComplementaryResults)
  }

  private fun countDataProviderSummaryCoverageMismatches(
    basicReport: BasicReport,
    resultDetails: BasicReportResultDetails,
    deferBlankSummaryProviderIds: Boolean,
  ): Int {
    var mismatches = 0
    for ((groupIndex, group) in resultDetails.resultGroupsList.withIndex()) {
      val reportingUnit =
        basicReport.details.resultGroupSpecsList.getOrNull(groupIndex)?.reportingUnit
      if (reportingUnit?.componentsCase != ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS) {
        continue
      }
      val requestedProviderIds: Set<String> =
        reportingUnit.dataProviderKeys.dataProviderKeysList.map { it.cmmsDataProviderId }.toSet()
      for ((resultIndex, result) in group.resultsList.withIndex()) {
        val summaryProviderIds: Set<String> =
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
            .map { it.cmmsDataProviderId }
            .toSet()
        // Blank identities require directory resolution before checking provider coverage.
        if (deferBlankSummaryProviderIds && "" in summaryProviderIds) {
          continue
        }
        val missingProviderIds: Set<String> = requestedProviderIds - summaryProviderIds
        if (missingProviderIds.isNotEmpty()) {
          mismatches++
          logger.warning {
            "BasicReport ${basicReport.externalBasicReportId} result group $groupIndex result $resultIndex " +
              "has no resolved component summary for requested DataProviders $missingProviderIds. " +
              "Not updating."
          }
        }
      }
    }
    return mismatches
  }

  private fun countCustomSummaryCountMismatches(basicReport: BasicReport): Int {
    var mismatches = 0
    for ((groupIndex, group) in basicReport.resultDetails.resultGroupsList.withIndex()) {
      val reportingUnit =
        basicReport.details.resultGroupSpecsList.getOrNull(groupIndex)?.reportingUnit
      if (reportingUnit?.componentsCase != ReportingUnit.ComponentsCase.REPORTING_SET_KEYS) {
        continue
      }
      val requestedCount = reportingUnit.reportingSetKeys.reportingSetKeysCount
      for ((resultIndex, result) in group.resultsList.withIndex()) {
        val summaryCount = result.metadata.reportingUnitSummary.reportingUnitComponentSummaryCount
        if (requestedCount != summaryCount) {
          mismatches++
          logger.warning {
            "BasicReport ${basicReport.externalBasicReportId} result group $groupIndex result $resultIndex " +
              "has $summaryCount custom component summaries for $requestedCount requested ReportingSets. " +
              "Not updating."
          }
        }
      }
    }
    return mismatches
  }

  private fun resolveComponentIdentities(
    basicReport: BasicReport
  ): List<ComponentIdentityResolution> = buildList {
    for ((resultGroupIndex, resultGroup) in
      basicReport.resultDetails.resultGroupsList.withIndex()) {
      val resultGroupSpec = basicReport.details.resultGroupSpecsList.getOrNull(resultGroupIndex)
      val requestedReportingSetKeys =
        if (
          resultGroupSpec?.reportingUnit?.componentsCase ==
            ReportingUnit.ComponentsCase.REPORTING_SET_KEYS
        ) {
          resultGroupSpec.reportingUnit.reportingSetKeys.reportingSetKeysList
        } else {
          null
        }
      val requestedDataProviderIds =
        if (
          resultGroupSpec?.reportingUnit?.componentsCase ==
            ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS
        ) {
          resultGroupSpec.reportingUnit.dataProviderKeys.dataProviderKeysList
            .map { it.cmmsDataProviderId }
            .toSet()
        } else {
          null
        }
      for (result in resultGroup.resultsList) {
        val metricProviderIds =
          (result.metricSet.componentsList.map { it.key } +
              result.metricSet.componentIntersectionsList.flatMap { it.cmmsDataProviderIdsList })
            .toSet()
        val metricDataProviderIds =
          metricProviderIds.takeIf {
            basicReport.details.resultGroupSpecsCount == 0 &&
              result.metricSet.reportingSetComponentsCount == 0 &&
              it.isNotEmpty() &&
              "" !in it
          }
        val componentSummaries =
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
        for ((componentIndex, componentSummary) in componentSummaries.withIndex()) {
          @Suppress("DEPRECATION") // Validate the full legacy EventGroup resource identity.
          val hasForeignEventGroup =
            componentSummary.eventGroupSummariesList.any {
              it.cmmsMeasurementConsumerId.isNotEmpty() &&
                it.cmmsMeasurementConsumerId != basicReport.cmmsMeasurementConsumerId
            }
          if (hasForeignEventGroup) {
            add(
              ComponentIdentityResolution(
                null,
                null,
                "its recorded EventGroup belongs to a different MeasurementConsumer",
              )
            )
            continue
          }
          if (requestedReportingSetKeys != null) {
            val requestedReportingSetKey = requestedReportingSetKeys.getOrNull(componentIndex)
            val requestedReportingSetId = requestedReportingSetKey?.externalReportingSetId
            val reason =
              when {
                requestedReportingSetKey == null || requestedReportingSetId.isNullOrEmpty() ->
                  "its custom ReportingSet ID is empty in the stored request"
                requestedReportingSetKey.cmmsMeasurementConsumerId !=
                  basicReport.cmmsMeasurementConsumerId ->
                  "its custom ReportingSet belongs to a different MeasurementConsumer"
                componentSummary.cmmsDataProviderId.isNotEmpty() ->
                  "its stored request identifies a custom ReportingSet but the result identifies " +
                    "a DataProvider"
                componentSummary.externalReportingSetId.isNotEmpty() &&
                  componentSummary.externalReportingSetId != requestedReportingSetId ->
                  "its ReportingSet ID does not match the stored request"
                else -> null
              }
            add(ComponentIdentityResolution(requestedReportingSetId, null, reason))
          } else {
            val dataProviderEvidenceIds =
              requestedDataProviderIds
                ?: metricDataProviderIds.takeIf { componentSummary.cmmsDataProviderId.isEmpty() }
            val reason =
              when {
                dataProviderEvidenceIds != null &&
                  (dataProviderEvidenceIds.isEmpty() || "" in dataProviderEvidenceIds) ->
                  "its DataProvider request contains an empty identity"
                componentSummary.cmmsDataProviderId.isEmpty() && dataProviderEvidenceIds == null ->
                  "its blank DataProvider identity has no explicit DataProvider request or metric evidence"
                dataProviderEvidenceIds != null &&
                  componentSummary.cmmsDataProviderId.isNotEmpty() &&
                  componentSummary.cmmsDataProviderId !in dataProviderEvidenceIds ->
                  "its DataProvider ID does not match the stored request"
                else -> null
              }
            add(ComponentIdentityResolution(null, dataProviderEvidenceIds, reason))
          }
        }
      }
    }
  }

  /** Metric keys identify computed values and cannot safely be guessed or renamed. */
  private fun countMetricIdentityConflicts(
    basicReport: BasicReport,
    resultDetails: BasicReportResultDetails,
    deferBlankSummaryProviderIds: Boolean,
  ): Int {
    var conflicts = 0
    for ((groupIndex, group) in resultDetails.resultGroupsList.withIndex()) {
      val reportingUnit =
        basicReport.details.resultGroupSpecsList.getOrNull(groupIndex)?.reportingUnit
      for ((resultIndex, result) in group.resultsList.withIndex()) {
        val customIds =
          result.metricSet.reportingSetComponentsList
            .map { it.externalReportingSetId }
            .filter { it.isNotEmpty() }
        val providerIds =
          result.metricSet.componentsList.map { it.key } +
            result.metricSet.componentIntersectionsList.flatMap { it.cmmsDataProviderIdsList }
        val summaryProviderIds =
          result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
            .map { it.cmmsDataProviderId }
            .toSet()
        val deferSummaryProviderCheck =
          deferBlankSummaryProviderIds &&
            "" in summaryProviderIds &&
            (reportingUnit?.componentsCase == ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS ||
              (reportingUnit == null &&
                providerIds.isNotEmpty() &&
                result.metricSet.reportingSetComponentsCount == 0))
        val expectedCustomIds =
          if (reportingUnit?.componentsCase == ReportingUnit.ComponentsCase.REPORTING_SET_KEYS) {
            reportingUnit.reportingSetKeys.reportingSetKeysList
              .map { it.externalReportingSetId }
              .toSet()
          } else {
            result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
              .filter { it.cmmsDataProviderId.isEmpty() && it.externalReportingSetId.isNotEmpty() }
              .map { it.externalReportingSetId }
              .toSet()
          }
        val expectedProviderIds =
          if (reportingUnit?.componentsCase == ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS) {
            reportingUnit.dataProviderKeys.dataProviderKeysList
              .map { it.cmmsDataProviderId }
              .toSet()
          } else {
            result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList
              .map { it.cmmsDataProviderId }
              .filter { it.isNotEmpty() }
              .toSet()
          } +
            if (deferSummaryProviderCheck && reportingUnit == null) providerIds.toSet()
            else emptySet()
        val invalidCustomIds =
          customIds.filter {
            it !in expectedCustomIds ||
              reportingUnit?.componentsCase == ReportingUnit.ComponentsCase.DATA_PROVIDER_KEYS
          }
        val invalidProviderIds =
          providerIds.filter {
            it.isEmpty() ||
              it !in expectedProviderIds ||
              (!deferSummaryProviderCheck && it !in summaryProviderIds) ||
              reportingUnit?.componentsCase == ReportingUnit.ComponentsCase.REPORTING_SET_KEYS
          }
        if (invalidCustomIds.isNotEmpty() || invalidProviderIds.isNotEmpty()) {
          conflicts += invalidCustomIds.size + invalidProviderIds.size
          logger.warning {
            "BasicReport ${basicReport.externalBasicReportId} result group $groupIndex result $resultIndex " +
              "has conflicting metric component identities. Expected ReportingSets $expectedCustomIds " +
              "and DataProviders $expectedProviderIds with summary providers $summaryProviderIds; " +
              "conflicting ReportingSets $invalidCustomIds " +
              "and DataProviders $invalidProviderIds. Not updating."
          }
        }
      }
    }
    return conflicts
  }

  private suspend fun resolveDataProviderReportingSetMembership(
    cmmsMeasurementConsumerId: String,
    externalReportingSetId: String,
  ): ComponentMembershipResolution {
    val reportingSet =
      try {
        readReportingSet(CampaignGroupKey(cmmsMeasurementConsumerId, externalReportingSetId))
          .reportingSet
      } catch (_: ReportingSetNotFoundException) {
        return ComponentMembershipResolution(
          null,
          "DataProvider ReportingSet $externalReportingSetId was not found",
        )
      } catch (_: CampaignGroupInvalidException) {
        return ComponentMembershipResolution(
          null,
          "DataProvider ReportingSet $externalReportingSetId has an invalid composite expression",
        )
      }
    if (!reportingSet.hasPrimitive() || reportingSet.filter.isNotEmpty()) {
      return ComponentMembershipResolution(
        null,
        "DataProvider ReportingSet $externalReportingSetId is not an unfiltered primitive",
      )
    }
    return ComponentMembershipResolution(reportingSet.primitive.eventGroupKeysList.toSet(), null)
  }

  private suspend fun resolveCustomComponentMembership(
    cmmsMeasurementConsumerId: String,
    externalReportingSetId: String,
  ): ComponentMembershipResolution {
    val reportingSetKey = CampaignGroupKey(cmmsMeasurementConsumerId, externalReportingSetId)
    val reportingSet: ReportingSet =
      try {
        readReportingSet(reportingSetKey).reportingSet
      } catch (_: ReportingSetNotFoundException) {
        return ComponentMembershipResolution(
          null,
          "custom ReportingSet $externalReportingSetId was not found",
        )
      } catch (_: CampaignGroupInvalidException) {
        return ComponentMembershipResolution(
          null,
          "custom ReportingSet $externalReportingSetId has an invalid composite expression",
        )
      }
    val membership: Set<ReportingSet.Primitive.EventGroupKey> =
      try {
        when {
          reportingSet.hasPrimitive() -> reportingSet.primitive.eventGroupKeysList.toSet()
          reportingSet.hasComposite() ->
            collectPrimitiveEventGroupKeys(
              reportingSetKey,
              reportingSet,
              mutableMapOf(),
              mutableSetOf(),
            )
          else -> emptySet()
        }
      } catch (_: ReportingSetNotFoundException) {
        return ComponentMembershipResolution(
          null,
          "custom ReportingSet $externalReportingSetId has a missing operand",
        )
      } catch (_: CampaignGroupInvalidException) {
        return ComponentMembershipResolution(
          null,
          "custom ReportingSet $externalReportingSetId has an invalid composite expression or measurement basis",
        )
      }
    if (membership.isEmpty()) {
      return ComponentMembershipResolution(
        null,
        "custom ReportingSet $externalReportingSetId has no EventGroups",
      )
    }
    return ComponentMembershipResolution(membership, null)
  }

  private suspend fun resolveComponentMemberships(
    measurementConsumerId: InternalId,
    components: List<ComponentEventGroups>,
    requestedDataProviderIds: List<Set<String>?>,
    allowAmbiguousOwnership: Boolean,
  ): ComponentMembershipsResolution {
    check(components.size == requestedDataProviderIds.size)
    val cmmsEventGroupIds = components.flatMap { it.cmmsEventGroupIds }.distinct()
    val readContext = postgresClient.readTransaction()
    val eventGroupKeysById: Map<String, List<ReportingSet.Primitive.EventGroupKey>> =
      try {
        EventGroupReader(readContext)
          .getByCmmsEventGroupIds(measurementConsumerId, cmmsEventGroupIds)
          .map { result ->
            ReportingSetKt.PrimitiveKt.eventGroupKey {
              cmmsDataProviderId = result.cmmsDataProviderId
              cmmsEventGroupId = result.cmmsEventGroupId
            }
          }
          .toList()
          .groupBy { it.cmmsEventGroupId }
      } finally {
        readContext.close()
      }
    val memberships =
      components.mapIndexed { index, component ->
        resolveComponentMembership(
          component.cmmsDataProviderId,
          component.cmmsEventGroupIds,
          eventGroupKeysById,
          requestedDataProviderIds[index],
          allowAmbiguousOwnership,
        )
      }
    val requiresOptIn =
      components.indices.any { index ->
        components[index].cmmsDataProviderId.isEmpty() &&
          memberships[index].membership != null &&
          components[index].cmmsEventGroupIds.any { eventGroupKeysById[it].orEmpty().size > 1 }
      }
    return ComponentMembershipsResolution(memberships, requiresOptIn)
  }

  private fun resolveComponentMembership(
    cmmsDataProviderId: String,
    cmmsEventGroupIds: List<String>,
    eventGroupKeysById: Map<String, List<ReportingSet.Primitive.EventGroupKey>>,
    requestedDataProviderIds: Set<String>?,
    allowAmbiguousOwnership: Boolean,
  ): ComponentMembershipResolution {
    if (cmmsEventGroupIds.isEmpty()) {
      return ComponentMembershipResolution(null, "it has no EventGroups")
    }

    if (
      cmmsDataProviderId.isEmpty() &&
        !allowAmbiguousOwnership &&
        cmmsEventGroupIds.any { eventGroupKeysById[it].orEmpty().size > 1 }
    ) {
      return ComponentMembershipResolution(
        null,
        "its EventGroup ownership is ambiguous without a stored request",
      )
    }
    val effectiveDataProviderId =
      if (cmmsDataProviderId.isNotEmpty()) {
        cmmsDataProviderId
      } else {
        val possibleProviderIds =
          requestedDataProviderIds?.toMutableSet()
            ?: return ComponentMembershipResolution(null, "it has no stored DataProvider request")
        for (eventGroupId in cmmsEventGroupIds) {
          val owners =
            eventGroupKeysById[eventGroupId].orEmpty().map { it.cmmsDataProviderId }.toSet()
          possibleProviderIds.retainAll(owners)
        }
        possibleProviderIds.singleOrNull()
          ?: return ComponentMembershipResolution(
            null,
            if (possibleProviderIds.isEmpty()) {
              "its EventGroups do not all belong to one requested DataProvider"
            } else {
              "its EventGroups belong to multiple requested DataProviders"
            },
          )
      }
    val membership = mutableSetOf<ReportingSet.Primitive.EventGroupKey>()
    for (cmmsEventGroupId in cmmsEventGroupIds) {
      val matchingEventGroupKeys: List<ReportingSet.Primitive.EventGroupKey> =
        eventGroupKeysById[cmmsEventGroupId].orEmpty().filter {
          it.cmmsDataProviderId == effectiveDataProviderId
        }
      if (matchingEventGroupKeys.size != 1) {
        val reason =
          if (matchingEventGroupKeys.isEmpty()) {
            if (cmmsDataProviderId.isEmpty()) {
              "EventGroup $cmmsEventGroupId is not known to the MeasurementConsumer"
            } else {
              "EventGroup $cmmsEventGroupId is not known for DataProvider $cmmsDataProviderId"
            }
          } else {
            "EventGroup $cmmsEventGroupId belongs to multiple DataProviders"
          }
        return ComponentMembershipResolution(null, reason)
      }
      membership += matchingEventGroupKeys.single()
    }

    return ComponentMembershipResolution(membership, null)
  }

  /** Describes recorded relationships, never the original request or resource identities. */
  @Suppress("DEPRECATION")
  private fun recordUnmatchedScenarioHint(basicReport: BasicReport, reason: String) {
    val groups = basicReport.resultDetails.resultGroupsList
    val summaries =
      groups
        .flatMap { it.resultsList }
        .flatMap { it.metadata.reportingUnitSummary.reportingUnitComponentSummaryList }
    val providerIds = summaries.map { it.cmmsDataProviderId }.filter { it.isNotEmpty() }.distinct()
    val customIds =
      summaries
        .filter { it.cmmsDataProviderId.isEmpty() }
        .map { it.externalReportingSetId }
        .filter { it.isNotEmpty() }
        .distinct()
    val scopesByProvider =
      summaries
        .filter { it.cmmsDataProviderId.isNotEmpty() || it.externalReportingSetId.isEmpty() }
        .groupBy { it.cmmsDataProviderId }
        .mapValues { (_, components) ->
          components
            .map { component ->
              component.eventGroupSummariesList.map { it.cmmsEventGroupId }.toSet()
            }
            .distinct()
        }
    fun providerLabel(index: Int): String {
      var value = index + 1
      var label = ""
      while (value > 0) {
        value--
        label = ('A'.code + value % 26).toChar() + label
        value /= 26
      }
      return label
    }
    fun componentLabel(
      component:
        org.wfanet.measurement.internal.reporting.v2.ResultGroup.MetricMetadata.ReportingUnitComponentSummary
    ): String {
      val providerId = component.cmmsDataProviderId
      if (providerId.isEmpty() && component.externalReportingSetId.isNotEmpty()) {
        return "R${customIds.indexOf(component.externalReportingSetId) + 1}"
      }
      val label = if (providerId.isEmpty()) "U" else providerLabel(providerIds.indexOf(providerId))
      val scopes = scopesByProvider.getValue(providerId)
      val membership = component.eventGroupSummariesList.map { it.cmmsEventGroupId }.toSet()
      return if (scopes.size == 1) label else label + (scopes.indexOf(membership) + 1)
    }
    val shape =
      if (groups.isEmpty()) "(no groups)"
      else
        groups.take(3).joinToString(" | ") { group ->
          val units =
            group.resultsList
              .map { result ->
                result.metadata.reportingUnitSummary.reportingUnitComponentSummaryList.map {
                  componentLabel(it)
                }
              }
              .groupingBy { it }
              .eachCount()
          if (units.isEmpty()) "(no results)"
          else
            units.entries.take(6).joinToString(" vs ") { (components, count) ->
              (if (components.isEmpty()) "(empty)"
              else
                components.take(12).joinToString("+") +
                  if (components.size > 12) "+...(${components.size} components)" else "") +
                if (count > 1) " ($count results)" else ""
            } + if (units.size > 6) " vs ...(${units.size - 6} other result shapes)" else ""
        } + if (groups.size > 3) " | ...(${groups.size} groups)" else ""
    val stacked =
      groups.any { group ->
        group.resultsList.any { it.metricSet.reportingUnit.stackedIncrementalReachCount > 0 }
      }
    val key =
      "$reason: $shape; stacked=$stacked; requestSpecs=${basicReport.details.resultGroupSpecsCount > 0}"
    unmatchedScenarioHints[key] = unmatchedScenarioHints.getOrDefault(key, 0) + 1
    val previous = unmatchedScenarioCreateTimeRanges[key]
    val createTime = basicReport.createTime
    unmatchedScenarioCreateTimeRanges[key] =
      UnmatchedScenarioCreateTimeRange(
        if (previous == null || Timestamps.compare(createTime, previous.earliestCreateTime) < 0)
          createTime
        else previous.earliestCreateTime,
        if (previous == null || Timestamps.compare(createTime, previous.latestCreateTime) > 0)
          createTime
        else previous.latestCreateTime,
      )
  }

  /**
   * Prints a summary of [result] to stdout.
   *
   * The create_time range covers only the backfilled BasicReports, so it can be compared against
   * the window in which the affected BasicReports were known to have been created.
   */
  private fun printSummary(result: Result) {
    val verb = if (dryRun) "would be" else "were"
    val rows =
      listOf(
        "Mode" to if (dryRun) "dry-run" else "apply",
        "Allow partial legacy results" to allowPartialLegacyResults.toString(),
        "Opt-in repairs available" to result.optInReports.toString(),
        "Opt-in reports backfilled" to result.optInReportsBackfilled.toString(),
        "Opt-in skipped (disabled)" to result.optInReportsSkipped.toString(),
        "Provider inference repairs available" to result.providerInferenceReports.toString(),
        "Provider inference reports backfilled" to
          result.providerInferenceReportsBackfilled.toString(),
        "Provider inference skipped (disabled)" to
          result.providerInferenceReportsSkipped.toString(),
        "BasicReports examined" to result.examined.toString(),
        "Already valid" to result.alreadyValid.toString(),
        "Backfilled" to result.updated.toString(),
        "Standard reports backfilled" to result.standardReportsBackfilled.toString(),
        "Partial legacy repairs available" to result.partialLegacyReports.toString(),
        "Partial legacy reports backfilled" to result.partialLegacyReportsBackfilled.toString(),
        "Partial legacy skipped (opt-in disabled)" to result.partialLegacyReportsSkipped.toString(),
        "Partial with complete reference available" to
          result.referencedPartialLegacyReports.toString(),
        "Partial with complete reference backfilled" to
          result.referencedPartialLegacyReportsBackfilled.toString(),
        "Partial with complete reference skipped" to
          result.referencedPartialLegacyReportsSkipped.toString(),
        "Complementary partial repairs available" to
          result.complementaryPartialLegacyReports.toString(),
        "Complementary partial reports backfilled" to
          result.complementaryPartialLegacyReportsBackfilled.toString(),
        "Complementary partial skipped (opt-in disabled)" to
          result.complementaryPartialLegacyReportsSkipped.toString(),
        "Reports skipped by other checks" to result.otherReportsSkipped.toString(),
        "Report writes suppressed by dry-run" to result.reportWritesSuppressedByDryRun.toString(),
        "Backfilled without request specs" to result.backfilledWithoutRequestSpecs.toString(),
        "Unbackfilled (blocking)" to result.skipped.toString(),
        "Component summaries filled" to result.componentSummariesFilled.toString(),
        "Backfilled create_time from" to formatTime(result.earliestCreateTime),
        "Backfilled create_time to" to formatTime(result.latestCreateTime),
        "ReportingSets reused" to result.reportingSetsReused.toString(),
        "ReportingSets created" to result.reportingSetsCreated.toString(),
        "Unresolved components" to result.unresolvedComponents.toString(),
        "Unresolvable metric_set components" to result.unresolvableMetricSetComponents.toString(),
        "Conflicting metric_set identities" to result.metricSetIdentityConflicts.toString(),
        "DataProvider identities filled" to result.dataProviderIdsFilled.toString(),
        "Primitive Campaign Groups migrated" to result.primitiveCampaignGroupsMigrated.toString(),
        "Composite Campaign Groups migrated" to result.compositeCampaignGroupsMigrated.toString(),
        "Unresolvable Campaign Group references" to
          result.unresolvableCampaignGroupReferences.toString(),
        "Linked results blocking migration" to result.linkedResultsBlocking.toString(),
        "Ready to remove read-path fallback" to
          if (result.readyToRemoveReadPathFallback) "yes" else "no",
      )
    val width = rows.maxOf { it.first.length }
    println()
    println(if (dryRun) "Backfill summary (dry run, nothing written)" else "Backfill summary")
    for ((label, value) in rows) {
      println("  ${label.padEnd(width)}  $value")
    }
    println("  ${result.updated} BasicReport(s) $verb backfilled.")
    println()
  }

  private suspend fun readCampaignGroupSource(
    campaignGroupKey: CampaignGroupKey
  ): CampaignGroupSource {
    val reportingSetResult: ReportingSetReader.Result = readReportingSet(campaignGroupKey)
    val reportingSet: ReportingSet = reportingSetResult.reportingSet
    if (
      reportingSet.externalCampaignGroupId == reportingSet.externalReportingSetId &&
        reportingSet.hasPrimitive() &&
        reportingSet.primitive.eventGroupKeysCount > 0
    ) {
      return CampaignGroupSource(
        originalKey = campaignGroupKey,
        measurementConsumerId = reportingSetResult.measurementConsumerId,
        eventGroupKeys = reportingSet.primitive.eventGroupKeysList.toSet(),
        requiresExactComponentMatch = false,
        reportingSetResult = null,
      )
    }
    if (reportingSet.externalCampaignGroupId.isNotEmpty()) {
      throw CampaignGroupInvalidException(
        campaignGroupKey.cmmsMeasurementConsumerId,
        campaignGroupKey.externalCampaignGroupId,
      )
    }
    val eventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey> =
      when {
        reportingSet.hasPrimitive() -> reportingSet.primitive.eventGroupKeysList.toSet()
        reportingSet.hasComposite() ->
          collectPrimitiveEventGroupKeys(
            campaignGroupKey,
            reportingSet,
            mutableMapOf(),
            mutableSetOf(),
          )
        else -> emptySet()
      }
    if (eventGroupKeys.isEmpty()) {
      throw CampaignGroupInvalidException(
        campaignGroupKey.cmmsMeasurementConsumerId,
        campaignGroupKey.externalCampaignGroupId,
      )
    }
    return CampaignGroupSource(
      originalKey = campaignGroupKey,
      measurementConsumerId = reportingSetResult.measurementConsumerId,
      eventGroupKeys = eventGroupKeys,
      requiresExactComponentMatch = reportingSet.hasPrimitive(),
      reportingSetResult = reportingSetResult,
    )
  }

  private suspend fun materializeCampaignGroup(
    source: CampaignGroupSource,
    targetEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  ): CampaignGroupResolution {
    val effectiveCampaignGroup: EffectiveCampaignGroup =
      if (source.reportingSetResult == null) {
        EffectiveCampaignGroup(source.originalKey, null)
      } else if (source.reportingSetResult.reportingSet.hasPrimitive()) {
        migratePrimitiveCampaignGroup(source, targetEventGroupKeys)
      } else {
        migrateCompositeCampaignGroup(source, targetEventGroupKeys)
      }
    return readCampaignGroupMembershipIndex(source, effectiveCampaignGroup, targetEventGroupKeys)
  }

  /** Indexes the Campaign Group's unfiltered primitive children by their EventGroup membership. */
  private suspend fun readCampaignGroupMembershipIndex(
    source: CampaignGroupSource,
    effectiveCampaignGroup: EffectiveCampaignGroup,
    targetEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  ): CampaignGroupResolution {
    val cachedResolution: CampaignGroupResolution? =
      campaignGroupResolutionsByEffectiveKey[effectiveCampaignGroup.key]
    if (cachedResolution != null) {
      if (cachedResolution.eventGroupKeys != targetEventGroupKeys) {
        throw CampaignGroupInvalidException(
          source.originalKey.cmmsMeasurementConsumerId,
          source.originalKey.externalCampaignGroupId,
        )
      }
      return cachedResolution
    }

    val readContext = postgresClient.readTransaction()
    val reportingSets: MutableList<ReportingSet> =
      try {
        ReportingSetReader(readContext)
          .readReportingSets(
            streamReportingSetsRequest {
              filter =
                StreamReportingSetsRequestKt.filter {
                  cmmsMeasurementConsumerId = effectiveCampaignGroup.key.cmmsMeasurementConsumerId
                  externalCampaignGroupId = effectiveCampaignGroup.key.externalCampaignGroupId
                }
              limit = Int.MAX_VALUE
            }
          )
          .map { it.reportingSet }
          .toList()
          .toMutableList()
      } finally {
        readContext.close()
      }
    if (effectiveCampaignGroup.dryRunReportingSet != null) {
      reportingSets.add(effectiveCampaignGroup.dryRunReportingSet)
      reportingSets.sortBy { it.externalReportingSetId }
    }

    val campaignGroupReportingSet: ReportingSet =
      reportingSets.singleOrNull {
        it.externalReportingSetId == effectiveCampaignGroup.key.externalCampaignGroupId &&
          it.hasPrimitive()
      }
        ?: throw CampaignGroupInvalidException(
          source.originalKey.cmmsMeasurementConsumerId,
          source.originalKey.externalCampaignGroupId,
        )
    val campaignGroupEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey> =
      campaignGroupReportingSet.primitive.eventGroupKeysList.toSet()
    if (campaignGroupEventGroupKeys != targetEventGroupKeys) {
      throw CampaignGroupInvalidException(
        source.originalKey.cmmsMeasurementConsumerId,
        source.originalKey.externalCampaignGroupId,
      )
    }

    // Matches the read path: unfiltered primitives only, keyed by exact EventGroup membership.
    val resolution =
      CampaignGroupResolution(
        effectiveKey = effectiveCampaignGroup.key,
        eventGroupKeys = campaignGroupEventGroupKeys,
        reportingSetIdsByMembership =
          reportingSets
            .filter { it.filter.isEmpty() && it.hasPrimitive() }
            .associateTo(mutableMapOf()) {
              it.primitive.eventGroupKeysList.toSet() to it.externalReportingSetId
            },
      )
    campaignGroupResolutionsByEffectiveKey[effectiveCampaignGroup.key] = resolution
    return resolution
  }

  private suspend fun migratePrimitiveCampaignGroup(
    source: CampaignGroupSource,
    targetEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  ): EffectiveCampaignGroup {
    val reportingSetResult: ReportingSetReader.Result = checkNotNull(source.reportingSetResult)
    val effectiveCampaignGroup: EffectiveCampaignGroup =
      synthesizeCampaignGroup(source, reportingSetResult, targetEventGroupKeys)
    primitiveCampaignGroupsMigrated++
    logger.info {
      val prefix = if (dryRun) "[dry run] Would migrate" else "Migrated"
      "$prefix primitive Campaign Group reference ${source.originalKey.externalCampaignGroupId} " +
        "to Campaign Group ${effectiveCampaignGroup.key.externalCampaignGroupId}"
    }
    return effectiveCampaignGroup
  }

  private suspend fun migrateCompositeCampaignGroup(
    source: CampaignGroupSource,
    targetEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  ): EffectiveCampaignGroup {
    val reportingSetResult: ReportingSetReader.Result = checkNotNull(source.reportingSetResult)
    val effectiveCampaignGroup: EffectiveCampaignGroup =
      synthesizeCampaignGroup(source, reportingSetResult, targetEventGroupKeys)
    compositeCampaignGroupsMigrated++
    logger.info {
      val prefix = if (dryRun) "[dry run] Would migrate" else "Migrated"
      "$prefix composite Campaign Group reference ${source.originalKey.externalCampaignGroupId} " +
        "to primitive Campaign Group ${effectiveCampaignGroup.key.externalCampaignGroupId}"
    }
    return effectiveCampaignGroup
  }

  private suspend fun synthesizeCampaignGroup(
    source: CampaignGroupSource,
    reportingSetResult: ReportingSetReader.Result,
    targetEventGroupKeys: Set<ReportingSet.Primitive.EventGroupKey>,
  ): EffectiveCampaignGroup {
    val universeKey =
      CampaignGroupUniverseKey(source.originalKey.cmmsMeasurementConsumerId, targetEventGroupKeys)
    return effectiveCampaignGroupsByUniverse.getOrPut(universeKey) {
      val newExternalReportingSetId = "a${UUID.randomUUID()}"
      val synthesizedReportingSet = internalReportingSet {
        cmmsMeasurementConsumerId = source.originalKey.cmmsMeasurementConsumerId
        externalReportingSetId = newExternalReportingSetId
        externalCampaignGroupId = newExternalReportingSetId
        primitive = ReportingSetKt.primitive { eventGroupKeys += targetEventGroupKeys }
      }

      val equivalentCampaignGroupReadContext = postgresClient.readTransaction()
      val existingExternalReportingSetId: String? =
        try {
          ReportingSetReader(equivalentCampaignGroupReadContext)
            .readCampaignGroupByEventGroups(
              reportingSetResult.measurementConsumerId,
              targetEventGroupKeys,
            )
            ?.externalReportingSetId
        } finally {
          equivalentCampaignGroupReadContext.close()
        }

      val effectiveReportingSet: ReportingSet
      val dryRunReportingSet: ReportingSet?
      if (dryRun) {
        effectiveReportingSet =
          if (existingExternalReportingSetId == null) synthesizedReportingSet
          else
            readReportingSet(
                source.originalKey.copy(externalCampaignGroupId = existingExternalReportingSetId)
              )
              .reportingSet
        dryRunReportingSet =
          if (existingExternalReportingSetId == null) synthesizedReportingSet else null
      } else {
        effectiveReportingSet =
          EnsureSynthesizedCampaignGroupReportingSet(
              ensureSynthesizedCampaignGroupReportingSetRequest {
                externalReportingSetId = newExternalReportingSetId
                reportingSet = synthesizedReportingSet
              }
            )
            .execute(postgresClient, idGenerator)
        dryRunReportingSet = null
      }

      EffectiveCampaignGroup(
        CampaignGroupKey(
          source.originalKey.cmmsMeasurementConsumerId,
          effectiveReportingSet.externalReportingSetId,
        ),
        dryRunReportingSet,
      )
    }
  }

  /**
   * Collects the EventGroup universe reachable from [reportingSet]. Set operations and filters
   * affect population semantics, not which EventGroups belong to the Campaign Group universe.
   */
  private suspend fun collectPrimitiveEventGroupKeys(
    campaignGroupKey: CampaignGroupKey,
    reportingSet: ReportingSet,
    membershipByReportingSetId: MutableMap<String, Set<ReportingSet.Primitive.EventGroupKey>>,
    visitingReportingSetIds: MutableSet<String>,
  ): Set<ReportingSet.Primitive.EventGroupKey> {
    val cachedMembership: Set<ReportingSet.Primitive.EventGroupKey>? =
      membershipByReportingSetId[reportingSet.externalReportingSetId]
    if (cachedMembership != null) {
      return cachedMembership
    }
    if (!visitingReportingSetIds.add(reportingSet.externalReportingSetId)) {
      throw CampaignGroupInvalidException(
        campaignGroupKey.cmmsMeasurementConsumerId,
        campaignGroupKey.externalCampaignGroupId,
      )
    }

    val membership =
      when {
        reportingSet.hasPrimitive() -> reportingSet.primitive.eventGroupKeysList.toSet()
        reportingSet.hasComposite() -> {
          if (
            reportingSet.weightedSubsetUnionsList.any { it.primitiveReportingSetBasesCount == 0 }
          ) {
            throw CampaignGroupInvalidException(
              campaignGroupKey.cmmsMeasurementConsumerId,
              campaignGroupKey.externalCampaignGroupId,
            )
          }
          val expressionMembership =
            collectExpressionEventGroupKeys(
              campaignGroupKey,
              reportingSet.composite,
              membershipByReportingSetId,
              visitingReportingSetIds,
            )
          val primitiveBasisIds =
            reportingSet.weightedSubsetUnionsList
              .flatMap { it.primitiveReportingSetBasesList }
              .map { it.externalReportingSetId }
              .distinct()
          for (primitiveBasisId in primitiveBasisIds) {
            val primitiveBasis =
              readReportingSet(campaignGroupKey.copy(externalCampaignGroupId = primitiveBasisId))
                .reportingSet
            if (
              !primitiveBasis.hasPrimitive() ||
                !expressionMembership.containsAll(primitiveBasis.primitive.eventGroupKeysList)
            ) {
              throw CampaignGroupInvalidException(
                campaignGroupKey.cmmsMeasurementConsumerId,
                campaignGroupKey.externalCampaignGroupId,
              )
            }
          }
          expressionMembership
        }
        else ->
          throw CampaignGroupInvalidException(
            campaignGroupKey.cmmsMeasurementConsumerId,
            campaignGroupKey.externalCampaignGroupId,
          )
      }

    visitingReportingSetIds.remove(reportingSet.externalReportingSetId)
    membershipByReportingSetId[reportingSet.externalReportingSetId] = membership
    return membership
  }

  private suspend fun collectExpressionEventGroupKeys(
    campaignGroupKey: CampaignGroupKey,
    expression: ReportingSet.SetExpression,
    membershipByReportingSetId: MutableMap<String, Set<ReportingSet.Primitive.EventGroupKey>>,
    visitingReportingSetIds: MutableSet<String>,
  ): Set<ReportingSet.Primitive.EventGroupKey> {
    when (expression.operation) {
      ReportingSet.SetExpression.Operation.UNION,
      ReportingSet.SetExpression.Operation.DIFFERENCE,
      ReportingSet.SetExpression.Operation.INTERSECTION -> Unit
      ReportingSet.SetExpression.Operation.OPERATION_UNSPECIFIED,
      ReportingSet.SetExpression.Operation.UNRECOGNIZED ->
        throw CampaignGroupInvalidException(
          campaignGroupKey.cmmsMeasurementConsumerId,
          campaignGroupKey.externalCampaignGroupId,
        )
    }
    val lhs: Set<ReportingSet.Primitive.EventGroupKey> =
      collectOperandEventGroupKeys(
        campaignGroupKey,
        expression.lhs,
        membershipByReportingSetId,
        visitingReportingSetIds,
      )
    val rhs: Set<ReportingSet.Primitive.EventGroupKey> =
      when (expression.rhs.operandCase) {
        ReportingSet.SetExpression.Operand.OperandCase.EXTERNAL_REPORTING_SET_ID,
        ReportingSet.SetExpression.Operand.OperandCase.EXPRESSION ->
          collectOperandEventGroupKeys(
            campaignGroupKey,
            expression.rhs,
            membershipByReportingSetId,
            visitingReportingSetIds,
          )
        ReportingSet.SetExpression.Operand.OperandCase.OPERAND_NOT_SET,
        null -> emptySet()
      }
    return lhs + rhs
  }

  private suspend fun collectOperandEventGroupKeys(
    campaignGroupKey: CampaignGroupKey,
    operand: ReportingSet.SetExpression.Operand,
    membershipByReportingSetId: MutableMap<String, Set<ReportingSet.Primitive.EventGroupKey>>,
    visitingReportingSetIds: MutableSet<String>,
  ): Set<ReportingSet.Primitive.EventGroupKey> {
    return when (operand.operandCase) {
      ReportingSet.SetExpression.Operand.OperandCase.EXTERNAL_REPORTING_SET_ID -> {
        val reportingSet =
          readReportingSet(
              campaignGroupKey.copy(externalCampaignGroupId = operand.externalReportingSetId)
            )
            .reportingSet
        collectPrimitiveEventGroupKeys(
          campaignGroupKey,
          reportingSet,
          membershipByReportingSetId,
          visitingReportingSetIds,
        )
      }
      ReportingSet.SetExpression.Operand.OperandCase.EXPRESSION ->
        collectExpressionEventGroupKeys(
          campaignGroupKey,
          operand.expression,
          membershipByReportingSetId,
          visitingReportingSetIds,
        )
      ReportingSet.SetExpression.Operand.OperandCase.OPERAND_NOT_SET,
      null ->
        throw CampaignGroupInvalidException(
          campaignGroupKey.cmmsMeasurementConsumerId,
          campaignGroupKey.externalCampaignGroupId,
        )
    }
  }

  private suspend fun readReportingSet(
    reportingSetKey: CampaignGroupKey
  ): ReportingSetReader.Result {
    val readContext = postgresClient.readTransaction()
    return try {
      ReportingSetReader(readContext)
        .batchGetReportingSets(
          batchGetReportingSetsRequest {
            cmmsMeasurementConsumerId = reportingSetKey.cmmsMeasurementConsumerId
            externalReportingSetIds += reportingSetKey.externalCampaignGroupId
          }
        )
        .single()
    } finally {
      readContext.close()
    }
  }

  private suspend fun mintReportingSet(
    campaignGroupKey: CampaignGroupKey,
    membership: Set<ReportingSet.Primitive.EventGroupKey>,
  ): String {
    val newExternalReportingSetId = "a${UUID.randomUUID()}"
    if (dryRun) {
      logger.info {
        "[dry run] Would create ReportingSet $newExternalReportingSetId under Campaign Group " +
          "${campaignGroupKey.externalCampaignGroupId} with ${membership.size} EventGroup(s)"
      }
      return newExternalReportingSetId
    }

    val reportingSet: ReportingSet =
      CreateReportingSet(
          createReportingSetRequest {
            externalReportingSetId = newExternalReportingSetId
            reportingSet = internalReportingSet {
              cmmsMeasurementConsumerId = campaignGroupKey.cmmsMeasurementConsumerId
              externalCampaignGroupId = campaignGroupKey.externalCampaignGroupId
              primitive = ReportingSetKt.primitive { eventGroupKeys += membership }
            }
          },
          validateCreateReportingSet = true,
        )
        .execute(postgresClient, idGenerator)
    logger.info {
      "Created ReportingSet ${reportingSet.externalReportingSetId} under Campaign Group " +
        "${campaignGroupKey.externalCampaignGroupId} with ${membership.size} EventGroup(s)"
    }
    return reportingSet.externalReportingSetId
  }

  companion object {
    // A page is held in memory as parsed protos, so peak heap scales with this. Measured
    // over 20k BasicReports with result details up to 1.5 MiB: 100 peaked at 4.7 GiB of
    // resident memory, 20 at 1.0 GiB, for a 2.4x increase in wall time.
    private const val PAGE_SIZE = 20

    private val logger: Logger = Logger.getLogger(this::class.java.name)

    private fun formatTime(timestamp: Timestamp?): String =
      if (timestamp == null) "-"
      else Instant.ofEpochSecond(timestamp.seconds, timestamp.nanos.toLong()).toString()
  }
}
