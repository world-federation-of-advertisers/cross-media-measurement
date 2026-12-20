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

package org.wfanet.measurement.edpaggregator.dataavailability

import com.google.protobuf.timestamp
import com.google.type.Interval
import com.google.type.interval
import io.opentelemetry.api.common.Attributes
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.logging.Level
import java.util.logging.Logger
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.firstOrNull
import org.wfanet.measurement.api.v2alpha.ModelLineKey
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadata as V1AlphaImpressionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.ImpressionMetadataServiceGrpcKt.ImpressionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.ListImpressionMetadataRequestKt.filter as listImpressionMetadataRequestFilter
import org.wfanet.measurement.edpaggregator.v1alpha.listImpressionMetadataRequest
import org.wfanet.measurement.storage.SelectedStorageClient
import org.wfanet.measurement.storage.StorageClient

/**
 * Monitors impression data availability for staleness, gaps, missing days, late-arriving files, and
 * spuriously deleted metadata entries.
 *
 * This class checks each active model line's GCS folder structure for:
 * - **Staleness**: The most recent uploaded date is more than [maxStaleDays] days behind today.
 * - **Gaps**: A date is missing between the earliest and latest uploaded dates.
 * - **Zero-impression dates**: A date folder has a "done" blob but no data files.
 * - **Missing done blobs**: A date folder exists but has no "done" blob.
 * - **Late-arriving files**: Data files were updated after the "done" blob was written.
 * - **Spurious deletions**: ImpressionMetadata entries marked as deleted whose blobs still exist on
 *   the bucket, indicating the deletion may have been caused by a GCS overwrite race condition or
 *   by a new file being uploaded to the same location after the original was deleted.
 *
 * The folder structure is expected to be:
 * ```
 * {edpImpressionPath}/model-line/{modelLineId}/{date}/done
 * ```
 *
 * @property storageClient Client for accessing Cloud Storage blobs.
 * @property edpImpressionPath Base path for EDP impressions (e.g.,
 *   "edp/edp1/vid-labeled-impressions").
 * @property activeModelLines Set of model line keys that are expected to upload daily.
 * @property impressionMetadataStub Optional gRPC stub for the ImpressionMetadata service. Required
 *   when checking for spurious deletions.
 * @property dataProviderName Optional data provider resource name (e.g.,
 *   "dataProviders/P8xrCkbWKBM"). Required when checking for spurious deletions.
 */
class DataAvailabilityMonitor(
  private val storageClient: StorageClient,
  private val edpImpressionPath: String,
  private val activeModelLines: Set<ModelLineKey>,
  private val monitoringWindows: Map<String, MonitoringWindow> = emptyMap(),
  private val impressionMetadataStub: ImpressionMetadataServiceCoroutineStub?,
  private val dataProviderName: String?,
  private val clock: () -> Instant = { Instant.now() },
  private val storageRoot: String? = null,
  private val spuriousDeletionScopes: Map<ModelLineKey, SpuriousDeletionScope> = emptyMap(),
) {
  init {
    require(!edpImpressionPath.startsWith("/")) { "edpImpressionPath cannot start with a slash" }
    require(!edpImpressionPath.endsWith("/")) { "edpImpressionPath cannot end with a slash" }
    require(activeModelLines.isNotEmpty()) { "activeModelLines must not be empty" }
    require(dataProviderName?.isNotBlank() != false) { "dataProviderName must not be blank" }
    val activeModelLineNames = activeModelLines.mapTo(mutableSetOf(), ModelLineKey::toName)
    require(monitoringWindows.keys.all { it in activeModelLineNames }) {
      "Every monitored cutover model line must be present in activeModelLines"
    }
  }

  /** Configured impression paths in this bucket and a single owner for unrecognized paths. */
  data class SpuriousDeletionScope(val impressionPaths: Set<String>, val fallbackPath: String) {
    fun owner(blobKey: String, modelLineId: String): String =
      impressionPaths
        .asSequence()
        .filter { path ->
          if (path.isEmpty()) blobKey.startsWith("model-line/$modelLineId/")
          else blobKey.startsWith("$path/")
        }
        .maxByOrNull(String::length) ?: fallbackPath
  }

  /** Inclusive storage-date boundaries over which a model line is required. */
  data class MonitoringWindow(
    val startDate: LocalDate? = null,
    val endDateInclusive: LocalDate? = null,
  ) {
    init {
      require(startDate == null || endDateInclusive == null || startDate <= endDateInclusive) {
        "startDate must be on or before endDateInclusive"
      }
    }

    fun contains(date: LocalDate): Boolean =
      (startDate == null || date >= startDate) &&
        (endDateInclusive == null || date <= endDateInclusive)
  }

  /**
   * Result of monitoring a single model line.
   *
   * @property modelLineKey Identifies the model line that was checked.
   * @property isStale `true` if the model line exceeds [maxStaleDays], `false` if within threshold,
   *   or `null` when staleness was not checked (e.g., gap-only mode or no uploaded dates found).
   * @property latestDate The most recent date with a completed upload ("done" blob). Set to the
   *   current date when no uploads are found (staleness mode) or [LocalDate.MIN] in gap-only mode.
   * @property earliestDate The earliest date with a completed upload ("done" blob), or `null` when
   *   no uploaded dates were found. Together with [latestDate] this bounds the finalized range used
   *   to decide whether an unfinalized date (one in [datesWithoutDoneBlob]) falls inside the
   *   already-published window.
   * @property gapDates Dates missing between the earliest and latest uploaded dates, or `null` when
   *   no uploaded dates were found.
   * @property staleDays Number of days between today and [latestDate], or `null` when staleness was
   *   not checked.
   * @property zeroImpressionDates Dates with a "done" blob but no data files, or `null` when no
   *   uploaded dates were found.
   * @property datesWithoutDoneBlob Date folders that exist but have no "done" blob.
   * @property lateArrivingDates Dates where data files were updated after the "done" blob, or
   *   `null` when no uploaded dates were found.
   * @property unprocessedDoneDates Dates where the "done" blob exists but lacks the
   *   `synced-by=data-availability-sync` marker and is older than `unprocessedDoneThreshold`,
   *   indicating `DataAvailabilitySync` did not complete for this date. `null` when no uploaded
   *   dates were found.
   * @property unpublishedAvailabilityDates Dates where metadata-store persistence completed but the
   *   latest `data-availability-sync-id` does not match `data-availability-published-sync-id` after
   *   `unprocessedDoneThreshold`, indicating Kingdom publication did not complete. `null` when no
   *   uploaded dates were found.
   * @property healthyDates Dates with a "done" blob, data files, and no late arrivals, or `null`
   *   when no uploaded dates were found.
   * @property spuriousDeletionCount Number of deleted ImpressionMetadata entries whose blob still
   *   exists on the bucket, or `null` when the check was not run.
   * @property spuriousDeletionCountsByDate Deleted ImpressionMetadata entries whose blob still
   *   exists, grouped by the date in the blob path. Entries with a nonstandard path are included in
   *   [spuriousDeletionCount] but not this map.
   * @property legitimateDeletionCount Number of deleted ImpressionMetadata entries whose blob is
   *   genuinely gone from the bucket, or `null` when the check was not run.
   */
  data class ModelLineStatus(
    val modelLineKey: ModelLineKey,
    val isStale: Boolean?,
    val latestDate: LocalDate,
    val earliestDate: LocalDate?,
    val gapDates: List<LocalDate>?,
    val staleDays: Int?,
    val zeroImpressionDates: List<LocalDate>?,
    val datesWithoutDoneBlob: List<LocalDate>?,
    val lateArrivingDates: List<LocalDate>?,
    val unprocessedDoneDates: List<LocalDate>?,
    val unpublishedAvailabilityDates: List<LocalDate>?,
    val healthyDates: List<LocalDate>?,
    val spuriousDeletionCount: Int?,
    val spuriousDeletionCountsByDate: Map<LocalDate, Int>?,
    val legitimateDeletionCount: Int?,
  )

  /**
   * Result of a monitoring check across all active model lines.
   *
   * @property statuses One [ModelLineStatus] per model line in [activeModelLines], in the same
   *   iteration order. The list has a 1:1 correspondence with [activeModelLines].
   */
  data class MonitorResult(val statuses: List<ModelLineStatus>)

  /**
   * Checks all active model lines for staleness, gaps, and data quality issues.
   *
   * @param maxStaleDays Maximum number of days a model line can go without an upload before being
   *   considered stale.
   * @param timeZone Time zone used to determine "today" for staleness checks and spurious deletion
   *   interval boundaries.
   * @param clock Provides the current date for staleness checks.
   * @param spuriousDeletionLookbackDays If set, also checks for deleted ImpressionMetadata entries
   *   whose blobs still exist on the bucket. Only entries with intervals within the last N days are
   *   checked. Requires [impressionMetadataStub] and [dataProviderName] to be set.
   * @return A [MonitorResult] with one [ModelLineStatus] per model line in [activeModelLines], in
   *   the same iteration order.
   */
  suspend fun checkFullStatus(
    maxStaleDays: Int,
    timeZone: ZoneId,
    unprocessedDoneThreshold: Duration,
    clock: () -> LocalDate = { LocalDate.now(timeZone) },
    spuriousDeletionLookbackDays: Int?,
  ): MonitorResult {
    require(maxStaleDays > 0) { "maxStaleDays must be greater than zero" }
    val today = clock()

    val spuriousDeletionInterval: Interval? =
      spuriousDeletionLookbackDays
        ?.also {
          require(it > 0) { "spuriousDeletionLookbackDays must be > 0" }
          checkNotNull(impressionMetadataStub) {
            "impressionMetadataStub must be set when spuriousDeletionLookbackDays is specified"
          }
          checkNotNull(dataProviderName) {
            "dataProviderName must be set when spuriousDeletionLookbackDays is specified"
          }
        }
        ?.let { lookbackDays ->
          val cutoffDate = today.minusDays(lookbackDays.toLong())
          val cutoffEpochSeconds = cutoffDate.atStartOfDay(timeZone).toEpochSecond()
          val endEpochSeconds = today.plusDays(1).atStartOfDay(timeZone).toEpochSecond()
          interval {
            startTime = timestamp { seconds = cutoffEpochSeconds }
            endTime = timestamp { seconds = endEpochSeconds }
          }
        }

    val statuses =
      activeModelLines.map { modelLineKey ->
        val modelLine = modelLineKey.toName()
        val window = monitoringWindows[modelLine]
        var completed = false
        try {
          val dateInfo =
            getDateInfoForModelLine(
                modelLineKey,
                spuriousDeletionInterval,
                unprocessedDoneThreshold,
              )
              .within(window)
          val status = buildFullStatus(modelLineKey, dateInfo, today, maxStaleDays, window)
          recordProviderMetrics(status, window, today, maxStaleDays)
          completed = true
          status
        } finally {
          DataAvailabilityMonitorMetrics.recordCheck(
            edpImpressionPath,
            dataProviderName,
            modelLine,
            storageRoot,
            completed,
            this.clock(),
          )
        }
      }
    statuses.forEach { recordMetrics(it) }
    return MonitorResult(statuses = statuses)
  }

  /**
   * Checks all active model lines for date gaps and data quality issues only (no staleness).
   *
   * Staleness-related fields ([ModelLineStatus.isStale] and [ModelLineStatus.staleDays]) are `null`
   * in the returned statuses.
   *
   * @return A [MonitorResult] with one [ModelLineStatus] per model line in [activeModelLines], in
   *   the same iteration order.
   */
  suspend fun checkGaps(unprocessedDoneThreshold: Duration): MonitorResult {
    val statuses =
      activeModelLines.map { modelLineKey ->
        val window = monitoringWindows[modelLineKey.toName()]
        val dateInfo =
          getDateInfoForModelLine(modelLineKey, null, unprocessedDoneThreshold).within(window)
        val today = clock().atZone(ZoneOffset.UTC).toLocalDate()
        buildGapStatus(modelLineKey, dateInfo, window, today)
      }
    statuses.forEach { recordMetrics(it) }
    return MonitorResult(statuses = statuses)
  }

  private fun buildFullStatus(
    modelLineKey: ModelLineKey,
    dateInfo: DateInfo,
    today: LocalDate,
    maxStaleDays: Int,
    monitoringWindow: MonitoringWindow?,
  ): ModelLineStatus {
    val modelLineName = modelLineKey.toName()
    val uploadedDates = dateInfo.datesWithDoneBlob
    if (uploadedDates.isEmpty()) {
      val gapDates =
        monitoringWindow?.let { findRequiredGapDates(dateInfo, monitoringWindow, today) }
      logger.warning("No uploaded dates found for model line: $modelLineName. Check configuration.")
      return ModelLineStatus(
        modelLineKey = modelLineKey,
        isStale = null,
        latestDate = today,
        earliestDate = null,
        gapDates = gapDates,
        staleDays = null,
        zeroImpressionDates = null,
        datesWithoutDoneBlob = dateInfo.datesWithoutDoneBlob,
        lateArrivingDates = null,
        unprocessedDoneDates = null,
        unpublishedAvailabilityDates = null,
        healthyDates = null,
        spuriousDeletionCount = dateInfo.spuriousDeletionCount,
        spuriousDeletionCountsByDate = dateInfo.spuriousDeletionCountsByDate,
        legitimateDeletionCount = dateInfo.legitimateDeletionCount,
      )
    }

    val sortedDates = uploadedDates.sorted()
    val latestDate = sortedDates.last()
    val stalenessReferenceDate =
      monitoringWindow?.endDateInclusive?.let { minOf(today, it) } ?: today
    val staleDays =
      (stalenessReferenceDate.toEpochDay() - latestDate.toEpochDay()).toInt().coerceAtLeast(0)
    val isStale = staleDays > maxStaleDays
    val gapDates = findRequiredGapDates(dateInfo, monitoringWindow, today)

    logger.log(
      Level.INFO,
      "Model line $modelLineName metrics: staleDays=$staleDays, gaps=${gapDates.size}, " +
        "zeroImpressionDates=${dateInfo.zeroImpressionDates.size}, " +
        "datesWithoutDoneBlob=${dateInfo.datesWithoutDoneBlob.size}",
    )
    if (isStale) {
      logger.log(
        Level.WARNING,
        "Model line $modelLineName is stale: latest upload is $latestDate ($staleDays days ago)",
      )
    }

    logDateInfoIssues(modelLineName, gapDates, dateInfo)

    return ModelLineStatus(
      modelLineKey = modelLineKey,
      isStale = isStale,
      latestDate = latestDate,
      earliestDate = sortedDates.first(),
      gapDates = gapDates,
      staleDays = staleDays,
      zeroImpressionDates = dateInfo.zeroImpressionDates,
      datesWithoutDoneBlob = dateInfo.datesWithoutDoneBlob,
      lateArrivingDates = dateInfo.lateArrivingDates,
      unprocessedDoneDates = dateInfo.unprocessedDoneDates,
      unpublishedAvailabilityDates = dateInfo.unpublishedAvailabilityDates,
      healthyDates = dateInfo.healthyDates,
      spuriousDeletionCount = dateInfo.spuriousDeletionCount,
      spuriousDeletionCountsByDate = dateInfo.spuriousDeletionCountsByDate,
      legitimateDeletionCount = dateInfo.legitimateDeletionCount,
    )
  }

  private fun buildGapStatus(
    modelLineKey: ModelLineKey,
    dateInfo: DateInfo,
    monitoringWindow: MonitoringWindow?,
    today: LocalDate,
  ): ModelLineStatus {
    val modelLineName = modelLineKey.toName()
    val uploadedDates = dateInfo.datesWithDoneBlob
    if (uploadedDates.isEmpty()) {
      val gapDates =
        monitoringWindow?.let { findRequiredGapDates(dateInfo, monitoringWindow, today) }
      logger.warning("No uploaded dates found for model line: $modelLineName. Check configuration.")
      return ModelLineStatus(
        modelLineKey = modelLineKey,
        isStale = null,
        latestDate = LocalDate.MIN,
        earliestDate = null,
        gapDates = gapDates,
        staleDays = null,
        zeroImpressionDates = null,
        datesWithoutDoneBlob = dateInfo.datesWithoutDoneBlob,
        lateArrivingDates = null,
        unprocessedDoneDates = null,
        unpublishedAvailabilityDates = null,
        healthyDates = null,
        spuriousDeletionCount = dateInfo.spuriousDeletionCount,
        spuriousDeletionCountsByDate = dateInfo.spuriousDeletionCountsByDate,
        legitimateDeletionCount = dateInfo.legitimateDeletionCount,
      )
    }

    val sortedDates = uploadedDates.sorted()
    val gapDates = findRequiredGapDates(dateInfo, monitoringWindow, today)

    logger.log(
      Level.INFO,
      "Model line $modelLineName metrics: gaps=${gapDates.size}, " +
        "zeroImpressionDates=${dateInfo.zeroImpressionDates.size}, " +
        "datesWithoutDoneBlob=${dateInfo.datesWithoutDoneBlob.size}",
    )

    logDateInfoIssues(modelLineName, gapDates, dateInfo)

    return ModelLineStatus(
      modelLineKey = modelLineKey,
      isStale = null,
      latestDate = sortedDates.last(),
      earliestDate = sortedDates.first(),
      gapDates = gapDates,
      staleDays = null,
      zeroImpressionDates = dateInfo.zeroImpressionDates,
      datesWithoutDoneBlob = dateInfo.datesWithoutDoneBlob,
      lateArrivingDates = dateInfo.lateArrivingDates,
      unprocessedDoneDates = dateInfo.unprocessedDoneDates,
      unpublishedAvailabilityDates = dateInfo.unpublishedAvailabilityDates,
      healthyDates = dateInfo.healthyDates,
      spuriousDeletionCount = dateInfo.spuriousDeletionCount,
      spuriousDeletionCountsByDate = dateInfo.spuriousDeletionCountsByDate,
      legitimateDeletionCount = dateInfo.legitimateDeletionCount,
    )
  }

  private fun logDateInfoIssues(
    modelLineName: String,
    gapDates: List<LocalDate>,
    dateInfo: DateInfo,
  ) {
    if (gapDates.isNotEmpty()) {
      logger.log(Level.WARNING, "Model line $modelLineName has gaps: gap dates $gapDates")
    }
    if (dateInfo.zeroImpressionDates.isNotEmpty()) {
      logger.log(
        Level.WARNING,
        "Model line $modelLineName has zero impression dates (done blob but no data): " +
          "${dateInfo.zeroImpressionDates}",
      )
    }
    if (dateInfo.datesWithoutDoneBlob.isNotEmpty()) {
      logger.log(
        Level.WARNING,
        "Model line $modelLineName has dates without done blob: ${dateInfo.datesWithoutDoneBlob}",
      )
    }
    if (dateInfo.lateArrivingDates.isNotEmpty()) {
      logger.log(
        Level.WARNING,
        "Model line $modelLineName has late-arriving data after done blob: " +
          "${dateInfo.lateArrivingDates}",
      )
    }
    if (dateInfo.unprocessedDoneDates.isNotEmpty()) {
      logger.log(
        Level.WARNING,
        "Model line $modelLineName has unprocessed done blobs (DataAvailabilitySync did not " +
          "complete): ${dateInfo.unprocessedDoneDates}",
      )
    }
    if (dateInfo.unpublishedAvailabilityDates.isNotEmpty()) {
      logger.log(
        Level.WARNING,
        "Model line $modelLineName has dates whose metadata was persisted but whose data " +
          "availability was not published: ${dateInfo.unpublishedAvailabilityDates}",
      )
    }
  }

  /** Info about uploaded dates for a model line. */
  private data class DateInfo(
    val datesWithDoneBlob: Set<LocalDate>,
    val zeroImpressionDates: List<LocalDate>,
    val datesWithoutDoneBlob: List<LocalDate>,
    val lateArrivingDates: List<LocalDate>,
    val unprocessedDoneDates: List<LocalDate>,
    val unpublishedAvailabilityDates: List<LocalDate>,
    val healthyDates: List<LocalDate>,
    val spuriousDeletionCount: Int?,
    val spuriousDeletionCountsByDate: Map<LocalDate, Int>?,
    val legitimateDeletionCount: Int?,
  ) {
    fun within(window: MonitoringWindow?): DateInfo {
      if (window == null) return this
      return copy(
        datesWithDoneBlob = datesWithDoneBlob.filterTo(mutableSetOf(), window::contains),
        zeroImpressionDates = zeroImpressionDates.filter(window::contains),
        datesWithoutDoneBlob = datesWithoutDoneBlob.filter(window::contains),
        lateArrivingDates = lateArrivingDates.filter(window::contains),
        unprocessedDoneDates = unprocessedDoneDates.filter(window::contains),
        unpublishedAvailabilityDates = unpublishedAvailabilityDates.filter(window::contains),
        healthyDates = healthyDates.filter(window::contains),
        // Spurious deletions use the separate deletion lookback, not the delivery window.
      )
    }
  }

  private fun findRequiredGapDates(
    dateInfo: DateInfo,
    monitoringWindow: MonitoringWindow?,
    today: LocalDate,
  ): List<LocalDate> {
    val presentDates = dateInfo.datesWithDoneBlob + dateInfo.datesWithoutDoneBlob
    if (monitoringWindow == null) return DataAvailabilityBlobs.findGaps(presentDates)

    val expectedEnd =
      minOf(monitoringWindow.endDateInclusive ?: today.minusDays(1), today.minusDays(1))
    val expectedStart = monitoringWindow.startDate ?: presentDates.minOrNull() ?: return emptyList()
    if (expectedStart > expectedEnd) return emptyList()
    return generateSequence(expectedStart) { it.plusDays(1) }
      .takeWhile { it <= expectedEnd }
      .filter { it !in presentDates }
      .toList()
  }

  @OptIn(ExperimentalCoroutinesApi::class)
  private suspend fun getDateInfoForModelLine(
    modelLineKey: ModelLineKey,
    spuriousDeletionInterval: Interval?,
    unprocessedDoneThreshold: Duration,
  ): DateInfo {
    val modelLineId = modelLineKey.modelLineId
    val prefix =
      if (edpImpressionPath.isEmpty()) "model-line/$modelLineId/"
      else "$edpImpressionPath/model-line/$modelLineId/"
    val baseInfo = getDateInfo(prefix, unprocessedDoneThreshold)

    val spuriousInterval = spuriousDeletionInterval ?: return baseInfo

    val modelLineName = modelLineKey.toName()

    var spuriousCount = 0
    var noncanonicalSpuriousCount = 0
    var legitimateCount = 0
    val spuriousCountsByDate = mutableMapOf<LocalDate, Int>()

    val deletedEntries: Flow<V1AlphaImpressionMetadata> =
      checkNotNull(impressionMetadataStub)
        .listResources<V1AlphaImpressionMetadata, String, ImpressionMetadataServiceCoroutineStub> {
          pageToken ->
          val response =
            listImpressionMetadata(
              listImpressionMetadataRequest {
                parent = checkNotNull(dataProviderName)
                pageSize = 100
                showDeleted = true
                this.pageToken = pageToken
                filter = listImpressionMetadataRequestFilter {
                  modelLine = modelLineName
                  state = V1AlphaImpressionMetadata.State.DELETED
                  intervalOverlaps = spuriousInterval
                }
              }
            )
          ResourceList(response.impressionMetadataList, response.nextPageToken)
        }
        .flattenConcat()

    deletedEntries.collect { entry ->
      // Fail closed if the service violates the requested state filter.
      check(entry.state == V1AlphaImpressionMetadata.State.DELETED) {
        "ListImpressionMetadata returned ${entry.state} for a DELETED state filter"
      }
      val blobUri = SelectedStorageClient.parseBlobUri(entry.blobUri)
      if (
        storageRoot != null && (blobUri.scheme != "gs" || "gs://${blobUri.bucket}" != storageRoot)
      ) {
        return@collect
      }
      val blobKey = blobUri.key
      val scope = spuriousDeletionScopes[modelLineKey]
      if (scope != null && scope.owner(blobKey, modelLineId) != edpImpressionPath) {
        return@collect
      }
      val blob = storageClient.getBlob(blobKey)
      blob?.let {
        spuriousCount++
        val dataDate = extractCanonicalDataDate(blobKey, prefix)
        if (dataDate == null) {
          noncanonicalSpuriousCount++
          if (noncanonicalSpuriousCount <= 10) {
            logger.log(
              Level.WARNING,
              "Cannot determine the data date for spurious deletion ${entry.name}: blob URI " +
                "${entry.blobUri} does not use the expected prefix and YYYY-MM-DD folder " +
                "structure $prefix{date}/",
            )
          }
        } else {
          spuriousCountsByDate.merge(dataDate, 1, Int::plus)
        }
        if (spuriousCount <= 10) {
          logger.log(
            Level.WARNING,
            "Spurious deletion detected for model line $modelLineName: " +
              "entry ${entry.name} is deleted but blob exists at ${entry.blobUri}",
          )
        }
      } ?: legitimateCount++
    }

    logger.log(
      Level.INFO,
      "Model line $modelLineName spurious deletion check: " +
        "spurious=$spuriousCount, noncanonical=$noncanonicalSpuriousCount, " +
        "legitimate=$legitimateCount",
    )
    if (spuriousCount > 0) {
      logger.log(
        Level.SEVERE,
        "ALERT: Model line $modelLineName has $spuriousCount spuriously deleted entries " +
          "(deleted in metadata store but blob still exists on bucket); " +
          "$noncanonicalSpuriousCount have no canonical data date",
      )
    }

    return baseInfo.copy(
      spuriousDeletionCount = spuriousCount,
      spuriousDeletionCountsByDate = spuriousCountsByDate,
      legitimateDeletionCount = legitimateCount,
    )
  }

  /**
   * Layers Monitor-specific classification (zero-impression, late-arrival, unprocessed-done,
   * healthy) on top of [DataAvailabilityBlobs.enumerateDateInfo]'s storage-level classification.
   */
  private suspend fun getDateInfo(prefix: String, unprocessedDoneThreshold: Duration): DateInfo {
    val enumerated = DataAvailabilityBlobs.enumerateDateInfo(storageClient, prefix)
    val zeroImpressionDatesList = mutableListOf<LocalDate>()
    val lateArrivingDatesList = mutableListOf<LocalDate>()
    val unprocessedDoneDatesList = mutableListOf<LocalDate>()
    val unpublishedAvailabilityDatesList = mutableListOf<LocalDate>()
    val healthyDatesList = mutableListOf<LocalDate>()

    val now = clock()
    for ((date, doneBlobs) in enumerated.datesWithDoneBlob) {
      val dateString = date.toString()

      // Check if there is at least one non-done file with content
      val hasData =
        storageClient.listBlobs("${prefix}$dateString/").firstOrNull {
          !DataAvailabilityBlobs.isDoneBlob(it.blobKey) && it.size > 0
        } != null
      if (!hasData) {
        zeroImpressionDatesList.add(date)
      }

      // The metadata-persistence marker supports two alert categories:
      //   - Sync stamps `synced-by=data-availability-sync` on the `done` blob after it persists
      //     ImpressionMetadata. An absent marker means that phase did not complete.
      //   - Sync stamps the same marker on each metadata blob it processes. An unmarked
      //     metadata blob in a date whose persistence phase completed represents late-arriving or
      //     rewritten data (the EDP overwrote a metadata blob after Sync ran; fresh GCS
      //     uploads replace prior user-set custom metadata).
      // Full Kingdom publication is tracked separately by matching per-attempt IDs on `done`.
      val allDoneSynced = doneBlobs.all(DataAvailabilityBlobs::isSynced)
      val hasLateArrivals =
        if (allDoneSynced) {
          storageClient.listBlobs("${prefix}$dateString/").firstOrNull { isUnsynced(it) } != null
        } else false
      if (hasLateArrivals) {
        lateArrivingDatesList.add(date)
      }

      // A done blob exists but lacks the marker. If it has been there long enough that Sync should
      // reasonably have processed it, flag the date as having an unprocessed done.
      val isUnprocessedDone =
        doneBlobs.any {
          !DataAvailabilityBlobs.isSynced(it) &&
            Duration.between(it.createTime, now) >= unprocessedDoneThreshold
        }
      val isUnpublishedAvailability =
        doneBlobs.any {
          DataAvailabilityBlobs.isSynced(it) &&
            it.metadata.containsKey(DataAvailabilityBlobs.SYNC_ID_KEY) &&
            !DataAvailabilityBlobs.isDataAvailabilityPublished(it) &&
            Duration.between(it.updateTime, now) >= unprocessedDoneThreshold
        }
      if (isUnprocessedDone) {
        unprocessedDoneDatesList.add(date)
      }
      if (isUnpublishedAvailability) {
        unpublishedAvailabilityDatesList.add(date)
      }

      if (hasData && !hasLateArrivals && !isUnprocessedDone && !isUnpublishedAvailability) {
        healthyDatesList.add(date)
      }
    }

    return DateInfo(
      datesWithDoneBlob = enumerated.datesWithDoneBlob.keys,
      zeroImpressionDates = zeroImpressionDatesList.sorted(),
      datesWithoutDoneBlob = enumerated.datesWithoutDoneBlob,
      lateArrivingDates = lateArrivingDatesList.sorted(),
      unprocessedDoneDates = unprocessedDoneDatesList.sorted(),
      unpublishedAvailabilityDates = unpublishedAvailabilityDatesList.sorted(),
      healthyDates = healthyDatesList.sorted(),
      spuriousDeletionCount = null,
      spuriousDeletionCountsByDate = null,
      legitimateDeletionCount = null,
    )
  }

  /** Returns true if [blob] is a metadata file that has not been marked as synced. */
  private fun isUnsynced(blob: StorageClient.Blob): Boolean =
    DataAvailabilityBlobs.isMetadataBlob(blob) && !DataAvailabilityBlobs.isSynced(blob)

  private fun extractCanonicalDataDate(blobKey: String, modelLinePrefix: String): LocalDate? {
    if (!blobKey.startsWith(modelLinePrefix)) {
      return null
    }
    val dateFolder = blobKey.removePrefix(modelLinePrefix).substringBefore(StorageClient.DELIMITER)
    return runCatching { LocalDate.parse(dateFolder) }.getOrNull()
  }

  private fun recordProviderMetrics(
    status: ModelLineStatus,
    window: MonitoringWindow?,
    today: LocalDate,
    maxStaleDays: Int,
  ) {
    val labels =
      DataAvailabilityMonitorMetrics.attributes(
        edpImpressionPath,
        dataProviderName,
        status.modelLineKey.toName(),
        storageRoot,
      )
    status.spuriousDeletionCount?.let {
      DataAvailabilityMonitorMetrics.spuriousDeletionCount.set(it.toLong(), labels)
      DataAvailabilityMonitorMetrics.spuriousDeletionCheckTime.set(
        clock().toEpochMilli(),
        labels.toBuilder().put("check_result", if (it > 0) "findings" else "clean").build(),
      )
    }
    status.staleDays?.let {
      DataAvailabilityMonitorMetrics.providerStaleDays.set(it.toLong(), labels)
    }
    status.gapDates?.let { gapDates ->
      DataAvailabilityMonitorMetrics.providerGapDates.set(gapDates.size.toLong(), labels)
      val overdueGapCount = gapDates.count { today.isAfter(it.plusDays(maxStaleDays.toLong())) }
      DataAvailabilityMonitorMetrics.providerOverdueGapDates.set(overdueGapCount.toLong(), labels)
    }
    status.isStale?.let { isStale ->
      val overdue = isStale && (window == null || window.contains(today))
      DataAvailabilityMonitorMetrics.providerOverdue.set(if (overdue) 1 else 0, labels)
    }
    // A closed or future model line cannot be late. When cutover supplies a known first
    // expected date, allow the same delivery grace as the configured stale-days threshold.
    val noCompletedUpload =
      status.staleDays == null &&
        (window == null || window.contains(today)) &&
        (window?.startDate?.let { today.isAfter(it.plusDays(maxStaleDays.toLong())) } ?: true)
    DataAvailabilityMonitorMetrics.noCompletedUpload.set(if (noCompletedUpload) 1 else 0, labels)
  }

  private fun recordMetrics(status: ModelLineStatus) {
    val modelLineName = status.modelLineKey.toName()
    val baseAttrs =
      Attributes.of(
        DataAvailabilityMonitorMetrics.MODEL_LINE_ATTR,
        modelLineName,
        DataAvailabilityMonitorMetrics.EDP_IMPRESSION_PATH_ATTR,
        edpImpressionPath,
        DataAvailabilityMonitorMetrics.SOURCE_ATTR,
        DataAvailabilityMonitorMetrics.SOURCE_MONITOR,
      )

    if (status.staleDays != null) {
      DataAvailabilityMonitorMetrics.staleDaysGauge.set(status.staleDays.toLong(), baseAttrs)
    }

    fun addDateCount(count: Int, statusValue: String, date: LocalDate? = null) {
      if (count <= 0) {
        return
      }
      val attrsBuilder =
        baseAttrs.toBuilder().put(DataAvailabilityMonitorMetrics.DATE_STATUS_ATTR, statusValue)
      if (date != null) {
        attrsBuilder.put(DataAvailabilityMonitorMetrics.DATA_DATE_ATTR, date.toString())
      }
      DataAvailabilityMonitorMetrics.dateStatusCounter.add(count.toLong(), attrsBuilder.build())
    }

    fun addDateCounts(dates: List<LocalDate>?, statusValue: String) {
      dates?.forEach { date -> addDateCount(1, statusValue, date) }
    }

    fun addResourceCountsByDate(countsByDate: Map<LocalDate, Int>?, statusValue: String): Int {
      var recordedCount = 0
      countsByDate?.forEach { (date, count) ->
        addDateCount(count, statusValue, date)
        recordedCount += count
      }
      return recordedCount
    }

    addDateCounts(status.gapDates, DataAvailabilityMonitorMetrics.STATUS_GAP)
    addDateCounts(status.zeroImpressionDates, DataAvailabilityMonitorMetrics.STATUS_ZERO_IMPRESSION)
    addDateCounts(
      status.datesWithoutDoneBlob,
      DataAvailabilityMonitorMetrics.STATUS_WITHOUT_DONE_BLOB,
    )
    addDateCounts(status.lateArrivingDates, DataAvailabilityMonitorMetrics.STATUS_LATE_ARRIVING)
    addDateCounts(
      status.unprocessedDoneDates,
      DataAvailabilityMonitorMetrics.STATUS_UNPROCESSED_DONE,
    )
    addDateCounts(
      status.unpublishedAvailabilityDates,
      DataAvailabilityMonitorMetrics.STATUS_UNPUBLISHED_AVAILABILITY,
    )
    // Keep non-actionable counts aggregated. Unparseable spurious-deletion paths also fall back to
    // an undated point so the total remains accurate.
    // Healthy dates are intentionally aggregated because they are not actionable alert series.
    addDateCount(status.healthyDates?.size ?: 0, DataAvailabilityMonitorMetrics.STATUS_HEALTHY)
    val datedSpuriousDeletionCount =
      addResourceCountsByDate(
        status.spuriousDeletionCountsByDate,
        DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION,
      )
    val noncanonicalSpuriousDeletionCount =
      (status.spuriousDeletionCount ?: 0) - datedSpuriousDeletionCount
    if (status.spuriousDeletionCount != null) {
      val deletionAttrs =
        DataAvailabilityMonitorMetrics.attributes(
            edpImpressionPath,
            dataProviderName,
            modelLineName,
            storageRoot,
          )
          .toBuilder()
          .put(
            DataAvailabilityMonitorMetrics.SOURCE_ATTR,
            DataAvailabilityMonitorMetrics.SOURCE_MONITOR,
          )
          .build()
      status.spuriousDeletionCountsByDate?.forEach { (date, count) ->
        DataAvailabilityMonitorMetrics.spuriousDeletionCountByDate.add(
          count.toLong(),
          deletionAttrs
            .toBuilder()
            .put(DataAvailabilityMonitorMetrics.DATA_DATE_ATTR, date.toString())
            .build(),
        )
      }
      DataAvailabilityMonitorMetrics.spuriousDeletionCountWithoutDate.set(
        noncanonicalSpuriousDeletionCount.toLong(),
        deletionAttrs,
      )

      DataAvailabilityMonitorMetrics.noncanonicalSpuriousDeletionCountGauge.set(
        noncanonicalSpuriousDeletionCount.toLong(),
        baseAttrs,
      )
    }
    addDateCount(
      noncanonicalSpuriousDeletionCount,
      DataAvailabilityMonitorMetrics.STATUS_SPURIOUS_DELETION,
    )
    addDateCount(
      status.legitimateDeletionCount ?: 0,
      DataAvailabilityMonitorMetrics.STATUS_LEGITIMATE_DELETION,
    )
  }

  companion object {
    private val logger: Logger = Logger.getLogger(this::class.java.name)
    /**
     * Default staleness threshold in days. Set to 3 to allow for weekend gaps (Friday upload
     * checked on Monday) plus one day of buffer for processing delays.
     */
    const val DEFAULT_MAX_STALE_DAYS = 3
  }
}
