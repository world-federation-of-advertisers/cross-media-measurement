/*
 * Copyright 2025 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.edpaggregator.requisitionfetcher

import com.google.protobuf.Any
import com.google.protobuf.util.Timestamps
import com.google.type.Interval
import io.grpc.Status
import io.grpc.StatusException
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.StatusCode
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.wfanet.measurement.api.v2alpha.ListRequisitionsRequestKt
import org.wfanet.measurement.api.v2alpha.MeasurementSpec
import org.wfanet.measurement.api.v2alpha.ModelLineEventTemplateVersions
import org.wfanet.measurement.api.v2alpha.ModelLinesGrpcKt.ModelLinesCoroutineStub
import org.wfanet.measurement.api.v2alpha.Requisition
import org.wfanet.measurement.api.v2alpha.RequisitionKt.refusal
import org.wfanet.measurement.api.v2alpha.RequisitionsGrpcKt.RequisitionsCoroutineStub
import org.wfanet.measurement.api.v2alpha.getModelLineRequest
import org.wfanet.measurement.api.v2alpha.listRequisitionsRequest
import org.wfanet.measurement.common.ProtoReflection
import org.wfanet.measurement.common.api.grpc.ResourceList
import org.wfanet.measurement.common.api.grpc.flattenConcat
import org.wfanet.measurement.common.api.grpc.listResources
import org.wfanet.measurement.common.api.grpc.listResourcesWithAdaptivePageSize
import org.wfanet.measurement.common.telemetry.ReportTraceAttributes
import org.wfanet.measurement.common.throttler.Throttler
import org.wfanet.measurement.common.toInstant
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.edpaggregator.ModelLineCutover
import org.wfanet.measurement.edpaggregator.ModelLineCutoverValidator
import org.wfanet.measurement.edpaggregator.RequisitionSpecs
import org.wfanet.measurement.edpaggregator.telemetry.Tracing.traceSuspending
import org.wfanet.measurement.edpaggregator.v1alpha.GroupedRequisitions
import org.wfanet.measurement.edpaggregator.v1alpha.ListRequisitionMetadataRequestKt
import org.wfanet.measurement.edpaggregator.v1alpha.ListRequisitionMetadataResponse
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.RequisitionMetadataServiceGrpcKt.RequisitionMetadataServiceCoroutineStub
import org.wfanet.measurement.edpaggregator.v1alpha.batchCreateRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.copy
import org.wfanet.measurement.edpaggregator.v1alpha.createRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.fulfillRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.getRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.listRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.markWithdrawnRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.queueRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.refuseRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.registerQueuedRequisitionMetadataRequest
import org.wfanet.measurement.edpaggregator.v1alpha.reportRoutingDecision
import org.wfanet.measurement.edpaggregator.v1alpha.requisitionMetadata
import org.wfanet.measurement.edpaggregator.v1alpha.resolveReportRoutingDecisionRequest
import org.wfanet.measurement.storage.StorageClient

/**
 * Fetches requisitions from the Kingdom and persists them, grouped by report, to a [StorageClient].
 *
 * The fetcher streams requisitions through a bounded channel into a single consumer coroutine. The
 * consumer:
 * 1. Lists existing [RequisitionMetadata] for its report.
 * 2. Recovers any STORED metadata whose blob is missing by re-running the grouper.
 * 3. For requisitions that have no metadata yet, validates them, writes the grouped blob first,
 *    atomically registers `QUEUED` metadata, and ensures a deterministic WorkItem.
 *
 * Work is written to [directStoragePathPrefix] and submitted to the Secure Computation Control
 * Plane.
 *
 * @property requisitionsStub used to stream [Requisition]s from the Kingdom.
 * @property requisitionMetadataStub used for all Requisition Metadata Service RPCs.
 * @property storageClient used to write grouped requisition blobs.
 * @property dataProviderName resource name of the data provider being fetched for.
 * @property directStoragePathPrefix blob-key prefix for all fetched work.
 * @property blobUriPrefix prefix prepended to each metadata blob URI.
 * @property requisitionValidator validates per-report requisitions before grouping.
 * @property requisitionGrouper the in-memory grouper that builds [GroupedRequisitions].
 * @property metadataThrottler throttles all Requisition Metadata Service RPCs.
 * @property kingdomListThrottler process-scoped throttle shared across providers for Kingdom lists.
 * @property workItemDispatcher dispatcher for the Secure Computation Control Plane.
 * @property requisitionRefusalDuration maximum age, measured from the Kingdom Requisition's
 *   `update_time`, before an unfulfilled Requisition is refused rather than dispatched.
 * @property clock clock used to evaluate Requisition age.
 * @property responsePageSize optional page size for `listRequisitions`.
 * @property metadataPageSize page size for `listRequisitionMetadata`.
 * @property flushInterval wall-clock period between forced drains of every open report buffer. This
 *   is the primary dispatch trigger: because the stream carries no per-report completeness signal
 *   and may outlive the Cloud Run instance (or never fully drain), the fetcher cannot wait for
 *   end-of-stream to emit blobs. Draining periodically bounds data-at-risk and feeds downstream
 *   continuously, at the cost of splitting any report whose requisitions span more than one window.
 * @property maxTotalBufferedBytes global upper bound on the serialized bytes across all open report
 *   buffers. When reached, every open buffer is flushed immediately (a memory backstop for a fast
 *   window between periodic drains). Bytes-based because per-requisition size varies widely (the
 *   encrypted spec dominates) and the budget that matters is bytes, not count.
 * @property channelCapacity capacity of the channel between the stream producer and the consumer.
 * @property maxRequisitionsPerGroup maximum requisitions per grouped-requisitions blob and its
 *   metadata registration. A report with more than this is written across multiple groups (blobs),
 *   bounding each metadata transaction well under Spanner's mutation limit. There is no upstream
 *   cap on requisitions per report; in practice a report has far fewer than this, so it is a safety
 *   bound rather than a routine split.
 * @property metrics OpenTelemetry metrics sink.
 */
class RequisitionFetcher(
  private val requisitionsStub: RequisitionsCoroutineStub,
  private val requisitionMetadataStub: RequisitionMetadataServiceCoroutineStub,
  private val storageClient: StorageClient,
  private val dataProviderName: String,
  private val directStoragePathPrefix: String,
  private val blobUriPrefix: String,
  private val requisitionValidator: RequisitionsValidator,
  private val requisitionGrouper: RequisitionGrouperByReportId,
  private val metadataThrottler: Throttler,
  private val kingdomListThrottler: Throttler,
  private val workItemDispatcher: RequisitionWorkItemDispatcher,
  private val requisitionRefusalDuration: Duration,
  private val clock: Clock,
  private val modelLineCutovers: List<ModelLineCutover> = emptyList(),
  private val legacyModelLineMap: Map<String, String> = emptyMap(),
  private val responsePageSize: Int? = null,
  private val metadataPageSize: Int = DEFAULT_METADATA_PAGE_SIZE,
  private val flushInterval: Duration = DEFAULT_FLUSH_INTERVAL,
  private val maxTotalBufferedBytes: Long = DEFAULT_MAX_TOTAL_BUFFERED_BYTES,
  private val maxRequisitionsPerGroup: Int = DEFAULT_MAX_REQUISITIONS_PER_GROUP,
  private val channelCapacity: Int = DEFAULT_CHANNEL_CAPACITY,
  private val metrics: RequisitionFetcherMetrics = RequisitionFetcherMetrics.Default,
  private val checkpointPass: (suspend (Instant, Boolean) -> FetcherPassCheckpointState)? = null,
) {

  init {
    // Fail fast at construction rather than deep in the run loop, where an invalid value would
    // surface as an opaque error: flushInterval <= 0 makes the drain ticker a delay(0) spin loop;
    // maxRequisitionsPerGroup <= 0 makes chunked() throw; channelCapacity <= 0 is rejected by
    // Channel(); a non-positive byte cap would flush on every requisition.
    require(!flushInterval.isNegative && !flushInterval.isZero) {
      "flushInterval must be positive, was $flushInterval"
    }
    require(maxTotalBufferedBytes > 0) {
      "maxTotalBufferedBytes must be positive, was $maxTotalBufferedBytes"
    }
    require(maxRequisitionsPerGroup > 0) {
      "maxRequisitionsPerGroup must be positive, was $maxRequisitionsPerGroup"
    }
    require(channelCapacity > 0) { "channelCapacity must be positive, was $channelCapacity" }
    require(metadataPageSize > 0) { "metadataPageSize must be positive, was $metadataPageSize" }
    require(!requisitionRefusalDuration.isZero && !requisitionRefusalDuration.isNegative) {
      "requisitionRefusalDuration must be positive, was $requisitionRefusalDuration"
    }
    ModelLineCutoverValidator.validate(modelLineCutovers, legacyModelLineMap.keys)
  }

  private val modelLinesStub =
    ModelLinesCoroutineStub(requisitionsStub.channel, requisitionsStub.callOptions)

  private data class ReportIdentifiers(
    val reportName: String,
    val basicReportName: String,
    val reportInterval: Interval?,
    val externalModelLine: String,
  )

  private data class ReportWorkUnit(
    val identifiers: ReportIdentifiers,
    val requisitions: List<Requisition>,
  ) {
    val reportId: String
      get() = identifiers.reportName
  }

  private data class ResolvedReportRouting(
    val selectedModelLine: String,
    val reportInterval: Interval?,
    val requireModelLineFinalization: Boolean,
    val selectedKingdomModelLine: String?,
  )

  private data class GroupLocation(val blobUri: String, val blobKey: String)

  private class OpenBuffer(
    val identifiers: ReportIdentifiers,
    val requisitions: MutableList<Requisition> = mutableListOf(),
  ) {
    val reportId: String
      get() = identifiers.reportName
  }

  /**
   * Accumulator for STORED metadata rows whose blob is missing.
   *
   * A wedged group's requisitions may arrive across multiple [ReportWorkUnit]s for the same
   * reportId (a report split across periodic drains or a byte-cap flush). The single consumer
   * collects matching requisitions across units and rebuilds the blob only once the full expected
   * set is present.
   *
   * [collected] is keyed by [Requisition.getName] so that re-emissions of the same requisition
   * across units (e.g. Kingdom-side `updateTime` drift between pages causing the same requisition
   * to appear twice in the stream) are deduplicated. Without this, [collected]'s `size` could reach
   * [expected]`.size` while still missing distinct requisitions, triggering a premature rebuild
   * that writes a blob inconsistent with the metadata it shadows.
   *
   * Consumer state, not shared.
   */
  private class PendingRecovery(
    val expected: Set<String>,
    val metadata: List<RequisitionMetadata>,
    val collected: MutableMap<String, Requisition> = mutableMapOf(),
  )

  /**
   * Fetches and stores unfulfilled requisitions for the configured data provider.
   *
   * Streams `UNFULFILLED` [Requisition]s from the Kingdom, buffers them by `reportId`, drains each
   * report's buffer onto a bounded channel (periodically and at a total-bytes cap), and processes
   * the drained work units in a single consumer coroutine. Per-report failures are logged and
   * isolated so one bad report does not stop the run.
   *
   * @throws Exception if there is an error while listing requisitions from the Kingdom.
   */
  suspend fun fetchAndStoreRequisitions() {
    logger.info("Executing requisitionFetchingWorkflow for $dataProviderName...")
    val startMark = TimeSource.Monotonic.markNow()

    var hadReportFailures = false
    val totalFetched = streamAndProcess { hadReportFailures = true }

    val latencySeconds = startMark.elapsedNow().inWholeMilliseconds / 1000.0
    metrics.fetchLatency.record(latencySeconds, dataProviderAttrs)

    logger.info("Fetched $totalFetched requisitions for $dataProviderName")
    if (checkpointPass != null) {
      val completedAt = clock.instant()
      try {
        val state = checkpointPass.invoke(completedAt, hadReportFailures)
        metrics.recordPassCheckpoint(dataProviderAttrs, state)
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        metrics.recordPassCheckpointGap(dataProviderAttrs, completedAt)
        logger.log(
          Level.WARNING,
          "Could not record Fetcher pass checkpoint for $dataProviderName",
          e,
        )
      }
    }
  }

  private suspend fun streamAndProcess(onReportFailure: () -> Unit): Long =
    traceSuspending(spanName = SPAN_FETCH_REQUISITIONS, attributes = dataProviderAttrs) {
      var totalFetched = 0L
      coroutineScope {
        // Single queue, single consumer. All report buffers accumulate in the producer and drain to
        // one consumer, so `pendingRecovery` and `metadataCache` are one map each (no per-consumer
        // replication) and there is no cross-consumer routing to reason about.
        val channel = Channel<ReportWorkUnit>(channelCapacity)
        val consumer = async {
          val pendingRecovery = mutableMapOf<String, PendingRecovery>()
          val metadataCache = mutableMapOf<String, List<RequisitionMetadata>>()
          val blockedRecoveryGroupIds = mutableSetOf<String>()
          val terminalRequisitionNames = mutableSetOf<String>()
          try {
            for (unit in channel) {
              processReport(
                unit,
                pendingRecovery,
                metadataCache,
                blockedRecoveryGroupIds,
                terminalRequisitionNames,
                onReportFailure,
              )
            }
          } finally {
            finalizePendingRecovery(pendingRecovery)
          }
        }

        try {
          totalFetched = produceWorkUnits(channel)
        } finally {
          channel.close()
        }
        consumer.await()
      }
      metrics.requisitionsFetched.add(totalFetched, dataProviderAttrs)
      Span.current()
        .addEvent(
          EVENT_FETCH_COMPLETED,
          Attributes.builder()
            .put(ATTR_DATA_PROVIDER_KEY, dataProviderName)
            .put(ATTR_REQUISITION_COUNT_KEY, totalFetched)
            .build(),
        )
      totalFetched
    }

  /**
   * Streams requisitions from the Kingdom and dispatches per-report work units onto [channel].
   *
   * Maintains one [OpenBuffer] per `reportId` and groups strictly by `reportId` — `updateTime` does
   * not gate grouping. A report's requisitions are transitioned to `UNFULFILLED` per Measurement
   * (each Kingdom `SetParticipantRequisitionParams` stamps a fresh commit timestamp), so a
   * multi-metric report legitimately spans many distinct `updateTime`s; keying the buffer on
   * `updateTime` would fragment every such report into one blob per requisition. Requisitions whose
   * [MeasurementSpec] cannot be parsed are refused to the Kingdom in line and not buffered.
   *
   * Buffers are dispatched by two triggers, neither of which is end-of-stream (the stream carries
   * no per-report completeness signal and can outlive the Cloud Run instance or never fully drain,
   * so waiting for it to end would starve downstream and risk emitting nothing):
   * 1. **Periodic drain** — every [flushInterval], a background ticker flushes *all* open buffers.
   *    This is the primary trigger; it bounds data-at-risk and feeds downstream continuously.
   * 2. **Total-bytes backstop** — when the serialized bytes across all open buffers reach
   *    [maxTotalBufferedBytes], all buffers are flushed immediately to bound memory between ticks.
   *
   * A report whose requisitions all arrive within one window becomes a single blob; a report
   * straddling K windows (or a byte-cap flush) is split across ~K blobs. Splitting is the accepted
   * cost of incremental progress and is counted in [RequisitionFetcherMetrics.bufferSplits].
   *
   * `openBuffers` is guarded by a [Mutex] because the periodic-drain ticker and the stream
   * collector run concurrently and both mutate it. Peak map cardinality and total buffered bytes
   * are reported via [RequisitionFetcherMetrics.openBufferHighWaterMark] and
   * [RequisitionFetcherMetrics.bufferedBytesHighWaterMark].
   *
   * @return the total number of requisitions consumed from the Kingdom stream.
   */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun produceWorkUnits(channel: Channel<ReportWorkUnit>): Long = coroutineScope {
    // Kingdom's internal streamRequisitions (which ListRequisitions proxies to) orders pages
    // globally by `UpdateTime ASC, ExternalDataProviderId ASC, ExternalRequisitionId ASC` (see
    // Kingdom's StreamRequisitions query). Grouping does not depend on that ordering — buffers are
    // keyed by reportId and flushed by the periodic ticker and the total-bytes backstop — but the
    // ordering does mean a report's requisitions tend to arrive contiguously, so most reports are
    // collected and emitted as a single blob between drains.
    val startingPageSize = responsePageSize ?: KINGDOM_LIST_REQUISITIONS_DEFAULT_PAGE_SIZE
    val flow: Flow<Requisition> =
      requisitionsStub
        .listResourcesWithAdaptivePageSize(
          startingPageSize = startingPageSize,
          minPageSize = MIN_LIST_REQUISITIONS_PAGE_SIZE,
          onPageSizeReduced = { oldSize, newSize ->
            logger.warning(
              "ListRequisitions exceeded the inbound message size at page_size=$oldSize for " +
                "$dataProviderName; halving to $newSize and retrying"
            )
            metrics.pageSizeReductions.add(1, dataProviderAttrs)
          },
        ) { pageToken: String, pageSize: Int ->
          val request = listRequisitionsRequest {
            parent = dataProviderName
            filter = ListRequisitionsRequestKt.filter { states += Requisition.State.UNFULFILLED }
            this.pageSize = pageSize
            this.pageToken = pageToken
          }
          val response =
            try {
              kingdomListThrottler.onReady { requisitionsStub.listRequisitions(request) }
            } catch (e: StatusException) {
              val description = e.status.description.orEmpty()
              val oversized =
                description.startsWith(GRPC_MESSAGE_SIZE_ERROR_PREFIX) ||
                  description.startsWith(GRPC_DECOMPRESSED_MESSAGE_SIZE_ERROR_PREFIX)
              // Only transport message-size errors justify reducing the page. Quota rejection,
              // overload, and unknown resource errors must not reach the adaptive-size handler.
              if (e.status.code == Status.Code.RESOURCE_EXHAUSTED && oversized) throw e
              throw Exception("Error listing requisitions for $dataProviderName", e)
            }
          ResourceList(response.requisitionsList, response.nextPageToken)
        }
        .flattenConcat()

    val openBuffers = mutableMapOf<String, OpenBuffer>()
    val buffersMutex = Mutex()
    var totalFetched = 0L
    var openBufferHighWater = 0
    var totalBufferedBytes = 0L
    var bufferedBytesHighWater = 0L

    // Must hold buffersMutex. Atomically snapshots every open buffer into work units, clears the
    // map, and resets the running byte total. Does NOT send: this function is non-suspending so the
    // lock is never held across the suspending `channel.send`. Callers send the returned units
    // outside the lock, so a slow consumer backing up the channel cannot stall the stream collector
    // (which needs the same lock to keep buffering). Backpressure is provided solely by the
    // channel.
    fun drainAll(): List<ReportWorkUnit> {
      if (openBuffers.isEmpty()) return emptyList()
      val units =
        openBuffers.values.map { ReportWorkUnit(it.identifiers, it.requisitions.toList()) }
      openBuffers.clear()
      totalBufferedBytes = 0L
      return units
    }

    // Snapshots the open buffers under the lock, then sends the work units outside it (see
    // [drainAll]). Used by the periodic ticker, the total-bytes backstop, and the final drain.
    suspend fun drainAndSend() {
      for (unit in buffersMutex.withLock { drainAll() }) channel.send(unit)
    }

    // Periodic drain: the primary dispatch trigger. Runs until the collector completes and cancels
    // it. Each tick flushes every open buffer so downstream sees blobs continuously, and no report
    // is held longer than roughly one interval regardless of how long the stream takes to read.
    val drainTicker = launch {
      while (isActive) {
        delay(flushInterval.toMillis())
        // Cancellable on purpose. If the scope is cancelled mid-send the drained units are dropped,
        // but that is recoverable: they were never blobbed or given metadata, so they remain
        // UNFULFILLED at the Kingdom and are re-streamed on the next scheduled run. Do NOT shield
        // this with NonCancellable — channel.send can block indefinitely on a full channel once the
        // consumer stops receiving (e.g. the scope is cancelled on instance shutdown/timeout), and
        // shielding a blocking send turns a recoverable drop into a deadlock that hangs the
        // instance.
        drainAndSend()
      }
    }

    try {
      flow.collect { requisition ->
        // Counts every requisition streamed from the Kingdom, including those refused below for an
        // unparseable spec. Only this (single) collector mutates totalFetched, so no lock is
        // needed.
        totalFetched += 1
        val identifiers = extractReportIdentifiers(requisition)
        if (identifiers == null) {
          requisitionGrouper.refuseRequisitionToCmms(
            requisition,
            refusal {
              justification = Requisition.Refusal.Justification.SPEC_INVALID
              message =
                "MeasurementSpec missing or has no reportingMetadata.report; unable to extract " +
                  "report id"
            },
          )
          return@collect
        }

        val reportId = identifiers.reportName
        val requisitionBytes = requisition.serializedSize.toLong()
        var identifiersConflict = false
        val overCap =
          buffersMutex.withLock {
            val existing = openBuffers[reportId]
            if (existing == null) {
              openBuffers[reportId] =
                OpenBuffer(identifiers = identifiers, requisitions = mutableListOf(requisition))
            } else if (existing.identifiers.reportInterval != identifiers.reportInterval) {
              identifiersConflict = true
            } else {
              existing.requisitions.add(requisition)
            }
            if (!identifiersConflict) {
              totalBufferedBytes += requisitionBytes
            }
            if (openBuffers.size > openBufferHighWater) openBufferHighWater = openBuffers.size
            if (totalBufferedBytes > bufferedBytesHighWater) {
              bufferedBytesHighWater = totalBufferedBytes
            }
            totalBufferedBytes >= maxTotalBufferedBytes
          }
        if (identifiersConflict) {
          requisitionGrouper.refuseRequisitionToCmms(
            requisition,
            refusal {
              justification = Requisition.Refusal.Justification.SPEC_INVALID
              message =
                "MeasurementSpec reporting metadata conflicts with another Requisition for " +
                  reportId
            },
          )
          return@collect
        }
        // Memory backstop between periodic drains.
        if (overCap) drainAndSend()
      }
    } finally {
      // cancelAndJoin (not cancel) so the ticker is fully stopped before the final drain runs — no
      // tick can execute concurrently with the final drain and double-send or race the buffer map.
      drainTicker.cancelAndJoin()
      // Record the memory high-water gauges here (in finally, before the final drain) so they are
      // emitted even when flow.collect throws mid-run — a failed run is exactly when the
      // buffer-cardinality and bytes-at-risk telemetry is most useful. The final drain does not
      // change these peaks, so recording before it yields the same values.
      metrics.openBufferHighWaterMark.record(openBufferHighWater.toLong(), dataProviderAttrs)
      metrics.bufferedBytesHighWaterMark.record(bufferedBytesHighWater, dataProviderAttrs)
    }

    // Final drain of whatever remains when the stream ends within the instance lifetime.
    drainAndSend()

    totalFetched
  }

  private fun isPastRefusalDuration(requisition: Requisition): Boolean {
    if (!requisition.hasUpdateTime() || !Timestamps.isValid(requisition.updateTime)) {
      logger.warning(
        "Requisition ${requisition.name} has no valid update_time; automatic age-based refusal " +
          "is skipped"
      )
      return false
    }
    val refusalCutoff = clock.instant().minus(requisitionRefusalDuration)
    return requisition.updateTime.toInstant().isBefore(refusalCutoff)
  }

  /**
   * Runs [processReportInner] for one [ReportWorkUnit] inside a trace span, isolating any failure
   * to this report. [CancellationException] is rethrown; any other exception is logged and counted
   * in [RequisitionFetcherMetrics.reportFailures] with an `error_type` label, and the run continues
   * with the next unit.
   *
   * The intentional swallow keeps one bad report from poisoning the whole run. Per-report failures
   * are not fatal because the requisitions remain `UNFULFILLED` in the Kingdom: the next scheduled
   * invocation re-streams them and re-runs the report from scratch, self-healing transient failures
   * (metadata-service `UNAVAILABLE`, Spanner `ABORTED`, GCS hiccup) on the next run.
   *
   * The `report_failures` counter breaks down individual errors. The completed-pass checkpoint
   * alerts when the provider has report failures on consecutive completed passes. A non-transient
   * exception type (e.g. `IllegalStateException`, `NullPointerException`) recurring on the same
   * `(data_provider, report_id)` across multiple runs is the smoking gun for a code bug that won't
   * self-heal. Transient exception types (`StatusException` with `UNAVAILABLE` / `ABORTED` /
   * `DEADLINE_EXCEEDED`) recovering on the next run are normal and should not page.
   */
  private suspend fun processReport(
    unit: ReportWorkUnit,
    pendingRecovery: MutableMap<String, PendingRecovery>,
    metadataCache: MutableMap<String, List<RequisitionMetadata>>,
    blockedRecoveryGroupIds: MutableSet<String>,
    terminalRequisitionNames: MutableSet<String>,
    onReportFailure: () -> Unit,
  ) {
    try {
      traceSuspending(
        spanName = SPAN_PROCESS_REPORT,
        attributes =
          Attributes.builder()
            .put(ATTR_DATA_PROVIDER_KEY, dataProviderName)
            .put(ATTR_REPORT_ID_KEY, unit.reportId)
            .put(ReportTraceAttributes.REPORT_NAME, unit.reportId)
            .also { builder ->
              if (unit.identifiers.basicReportName.isNotBlank()) {
                builder.put(
                  ReportTraceAttributes.BASIC_REPORT_NAME,
                  unit.identifiers.basicReportName,
                )
              }
            }
            .build(),
      ) {
        processReportInner(
          unit,
          pendingRecovery,
          metadataCache,
          blockedRecoveryGroupIds,
          terminalRequisitionNames,
          onReportFailure,
        )
        Span.current().setAttribute(ReportTraceAttributes.OUTCOME, "succeeded")
      }
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      val failure =
        if (e is DispatchFailureAlreadyRecordedException) {
          e.original
        } else {
          e
        }
      if (e !is DispatchFailureAlreadyRecordedException) {
        recordDispatchEvidence(
          requisitionNames = unit.requisitions.map { it.name },
          reportName = unit.reportId,
          basicReportName = unit.identifiers.basicReportName,
          groupId = null,
          workItemName = null,
          outcome = "failed",
          error = failure,
        )
      }
      onReportFailure()
      metrics.reportFailures.add(
        1,
        Attributes.builder()
          .put(ATTR_DATA_PROVIDER_KEY, dataProviderName)
          .put(ATTR_REPORT_ID_KEY, unit.reportId)
          .put(ATTR_ERROR_TYPE_KEY, errorTypeName(failure))
          .build(),
      )
      logger.log(
        Level.SEVERE,
        "Failed to process report ${unit.reportId} for $dataProviderName",
        failure,
      )
    }
  }

  /**
   * Persists [unit]'s requisitions for a single report.
   *
   * ### High-Level Flow
   * 1. List existing [RequisitionMetadata] for the report.
   * 2. Refuse stale Requisitions in the Kingdom, then reconcile any matching recoverable metadata
   *    to the Kingdom's terminal state. Kingdom is updated first so a worker that is already
   *    running cannot subsequently fulfill a refused Requisition. If every Requisition in a group
   *    is terminal, its generation-fenced WorkItem is failed. A mixed group's WorkItem remains in
   *    its existing state because ResultsFulfiller skips terminal Kingdom Requisitions and
   *    processes the eligible siblings.
   * 3. Recover persisted groups from the configured storage namespace. A group in `STORED`,
   *    `QUEUED`, or `PROCESSING` is validated and deterministically dispatched. A failed WorkItem
   *    is surfaced for explicit operator recovery rather than retried automatically.
   * 4. Validate unregistered eligible requisitions as a group (model-line consistency,
   *    requisition-spec decryption). On invalid input, refuse each requisition to the Kingdom and
   *    persist `REFUSED` metadata.
   * 5. On valid input, group the requisitions in memory, write the blob under the direct prefix,
   *    atomically register `QUEUED` metadata, and then ensure the WorkItem. The ordering makes
   *    every interruption recoverable by a later fetch: no WorkItem can run before its metadata
   *    exists, and deterministic identifiers make ambiguous retries idempotent. Dispatch failures
   *    are isolated to their group so later recovery and new groups continue.
   */
  private suspend fun processReportInner(
    unit: ReportWorkUnit,
    pendingRecovery: MutableMap<String, PendingRecovery>,
    metadataCache: MutableMap<String, List<RequisitionMetadata>>,
    blockedRecoveryGroupIds: MutableSet<String>,
    terminalRequisitionNames: MutableSet<String>,
    onReportFailure: () -> Unit,
  ) {
    val cachedMetadata =
      metadataCache.getOrPut(unit.reportId) { listRequisitionMetadataByReportId(unit.reportId) }
    val metadataByRequisition = cachedMetadata.associateByTo(mutableMapOf()) { it.cmmsRequisition }
    val eligibleRequisitions = mutableListOf<Requisition>()
    val terminalGroupIds = mutableSetOf<String>()

    for (requisition in newestRequisitionSnapshots(unit.requisitions)) {
      if (requisition.name in terminalRequisitionNames) continue

      if (!isPastRefusalDuration(requisition)) {
        eligibleRequisitions += requisition
        continue
      }

      val refusal = refusal {
        justification = Requisition.Refusal.Justification.DECLINED
        message =
          "Requisition exceeded the configured fulfillment age of " + requisitionRefusalDuration
      }
      val existing = metadataByRequisition[requisition.name]
      val terminalState = requisitionGrouper.refuseRequisitionToCmms(requisition, refusal)
      if (terminalState == null) {
        if (existing != null) blockedRecoveryGroupIds += existing.groupId
        logger.warning(
          "Stale Requisition ${requisition.name} could not be refused; it will be retried " +
            "on a later fetch"
        )
        continue
      }
      terminalRequisitionNames += requisition.name

      if (existing != null) {
        if (existing.state.isRecoverable()) {
          try {
            metadataByRequisition[requisition.name] =
              reconcileTerminalMetadata(existing, terminalState, refusal.message)
            terminalGroupIds += existing.groupId
          } catch (e: Exception) {
            // TODO(world-federation-of-advertisers/cross-media-measurement#4515): Persist terminal
            // reconciliation intent so a local metadata failure remains discoverable after the
            // Requisition leaves Kingdom's UNFULFILLED stream.
            // The Kingdom refusal is already terminal. Prevent this invocation from redispatching
            // the group if local reconciliation fails; an existing ResultsFulfiller delivery also
            // observes the Kingdom state and performs the same metadata reconciliation.
            blockedRecoveryGroupIds += existing.groupId
            throw e
          }
        } else if (existing.state.isTerminal()) {
          terminalGroupIds += existing.groupId
        }
      }
    }
    val existingMetadata = cachedMetadata.map { metadataByRequisition.getValue(it.cmmsRequisition) }
    metadataCache[unit.reportId] = existingMetadata

    for (groupId in terminalGroupIds) {
      val groupMetadata = existingMetadata.filter { it.groupId == groupId }
      if (groupMetadata.all { it.state.isTerminal() }) {
        val workItemNames =
          groupMetadata.mapNotNull { it.workItem.takeIf(String::isNotEmpty) }.toSet()
        check(workItemNames.size <= 1) {
          "Requisition group $groupId references multiple WorkItems: $workItemNames"
        }
        if (workItemNames.isNotEmpty()) {
          try {
            workItemDispatcher.fail(workItemNames.single())
          } catch (e: CancellationException) {
            throw e
          } catch (e: Exception) {
            // Metadata is terminal and therefore cannot be redispatched. The existing WorkItem can
            // still drain normally and observe the terminal Kingdom state.
            logger.log(Level.WARNING, "Unable to fail stale WorkItem ${workItemNames.single()}", e)
          }
        }
      }
    }

    val recoverableByGroupId =
      existingMetadata
        .groupBy { it.groupId }
        .filterValues { metadata -> metadata.any { it.state.isRecoverable() } }

    for ((existingGroupId, groupMetadata) in recoverableByGroupId) {
      if (existingGroupId in blockedRecoveryGroupIds) continue
      val metadataList = groupMetadata.filter { it.state.isRecoverable() }
      val location =
        try {
          resolveGroupLocation(existingGroupId, groupMetadata)
        } catch (e: IllegalStateException) {
          // An inconsistent group must remain untouched, but it must not prevent newly discovered
          // requisitions in the same long-lived Report from using direct dispatch.
          logger.warning(
            "Skipping recovery for inconsistent requisition group $existingGroupId: ${e.message}"
          )
          continue
        }
      if (storageClient.getBlob(location.blobKey) != null) {
        metadataCache.remove(unit.reportId)
        dispatchGroupOrLog(existingGroupId, unit.reportId, onReportFailure) {
          traceDispatchTransaction(
            requisitionNames = metadataList.map { it.cmmsRequisition },
            reportName = unit.reportId,
            basicReportName = unit.identifiers.basicReportName,
            groupId = existingGroupId,
          ) {
            queueAndDispatchGroup(existingGroupId, metadataList, location.blobUri)
          }
        }
        continue
      }
      val expectedNames = metadataList.mapTo(mutableSetOf()) { it.cmmsRequisition }
      val matchingHere = eligibleRequisitions.filter { it.name in expectedNames }
      // Always enter the wedged group into pendingRecovery so finalizePendingRecovery can surface
      // it via the recovery_skipped_incomplete counter — including the case where this run sees
      // zero matching requisitions for the group.
      val pending =
        pendingRecovery.getOrPut(existingGroupId) {
          PendingRecovery(expected = expectedNames, metadata = metadataList)
        }
      matchingHere.forEach { pending.collected.putIfAbsent(it.name, it) }
      if (pending.collected.isEmpty()) continue

      if (pending.collected.size >= pending.expected.size) {
        val routing = resolveReportRouting(unit.identifiers)
        val rebuilt =
          try {
            requisitionGrouper.groupForReport(
              unit.reportId,
              pending.collected.values.toList(),
              existingGroupId,
              routing.selectedModelLine,
              routing.reportInterval,
              routing.requireModelLineFinalization,
              routing.selectedKingdomModelLine,
            )
          } catch (e: InconsistentEventGroupSelectorsException) {
            logger.log(
              Level.WARNING,
              "Cannot rebuild missing blob for groupId=$existingGroupId report=${unit.reportId}",
              e,
            )
            null
          }
        if (rebuilt != null) {
          dispatchGroupOrLog(existingGroupId, unit.reportId, onReportFailure) {
            traceDispatchTransaction(
              requisitionNames = pending.metadata.map { it.cmmsRequisition },
              reportName = unit.reportId,
              basicReportName = unit.identifiers.basicReportName,
              groupId = existingGroupId,
            ) {
              writeBlob(rebuilt, location.blobKey)
              metrics.recoveryRebuilds.add(1, dataProviderAttrs)
              metadataCache.remove(unit.reportId)
              queueAndDispatchGroup(existingGroupId, pending.metadata, location.blobUri)
            }
          }
        }
        pendingRecovery.remove(existingGroupId)
      }
    }

    val existingNames = existingMetadata.mapTo(mutableSetOf()) { it.cmmsRequisition }
    val unregistered = eligibleRequisitions.filter { it.name !in existingNames }
    if (unregistered.isEmpty()) return

    // Any persist path below mutates RequisitionMetadata for this report, so invalidate the
    // consumer-local cache unconditionally — including on partial-progress exceptions, where the
    // cache otherwise retains a pre-failure snapshot that hides rows just persisted.
    try {
      val invalidRefusal = validateForReport(unit.reportId, unregistered)
      if (invalidRefusal != null) {
        refuseUnregisteredAndPersist(unregistered, unit.reportId, invalidRefusal)
        return
      }
      val routing = resolveReportRouting(unit.identifiers)

      // Split the report's requisitions into groups of at most [maxRequisitionsPerGroup],
      // each with its own groupId, blob, and atomic metadata batch. There is no upstream
      // limit on requisitions per report; in practice a report has far fewer than one
      // chunk, so the common case is a single group (identical to no chunking). The cap
      // bounds the metadata batch's Spanner mutation count (rows x columns x secondary
      // indexes) well under the ~80k per-transaction limit, so an unusually large report
      // cannot produce a batch that fails every run and wedges the report. Each chunk's
      // (blob, metadata) pair is internally consistent, so a mid-report failure only leaves
      // already-persisted chunks (fully consistent) plus at most one benign orphan blob
      // (blob without metadata), recovered on a later run — the same recoverable state the
      // single-group path already relies on.
      var priorBlobForReport = recoverableByGroupId.isNotEmpty()
      for (chunk in unregistered.chunked(maxRequisitionsPerGroup)) {
        val groupId = UUID.randomUUID().toString()
        val grouped =
          try {
            requisitionGrouper.groupForReport(
              unit.reportId,
              chunk,
              groupId,
              routing.selectedModelLine,
              routing.reportInterval,
              routing.requireModelLineFinalization,
              routing.selectedKingdomModelLine,
            )
          } catch (e: InconsistentEventGroupSelectorsException) {
            val refusal = refusal {
              justification = Requisition.Refusal.Justification.UNFULFILLABLE
              message = e.message ?: "Invalid event group configuration"
            }
            refuseUnregisteredAndPersist(chunk, unit.reportId, refusal)
            continue
          } ?: continue

        // Every blob beyond the report's first (a prior STORED group from any run, or an earlier
        // chunk this run) means the report is written across more than one blob: a split.
        if (priorBlobForReport) {
          metrics.bufferSplits.add(1, dataProviderAttrs)
        }
        priorBlobForReport = true
        val newBlobKey = blobKey(directStoragePathPrefix, groupId)
        val newBlobUri = blobUri(directStoragePathPrefix, groupId)
        dispatchGroupOrLog(groupId, unit.reportId, onReportFailure) {
          traceDispatchTransaction(
            requisitionNames = chunk.map { it.name },
            reportName = unit.reportId,
            basicReportName = unit.identifiers.basicReportName,
            groupId = groupId,
          ) {
            writeBlob(grouped, newBlobKey)
            val createdMetadata =
              registerQueuedRequisitionMetadataForGroup(chunk, groupId, unit.reportId, newBlobUri)
            queueAndDispatchGroup(groupId, createdMetadata, newBlobUri)
          }
        }
      }
    } finally {
      metadataCache.remove(unit.reportId)
    }
  }

  /**
   * Logs and counts every still-incomplete [PendingRecovery] at channel close. An incomplete entry
   * means the stream did not contain every requisition advertised by the STORED metadata for the
   * group — typically because some are no longer `UNFULFILLED` (e.g. FULFILLED elsewhere) — and
   * therefore cannot be rebuilt from this run's data alone. Operator visibility, no automatic fix.
   */
  private fun finalizePendingRecovery(pendingRecovery: Map<String, PendingRecovery>) {
    for ((groupId, pending) in pendingRecovery) {
      val level = if (pending.collected.isEmpty()) Level.SEVERE else Level.WARNING
      logger.log(
        level,
        "Recovery incomplete for groupId=$groupId: ${pending.collected.size}/" +
          "${pending.expected.size} requisitions available; blob will remain missing",
      )
      metrics.recoverySkippedIncomplete.add(1, dataProviderAttrs)
    }
  }

  /**
   * Validates a report's unregistered [requisitions] as a group.
   *
   * Returns the first [Requisition.Refusal] that should be applied to *every* requisition in the
   * report, or `null` if all are valid. Surfaces individual requisition-spec parse failures as well
   * as cross-requisition consistency failures (currently: mixed model lines).
   */
  private fun validateForReport(
    reportId: String,
    requisitions: List<Requisition>,
  ): Requisition.Refusal? {
    // MeasurementSpec is guaranteed parseable here: extractReportIdentifiers in the stream
    // producer already unpacked and discarded any requisition with an unparseable spec.
    for (requisition in requisitions) {
      try {
        requisitionValidator.validateRequisitionSpec(requisition)
      } catch (e: InvalidRequisitionException) {
        return e.refusal
      }
    }
    val measurementSpecs = requisitions.map { RequisitionSpecs.readMeasurementSpec(it) }
    val modelLine = measurementSpecs.first().modelLine
    if (measurementSpecs.any { it.modelLine != modelLine }) {
      return refusal {
        justification = Requisition.Refusal.Justification.UNFULFILLABLE
        message = "Report $reportId cannot contain multiple model lines"
      }
    }
    return null
  }

  /**
   * Refuses every requisition in [requisitions] to the Kingdom and persists corresponding `REFUSED`
   * [RequisitionMetadata] entries.
   *
   * Requisitions are chunked into groups of at most [maxRequisitionsPerGroup], each under its own
   * generated groupId, so each `BatchCreateRequisitionMetadata` stays within Spanner's
   * per-transaction mutation limit (see [batchCreateRequisitionMetadataForGroup]). Each batch is
   * atomic, so a crash cannot leave a partial set of metadata rows within a group. This path writes
   * no blob — it only persists REFUSED metadata and refuses each requisition to the Kingdom.
   */
  private suspend fun refuseUnregisteredAndPersist(
    requisitions: List<Requisition>,
    reportId: String,
    refusal: Requisition.Refusal,
  ) {
    metrics.reportRefusals.add(
      1,
      Attributes.builder()
        .put(ATTR_DATA_PROVIDER_KEY, dataProviderName)
        .put(ATTR_REPORT_ID_KEY, reportId)
        .put(ATTR_JUSTIFICATION_KEY, refusal.justification.name)
        .build(),
    )
    for (requisition in requisitions) {
      requisitionGrouper.refuseRequisitionToCmms(requisition, refusal)
    }
    // Chunked for the same Spanner-mutation-limit reason as the store path: a refused report can be
    // arbitrarily large, and each metadata batch must stay well under the per-transaction limit. No
    // bufferSplits here: the refuse path writes no blobs, so there is no fulfillment data to
    // fragment.
    for (chunk in requisitions.chunked(maxRequisitionsPerGroup)) {
      val groupId = UUID.randomUUID().toString()
      val createdMetadata =
        batchCreateRequisitionMetadataForGroup(
          chunk,
          groupId,
          reportId,
          blobUri(directStoragePathPrefix, groupId),
        )
      for (metadata in createdMetadata) {
        metadataThrottler.onReady { refuseRequisitionMetadata(metadata, refusal.message) }
      }
    }
  }

  /**
   * Writes [grouped] to [storageClient]. Increments storage-write or storage-fail counters and
   * rethrows on failure so the consumer can surface the error.
   */
  private suspend fun writeBlob(grouped: GroupedRequisitions, blobKey: String) {
    try {
      storageClient.writeBlob(blobKey, Any.pack(grouped).toByteString())
      metrics.storageWrites.add(1, dataProviderAttrs)
      logger.info(
        "Wrote grouped requisitions blob $blobKey for $dataProviderName " +
          "(groupId=${grouped.groupId}, requisitions=${grouped.requisitionsList.size})"
      )
    } catch (e: Exception) {
      metrics.storageFails.add(1, dataProviderAttrs)
      throw e
    }
  }

  private fun blobKey(storagePathPrefix: String, groupId: String): String =
    "$storagePathPrefix/$groupId"

  private suspend fun validateCutoverEventTemplateVersions(cutover: ModelLineCutover) {
    val visibleVersion = resolveEventTemplateVersion(cutover.externalModelLine)
    val replacementVersion = resolveEventTemplateVersion(cutover.replacementModelLine)
    require(replacementVersion == visibleVersion) {
      "Cutover model line ${cutover.replacementModelLine} resolves to version $replacementVersion, " +
        "but ${cutover.externalModelLine} resolves to version $visibleVersion"
    }
  }

  private suspend fun resolveEventTemplateVersion(modelLine: String): Int {
    val returnedLine =
      kingdomListThrottler.onReady {
        modelLinesStub.getModelLine(getModelLineRequest { name = modelLine })
      }
    return ModelLineEventTemplateVersions.resolve(returnedLine)
  }

  /** Selects and persists the impression source for a report. */
  private suspend fun resolveReportRouting(identifiers: ReportIdentifiers): ResolvedReportRouting {
    val cutover =
      modelLineCutovers.singleOrNull { it.externalModelLine == identifiers.externalModelLine }
    val selectedModelLine =
      if (cutover == null) {
        legacyModelLineMap[identifiers.externalModelLine] ?: identifiers.externalModelLine
      } else {
        val reportInterval =
          requireNotNull(identifiers.reportInterval) {
            "Report ${identifiers.reportName} is missing reporting_metadata.report_interval"
          }
        validateCutoverEventTemplateVersions(cutover)
        cutover.selectModelLine(reportInterval.startTime.toInstant())
      }
    val reportInterval = identifiers.reportInterval
    if (reportInterval == null) {
      return ResolvedReportRouting(
        selectedModelLine,
        null,
        false,
        identifiers.externalModelLine.takeIf { it != selectedModelLine },
      )
    }

    val response =
      metadataThrottler.onReady {
        requisitionMetadataStub.resolveReportRoutingDecision(
          resolveReportRoutingDecisionRequest {
            parent = dataProviderName
            candidate = reportRoutingDecision {
              report = identifiers.reportName
              this.reportInterval = reportInterval
              externalModelLine = identifiers.externalModelLine
              this.selectedModelLine = selectedModelLine
              if (cutover != null) {
                cutoverTime = cutover.cutoverInstant.toProtoTime()
                selectedKingdomModelLine =
                  if (selectedModelLine == cutover.historicalModelLine) {
                    cutover.externalModelLine
                  } else {
                    cutover.replacementModelLine
                  }
              }
            }
          }
        )
      }
    val persisted = response.reportRoutingDecision
    check(
      !response.created || !persisted.hasCutoverTime() || persisted.hasSelectedKingdomModelLine()
    ) {
      "New cutover route for ${identifiers.reportName} is missing its Kingdom model line"
    }
    if (persisted.selectedModelLine != selectedModelLine) {
      logger.warning(
        "Current routing configuration selects $selectedModelLine for ${identifiers.reportName}, " +
          "but the persisted decision selects ${persisted.selectedModelLine}"
      )
    }
    return ResolvedReportRouting(
      selectedModelLine = persisted.selectedModelLine,
      reportInterval = persisted.reportInterval,
      requireModelLineFinalization = persisted.hasCutoverTime(),
      selectedKingdomModelLine =
        when {
          persisted.hasSelectedKingdomModelLine() -> persisted.selectedKingdomModelLine
          // Before this field, a cutover's selected source was itself the Kingdom line.
          persisted.hasCutoverTime() -> persisted.selectedModelLine
          // A saved legacy alias still needs the external line after the legacy map is removed.
          persisted.selectedModelLine != persisted.externalModelLine -> persisted.externalModelLine
          else -> null
        },
    )
  }

  private fun extractReportIdentifiers(requisition: Requisition): ReportIdentifiers? {
    val measurementSpec: MeasurementSpec =
      try {
        RequisitionSpecs.readMeasurementSpec(requisition)
      } catch (e: Exception) {
        logger.log(Level.WARNING, "Unable to parse MeasurementSpec for ${requisition.name}", e)
        return null
      }
    val metadata = measurementSpec.reportingMetadata
    return if (metadata.report.isBlank()) {
      null
    } else {
      val reportInterval =
        metadata.reportInterval.takeIf {
          metadata.hasReportInterval() &&
            it.hasStartTime() &&
            it.hasEndTime() &&
            Timestamps.isValid(it.startTime) &&
            Timestamps.isValid(it.endTime) &&
            Timestamps.compare(it.startTime, it.endTime) < 0
        }
      ReportIdentifiers(
        metadata.report,
        metadata.basicReport,
        reportInterval,
        measurementSpec.modelLine,
      )
    }
  }

  /**
   * Lists all [RequisitionMetadata] for a report by paging through the Requisition Metadata
   * Service. Each page is gated by [metadataThrottler].
   */
  @OptIn(ExperimentalCoroutinesApi::class) // For `flattenConcat`.
  private suspend fun listRequisitionMetadataByReportId(
    reportId: String
  ): List<RequisitionMetadata> {
    val results = mutableListOf<RequisitionMetadata>()
    val flow =
      requisitionMetadataStub
        .listResources { pageToken: String ->
          val request = listRequisitionMetadataRequest {
            parent = dataProviderName
            filter = ListRequisitionMetadataRequestKt.filter { report = reportId }
            pageSize = metadataPageSize
            this.pageToken = pageToken
          }
          val response: ListRequisitionMetadataResponse =
            metadataThrottler.onReady { requisitionMetadataStub.listRequisitionMetadata(request) }
          ResourceList(response.requisitionMetadataList, response.nextPageToken)
        }
        .flattenConcat()
    flow.collect { results.add(it) }
    return results
  }

  /**
   * Builds the [RequisitionMetadata] for [requisition] under [groupId] for [reportId], with a blob
   * URI supplied by the caller. [reportId] is passed in rather than re-derived from the
   * requisition's [MeasurementSpec]: the producer already extracted and validated it once per
   * requisition (see [extractReportIdentifiers] in `produceWorkUnits`).
   */
  private fun buildRequisitionMetadata(
    requisition: Requisition,
    groupId: String,
    reportId: String,
    blobUri: String,
  ): RequisitionMetadata {
    return requisitionMetadata {
      cmmsRequisition = requisition.name
      this.blobUri = blobUri
      blobTypeUrl = GROUPED_REQUISITION_BLOB_TYPE_URL
      this.groupId = groupId
      cmmsCreateTime = requisition.updateTime
      report = reportId
    }
  }

  /**
   * Atomically creates `STORED` [RequisitionMetadata] entries for every [requisition] in
   * [requisitions] under the shared [groupId] for [reportId], in a single [Throttler]-gated
   * `BatchCreateRequisitionMetadata` call. Returns the list of created entries in the same order as
   * [requisitions].
   *
   * Wedge fix: the server backs this RPC with a single Spanner read-write transaction, so all
   * metadata rows commit together or none do. A crash between [writeBlob] and this call leaves the
   * benign zero-metadata orphan (recoverable by the next run); a crash mid-call aborts the
   * transaction, leaving zero metadata rows. Either way ResultsFulfiller never sees a blob whose
   * `requisitionsList` references a name with no corresponding metadata row.
   *
   * This issues one Spanner read-write transaction per call. Each requisition writes a
   * RequisitionMetadata row (~14 columns, 8 secondary indexes) plus a RequisitionMetadataActions
   * row recording the UNSPECIFIED -> STORED transition (~6 columns, 3 secondary indexes) in the
   * same transaction. Spanner counts a mutation per written cell and per index-entry cell, so the
   * cost is ~30 mutations/requisition (one entry per index) up to ~64 (every index cell), against
   * the ~80k per-transaction limit. Callers bound the batch to [DEFAULT_MAX_REQUISITIONS_PER_GROUP]
   * requisitions per group by splitting oversized reports across groups, so even under the
   * worst-case per-cell accounting a single batch stays under the limit and this call never has to
   * chunk internally.
   *
   * No-op when [requisitions] is empty.
   */
  private suspend fun batchCreateRequisitionMetadataForGroup(
    requisitions: List<Requisition>,
    groupId: String,
    reportId: String,
    blobUri: String,
  ): List<RequisitionMetadata> {
    if (requisitions.isEmpty()) return emptyList()
    val response =
      metadataThrottler.onReady {
        requisitionMetadataStub.batchCreateRequisitionMetadata(
          batchCreateRequisitionMetadataRequest {
            parent = dataProviderName
            requests +=
              requisitions.map { requisition ->
                createRequisitionMetadataRequest {
                  parent = dataProviderName
                  requisitionMetadata =
                    buildRequisitionMetadata(requisition, groupId, reportId, blobUri)
                  // Deterministic so a same-run retry of the same batch is server-side
                  // idempotent: matching requestId returns the existing row instead of
                  // ALREADY_EXISTS on (cmmsRequisition, groupId). The server requires
                  // request_id to parse as a UUID (RequisitionMetadataService.kt
                  // validateRequisitionMetadataRequest), so derive a UUID v3 from the
                  // (cmmsRequisition, groupId) pair via name-based hashing — stable per pair.
                  requestId =
                    UUID.nameUUIDFromBytes("${requisition.name}/$groupId".toByteArray()).toString()
                }
              }
          }
        )
      }
    return response.requisitionMetadataList
  }

  /**
   * Atomically creates `QUEUED` metadata for a directly dispatched group.
   *
   * This uses a distinct API operation so an older metadata-service replica returns `UNIMPLEMENTED`
   * without creating `STORED` rows that lack deterministic WorkItem ownership.
   */
  private suspend fun registerQueuedRequisitionMetadataForGroup(
    requisitions: List<Requisition>,
    groupId: String,
    reportId: String,
    blobUri: String,
  ): List<RequisitionMetadata> {
    if (requisitions.isEmpty()) return emptyList()
    val response =
      metadataThrottler.onReady {
        requisitionMetadataStub.registerQueuedRequisitionMetadata(
          registerQueuedRequisitionMetadataRequest {
            parent = dataProviderName
            workItem = workItemDispatcher.workItemName(groupId)
            requests +=
              requisitions.map { requisition ->
                createRequisitionMetadataRequest {
                  parent = dataProviderName
                  requisitionMetadata =
                    buildRequisitionMetadata(requisition, groupId, reportId, blobUri)
                  requestId =
                    UUID.nameUUIDFromBytes("${requisition.name}/$groupId".toByteArray()).toString()
                }
              }
          }
        )
      }
    return response.requisitionMetadataList
  }

  private suspend fun dispatchGroupOrLog(
    groupId: String,
    reportId: String,
    onReportFailure: () -> Unit,
    block: suspend () -> Unit,
  ) {
    try {
      block()
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      onReportFailure()
      metrics.reportFailures.add(
        1,
        Attributes.builder()
          .put(ATTR_DATA_PROVIDER_KEY, dataProviderName)
          .put(ATTR_REPORT_ID_KEY, reportId)
          .put(ATTR_ERROR_TYPE_KEY, errorTypeName(e))
          .build(),
      )
      logger.log(
        Level.SEVERE,
        "Failed to dispatch requisition group $groupId for report $reportId and $dataProviderName",
        e,
      )
    }
  }

  /**
   * Ensures that every row in [metadata] records the intended WorkItem, then dispatches the group.
   *
   * Recovery also accepts `STORED` direct-path rows created by an earlier rollout. A crash after
   * queued registration is recovered by the dispatcher's deterministic ID.
   */
  private suspend fun queueAndDispatchGroup(
    groupId: String,
    metadata: List<RequisitionMetadata>,
    blobUri: String,
  ) {
    val workItemName = workItemDispatcher.workItemName(groupId)

    // Validate the whole group before changing any row. Otherwise a conflicting later row could
    // leave earlier STORED rows QUEUED even though this invocation cannot dispatch the group.
    for (item in metadata) {
      when (item.state) {
        RequisitionMetadata.State.STORED -> Unit
        RequisitionMetadata.State.QUEUED ->
          check(item.workItem == workItemName) {
            "Requisition metadata ${item.name} is already queued for ${item.workItem}, " +
              "not $workItemName"
          }
        RequisitionMetadata.State.PROCESSING ->
          check(item.workItem == workItemName) {
            "Requisition metadata ${item.name} is being processed by ${item.workItem}, " +
              "not $workItemName"
          }
        else ->
          error("Requisition metadata ${item.name} is in non-dispatchable state ${item.state}")
      }
    }

    for (item in metadata) {
      if (item.state == RequisitionMetadata.State.STORED) {
        metadataThrottler.onReady {
          requisitionMetadataStub.queueRequisitionMetadata(
            queueRequisitionMetadataRequest {
              name = item.name
              etag = item.etag
              workItem = workItemName
            }
          )
        }
      }
    }
    workItemDispatcher.dispatch(groupId, blobUri)
  }

  private suspend fun <T> traceDispatchTransaction(
    requisitionNames: List<String>,
    reportName: String,
    basicReportName: String,
    groupId: String,
    block: suspend () -> T,
  ): T {
    val workItemName = workItemDispatcher.workItemName(groupId)
    return try {
      block().also {
        recordDispatchEvidence(
          requisitionNames,
          reportName,
          basicReportName,
          groupId,
          workItemName,
          "succeeded",
          null,
        )
      }
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      recordDispatchEvidence(
        requisitionNames,
        reportName,
        basicReportName,
        groupId,
        workItemName,
        "failed",
        e,
      )
      throw DispatchFailureAlreadyRecordedException(e)
    }
  }

  private class DispatchFailureAlreadyRecordedException(val original: Exception) :
    Exception(original)

  /** Emits one lifecycle span per Requisition after the dispatch transaction outcome is known. */
  private suspend fun recordDispatchEvidence(
    requisitionNames: List<String>,
    reportName: String,
    basicReportName: String,
    groupId: String?,
    workItemName: String?,
    outcome: String,
    error: Exception?,
  ) {
    for (requisitionName in requisitionNames) {
      traceSuspending(
        spanName = "edp_aggregator.requisition_fetcher.dispatch_requisition",
        attributes =
          Attributes.builder()
            .put(ReportTraceAttributes.REQUISITION_NAME, requisitionName)
            .put(ReportTraceAttributes.REPORT_NAME, reportName)
            .put(ReportTraceAttributes.LIFECYCLE_STAGE, "requisition_dispatch")
            .put(ReportTraceAttributes.OUTCOME, outcome)
            .also { builder ->
              if (basicReportName.isNotEmpty()) {
                builder.put(ReportTraceAttributes.BASIC_REPORT_NAME, basicReportName)
              }
              if (groupId != null) {
                builder.put(ReportTraceAttributes.GROUP_ID, groupId)
              }
              if (workItemName != null) {
                builder.put(ReportTraceAttributes.WORK_ITEM_NAME, workItemName)
              }
            }
            .build(),
      ) {
        if (error != null) {
          Span.current()
            .setStatus(StatusCode.ERROR, error.message ?: error::class.java.name)
            .setAttribute(ReportTraceAttributes.ERROR_TYPE, ReportTraceAttributes.errorType(error))
            .recordException(error)
          val errorCode = ReportTraceAttributes.errorCode(error)
          if (errorCode != null) {
            Span.current().setAttribute(ReportTraceAttributes.ERROR_CODE, errorCode)
          }
        }
      }
    }
  }

  private fun blobUri(storagePathPrefix: String, groupId: String): String =
    "$blobUriPrefix/$storagePathPrefix/$groupId"

  private fun RequisitionMetadata.State.isRecoverable(): Boolean {
    return this == RequisitionMetadata.State.STORED ||
      this == RequisitionMetadata.State.QUEUED ||
      this == RequisitionMetadata.State.PROCESSING
  }

  /** Returns one snapshot per Requisition, preferring the newest valid Kingdom update time. */
  private fun newestRequisitionSnapshots(requisitions: List<Requisition>): List<Requisition> {
    val snapshotsByName = linkedMapOf<String, Requisition>()
    for (candidate in requisitions) {
      val current = snapshotsByName[candidate.name]
      if (current == null || candidate.isNewerThan(current)) {
        snapshotsByName[candidate.name] = candidate
      }
    }
    return snapshotsByName.values.toList()
  }

  private fun Requisition.isNewerThan(other: Requisition): Boolean {
    val candidateTime = validUpdateInstant()
    val otherTime = other.validUpdateInstant()
    return when {
      candidateTime == null -> otherTime == null
      otherTime == null -> true
      else -> !candidateTime.isBefore(otherTime)
    }
  }

  private fun Requisition.validUpdateInstant(): Instant? {
    return if (hasUpdateTime() && Timestamps.isValid(updateTime)) updateTime.toInstant() else null
  }

  private fun RequisitionMetadata.State.isTerminal(): Boolean {
    return when (this) {
      RequisitionMetadata.State.FULFILLED,
      RequisitionMetadata.State.REFUSED,
      RequisitionMetadata.State.WITHDRAWN -> true
      RequisitionMetadata.State.STATE_UNSPECIFIED,
      RequisitionMetadata.State.STORED,
      RequisitionMetadata.State.QUEUED,
      RequisitionMetadata.State.PROCESSING,
      RequisitionMetadata.State.UNRECOGNIZED -> false
    }
  }

  private fun resolveGroupLocation(
    groupId: String,
    metadata: List<RequisitionMetadata>,
  ): GroupLocation {
    val blobUris = metadata.mapTo(mutableSetOf()) { it.blobUri }
    check(blobUris.size == 1) { "Requisition group $groupId has inconsistent blob URIs: $blobUris" }
    val recordedBlobUri = blobUris.single()
    val directBlobUri = blobUri(directStoragePathPrefix, groupId)
    check(recordedBlobUri == directBlobUri) {
      "Requisition group $groupId has blob URI $recordedBlobUri outside the configured " +
        "direct-dispatch namespace"
    }
    val storageUriPrefix = "$blobUriPrefix/"
    check(recordedBlobUri.startsWith(storageUriPrefix)) {
      "Requisition group $groupId has blob URI $recordedBlobUri outside storage $blobUriPrefix"
    }
    return GroupLocation(
      blobUri = recordedBlobUri,
      blobKey = recordedBlobUri.removePrefix(storageUriPrefix),
    )
  }

  /**
   * Marks [metadata] as `REFUSED` with the given [message] via the Requisition Metadata Service.
   */
  private suspend fun refuseRequisitionMetadata(metadata: RequisitionMetadata, message: String) {
    val request = refuseRequisitionMetadataRequest {
      name = metadata.name
      etag = metadata.etag
      refusalMessage = message
    }
    requisitionMetadataStub.refuseRequisitionMetadata(request)
  }

  /** Reconciles an authoritative terminal Kingdom state despite concurrent metadata transitions. */
  private suspend fun reconcileTerminalMetadata(
    metadata: RequisitionMetadata,
    kingdomState: Requisition.State,
    refusalMessage: String,
  ): RequisitionMetadata {
    val metadataState =
      when (kingdomState) {
        Requisition.State.FULFILLED -> RequisitionMetadata.State.FULFILLED
        Requisition.State.REFUSED -> RequisitionMetadata.State.REFUSED
        Requisition.State.WITHDRAWN -> RequisitionMetadata.State.WITHDRAWN
        Requisition.State.STATE_UNSPECIFIED,
        Requisition.State.UNFULFILLED,
        Requisition.State.UNRECOGNIZED ->
          error("Kingdom Requisition is not terminal: $kingdomState")
      }
    var current = metadata
    repeat(MAX_METADATA_RECONCILIATION_ATTEMPTS) {
      if (current.state == metadataState) return current
      try {
        metadataThrottler.onReady {
          when (kingdomState) {
            Requisition.State.FULFILLED ->
              requisitionMetadataStub.fulfillRequisitionMetadata(
                fulfillRequisitionMetadataRequest {
                  name = current.name
                  etag = current.etag
                }
              )
            Requisition.State.REFUSED -> refuseRequisitionMetadata(current, refusalMessage)
            Requisition.State.WITHDRAWN ->
              requisitionMetadataStub.markWithdrawnRequisitionMetadata(
                markWithdrawnRequisitionMetadataRequest {
                  name = current.name
                  etag = current.etag
                }
              )
            Requisition.State.STATE_UNSPECIFIED,
            Requisition.State.UNFULFILLED,
            Requisition.State.UNRECOGNIZED -> error("Kingdom Requisition became non-terminal")
          }
        }
        return current.copy {
          state = metadataState
          if (metadataState == RequisitionMetadata.State.REFUSED) {
            this.refusalMessage = refusalMessage
          }
        }
      } catch (e: StatusException) {
        if (
          e.status.code != Status.Code.FAILED_PRECONDITION && e.status.code != Status.Code.ABORTED
        ) {
          throw e
        }
        // FAILED_PRECONDITION is the public API's etag-mismatch status. ABORTED is retained for
        // compatibility with internal implementations.
        current =
          metadataThrottler.onReady {
            requisitionMetadataStub.getRequisitionMetadata(
              getRequisitionMetadataRequest { name = current.name }
            )
          }
      }
    }
    if (current.state == metadataState) return current
    error("Requisition metadata ${current.name} changed during stale-refusal reconciliation")
  }

  private val dataProviderAttrs: Attributes =
    Attributes.of(ATTR_DATA_PROVIDER_KEY, dataProviderName)

  companion object {
    private const val GRPC_MESSAGE_SIZE_ERROR_PREFIX = "gRPC message exceeds maximum size "
    private const val GRPC_DECOMPRESSED_MESSAGE_SIZE_ERROR_PREFIX =
      "Decompressed gRPC message exceeds maximum size "

    private val logger: Logger = Logger.getLogger(RequisitionFetcher::class.java.name)
    private val ATTR_DATA_PROVIDER_KEY = AttributeKey.stringKey("edpa.data_provider_name")
    private val ATTR_REQUISITION_COUNT_KEY =
      AttributeKey.longKey("edpa.requisition_fetcher.requisition_count")
    private val ATTR_REPORT_ID_KEY = AttributeKey.stringKey("edpa.report_id")
    private val ATTR_ERROR_TYPE_KEY = AttributeKey.stringKey("edpa.requisition_fetcher.error_type")
    private val ATTR_JUSTIFICATION_KEY =
      AttributeKey.stringKey("edpa.requisition_fetcher.justification")

    private fun errorTypeName(e: Throwable): String =
      e::class.simpleName ?: e::class.java.simpleName ?: e::class.java.name

    private const val SPAN_FETCH_REQUISITIONS = "edpa.requisition_fetcher.requisition_fetch"
    private const val SPAN_PROCESS_REPORT = "edpa.requisition_fetcher.process_report"
    private const val EVENT_FETCH_COMPLETED = "requisition_fetch_completed"

    private val GROUPED_REQUISITION_BLOB_TYPE_URL =
      ProtoReflection.getTypeUrl(GroupedRequisitions.getDescriptor())

    const val DEFAULT_METADATA_PAGE_SIZE: Int = 100
    private const val MAX_METADATA_RECONCILIATION_ATTEMPTS = 3
    const val DEFAULT_MAX_TOTAL_BUFFERED_BYTES: Long = 256L * 1024L * 1024L
    // Caps requisitions per metadata batch to bound the Spanner mutation count. Each
    // requisition writes a RequisitionMetadata row (~14 columns, 8 indexes) and a
    // RequisitionMetadataActions row (~6 columns, 3 indexes) in one transaction — ~30
    // mutations/requisition counting one entry per index, up to ~64 counting every index
    // cell. At 1000 that is ~30k-64k mutations, under the ~80k per-transaction limit even in
    // the worst case. In practice a report has fewer requisitions than this, so it is a
    // safety cap rather than a routine split.
    const val DEFAULT_MAX_REQUISITIONS_PER_GROUP: Int = 1000
    val DEFAULT_FLUSH_INTERVAL: Duration = Duration.ofMinutes(5)
    val DEFAULT_REQUISITION_REFUSAL_DURATION: Duration = Duration.ofHours(48)
    const val DEFAULT_CHANNEL_CAPACITY: Int = 4
    const val MIN_LIST_REQUISITIONS_PAGE_SIZE: Int = 1
    private const val KINGDOM_LIST_REQUISITIONS_DEFAULT_PAGE_SIZE: Int = 10
  }
}
