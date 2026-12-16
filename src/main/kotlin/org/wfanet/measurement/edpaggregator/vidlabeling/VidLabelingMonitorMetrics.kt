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

package org.wfanet.measurement.edpaggregator.vidlabeling

import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.metrics.LongGauge
import io.opentelemetry.api.metrics.Meter
import java.time.Instant
import org.wfanet.measurement.common.Instrumentation

/**
 * Encapsulates the OpenTelemetry instruments used by [VidLabelingMonitor].
 *
 * Mirrors the `DataAvailabilityMonitorMetrics` pattern. Defines the instruments for all monitor
 * responsibilities: dispatch sequencing, failure/staleness monitoring, phase-transition recovery,
 * and data-quality checks.
 *
 * @param meter the OpenTelemetry [Meter] used to create instruments.
 */
class VidLabelingMonitorMetrics(meter: Meter = Instrumentation.meter) {
  /**
   * Current number of uploads in `CREATED` held back because another upload for the same
   * `(DataProvider, ModelLine)` is still in flight. Keyed by [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): this is the backlog observed on a run, not an event, so it must
   * reflect the current value (set each run, including `0`) rather than accumulate across runs.
   */
  val uploadsQueuedGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.uploads_queued")
      .setDescription("Uploads waiting to be dispatched behind an in-progress upload")
      .setUnit("{upload}")
      .ofLongs()
      .build()

  /**
   * Number of uploads dispatched (activated) over time. Keyed by [DATA_PROVIDER_ATTR]. A counter
   * because each dispatch is a discrete event whose cumulative total is meaningful.
   */
  val uploadsDispatchedCounter: LongCounter =
    meter
      .counterBuilder("edpa.vid_labeling_monitor.uploads_dispatched")
      .setDescription("Uploads dispatched (WorkItems/PoolAssignmentJobs created) this run")
      .setUnit("{upload}")
      .build()

  /**
   * Current number of uploads in a non-terminal state past the staleness SLA. Keyed by
   * [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state observation of how many uploads are stuck right now,
   * set each run (including `0`) so recovery reads as `0` rather than a counter that grows forever.
   */
  val uploadsStuckGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.uploads_stuck")
      .setDescription("Uploads in a non-terminal state beyond the configured SLA")
      .setUnit("{upload}")
      .ofLongs()
      .build()

  /**
   * Current number of uploads with a model line in `FAILED` beyond the failure threshold. Keyed by
   * [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state observation set each run (including `0`), so a
   * recovered DataProvider reads as `0` instead of a counter that never decreases.
   */
  val failedUploadsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.failed_uploads")
      .setDescription("Uploads with a model line in FAILED beyond the failure threshold")
      .setUnit("{upload}")
      .ofLongs()
      .build()

  /**
   * Whether dispatch failed for a `DataProvider` on the most recent run: `1` when
   * [VidLabelingMonitor.run] caught an exception from the dispatch sequencer, `0` otherwise. Keyed
   * by [DATA_PROVIDER_ATTR]. A gauge (not a counter) so a stuck EDP reads as a steady `1` rather
   * than relying on per-tick `SEVERE` logs, and recovery reads as `0` on the next run.
   */
  val dispatchErrorsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.dispatch_errors")
      .setDescription("Whether dispatch failed for a DataProvider on the most recent run")
      .ofLongs()
      .build()

  /**
   * Current number of `(model line, event date)` pairs under a COMPLETED model line that are
   * missing their labeled `done` blob this scan. Keyed by [DATA_PROVIDER_ATTR].
   *
   * Driven off `RawImpressionUploadFile.event_date` reconciled against the labeled `done` blobs:
   * the labeler writes `model-line/<id>/<date>/done` for the input event date whether or not any
   * impression survived filtering, so a legitimately all-dropped date still reads as `0` (no false
   * positive) while a genuinely unfinalized (model line, date) is flagged.
   *
   * A gauge (not a counter): a steady-state data-quality observation, set each run (including `0`)
   * so a recovered DataProvider reads back to `0` rather than a counter that grows forever.
   */
  val missingLabeledOutputsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.missing_labeled_outputs")
      .setDescription(
        "(model line, event date) pairs under a COMPLETED model line missing their labeled done blob"
      )
      .setUnit("{date}")
      .ofLongs()
      .build()

  /**
   * Current number of raw impression files whose Cloud Storage create time is after the date
   * folder's `done` blob create time this scan (the EDP wrote `done` before all files were in
   * place). Keyed by [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state data-quality observation, set each run (including `0`).
   */
  val lateArrivingFilesGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.late_arriving_files")
      .setDescription("Files uploaded after the owning raw-upload done blob was written")
      .setUnit("{file}")
      .ofLongs()
      .build()

  /**
   * Current number of raw impression files registered in metadata whose blob is absent from storage
   * this scan (data loss -- e.g. retention deleted the file, or a folder was renamed). Keyed by
   * [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state data-quality observation, set each run (including `0`).
   */
  val missingRawFilesGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.missing_raw_files")
      .setDescription("Files registered in metadata whose blob is absent from storage")
      .setUnit("{file}")
      .ofLongs()
      .build()

  /**
   * Current number of raw-upload directories that exist but have no `done` blob this scan (a
   * partial or incomplete upload). Keyed by [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state data-quality observation, set each run (including `0`).
   */
  val missingDoneBlobsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.missing_done_blobs")
      .setDescription("Raw-upload directories that exist but have no done blob")
      .setUnit("{directory}")
      .ofLongs()
      .build()

  /**
   * Current number of raw-upload directories whose `done` blob exists but that contain no data
   * files this scan. Keyed by [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state data-quality observation, set each run (including `0`).
   */
  val zeroImpressionDatesGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.zero_impression_dates")
      .setDescription("Raw-upload directories whose done blob exists but contain no data files")
      .setUnit("{directory}")
      .ofLongs()
      .build()

  /** Current number of done-object generations with raw data but no matching upload row. */
  val unregisteredDoneBlobsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.unregistered_done_blobs")
      .setDescription("Done-object generations with raw data but no matching upload registration")
      .setUnit("{directory}")
      .ofLongs()
      .build()

  /** Current number of parent/child done-marker pairs that claim common raw data. */
  val ambiguousDoneMarkerLayoutsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.ambiguous_done_marker_layouts")
      .setDescription("Parent/child done-marker pairs that claim common raw data")
      .setUnit("{layout}")
      .ofLongs()
      .build()

  /** Whether the current crawl found an upload hygiene issue, keyed by provider. */
  val uploadHygieneIssuesGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.upload_hygiene_issues")
      .setDescription("1 if the completed crawl found an upload hygiene issue, else 0")
      .setUnit("1")
      .ofLongs()
      .build()

  /** Wall-clock time of the crawl result, independent of exporter flushes. */
  val uploadHygieneCheckTimeGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.upload_hygiene_check_time")
      .setDescription("Unix time of the latest upload hygiene crawl result")
      .setUnit("ms")
      .ofLongs()
      .build()

  /**
   * `1` when the data-quality crawl threw this run and the gauges above hold stale values from a
   * previous run; `0` when the crawl completed and those gauges are fresh. Keyed by
   * [DATA_PROVIDER_ATTR].
   *
   * A gauge (not a counter): a steady-state observation set each run (including `0`), so it
   * self-clears once a crawl succeeds. Alert on `> 0`: the data-quality gauges are not trustworthy.
   */
  val dataQualityCheckFailedGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.data_quality_check_failed")
      .setDescription("1 if the data-quality crawl failed and its gauges are stale, else 0")
      .setUnit("{status}")
      .ofLongs()
      .build()

  /**
   * Number of stuck phase transitions re-triggered by the Monitor over time. Keyed by
   * [DATA_PROVIDER_ATTR]. A counter because each recovery is a discrete event whose cumulative
   * total is meaningful.
   */
  val phaseTransitionsRecoveredCounter: LongCounter =
    meter
      .counterBuilder("edpa.vid_labeling_monitor.phase_transitions_recovered")
      .setDescription("Stuck phase transitions re-triggered by the Monitor")
      .setUnit("{transition}")
      .build()

  /**
   * Current number of `(upload, model line)` stuck transitions whose bounded Monitor recovery is
   * exhausted this scan: the maximum number of recovery WorkItems were published and the transition
   * still has not advanced, so the Monitor has stopped retrying and a human must intervene. Keyed
   * by [DATA_PROVIDER_ATTR]. This gauge is the page signal.
   *
   * A gauge (not a counter): a steady-state observation, set each run (including `0`).
   */
  val recoveryExhaustedGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.recovery_exhausted")
      .setDescription("Stuck transitions whose bounded Monitor recovery is exhausted")
      .setUnit("{transition}")
      .ofLongs()
      .build()

  /**
   * Current number of `(upload, model line)` stuck transitions that cannot be recovered this scan
   * because the original WorkItem to clone is gone (e.g. retention-deleted). The Monitor stops
   * retrying these and a human must intervene. Keyed by [DATA_PROVIDER_ATTR]. This gauge is a page
   * signal.
   *
   * A gauge (not a counter): a steady-state observation, set each run (including `0`).
   */
  val recoveryUnrecoverableGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.recovery_unrecoverable")
      .setDescription("Stuck transitions unrecoverable because the original WorkItem is gone")
      .setUnit("{transition}")
      .ofLongs()
      .build()

  /**
   * Count of Monitor recovery sub-steps that failed with a transient error, keyed by
   * [DATA_PROVIDER_ATTR] and [RECOVERY_STEP_ATTR] (`get_original` = fetching the WorkItem to clone,
   * `publish` = creating the recovery WorkItem). A gone original WorkItem (NOT_FOUND) is reported
   * as unrecoverable via [recoveryUnrecoverableGauge], not here. Diagnostics for why a recovery
   * attempt did not produce a new WorkItem this tick; independent of the recovery outcome.
   */
  val recoveryStepFailuresCounter: LongCounter =
    meter
      .counterBuilder("edpa.vid_labeling_monitor.recovery_step_failures")
      .setDescription("Monitor recovery sub-steps that failed with a transient error")
      .setUnit("{failure}")
      .build()

  /** Oldest finalized labeled date still awaiting publication; retries do not reset its age. */
  val pendingAvailabilityAgeGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.pending_availability_age")
      .setDescription("Age of the oldest pending labeled done object")
      .setUnit("s")
      .ofLongs()
      .build()

  /** Largest number of failed execution generations among currently pending availability tasks. */
  val failedAvailabilityExecutionsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.failed_availability_executions")
      .setDescription("Failed executions of pending availability WorkItems")
      .setUnit("1")
      .ofLongs()
      .build()

  /** Pending availability tasks observed terminally failed before recovery attempts. */
  val terminalAvailabilityFailuresGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.terminal_availability_failures")
      .setDescription("Terminal availability WorkItem failures observed this scan")
      .setUnit("1")
      .ofLongs()
      .build()

  /** Publication silence while work is pending; zero when this provider is idle. */
  val availabilityPublicationAgeGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.availability_publication_age")
      .setDescription("Time since actual Kingdom publication while availability is pending")
      .setUnit("s")
      .ofLongs()
      .build()

  /** Whether this provider's pending availability could not be fully inspected. */
  val availabilityMonitoringErrorsGauge: LongGauge =
    meter
      .gaugeBuilder("edpa.vid_labeling_monitor.availability_monitoring_errors")
      .setDescription("1 when availability monitoring is incomplete, else 0")
      .setUnit("1")
      .ofLongs()
      .build()

  companion object {
    /** Attribute key for the `DataProvider` resource name. */
    val DATA_PROVIDER_ATTR: AttributeKey<String> =
      AttributeKey.stringKey("edpa.vid_labeling_monitor.data_provider")

    /** Attribute key for the Monitor recovery sub-step (`get_original`, `publish`). */
    val RECOVERY_STEP_ATTR: AttributeKey<String> =
      AttributeKey.stringKey("edpa.vid_labeling_monitor.recovery_step")
  }
}

/** Execution signals for the independent scheduled VID tasks. */
class VidLabelingScheduledRunMetrics(
  meter: Meter = Instrumentation.meter,
  private val clock: () -> Instant = Instant::now,
) {
  enum class Task {
    DISPATCH,
    HEALTH,
    HEALING,
  }

  private val runs =
    meter
      .counterBuilder("edpa.vid_labeling.scheduled_runs")
      .setDescription("Scheduled VID labeling executions by task and result")
      .build()
  private val lastSuccess =
    meter
      .gaugeBuilder("edpa.vid_labeling.scheduled_last_success")
      .setDescription("Unix time of the latest successful scheduled VID labeling execution")
      .setUnit("s")
      .ofLongs()
      .build()

  fun record(task: Task, provider: String?, success: Boolean) {
    val attrs =
      Attributes.builder()
        .put(AttributeKey.stringKey("task"), task.name.lowercase())
        .apply {
          if (!provider.isNullOrBlank()) put(AttributeKey.stringKey("data_provider_name"), provider)
        }
        .build()
    runs.add(
      1,
      attrs
        .toBuilder()
        .put(AttributeKey.stringKey("result"), if (success) "success" else "error")
        .build(),
    )
    if (success) {
      // The registered gauge requires a provider label. Global healing has no provider.
      val gaugeAttrs =
        if (provider.isNullOrBlank()) {
          attrs.toBuilder().put(AttributeKey.stringKey("data_provider_name"), "").build()
        } else {
          attrs
        }
      lastSuccess.set(clock().epochSecond, gaugeAttrs)
    }
  }
}
