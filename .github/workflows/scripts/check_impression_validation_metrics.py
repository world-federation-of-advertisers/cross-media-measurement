#!/usr/bin/env python3
# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check the impression validation outcomes a deployed Results Fulfiller exported.

A succeeded report does not show that impression validation compared counts: the
Results Fulfiller fulfills a requisition whose query the publisher skipped or whose
request failed. When the test supplies its requisitions, their outcome logs establish
the verdicts and whether PASS was an exact match. Cloud Monitoring confirms the
expected exports. The skip-only test also rejects unexpected telemetry in its
DataProvider's test window, apart from the requisitions of a test running alongside it,
whose outcome logs it ignores and whose Monitoring points it cannot tell apart.
"""

import argparse
from collections import Counter
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

METRIC_PREFIX = "workload.googleapis.com/edp_validation."
# The Google Cloud exporter replaces the dots in attribute keys with underscores.
DATA_PROVIDER_LABEL = "edp_validation_data_provider"
RESULT_LABEL = "edp_validation_result"
VERDICT_LABEL = "edp_validation_verdict"
SKIP_REASON_LABEL = "edp_validation_skip_reason"
ERROR_TYPE_LABEL = "edp_validation_error_type"
OUTCOME_MARKER = "EDPA_IMPRESSION_VALIDATION_OUTCOME "
OUTCOME_LOG_BUCKET = "impression-validation-outcomes"
METRIC_LABELS = {
    "report_results": RESULT_LABEL,
    "queries_total": VERDICT_LABEL,
    "deviation_fraction": VERDICT_LABEL,
    "skipped_queries": SKIP_REASON_LABEL,
    "cf_errors": ERROR_TYPE_LABEL,
}
BASELINE_LOOKBACK_SECONDS = 900
# Allow at least one export period before checking the outcome metrics.
MIN_WINDOW_SECONDS = 60
# Retried responses: quota and transient server errors.
RETRIED_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class MetricExport(NamedTuple):
    label: str
    worker: str | None
    epoch: tuple[str, str]
    end: tuple[str, str]
    count: int | None
    total: int
    mean: float | str | None
    baseline: tuple[tuple[str, str], int] | None


class Monitoring:
    """Reads changes to cumulative Cloud Monitoring series during the test."""

    def __init__(self, project, *, attempts=4, retry_delay=10, sleep=time.sleep):
        self.project = project
        self.baseline = {}
        self.attempts = attempts
        self.retry_delay = retry_delay
        self.sleep = sleep
        self.token = subprocess.check_output(
            ["gcloud", "auth", "print-access-token", "--quiet"], text=True, timeout=60
        ).strip()
        if not self.token:
            raise ValueError("No access token from the deployment identity")

    def counts(self, metric, group_by, start, end, data_provider=None, *, exports=None):
        """Returns the increase of `metric` from `start` to `end` by `group_by` label.

        `start` and `end` are whole epoch seconds at least a minute apart. A distribution
        metric counts its observations.
        """
        counts = {}
        for sample in self._changes(
            metric, group_by, start, end, data_provider, check_deviation=False
        ):
            if exports is not None:
                exports.setdefault(metric, []).append(sample)
            if sample.count:
                counts[sample.label] = counts.get(sample.label, 0) + sample.count
        return counts

    def deviation_summary(self, start, end, data_provider, *, exports=None):
        """Returns observation counts and nonzero diagnostics from the same histogram read."""
        counts = {}
        nonzero = {}
        for sample in self._changes("deviation_fraction", VERDICT_LABEL, start, end, data_provider):
            if exports is not None:
                exports.setdefault("deviation_fraction", []).append(sample)
            if not sample.count:
                continue
            counts[sample.label] = counts.get(sample.label, 0) + sample.count
            if sample.mean is not None:
                nonzero.setdefault(sample.label, []).append(sample.mean)
        return counts, nonzero

    def capture_baseline(self, data_provider, start):
        """Reads a bounded pre-test snapshot once, before the reports are created."""
        return {
            metric: {
                series_key(series): {"end": at, "value": baseline_value(value)}
                for series, (at, value, _) in self._latest_snapshots(
                    self._filter(metric, data_provider if metric != "report_results" else None),
                    rfc3339(start - BASELINE_LOOKBACK_SECONDS),
                    rfc3339(start),
                ).items()
            }
            for metric in METRIC_LABELS
        }

    @staticmethod
    def _filter(metric, data_provider):
        metric_filter = f'metric.type="{METRIC_PREFIX}{metric}"'
        if data_provider is not None:
            metric_filter += f" AND metric.labels.{DATA_PROVIDER_LABEL}={json.dumps(data_provider)}"
        return metric_filter

    def _changes(
        self, metric, group_by, start, end, data_provider=None, *, check_deviation=True
    ):
        """Yields proven deltas or an unknown count for positive, unanchored readings."""
        if end - start < MIN_WINDOW_SECONDS:
            raise ValueError("The window must be at least 60 seconds")
        start = rfc3339(start)
        latest = self._latest_snapshots(self._filter(metric, data_provider), start, rfc3339(end))
        first = timestamp_key(start)
        baseline = self.baseline.get(metric, {})
        for series, (at, value, labels) in latest.items():
            label = labels.get(group_by, "")
            instance = dict(series[2]).get("instance_id")
            snapshot = baseline.get(series_key(series))
            epoch = timestamp_key(series[-1])
            total = point_count(value)
            paired = metric in {"queries_total", "deviation_fraction"}
            if snapshot is None and epoch < first:
                # A pre-existing worker can first export either old or new observations.
                # Do not infer a delta. An export after the verdict can corroborate the
                # event, and an all-zero cumulative histogram also proves exact zero.
                if total > 0 or paired:
                    distribution = value.get("distributionValue")
                    has_positive = (
                        check_deviation
                        and distribution
                        and total > 0
                        and zero_count(distribution) != total
                    )
                    evidence = "positive cumulative observation" if has_positive else None
                    yield MetricExport(label, instance, epoch, at, None, total, evidence, None)
                continue
            previous = snapshot["value"] if snapshot else {}
            previous_end = tuple(snapshot["end"]) if snapshot else epoch
            previous_count = point_count(previous)
            count = total - previous_count
            if count < 0:
                raise RuntimeError(f"Cumulative metric {metric} decreased within one series")
            if count > 0 or paired:
                yield MetricExport(
                    label,
                    instance,
                    epoch,
                    at,
                    count,
                    total,
                    added_nonzero_mean(value, previous, count) if count and check_deviation else None,
                    (previous_end, previous_count),
                )

    def _latest_snapshots(self, metric_filter, start, end):
        """Keeps the newest point per metric, resource, and cumulative start time."""
        params = {
            "filter": metric_filter,
            "interval.startTime": start,
            "interval.endTime": end,
        }
        snapshots = {}
        first = timestamp_key(start)
        last = timestamp_key(end)
        while True:
            response = self.list_time_series(params)
            if response is None:
                return snapshots
            if response.get("executionErrors") or response.get("unreachable"):
                # Missing parts of a pre-test response must not become zero baselines.
                raise RuntimeError("Cloud Monitoring returned partial time series results")
            for series in response.get("timeSeries", []):
                labels = series["metric"].get("labels", {})
                resource = series["resource"]
                identity = (
                    tuple(sorted(labels.items())),
                    resource["type"],
                    tuple(sorted(resource.get("labels", {}).items())),
                )
                for point in series["points"]:
                    interval = point["interval"]
                    time_key = timestamp_key(interval["endTime"])
                    if not first < time_key <= last:
                        continue
                    key = (*identity, interval["startTime"])
                    if key not in snapshots or snapshots[key][0] < time_key:
                        snapshots[key] = (time_key, point["value"], labels)
            page_token = response.get("nextPageToken")
            if not page_token:
                return snapshots
            params["pageToken"] = page_token

    def list_time_series(self, params):
        """Returns one page of time series, or None while the metric is not yet registered."""
        request = Request(
            f"https://monitoring.googleapis.com/v3/projects/{quote(self.project, safe='')}"
            f"/timeSeries?{urlencode(params)}",
            headers={"Authorization": f"Bearer {self.token}"},
        )
        return self._request(request, allow_missing_metric=True)

    def _list_outcome_entries(self, start, end, page_size, page_token=None):
        view = (
            f"projects/{self.project}/locations/global/buckets/{OUTCOME_LOG_BUCKET}"
            "/views/impression-validation-test"
        )
        params = {
            "resourceNames": [view],
            "filter": f'timestamp >= "{start}" AND timestamp <= "{end}" '
            f"AND textPayload:{json.dumps(OUTCOME_MARKER.rstrip())}",
            "pageSize": page_size,
        }
        if page_token:
            params["pageToken"] = page_token
        request = Request(
            "https://logging.googleapis.com/v2/entries:list",
            data=json.dumps(params).encode(),
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json",
            },
        )
        return self._request(request)

    def verify_outcome_view(self, start):
        """Probes the deployed log view before starting tests that require telemetry."""
        try:
            self._list_outcome_entries(rfc3339(start - 1), rfc3339(start), 1)
        except RuntimeError as exc:
            raise RuntimeError(
                f"Cannot read the Results Fulfiller outcome log view. Apply CMMS Terraform "
                f"and roll out Results Fulfiller before running impression validation: {exc}"
            ) from exc

    def outcome_events(self, data_provider, start, end):
        """Reads actual Results Fulfiller outcomes from the workflow's restricted log view."""
        start, end = rfc3339(start), rfc3339(end)
        page_token = None
        while True:
            page = self._list_outcome_entries(start, end, 200, page_token)
            for entry in page.get("entries", []):
                if (
                    not timestamp_key(start)
                    <= timestamp_key(entry["timestamp"])
                    <= timestamp_key(end)
                ):
                    continue
                _, marker, payload = entry.get("textPayload", "").partition(OUTCOME_MARKER)
                if marker:
                    event = json.loads(payload.splitlines()[0])
                    if event.get("data_provider") == data_provider:
                        instance = entry["resource"]["labels"]["instance_id"]
                        yield event, instance, timestamp_key(entry["timestamp"])
            page_token = page.get("nextPageToken")
            if not page_token:
                return

    def _request(self, request, *, allow_missing_metric=False):
        for attempt in range(1, self.attempts + 1):
            try:
                with urlopen(request, timeout=60) as response:
                    return json.load(response)
            except HTTPError as error:
                message = error_message(error)
                # A metric with no point yet returns NOT_FOUND until Cloud Monitoring registers it.
                if (
                    allow_missing_metric
                    and error.code == 404
                    and message.startswith("Cannot find metric(s)")
                ):
                    return None
                if error.code not in RETRIED_STATUS_CODES or attempt == self.attempts:
                    raise RuntimeError(
                        f"Cloud telemetry returned HTTP {error.code}: {message}"
                    ) from error
            self.sleep(self.retry_delay * attempt)


def error_message(error):
    """Returns the message of a Google API error, which may not have a JSON body."""
    body = error.read().decode(errors="replace")
    try:
        return json.loads(body).get("error", {}).get("message", "")
    except (ValueError, AttributeError):
        return body.strip()


def rfc3339(epoch_seconds):
    return datetime.fromtimestamp(epoch_seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def timestamp_key(value):
    """Orders UTC RFC 3339 timestamps, including the API's optional fractional seconds."""
    seconds, _, fraction = value.removesuffix("Z").partition(".")
    return seconds, fraction.ljust(9, "0")


def series_key(series):
    return json.dumps(series, separators=(",", ":"))


def baseline_value(value):
    """Keeps the cumulative fields used for subtraction, without exporting exemplars."""
    if "distributionValue" in value:
        distribution = value["distributionValue"]
        return {
            "distributionValue": {
                key: distribution[key]
                for key in ("count", "mean", "bucketCounts", "bucketOptions")
                if key in distribution
            }
        }
    return value


def added_nonzero_mean(value, previous, count):
    """Detects positive deviation from bucket counts; reconstructs its mean for display."""
    if "distributionValue" not in value:
        return None
    current = value["distributionValue"]
    baseline = previous.get("distributionValue", {})
    # Deviations are absolute. The OpenTelemetry export puts exact zero in its
    # first bucket (bound 0), and positive observations in the later buckets.
    zeroes = zero_count(current) - zero_count(baseline)
    if not 0 <= zeroes <= count:
        raise RuntimeError("Inconsistent cumulative deviation histogram")
    if zeroes == count:
        return None

    current_sum = int(current["count"]) * current.get("mean", 0)
    baseline_sum = int(baseline.get("count", 0)) * baseline.get("mean", 0)
    mean = (current_sum - baseline_sum) / count
    # A real positive observation need not change the rounded cumulative mean.
    return mean if mean > 0 else "positive observation; mean unavailable"


def zero_count(distribution):
    if not distribution:
        return 0
    bounds = distribution.get("bucketOptions", {}).get("explicitBuckets", {}).get("bounds", [])
    counts = distribution.get("bucketCounts", [])
    if not bounds or bounds[0] != 0 or not counts:
        raise RuntimeError("Deviation histogram does not have the expected zero bucket")
    return int(counts[0])


def point_count(value):
    if "distributionValue" in value:
        return int(value["distributionValue"].get("count", 0))
    if "int64Value" in value:
        return int(value["int64Value"])
    return round(value.get("doubleValue", 0))


def collect(monitoring, data_provider, start, end, *, exports=None, export_only=False):
    """Returns proven metric changes, optionally retaining the associated export times."""
    # report_results has no DataProvider label. Only Meta has validation configured.
    report_results = monitoring.counts("report_results", RESULT_LABEL, start, end, exports=exports)
    queries_total = monitoring.counts(
        "queries_total", VERDICT_LABEL, start, end, data_provider, exports=exports
    )
    if export_only:
        # This histogram is shared. Its count confirms export; its values cannot
        # be attributed to any one requisition.
        deviation_counts = monitoring.counts(
            "deviation_fraction", VERDICT_LABEL, start, end, data_provider, exports=exports
        )
        nonzero_deviation = {}
        cf_errors = {}
    else:
        deviation_counts, nonzero_deviation = monitoring.deviation_summary(
            start, end, data_provider, exports=exports
        )
        cf_errors = monitoring.counts(
            "cf_errors", ERROR_TYPE_LABEL, start, end, data_provider, exports=exports
        )
    return {
        "report_results": report_results,
        "queries_total": queries_total,
        "deviation_fraction": deviation_counts,
        "skipped_queries": monitoring.counts(
            "skipped_queries", SKIP_REASON_LABEL, start, end, data_provider, exports=exports
        ),
        "cf_errors": cf_errors,
        "nonzero_deviation": nonzero_deviation,
    }


def expected_outcomes(path, data_provider, verdicts, skip_reasons):
    """Loads the current test's complete requisition expectations."""
    document = json.loads(path.read_text())
    outcomes = {}
    prefix = f"{data_provider}/requisitions/"
    for row in document["outcomes"]:
        requisition = row["requisition"]
        suffix = requisition.removeprefix(prefix)
        if not requisition.startswith(prefix) or not suffix or "/" in suffix:
            raise ValueError("Expected a requisition for the configured DataProvider")
        if requisition in outcomes or row["verdict"] not in {"PASS", "WARNING", "FAIL", "SKIPPED"}:
            raise ValueError("Duplicate requisition or invalid expected verdict")
        if row["verdict"] == "SKIPPED" and not row.get("skip_reason"):
            raise ValueError("Expected a skip reason")
        outcomes[requisition] = row
    # Each report creates one compared requisition and one MRC requisition with the
    # configured skip reason. A partial manifest must not reduce coverage.
    required = Counter((verdict, None) for verdict in verdicts)
    required.update({("SKIPPED", reason): len(verdicts) for reason in skip_reasons})
    actual = Counter((row["verdict"], row.get("skip_reason")) for row in outcomes.values())
    if not outcomes or actual != required:
        raise ValueError("Incomplete or inconsistent impression validation requisition manifest")
    return outcomes


def excluded_requisitions(path):
    """Loads the requisitions of another test's expected outcomes file, which may be partial."""
    document = json.loads(path.read_text())
    return frozenset(row["requisition"] for row in document["outcomes"])


def event_outcomes(events, expected, excluded=frozenset()):
    """Checks requisition verdicts and tracks when each metric should be visible.

    Events of `excluded` requisitions, which another test checks, are ignored.
    """
    by_requisition = {}
    unexpected = []
    for event, instance, at in events:
        requisition = event["requisition"]
        if requisition in excluded or (expected is not None and requisition not in expected):
            continue
        verdict = event["verdict"]
        reason = event.get("skip_reason")
        if verdict == "SKIPPED":
            if not isinstance(reason, str) or not reason:
                raise ValueError("Invalid impression validation skip event")
        elif verdict not in {"PASS", "WARNING", "FAIL"} or reason is not None:
            raise ValueError("Invalid impression validation comparison event")
        if (
            expected is not None
            and verdict == "PASS"
            and expected[requisition]["verdict"] == "PASS"
            and event.get("exact_match") is not True
        ):
            # PASS means within tolerance; only this requisition's log can prove exactness.
            problem = f"PASS validation event for {requisition} lacks exact_match=true"
            if problem not in unexpected:
                unexpected.append(problem)
        outcome = verdict, reason
        outcomes = by_requisition.setdefault(requisition, {})
        # A retry can happen on a different worker if the first did not finish exporting.
        attempts = outcomes.setdefault(outcome, {})
        attempts.setdefault(instance, set()).add(at)

    summary = {metric: {} for metric in (*METRIC_LABELS, "nonzero_deviation")}
    sources = {}
    missing = []

    def record(metric, label, attempts):
        summary[metric][label] = summary[metric].get(label, 0) + 1
        sources.setdefault(metric, {}).setdefault(label, []).append(attempts)

    if expected is not None:
        for requisition, row in expected.items():
            outcomes = by_requisition.get(requisition, {})
            if not outcomes:
                missing.append(f"No validation event for {requisition} ({row['verdict']})")
            for verdict, reason in outcomes:
                if (verdict, reason) != (row["verdict"], row.get("skip_reason")):
                    unexpected.append(
                        f"Unexpected validation event for {requisition}: "
                        f"verdict={verdict}, skip_reason={reason}"
                    )

    for outcomes in by_requisition.values():
        if len(outcomes) > 1:
            unexpected.append("Conflicting validation outcomes for one requisition")
        for (verdict, reason), attempts in outcomes.items():
            result = {"PASS": "PASSED", "WARNING": "PASSED", "FAIL": "FAILED", "SKIPPED": "SKIPPED"}
            record("report_results", result[verdict], attempts)
            if verdict == "SKIPPED":
                record("skipped_queries", reason, attempts)
                if reason == "cf_error":
                    record("cf_errors", reason, attempts)
            else:
                record("queries_total", verdict, attempts)
                record("deviation_fraction", verdict, attempts)
    return summary, sources, missing, unexpected


def export_problems(sources, exports, metrics, exact_zero_verdicts):
    """Requires a positive export from the event's worker after the recorded verdict."""
    missing = set()
    unknown = {}
    for metric, expected in metrics.items():
        for label in sorted(set(expected)):
            for attempts in sources.get(metric, {}).get(label, ()):
                samples = [
                    sample
                    for sample in exports.get(metric, ())
                    if sample.label == label
                    and sample.total > 0
                    and sample.count != 0
                    and any(
                        sample.epoch <= at <= sample.end for at in attempts.get(sample.worker, ())
                    )
                ]
                if not samples:
                    missing.add(f"{metric} has no {label} export after the validation event")
                    continue
                if all(sample.count is None for sample in samples):
                    unknown.setdefault(metric, set()).add(label)
                    if (
                        metric == "deviation_fraction"
                        and label in exact_zero_verdicts
                        and not any(sample.mean is None for sample in samples)
                    ):
                        missing.add(
                            f"{metric} cannot prove exact zero for {label} without a baseline"
                        )
    return sorted(missing), unknown


def deviation_export_problems(exports, zero_deviation_verdicts):
    """Checks counts and exact zero wherever the two baseline anchors support them."""

    def samples_by_worker(metric):
        return {
            (sample.label, sample.worker, sample.epoch): sample
            for sample in exports.get(metric, ())
        }

    queries = samples_by_worker("queries_total")
    deviations = samples_by_worker("deviation_fraction")
    mismatches = set()
    missing = set()
    unexpected = set()
    for series in queries.keys() | deviations.keys():
        query = queries.get(series)
        deviation = deviations.get(series)
        comparable = not (
            (query is not None and query.count is None)
            or (deviation is not None and deviation.count is None)
        )
        staggered = False
        histogram_may_include_older_observations = False
        if comparable and query is not None and deviation is not None:
            query_end, query_count = query.baseline
            deviation_end, deviation_count = deviation.baseline
            # Separate Monitoring reads can see different pre-run collection points.
            staggered = query_end != deviation_end and query_count != deviation_count
            histogram_may_include_older_observations = (
                deviation_end < query_end and deviation_count < query_count
            )
        if (
            deviation is not None
            and deviation.count is not None
            and deviation.mean is not None
            and series[0] in zero_deviation_verdicts
        ):
            if histogram_may_include_older_observations:
                missing.add(
                    f"deviation_fraction cannot prove exact zero for {series[0]}: "
                    "the pre-run histogram was older than the query count"
                )
            else:
                unexpected.add(
                    f"deviation_fraction for {series[0]} is not 0: mean {deviation.mean}"
                )
        if query is not None and deviation is not None and (not comparable or staggered):
            # Without matching anchors, compare raw totals without fabricating a delta.
            # The exporter records one counter increment per histogram observation.
            totals_match = query.total == deviation.total
        elif comparable:
            totals_match = (query.count if query else 0) == (deviation.count if deviation else 0)
        else:
            # No pair to compare; each required metric still needs its own export.
            continue
        if not totals_match:
            mismatches.add(series[0])
    if mismatches:
        missing.add(
            f"deviation_fraction export count does not match queries_total for "
            f"{', '.join(sorted(mismatches))}"
        )
    return sorted(missing), sorted(unexpected)


def unanchored_metric_problems(
    exports, expected_results, expected_verdicts, expected_skips, allowed_skips
):
    """A warm, unexpected reading cannot be excluded just because its event is missing."""
    allowed = {
        "report_results": set(expected_results),
        "queries_total": set(expected_verdicts),
        "deviation_fraction": set(expected_verdicts),
        "skipped_queries": set(expected_skips) | set(allowed_skips),
    }
    return sorted(
        {
            f"{metric} cannot rule out unexpected {sample.label}: no pre-run baseline"
            for metric, samples in exports.items()
            for sample in samples
            if sample.count is None
            and sample.total > 0
            and sample.label not in allowed.get(metric, ())
        }
    )


def problems(
    observed,
    expected_results,
    expected_verdicts,
    expected_skip_reasons,
    zero_deviation_verdicts=(),
    allowed_skip_reasons=(),
    *,
    corroborated_exports=None,
):
    """Returns why `observed` differs from the expected outcomes.

    Each expected value must be observed at least once and nothing else may be observed,
    except an `allowed_skip_reasons` reason, which may be observed or not.
    deviation_fraction must have one observation per verdict, every deviation of a
    `zero_deviation_verdicts` verdict must be zero, and cf_errors must have none.

    Returns:
      A pair of lists. The first holds outcomes not observed yet, which a later reading may
      still show. The second holds outcomes that should not have been observed, which no
      later reading can undo because counts only increase.
    """
    missing = []
    unexpected = []

    def corroborated(metric):
        return set((corroborated_exports or {}).get(metric, ()))

    for metric, expected, allowed in (
        ("report_results", expected_results, ()),
        ("queries_total", expected_verdicts, ()),
        ("skipped_queries", expected_skip_reasons, allowed_skip_reasons),
    ):
        actual = set(observed[metric])
        if absent := sorted(set(expected) - (actual | corroborated(metric))):
            missing.append(f"{metric} has no {', '.join(absent)}")
        if extra := sorted(actual - set(expected) - set(allowed)):
            unexpected.append(
                f"{metric} has unexpected "
                + ", ".join(f"{value}={observed[metric][value]}" for value in extra)
            )
    if extra := sorted(set(observed["deviation_fraction"]) - set(expected_verdicts)):
        unexpected.append(f"deviation_fraction has unexpected {', '.join(extra)}")
    deviations = observed["deviation_fraction"]
    queries = observed["queries_total"]
    if corroborated_exports is None:
        if deviations != queries:
            # Recorded together, but each metric's latest point may not be queryable yet.
            missing.append(
                f"deviation_fraction {deviations} does not match queries_total {queries}"
            )
    elif absent := sorted(
        set(expected_verdicts) - (set(deviations) | corroborated("deviation_fraction"))
    ):
        missing.append(f"deviation_fraction has no {', '.join(absent)}")

    for verdict in zero_deviation_verdicts:
        if means := observed["nonzero_deviation"].get(verdict):
            unexpected.append(f"deviation_fraction for {verdict} is not 0: means {means}")
    if observed["cf_errors"]:
        unexpected.append(f"cf_errors recorded {observed['cf_errors']}")
    return missing, unexpected


def wait_for_outcomes(
    monitoring,
    data_provider,
    start,
    expected_results,
    expected_verdicts,
    expected_skip_reasons,
    *,
    zero_deviation_verdicts=(),
    allowed_skip_reasons=(),
    timeout,
    poll_interval,
    settle,
    require_outcome_events=False,
    expected_requisitions=None,
    excluded_requisitions=frozenset(),
    clock=time.time,
    sleep=time.sleep,
):
    """Waits for the expected outcomes and returns the final reading and its problems.

    Points are exported every minute and become queryable a few minutes later. Fails as soon
    as an unexpected outcome appears in the test's scope. Once every expected outcome is
    visible, waits a little longer to catch late logs or, in skip-only mode, unexpected metrics.

    With `excluded_requisitions`, another test's validations share the Monitoring series, so
    only outcome logs can establish an unexpected outcome, as with `expected_requisitions`.
    """
    # Allow at least one export period after the test started.
    if (wait := start + MIN_WINDOW_SECONDS - clock()) > 0:
        sleep(wait)
    deadline = clock() + timeout
    settled = False
    export_only = expected_requisitions is not None
    # Monitoring points can then corroborate exports, but not attribute outcomes to this test.
    shared_monitoring = export_only or bool(excluded_requisitions)
    require_outcome_events = require_outcome_events or shared_monitoring
    while True:
        end = int(clock())
        exports = {} if require_outcome_events else None
        observed = collect(
            monitoring, data_provider, start, end, exports=exports, export_only=shared_monitoring
        )
        corroborated_exports = None
        event_missing, event_unexpected = [], []
        if require_outcome_events:
            event_proof, sources, event_missing, event_unexpected = event_outcomes(
                monitoring.outcome_events(data_provider, start, end),
                expected_requisitions,
                excluded_requisitions,
            )
            missing_outcomes, unexpected_outcomes = problems(
                event_proof,
                expected_results,
                expected_verdicts,
                expected_skip_reasons,
                allowed_skip_reasons=allowed_skip_reasons,
            )
            event_missing.extend(
                f"Results Fulfiller events: {problem}" for problem in missing_outcomes
            )
            event_unexpected.extend(
                f"Results Fulfiller events: {problem}" for problem in unexpected_outcomes
            )
            export_missing, corroborated_exports = export_problems(
                sources,
                exports,
                {
                    "report_results": expected_results,
                    "queries_total": expected_verdicts,
                    "deviation_fraction": expected_verdicts,
                    "skipped_queries": expected_skip_reasons,
                },
                () if shared_monitoring else zero_deviation_verdicts,
            )
            event_missing.extend(export_missing)
            if not shared_monitoring:
                deviation_missing, deviation_unexpected = deviation_export_problems(
                    exports, zero_deviation_verdicts
                )
                event_missing.extend(deviation_missing)
                event_unexpected.extend(deviation_unexpected)
                event_missing.extend(
                    unanchored_metric_problems(
                        exports,
                        expected_results,
                        expected_verdicts,
                        expected_skip_reasons,
                        allowed_skip_reasons,
                    )
                )
        if shared_monitoring:
            # Only these requisitions' events can establish an unexpected outcome.
            # Shared Monitoring points can corroborate exports, not individual verdicts.
            missing, unexpected = [], []
        else:
            missing, unexpected = problems(
                observed,
                expected_results,
                expected_verdicts,
                expected_skip_reasons,
                () if require_outcome_events else zero_deviation_verdicts,
                allowed_skip_reasons,
                corroborated_exports=corroborated_exports,
            )
        missing.extend(event_missing)
        unexpected.extend(event_unexpected)
        if unexpected or (settled and not missing):
            return observed, missing + unexpected
        if not missing:
            settled = True
            sleep(settle)
            continue
        # An outcome that went missing again needs a new settle period once it reappears.
        settled = False
        if clock() >= deadline:
            return observed, missing
        sleep(poll_interval)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="Google Cloud project")
    parser.add_argument(
        "--data-provider", required=True, help="DataProvider resource name to check"
    )
    parser.add_argument(
        "--start", required=True, type=int, help="Epoch seconds when the test started"
    )
    parser.add_argument(
        "--expect-result",
        action="append",
        default=[],
        help="Expected report_results value; repeat for each value",
    )
    parser.add_argument(
        "--expect-verdict",
        action="append",
        default=[],
        help="Expected queries_total verdict; repeat for each verdict",
    )
    parser.add_argument(
        "--expect-skip-reason",
        action="append",
        default=[],
        help="Expected skipped_queries reason; repeat for each reason",
    )
    parser.add_argument(
        "--allow-skip-reason",
        action="append",
        default=[],
        help="skipped_queries reason that may be observed but is not required; repeat for each",
    )
    parser.add_argument("--capture-baseline", action="store_true")
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--expected-outcomes", type=Path)
    parser.add_argument(
        "--exclude-requisitions",
        type=Path,
        help="Expected outcomes file of a test running alongside this one, whose requisitions "
        "this check ignores",
    )
    parser.add_argument("--timeout", type=int, default=900, help="Seconds to wait")
    parser.add_argument("--poll-interval", type=int, default=30, help="Seconds between reads")
    parser.add_argument(
        "--settle", type=int, default=120, help="Seconds to wait after the outcomes appear"
    )
    args = parser.parse_args(argv)
    if args.capture_baseline:
        monitoring = Monitoring(args.project)
        monitoring.verify_outcome_view(args.start)
        print(
            json.dumps(
                {
                    "project": args.project,
                    "data_provider": args.data_provider,
                    "start": args.start,
                    "metrics": monitoring.capture_baseline(args.data_provider, args.start),
                },
                separators=(",", ":"),
            )
        )
        return 0
    if args.baseline is None:
        parser.error("--baseline is required unless capturing a baseline")
    if args.expect_verdict and args.expected_outcomes is None:
        parser.error("--expected-outcomes is required when expecting verdicts")
    if not args.expect_result:
        parser.error("at least one --expect-result is required")
    if args.expected_outcomes and args.exclude_requisitions:
        parser.error("--exclude-requisitions applies only without --expected-outcomes")

    snapshot = json.loads(args.baseline.read_text())
    if (
        snapshot.get("project") != args.project
        or snapshot.get("data_provider") != args.data_provider
        or snapshot.get("start") != args.start
        or set(snapshot.get("metrics", {})) != METRIC_LABELS.keys()
        or not all(isinstance(metric, dict) for metric in snapshot["metrics"].values())
    ):
        parser.error("Baseline does not match the workflow's configured test window and metrics")
    expectations = (
        expected_outcomes(
            args.expected_outcomes, args.data_provider, args.expect_verdict, args.expect_skip_reason
        )
        if args.expected_outcomes
        else None
    )
    excluded = (
        excluded_requisitions(args.exclude_requisitions)
        if args.exclude_requisitions
        else frozenset()
    )
    monitoring = Monitoring(args.project)
    monitoring.baseline = snapshot["metrics"]
    observed, found = wait_for_outcomes(
        monitoring,
        args.data_provider,
        args.start,
        args.expect_result,
        args.expect_verdict,
        args.expect_skip_reason,
        allowed_skip_reasons=args.allow_skip_reason,
        timeout=args.timeout,
        poll_interval=args.poll_interval,
        settle=args.settle,
        require_outcome_events=True,
        expected_requisitions=expectations,
        excluded_requisitions=excluded,
    )
    print(f"Impression validation outcomes for {args.data_provider}: {json.dumps(observed)}")
    for problem in found:
        print(f"::error::{problem}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
