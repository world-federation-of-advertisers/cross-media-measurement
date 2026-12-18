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
request failed. This reads the edp_validation metrics exported since a test started
and fails unless they show exactly the expected outcomes.
"""

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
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
# Cloud Monitoring's shortest alignment period.
MIN_WINDOW_SECONDS = 60
# Retried responses: quota and transient server errors.
RETRIED_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class Monitoring:
    """Sums Cloud Monitoring counters over one window."""

    def __init__(self, project, *, attempts=4, retry_delay=10, sleep=time.sleep):
        self.project = project
        self.attempts = attempts
        self.retry_delay = retry_delay
        self.sleep = sleep
        self.token = subprocess.check_output(
            ["gcloud", "auth", "print-access-token", "--quiet"], text=True, timeout=60
        ).strip()
        if not self.token:
            raise ValueError("No access token from the deployment identity")

    def counts(self, metric, group_by, start, end, data_provider=None):
        """Returns the increase of `metric` from `start` to `end` by `group_by` label.

        `start` and `end` are whole epoch seconds at least a minute apart. A distribution
        metric counts its observations.
        """
        counts = {}
        for label, value in self.points(metric, group_by, start, end, data_provider):
            counts[label] = counts.get(label, 0) + point_count(value)
        return {label: count for label, count in counts.items() if count > 0}

    def nonzero_means(self, metric, group_by, start, end, data_provider=None):
        """Returns the nonzero means of distribution `metric` by `group_by` label.

        A label is absent when every observation in the window had a mean of zero.
        """
        means = {}
        for label, value in self.points(metric, group_by, start, end, data_provider):
            mean = value.get("distributionValue", {}).get("mean", 0)
            if mean != 0:
                means.setdefault(label, []).append(mean)
        return means

    def points(self, metric, group_by, start, end, data_provider=None):
        """Yields the label and value of each aligned point of `metric` in the window."""
        if end - start < MIN_WINDOW_SECONDS:
            raise ValueError(f"The window must be at least {MIN_WINDOW_SECONDS} seconds")
        metric_filter = f'metric.type="{METRIC_PREFIX}{metric}"'
        if data_provider is not None:
            metric_filter += f' AND metric.labels.{DATA_PROVIDER_LABEL}="{data_provider}"'
        params = {
            "filter": metric_filter,
            "interval.startTime": rfc3339(start),
            "interval.endTime": rfc3339(end),
            # One aligned point spanning the whole window: its delta is the increase since
            # `start`, including series created after it.
            "aggregation.alignmentPeriod": f"{end - start}s",
            "aggregation.perSeriesAligner": "ALIGN_DELTA",
            "aggregation.crossSeriesReducer": "REDUCE_SUM",
            "aggregation.groupByFields": f"metric.labels.{group_by}",
        }
        page_token = None
        while True:
            if page_token:
                params["pageToken"] = page_token
            response = self.list_time_series(params)
            if response is None:
                return
            for series in response.get("timeSeries", []):
                label = series.get("metric", {}).get("labels", {}).get(group_by, "")
                for point in series.get("points", []):
                    yield label, point["value"]
            page_token = response.get("nextPageToken")
            if not page_token:
                return

    def list_time_series(self, params):
        """Returns one page of time series, or None while the metric is not yet registered."""
        request = Request(
            f"https://monitoring.googleapis.com/v3/projects/{quote(self.project, safe='')}"
            f"/timeSeries?{urlencode(params)}",
            headers={"Authorization": f"Bearer {self.token}"},
        )
        for attempt in range(1, self.attempts + 1):
            try:
                with urlopen(request, timeout=60) as response:
                    return json.load(response)
            except HTTPError as error:
                message = error_message(error)
                # A metric with no point yet returns NOT_FOUND until Cloud Monitoring registers it.
                if error.code == 404 and message.startswith("Cannot find metric(s)"):
                    return None
                if error.code not in RETRIED_STATUS_CODES or attempt == self.attempts:
                    raise RuntimeError(
                        f"Cloud Monitoring returned HTTP {error.code}: {message}"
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


def point_count(value):
    if "distributionValue" in value:
        return int(value["distributionValue"].get("count", 0))
    if "int64Value" in value:
        return int(value["int64Value"])
    return round(value.get("doubleValue", 0))


def collect(monitoring, data_provider, start, end):
    """Returns the observed counts of each outcome metric."""
    return {
        # report_results has no DataProvider label. Only the checked DataProvider has impression
        # validation configured in the CMMS environments, so every result is one of its own.
        "report_results": monitoring.counts("report_results", RESULT_LABEL, start, end),
        "queries_total": monitoring.counts(
            "queries_total", VERDICT_LABEL, start, end, data_provider
        ),
        "deviation_fraction": monitoring.counts(
            "deviation_fraction", VERDICT_LABEL, start, end, data_provider
        ),
        "skipped_queries": monitoring.counts(
            "skipped_queries", SKIP_REASON_LABEL, start, end, data_provider
        ),
        "cf_errors": monitoring.counts("cf_errors", ERROR_TYPE_LABEL, start, end, data_provider),
        # Deviations are absolute, so a mean of zero means every observation was zero.
        "nonzero_deviation": monitoring.nonzero_means(
            "deviation_fraction", VERDICT_LABEL, start, end, data_provider
        ),
    }


def problems(
    observed,
    expected_results,
    expected_verdicts,
    expected_skip_reasons,
    zero_deviation_verdicts=(),
    allowed_skip_reasons=(),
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
    for metric, expected, allowed in (
        ("report_results", expected_results, ()),
        ("queries_total", expected_verdicts, ()),
        ("skipped_queries", expected_skip_reasons, allowed_skip_reasons),
    ):
        actual = set(observed[metric])
        if absent := sorted(set(expected) - actual):
            missing.append(f"{metric} has no {', '.join(absent)}")
        if extra := sorted(actual - set(expected) - set(allowed)):
            unexpected.append(
                f"{metric} has unexpected "
                + ", ".join(f"{value}={observed[metric][value]}" for value in extra)
            )
    if extra := sorted(set(observed["deviation_fraction"]) - set(expected_verdicts)):
        unexpected.append(f"deviation_fraction has unexpected {', '.join(extra)}")
    if observed["deviation_fraction"] != observed["queries_total"]:
        # Recorded together, but each metric's latest point may not be queryable yet.
        missing.append(
            f"deviation_fraction {observed['deviation_fraction']} does not match "
            f"queries_total {observed['queries_total']}"
        )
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
    clock=time.time,
    sleep=time.sleep,
):
    """Waits for the expected outcomes and returns the final reading and its problems.

    Points are exported every minute and become queryable a few minutes later. Fails as soon
    as an unexpected outcome appears. Once every expected outcome is visible, waits `settle`
    seconds more so that a late export of an unexpected outcome, such as a cloud function
    error, is still caught.
    """
    # Points from before `start` stay out of the window only once it spans the shortest
    # alignment period.
    if (wait := start + MIN_WINDOW_SECONDS - clock()) > 0:
        sleep(wait)
    deadline = clock() + timeout
    settled = False
    while True:
        observed = collect(monitoring, data_provider, start, int(clock()))
        missing, unexpected = problems(
            observed,
            expected_results,
            expected_verdicts,
            expected_skip_reasons,
            zero_deviation_verdicts,
            allowed_skip_reasons,
        )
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
    parser.add_argument(
        "--expect-zero-deviation",
        action="append",
        default=[],
        help="Verdict whose deviation_fraction must be exactly 0; repeat for each verdict",
    )
    parser.add_argument("--timeout", type=int, default=900, help="Seconds to wait")
    parser.add_argument("--poll-interval", type=int, default=30, help="Seconds between reads")
    parser.add_argument(
        "--settle", type=int, default=120, help="Seconds to wait after the outcomes appear"
    )
    args = parser.parse_args(argv)
    if not args.expect_result:
        parser.error("at least one --expect-result is required")
    if extra := sorted(set(args.expect_zero_deviation) - set(args.expect_verdict)):
        parser.error(f"--expect-zero-deviation needs a matching --expect-verdict: {extra}")

    observed, found = wait_for_outcomes(
        Monitoring(args.project),
        args.data_provider,
        args.start,
        args.expect_result,
        args.expect_verdict,
        args.expect_skip_reason,
        zero_deviation_verdicts=args.expect_zero_deviation,
        allowed_skip_reasons=args.allow_skip_reason,
        timeout=args.timeout,
        poll_interval=args.poll_interval,
        settle=args.settle,
    )
    print(f"Impression validation outcomes for {args.data_provider}: {json.dumps(observed)}")
    for problem in found:
        print(f"::error::{problem}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
