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

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse

REPO_ROOT = Path(__file__).resolve().parents[5]
sys.path.insert(0, str(REPO_ROOT / ".github/workflows/scripts"))
import check_impression_validation_metrics as check

DATA_PROVIDER = "dataProviders/meta"
START = 1_000_000


def series(label_key, label, worker, epoch, *samples):
    return {
        "metric": {"labels": {label_key: label}},
        "resource": {"type": "gce_instance", "labels": {"instance_id": str(worker)}},
        "metricKind": "CUMULATIVE",
        "points": [
            {
                "interval": {
                    "startTime": check.rfc3339(epoch),
                    "endTime": check.rfc3339(START + seconds),
                },
                "value": (
                    {
                        "distributionValue": {
                            "count": str(value[0]),
                            "mean": value[1],
                            "bucketOptions": {"explicitBuckets": {"bounds": [0, 5, 10]}},
                            "bucketCounts": [str(value[0] - value[2]), str(value[2])],
                        }
                    }
                    if isinstance(value, tuple)
                    else {"int64Value": str(value)}
                ),
            }
            for seconds, value in samples
        ],
    }


def reading(**overrides):
    observed = {
        "report_results": {"SKIPPED": 3},
        "queries_total": {},
        "deviation_fraction": {},
        "skipped_queries": {"FILTER_NOT_SUPPORTED": 3},
        "cf_errors": {},
        "nonzero_deviation": {},
    }
    observed.update(overrides)
    return observed


class FakeMonitoring:
    """Returns one reading per collect() call, repeating the last."""

    def __init__(self, readings):
        self.readings = list(readings)
        self.calls = 0

    def counts(self, metric, group_by, start, end, data_provider=None, *, exports=None):
        return self.read(metric)[0]

    def deviation_summary(self, start, end, data_provider, *, exports=None):
        return self.read("deviation_fraction", "nonzero_deviation")

    def read(self, *keys):
        # Each poll makes one histogram read and four counter reads.
        index = min(self.calls // 5, len(self.readings) - 1)
        self.calls += 1
        return tuple(self.readings[index][key] for key in keys)


class Clock:
    def __init__(self):
        self.now = float(START)

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def wait(monitoring, clock, **expected):
    return check.wait_for_outcomes(
        monitoring,
        DATA_PROVIDER,
        START,
        expected.get("results", ["SKIPPED"]),
        expected.get("verdicts", []),
        expected.get("skip_reasons", ["FILTER_NOT_SUPPORTED"]),
        zero_deviation_verdicts=expected.get("zero_deviation_verdicts", []),
        allowed_skip_reasons=expected.get("allowed_skip_reasons", []),
        timeout=600,
        poll_interval=30,
        settle=120,
        clock=clock,
        sleep=clock.sleep,
    )


class ProblemsTest(unittest.TestCase):
    def test_expected_skip_has_no_problems(self):
        self.assertEqual(
            check.problems(reading(), ["SKIPPED"], [], ["FILTER_NOT_SUPPORTED"]), ([], [])
        )

    def test_expected_verdict_needs_matching_deviation(self):
        observed = reading(
            report_results={"PASSED": 1},
            queries_total={"PASS": 1},
            deviation_fraction={"PASS": 1},
            skipped_queries={},
        )
        self.assertEqual(check.problems(observed, ["PASSED"], ["PASS"], []), ([], []))

    def test_absent_outcome_is_missing(self):
        missing, unexpected = check.problems(
            reading(report_results={}, skipped_queries={}),
            ["SKIPPED"],
            [],
            ["FILTER_NOT_SUPPORTED"],
        )
        self.assertEqual(
            missing,
            ["report_results has no SKIPPED", "skipped_queries has no FILTER_NOT_SUPPORTED"],
        )
        self.assertEqual(unexpected, [])

    def test_cloud_function_error_is_unexpected(self):
        missing, unexpected = check.problems(
            reading(cf_errors={"http_403": 1}, skipped_queries={"cf_error": 1}),
            ["SKIPPED"],
            [],
            ["FILTER_NOT_SUPPORTED"],
        )
        self.assertEqual(missing, ["skipped_queries has no FILTER_NOT_SUPPORTED"])
        self.assertEqual(
            unexpected,
            ["skipped_queries has unexpected cf_error=1", "cf_errors recorded {'http_403': 1}"],
        )

    def test_verdict_for_an_expected_skip_is_unexpected(self):
        _, unexpected = check.problems(
            reading(
                report_results={"SKIPPED": 1, "PASSED": 1},
                queries_total={"PASS": 1},
                deviation_fraction={"PASS": 1},
            ),
            ["SKIPPED"],
            [],
            ["FILTER_NOT_SUPPORTED"],
        )
        self.assertEqual(
            unexpected,
            [
                "report_results has unexpected PASSED=1",
                "queries_total has unexpected PASS=1",
                "deviation_fraction has unexpected PASS",
            ],
        )

    def test_validation_error_skip_is_unexpected(self):
        _, unexpected = check.problems(
            reading(skipped_queries={"FILTER_NOT_SUPPORTED": 2, "validation_error": 1}),
            ["SKIPPED"],
            [],
            ["FILTER_NOT_SUPPORTED"],
        )
        self.assertEqual(unexpected, ["skipped_queries has unexpected validation_error=1"])

    def test_allowed_skip_reason_may_be_observed(self):
        self.assertEqual(
            check.problems(
                reading(skipped_queries={"FILTER_NOT_SUPPORTED": 2, "ENTITY_NOT_FOUND": 1}),
                ["SKIPPED"],
                [],
                ["FILTER_NOT_SUPPORTED"],
                allowed_skip_reasons=["ENTITY_NOT_FOUND"],
            ),
            ([], []),
        )

    def test_allowed_skip_reason_is_not_required(self):
        self.assertEqual(
            check.problems(
                reading(),
                ["SKIPPED"],
                [],
                ["FILTER_NOT_SUPPORTED"],
                allowed_skip_reasons=["ENTITY_NOT_FOUND"],
            ),
            ([], []),
        )

    def test_allowed_skip_reason_does_not_allow_other_reasons(self):
        _, unexpected = check.problems(
            reading(skipped_queries={"FILTER_NOT_SUPPORTED": 2, "API_ERROR": 1}),
            ["SKIPPED"],
            [],
            ["FILTER_NOT_SUPPORTED"],
            allowed_skip_reasons=["ENTITY_NOT_FOUND"],
        )
        self.assertEqual(unexpected, ["skipped_queries has unexpected API_ERROR=1"])

    def test_zero_deviation_verdict_with_zero_deviation_has_no_problems(self):
        observed = reading(
            report_results={"PASSED": 1},
            queries_total={"PASS": 1, "WARNING": 1},
            deviation_fraction={"PASS": 1, "WARNING": 1},
            skipped_queries={},
            nonzero_deviation={"WARNING": [0.05]},
        )
        self.assertEqual(
            check.problems(observed, ["PASSED"], ["PASS", "WARNING"], [], ["PASS"]), ([], [])
        )

    def test_nonzero_deviation_for_a_zero_deviation_verdict_is_unexpected(self):
        observed = reading(
            report_results={"PASSED": 1},
            queries_total={"PASS": 1},
            deviation_fraction={"PASS": 1},
            skipped_queries={},
            nonzero_deviation={"PASS": [0.001]},
        )
        self.assertEqual(
            check.problems(observed, ["PASSED"], ["PASS"], [], ["PASS"]),
            ([], ["deviation_fraction for PASS is not 0: means [0.001]"]),
        )

    def test_lagging_deviation_is_missing(self):
        missing, unexpected = check.problems(
            reading(
                report_results={"PASSED": 2},
                queries_total={"PASS": 2},
                deviation_fraction={"PASS": 1},
                skipped_queries={},
            ),
            ["PASSED"],
            ["PASS"],
            [],
        )
        self.assertEqual(
            missing, ["deviation_fraction {'PASS': 1} does not match queries_total {'PASS': 2}"]
        )
        self.assertEqual(unexpected, [])


class WaitForOutcomesTest(unittest.TestCase):
    def test_waits_for_outcomes_then_settles(self):
        empty = reading(report_results={}, skipped_queries={})
        clock = Clock()

        observed, found = wait(FakeMonitoring([empty, empty, reading()]), clock)

        self.assertEqual(found, [])
        self.assertEqual(observed, reading())
        self.assertEqual(clock.now, START + 60 + 30 + 30 + 120)

    def test_late_cloud_function_error_fails_after_settling(self):
        late_error = reading(cf_errors={"request_error": 1})
        clock = Clock()

        _, found = wait(FakeMonitoring([reading(), late_error]), clock)

        self.assertEqual(found, ["cf_errors recorded {'request_error': 1}"])

    def test_unexpected_outcome_fails_without_waiting(self):
        clock = Clock()

        _, found = wait(FakeMonitoring([reading(cf_errors={"http_503": 1})]), clock)

        self.assertEqual(found, ["cf_errors recorded {'http_503': 1}"])
        self.assertEqual(clock.now, START + 60)

    def test_times_out_when_outcomes_never_appear(self):
        clock = Clock()

        _, found = wait(FakeMonitoring([reading(report_results={}, skipped_queries={})]), clock)

        self.assertEqual(
            found,
            ["report_results has no SKIPPED", "skipped_queries has no FILTER_NOT_SUPPORTED"],
        )
        self.assertGreaterEqual(clock.now, START + 60 + 600)

    def test_allowed_skip_reason_passes_after_settling(self):
        clock = Clock()
        observed = reading(skipped_queries={"FILTER_NOT_SUPPORTED": 2, "ENTITY_NOT_FOUND": 1})
        _, found = wait(
            FakeMonitoring([observed]), clock, allowed_skip_reasons=["ENTITY_NOT_FOUND"]
        )
        self.assertEqual(found, [])

    def test_late_nonzero_pass_deviation_fails_after_settling(self):
        passed = reading(
            report_results={"PASSED": 1},
            queries_total={"PASS": 1},
            deviation_fraction={"PASS": 1},
            skipped_queries={},
        )
        late = dict(passed, nonzero_deviation={"PASS": [0.2]})
        clock = Clock()

        _, found = wait(
            FakeMonitoring([passed, late]),
            clock,
            results=["PASSED"],
            verdicts=["PASS"],
            skip_reasons=[],
            zero_deviation_verdicts=["PASS"],
        )

        self.assertEqual(found, ["deviation_fraction for PASS is not 0: means [0.2]"])

    def test_outcome_missing_after_settling_needs_a_new_settle_period(self):
        lagging = reading(report_results={})
        late_error = reading(cf_errors={"request_error": 1})
        clock = Clock()

        _, found = wait(FakeMonitoring([reading(), lagging, reading(), late_error]), clock)

        self.assertEqual(found, ["cf_errors recorded {'request_error': 1}"])


class MonitoringTest(unittest.TestCase):
    def monitoring(self):
        self.sleeps = []
        with mock.patch.object(check.subprocess, "check_output", return_value="token\n"):
            return check.Monitoring("halo-cmm-dev", sleep=self.sleeps.append)

    def serve(self, pages):
        self.requests = []

        def urlopen(request, timeout):
            self.requests.append(request)
            query = parse_qs(urlparse(request.full_url).query)
            if "aggregation.perSeriesAligner" in query:
                # Reproduce Cloud Monitoring's zero aligned delta for this incident: the
                # worker already existed when a verdict's first nonzero point appeared.
                response = {
                    "timeSeries": [series(check.VERDICT_LABEL, "FAIL", 2, START + 180, (240, 1))]
                }
            else:
                key = (query["interval.endTime"][0], query.get("pageToken", [""])[0])
                response = pages[key]
            return io.BytesIO(json.dumps(response).encode())

        return mock.patch.object(check, "urlopen", urlopen)

    def test_does_not_subtract_zero_from_a_warm_worker(self):
        end = START + 600
        warm = START - 120
        pages = {
            (check.rfc3339(end), ""): {
                "timeSeries": [
                    series(check.VERDICT_LABEL, "PASS", 1, warm, (100, 1), (60, 1)),
                    series(check.VERDICT_LABEL, "WARNING", 1, warm, (130, 1)),
                    series(check.VERDICT_LABEL, "FAIL", 2, START + 180, (240, 1)),
                ],
            },
            # The warm worker emitted neither PASS nor WARNING before the test.
            (check.rfc3339(START), ""): {},
        }
        monitoring = self.monitoring()
        with self.serve(pages):
            exports = {}
            counts = monitoring.counts(
                "queries_total", check.VERDICT_LABEL, START, end, DATA_PROVIDER, exports=exports
            )

        self.assertEqual(counts, {"FAIL": 1})
        self.assertEqual(
            [(sample.label, sample.count) for sample in exports["queries_total"]],
            [("PASS", None), ("WARNING", None), ("FAIL", 1)],
        )
        query = parse_qs(urlparse(self.requests[0].full_url).query)
        self.assertEqual(
            query["filter"],
            [
                'metric.type="workload.googleapis.com/edp_validation.queries_total"'
                ' AND metric.labels.edp_validation_data_provider="dataProviders/meta"'
            ],
        )
        self.assertEqual(query["interval.startTime"], [check.rfc3339(START)])
        self.assertEqual(query["interval.endTime"], [check.rfc3339(end)])
        self.assertEqual(self.requests[0].get_header("Authorization"), "Bearer token")
        self.assertEqual(len(self.requests), 1)

    def test_counts_only_new_observations_across_pages_workers_and_resets(self):
        end = START + 600
        old = START - 120
        r = check.SKIP_REASON_LABEL
        pages = {
            (check.rfc3339(end), ""): {
                "timeSeries": [
                    series(r, "FILTER_NOT_SUPPORTED", 1, old, (30, 5)),
                    series(r, "cf_error", 2, old, (70, 3)),
                ],
                "nextPageToken": "next",
            },
            (check.rfc3339(end), "next"): {
                "timeSeries": [
                    series(r, "FILTER_NOT_SUPPORTED", 1, old, (20, 4)),
                    series(r, "FILTER_NOT_SUPPORTED", 1, START + 40, (50, 1)),
                    series(r, "FILTER_NOT_SUPPORTED", 2, old, (50, 12)),
                    series(r, "validation_error", 2, old, (60, 1)),
                ],
            },
            (check.rfc3339(START), ""): {
                "timeSeries": [
                    series(r, "FILTER_NOT_SUPPORTED", 1, old, (0, 4)),
                    series(r, "cf_error", 2, old, (-30, 3)),
                ],
                "nextPageToken": "baseline",
            },
            (check.rfc3339(START), "baseline"): {
                "timeSeries": [
                    series(r, "FILTER_NOT_SUPPORTED", 2, old, (-10, 10)),
                    series(r, "validation_error", 1, old, (-10, 4)),
                ],
            },
        }
        monitoring = self.monitoring()
        with self.serve(pages):
            monitoring.baseline = monitoring.capture_baseline(DATA_PROVIDER, START)
            counts = monitoring.counts("skipped_queries", r, START, end, DATA_PROVIDER)
        # Worker 1: 5 - 4, then 1 after reset. Worker 2: 12 - 10. The unknown error
        # is never subtracted from zero.
        self.assertEqual(counts, {"FILTER_NOT_SUPPORTED": 4})
        self.assertEqual(len(self.requests), 2 * len(check.METRIC_LABELS) + 2)
        self.assertEqual(
            parse_qs(urlparse(self.requests[-1].full_url).query)["pageToken"], ["next"]
        )
        for request in self.requests[:-2]:
            query = parse_qs(urlparse(request.full_url).query)
            self.assertEqual(query["interval.startTime"], [check.rfc3339(START - 900)])
            self.assertEqual(query["interval.endTime"], [check.rfc3339(START)])

    def test_collect_reads_the_same_deviation_snapshot_for_both_checks(self):
        end = START + 60
        epoch = START + 5
        verdict = check.VERDICT_LABEL
        in_window_reads = []
        baseline_reads = []

        def list_time_series(params):
            if 'edp_validation.deviation_fraction"' not in params["filter"]:
                return {}
            if params["interval.endTime"] == check.rfc3339(START):
                baseline_reads.append(params["interval.startTime"])
                return {}
            in_window_reads.append(params["interval.endTime"])
            # The next query sees a second observation which was exported late.
            sample = (1, 0, 0) if len(in_window_reads) == 1 else (2, 0.03125, 1)
            return {"timeSeries": [series(verdict, "PASS", 1, epoch, (25, sample))]}

        monitoring = self.monitoring()
        with mock.patch.object(monitoring, "list_time_series", list_time_series):
            first = check.collect(monitoring, DATA_PROVIDER, START, end)
            self.assertEqual(first["deviation_fraction"], {"PASS": 1})
            self.assertEqual(first["nonzero_deviation"], {})

            second = check.collect(monitoring, DATA_PROVIDER, START, end + 30)
            self.assertEqual(second["deviation_fraction"], {"PASS": 2})
            self.assertEqual(second["nonzero_deviation"], {"PASS": [0.03125]})

        self.assertEqual(in_window_reads, [check.rfc3339(end), check.rfc3339(end + 30)])
        self.assertEqual(baseline_reads, [])

    def test_collect_catches_deviation_exported_while_waiting_for_verdict_count(self):
        verdict = check.VERDICT_LABEL
        epoch = START + 20
        verdict_count_read = False

        def list_time_series(params):
            nonlocal verdict_count_read
            if 'edp_validation.queries_total"' in params["filter"]:
                # The latest export becomes visible while the counter request is in flight.
                verdict_count_read = True
                return {"timeSeries": [series(verdict, "PASS", 1, epoch, (25, 2))]}
            if 'edp_validation.deviation_fraction"' in params["filter"]:
                count = 2 if verdict_count_read else 1
                return {"timeSeries": [series(verdict, "PASS", 1, epoch, (25, (count, 0, 0)))]}
            return {}

        monitoring = self.monitoring()
        with mock.patch.object(monitoring, "list_time_series", list_time_series):
            observed = check.collect(monitoring, DATA_PROVIDER, START, START + 60)

        self.assertEqual(check.problems(observed, [], ["PASS"], [], ["PASS"]), ([], []))

    def test_uses_only_in_window_distribution_observations_and_their_means(self):
        end = START + 60
        old = START - 120
        v = check.VERDICT_LABEL
        pages = {
            (check.rfc3339(end), ""): {
                "timeSeries": [
                    # The only new PASS observation was zero; the older two had mean .125.
                    series(v, "PASS", 1, old, (25, (3, 0.25 / 3, 2))),
                    series(v, "WARNING", 1, old, (26, (4, 0.125, 4))),
                    # A second worker records a genuine nonzero PASS in the window.
                    series(v, "PASS", 2, START + 20, (25, (1, 0.0625, 1))),
                    # A tiny new positive observation is visible in the bucket counts
                    # even though the cumulative sum rounds to the same value (0.25).
                    series(v, "PASS", 3, old, (25, (3, 0.25 / 3, 3))),
                ],
            },
            (check.rfc3339(START), ""): {
                "timeSeries": [
                    series(v, "PASS", 1, old, (-20, (2, 0.125, 2))),
                    series(v, "WARNING", 1, old, (-20, (2, 0.125, 2))),
                    series(v, "PASS", 3, old, (-20, (2, 0.125, 2))),
                ],
            },
        }
        monitoring = self.monitoring()
        with self.serve(pages):
            monitoring.baseline = monitoring.capture_baseline(DATA_PROVIDER, START)
            counts, means = monitoring.deviation_summary(START, end, DATA_PROVIDER)
        self.assertEqual(counts, {"PASS": 3, "WARNING": 2})
        self.assertCountEqual(means.pop("PASS"), [0.0625, "positive observation; mean unavailable"])
        self.assertEqual(means, {"WARNING": [0.125]})

    def test_partial_pretest_read_cannot_make_a_stale_verdict_count_as_new(self):
        end = START + 60
        for incomplete in (
            {"executionErrors": [{"code": 13, "message": "incomplete response"}]},
            {"unreachable": ["us-east1"]},
        ):
            with self.subTest(incomplete=incomplete):
                pages = {
                    (check.rfc3339(end), ""): {
                        "timeSeries": [
                            series(check.VERDICT_LABEL, "PASS", 1, START - 120, (25, 1)),
                        ],
                    },
                    (check.rfc3339(START), ""): incomplete,
                }
                with self.serve(pages):
                    with self.assertRaisesRegex(RuntimeError, "partial time series results"):
                        self.monitoring().capture_baseline(DATA_PROVIDER, START)

    def test_unregistered_metric_counts_nothing(self):
        def urlopen(request, timeout):
            body = {"error": {"message": "Cannot find metric(s) that match type = ..."}}
            raise HTTPError(
                request.full_url, 404, "Not Found", {}, io.BytesIO(json.dumps(body).encode())
            )

        monitoring = self.monitoring()
        with mock.patch.object(check, "urlopen", urlopen):
            self.assertEqual(
                monitoring.counts("cf_errors", "edp_validation_error_type", START, START + 60), {}
            )

    def test_other_errors_fail_without_retrying(self):
        attempts = []

        def urlopen(request, timeout):
            attempts.append(request)
            body = {"error": {"message": "Permission denied", "status": "PERMISSION_DENIED"}}
            raise HTTPError(
                request.full_url, 403, "Forbidden", {}, io.BytesIO(json.dumps(body).encode())
            )

        monitoring = self.monitoring()
        with mock.patch.object(check, "urlopen", urlopen):
            with self.assertRaisesRegex(RuntimeError, "HTTP 403: Permission denied"):
                monitoring.counts("cf_errors", "edp_validation_error_type", START, START + 60)
        self.assertEqual(len(attempts), 1)

    def test_transient_errors_are_retried(self):
        responses = [
            HTTPError("url", 503, "Unavailable", {}, io.BytesIO(b"<html>unavailable</html>")),
            HTTPError("url", 429, "Too Many Requests", {}, io.BytesIO(b"")),
            io.BytesIO(json.dumps({"timeSeries": []}).encode()),
        ]

        def urlopen(request, timeout):
            response = responses.pop(0)
            if isinstance(response, HTTPError):
                raise response
            return response

        monitoring = self.monitoring()
        with mock.patch.object(check, "urlopen", urlopen):
            self.assertEqual(
                monitoring.counts("cf_errors", "edp_validation_error_type", START, START + 60), {}
            )
        self.assertEqual(self.sleeps, [10, 20])

    def test_transient_errors_fail_after_the_last_attempt(self):
        def urlopen(request, timeout):
            raise HTTPError("url", 503, "Unavailable", {}, io.BytesIO(b"<html>down</html>"))

        monitoring = self.monitoring()
        with mock.patch.object(check, "urlopen", urlopen):
            with self.assertRaisesRegex(RuntimeError, "HTTP 503: <html>down</html>"):
                monitoring.counts("cf_errors", "edp_validation_error_type", START, START + 60)
        self.assertEqual(self.sleeps, [10, 20, 30])

    def test_window_shorter_than_a_minute_is_rejected(self):
        monitoring = self.monitoring()
        with self.assertRaises(ValueError):
            monitoring.counts("cf_errors", "edp_validation_error_type", START, START + 59)


class CheckerCliTest(unittest.TestCase):
    REQUISITION = f"{DATA_PROVIDER}/requisitions/this-test"
    WRONG_REQUISITION = f"{DATA_PROVIDER}/requisitions/older-run"

    def event(self, requisition, *, offset=45, worker=1, verdict="PASS", reason=None, exact_match=True):
        event = {"requisition": requisition, "data_provider": DATA_PROVIDER, "verdict": verdict}
        if verdict == "PASS" and exact_match is not None:
            event["exact_match"] = exact_match
        if reason:
            event["skip_reason"] = reason
        return {
            "timestamp": check.rfc3339(START + offset),
            "resource": {"type": "gce_instance", "labels": {"instance_id": str(worker)}},
            "textPayload": "Dec 21 application log\nINFO: "
            + check.OUTCOME_MARKER
            + json.dumps(event),
        }

    def run_check(
        self,
        events,
        *,
        sample_time=50,
        sample_worker=1,
        pass_histogram=True,
        histogram_count=3,
        known_baseline=False,
        mean=0,
        skip_only=False,
        extra_anchored_mismatch=False,
        delayed_histogram_baseline=False,
        unlogged_warm_metric=None,
        manifest_outcomes=None,
        missing_metric=None,
        unrelated_cf_error=False,
        allow_entity_not_found=False,
        other_test_metrics=False,
        exclude_requisitions=None,
    ):
        clock = Clock()
        queries = []
        log_queries = []
        project = "halo-cmm-dev"
        start = check.rfc3339(START)
        skip = "FILTER_NOT_SUPPORTED"
        if manifest_outcomes is None:
            manifest_outcomes = [{"requisition": self.REQUISITION, "verdict": "PASS"}]
        all_cases = len(manifest_outcomes) > 1

        def serve(request, timeout):
            url = urlparse(request.full_url)
            if url.hostname == "logging.googleapis.com":
                options = json.loads(request.data)
                log_queries.append(options)
                visible = events(clock.now - START)
                if "pageToken" not in options:
                    response = {"entries": visible[:1]}
                    if len(visible) > 1:
                        response["nextPageToken"] = "second"
                else:
                    self.assertEqual(options["pageToken"], "second")
                    response = {"entries": visible[1:]}
            else:
                self.assertEqual(url.hostname, "monitoring.googleapis.com")
                query = parse_qs(url.query)
                queries.append(query)
                metric = query["filter"][0].split(check.METRIC_PREFIX)[1].split('"')[0]
                label = check.METRIC_LABELS[metric]
                if skip_only:
                    metric_values = {
                        "report_results": ("SKIPPED", 3, 2),
                        "skipped_queries": (skip, 3, 2),
                    }
                else:
                    metric_values = {
                        "report_results": ("PASSED", 3, 2),
                        "queries_total": ("PASS", 3, 2),
                    }
                    if pass_histogram:
                        metric_values["deviation_fraction"] = (
                            "PASS",
                            (histogram_count, mean, 1 if mean else 0),
                            (2, 0, 0),
                        )
                samples = [metric_values[metric]] if metric in metric_values else []
                if allow_entity_not_found and metric == "skipped_queries":
                    samples.append(("ENTITY_NOT_FOUND", 3, 2))
                if other_test_metrics:
                    # Validations of the impression-validation test, running alongside.
                    samples += {
                        "report_results": [("PASSED", 4, 2), ("FAILED", 3, 2)],
                        "queries_total": [("PASS", 3, 2), ("WARNING", 3, 2), ("FAIL", 3, 2)],
                        "deviation_fraction": [
                            ("PASS", (3, 0, 0), (2, 0, 0)),
                            ("WARNING", (3, 0.01, 1), (2, 0, 0)),
                            ("FAIL", (3, 0.10, 1), (2, 0, 0)),
                        ],
                    }.get(metric, [])
                if all_cases:
                    samples += {
                        "report_results": [("FAILED", 3, 2), ("SKIPPED", 5, 2)],
                        "queries_total": [("WARNING", 3, 2), ("FAIL", 3, 2)],
                        "deviation_fraction": [
                            ("WARNING", (3, 0.01, 1), (2, 0, 0)),
                            ("FAIL", (3, 0.10, 1), (2, 0, 0)),
                        ],
                        "skipped_queries": [(skip, 5, 2)],
                    }.get(metric, [])
                response = {}
                is_baseline = query["interval.endTime"] == [start]
                if metric != missing_metric and (not is_baseline or known_baseline):
                    for value, post, prior in samples:
                        baseline_time = -10
                        if delayed_histogram_baseline and metric == "deviation_fraction":
                            # The paired histogram export at -10 has not arrived yet.
                            baseline_time, prior = -30, (1, 0, 0)
                        response.setdefault("timeSeries", []).append(
                            series(
                                label,
                                value,
                                sample_worker,
                                START - 2000,
                                (baseline_time, prior) if is_baseline else (sample_time, post),
                            )
                        )
                if extra_anchored_mismatch and metric in {"queries_total", "deviation_fraction"}:
                    if metric == "queries_total":
                        value = 2 if is_baseline else 4
                    else:
                        value = (2 if is_baseline else 3, 0, 0)
                    response.setdefault("timeSeries", []).append(
                        series(
                            label,
                            "PASS",
                            9,
                            START - 120,
                            (-10 if is_baseline else sample_time, value),
                        )
                    )
                if unrelated_cf_error and metric in {"skipped_queries", "cf_errors"}:
                    value = "cf_error" if metric == "skipped_queries" else "http_503"
                    if not is_baseline or known_baseline:
                        response.setdefault("timeSeries", []).append(
                            series(
                                label,
                                value,
                                2,
                                START - 2000,
                                (-10, 2) if is_baseline else (sample_time, 3),
                            )
                        )
                if unlogged_warm_metric == metric and not is_baseline:
                    value, observation = {
                        "cf_errors": ("http_503", 1),
                        "queries_total": ("WARNING", 1),
                        "deviation_fraction": ("WARNING", (1, 0.04, 1)),
                    }[metric]
                    response.setdefault("timeSeries", []).append(
                        series(label, value, 2, START - 2000, (sample_time, observation))
                    )
            return io.BytesIO(json.dumps(response).encode())

        real_wait = check.wait_for_outcomes

        def wait_with_clock(*args, **kwargs):
            return real_wait(*args, **kwargs, clock=clock, sleep=clock.sleep)

        argv = [f"--project={project}", f"--data-provider={DATA_PROVIDER}", f"--start={START}"]
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(check, "urlopen", serve),
            mock.patch.object(check.subprocess, "check_output", return_value="token"),
            mock.patch.object(check, "wait_for_outcomes", wait_with_clock),
        ):
            baseline = Path(tmp) / "baseline.json"
            with baseline.open("w") as stream, redirect_stdout(stream):
                self.assertEqual(check.main([*argv, "--capture-baseline"]), 0)
            argv.extend([f"--baseline={baseline}", "--timeout=120", "--settle=30"])
            if skip_only:
                argv += [
                    "--expect-result=SKIPPED",
                    f"--expect-skip-reason={skip}",
                    "--allow-skip-reason=ENTITY_NOT_FOUND",
                ]
                if exclude_requisitions is not None:
                    excluded = Path(tmp) / "excluded.json"
                    excluded.write_text(
                        json.dumps(
                            {
                                "outcomes": [
                                    {"requisition": requisition, "verdict": "PASS"}
                                    for requisition in exclude_requisitions
                                ]
                            }
                        )
                    )
                    argv.append(f"--exclude-requisitions={excluded}")
            else:
                manifest = Path(tmp) / "expected.json"
                manifest.write_text(json.dumps({"outcomes": manifest_outcomes}))
                argv.extend(
                    [
                        f"--expected-outcomes={manifest}",
                        "--expect-result=PASSED",
                        "--expect-verdict=PASS",
                    ]
                )
                if all_cases:
                    argv += [
                        "--expect-result=FAILED",
                        "--expect-result=SKIPPED",
                        "--expect-verdict=WARNING",
                        "--expect-verdict=FAIL",
                        f"--expect-skip-reason={skip}",
                    ]
            stream = io.StringIO()
            with redirect_stdout(stream):
                status = check.main(argv)

        self.assertEqual(len(queries[:5]), len(check.METRIC_LABELS))
        for query in queries[:5]:
            self.assertEqual(query["interval.startTime"], [check.rfc3339(START - 900)])
            self.assertEqual(query["interval.endTime"], [start])
        for query in queries[5:]:
            self.assertEqual(query["interval.startTime"], [start])
        for query in log_queries:
            self.assertEqual(
                query["resourceNames"],
                [
                    f"projects/{project}/locations/global/buckets/impression-validation-outcomes/views/impression-validation-test"
                ],
            )
        return status, stream.getvalue(), clock.now - START

    def test_snapshot_fails_before_any_monitoring_reads_when_the_log_view_is_unavailable(self):
        requests = []

        def deny_view(request, timeout):
            requests.append(request.full_url)
            body = io.BytesIO(b'{"error":{"message":"Log view not found"}}')
            raise HTTPError(request.full_url, 404, "Not Found", {}, body)

        with (
            mock.patch.object(check, "urlopen", deny_view),
            mock.patch.object(check.subprocess, "check_output", return_value="token"),
            self.assertRaisesRegex(
                RuntimeError, "Apply CMMS Terraform and roll out Results Fulfiller"
            ),
        ):
            check.main(
                [
                    "--project=halo-cmm-dev",
                    f"--data-provider={DATA_PROVIDER}",
                    f"--start={START}",
                    "--capture-baseline",
                ]
            )

        self.assertEqual(requests, ["https://logging.googleapis.com/v2/entries:list"])

    def test_waits_for_the_exact_requisition_even_if_another_pass_is_already_visible(self):
        def events(now):
            result = [self.event(self.WRONG_REQUISITION)]
            if now >= 90:
                result.append(self.event(self.REQUISITION))
            return result

        status, output, ended = self.run_check(events)
        self.assertEqual(status, 0, output)
        self.assertEqual(ended, 120)
        self.assertIn('"queries_total": {}', output)  # An unanchored count is not a delta.

    def test_in_window_metrics_and_another_requisitions_pass_do_not_satisfy_the_test(self):
        status, output, _ = self.run_check(
            lambda _: [self.event(self.WRONG_REQUISITION), self.event(self.REQUISITION, offset=-5)]
        )
        self.assertEqual(status, 1)
        self.assertIn(f"No validation event for {self.REQUISITION}", output)

    def test_retry_can_export_the_same_requisitions_outcome_on_another_worker(self):
        first_attempt = self.event(self.REQUISITION, worker=2, offset=30)
        retry = self.event(self.REQUISITION, worker=1, offset=45)
        status, output, _ = self.run_check(lambda _: [first_attempt, retry])
        self.assertEqual(status, 0, output)

    def test_a_retry_with_a_conflicting_verdict_still_fails(self):
        first_attempt = self.event(self.REQUISITION, worker=2, offset=30, verdict="WARNING")
        retry = self.event(self.REQUISITION, worker=1, offset=45)
        status, output, _ = self.run_check(lambda _: [first_attempt, retry])
        self.assertEqual(status, 1)
        self.assertIn("Conflicting validation outcomes", output)

    def test_matching_log_still_requires_independent_exports_from_its_worker(self):
        for overrides, problem in (
            ({"pass_histogram": False}, "deviation_fraction has no PASS"),
            ({"sample_time": 30}, "queries_total has no PASS export after the validation event"),
            ({"sample_worker": 2}, "queries_total has no PASS export after the validation event"),
        ):
            with self.subTest(overrides=overrides):
                status, output, _ = self.run_check(
                    lambda _: [self.event(self.REQUISITION)], **overrides
                )
                self.assertEqual(status, 1)
                self.assertIn(problem, output)

    def test_dedicated_rejects_a_pass_without_exact_match_even_with_a_zero_histogram(self):
        for exact_match in (False, None, "true", 1):
            with self.subTest(exact_match=exact_match):
                event = self.event(self.REQUISITION, exact_match=exact_match)
                status, output, _ = self.run_check(lambda _: [event])
                self.assertEqual(status, 1, output)
                self.assertIn(
                    f"PASS validation event for {self.REQUISITION} lacks exact_match=true", output
                )

    def test_an_exact_pass_does_not_hide_an_inexact_pass_for_the_same_requisition(self):
        events = [
            self.event(self.REQUISITION),
            self.event(self.REQUISITION, offset=48, exact_match=False),
        ]
        status, output, _ = self.run_check(lambda _: events)
        self.assertEqual(status, 1, output)
        self.assertIn(f"PASS validation event for {self.REQUISITION} lacks exact_match=true", output)

    def test_dedicated_exact_pass_accepts_a_shared_histogram_with_positive_deviation(self):
        events = [
            self.event(self.REQUISITION),
            self.event(self.WRONG_REQUISITION, exact_match=False),
        ]
        for known in (True, False):
            with self.subTest(known_baseline=known):
                status, output, _ = self.run_check(
                    lambda _: events, mean=0.01, known_baseline=known
                )
                self.assertEqual(status, 0, output)

    def test_dedicated_ignores_a_counter_histogram_mismatch_for_another_worker(self):
        status, output, _ = self.run_check(
            lambda _: [self.event(self.REQUISITION)], extra_anchored_mismatch=True
        )
        self.assertEqual(status, 0, output)

    def test_dedicated_accepts_a_histogram_export_with_a_different_baseline(self):
        status, output, _ = self.run_check(
            lambda _: [self.event(self.REQUISITION)],
            known_baseline=True,
            delayed_histogram_baseline=True,
            histogram_count=2,
        )
        self.assertEqual(status, 0, output)

    def test_dedicated_does_not_accept_an_empty_warm_histogram(self):
        status, output, _ = self.run_check(
            lambda _: [self.event(self.REQUISITION)], histogram_count=0
        )
        self.assertEqual(status, 1, output)
        self.assertIn("deviation_fraction has no PASS export", output)

    def test_dedicated_checks_all_four_exports_and_ignores_an_unrelated_cf_error(self):
        manifest = [
            {"requisition": f"{DATA_PROVIDER}/requisitions/{verdict}", "verdict": verdict}
            for verdict in ("PASS", "WARNING", "FAIL")
        ] + [
            {
                "requisition": f"{DATA_PROVIDER}/requisitions/skip-{i}",
                "verdict": "SKIPPED",
                "skip_reason": "FILTER_NOT_SUPPORTED",
            }
            for i in range(3)
        ]
        correct_events = [
            self.event(row["requisition"], verdict=row["verdict"], reason=row.get("skip_reason"))
            for row in manifest
        ]
        unrelated = self.event(self.WRONG_REQUISITION, verdict="SKIPPED", reason="cf_error")
        for missing in (
            None, "report_results", "queries_total", "deviation_fraction", "skipped_queries"
        ):
            with self.subTest(missing_metric=missing):
                status, output, _ = self.run_check(
                    lambda _: [*correct_events, unrelated],
                    manifest_outcomes=manifest,
                    known_baseline=True,
                    unrelated_cf_error=True,
                    missing_metric=missing,
                )
                self.assertEqual(status, int(missing is not None), output)
                if missing is not None:
                    self.assertRegex(output, rf"{missing} has no .* export")

    def test_dedicated_rejects_an_error_for_its_own_requisition_even_after_pass(self):
        correct = self.event(self.REQUISITION)
        error = self.event(self.REQUISITION, verdict="SKIPPED", reason="cf_error")
        status, output, _ = self.run_check(lambda _: [correct, error])
        self.assertEqual(status, 1, output)
        self.assertIn("Unexpected validation event for " + self.REQUISITION, output)
        self.assertIn("cf_error", output)

    def test_outcome_parser_accepts_the_shared_results_fulfiller_log_contract(self):
        fixture = (
            REPO_ROOT
            / "src/test/kotlin/org/wfanet/measurement/edpaggregator/resultsfulfiller"
            / "impression_validation_outcomes.txt"
        )
        entries = []
        for message in fixture.read_text().splitlines():
            entry = self.event(self.REQUISITION)
            entry["textPayload"] = "Dec 21 application log\nINFO: " + message
            entries.append(entry)
        with (
            mock.patch.object(check.subprocess, "check_output", return_value="token"),
            mock.patch.object(
                check, "urlopen", return_value=io.BytesIO(json.dumps({"entries": entries}).encode())
            ),
        ):
            events = [
                event
                for event, _, _ in check.Monitoring("test-project").outcome_events(
                    DATA_PROVIDER, START, START + 60
                )
            ]
        self.assertEqual(
            events,
            [
                {
                    "requisition": self.REQUISITION,
                    "data_provider": DATA_PROVIDER,
                    "verdict": verdict,
                    "exact_match": exact_match,
                }
                for verdict, exact_match in (
                    ("PASS", True), ("PASS", False), ("WARNING", False), ("FAIL", False)
                )
            ] + [
                {
                    "requisition": self.REQUISITION,
                    "data_provider": DATA_PROVIDER,
                    "verdict": "SKIPPED",
                    "skip_reason": "FILTER_NOT_SUPPORTED",
                },
            ],
        )

    def test_skip_only_cannot_ignore_an_unlogged_unexpected_metric_on_a_warm_worker(self):
        skip = self.event(self.REQUISITION, verdict="SKIPPED", reason="FILTER_NOT_SUPPORTED")
        for metric, label in (
            ("cf_errors", "http_503"),
            ("queries_total", "WARNING"),
            ("deviation_fraction", "WARNING"),
        ):
            with self.subTest(metric=metric):
                status, output, _ = self.run_check(
                    lambda _: [skip],
                    skip_only=True,
                    known_baseline=True,
                    unlogged_warm_metric=metric,
                )
                self.assertEqual(status, 1)
                self.assertIn(f"{metric} cannot rule out unexpected {label}", output)

    def test_dedicated_cli_rejects_a_manifest_missing_an_mrc_requisition(self):
        project = "halo-cmm-dev"
        skip = "FILTER_NOT_SUPPORTED"
        expected = [
            {"requisition": f"{DATA_PROVIDER}/requisitions/{label}", "verdict": label}
            for label in ("PASS", "WARNING", "FAIL")
        ] + [
            {
                "requisition": f"{DATA_PROVIDER}/requisitions/skip-{i}",
                "verdict": "SKIPPED",
                "skip_reason": skip,
            }
            for i in range(2)
        ]
        with tempfile.TemporaryDirectory() as tmp:
            manifest = Path(tmp) / "expected.json"
            manifest.write_text(json.dumps({"outcomes": expected}))
            snapshot = Path(tmp) / "baseline.json"
            snapshot.write_text(
                json.dumps(
                    {
                        "project": project,
                        "start": START,
                        "data_provider": DATA_PROVIDER,
                        "metrics": {metric: {} for metric in check.METRIC_LABELS},
                    }
                )
            )
            with self.assertRaisesRegex(ValueError, "Incomplete or inconsistent"):
                check.main(
                    [
                        f"--project={project}",
                        f"--data-provider={DATA_PROVIDER}",
                        f"--start={START}",
                        f"--baseline={snapshot}",
                        f"--expected-outcomes={manifest}",
                        "--expect-result=PASSED",
                        "--expect-result=FAILED",
                        "--expect-result=SKIPPED",
                        "--expect-verdict=PASS",
                        "--expect-verdict=WARNING",
                        "--expect-verdict=FAIL",
                        f"--expect-skip-reason={skip}",
                    ]
                )

    def test_skip_only_still_checks_metrics_and_rejects_a_cloud_function_error(self):
        skip = self.event(self.REQUISITION, verdict="SKIPPED", reason="FILTER_NOT_SUPPORTED")
        allowed = self.event(self.WRONG_REQUISITION, verdict="SKIPPED", reason="ENTITY_NOT_FOUND")
        options = {"skip_only": True, "known_baseline": True, "allow_entity_not_found": True}
        status, output, _ = self.run_check(lambda _: [skip, allowed], **options)
        self.assertEqual(status, 0, output)

        status, output, _ = self.run_check(lambda _: [allowed], **options)
        self.assertEqual(status, 1, output)
        self.assertIn("has no FILTER_NOT_SUPPORTED", output)

        error = self.event(
            f"{DATA_PROVIDER}/requisitions/errored", verdict="SKIPPED", reason="cf_error"
        )
        status, output, _ = self.run_check(lambda _: [skip, allowed, error], **options)
        self.assertEqual(status, 1)
        self.assertIn("cf_error", output)

    def test_skip_only_ignores_the_excluded_requisitions_of_a_test_running_alongside(self):
        skip = self.event(self.REQUISITION, verdict="SKIPPED", reason="FILTER_NOT_SUPPORTED")
        other = [
            self.event(f"{DATA_PROVIDER}/requisitions/other-{verdict}", verdict=verdict, worker=3)
            for verdict in ("PASS", "WARNING", "FAIL")
        ]
        options = {"skip_only": True, "known_baseline": True, "other_test_metrics": True}

        status, output, _ = self.run_check(lambda _: [skip, *other], **options)
        self.assertEqual(status, 1, output)
        self.assertIn("unexpected", output)

        status, output, _ = self.run_check(
            lambda _: [skip, *other],
            exclude_requisitions=[event_requisition(event) for event in other],
            **options,
        )
        self.assertEqual(status, 0, output)

    def test_excluding_requisitions_does_not_hide_an_unexpected_verdict_of_another(self):
        skip = self.event(self.REQUISITION, verdict="SKIPPED", reason="FILTER_NOT_SUPPORTED")
        excluded = self.event(f"{DATA_PROVIDER}/requisitions/other-PASS", worker=3)
        stray = self.event(f"{DATA_PROVIDER}/requisitions/stray", verdict="WARNING", worker=3)
        status, output, _ = self.run_check(
            lambda _: [skip, excluded, stray],
            skip_only=True,
            known_baseline=True,
            other_test_metrics=True,
            exclude_requisitions=[event_requisition(excluded)],
        )
        self.assertEqual(status, 1, output)
        self.assertIn("queries_total has unexpected WARNING", output)

    def test_exclude_requisitions_is_rejected_with_expected_outcomes(self):
        with tempfile.TemporaryDirectory() as tmp, redirect_stderr(io.StringIO()):
            outcomes = Path(tmp) / "outcomes.json"
            outcomes.write_text(json.dumps({"outcomes": []}))
            with self.assertRaises(SystemExit):
                check.main(
                    [
                        "--project=halo-cmm-dev",
                        f"--data-provider={DATA_PROVIDER}",
                        f"--start={START}",
                        f"--baseline={outcomes}",
                        f"--expected-outcomes={outcomes}",
                        f"--exclude-requisitions={outcomes}",
                        "--expect-result=SKIPPED",
                    ]
                )


def event_requisition(entry):
    """Returns the requisition of an outcome log entry."""
    return json.loads(entry["textPayload"].partition(check.OUTCOME_MARKER)[2])["requisition"]


if __name__ == "__main__":
    unittest.main()
