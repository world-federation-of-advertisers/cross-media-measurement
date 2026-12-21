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

import io
import json
from pathlib import Path
import sys
import unittest
from unittest import mock
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[5] / ".github/workflows/scripts"))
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

    def counts(self, metric, group_by, start, end, data_provider=None):
        return self.read(metric)[0]

    def deviation_summary(self, start, end, data_provider):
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
                    "timeSeries": [
                        series(check.VERDICT_LABEL, "FAIL", 2, START + 180, (240, 1))
                    ]
                }
            else:
                key = (query["interval.endTime"][0], query.get("pageToken", [""])[0])
                response = pages[key]
            return io.BytesIO(json.dumps(response).encode())

        return mock.patch.object(check, "urlopen", urlopen)

    def test_counts_first_verdict_on_a_worker_that_started_before_the_test(self):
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
            counts = monitoring.counts(
                "queries_total", check.VERDICT_LABEL, START, end, DATA_PROVIDER
            )

        self.assertEqual(counts, {"PASS": 1, "WARNING": 1, "FAIL": 1})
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
        baseline = parse_qs(urlparse(self.requests[1].full_url).query)
        self.assertEqual(baseline["filter"], query["filter"])
        self.assertEqual(baseline["interval.startTime"], [check.rfc3339(warm)])
        self.assertEqual(baseline["interval.endTime"], [check.rfc3339(START)])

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
            counts = monitoring.counts("skipped_queries", r, START, end, DATA_PROVIDER)
        # Worker 1: 5 - 4, then 1 after reset. Worker 2: 12 - 10.
        self.assertEqual(counts, {"FILTER_NOT_SUPPORTED": 4, "validation_error": 1})
        self.assertEqual(
            parse_qs(urlparse(self.requests[1].full_url).query)["pageToken"], ["next"]
        )
        self.assertEqual(
            parse_qs(urlparse(self.requests[3].full_url).query)["pageToken"], ["baseline"]
        )

    def test_collect_reads_the_same_deviation_snapshot_for_both_checks(self):
        end = START + 60
        warm = START - 120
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
            return {"timeSeries": [series(verdict, "PASS", 1, warm, (25, sample))]}

        monitoring = self.monitoring()
        with mock.patch.object(monitoring, "list_time_series", list_time_series):
            first = check.collect(monitoring, DATA_PROVIDER, START, end)
            self.assertEqual(first["deviation_fraction"], {"PASS": 1})
            self.assertEqual(first["nonzero_deviation"], {})

            second = check.collect(monitoring, DATA_PROVIDER, START, end + 30)
            self.assertEqual(second["deviation_fraction"], {"PASS": 2})
            self.assertEqual(second["nonzero_deviation"], {"PASS": [0.03125]})

        self.assertEqual(in_window_reads, [check.rfc3339(end), check.rfc3339(end + 30)])
        self.assertEqual(baseline_reads, [check.rfc3339(warm)] * 2)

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
                        self.monitoring().counts(
                            "queries_total", check.VERDICT_LABEL, START, end, DATA_PROVIDER
                        )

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


if __name__ == "__main__":
    unittest.main()
