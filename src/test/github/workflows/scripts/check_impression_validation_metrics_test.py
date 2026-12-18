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
        return self.read(metric)

    def nonzero_means(self, metric, group_by, start, end, data_provider=None):
        return self.read("nonzero_deviation")

    def read(self, key):
        index = min(self.calls // len(reading()), len(self.readings) - 1)
        self.calls += 1
        return self.readings[index][key]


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

    def test_counts_sums_deltas_by_label_for_the_data_provider(self):
        pages = [
            {
                "timeSeries": [
                    {
                        "metric": {"labels": {"edp_validation_skip_reason": "FILTER_NOT_SUPPORTED"}},
                        "points": [{"value": {"int64Value": "2"}}],
                    }
                ],
                "nextPageToken": "next",
            },
            {
                "timeSeries": [
                    {
                        "metric": {"labels": {"edp_validation_skip_reason": "FILTER_NOT_SUPPORTED"}},
                        "points": [{"value": {"int64Value": "1"}}],
                    },
                    {
                        "metric": {"labels": {"edp_validation_skip_reason": "cf_error"}},
                        "points": [{"value": {"int64Value": "0"}}],
                    },
                ]
            },
        ]
        requests = []

        def urlopen(request, timeout):
            requests.append(request)
            return io.BytesIO(json.dumps(pages[len(requests) - 1]).encode())

        monitoring = self.monitoring()
        with mock.patch.object(check, "urlopen", urlopen):
            counts = monitoring.counts(
                "skipped_queries", "edp_validation_skip_reason", START, START + 600, DATA_PROVIDER
            )

        self.assertEqual(counts, {"FILTER_NOT_SUPPORTED": 3})
        query = parse_qs(urlparse(requests[0].full_url).query)
        self.assertEqual(
            query["filter"],
            [
                'metric.type="workload.googleapis.com/edp_validation.skipped_queries"'
                ' AND metric.labels.edp_validation_data_provider="dataProviders/meta"'
            ],
        )
        self.assertEqual(query["interval.startTime"], ["1970-01-12T13:46:40Z"])
        self.assertEqual(query["aggregation.alignmentPeriod"], ["600s"])
        self.assertEqual(query["aggregation.perSeriesAligner"], ["ALIGN_DELTA"])
        self.assertEqual(
            query["aggregation.groupByFields"], ["metric.labels.edp_validation_skip_reason"]
        )
        self.assertEqual(requests[0].get_header("Authorization"), "Bearer token")
        self.assertEqual(parse_qs(urlparse(requests[1].full_url).query)["pageToken"], ["next"])

    def test_counts_distribution_observations(self):
        page = {
            "timeSeries": [
                {
                    "metric": {"labels": {"edp_validation_verdict": "WARNING"}},
                    "points": [{"value": {"distributionValue": {"count": "1", "mean": 0.05}}}],
                }
            ]
        }
        monitoring = self.monitoring()
        with mock.patch.object(
            check, "urlopen", lambda request, timeout: io.BytesIO(json.dumps(page).encode())
        ):
            counts = monitoring.counts(
                "deviation_fraction", "edp_validation_verdict", START, START + 60, DATA_PROVIDER
            )

        self.assertEqual(counts, {"WARNING": 1})

    def test_nonzero_means_returns_only_nonzero_distribution_means(self):
        page = {
            "timeSeries": [
                {
                    "metric": {"labels": {"edp_validation_verdict": "PASS"}},
                    "points": [{"value": {"distributionValue": {"count": "2"}}}],
                },
                {
                    "metric": {"labels": {"edp_validation_verdict": "WARNING"}},
                    "points": [{"value": {"distributionValue": {"count": "1", "mean": 0.05}}}],
                },
            ]
        }
        monitoring = self.monitoring()
        with mock.patch.object(
            check, "urlopen", lambda request, timeout: io.BytesIO(json.dumps(page).encode())
        ):
            means = monitoring.nonzero_means(
                "deviation_fraction", "edp_validation_verdict", START, START + 60, DATA_PROVIDER
            )

        self.assertEqual(means, {"WARNING": [0.05]})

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
