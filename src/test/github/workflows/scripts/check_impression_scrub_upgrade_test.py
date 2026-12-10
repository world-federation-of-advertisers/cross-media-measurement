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

import importlib.util
import io
import json
from pathlib import Path
import subprocess
import unittest
from unittest import mock
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[5]
SPEC = importlib.util.spec_from_file_location(
    "check_impression_scrub_upgrade",
    ROOT / ".github/workflows/scripts/update-cmms/check_impression_scrub_upgrade.py",
)
upgrade = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(upgrade)


class SpannerService:
    """Replays the Spanner REST resources used by the workflow."""

    def __init__(self, *, instance=True, work_db=True, preview_schema=True):
        self.instance = instance
        self.databases = {"edp-aggregator": []}
        if work_db:
            self.databases["secure-computation"] = ["WorkItems"]
        if preview_schema:
            self.databases["edp-aggregator"] = [
                "ImpressionScrubPublication", "VidLabelingEvictionFence",
            ]
        self.counts = {"work": "0", "publication": "0", "fence": "0"}
        self.queries = {}
        self.deleted_sessions = set()
        self.deny = False

    def __call__(self, request, *, timeout):
        assert request.get_header("Authorization") == "Bearer mock-auth"
        assert request.full_url.startswith("https://spanner.googleapis.com/v1/")
        path = request.full_url.split("/v1/", 1)[1]
        database = path.split("/databases/")[-1].split("/")[0]
        method = request.get_method()
        if method == "GET":
            exists = database in self.databases if "/databases/" in path else self.instance
            if self.deny or not exists:
                code, status = (403, "PERMISSION_DENIED") if self.deny else (404, "NOT_FOUND")
                error = self.result({"error": {"status": status}})
                raise HTTPError(request.full_url, code, status, {}, error)
            return self.result({"name": path})
        if method == "DELETE" and "/sessions/" in path:
            self.deleted_sessions.add(database)
            return self.result({})
        if method == "POST" and path.endswith("/sessions"):
            return self.result({"name": path + "/mock-session"})
        if method == "POST" and path.endswith(":executeSql"):
            payload = json.loads(request.data)
            assert payload["transaction"] == {"singleUse": {"readOnly": {"strong": True}}}
            sql = payload["sql"]
            if "INFORMATION_SCHEMA.TABLES" in sql:
                return self.rows("table_name", self.databases[database])
            for table, key, db in (
                ("WorkItems", "work", "secure-computation"),
                ("ImpressionScrubPublication", "publication", "edp-aggregator"),
                ("VidLabelingEvictionFence", "fence", "edp-aggregator"),
            ):
                if f"FROM {table}" in sql:
                    assert db == database
                    self.queries[key] = sql
                    return self.rows("remaining", [self.counts[key]])
        raise AssertionError(f"Unexpected {method} {path}")

    @staticmethod
    def result(body):
        return io.BytesIO(json.dumps(body).encode())

    def rows(self, column, values):
        result = {"metadata": {"rowType": {"fields": [{"name": column}]}}}
        if values:
            result["rows"] = [[value] for value in values]
        return self.result(result)


class CheckImpressionScrubUpgradeTest(unittest.TestCase):
    def run_check(self, service):
        with (
            mock.patch.object(upgrade, "urlopen", service),
            mock.patch.object(subprocess, "check_output", return_value="mock-auth\n"),
            mock.patch.object(
                upgrade.sys, "argv", ["check", "--project", "demo", "--instance", "preview"]
            ),
            mock.patch.object(upgrade.sys, "stdout", io.StringIO()) as out,
            mock.patch.object(upgrade.sys, "stderr", io.StringIO()) as err,
        ):
            status = upgrade.main()
            return status, out.getvalue() + err.getvalue()

    def test_fresh_install_with_no_instance(self):
        service = SpannerService(instance=False)
        self.assertEqual(self.run_check(service)[0], 0)
        self.assertFalse(service.queries)

    def test_existing_environment_without_preview_schema(self):
        service = SpannerService(preview_schema=False)
        self.assertEqual(self.run_check(service)[0], 0)
        self.assertEqual(set(service.queries), {"work"})

    def test_blocks_each_kind_of_outstanding_work(self):
        for key, message in (
            ("work", "unfinished legacy deletion WorkItem"),
            ("publication", "unfinished preview file publication"),
            ("fence", "active preview provider fence"),
        ):
            with self.subTest(key=key):
                service = SpannerService()
                service.counts[key] = "1"
                status, output = self.run_check(service)
                self.assertEqual(status, 1)
                self.assertIn(message, output)
                self.assertEqual(
                    service.deleted_sessions, {"secure-computation", "edp-aggregator"}
                )

    def test_missing_work_database_does_not_hide_unfinished_metadata(self):
        service = SpannerService(work_db=False)
        service.counts["publication"] = "2"
        status, output = self.run_check(service)
        self.assertEqual(status, 1)
        self.assertIn("2 unfinished preview file publication", output)

    def test_drained_preview_passes(self):
        service = SpannerService()
        self.assertEqual(self.run_check(service)[0], 0)
        self.assertEqual(set(service.queries), {"work", "publication", "fence"})
        self.assertIn("CommitTime IS NULL", service.queries["publication"])
        self.assertIn("State NOT IN (3, 4)", service.queries["work"])

    def test_permission_error_fails_closed(self):
        service = SpannerService()
        service.deny = True
        status, output = self.run_check(service)
        self.assertEqual(status, 1)
        self.assertIn("Could not verify", output)
        self.assertIn("403", output)

    def test_malformed_count_fails_closed(self):
        service = SpannerService()
        service.counts["work"] = True
        self.assertEqual(self.run_check(service)[0], 1)


if __name__ == "__main__":
    unittest.main()
