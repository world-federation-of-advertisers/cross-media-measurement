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
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
from unittest import mock
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[5]
SPEC = importlib.util.spec_from_file_location(
    "check_impression_scrub_upgrade",
    ROOT
    / ".github/workflows/scripts/update-cmms/check_impression_scrub_upgrade.py",
)
upgrade = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(upgrade)

RAW_OPERATION = "e0a0e671-78af-4e20-8db0-3a7943ce65ed"
RANK_OPERATION = "76366de1-cd8b-44d5-9374-47f9d368e27c"


class SpannerService:
    """Replays the Spanner REST resources used by the workflow."""

    def __init__(self, *, instance=True, work_db=True, preview_schema=True):
        self.instance = instance
        self.databases = {"edp-aggregator": []}
        if work_db:
            self.databases["secure-computation"] = ["WorkItems"]
        if preview_schema:
            self.databases["edp-aggregator"] = [
                "ImpressionScrubPublication",
                "VidLabelingEvictionFence",
                "ActiveImpressionDeletions",
            ]
        self.counts = {"work": "0", "publication": "0", "fence": "0"}
        self.active_deletion = None
        self.operations = {"publication": [], "fence": []}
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
            exists = (
                database in self.databases
                if "/databases/" in path
                else self.instance
            )
            if self.deny or not exists:
                code, status = (
                    (403, "PERMISSION_DENIED")
                    if self.deny
                    else (404, "NOT_FOUND")
                )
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
            assert payload["transaction"] == {
                "singleUse": {"readOnly": {"strong": True}}
            }
            sql = payload["sql"]
            if "INFORMATION_SCHEMA.TABLES" in sql:
                return self.rows("table_name", self.databases[database])
            if "FROM ActiveImpressionDeletions" in sql:
                assert database == "edp-aggregator"
                self.queries["active"] = sql
                ids = [self.active_deletion] if self.active_deletion else []
                return self.rows("deletion_id", ids)
            for table, key, db in (
                ("WorkItems", "work", "secure-computation"),
                ("ImpressionScrubPublication", "publication", "edp-aggregator"),
                ("VidLabelingEvictionFence", "fence", "edp-aggregator"),
            ):
                if f"FROM {table}" in sql:
                    assert db == database
                    self.queries[key] = sql
                    remaining = self.counts[key]
                    if self.operations.get(key):
                        remaining = str(
                            sum(
                                f"'{entry}'" not in sql
                                for entry in self.operations[key]
                            )
                        )
                    return self.rows("remaining", [remaining])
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

    def run_check(self, service, *, resume=False):
        args = ["check", "--project", "demo", "--instance", "preview"]
        if resume:
            args.append("--resume-synthetic-deletion")
        with (
            mock.patch.object(upgrade, "urlopen", service),
            mock.patch.object(
                subprocess, "check_output", return_value="mock-auth\n"
            ),
            mock.patch.object(upgrade.sys, "argv", args),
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
                    service.deleted_sessions,
                    {"secure-computation", "edp-aggregator"},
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
        self.assertEqual(
            set(service.queries), {"work", "active", "publication", "fence"}
        )
        self.assertIn("CommitTime IS NULL", service.queries["publication"])
        self.assertIn("State NOT IN (3, 4)", service.queries["work"])

    def test_normal_rollout_blocks_an_active_deletion_before_publication(self):
        service = SpannerService()
        service.active_deletion = "deletion-a"

        status, output = self.run_check(service)
        self.assertEqual(status, 1)
        self.assertIn("1 active synthetic deletion request", output)
        self.assertIn(
            "DataProviderResourceId = 'edpa-scrub-cloud-fixture'",
            service.queries["active"],
        )
        self.assertEqual(self.run_check(service, resume=True)[0], 0)

    def test_recovery_allows_the_active_fixture_journal_and_fence(self):
        service = SpannerService()
        service.active_deletion = "deletion-a"
        service.operations["publication"] = [RAW_OPERATION, RANK_OPERATION]
        service.operations["fence"] = [RAW_OPERATION]
        self.assertEqual(self.run_check(service)[0], 1)
        self.assertEqual(self.run_check(service, resume=True)[0], 0)
        for key in ("active", "publication", "fence"):
            self.assertIn(
                "DataProviderResourceId = 'edpa-scrub-cloud-fixture'",
                service.queries[key],
            )

    def test_recovery_blocks_legacy_work_and_records_outside_the_active_deletion(
        self,
    ):
        service = SpannerService()
        service.active_deletion = "deletion-a"
        service.counts["work"] = "1"
        service.operations["publication"] = [RAW_OPERATION, "unowned"]
        service.operations["fence"] = ["unowned"]
        status, output = self.run_check(service, resume=True)
        self.assertEqual(status, 1)
        for message in (
            "1 unfinished legacy deletion WorkItem",
            "1 unfinished preview file publication",
            "1 active preview provider fence",
        ):
            self.assertIn(message, output)

    def test_recovery_without_an_active_fixture_deletion_still_blocks_a_fence(
        self,
    ):
        service = SpannerService()
        service.operations["fence"] = [RANK_OPERATION]
        status, output = self.run_check(service, resume=True)
        self.assertEqual(status, 1)
        self.assertIn("active preview provider fence", output)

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


class SyntheticDeletionWorkflowTest(unittest.TestCase):

    def select_test(
        self, *, apply=True, resume=False, fixture_enabled=True, scale_files="0"
    ):
        workflow = (ROOT / ".github/workflows/update-cmms.yml").read_text()
        select_step = workflow.split(
            "    - name: Select the synthetic deletion test\n", 1
        )[1]
        selection = select_step.split("      run: |\n", 1)[1].split(
            "\n\n  ", 1
        )[0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "output"
            config = root / ".github/env-configs/dev/cmms.json"
            config.parent.mkdir(parents=True)
            config.write_text(
                json.dumps({
                    "IMPRESSION_DELETION_FIXTURE_ENABLED": (
                        str(fixture_enabled).lower()
                    ),
                })
            )
            result = subprocess.run(
                ["bash", "-c", textwrap.dedent(selection)],
                cwd=root,
                env={
                    **os.environ,
                    "APPLY": str(apply).lower(),
                    "RESUME_SYNTHETIC_DELETION": str(resume).lower(),
                    "RUN_TESTS": "true",
                    "RUN_DEV_DELETION_TEST": "false",
                    "SCALE_FILES": scale_files,
                    "TARGET_ENVIRONMENT": "dev",
                    "GITHUB_OUTPUT": str(output),
                },
                capture_output=True,
                text=True,
                check=False,
            )
            return (
                result.returncode,
                output.read_text() if output.exists() else "",
            )

    def test_recovery_skips_the_new_synthetic_deletion(self):
        self.assertEqual(self.select_test(), (0, "enabled=true\n"))
        self.assertEqual(self.select_test(resume=True), (0, "enabled=false\n"))

    def test_recovery_keeps_the_scale_profile_without_starting_a_new_benchmark(
        self,
    ):
        self.assertEqual(
            self.select_test(scale_files="500"), (0, "enabled=true\n")
        )
        self.assertEqual(
            self.select_test(resume=True, scale_files="500"),
            (0, "enabled=false\n"),
        )

    def test_recovery_requires_an_apply_and_an_enabled_fixture(self):
        self.assertNotEqual(self.select_test(resume=True, apply=False)[0], 0)
        self.assertNotEqual(
            self.select_test(resume=True, fixture_enabled=False)[0], 0
        )


if __name__ == "__main__":
    unittest.main()
