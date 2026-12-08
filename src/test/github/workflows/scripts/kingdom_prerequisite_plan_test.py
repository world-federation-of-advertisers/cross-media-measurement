# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Test the early Terraform plan's scope and executed command line."""

import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[5]
HELPER = ROOT / ".github/workflows/scripts/check-kingdom-prerequisite-plan.py"
WORKFLOW = ROOT / ".github/workflows/terraform-cmms-v2.yml"
SPEC = importlib.util.spec_from_file_location("capacity_plan", HELPER)
CAPACITY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CAPACITY)
POOL = "module.kingdom_default_node_pool.google_container_node_pool.node_pool"
SCHEMA_READER = (
    "module.kingdom.google_spanner_database_iam_member.kingdom_schema_reader"
)


def plan(*changes):
    return {"format_version": "1.2", "resource_changes": list(changes)}


def change(address, actions):
    return {"address": address, "change": {"actions": actions}}


class KingdomCapacityPlanTest(unittest.TestCase):

    def test_accepts_node_pool_and_its_infrastructure_dependencies(self):
        for address in (
            POOL,
            "module.kingdom_cluster.google_container_cluster.cluster",
            "module.common.google_service_account.gke_cluster",
            "module.common.google_kms_crypto_key.k8s",
            "module.common.google_kms_key_ring.key_ring",
            "google_spanner_instance.spanner_instance",
            "module.kingdom.google_spanner_database.kingdom",
            "module.kingdom.google_project_iam_custom_role.kingdom_schema_reader[0]",
            SCHEMA_READER + "[0]",
        ):
            for action in ("create", "update", "no-op"):
                with self.subTest(address=address, action=action):
                    CAPACITY.verify(plan(change(address, [action])))

    def test_accepts_no_changes_and_read_only_dependencies(self):
        CAPACITY.verify(plan())
        CAPACITY.verify(plan(change("data.google_project.project", ["read"])))
        CAPACITY.verify(plan(change("module.other.resource", ["no-op"])))

    def test_rejects_application_changes(self):
        for address in (
            "module.requisition_fetcher.google_cloudfunctions2_function.function",
            "module.results_fulfiller.google_compute_instance_group_manager.manager",
            "module.reporting.google_sql_database_instance.postgres",
            "module.other.google_container_node_pool.node_pool",
            "module.common.google_service_account.operator",
        ):
            with self.subTest(address=address):
                with self.assertRaisesRegex(ValueError, "full post-API"):
                    CAPACITY.verify(plan(change(address, ["update"])))

    def test_rejects_deleting_or_replacing_even_the_targeted_pool(self):
        for actions in (["delete"], ["delete", "create"], ["create", "delete"]):
            with self.subTest(actions=actions):
                with self.assertRaisesRegex(ValueError, "full post-API"):
                    CAPACITY.verify(plan(change(POOL, actions)))

    def test_schema_read_permission_does_not_apply_schema_changes(self):
        database = change(
            "module.kingdom.google_spanner_database.kingdom", ["update"]
        )
        database["change"]["before"] = {"ddl": []}
        database["change"]["after"] = {
            "ddl": ["CREATE TABLE Unrelated (Id INT64) PRIMARY KEY (Id)"]
        }
        with self.assertRaisesRegex(ValueError, "startup migrator"):
            CAPACITY.verify(plan(database))

    def test_rejects_failed_or_malformed_plans(self):
        for value in ({}, [], {"format_version": "1.2", "errored": True}):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    CAPACITY.verify(value)

    def test_cli_stops_unsafe_plan_before_apply(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "plan.json"
            source.write_text(
                json.dumps(plan(change(POOL, ["delete", "create"])))
            )
            applied = root / "applied"
            result = subprocess.run(
                [
                    "bash",
                    "-e",
                    "-c",
                    'python3 "$1" "$2"\ntouch "$3"',
                    "capacity-test",
                    str(HELPER),
                    str(source),
                    str(applied),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=5,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("::error::", result.stderr)
            self.assertFalse(applied.exists())

    def run_plan(self, node_pool_only):
        source = WORKFLOW.read_text()
        section = source.split("    - name: terraform plan\n", 1)[1].split(
            "\n    - name:", 1
        )[0]
        script = textwrap.dedent(section.split("      run: |\n", 1)[1])
        # Supply representative workflow outputs; only shell behavior is under test.
        script = re.sub(r"\$\{\{.*?\}\}", "fixture", script)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            terraform = root / "terraform"
            terraform.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                'with open(os.environ["ARGUMENT_LOG"], "w") as stream:\n'
                "    json.dump(sys.argv[1:], stream)\n"
            )
            terraform.chmod(0o755)
            log = root / "args.json"
            env = {
                key: "fixture"
                for key in re.findall(r"\$([A-Z][A-Z_0-9]*)", script)
            }
            result = subprocess.run(
                [
                    "bash",
                    "--noprofile",
                    "--norc",
                    "-e",
                    "-o",
                    "pipefail",
                    "-c",
                    script,
                ],
                env={
                    **os.environ,
                    **env,
                    "PATH": str(root) + os.pathsep + os.environ["PATH"],
                    "KINGDOM_PREREQUISITES_ONLY": str(node_pool_only).lower(),
                    "ARGUMENT_LOG": str(log),
                },
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(log.read_text())

    def test_capacity_plan_has_exact_target_and_full_plan_is_untargeted(self):
        early = self.run_plan(True)
        full = self.run_plan(False)
        targets = ["-target=" + POOL, "-target=" + SCHEMA_READER]
        self.assertEqual(
            [arg for arg in early if arg.startswith("-target=")], targets
        )
        self.assertFalse(any(arg.startswith("-target=") for arg in full))
        self.assertEqual([arg for arg in early if arg not in targets], full)
        self.assertEqual(full[0], "plan")
        self.assertIn("-out=tfplan", full)
        self.assertIn("-input=false", full)

    def test_scope_check_is_between_plan_and_apply(self):
        source = WORKFLOW.read_text()
        self.assertLess(
            source.index("- name: terraform plan"),
            source.index("- name: Check Kingdom prerequisite plan scope"),
        )
        self.assertLess(
            source.index("- name: Check Kingdom prerequisite plan scope"),
            source.index("- name: terraform apply"),
        )
        guard = source.split(
            "- name: Check Kingdom prerequisite plan scope", 1
        )[1].split("\n    - name:", 1)[0]
        self.assertIn("inputs.kingdom-prerequisites-only", guard)
        self.assertIn("check-kingdom-prerequisite-plan.py", guard)
        self.assertIn("terraform show -json tfplan", guard)


if __name__ == "__main__":
    unittest.main()
