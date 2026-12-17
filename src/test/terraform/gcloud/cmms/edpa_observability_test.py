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

"""Assert the alert channels in the mocked CMMS Terraform test plans.

Initialize the CMMS module with `terraform init -backend=false` first.
TERRAFORM_BIN can select the Terraform executable.
"""

import json
import os
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[5]
TERRAFORM = os.environ.get("TERRAFORM_BIN", "terraform")
CMMS = ROOT / "src/main/terraform/gcloud/cmms"
EDPA = "module.edp_aggregator."
POLICY = "google_monitoring_alert_policy."
CHANNEL = "projects/halo-cmm-dev/notificationChannels/"
LEGACY = {
    POLICY + "dashboard_compliance_failures[0]": [CHANNEL + "4567"],
    EDPA + POLICY + "data_availability_cleanup_queue": [CHANNEL + "2345"],
    EDPA + POLICY + "data_availability_cleanup_failed_work_item": [CHANNEL + "2345"],
    **{
        EDPA + f"module.{name}." + POLICY + "dlq_alert": []
        for name in ("data_watcher_cloud_function", "data_watcher_delete_cloud_function")
    },
    **{
        EDPA + POLICY + f'vid_labeling_healing["{name}"]': [CHANNEL + "3456"]
        for name in (
            "approval_pending", "manifest_mismatch", "needs_attention",
            "out_of_retention", "stalled",
        )
    },
    **{
        EDPA + "module.vid_labeling_availability_monitoring."
        + POLICY + f'availability["{name}"]': [CHANNEL + "3456"]
        for name in (
            "availability_monitoring_errors", "availability_publication_age",
            "failed_availability_executions", "pending_availability_age",
            "terminal_availability_failures",
        )
    },
    **{
        EDPA + 'module.vid_labeling_dispatch_monitoring["dispatch"].'
        + POLICY + f'dispatch["{name}"]': [CHANNEL + "3456"]
        for name in ("failed", "retry_exhausted")
    },
}


class EdpaObservabilityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The HCL fixture owns the mocked inputs. Terraform emits the plan JSON
        # so we can inspect nested policy resources without exposing module outputs.
        result = subprocess.run(
            [
                TERRAFORM, f"-chdir={CMMS}", "test", "-no-color", "-json", "-verbose",
                "-filter=tests/edpa_observability.tftest.hcl", "-var-file=envs/dev.tfvars",
            ],
            capture_output=True,
            text=True,
        )
        events = [json.loads(line) for line in result.stdout.splitlines()]
        if result.returncode:
            diagnostics = [
                f"{d['summary']}: {d['detail']}"
                for event in events
                if (d := event.get("diagnostic")) and d["severity"] == "error"
            ]
            raise RuntimeError("\n".join([result.stderr, *diagnostics]))
        cls.plans = {
            event["@testrun"]: {
                resource["address"]: resource["change"]["after"]
                for resource in event["test_plan"]["resource_changes"]
                if resource["type"] == "google_monitoring_alert_policy"
            }
            for event in events
            if event["type"] == "test_plan"
        }

    def test_existing_policy_routes(self):
        for run, expected in (
            ("legacy", LEGACY),
            ("routed", dict.fromkeys(LEGACY, [CHANNEL + "1234"])),
            ("opt_out", dict.fromkeys(LEGACY, [])),
        ):
            with self.subTest(run=run):
                self.assertEqual(self.plans[run].keys(), expected.keys())
                for address, channels in expected.items():
                    with self.subTest(address=address):
                        self.assertEqual(
                            self.plans[run][address]["notification_channels"], channels
                        )

    def test_function_policy_activation(self):
        address = EDPA + POLICY + 'edpa_function_and_job["availability_spurious_deletions"]'
        self.assertIs(self.plans["function_policies_default"][address]["enabled"], False)
        self.assertIs(self.plans["function_policies_enabled"][address]["enabled"], True)

    def test_worker_policy_activation(self):
        address = EDPA + POLICY + 'edpa_worker_and_infrastructure["work_item_abandoned_replacement"]'
        self.assertIs(self.plans["worker_policies_default"][address]["enabled"], False)
        self.assertIs(self.plans["worker_policies_enabled"][address]["enabled"], True)


if __name__ == "__main__":
    unittest.main()
