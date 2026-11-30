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

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[5] / ".github/workflows/scripts/k8s_rollout_diagnostics.py"
FAKE = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
with open(os.environ["CALLS"], "a") as out:
    out.write(json.dumps(args) + "\\n")
data = json.loads(Path(os.environ["DATA"]).read_text())
if data.get("fail") in args:
    print("read forbidden", file=sys.stderr)
    sys.exit(4)
if "logs" in args:
    print("schema migration rejected")
else:
    resource = args[args.index("get") + 1]
    if resource == "pod":
        name = args[args.index("get") + 2]
        pod = next(p for p in data["additional_pods"] if p["metadata"]["name"] == name)
        pod["metadata"]["uid"] = data.get("verified_uid", pod["metadata"]["uid"])
        print(json.dumps(pod))
        sys.exit(0)
    if resource == "pods" and "--field-selector" in args:
        name = args[args.index("--field-selector") + 1].removeprefix("metadata.name=")
        items = [pod for pod in data.get("additional_pods", []) if pod["metadata"]["name"] == name]
    else:
        items = data[resource]
    print(json.dumps({"items": items}))
"""


class RolloutDiagnosticsTest(unittest.TestCase):
    def fixture(self):
        return {
            "deployments": [{
                "metadata": {"name": "edpa", "uid": "deployment-1"},
                "spec": {
                    "selector": {"matchLabels": {"app": "edpa-app"}},
                    "template": {"spec": {"containers": [{
                        "env": [{"name": "PASSWORD", "value": "SECRET_FROM_ENV"}]
                    }]}},
                },
                "status": {"conditions": [{"reason": "ProgressDeadlineExceeded", "status": "False"}]},
            }],
            "replicasets": [{"metadata": {"name": "edpa-rs", "uid": "rs-1"}, "status": {}}],
            "pods": [{
                "metadata": {"name": "edpa-pod", "uid": "pod-1"},
                "status": {
                    "phase": "Pending",
                    "initContainerStatuses": [{
                        "name": "update-schema", "restartCount": 2,
                        "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                        "lastState": {"terminated": {"exitCode": 1, "reason": "Error"}},
                    }],
                    "containerStatuses": [{
                        "name": "internal-api", "restartCount": 0,
                        "state": {"waiting": {"reason": "PodInitializing"}},
                    }],
                },
            }],
            "events": [
                {"involvedObject": {"uid": "pod-1"}, "reason": "BackOff", "message": "schema retry"},
                {"involvedObject": {"uid": "rs-1"}, "reason": "FailedCreate", "message": "quota"},
                {"involvedObject": {"uid": "unrelated"}, "message": "UNRELATED_EVENT"},
            ],
        }

    def invoke(self, data):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        fake = root / "kubectl"
        fake.write_text(FAKE)
        fake.chmod(0o755)
        config, calls, summary = root / "data.json", root / "calls.jsonl", root / "summary.md"
        config.write_text(json.dumps(data))
        output = root / "output"
        env = {
            **os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"],
            "DATA": str(config), "CALLS": str(calls), "GITHUB_STEP_SUMMARY": str(summary),
        }
        result = subprocess.run([
            sys.executable, str(SCRIPT), "--selector=app.kubernetes.io/component=edp-aggregator",
            "--output-dir", str(output),
            *["--pod=" + name for name in data.get("requested_pods", [])],
        ], env=env, capture_output=True, text=True)
        commands = [json.loads(line) for line in calls.read_text().splitlines()]
        return result, output, commands, summary.read_text()

    def test_main_collects_failed_init_and_previous_logs_without_environment_contents(self):
        result, output, commands, summary = self.invoke(self.fixture())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("ProgressDeadlineExceeded", summary)
        self.assertIn("previous exit=1", summary)
        self.assertTrue((output / "edpa-pod-pod-1-update-schema.log").exists())
        self.assertTrue((output / "edpa-pod-pod-1-update-schema-previous.log").exists())
        all_output = "".join(path.read_text() for path in output.iterdir())
        self.assertNotIn("SECRET_FROM_ENV", all_output)
        self.assertNotIn("UNRELATED_EVENT", all_output)
        logs = [command for command in commands if "logs" in command]
        self.assertEqual(len(logs), 2)
        self.assertTrue(all("--tail=80" in command and "--limit-bytes=16384" in command for command in logs))
        self.assertTrue(all("internal-api" not in command for command in logs))
        pod_reads = [command for command in commands if "pods" in command]
        self.assertTrue(all("app=edpa-app" in command for command in pod_reads))

    def test_main_preserves_status_when_log_reads_fail(self):
        data = self.fixture()
        data["fail"] = "logs"
        result, output, _, summary = self.invoke(data)
        self.assertEqual(result.returncode, 1)
        self.assertIn("Collection incomplete", summary)
        self.assertTrue(json.loads((output / "errors.json").read_text()))
        self.assertEqual(len(json.loads((output / "status.json").read_text())["pods"]), 1)

    def test_main_collects_replica_set_events_when_no_pod_exists(self):
        data = self.fixture()
        data["pods"] = []
        result, output, commands, _ = self.invoke(data)
        self.assertEqual(result.returncode, 0, result.stderr)
        events = json.loads((output / "status.json").read_text())["events"]
        self.assertEqual([event["reason"] for event in events], ["FailedCreate"])
        self.assertFalse(any("logs" in command for command in commands))

    def test_main_normalizes_legacy_and_preferred_events_in_observation_order(self):
        data = self.fixture()
        data["events"] = [
            {
                "apiVersion": "events.k8s.io/v1",
                "regarding": {"uid": "rs-1"}, "type": "Warning",
                "reason": "FailedCreate", "note": "quota",
                "eventTime": "2026-11-05T01:02:00Z",
                "series": {"count": 5, "lastObservedTime": "2026-11-05T01:04:00Z"},
            },
            {
                "apiVersion": "events.k8s.io/v1",
                "regarding": {"uid": "pod-1"}, "type": "Warning",
                "reason": "BackOff", "note": "schema retry",
                "eventTime": "2026-11-05T01:03:00Z", "deprecatedCount": 2,
            },
            {
                "apiVersion": "v1",
                "involvedObject": {"uid": "pod-1"}, "type": "Normal",
                "reason": "Scheduled", "message": "assigned", "count": 1,
                "lastTimestamp": "2026-11-05T01:01:00Z",
            },
            {
                "apiVersion": "events.k8s.io/v1",
                "regarding": {"uid": "unrelated"}, "note": "UNRELATED_EVENT",
                "eventTime": "2026-11-05T01:05:00Z",
            },
        ]
        result, output, _, _ = self.invoke(data)
        self.assertEqual(result.returncode, 0, result.stderr)
        events = json.loads((output / "status.json").read_text())["events"]
        self.assertEqual([event["reason"] for event in events], ["Scheduled", "BackOff", "FailedCreate"])
        self.assertEqual([event["message"] for event in events], ["assigned", "schema retry", "quota"])
        self.assertEqual([event["count"] for event in events], [1, 2, 5])
        self.assertEqual(
            [event["lastTimestamp"] for event in events],
            ["2026-11-05T01:01:00Z", "2026-11-05T01:03:00Z", "2026-11-05T01:04:00Z"],
        )
        self.assertEqual([event["involvedObject"]["uid"] for event in events], ["pod-1", "pod-1", "rs-1"])

    def test_main_skips_completed_init_container(self):
        data = self.fixture()
        container = data["pods"][0]["status"]["initContainerStatuses"][0]
        container["state"] = {"terminated": {"exitCode": 0, "reason": "Completed"}}
        container["restartCount"] = 0
        result, _, commands, _ = self.invoke(data)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(any("logs" in command for command in commands))

    def test_main_refuses_empty_deployment_selector(self):
        data = self.fixture()
        data["deployments"][0]["spec"]["selector"] = {}
        result, _, commands, summary = self.invoke(data)
        self.assertEqual(result.returncode, 1)
        self.assertIn("Collection incomplete", summary)
        self.assertFalse(any("pods" in command for command in commands))

    def test_main_skips_init_container_that_has_not_started(self):
        data = self.fixture()
        data["pods"][0]["status"]["initContainerStatuses"].append({
            "name": "instrumentation", "restartCount": 0,
            "state": {"waiting": {"reason": "PodInitializing"}},
        })
        result, _, commands, _ = self.invoke(data)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(any("logs" in command and "instrumentation" in command for command in commands))

    def test_main_records_failed_deployment_read(self):
        data = self.fixture()
        data["fail"] = "deployments"
        result, output, commands, summary = self.invoke(data)
        self.assertEqual(result.returncode, 1)
        self.assertIn("No deployments", summary)
        self.assertTrue(json.loads((output / "errors.json").read_text()))
        self.assertEqual(len(commands), 1)

    def standalone_pod_fixture(self):
        data = self.fixture()
        data["requested_pods"] = ["spanner-emulator"]
        data["additional_pods"] = [{
            "metadata": {"name": "spanner-emulator", "uid": "emulator-1"},
            "spec": {"containers": [{"env": [{"value": "SECRET_FROM_ENV"}]}]},
            "status": {"phase": "Failed", "containerStatuses": [{
                "name": "emulator", "restartCount": 0,
                "state": {"terminated": {"exitCode": 255, "reason": "Error"}},
            }]},
        }]
        data["events"].append({"involvedObject": {"uid": "emulator-1"}, "reason": "Stopped", "message": "emulator exited"})
        return data

    def test_main_collects_requested_standalone_pod_status_and_main_logs(self):
        result, output, commands, summary = self.invoke(self.standalone_pod_fixture())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("exit=255", summary)
        self.assertIn("UID `emulator-1`", summary)
        self.assertTrue((output / "spanner-emulator-emulator-1-emulator.log").exists())
        status = json.loads((output / "status.json").read_text())
        self.assertEqual([pod["name"] for pod in status["pods"]], ["edpa-pod", "spanner-emulator"])
        self.assertIn("Stopped", [event["reason"] for event in status["events"]])
        self.assertNotIn("SECRET_FROM_ENV", (output / "status.json").read_text())
        named_reads = [command for command in commands if "--field-selector" in command]
        self.assertEqual(len(named_reads), 1)
        self.assertIn("metadata.name=spanner-emulator", named_reads[0])

    def test_main_discards_logs_if_standalone_pod_was_replaced_during_collection(self):
        data = self.standalone_pod_fixture()
        data["verified_uid"] = "emulator-2"
        result, output, _, _ = self.invoke(data)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertFalse(list(output.glob("spanner-emulator-*.log")))
        status = json.loads((output / "status.json").read_text())
        self.assertIn("emulator-1", [pod["uid"] for pod in status["pods"]])
        errors = json.loads((output / "errors.json").read_text())
        self.assertEqual(len(errors), 1)
        self.assertIn("from emulator-1 to emulator-2", errors[0]["error"])

    def test_main_deduplicates_requested_pod_already_found_by_deployment(self):
        data = self.fixture()
        data["requested_pods"] = ["edpa-pod", "edpa-pod"]
        data["additional_pods"] = data["pods"]
        result, output, commands, _ = self.invoke(data)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads((output / "status.json").read_text())["pods"]), 1)
        self.assertEqual(sum("--field-selector" in command for command in commands), 1)
        self.assertEqual(sum("logs" in command for command in commands), 2)


if __name__ == "__main__":
    unittest.main()
