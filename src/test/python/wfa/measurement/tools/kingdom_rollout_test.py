# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check the rendered Kingdom rollout budget against its workflow."""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).absolute().parents[6]
WORKFLOW = ROOT / ".github/workflows/configure-kingdom.yml"
MANIFEST = Path(
    os.environ.get(
        "KINGDOM_ROLLOUT_MANIFEST",
        ROOT / "src/main/k8s/dev/kingdom_gke_rollout_test.json",
    )
)


class KingdomRolloutTest(unittest.TestCase):

    def test_public_api_routes_to_local_ready_endpoints(self):
        manifest = json.loads(MANIFEST.read_text())
        services = {
            item["metadata"]["name"]: item["spec"]
            for item in manifest["items"]
            if item["kind"] == "Service"
        }
        public = services["v2alpha-public-api-server"]
        self.assertEqual(public["type"], "LoadBalancer")
        self.assertEqual(public["externalTrafficPolicy"], "Local")
        self.assertEqual([port["port"] for port in public["ports"]], [8443])
        self.assertEqual(
            services["system-api-server"].get("externalTrafficPolicy", "Cluster"),
            "Cluster",
        )

    def test_deployment_deadlines_outlast_workflow_waits(self):
        manifest = json.loads(MANIFEST.read_text())
        deployments = {
            item["metadata"]["name"]: item
            for item in manifest["items"]
            if item["kind"] == "Deployment"
        }
        self.assertEqual(
            set(deployments),
            {
                "gcp-kingdom-data-server-deployment",
                "system-api-server-deployment",
                "v2alpha-public-api-server-deployment",
            },
        )
        match = re.search(
            r"- name: Wait for rollout\n        if: .*\n        run: \|\n"
            r"((?:          .*\n)+)",
            WORKFLOW.read_text(),
        )
        self.assertIsNotNone(match)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            kubectl = root / "kubectl"
            kubectl.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "if sys.argv[1:3] == ['get', 'deployments']:\n"
                "    print(os.environ['DEPLOYMENTS'])\n"
                "else:\n"
                "    with open(os.environ['CALLS'], 'a') as stream:\n"
                "        stream.write(json.dumps(sys.argv[1:]) + '\\n')\n"
            )
            kubectl.chmod(0o755)
            calls = root / "calls.jsonl"
            subprocess.run(
                [
                    "bash",
                    "--noprofile",
                    "--norc",
                    "-e",
                    "-o",
                    "pipefail",
                    "-c",
                    textwrap.dedent(match[1]),
                ],
                env={
                    **os.environ,
                    "PATH": str(root) + os.pathsep + os.environ["PATH"],
                    "DEPLOYMENTS": "\n".join(
                        "deployment.apps/" + name for name in deployments
                    ),
                    "CALLS": str(calls),
                },
                capture_output=True,
                text=True,
                timeout=5,
                check=True,
            )
            rows = [json.loads(line) for line in calls.read_text().splitlines()]
        self.assertEqual(len(rows), len(deployments))
        for args in rows:
            name = args[2].split("/")[-1]
            with self.subTest(deployment=name):
                minutes = int(
                    next(
                        arg.removeprefix("--timeout=").removesuffix("m")
                        for arg in args
                        if arg.startswith("--timeout=")
                    )
                )
                spec = deployments[name]["spec"]
                progress_seconds = spec.get("progressDeadlineSeconds", 600)
                self.assertGreater(progress_seconds, minutes * 60)
                if name == "gcp-kingdom-data-server-deployment":
                    self.assertEqual(progress_seconds, 35 * 60)
                    self.assertEqual(minutes, 30)
                    self.assertIn(
                        "update-kingdom-schema",
                        {
                            c["name"]
                            for c in spec["template"]["spec"]["initContainers"]
                        },
                    )
                else:
                    self.assertEqual(progress_seconds, 600)
                    self.assertEqual(minutes, 5)


if __name__ == "__main__":
    unittest.main()
