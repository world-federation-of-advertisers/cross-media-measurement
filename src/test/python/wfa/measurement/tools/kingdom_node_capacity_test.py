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

import copy
import json
import sys
import unittest
from unittest import mock

import kingdom_node_capacity


def fixture(cpu="2000m", capacity="3920m"):
    manifest = {
        "kind": "List",
        "items": [{
            "kind": "Deployment",
            "metadata": {"name": "kingdom-data-server"},
            "spec": {
                "template": {
                    "spec": {
                        "nodeSelector": {
                            "cloud.google.com/gke-nodepool": "default"
                        },
                        "containers": [
                            {"resources": {"requests": {"cpu": cpu}}}
                        ],
                    }
                }
            },
        }],
    }
    nodes = {
        "items": [{
            "metadata": {
                "labels": {"cloud.google.com/gke-nodepool": "default"}
            },
            "spec": {},
            "status": {
                "allocatable": {"cpu": capacity},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        }]
    }
    return manifest, nodes


class KingdomNodeCapacityTest(unittest.TestCase):

    def test_reserved_cpu_on_two_core_node_cannot_fit_two_cpu_pod(self):
        for capacity in ("1930m", "1.93"):
            manifest, nodes = fixture(capacity=capacity)
            with self.assertRaisesRegex(RuntimeError, "Terraform enabled"):
                kingdom_node_capacity.verify(manifest, nodes)

    def test_resized_default_nodes_fit(self):
        manifest, nodes = fixture()
        self.assertEqual(kingdom_node_capacity.verify(manifest, nodes), 1)

    def test_other_node_pool_cannot_hide_incompatible_default_pool(self):
        manifest, nodes = fixture(capacity="1930m")
        other = copy.deepcopy(nodes["items"][0])
        other["metadata"]["labels"]["cloud.google.com/gke-nodepool"] = "other"
        other["status"]["allocatable"]["cpu"] = "4"
        nodes["items"].append(other)
        with self.assertRaises(RuntimeError):
            kingdom_node_capacity.verify(manifest, nodes)

    def test_unready_or_cordoned_node_cannot_satisfy_preflight(self):
        for cordoned in (True, False):
            manifest, nodes = fixture()
            if cordoned:
                nodes["items"][0]["spec"]["unschedulable"] = True
            else:
                nodes["items"][0]["status"]["conditions"][0]["status"] = "False"
            with self.assertRaises(RuntimeError):
                kingdom_node_capacity.verify(manifest, nodes)

    def test_regular_containers_share_one_pod_cpu_request(self):
        manifest, nodes = fixture(cpu="1", capacity="1930m")
        containers = manifest["items"][0]["spec"]["template"]["spec"][
            "containers"
        ]
        containers.append({"resources": {"requests": {"cpu": "1000m"}}})
        with self.assertRaises(RuntimeError):
            kingdom_node_capacity.verify(manifest, nodes)

    def test_init_and_sidecar_cpu_are_accounted_for(self):
        manifest, nodes = fixture(cpu="1", capacity="2500m")
        spec = manifest["items"][0]["spec"]["template"]["spec"]
        spec["initContainers"] = [
            {
                "restartPolicy": "Always",
                "resources": {"requests": {"cpu": "1"}},
            },
            {"resources": {"requests": {"cpu": "2"}}},
        ]
        with self.assertRaises(RuntimeError):
            kingdom_node_capacity.verify(manifest, nodes)
        nodes["items"][0]["status"]["allocatable"]["cpu"] = "3920m"
        self.assertEqual(kingdom_node_capacity.verify(manifest, nodes), 1)

    def test_empty_manifest_fails(self):
        with self.assertRaisesRegex(ValueError, "No Kingdom Deployments"):
            kingdom_node_capacity.verify({"items": []}, {"items": []})

    def test_cli_only_reads_and_reports_resize_before_apply(self):
        manifest, nodes = fixture(capacity="1930m")
        with (
            mock.patch.object(
                sys,
                "argv",
                ["kingdom_node_capacity", "--kustomization", "fixture"],
            ),
            mock.patch.object(
                kingdom_node_capacity.subprocess,
                "check_output",
                side_effect=[json.dumps(manifest), json.dumps(nodes)],
            ) as command,
        ):
            with self.assertRaisesRegex(RuntimeError, "Terraform enabled"):
                kingdom_node_capacity.main()
        calls = [call.args[0] for call in command.call_args_list]
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][0:2], ["kubectl", "apply"])
        self.assertIn("--dry-run=client", calls[0])
        self.assertEqual(calls[1], ["kubectl", "get", "nodes", "-o", "json"])


if __name__ == "__main__":
    unittest.main()
