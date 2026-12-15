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

"""Verify the GKE Duchy internal API routing in the rendered manifests."""

import json
import os
from pathlib import Path
import unittest

_MANIFEST_DIR = (
    Path(os.environ["TEST_SRCDIR"])
    / os.environ["TEST_WORKSPACE"]
    / "src/main/k8s/dev"
)


def _internal_api(duchy):
    manifest = json.loads(
        (_MANIFEST_DIR / f"{duchy}_duchy_gke_routing_test.json").read_text()
    )
    services = {
        item["metadata"]["name"]: item["spec"]
        for item in manifest["items"]
        if item["kind"] == "Service"
    }
    return services[f"{duchy}-internal-api-server"]


class DuchyGkeRoutingTest(unittest.TestCase):

    def test_aggregator_load_balancer_routes_locally(self):
        service = _internal_api("aggregator")
        self.assertEqual(service["type"], "LoadBalancer")
        self.assertEqual(service.get("externalTrafficPolicy", "Cluster"), "Local")

    def test_worker_internal_apis_remain_cluster_ip(self):
        for duchy in ("worker1", "worker2"):
            with self.subTest(duchy=duchy):
                service = _internal_api(duchy)
                # Kubernetes defaults an omitted Service type to ClusterIP.
                self.assertEqual(service.get("type", "ClusterIP"), "ClusterIP")
                self.assertNotIn("externalTrafficPolicy", service)


if __name__ == "__main__":
    unittest.main()
