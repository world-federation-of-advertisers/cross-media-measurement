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

"""Check declared Kingdom pod CPU requests before applying a deployment."""

import argparse
from decimal import Decimal
import json
import subprocess
import sys


def _cpu(value):
    text = str(value)
    result = Decimal(text[:-1]) if text.endswith("m") else Decimal(text) * 1000
    if not result.is_finite() or result < 0:
        raise ValueError("CPU quantities must be finite and nonnegative")
    return result


def _request(container):
    return _cpu(
        container.get("resources", {}).get("requests", {}).get("cpu", "0")
    )


def _pod_request(spec):
    steady = sum(
        _request(container) for container in spec.get("containers", [])
    )
    sidecars = 0
    startup = 0
    for container in spec.get("initContainers", []):
        request = _request(container)
        if container.get("restartPolicy") == "Always":
            sidecars += request
            startup = max(startup, sidecars)
        else:
            startup = max(startup, sidecars + request)
    return max(steady + sidecars, startup) + _cpu(
        spec.get("overhead", {}).get("cpu", "0")
    )


def verify(manifest, nodes):
    """Check CPU compatibility, leaving free capacity and placement to the scheduler."""
    deployments = [
        item
        for item in manifest.get("items", [manifest])
        if item.get("kind") == "Deployment"
    ]
    if not deployments:
        raise ValueError("No Kingdom Deployments were rendered")
    for deployment in deployments:
        spec = deployment["spec"]["template"]["spec"]
        required = _pod_request(spec)
        selector = spec.get("nodeSelector", {})
        compatible = [
            node
            for node in nodes.get("items", [])
            if not node.get("spec", {}).get("unschedulable", False)
            and any(
                condition.get("type") == "Ready"
                and condition.get("status") == "True"
                for condition in node.get("status", {}).get("conditions", [])
            )
            and all(
                node.get("metadata", {}).get("labels", {}).get(key) == value
                for key, value in selector.items()
            )
            and _cpu(
                node.get("status", {}).get("allocatable", {}).get("cpu", "0")
            )
            >= required
        ]
        if not compatible:
            name = deployment["metadata"]["name"]
            raise RuntimeError(
                f"{name} requires {required}m CPU, but no ready matching node"
                " has that allocatable capacity. Run Update CMMS with"
                " Terraform enabled or finish resizing the node pool before"
                " Configure Kingdom."
            )
    return len(deployments)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kustomization", required=True)
    args = parser.parse_args()
    manifest = json.loads(
        subprocess.check_output(
            [
                "kubectl",
                "apply",
                "--dry-run=client",
                "-k",
                args.kustomization,
                "--namespace=default",
                "-o",
                "json",
            ],
            text=True,
        )
    )
    nodes = json.loads(
        subprocess.check_output(
            ["kubectl", "get", "nodes", "-o", "json"], text=True
        )
    )
    print(
        f"Verified declared CPU capacity for {verify(manifest, nodes)} Kingdom"
        " Deployments."
    )


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
