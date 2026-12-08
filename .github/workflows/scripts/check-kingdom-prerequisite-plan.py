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

"""Reject application changes in the pre-rollout Kingdom prerequisite plan."""

import json
from pathlib import Path
import sys

# Include only the targeted node pool, schema-read binding and their dependencies.
# Consumers of the shared infrastructure must wait for the full post-API apply.
PREREQUISITE_RESOURCES = frozenset((
    "module.kingdom_default_node_pool.google_container_node_pool.node_pool",
    "module.kingdom_cluster.google_container_cluster.cluster",
    "module.common.google_service_account.gke_cluster",
    "module.common.google_kms_crypto_key.k8s",
    "module.common.google_kms_key_ring.key_ring",
    "google_spanner_instance.spanner_instance",
    "module.kingdom.google_spanner_database.kingdom",
    "module.kingdom.google_project_iam_custom_role.kingdom_schema_reader[0]",
    "module.kingdom.google_spanner_database_iam_member.kingdom_schema_reader[0]",
))


def verify(plan):
    if (
        not isinstance(plan, dict)
        or not plan.get("format_version")
        or plan.get("errored")
    ):
        raise ValueError(
            "Terraform did not produce a successful prerequisite plan"
        )
    for resource in plan.get("resource_changes", []):
        actions = resource["change"]["actions"]
        if actions in (["no-op"], ["read"]):
            continue
        if (
            resource["address"]
            == "module.kingdom.google_spanner_database.kingdom"
        ):
            before = resource["change"].get("before") or {}
            after = resource["change"].get("after") or {}
            if before.get("ddl", []) != after.get("ddl", []):
                raise ValueError(
                    "Leave schema migrations to the data-server startup"
                    " migrator"
                )
        if resource["address"] not in PREREQUISITE_RESOURCES or actions not in (
            ["create"],
            ["update"],
        ):
            raise ValueError(
                f"Prerequisite preparation cannot apply {actions} to"
                f' {resource["address"]}; keep application changes in the full'
                " post-API Terraform apply"
            )


def main():
    try:
        verify(json.loads(Path(sys.argv[1]).read_text()))
    except (ValueError, KeyError, TypeError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    print(
        "Kingdom prerequisite plan contains only non-destructive infrastructure"
        " changes"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
