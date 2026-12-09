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


"""Check EDPA alerts in Terraform saved plans and the plan-only routing fixture."""

import argparse
import json
from pathlib import Path


EDPA = "module.edp_aggregator."


def resources(module):
    yield from module.get("resources", [])
    for child in module.get("child_modules", []):
        yield from resources(child)


def check_route(plan, require_dispatch=False, require_compliance=False, expected_channels=None):
    inputs = {name: entry["value"] for name, entry in plan["variables"].items()}
    route = inputs.get("edpa_operator_alert_route")
    override = None if route is None else route.get("channels", [])
    if expected_channels is not None and (override is None or set(override) != set(expected_channels)):
        raise AssertionError("The Terraform plan did not select the expected operator route.")
    cleanup = inputs.get("data_availability_cleanup_alert_notification_channels", [])
    vid = inputs.get("vid_labeling_healing_alert_notification_channels", [])
    compliance = inputs.get("dashboard_alert_notification_channels", [])
    groups = (
        (EDPA + "module.data_watcher_cloud_function.google_monitoring_alert_policy.dlq_alert",
         (), [], True),
        (EDPA + "module.data_watcher_delete_cloud_function.google_monitoring_alert_policy.dlq_alert",
         (), [], True),
        (EDPA + "google_monitoring_alert_policy.data_availability_cleanup_queue", (), cleanup, True),
        (EDPA + "google_monitoring_alert_policy.data_availability_cleanup_failed_work_item",
         (), cleanup, True),
        (EDPA + "google_monitoring_alert_policy.vid_labeling_healing",
         ("approval_pending", "stalled", "manifest_mismatch", "out_of_retention", "needs_attention"),
         vid, True),
        (EDPA + "module.vid_labeling_availability_monitoring.google_monitoring_alert_policy.availability",
         ("pending_availability_age", "failed_availability_executions", "terminal_availability_failures",
          "availability_publication_age", "availability_monitoring_errors"),
         vid, True),
        (EDPA + 'module.vid_labeling_dispatch_monitoring["dispatch"].google_monitoring_alert_policy.dispatch',
         ("failed", "retry_exhausted"), vid, require_dispatch),
        ("google_monitoring_alert_policy.dashboard_compliance_failures", (0,),
         compliance, require_compliance),
    )
    alerts = {
        resource["address"]: resource["values"]
        for resource in resources(plan["planned_values"]["root_module"])
        if resource["type"] == "google_monitoring_alert_policy"
    }
    actions = {
        resource["address"]: resource["change"]["actions"]
        for resource in plan.get("resource_changes", [])
    }
    for prefix, keys, legacy_channels, required in groups:
        expected = {f"{prefix}[{json.dumps(key)}]" for key in keys} if keys else {prefix}
        found = {address for address in alerts if address == prefix or address.startswith(prefix + "[")}
        if not required and not found:
            continue
        if expected != found:
            raise AssertionError(f"{prefix}: planned policy addresses differ from the expected set")
        wanted = set(legacy_channels if override is None else override)
        for address in found:
            if "delete" in actions.get(address, []):
                raise AssertionError(f"{address}: planned deletion or replacement of an existing alert")
            values = alerts[address]
            if "notification_channels" not in values:
                raise AssertionError(f"{address}: notification channels are unknown in plan")
            if set(values["notification_channels"] or []) != wanted:
                raise AssertionError(f"{address}: channels differ from the effective operator route")



def check_routing_fixture(path):
    """Verify every routed policy in the three valid runs of the CMMS Terraform test."""
    fixture_channels = {
        "data_availability_cleanup_alert_notification_channels": ["projects/halo-cmm-dev/notificationChannels/2345"],
        "vid_labeling_healing_alert_notification_channels": ["projects/halo-cmm-dev/notificationChannels/3456"],
        "dashboard_alert_notification_channels": ["projects/halo-cmm-dev/notificationChannels/4567"],
    }
    fixture_channel = ["projects/halo-cmm-dev/notificationChannels/1234"]
    routes = {"legacy": None, "routed": {"channels": fixture_channel}, "opt_out": {"channels": []}}
    seen = set()
    with path.open() as stream:
        for record in map(json.loads, stream):
            name = record.get("@testrun")
            if record["type"] != "test_plan" or name not in routes:
                continue
            changes = record["test_plan"]["resource_changes"]
            alerts = [
                {"address": row["address"], "type": row["type"], "values": row["change"]["after"]}
                for row in changes
                if row["type"] == "google_monitoring_alert_policy" and row["change"]["after"] is not None
            ]
            # Terraform test reports planned resources as a flat list of changes.
            inputs = dict(fixture_channels, edpa_operator_alert_route=routes[name])
            plan = {
                "variables": {key: {"value": value} for key, value in inputs.items()},
                "planned_values": {"root_module": {"resources": alerts}},
                "resource_changes": changes,
            }
            check_route(plan, require_dispatch=True, require_compliance=True,
                        expected_channels=fixture_channel if name == "routed" else None)
            seen.add(name)
    if seen != routes.keys():
        raise AssertionError(f"Missing Terraform fixture plans: {routes.keys() - seen}")


def check_queues(plan, expected_project, require_dispatch=False):
    """Check the queue inventory and filters in a managed CMMS plan."""
    alerts = {
        resource["address"]: resource["values"]
        for resource in resources(plan["planned_values"]["root_module"])
        if resource["type"] == "google_monitoring_alert_policy"
    }
    prefix = EDPA + "google_monitoring_alert_policy.edpa_work_queue"
    queues = {
        "results_fulfiller": ("results-fulfiller", 10800),
        "availability_sync": ("data-availability-sync", 3600),
        "event_group_sync": ("event-group-sync", 3600),
        "vid_labeling_subpool_assigner": ("subpool-assigner", 14400),
        "vid_labeling_vid_rank_builder": ("vid-rank-builder", 14400),
        "vid_labeling_vid_labeler": ("vid-labeler", 14400),
    }
    if require_dispatch:
        queues["vid_dispatch"] = ("vid-labeling-dispatch", 3600)
    expected = {f"{prefix}[{json.dumps(key)}]" for key in queues}
    found = {address for address in alerts if address.startswith(prefix + "[")}
    assert found == expected, f"Unexpected work queue policy addresses: {found ^ expected}"
    route = plan["variables"].get("edpa_operator_alert_route", {}).get("value")
    for key, (queue, target_age) in queues.items():
        address = f"{prefix}[{json.dumps(key)}]"
        policy = alerts[address]
        assert policy["project"] == expected_project, address
        assert policy["combiner"] == "OR", address
        assert policy["enabled"] == (route is not None), address
        assert set(policy.get("notification_channels") or []) == set((route or {}).get("channels", [])), address
        wanted = {
            "oldest_unacked_message_age": (f"{queue}-subscription", target_age, "300s", "60s", "ALIGN_MAX"),
            "num_undelivered_messages": (f"{queue}-queue-dlq-sub", 0, "1800s", "60s", "ALIGN_MAX"),
        }
        if key != "vid_dispatch":
            wanted["dead_letter_message_count"] = (f"{queue}-subscription", 0, "0s", "300s", "ALIGN_SUM")
        assert len(policy["conditions"]) == len(wanted), address
        for condition in policy["conditions"]:
            threshold, = condition["condition_threshold"]
            selectors = set(threshold["filter"].split(" AND "))
            metric, = [
                name for name in wanted
                if f'metric.type = "pubsub.googleapis.com/subscription/{name}"' in selectors
            ]
            subscription, value, duration, period, aligner = wanted.pop(metric)
            assert selectors == {
                'resource.type = "pubsub_subscription"',
                f'resource.labels.project_id = {json.dumps(expected_project)}',
                f'metric.type = "pubsub.googleapis.com/subscription/{metric}"',
                f'resource.labels.subscription_id = {json.dumps(subscription)}',
                *(['metric.labels.response_code = "success"'] if metric == "dead_letter_message_count" else []),
            }, address
            if duration != "0s":
                assert threshold["evaluation_missing_data"] == "EVALUATION_MISSING_DATA_INACTIVE", address
            assert threshold["comparison"] == "COMPARISON_GT", address
            assert threshold["threshold_value"] == value and threshold["duration"] == duration, address
            aggregation, = threshold["aggregations"]
            assert aggregation["alignment_period"] == period and aggregation["per_series_aligner"] == aligner, address
        assert not wanted, address



if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan_json", type=Path)
    parser.add_argument("--routing-fixture", action="store_true", help="Read terraform test -json -verbose output")
    parser.add_argument("--require-dispatch", action="store_true")
    parser.add_argument("--require-compliance", action="store_true")
    parser.add_argument("--expect-channel", action="append")
    parser.add_argument("--require-queues", action="store_true")
    parser.add_argument("--expect-project", help="Source project required by --require-queues")
    args = parser.parse_args()
    if args.require_queues and (not args.expect_project or args.routing_fixture):
        parser.error("--require-queues needs a saved plan and --expect-project")
    plan = None
    if not args.routing_fixture:
        plan = json.loads(args.plan_json.read_text())
        check_route(plan, args.require_dispatch, args.require_compliance, args.expect_channel)
        if args.require_queues:
            check_queues(plan, args.expect_project, args.require_dispatch)

    if args.routing_fixture:
        check_routing_fixture(args.plan_json)
