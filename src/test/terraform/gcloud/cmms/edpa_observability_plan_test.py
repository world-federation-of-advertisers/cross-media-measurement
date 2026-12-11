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


def check_worker_policies(plan, project):
    """Check planned worker alerts, including route gate, source identity, and P1 policy shape."""
    inputs = {name: entry["value"] for name, entry in plan["variables"].items()}
    route = inputs.get("edpa_operator_alert_route")
    telemetry_enabled = inputs.get("edpa_worker_metric_policies_enabled", False)
    prefix = EDPA + 'google_monitoring_alert_policy.edpa_worker_and_infrastructure['
    expected_terms = {
        'fulfilment_failure_ratio': ('workload.googleapis.com/edpa.results_fulfiller.requisitions_processed_by_provider"', 'edpa_data_provider_name!=""', '0.05', '[1h]', 'offset 5m', 'offset 10m', 'or on (edpa_data_provider_name)'),
        'fulfilment_mig_capacity': ('compute.googleapis.com/instance_group/size', 'instance_group_name'),
        'vid_rank_capacity': ('entry_count', 'ranked_size', 'pool_offset', '0.9'),
        'work_item_abandoned_replacement': ('work_item_attempts_replaced', 'edpa_secure_computation_queue', '[1h]', '>= 3'),
        'oldest_active_fulfilment': ('topk by', 'oldest_active_work_item_age', 'time() * 1000000 - 600000000', 'work_item_age_snapshot_time', 'work_item_age_snapshot_valid', 'pod_name', '10800'),
        'oldest_active_vid': ('topk by', 'edpa_secure_computation_queue=', '14400', 'work_item_age_snapshot_time', 'work_item_age_snapshot_valid'),
        'oldest_active_cleanup': ('topk by', 'edpa_secure_computation_queue=', 'work_item_age_snapshot_time', 'work_item_age_snapshot_valid'),
        'oldest_active_other': ('topk by', 'edpa_secure_computation_queue=', '3600', 'work_item_age_snapshot_time', 'work_item_age_snapshot_valid'),
        'edpa_internal_rpc_p95': ('histogram_quantile(0.95', ') > 2000', 'rpc_method'),
        'edpa_system_rpc_p95': ('histogram_quantile(0.95', ') > 2000', 'rpc_method'),
        'secure_public_rpc_p95': ('histogram_quantile(0.95', ') > 2000', 'rpc_method'),
        'secure_internal_rpc_p95': ('histogram_quantile(0.95', ') > 2000', 'rpc_method'),
        'edpa_internal_rpc_errors': ('rpc_service', 'rpc_method', 'edp-aggregator-internal-api-server-container'),
        'edpa_system_rpc_errors': ('rpc_service', 'rpc_method', 'edp-aggregator-system-api-server-container'),
        'secure_public_rpc_errors': ('rpc_service', 'rpc_method', 'secure-computation-public-api-server-container'),
        'secure_internal_rpc_errors': ('rpc_service', 'rpc_method', 'secure-computation-internal-api-server-container'),
        'vid_work_item_latency': ('workload.googleapis.com/edpa.vid_labeler_app.work_item_duration_v2_bucket"', 'histogram_quantile(0.95', '[1h]', 'edpa_vid_labeler_app_data_provider', 'edpa_vid_labeler_app_model_line', '> 14400'),
        'fulfilment_report_latency': ('workload.googleapis.com/edpa.results_fulfiller.report_fulfillment_latency_by_provider_bucket"', 'edpa_data_provider_name', '> 10800'),
        'fulfilment_requisition_latency': ('workload.googleapis.com/edpa.results_fulfiller.requisition_fulfillment_latency_by_provider_bucket"', 'edpa_data_provider_name', '> 10800'),
        'results_fulfiller_empty_metadata_retries': ('sum by (project_id)', 'empty_metadata_retries', '[5m]'),
        'vid_labeler_app_mark_succeeded_failures': ('sum by (edpa_vid_labeler_app_data_provider)', 'mark_succeeded_failures', '[5m]'),
        'vid_labeler_app_mark_completed_failures': ('sum by (edpa_vid_labeler_app_data_provider,edpa_vid_labeler_app_model_line)', 'mark_completed_failures', '[5m]'),
        'spanner_high_priority_cpu': ('sum by (instance_id)', 'priority="high"', 'instance_id', '0.65'),
    }
    expected_periods = {
        'fulfilment_failure_ratio': '120s',
        'subpool_assigner_drop_ratio': '120s',
        'vid_labeler_drop_ratio': '120s',
        'vid_rank_capacity': '120s',
        'fulfilment_mig_capacity': '1800s',
        'results_fulfiller_empty_metadata_retries': '3600s',
        'vid_labeler_app_mark_succeeded_failures': '1800s',
        'vid_labeler_app_mark_completed_failures': '1800s',
        'spanner_high_priority_cpu': '900s',
    }
    telemetry_dependent = {
        'fulfilment_failure_ratio',
        'fulfilment_report_latency',
        'fulfilment_requisition_latency',
        'oldest_active_cleanup',
        'oldest_active_fulfilment',
        'oldest_active_other',
        'oldest_active_vid',
        'vid_work_item_latency',
        'work_item_abandoned_replacement',
    }
    found = {}
    for resource in resources(plan["planned_values"]["root_module"]):
        if not resource["address"].startswith(prefix):
            continue
        alert = resource["values"]
        assert alert["project"] == project and alert["severity"] == "ERROR", resource["address"]
        assert set(alert["notification_channels"] or []) == set((route or {}).get("channels", [])), resource["address"]
        condition, = alert["conditions"]
        rule, = condition["condition_prometheus_query_language"]
        name = rule["alert_rule"]
        assert alert["enabled"] is (route is not None and (telemetry_enabled or name not in telemetry_dependent)), name
        assert resource["address"] == prefix + json.dumps(name) + "]", name
        assert "project_id=" + json.dumps(project) in rule["query"], name
        assert all(term in rule["query"] for term in expected_terms.get(name, ())), name
        if name == "vid_work_item_latency":
            assert 'edpa.vid_labeler_app.work_item_duration_bucket"' not in rule["query"], name
        if name.startswith("oldest_active_"):
            for count_metric in ("work_item_snapshot_time", "work_item_snapshot_valid", "work_items_by_state"):
                assert count_metric not in rule["query"], (name, count_metric)
        assert rule["duration"] == expected_periods.get(name, rule["duration"]), name
        if name.startswith("vid_mig_capacity_"):
            assert rule["duration"] == "3600s" and "instance_group_name" in rule["query"], name
        if "memory/limit_utilization" in rule["query"]:
            assert "sum by (container_name,pod_name,namespace_name,cluster_name,location)" in rule["query"], name
            assert rule["duration"] == "900s" and "> 0.9" in rule["query"], name
        found[name] = rule["query"]
    assert expected_terms.keys() <= found.keys(), expected_terms.keys() - found.keys()
    assert len(found) == (41 if inputs.get("tee_consumers_enabled", True) else 38), "Wrong number of worker alert policies"
    assert 'fulfilment_consecutive_failures' not in found
    assert len(found) == len(set(found.values())), "Duplicate worker alert queries"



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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-worker-policies", metavar="PROJECT", help="Check the worker catalog in a saved plan")
    parser.add_argument("plan_json", type=Path)
    parser.add_argument("--routing-fixture", action="store_true", help="Read terraform test -json -verbose output")
    parser.add_argument("--require-dispatch", action="store_true")
    parser.add_argument("--require-compliance", action="store_true")
    parser.add_argument("--expect-channel", action="append")
    args = parser.parse_args()
    plan = None
    if not args.routing_fixture:
        plan = json.loads(args.plan_json.read_text())
        check_route(plan, args.require_dispatch, args.require_compliance, args.expect_channel)

    if args.routing_fixture:
        check_routing_fixture(args.plan_json)
    if args.require_worker_policies and plan is not None:
        check_worker_policies(plan, args.require_worker_policies)
