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



IMPRESSION_VALIDATION = EDPA + "google_monitoring_alert_policy.impression_validation["
IMPRESSION_VALIDATION_SEVERITIES = {
    "impression_validation_failure": "ERROR",
    "impression_validation_warning": "WARNING",
    "impression_validation_request_errors": "WARNING",
    "impression_validation_errors": "ERROR",
}
IMPRESSION_VALIDATION_TERMS = {
    "impression_validation_failure": (
        'workload.googleapis.com/edp_validation.queries_total"', 'edp_validation_verdict="FAIL"',
        "edp_validation_data_provider"),
    "impression_validation_warning": (
        'workload.googleapis.com/edp_validation.queries_total"', 'edp_validation_verdict="WARNING"',
        "edp_validation_data_provider"),
    "impression_validation_request_errors": (
        'workload.googleapis.com/edp_validation.cf_errors"', "edp_validation_error_type",
        "edp_validation_data_provider"),
    "impression_validation_errors": (
        'workload.googleapis.com/edp_validation.skipped_queries"',
        'edp_validation_skip_reason="validation_error"', "edp_validation_data_provider"),
}


def check_impression_validation_alerts(alerts, route, telemetry_enabled, project=None):
    """Check the impression validation policies: one per rule, routed, gated, and correctly scoped.

    `alerts` maps addresses to planned values. Queries are checked only when `project` is set,
    because the project ID is unknown in the provider-mocked fixture plans.
    """
    found = {
        address[len(IMPRESSION_VALIDATION):-1].strip('"'): values
        for address, values in alerts.items()
        if address.startswith(IMPRESSION_VALIDATION)
    }
    if found.keys() != IMPRESSION_VALIDATION_SEVERITIES.keys():
        raise AssertionError(f"Impression validation policies differ: {sorted(found)}")
    channels = set((route or {}).get("channels", []))
    for name, values in found.items():
        if values.get("severity") != IMPRESSION_VALIDATION_SEVERITIES[name]:
            raise AssertionError(f"{name}: wrong severity")
        if set(values.get("notification_channels") or []) != channels:
            raise AssertionError(f"{name}: channels differ from the operator route")
        if values.get("enabled") is not (route is not None and telemetry_enabled):
            raise AssertionError(f"{name}: enabled differs from the route and telemetry gate")
        if project is None:
            continue
        condition, = values["conditions"]
        rule, = condition["condition_prometheus_query_language"]
        query = rule["query"]
        if "project_id=" + json.dumps(project) not in query:
            raise AssertionError(f"{name}: query is not scoped to {project}")
        if not all(term in query for term in IMPRESSION_VALIDATION_TERMS[name]):
            raise AssertionError(f"{name}: query does not select the expected metric and labels")
        if not rule.get("disable_metric_validation"):
            raise AssertionError(f"{name}: the metric may not exist before validation runs")


def check_impression_validation_plan(plan, project):
    """Check the impression validation policies in a saved plan."""
    inputs = {name: entry["value"] for name, entry in plan["variables"].items()}
    alerts = {
        resource["address"]: resource["values"]
        for resource in resources(plan["planned_values"]["root_module"])
        if resource["type"] == "google_monitoring_alert_policy"
    }
    check_impression_validation_alerts(
        alerts, inputs.get("edpa_operator_alert_route"),
        inputs.get("edpa_impression_validation_metric_policies_enabled", False), project)


def check_impression_validation_fixture(path):
    """Check the impression validation policies in the three fixture runs."""
    route = {"channels": ["projects/halo-cmm-dev/notificationChannels/1234"]}
    runs = {
        "impression_validation_alerts": (route, True),
        "impression_validation_alerts_off_by_default": (route, False),
        "impression_validation_alerts_off_without_route": (None, True),
    }
    seen = set()
    with path.open() as stream:
        for record in map(json.loads, stream):
            name = record.get("@testrun")
            if record["type"] != "test_plan" or name not in runs:
                continue
            alerts = {
                row["address"]: row["change"]["after"]
                for row in record["test_plan"]["resource_changes"]
                if row["type"] == "google_monitoring_alert_policy" and row["change"]["after"] is not None
            }
            check_impression_validation_alerts(alerts, *runs[name])
            seen.add(name)
    if seen != runs.keys():
        raise AssertionError(f"Missing impression validation fixture plans: {runs.keys() - seen}")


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
    parser.add_argument("plan_json", type=Path)
    parser.add_argument("--routing-fixture", action="store_true", help="Read terraform test -json -verbose output")
    parser.add_argument("--require-dispatch", action="store_true")
    parser.add_argument("--require-compliance", action="store_true")
    parser.add_argument("--expect-channel", action="append")
    parser.add_argument("--require-impression-validation-policies", metavar="PROJECT",
                        help="Check the impression validation policies in a saved plan")
    args = parser.parse_args()
    plan = None
    if not args.routing_fixture:
        plan = json.loads(args.plan_json.read_text())
        check_route(plan, args.require_dispatch, args.require_compliance, args.expect_channel)
        if args.require_impression_validation_policies:
            check_impression_validation_plan(plan, args.require_impression_validation_policies)

    if args.routing_fixture:
        check_routing_fixture(args.plan_json)
        check_impression_validation_fixture(args.plan_json)
