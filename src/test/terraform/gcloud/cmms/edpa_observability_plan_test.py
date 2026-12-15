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



def check_function_policies(plan, project):
    """Check planned function alerts, including route gate, source identity, and P1 policy shape."""
    inputs = {name: entry["value"] for name, entry in plan["variables"].items()}
    route = inputs.get("edpa_operator_alert_route")
    telemetry_enabled = inputs.get("edpa_function_metric_policies_enabled", False)
    prefix = EDPA + 'google_monitoring_alert_policy.edpa_function_and_job['
    expected_terms = {
        'activities_errors': ('event_group_activity.event_groups_processed', 'outcome="failed"'),
        'activities_sync_overdue': ('event_group_activity.sync_latency_count', 'monitored_resource="k8s_container"'),
        'queue_function_http_errors': ('30m', 'response_code_class', '0.05'),
        'function_memory': ('container/memory/utilizations_bucket', '0.99', '0.85'),
        'function_capacity': ('container/instance_count', 'service_name'),
        'event_group_run_failures': (
            'sync_run_operation_failure_ratio_bucket', 'le="+Inf"', 'le="0.05"'
        ),
        'upload_overdue': ('data_availability.upload_overdue',),
        'no_completed_upload': ('data_availability.no_completed_upload',),
        'availability_rpc_persistent': ('edpa_data_availability_sync_status_code', 'PERMISSION_DENIED', 'UNAUTHENTICATED', 'FAILED_PRECONDITION'),
        'availability_rpc_transient': ('sum by (edpa_data_availability_sync_data_provider_key)', 'edpa_data_availability_sync_status_code', 'UNAVAILABLE', 'DEADLINE_EXCEEDED', 'RESOURCE_EXHAUSTED'),
        'availability_monitor_run_errors': ('monitor_runs', 'outcome="error"'),
        'vid_labeling_dispatcher_http_failures': ('response_code_class="5xx"', '15m', '>= 3'),
        'vid_correction_candidates': ('vid_labeling_dispatcher.correction_candidates',),
        'vid_dispatch_latency': ('sum by (le,job,edpa_vid_labeling_dispatcher_data_provider)', '> 400'),
        'requisition_fetcher_http_failures': ('run.googleapis.com/request_count', 'response_code_class="5xx"', '>= 3'),
        'fetcher_report_failures': ('sum by (edpa_data_provider_name)', '[5m]'),
        'fetcher_page_reductions': ('sum by (edpa_data_provider_name)', '[5m]'),
        'availability_cleanup_retry': ('data_availability.cleanup_work_item_failures',),
        'vid_recovery_twice': ('edpa_vid_labeling_monitor_data_provider', 'offset 1d'),
    }
    required_intervals = {
        "vid_recovery_twice": "300s",
    }
    expected_periods = {
        'queue_function_http_errors': '120s',
        'function_memory': '900s',
        'function_capacity': '1800s',
        'availability_rpc_transient': '1800s',
        'fetcher_report_failures': '1800s',
        'fetcher_page_reductions': '1800s',
        'availability_rpc_persistent': '0s',
    }
    telemetry_dependent = {
        'activities_sync_overdue',
        'availability_monitor_overdue',
        'availability_monitor_run_errors',
        'event_group_run_failures',
        'fetcher_recent_invocation_missing',
        'monitor_gap_dates',
        'no_completed_upload',
        'upload_overdue',
        'vid_missing_dispatch',
        'vid_missing_health',
        'vid_missing_healing',
        'weekly_recovery_overdue',
    }
    scheduled_jobs = {
        "activities_sync_overdue": "event_group_activities",
        "availability_monitor_overdue": "availability",
        "fetcher_recent_invocation_missing": "fetcher_provider",
        "vid_missing_dispatch": "vid_dispatch",
        "vid_missing_health": "vid_health",
        "vid_missing_healing": "vid_healing",
        "weekly_recovery_overdue": "recovery",
    }
    inventory = inputs.get("edpa_scheduled_job_inventory") or {}
    planned_resources = list(resources(plan["planned_values"]["root_module"]))
    descriptor_address = EDPA + "google_monitoring_metric_descriptor.vid_labeling_scheduled_last_success"
    descriptor, = (row["values"] for row in planned_resources if row["address"] == descriptor_address)
    success_metric = "workload.googleapis.com/edpa.vid_labeling.scheduled_last_success"
    assert descriptor["project"] == project and descriptor["type"] == success_metric, descriptor_address
    assert (descriptor["metric_kind"], descriptor["value_type"], descriptor["unit"]) == (
        "GAUGE", "INT64", "s"
    ), descriptor_address
    assert {"task", "data_provider_name"} <= {label["key"] for label in descriptor["labels"]}, descriptor_address
    providers = inputs.get("edpa_fetcher_data_providers") or []
    wait = inputs.get("edpa_fetcher_freshness_wait_minutes", 20)
    if providers:
        fetcher_descriptor, = (
            row["values"] for row in planned_resources
            if row["address"] == EDPA + "google_monitoring_metric_descriptor.requisition_fetcher_latency"
        )
        assert fetcher_descriptor["type"] == "workload.googleapis.com/edpa.requisition_fetcher.fetch_latency"
        assert fetcher_descriptor["project"] == project
        assert (fetcher_descriptor["metric_kind"], fetcher_descriptor["value_type"], fetcher_descriptor["unit"]) == (
            "CUMULATIVE", "DISTRIBUTION", "s"
        )
        assert "edpa_data_provider_name" in {label["key"] for label in fetcher_descriptor["labels"]}
    recovery_descriptor, = (
        row["values"] for row in planned_resources
        if row["address"] == EDPA + "google_monitoring_metric_descriptor.availability_recovery_errors"
    )
    assert recovery_descriptor["type"] == "workload.googleapis.com/edpa.data_availability_recovery.errors"
    assert (recovery_descriptor["metric_kind"], recovery_descriptor["value_type"], recovery_descriptor["unit"]) == (
        "GAUGE", "INT64", "{error}"
    )
    assert "edpa_data_availability_recovery_edp_impression_path" in {
        label["key"] for label in recovery_descriptor["labels"]
    }
    vid_tasks = {"vid_dispatch": "dispatch", "vid_health": "health", "vid_healing": "healing"}
    found = {}
    for resource in planned_resources:
        if not resource["address"].startswith(prefix):
            continue
        alert = resource["values"]
        assert alert["project"] == project and alert["severity"] == "ERROR", resource["address"]
        assert set(alert["notification_channels"] or []) == set((route or {}).get("channels", [])), resource["address"]
        condition, = alert["conditions"]
        rule, = condition["condition_prometheus_query_language"]
        name = rule["alert_rule"]
        kind = scheduled_jobs.get(name)
        jobs = {key: row for key, row in inventory.items() if row["job"] == kind}
        if kind == "fetcher_provider":
            assert alert["user_labels"] == {"edpa_rollout_target": "fetcher-freshness"}, name
            jobs = {
                "requisition-fetcher-" + provider.removeprefix("dataProviders/"): {
                    "labels": {"edpa_data_provider_name": provider},
                    "max_age_seconds": wait * 60,
                }
                for provider in providers
            }
        if (
            (kind == "vid_healing" and not inputs.get("tee_consumers_enabled", True))
            or (kind == "fetcher_provider" and not inputs.get("requisition_fetcher_enabled", True))
        ):
            jobs = {}
        eligible = kind is None or bool(jobs)
        assert alert["enabled"] is (route is not None and eligible and (telemetry_enabled or name not in telemetry_dependent)), name
        assert resource["address"] == prefix + json.dumps(name) + "]", name
        if name == "event_group_run_failures":
            assert rule["query"].count("sum by (data_provider_name, operation)") == 2, name
            assert rule["query"].endswith(" > 0"), name
        if name == "monitor_gap_dates":
            gap, guard = rule["query"].split(" unless on (")
            keys, suppressor = guard.split(") (", 1)
            assert set(keys.split(",")) == {
                "data_provider_name",
                "edpa_data_availability_monitor_model_line",
                "edpa_data_availability_monitor_edp_impression_path",
                "edpa_data_availability_monitor_storage_root",
            }, name
            assert "monitor_overdue_gap_dates" in gap and gap.endswith(" > 0)"), name
            assert "no_completed_upload" in suppressor and suppressor.endswith(" > 0)"), name
        if name == "weekly_recovery_overdue" and eligible:
            assert 'count_over_time({"workload.googleapis.com/edpa.data_availability_recovery.errors"' in rule["query"], name
        if eligible:
            assert "project_id=" + json.dumps(project) in rule["query"], name
            assert all(term in rule["query"] for term in expected_terms.get(name, ())), name
        else:
            assert rule["query"] == "vector(0) > 0", name
        for job_id, job in jobs.items():
            if kind in vid_tasks:
                terms = [
                    json.dumps(success_metric),
                    'monitored_resource="generic_task"',
                    "task=" + json.dumps(vid_tasks[kind]),
                    "unless on ()",
                ]
                if kind != "vid_healing":
                    terms.append("data_provider_name=" + json.dumps(job["labels"]["data_provider_name"]))
                assert all(term in rule["query"] for term in terms), name
            if kind == "fetcher_provider":
                assert f"[{max(3600, wait * 60 + 120)}s:1m]" in rule["query"], job_id
                assert f'in {wait} minutes' in alert["display_name"], job_id
                assert all(
                    term in rule["query"]
                    for term in (
                        '"workload.googleapis.com/edpa.requisition_fetcher.fetch_latency_count"',
                        'monitored_resource="generic_task"',
                        'edpa_data_provider_name=' + json.dumps(job["labels"]["edpa_data_provider_name"]),
                        'unless on ()',
                    )
                ), name
                assert 'run.googleapis.com/request_count' not in rule["query"], name
            if kind == "event_group_activities":
                assert job["max_age_seconds"] == 90000, job_id
                for label in ("container_name", "data_provider_name"):
                    assert f'{label}={json.dumps(job["labels"][label])}' in rule["query"], job_id
            age = job["max_age_seconds"]
            assert '"edpa_scheduled_job_id",' in rule["query"], name
            assert json.dumps(job_id.replace("$", "$$")) in rule["query"], name
            if kind == "fetcher_provider":
                assert f") > {age}) unless on ()" in rule["query"], name
            else:
                assert f'vector(time() - {job["enabled_since_seconds"]}) > {age}' in rule["query"], name
        age = max((job["max_age_seconds"] for job in jobs.values()), default=0)
        interval = "7200s" if age > 604800 else "300s" if age > 90000 else "60s"
        assert rule["evaluation_interval"] == required_intervals.get(name, interval), name
        assert rule["duration"] == expected_periods.get(name, rule["duration"]), name
        found[name] = rule["query"]
    assert expected_terms.keys() <= found.keys(), expected_terms.keys() - found.keys()
    assert len(found) == 60, "Wrong number of function alert policies"
    assert scheduled_jobs.keys() <= found.keys(), scheduled_jobs.keys() - found.keys()
    real_queries = [q for q in found.values() if q != "vector(0) > 0"]
    assert len(real_queries) == len(set(real_queries)), "Duplicate function alert queries"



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
    parser.add_argument("--require-function-policies", metavar="PROJECT", help="Check the function catalog in a saved plan")
    parser.add_argument("--require-dispatch", action="store_true")
    parser.add_argument("--require-compliance", action="store_true")
    parser.add_argument("--expect-channel", action="append")
    args = parser.parse_args()
    plan = None
    if not args.routing_fixture:
        plan = json.loads(args.plan_json.read_text())
        if args.require_function_policies:
            check_function_policies(plan, args.require_function_policies)
        check_route(plan, args.require_dispatch, args.require_compliance, args.expect_channel)

    if args.routing_fixture:
        check_routing_fixture(args.plan_json)
