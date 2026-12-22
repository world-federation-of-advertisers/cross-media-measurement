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

"""Assert alert settings in the mocked CMMS Terraform test plans.

Initialize the CMMS module with `terraform init -backend=false` first.
TERRAFORM_BIN can select the Terraform executable. Set PROMTOOL_BIN, or put
promtool on PATH, to also run the rendered PromQL behavior tests.
"""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[5]
TERRAFORM = os.environ.get("TERRAFORM_BIN", "terraform")
PROMTOOL = os.environ.get("PROMTOOL_BIN") or shutil.which("promtool")
CMMS = ROOT / "src/main/terraform/gcloud/cmms"
EDPA = "module.edp_aggregator."
POLICY = "google_monitoring_alert_policy."
CHANNEL = "projects/halo-cmm-dev/notificationChannels/"
OUTCOME_SINK = "google_logging_project_sink.impression_validation_outcomes"
LEGACY = {
    POLICY + "dashboard_compliance_failures[0]": [CHANNEL + "4567"],
    EDPA + POLICY + "data_availability_cleanup_queue": [CHANNEL + "2345"],
    EDPA + POLICY + "data_availability_cleanup_failed_work_item": [CHANNEL + "2345"],
    **{
        EDPA + f"module.{name}." + POLICY + "dlq_alert": []
        for name in ("data_watcher_cloud_function", "data_watcher_delete_cloud_function")
    },
    **{
        EDPA + POLICY + f'vid_labeling_healing["{name}"]': [CHANNEL + "3456"]
        for name in (
            "approval_pending", "manifest_mismatch", "needs_attention",
            "out_of_retention", "stalled",
        )
    },
    **{
        EDPA + "module.vid_labeling_availability_monitoring."
        + POLICY + f'availability["{name}"]': [CHANNEL + "3456"]
        for name in (
            "availability_monitoring_errors", "availability_publication_age",
            "failed_availability_executions", "pending_availability_age",
            "terminal_availability_failures",
        )
    },
    **{
        EDPA + 'module.vid_labeling_dispatch_monitoring["dispatch"].'
        + POLICY + f'dispatch["{name}"]': [CHANNEL + "3456"]
        for name in ("failed", "retry_exhausted")
    },
}

FULFILMENT_QUEUE_LABELS = {"edpa_secure_computation_queue": "results-fulfiller-queue"}
WORKER_POLICY = EDPA + POLICY + "edpa_worker_and_infrastructure"
WORKER_TELEMETRY_RULES = {
    "fulfilment_failure_ratio",
    "fulfilment_report_latency",
    "fulfilment_requisition_latency",
    "oldest_active_cleanup",
    "oldest_active_fulfilment",
    "oldest_active_other",
    "oldest_active_vid",
    "vid_work_item_latency",
    "work_item_abandoned_replacement",
}


class EdpaObservabilityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The HCL fixture owns the mocked inputs. Terraform emits the plan JSON
        # so we can inspect nested policy resources without exposing module outputs.
        result = subprocess.run(
            [
                TERRAFORM, f"-chdir={CMMS}", "test", "-no-color", "-json", "-verbose",
                "-filter=tests/edpa_observability.tftest.hcl", "-var-file=envs/dev.tfvars",
            ],
            capture_output=True,
            text=True,
        )
        events = [json.loads(line) for line in result.stdout.splitlines()]
        if result.returncode:
            diagnostics = [
                f"{d['summary']}: {d['detail']}"
                for event in events
                if (d := event.get("diagnostic")) and d["severity"] == "error"
            ]
            raise RuntimeError("\n".join([result.stderr, *diagnostics]))
        cls.plans = {
            event["@testrun"]: {
                resource["address"]: resource["change"]["after"]
                for resource in event["test_plan"]["resource_changes"]
                if resource["type"] in ("google_monitoring_alert_policy", "google_monitoring_dashboard")
            }
            for event in events
            if event["type"] == "test_plan"
        }
        cls.outcome_sink = next(
            resource["change"]["after"]
            for event in events
            if event.get("@testrun") == "impression_validation_outcome_logs"
            for resource in event.get("test_plan", {}).get("resource_changes", [])
            if resource["address"] == OUTCOME_SINK
        )

    def dashboard(self, name):
        address = EDPA + f'google_monitoring_dashboard.edpa["{name}"]'
        return json.loads(self.plans["dashboard_panels"][address]["dashboard_json"])

    def dashboard_widgets(self, name):
        dashboard = self.dashboard(name)
        return {tile["widget"].get("title"): tile["widget"] for tile in dashboard["mosaicLayout"]["tiles"]}

    def test_outcome_sink_filter_matches_results_fulfiller_entries(self):
        expression = next(
            line.strip()
            for line in self.outcome_sink["filter"].splitlines()
            if line.strip().startswith("AND textPayload =~ ")
        )
        prefix = 'AND textPayload =~ "'
        self.assertTrue(expression.startswith(prefix) and expression.endswith('"'))
        pattern = expression[len(prefix) : -1]
        fixture = (
            ROOT
            / "src/test/kotlin/org/wfanet/measurement/edpaggregator/resultsfulfiller"
            / "impression_validation_outcomes.txt"
        )
        outcomes = fixture.read_text().splitlines()
        entries = [
            *outcomes,
            "Dec 21, 2026 5:53:10 PM "
            "org.wfanet.measurement.edpaggregator.resultsfulfiller."
            "RequisitionImpressionValidator logOutcome\nINFO: "
            + outcomes[0]
            + "\n",
        ]
        for entry in entries:
            with self.subTest(entry=entry):
                self.assertIsNotNone(re.fullmatch(pattern, entry))
        diagnostic = "WARNING: entity mentioned EDPA_IMPRESSION_VALIDATION_OUTCOME {}"
        self.assertIsNone(re.fullmatch(pattern, diagnostic))

    @unittest.skipUnless(PROMTOOL, "Set PROMTOOL_BIN to test the rendered PromQL")
    def test_work_item_age_chart_uses_latest_valid_read(self):
        widget = self.dashboard_widgets("edpa_fulfilment")["Oldest queued or running WorkItem by queue"]
        [dataset] = widget["xyChart"]["dataSets"]
        query = dataset["timeSeriesQuery"]["prometheusQuery"]
        project = self.plans["dashboard_panels"][EDPA + 'google_monitoring_dashboard.edpa["edpa_fulfilment"]']["project"]
        self.assert_work_item_age_query(query, project, empty_queue_value=0)

    @unittest.skipUnless(PROMTOOL, "Set PROMTOOL_BIN to test the rendered PromQL")
    def test_work_item_count_chart_uses_latest_valid_read(self):
        widget = self.dashboard_widgets("edpa_fulfilment")["WorkItems by queue and state"]
        [dataset] = widget["xyChart"]["dataSets"]
        query = dataset["timeSeriesQuery"]["prometheusQuery"]
        address = EDPA + 'google_monitoring_dashboard.edpa["edpa_fulfilment"]'
        series = self.work_item_series(self.plans["dashboard_panels"][address]["project"])
        state_label = "edpa_secure_computation_work_item_state"
        counts = {"queued": 4, "running": 2, "failed": 1, "succeeded": 0}
        inputs = [
            series("replica-a", "work_item_snapshot_time", "_ 55000000+0x13"),
            series("replica-a", "work_item_snapshot_valid", "_ 1+0x13"),
            # B's count poll times out, then succeeds with an empty queue.
            series("replica-b", "work_item_snapshot_time", "_ _ 115000000 175000000+0x11"),
            series("replica-b", "work_item_snapshot_valid", "_ _ 0 1+0x11"),
            # The independent age polls on B have the opposite outcomes.
            series("replica-b", "work_item_age_snapshot_time", "_ _ 115000000 175000000+0x11"),
            series("replica-b", "work_item_age_snapshot_valid", "_ _ 1 0+0x11"),
        ]
        populated = []
        empty = []
        for state, count in counts.items():
            attributes = {state_label: state}
            inputs.append(series("replica-a", "work_items_by_state", f"_ {count}+0x13", **attributes))
            inputs.append(series("replica-b", "work_items_by_state", "_ _ _ 0+0x11", **attributes))
            labels = self.promql_labels({**FULFILMENT_QUEUE_LABELS, **attributes})
            populated.append({"labels": labels, "value": count})
            empty.append({"labels": labels, "value": 0})
        self.assert_work_item_query(query, inputs, {
            "1m": populated,
            "2m": populated,  # The newer timeout does not hide A's counts.
            "3m": empty,  # B's newer successful zero counts replace A's.
            "12m": empty,
            "14m": [],  # A repeated export does not extend the freshness of the read.
        })

    def test_spurious_deletion_dashboard_matches_alert_identity(self):
        widgets = self.dashboard_widgets("edpa_data_availability")
        identity = (
            "data_provider_name",
            "edpa_data_availability_monitor_model_line",
            "edpa_data_availability_monitor_edp_impression_path",
            "edpa_data_availability_monitor_storage_root",
        )
        undated = widgets["Spurious deletions without a data date"]
        undated_filter = undated["xyChart"]["dataSets"][0]["timeSeriesQuery"]["timeSeriesFilter"]
        self.assertCountEqual(
            undated_filter["aggregation"]["groupByFields"],
            [f"metric.labels.{label}" for label in identity],
        )
        dated = widgets["Spurious deletions by data date (last 30 minutes)"]
        dated_query = dated["timeSeriesTable"]["dataSets"][0]["timeSeriesQuery"]["prometheusQuery"]
        grouping = ",".join((*identity, "edpa_data_availability_monitor_data_date"))
        self.assertTrue(dated_query.startswith(f"sum by ({grouping}) ("), dated_query)
        for filter_name in ("scheduled_provider", "availability_storage_root"):
            with self.subTest(filter_name=filter_name):
                self.assertIn(f"${{{filter_name}}}", undated_filter["filter"])
                self.assertIn(f"${{{filter_name}}}", dated_query)

    def test_dashboard_gates_all_upload_hygiene_counts(self):
        provider = "edpa_vid_labeling_monitor_data_provider"
        dashboard = self.dashboard("edpa_vid_labelling")
        self.assertIn(
            {"filterType": "METRIC_LABEL", "labelKey": provider}, dashboard["dashboardFilters"]
        )
        widgets = self.dashboard_widgets("edpa_vid_labelling")
        status = widgets["Upload hygiene crawl status"]
        status_query = status["timeSeriesTable"]["dataSets"][0]["timeSeriesQuery"]["prometheusQuery"]
        self.assertIn('"Crawl failed"', status_query)
        self.assertIn("upload_hygiene_check_time", status_query)
        self.assertEqual(status_query.count("@ end()"), 3, status_query)
        self.assertIn("604800000", status_query)  # Seven days, in milliseconds.
        # A widget matcher for the same label overrides the dashboard's pinned provider filter.
        for operator in ("=", "!"):
            self.assertNotIn(provider + operator, status_query)
        for title, metric in (
            ("Upload folders missing a done blob", "missing_done_blobs"),
            ("Files arriving after the done blob", "late_arriving_files"),
            ("Unregistered done blobs", "unregistered_done_blobs"),
            ("Ambiguous done marker layouts", "ambiguous_done_marker_layouts"),
            ("Done folders with zero impressions", "zero_impression_dates"),
        ):
            with self.subTest(title=title):
                query = widgets[title]["xyChart"]["dataSets"][0]["timeSeriesQuery"]["prometheusQuery"]
                self.assertIn(f'edpa.vid_labeling_monitor.{metric}"', query)
                self.assertIn("upload_hygiene_check_time", query)
                for operator in ("=", "!"):
                    self.assertNotIn(provider + operator, query)

    def test_existing_policy_routes(self):
        for run, expected in (
            ("legacy", LEGACY),
            ("routed", dict.fromkeys(LEGACY, [CHANNEL + "1234"])),
            ("opt_out", dict.fromkeys(LEGACY, [])),
        ):
            with self.subTest(run=run):
                self.assertEqual(self.plans[run].keys(), expected.keys())
                for address, channels in expected.items():
                    with self.subTest(address=address):
                        self.assertEqual(
                            self.plans[run][address]["notification_channels"], channels
                        )

    def test_function_policy_activation(self):
        address = EDPA + POLICY + 'edpa_function_and_job["availability_spurious_deletions"]'
        self.assertIs(self.plans["function_policies_default"][address]["enabled"], False)
        self.assertIs(self.plans["function_policies_enabled"][address]["enabled"], True)

    def test_worker_policy_routes_and_activation(self):
        # Turning the telemetry flag on cannot bypass an unset route. An approved
        # opt-out can still open incidents, but has no notification channel.
        gated = {f'{WORKER_POLICY}["{rule}"]' for rule in WORKER_TELEMETRY_RULES}
        always_eligible = {
            f'{WORKER_POLICY}["{rule}"]'
            for rule in (
                "results_fulfiller_empty_metadata_retries",
                "subpool_assigner_events_unrouted",
                "vid_rank_builder_overflow_fingerprints",
                "vid_rank_builder_backfill_rank_collisions",
                "vid_rank_builder_out_of_retention_backfill",
                "vid_labeler_app_mark_succeeded_failures",
                "vid_labeler_app_mark_completed_failures",
                "vid_labeler_labeling_errors",
                "subpool_assigner_drop_ratio",
                "vid_labeler_drop_ratio",
                "vid_rank_capacity",
                "fulfilment_mig_capacity",
                "vid_mig_capacity_subpool_assigner",
                "vid_mig_capacity_vid_rank_builder",
                "vid_mig_capacity_vid_labeler",
                "edpa_internal_rpc_errors",
                "edpa_internal_rpc_p95",
                "edpa_internal_memory",
                "edpa_internal_container_restarts",
                "edpa_system_rpc_errors",
                "edpa_system_rpc_p95",
                "edpa_system_memory",
                "edpa_system_container_restarts",
                "secure_public_rpc_errors",
                "secure_public_rpc_p95",
                "secure_public_memory",
                "secure_public_container_restarts",
                "secure_internal_rpc_errors",
                "secure_internal_rpc_p95",
                "secure_internal_memory",
                "secure_internal_container_restarts",
                "spanner_high_priority_cpu",
            )
        }
        expected = gated | always_eligible
        for run, channels, enabled in (
            ("worker_policies_unset", [], set()),
            ("worker_policies_default", [CHANNEL + "1234"], always_eligible),
            ("worker_policies_enabled", [CHANNEL + "1234"], expected),
            ("worker_policies_opt_out", [], always_eligible),
            ("worker_policies_opt_out_enabled", [], expected),
        ):
            with self.subTest(run=run):
                self.assertEqual(self.plans[run].keys(), expected)
                for address, planned in self.plans[run].items():
                    with self.subTest(address=address):
                        self.assertEqual(planned["notification_channels"], channels)
                        self.assertIs(planned["enabled"], address in enabled)

    def work_item_series(self, project):
        resource = {
            **FULFILMENT_QUEUE_LABELS,
            "project_id": project,
            "monitored_resource": "k8s_container",
            "location": "us-central1-a",
            "cluster_name": "cmms",
            "namespace_name": "default",
            "container_name": "secure-computation-internal-api-server-container",
        }

        def series(pod, metric, values, **labels):
            name = f"workload.googleapis.com/edpa.secure_computation.{metric}"
            labels = {**resource, "pod_name": pod, **labels}
            return {"series": self.promql_labels(labels, name), "values": values}

        return series

    @staticmethod
    def promql_labels(labels, metric=None):
        fields = [json.dumps(metric)] if metric is not None else []
        fields.extend(f"{key}={json.dumps(value)}" for key, value in labels.items())
        return "{" + ",".join(fields) + "}"

    def assert_work_item_age_query(self, query, project, empty_queue_value):
        series = self.work_item_series(project)
        snapshot_time = "work_item_age_snapshot_time"
        valid = "work_item_age_snapshot_valid"
        age = "oldest_active_work_item_age"
        # A fresh breach, a later timeout on another replica, then a successful
        # empty read. Keep re-exporting both times to exercise actual read expiry.
        inputs = [
            series("replica-a", snapshot_time, "_ 55000000+0x13"),
            series("replica-a", valid, "_ 1+0x13"),
            series("replica-a", age, "_ 11400+0x13"),
            series("replica-b", snapshot_time, "_ _ 115000000 175000000+0x11"),
            series("replica-b", valid, "_ _ 0 1+0x11"),
            series("replica-b", age, "_ _ _ 0+0x11"),
        ]
        cases = {
            "1m": 11400,
            "2m": 11400,  # Timeout cannot suppress replica A.
            "3m": empty_queue_value,  # Fresh zero supersedes replica A.
            "12m": empty_queue_value,
            "14m": None,  # A re-export is not a fresh read.
        }
        queue = self.promql_labels(FULFILMENT_QUEUE_LABELS)
        self.assert_work_item_query(query, inputs, {
            time: [] if value is None else [{"labels": queue, "value": value}]
            for time, value in cases.items()
        })

    def assert_work_item_query(self, query, inputs, cases):
        fixture = {
            "evaluation_interval": "1m",
            "tests": [{
                "interval": "1m",
                "input_series": inputs,
                "promql_expr_test": [
                    {
                        "expr": query,
                        "eval_time": time,
                        "exp_samples": expected_samples,
                    }
                    for time, expected_samples in cases.items()
                ],
            }],
        }
        with TemporaryDirectory() as directory:
            path = Path(directory) / "work-item-snapshot.json"
            path.write_text(json.dumps(fixture))
            result = subprocess.run(
                [PROMTOOL, "test", "rules", str(path)], capture_output=True, text=True
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    @unittest.skipUnless(PROMTOOL, "Set PROMTOOL_BIN to test the rendered PromQL")
    def test_work_item_age_alert_uses_latest_valid_read(self):
        policy = self.plans["worker_policies_enabled"][f'{WORKER_POLICY}["oldest_active_fulfilment"]']
        [condition] = policy["conditions"]
        [promql] = condition["condition_prometheus_query_language"]
        self.assert_work_item_age_query(promql["query"], "halo-cmm-dev", empty_queue_value=None)

    def test_worker_and_infrastructure_query_selectors(self):
        policies = self.plans["worker_policies_enabled"]
        project = 'project_id="halo-cmm-dev"'
        vm = f'{project},monitored_resource="gce_instance"'
        container = f'{project},monitored_resource="k8s_container"'
        fulfilment_outcome = (
            '"workload.googleapis.com/edpa.results_fulfiller.requisitions_processed_by_provider",'
            f'{vm},edpa_data_provider_name!=""'
        )
        internal_rpc = (
            '"workload.googleapis.com/rpc.server.duration_count",'
            f'{container},container_name="edp-aggregator-internal-api-server-container",'
            'rpc_service!~"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*"'
        )
        # Count complete selectors, including those repeated on different
        # operands: a correct denominator alone cannot cover a wrong numerator.
        for rule, selectors in {
            "fulfilment_failure_ratio": (
                (f"{{{fulfilment_outcome}}}[1h]", 1),
                (f'{{{fulfilment_outcome},edpa_results_fulfiller_status="failure"}}[1h]', 1),
                (f'{{{fulfilment_outcome},edpa_results_fulfiller_status="failure"}}[5m]', 3),
            ),
            "fulfilment_report_latency": (
                (f'{{"workload.googleapis.com/edpa.results_fulfiller.report_fulfillment_latency_by_provider_bucket",'
                 f'{vm},edpa_data_provider_name!=""}}[1h]', 1),
            ),
            "fulfilment_requisition_latency": (
                (f'{{"workload.googleapis.com/edpa.results_fulfiller.requisition_fulfillment_latency_by_provider_bucket",'
                 f'{vm},edpa_data_provider_name!=""}}[1h]', 1),
            ),
            "oldest_active_fulfilment": (
                (f'{{"workload.googleapis.com/edpa.secure_computation.oldest_active_work_item_age",'
                 f'{container},container_name="secure-computation-internal-api-server-container",'
                 'edpa_secure_computation_queue="results-fulfiller-queue"}', 1),
            ),
            "vid_labeler_app_mark_completed_failures": (
                (f'{{"workload.googleapis.com/edpa.vid_labeler_app.mark_availability_syncing_failures",{vm}}}[5m]', 1),
                ("sum by (edpa_vid_labeler_app_data_provider,edpa_vid_labeler_app_model_line)", 1),
            ),
            "vid_work_item_latency": (
                (f'{{"workload.googleapis.com/edpa.vid_labeler_app.work_item_duration_v2_bucket",{vm}}}[1h]', 1),
                ("sum by (le,edpa_vid_labeler_app_data_provider,edpa_vid_labeler_app_model_line)", 1),
            ),
            "edpa_internal_rpc_errors": (
                (f"{{{internal_rpc}}}[5m]", 1),
                (f'{{{internal_rpc},rpc_grpc_status_code=~"1|2|4|13|14"}}[5m]', 1),
            ),
        }.items():
            with self.subTest(rule=rule):
                policy = policies[f'{WORKER_POLICY}["{rule}"]']
                [condition] = policy["conditions"]
                [promql] = condition["condition_prometheus_query_language"]
                query = promql["query"]
                for selector, occurrences in selectors:
                    self.assertEqual(query.count(selector), occurrences, selector)


if __name__ == "__main__":
    unittest.main()
