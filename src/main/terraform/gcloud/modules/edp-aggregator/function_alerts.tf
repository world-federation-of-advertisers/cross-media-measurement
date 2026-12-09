# Copyright 2025 The Cross-Media Measurement Authors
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

locals {
  # Cloud Monitoring requires longer evaluation intervals when the query
  # looks beyond the most recent 25 hours of samples.
  edpa_function_policy_evaluation_intervals = {
    activities_missing              = "300s"
    availability_monitor_overdue    = "300s"
    fetcher_recent_provider_missing = "300s"
    vid_missing_dispatch            = "300s"
    vid_missing_healing             = "300s"
    vid_missing_health              = "300s"
    vid_recovery_twice              = "300s"
    weekly_recovery_overdue         = "7200s"
  }

  edpa_paused_function_policies = {
    fetcher_recent_provider_missing = var.requisition_fetcher_scheduler_config.paused
    vid_missing_healing             = var.vid_labeling_healing_controller_scheduler_config.paused
  }

  edpa_function_telemetry_dependent = toset([
    "activities_missing", "availability_monitor_overdue", "availability_monitor_run_errors",
    "event_group_run_failures", "fetcher_recent_provider_missing", "monitor_gap_dates",
    "no_completed_upload", "upload_overdue", "vid_missing_dispatch", "vid_missing_health",
    "vid_missing_healing", "weekly_recovery_overdue",
  ])
  edpa_operator_function_names = sort([
    for config in var.cloud_function_configs : config.function_name
  ])
  edpa_event_function_names = [
    for key in ["data_watcher", "data_watcher_delete", "data_availability_sync", "data_availability_cleanup", "event_group_sync"] :
    var.cloud_function_configs[key].function_name
  ]
  # Match the explicit limits in the function module calls. The finalized DataWatcher
  # leaves its limit unset; there is no configured cap to compare for that function.
  edpa_function_instance_caps = {
    (var.cloud_function_configs.data_watcher_delete.function_name)             = var.data_watcher_delete_max_instances
    (var.cloud_function_configs.requisition_fetcher.function_name)             = 1
    (var.cloud_function_configs.event_group_sync.function_name)                = 1
    (var.cloud_function_configs.data_availability_sync.function_name)          = 5
    (var.cloud_function_configs.data_availability_cleanup.function_name)       = var.data_availability_cleanup_max_instances
    (var.cloud_function_configs.vid_labeling_dispatcher.function_name)         = 1
    (var.cloud_function_configs.vid_labeling_monitor.function_name)            = 1
    (var.cloud_function_configs.vid_labeling_healing_controller.function_name) = 1
  }
  edpa_function_instance_cap_query = join(" or ", [
    for service, cap in local.edpa_function_instance_caps : format(
      "sum by (service_name) ({%s,project_id=%s,monitored_resource=%s,service_name=%s,state=%s}) >= %d",
      jsonencode("run.googleapis.com/container/instance_count"),
      jsonencode(local.google_project_id),
      jsonencode("cloud_run_revision"),
      jsonencode(service),
      jsonencode("active"),
      cap,
    )
  ])
}

locals {
  edpa_function_alert_rules = {
    queue_function_http_errors = {
      name     = "Event and queue functions: sustained non-2xx responses"
      query    = "sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=~${jsonencode(join("|", local.edpa_event_function_names))},response_code_class!~\"2xx\"}[30m])) / (sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=~${jsonencode(join("|", local.edpa_event_function_names))}}[30m])) >= 5) > 0.05"
      duration = "120s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    function_memory = {
      name     = "Cloud Run function memory above 85 percent"
      query    = "histogram_quantile(0.99, sum by (le,service_name) (rate({\"run.googleapis.com/container/memory/utilizations_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=~${jsonencode(join("|", local.edpa_operator_function_names))}}[5m]))) > 0.85"
      duration = "900s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    data_watcher_timeout = {
      name     = "DataWatcher processing latency above 400 seconds"
      query    = "histogram_quantile(0.95, sum by (le,job) (rate({\"workload.googleapis.com/edpa.data_watcher.processing_duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[15m]))) > 400"
      duration = "0s"
      action   = "Check DataWatcher logs and queued dispatch before replaying a done marker."
    }
    function_capacity = {
      name     = "Cloud Run functions at their configured instance limit"
      query    = "${local.edpa_function_instance_cap_query}"
      duration = "1800s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    event_group_function = {
      name     = "Event Group Sync function failures"
      query    = "increase({\"workload.googleapis.com/edpa.event_group.sync_function_failure\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    event_group_invalid = {
      name     = "Invalid Event Groups"
      query    = "increase({\"workload.googleapis.com/edpa.event_group.invalid_event_group_failure\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    event_group_unmapped = {
      name     = "Unmapped Event Groups"
      query    = "increase({\"workload.googleapis.com/edpa.event_group.unmapped\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    event_group_unmapped_accounts = {
      name     = "Unmapped Event Group accounts"
      query    = "increase({\"workload.googleapis.com/edpa.event_group.unmapped_client_accounts\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    event_group_reconcile = {
      name     = "Event Group account reconciliation failures"
      query    = "increase({\"workload.googleapis.com/edpa.event_group.unlinked_reconcile_failure\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    fetcher_storage_errors = {
      name     = "Requisition Fetcher storage failures"
      query    = "increase({\"workload.googleapis.com/edpa.requisition_fetcher.storage_fails\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    fetcher_report_failures = {
      name     = "Requisition Fetcher persistent reporting failures"
      query    = "sum by (edpa_data_provider_name) (increase({\"workload.googleapis.com/edpa.requisition_fetcher.report_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m])) > 0"
      duration = "1800s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    fetcher_report_refusals = {
      name     = "Requisition Fetcher report refusals"
      query    = "sum by (edpa_data_provider_name) (increase({\"workload.googleapis.com/edpa.requisition_fetcher.report_refusals\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m])) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    fetcher_page_reductions = {
      name     = "Requisition Fetcher persistent page reductions"
      query    = "sum by (edpa_data_provider_name) (increase({\"workload.googleapis.com/edpa.requisition_fetcher.page_size_reductions\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m])) > 0"
      duration = "1800s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    event_group_run_failures = {
      name     = "Event Group Sync runs over 5 percent item failures"
      query    = "sum by (data_provider_name) (increase({\"workload.googleapis.com/edpa.event_group.sync_run_failure_ratio_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",le=\"+Inf\"}[5m])) - sum by (data_provider_name) (increase({\"workload.googleapis.com/edpa.event_group.sync_run_failure_ratio_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",le=\"0.05\"}[5m])) > 0"
      duration = "0s"
      action   = "Inspect the failed run for this provider; invalid input and function aborts have separate policies."
    }
    fetcher_latency = {
      name     = "Requisition Fetcher p95 above four minutes"
      query    = "histogram_quantile(0.95, sum by (le,edpa_data_provider_name) (rate({\"workload.googleapis.com/edpa.requisition_fetcher.fetch_latency_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[15m]))) > 240"
      duration = "0s"
      action   = "Compare fetch volume, backing RPCs, and instance pressure in EDPA Overview."
    }
    fetcher_recent_provider_missing = {
      name     = "Previously reporting Fetcher provider has no samples for 20 minutes"
      query    = "sum by (edpa_data_provider_name) (increase({\"workload.googleapis.com/edpa.requisition_fetcher.fetch_latency_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[7d])) > 0 unless on (edpa_data_provider_name) sum by (edpa_data_provider_name) (increase({\"workload.googleapis.com/edpa.requisition_fetcher.fetch_latency_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[20m])) > 0"
      duration = "0s"
      action   = "Check the configured provider, Scheduler, and the Fetcher logs. The rule requires history and an independently verified normal runtime shorter than the grace period."
    }
    requisition_fetcher_http_failures = {
      name     = "Requisition fetcher: all recent requests fail"
      query    = "(sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.requisition_fetcher.function_name)},response_code_class=\"5xx\"}[15m])) == sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.requisition_fetcher.function_name)}}[15m]))) and on (service_name) (sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.requisition_fetcher.function_name)}}[15m])) >= 3)"
      duration = "0s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    vid_labeling_dispatcher_http_failures = {
      name     = "Vid labeling dispatcher: all recent requests fail"
      query    = "(sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_dispatcher.function_name)},response_code_class=\"5xx\"}[15m])) == sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_dispatcher.function_name)}}[15m]))) and on (service_name) (sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_dispatcher.function_name)}}[15m])) >= 3)"
      duration = "0s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    vid_labeling_healing_controller_http_failures = {
      name     = "Vid labeling healing controller: all recent requests fail"
      query    = "(sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_healing_controller.function_name)},response_code_class=\"5xx\"}[30m])) == sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_healing_controller.function_name)}}[30m]))) and on (service_name) (sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_healing_controller.function_name)}}[30m])) >= 6)"
      duration = "0s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    data_availability_monitor_http_failure = {
      name     = "Data availability monitor: HTTP 5xx"
      query    = "sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.data_availability_monitor.function_name)},response_code_class=\"5xx\"}[5m])) > 0"
      duration = "0s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    vid_labeling_monitor_http_failure = {
      name     = "Vid labeling monitor: HTTP 5xx"
      query    = "sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=${jsonencode(var.cloud_function_configs.vid_labeling_monitor.function_name)},response_code_class=\"5xx\"}[5m])) > 0"
      duration = "0s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    activities_errors = {
      name     = "Event Group Activities sync failed items"
      query    = "increase({\"workload.googleapis.com/edpa.event_group_activity.event_groups_processed\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",outcome=\"failed\",container_name=~\"sync-event-group-activities.*\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the daily CronJob, its latest Job logs, and the Event Groups dashboard."
    }
    activities_missing = {
      name     = "Previously reporting Event Group Activities job missed its daily run"
      query    = "max by (container_name) (present_over_time({\"workload.googleapis.com/edpa.event_group_activity.sync_latency_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=~\"sync-event-group-activities.*\"}[7d])) unless on (container_name) max by (container_name) (present_over_time({\"workload.googleapis.com/edpa.event_group_activity.sync_latency_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=~\"sync-event-group-activities.*\"}[25h]))"
      duration = "0s"
      action   = "Check the last started Job and its configuration. The history-based rule requires an earlier sample for each job."
    }
  }
}

# New operator policies stay disabled while the shared route is unset.
resource "google_monitoring_alert_policy" "edpa_function_and_job" {
  for_each = merge(
    local.edpa_function_alert_rules,
    local.edpa_availability_alert_rules,
    local.edpa_vid_job_alert_rules,
  )
  project      = local.google_project_id
  display_name = "EDPA: ${each.value.name}"
  combiner     = "OR"
  enabled = var.operator_alert_notification_channels != null && !lookup(local.edpa_paused_function_policies, each.key, false) && (
    var.edpa_function_metric_policies_enabled || !contains(local.edpa_function_telemetry_dependent, each.key)
  )
  notification_channels = coalesce(var.operator_alert_notification_channels, [])
  severity              = "ERROR"

  conditions {
    display_name = each.value.name
    condition_prometheus_query_language {
      query                     = each.value.query
      duration                  = each.value.duration
      evaluation_interval       = lookup(local.edpa_function_policy_evaluation_intervals, each.key, "60s")
      rule_group                = "edpa_functions_and_jobs"
      alert_rule                = each.key
      disable_metric_validation = true
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = each.value.action
  }
}
