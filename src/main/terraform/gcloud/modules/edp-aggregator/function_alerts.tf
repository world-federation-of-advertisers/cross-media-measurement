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
    vid_recovery_twice = "300s"
  }

  edpa_schedule_alert_jobs = {
    activities_sync_overdue           = "event_group_activities"
    availability_monitor_overdue      = "availability"
    fetcher_recent_invocation_missing = "fetcher_provider"
    vid_missing_dispatch              = "vid_dispatch"
    vid_missing_health                = "vid_health"
    vid_missing_healing               = "vid_healing"
    weekly_recovery_overdue           = "recovery"
  }
  edpa_schedule_alert_identities = {
    for rule, kind in local.edpa_schedule_alert_jobs : rule => [
      for id, job in local.edpa_enabled_scheduled_jobs : id if job.job == kind
    ]
  }
  edpa_schedule_alert_queries = {
    for rule, ids in local.edpa_schedule_alert_identities : rule =>
    length(ids) == 0 ? "vector(0) > 0" : join(" or ", [for id in ids : local.edpa_scheduled_job_overdue[id]])
  }
  edpa_schedule_alert_ages = {
    for rule, ids in local.edpa_schedule_alert_identities : rule =>
    max(concat([0], [for id in ids : local.edpa_enabled_scheduled_jobs[id].max_age_seconds])...)
  }
  # Cloud Monitoring requires a slower evaluation when querying older samples.
  edpa_schedule_alert_intervals = {
    for rule, age in local.edpa_schedule_alert_ages : rule =>
    age > 604800 ? "7200s" : age > 90000 ? "300s" : "60s"
  }

  edpa_function_telemetry_dependent = toset([
    "activities_sync_overdue", "availability_monitor_overdue", "availability_monitor_run_errors",
    "availability_spurious_deletions", "event_group_run_failures", "fetcher_recent_invocation_missing", "monitor_gap_dates",
    "no_completed_upload", "upload_overdue", "vid_missing_dispatch", "vid_missing_health",
    "vid_missing_healing", "vid_upload_hygiene", "weekly_recovery_overdue",
  ])
  edpa_operator_function_names = sort([
    for config in var.cloud_function_configs : config.function_name
  ])
  edpa_event_function_names = [
    for key in ["data_watcher", "data_watcher_delete", "data_availability_sync", "data_availability_cleanup", "event_group_sync"] :
    var.cloud_function_configs[key].function_name
  ]
  # Match the explicit limits in the function module calls. The finalized DataWatcher
  # leaves its limit unset. Also skip optional caps set to the platform default.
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
    ) if cap != null
  ])
}

locals {
  # Keep the last checkpoint between passes. Select by checkpoint version, not export time:
  # an older instance can export late and must not revive a failure after a clean pass.
  fetcher_checkpoint_metric = "{\"workload.googleapis.com/edpa.requisition_fetcher.report_failure_checkpoint\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\""
  fetcher_checkpoint_window = "${var.edpa_fetcher_freshness_wait_minutes}m"
  fetcher_checkpoint_latest = "max by (edpa_data_provider_name) (max_over_time(${local.fetcher_checkpoint_metric},edpa_fetcher_pass_state=~\"failing|below_threshold\"}[${local.fetcher_checkpoint_window}]))"
  fetcher_checkpoint_failed = "max by (edpa_data_provider_name) (max_over_time(${local.fetcher_checkpoint_metric},edpa_fetcher_pass_state=\"failing\"}[${local.fetcher_checkpoint_window}]))"
  fetcher_checkpoint_start  = "max by (edpa_data_provider_name) (max_over_time(${local.fetcher_checkpoint_metric},edpa_fetcher_pass_state=\"streak_start\"}[${local.fetcher_checkpoint_window}]))"
  # Use the same history for the earliest allowed failure and missed checkpoints. This keeps an
  # old streak from reappearing when evidence of an intervening gap leaves the lookback.
  fetcher_checkpoint_history_seconds = 24 * 60 * 60
  fetcher_checkpoint_gap             = "max by (edpa_data_provider_name) (max_over_time(${local.fetcher_checkpoint_metric},edpa_fetcher_pass_state=\"checkpoint_gap\"}[${local.fetcher_checkpoint_history_seconds}s]))"

  edpa_function_alert_rules = {
    queue_function_http_errors = {
      name     = "Event and queue functions: sustained non-2xx responses"
      query    = "sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=~${jsonencode(join("|", local.edpa_event_function_names))},response_code_class!~\"2xx\"}[30m])) / (sum by (service_name) (increase({\"run.googleapis.com/request_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=~${jsonencode(join("|", local.edpa_event_function_names))}}[30m])) >= 5) > 0.05"
      duration = "120s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    function_memory = {
      severity = "WARNING"
      name     = "Cloud Run function memory above 85 percent"
      query    = "histogram_quantile(0.99, sum by (le,service_name) (rate({\"run.googleapis.com/container/memory/utilizations_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"cloud_run_revision\",service_name=~${jsonencode(join("|", local.edpa_operator_function_names))}}[5m]))) > 0.85"
      duration = "900s"
      action   = "Open the EDPA Infrastructure dashboard, then inspect Cloud Run revision request and error logs for this service."
    }
    data_watcher_timeout = {
      severity = "WARNING"
      name     = "DataWatcher processing latency above 400 seconds"
      query    = "histogram_quantile(0.95, sum by (le,job) (rate({\"workload.googleapis.com/edpa.data_watcher.processing_duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[15m]))) > 400"
      duration = "0s"
      action   = "Check DataWatcher logs and queued dispatch before replaying a done marker."
    }
    function_capacity = {
      severity = "WARNING"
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
    event_group_reconcile = {
      severity = "WARNING"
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
    # TODO(#5339): Enable after verifying consecutive report failures in Dev.
    fetcher_report_failures = {
      enabled = false
      name    = "Requisition Fetcher report failures on consecutive passes"
      query = join(" ", [
        "((${local.fetcher_checkpoint_failed} == ${local.fetcher_checkpoint_latest}) > ((time() - ${var.edpa_fetcher_freshness_wait_minutes * 60}) * 1000))",
        "and (${local.fetcher_checkpoint_start} > ((time() - ${local.fetcher_checkpoint_history_seconds}) * 1000))",
        "unless (${local.fetcher_checkpoint_start} <= ${local.fetcher_checkpoint_gap})",
      ])
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    fetcher_report_refusals = {
      name     = "Requisition Fetcher report refusals"
      query    = "sum by (edpa_data_provider_name) (increase({\"workload.googleapis.com/edpa.requisition_fetcher.report_refusals\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m])) > 0"
      duration = "0s"
      action   = "Check the EDPA Overview or Event Groups dashboard and look up the affected provider in the function execution logs."
    }
    event_group_run_failures = {
      name     = "Event Group Sync runs over 5 percent failures by operation"
      query    = "sum by (data_provider_name, operation) (increase({\"workload.googleapis.com/edpa.event_group.sync_run_operation_failure_ratio_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",le=\"+Inf\"}[5m])) - sum by (data_provider_name, operation) (increase({\"workload.googleapis.com/edpa.event_group.sync_run_operation_failure_ratio_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",le=\"0.05\"}[5m])) > 0"
      duration = "0s"
      action   = "Inspect this provider and operation in the Event Groups dashboard; invalid input and function aborts have separate policies."
    }
    # TODO(#5339): Enable after verifying per-provider freshness in Dev.
    fetcher_recent_invocation_missing = {
      enabled  = false
      name     = "Requisition Fetcher provider has not completed a pass in ${var.edpa_fetcher_freshness_wait_minutes} minutes"
      query    = local.edpa_schedule_alert_queries.fetcher_recent_invocation_missing
      duration = "0s"
      action   = "Find the affected EDP in EDPA Overview, compare report failures, and check Scheduler and Fetcher logs."
    }
    # TODO(#5339): Enable after verifying repeated 5xx responses and slow timeouts in Dev.
    requisition_fetcher_http_failures = {
      enabled  = false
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
    activities_sync_overdue = {
      name     = "Event Group Activities sync has not completed in 25 hours"
      query    = local.edpa_schedule_alert_queries.activities_sync_overdue
      duration = "0s"
      action   = "Find the CronJob in EDPA Overview and inspect the status and logs of its latest Kubernetes Job."
    }
    activities_errors = {
      name     = "Event Group Activities sync failed items"
      query    = "increase({\"workload.googleapis.com/edpa.event_group_activity.event_groups_processed\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",outcome=\"failed\",container_name=~\"sync-event-group-activities.*\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the daily CronJob, its latest Job logs, and the Event Groups dashboard."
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
  enabled = alltrue([
    try(each.value.enabled, true),
    var.operator_alert_notification_channels != null,
    length(lookup(local.edpa_schedule_alert_identities, each.key, ["unscheduled"])) > 0,
    var.edpa_function_metric_policies_enabled || !contains(local.edpa_function_telemetry_dependent, each.key),
  ])
  notification_channels = coalesce(var.operator_alert_notification_channels, [])
  severity              = try(each.value.severity, "ERROR")
  user_labels           = each.key == "fetcher_recent_invocation_missing" ? { edpa_rollout_target = "fetcher-freshness" } : {}

  lifecycle {
    precondition {
      condition = (
        each.key != "fetcher_recent_invocation_missing" ||
        !try(each.value.enabled, true) ||
        var.operator_alert_notification_channels == null ||
        !var.edpa_function_metric_policies_enabled ||
        var.edpa_fetcher_data_providers != null
      )
      error_message = "Set edpa_fetcher_data_providers from the validated Requisition Fetcher config before enabling Fetcher freshness alerts."
    }
  }

  conditions {
    display_name = each.value.name
    condition_prometheus_query_language {
      query                     = each.value.query
      duration                  = each.value.duration
      evaluation_interval       = lookup(merge(local.edpa_function_policy_evaluation_intervals, local.edpa_schedule_alert_intervals), each.key, "60s")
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
