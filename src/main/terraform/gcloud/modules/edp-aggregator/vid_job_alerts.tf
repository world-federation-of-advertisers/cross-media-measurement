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
  # Support the minute cadence and the documented hourly fallback. Other cron
  # schedules use the daily grace until a specific alert interval is configured.
  edpa_vid_dispatch_max_age_seconds = try(
    tonumber(regex("^[*]/([0-9]+) [*] [*] [*] [*]$", var.vid_labeling_dispatch_scheduler_config.schedule)[0]) * 240,
    (tonumber(regex("^[0-9]+ [*]/([0-9]+) [*] [*] [*]$", var.vid_labeling_dispatch_scheduler_config.schedule)[0]) + 1) * 3600,
    25 * 3600,
  )
  edpa_vid_job_alert_rules = {
    uploads_stuck = {
      name     = "VID monitor uploads stuck"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.uploads_stuck\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    failed_uploads = {
      name     = "VID monitor failed uploads"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.failed_uploads\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    dispatch_errors = {
      name     = "VID monitor dispatch errors"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.dispatch_errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    recovery_exhausted = {
      name     = "VID monitor recovery exhausted"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.recovery_exhausted\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    recovery_unrecoverable = {
      name     = "VID monitor recovery unrecoverable"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.recovery_unrecoverable\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    missing_labeled_outputs = {
      name     = "VID monitor missing labeled outputs"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.missing_labeled_outputs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    missing_raw_files = {
      name     = "VID monitor missing raw files"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.missing_raw_files\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    missing_done_blobs = {
      name     = "VID monitor missing done blobs"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.missing_done_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    late_arriving_files = {
      name     = "VID monitor late arriving files"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.late_arriving_files\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    unregistered_done_blobs = {
      name     = "VID monitor unregistered done blobs"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.unregistered_done_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    ambiguous_done_marker_layouts = {
      name     = "VID monitor ambiguous done marker layouts"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.ambiguous_done_marker_layouts\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    zero_impression_dates = {
      name     = "VID monitor zero impression dates"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.zero_impression_dates\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    data_quality_check_failed = {
      name     = "VID monitor data quality check failed"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.data_quality_check_failed\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_dispatch_latency = {
      name     = "VID dispatch p95 above 400 seconds"
      query    = "histogram_quantile(0.95, sum by (le,job,edpa_vid_labeling_dispatcher_data_provider) (rate({\"workload.googleapis.com/edpa.vid_labeling_dispatcher.dispatch_duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[15m]))) > 400"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_correction_candidates = {
      name     = "VID dispatcher found correction candidates"
      query    = "increase({\"workload.googleapis.com/edpa.vid_labeling_dispatcher.correction_candidates\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_recovery_twice = {
      name     = "VID recovery step failures in consecutive daily windows"
      query    = "(sum by (edpa_vid_labeling_monitor_data_provider) (increase({\"workload.googleapis.com/edpa.vid_labeling_monitor.recovery_step_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[8h])) > 0) and on (edpa_vid_labeling_monitor_data_provider) (sum by (edpa_vid_labeling_monitor_data_provider) (increase({\"workload.googleapis.com/edpa.vid_labeling_monitor.recovery_step_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[8h] offset 1d)) > 0)"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_missing_dispatch = {
      name     = "Scheduled VID dispatch has no recent success"
      query    = "time() - max by (task, data_provider_name) (max_over_time({\"workload.googleapis.com/edpa.vid_labeling.scheduled_last_success\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",task=\"dispatch\"}[7d])) > ${local.edpa_vid_dispatch_max_age_seconds}"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_missing_health = {
      name     = "Scheduled VID health has no recent success"
      query    = "time() - max by (task, data_provider_name) (max_over_time({\"workload.googleapis.com/edpa.vid_labeling.scheduled_last_success\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",task=\"health\"}[7d])) > 90000"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_missing_healing = {
      name     = "Scheduled VID healing has no recent success"
      query    = "time() - max by (task, data_provider_name) (max_over_time({\"workload.googleapis.com/edpa.vid_labeling.scheduled_last_success\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",task=\"healing\"}[7d])) > 1200"
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
  }
}
