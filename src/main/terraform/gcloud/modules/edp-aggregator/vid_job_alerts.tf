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
  edpa_vid_upload_hygiene_findings_time   = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.upload_hygiene_check_time\",check_result=\"findings\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}"
  edpa_vid_upload_hygiene_nonfinding_time = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.upload_hygiene_check_time\",check_result!=\"findings\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}"
  edpa_vid_upload_hygiene_identity        = "edpa_vid_labeling_monitor_data_provider"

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
    vid_upload_hygiene = {
      name = "VID upload hygiene issues"
      # A warm process can re-export an old gauge with a new sample timestamp.
      # Keep one-shot clean/failed observations visible for the same window as the finding.
      query    = "group by (${local.edpa_vid_upload_hygiene_identity}) ((max by (${local.edpa_vid_upload_hygiene_identity}) (max_over_time(${local.edpa_vid_upload_hygiene_findings_time}[10m])) > (time() * 1000 - 600000)) unless on (${local.edpa_vid_upload_hygiene_identity}) (max by (${local.edpa_vid_upload_hygiene_identity}) (max_over_time(${local.edpa_vid_upload_hygiene_nonfinding_time}[10m])) >= on (${local.edpa_vid_upload_hygiene_identity}) max by (${local.edpa_vid_upload_hygiene_identity}) (max_over_time(${local.edpa_vid_upload_hygiene_findings_time}[10m]))))"
      duration = "0s"
      action   = "Open EDPA VID labelling and filter to the provider. Use the five hygiene panels and crawl logs to locate the issue and coordinate an input fix with that EDP."
    }
    data_quality_check_failed = {
      name     = "VID monitor data quality check failed"
      query    = "{\"workload.googleapis.com/edpa.vid_labeling_monitor.data_quality_check_failed\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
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
      query    = local.edpa_schedule_alert_queries.vid_missing_dispatch
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_missing_health = {
      name     = "Scheduled VID health has no recent success"
      query    = local.edpa_schedule_alert_queries.vid_missing_health
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
    vid_missing_healing = {
      name     = "Scheduled VID healing has no recent success"
      query    = local.edpa_schedule_alert_queries.vid_missing_healing
      duration = "0s"
      action   = "Open EDPA VID labelling and inspect the failed task and provider before starting a replay or recovery."
    }
  }
}
