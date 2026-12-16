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
  # Both gauges are emitted for the same delivery identity; a different storage
  # root, impression path, model line, or EDP must not suppress this series.
  edpa_no_completed_upload = "{\"workload.googleapis.com/edpa.data_availability.no_completed_upload\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
  edpa_delivery_identity = join(",", [
    "data_provider_name",
    "edpa_data_availability_monitor_model_line",
    "edpa_data_availability_monitor_edp_impression_path",
    "edpa_data_availability_monitor_storage_root",
  ])

  edpa_spurious_deletion_findings_time   = "{\"workload.googleapis.com/edpa.data_availability.monitor_spurious_deletion_check_time\",check_result=\"findings\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}"
  edpa_spurious_deletion_nonfinding_time = "{\"workload.googleapis.com/edpa.data_availability.monitor_spurious_deletion_check_time\",check_result!=\"findings\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}"
  edpa_spurious_deletion_identity        = local.edpa_delivery_identity

  edpa_availability_alert_rules = {
    availability_validation = {
      name     = "Availability snapshot validation failure"
      query    = "increase({\"workload.googleapis.com/edpa.data_availability.snapshot_validation_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_entity_keys = {
      name     = "Availability Sync unmapped entity keys"
      query    = "increase({\"workload.googleapis.com/edpa.event_group_activity.unmapped_entity_keys\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_rpc_transient = {
      name     = "Availability Sync transient Kingdom RPC errors"
      query    = "sum by (edpa_data_availability_sync_data_provider_key) (increase({\"workload.googleapis.com/edpa.data_availability.cmms_rpc_errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",edpa_data_availability_sync_status_code=~\"UNAVAILABLE|DEADLINE_EXCEEDED|RESOURCE_EXHAUSTED\"}[5m])) > 0"
      duration = "1800s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_rpc_persistent = {
      name     = "Availability Sync persistent Kingdom RPC errors"
      query    = "increase({\"workload.googleapis.com/edpa.data_availability.cmms_rpc_errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",edpa_data_availability_sync_status_code=~\"PERMISSION_DENIED|UNAUTHENTICATED|INVALID_ARGUMENT|NOT_FOUND|FAILED_PRECONDITION\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    upload_overdue = {
      name     = "Completed upload exceeds the configured delivery age"
      query    = "{\"workload.googleapis.com/edpa.data_availability.upload_overdue\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    no_completed_upload = {
      name     = "No completed upload for an active model line"
      query    = local.edpa_no_completed_upload
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    monitor_gap_dates = {
      name     = "Availability monitor found overdue missing dates"
      query    = "({\"workload.googleapis.com/edpa.data_availability.monitor_overdue_gap_dates\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0) unless on (${local.edpa_delivery_identity}) (${local.edpa_no_completed_upload})"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_spurious_deletions = {
      name = "Availability monitor found spurious deletions"
      # A warm process can re-export an old gauge with a new sample timestamp.
      # Keep one-shot clean/failed observations visible for the same window as the finding.
      query    = "group by (${local.edpa_spurious_deletion_identity}) ((max by (${local.edpa_spurious_deletion_identity}) (max_over_time(${local.edpa_spurious_deletion_findings_time}[10m])) > (time() * 1000 - 600000)) unless on (${local.edpa_spurious_deletion_identity}) (max by (${local.edpa_spurious_deletion_identity}) (max_over_time(${local.edpa_spurious_deletion_nonfinding_time}[10m])) >= on (${local.edpa_spurious_deletion_identity}) max by (${local.edpa_spurious_deletion_identity}) (max_over_time(${local.edpa_spurious_deletion_findings_time}[10m]))))"
      duration = "0s"
      action   = "Open EDPA Data availability and compare dated and undated findings for this provider, model line, impression path and storage root. Inspect the check logs for affected metadata before restoring it."
    }
    availability_other_date_issues = {
      name     = "Availability monitor found an incomplete date"
      query    = "increase({\"workload.googleapis.com/edpa.data_availability.date_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",edpa_data_availability_monitor_source=\"monitor\",edpa_data_availability_monitor_date_status=~\"without_done_blob|unprocessed_done|unpublished_availability\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_monitor_run_errors = {
      name     = "Availability Monitor check execution failed"
      query    = "increase({\"workload.googleapis.com/edpa.data_availability.monitor_runs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",outcome=\"error\"}[5m]) > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_monitor_overdue = {
      name     = "Availability Monitor provider or model line missed a scheduled check"
      query    = local.edpa_schedule_alert_queries.availability_monitor_overdue
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    weekly_recovery_errors = {
      name     = "Weekly metadata recovery errors"
      query    = "{\"workload.googleapis.com/edpa.data_availability_recovery.errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0"
      duration = "0s"
      action   = "Check the weekly metadata recovery Job and the Data availability dashboard; resolve the cause before retrying."
    }
    weekly_recovery_correctness = {
      name     = "Weekly metadata recovery found inconsistent metadata"
      query    = "max by (edpa_data_availability_recovery_edp_impression_path) (({\"workload.googleapis.com/edpa.data_availability_recovery.missing_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0) or ({\"workload.googleapis.com/edpa.data_availability_recovery.deleted_records_with_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0))"
      duration = "0s"
      action   = "Check the Missing blobs and Deleted records with blobs charts and the recovery Job logs. Confirm what was repaired and investigate why the discrepancies occurred."
    }
    weekly_recovery_overdue = {
      name     = "Weekly metadata recovery missed its scheduled run"
      query    = local.edpa_schedule_alert_queries.weekly_recovery_overdue
      duration = "0s"
      action   = "Check the CronJob and configured impression path."
    }
  }
}
