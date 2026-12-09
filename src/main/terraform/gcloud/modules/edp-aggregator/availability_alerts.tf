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
    availability_cleanup_retry = {
      name     = "Availability cleanup WorkItems require operator retry"
      query    = "increase({\"workload.googleapis.com/edpa.data_availability.cleanup_work_item_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[5m]) > 0"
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
      query    = "{\"workload.googleapis.com/edpa.data_availability.no_completed_upload\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    monitor_gap_dates = {
      name     = "Availability monitor found missing dates"
      query    = "{\"workload.googleapis.com/edpa.data_availability.monitor_gap_dates\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    noncanonical_spurious_deletion_count = {
      name     = "Availability monitor found noncanonical deleted metadata"
      query    = "{\"workload.googleapis.com/edpa.data_availability.noncanonical_spurious_deletion_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"} > 0"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    availability_other_date_issues = {
      name     = "Availability monitor found an incomplete or deleted date"
      query    = "increase({\"workload.googleapis.com/edpa.data_availability.date_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\",edpa_data_availability_monitor_source=\"monitor\",edpa_data_availability_monitor_date_status=~\"without_done_blob|unprocessed_done|unpublished_availability|spurious_deletion\"}[5m]) > 0"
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
      query    = "time() - max by (data_provider_name, edpa_data_availability_monitor_storage_root, edpa_data_availability_monitor_model_line, edpa_data_availability_monitor_edp_impression_path) (max_over_time({\"workload.googleapis.com/edpa.data_availability.monitor_last_success\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"generic_task\"}[7d])) > 90000"
      duration = "0s"
      action   = "Check the Data availability dashboard, compare the affected provider and model line with its delivery plan, and inspect the relevant function execution logs."
    }
    weekly_recovery_errors = {
      name     = "Weekly metadata recovery errors"
      query    = "{\"workload.googleapis.com/edpa.data_availability_recovery.errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0"
      duration = "0s"
      action   = "Check the weekly metadata recovery Job and the Data availability dashboard; resolve the cause before retrying."
    }
    weekly_recovery_failed_blobs = {
      name     = "Weekly metadata recovery blob failures"
      query    = "{\"workload.googleapis.com/edpa.data_availability_recovery.failed_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0"
      duration = "0s"
      action   = "Check the weekly metadata recovery Job and the Data availability dashboard; resolve the cause before retrying."
    }
    weekly_recovery_failed_undeletes = {
      name     = "Weekly metadata recovery undelete failures"
      query    = "{\"workload.googleapis.com/edpa.data_availability_recovery.failed_undeletes\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0"
      duration = "0s"
      action   = "Check the weekly metadata recovery Job and the Data availability dashboard; resolve the cause before retrying."
    }
    weekly_recovery_missing_blobs = {
      name     = "Weekly metadata recovery found missing blobs"
      query    = "{\"workload.googleapis.com/edpa.data_availability_recovery.missing_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0"
      duration = "0s"
      action   = "Check the weekly metadata recovery Job and the Data availability dashboard; resolve the cause before retrying."
    }
    weekly_recovery_deleted_records_with_blobs = {
      name     = "Weekly metadata recovery found deleted records with blobs"
      query    = "{\"workload.googleapis.com/edpa.data_availability_recovery.deleted_records_with_blobs\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"} > 0"
      duration = "0s"
      action   = "Check the weekly metadata recovery Job and the Data availability dashboard; resolve the cause before retrying."
    }
    weekly_recovery_overdue = {
      name     = "Previously reporting weekly recovery missed its run"
      query    = "max by (edpa_data_availability_recovery_edp_impression_path) (present_over_time({\"workload.googleapis.com/edpa.data_availability_recovery.errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"}[28d])) unless on (edpa_data_availability_recovery_edp_impression_path) max by (edpa_data_availability_recovery_edp_impression_path) (present_over_time({\"workload.googleapis.com/edpa.data_availability_recovery.errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"}[8d]))"
      duration = "0s"
      action   = "Check the CronJob and configured impression path. Requires an earlier sample from the same path."
    }
  }
}
