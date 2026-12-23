# Copyright 2023 The Cross-Media Measurement Authors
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

variable "log_measurement_values" {
  description = "Enable measurement-value diagnostics in the Halo ResultsFulfiller example. Markets may set this to false."
  type        = bool
  default     = true
  nullable    = false
}

variable "edpa_operator_dashboards_enabled" {
  description = "Deploy the six EDPA operator dashboards after verifying their metric producers and configured scheduled jobs."
  type        = bool
  default     = false
  nullable    = false
}

variable "cluster_location" {
  description = "Location of Kubernetes clusters. Defaults to provider zone."
  type        = string
  default     = null
}

variable "cluster_release_channel" {
  description = "Release channel for GKE clusters."
  type        = string
  default     = "REGULAR"
  nullable    = false
}

variable "key_ring_name" {
  description = "Name of the KMS key ring."
  type        = string
}

variable "key_ring_location" {
  description = "Location of the KMS key ring. Defaults to provider region."
  type        = string
  default     = null
}

variable "spanner_instance_name" {
  description = "Google Cloud Spanner instance name."
  type        = string
  default     = "halo-cmms"
  nullable    = false
}

variable "kingdom_schema_reader_service_account" {
  description = "Service account email used to verify Kingdom schema readiness during deployment."
  type        = string
  default     = null
}

variable "spanner_instance_config" {
  description = "Google Cloud Spanner instance configuration name."
  type        = string
  default     = "regional-us-central1"
  nullable    = false
}

variable "spanner_processing_units" {
  description = "Number of processing units allocated to the Spanner instance."
  type        = number
  default     = 100
  nullable    = false
}

variable "storage_bucket_name" {
  description = "Name of Google Cloud Storage bucket."
  type        = string
  nullable    = false
}

variable "storage_bucket_location" {
  description = "Location of the Google Cloud Storage bucket. Defaults to provider region."
  type        = string
  default     = null
}

variable "postgres_instance_name" {
  description = "Name of the PostgreSQL Cloud SQL instance."
  type        = string
  default     = "halo"
  nullable    = false
}

variable "postgres_instance_tier" {
  description = "Tier (machine type) of the PostgreSQL Cloud SQL instance."
  type        = string
  # Leave connection headroom for 32-slot Reporting pools, rollout replicas, and other clients.
  default  = "db-custom-2-8192"
  nullable = false
}

variable "postgres_password" {
  description = "Password for postgres user."
  type        = string
  sensitive   = true
  nullable    = false
}

variable "secure_computation_storage_bucket_name" {
  description = "Name of Google Cloud Storage bucket for Secure Computation."
  type        = string
  nullable    = false
}

variable "edpa_config_files_bucket_name" {
  description = "Name of Google Cloud Storage bucket for Edp Aggregator cloud functions' configs."
  type        = string
  nullable    = false
}

variable "vid_models_storage_bucket_name" {
  description = "Name of Google Cloud Storage bucket for the VID Labeling pipeline's compiled VID model blobs."
  type        = string
  nullable    = false
}

variable "terraform_service_account" {
  description = "Email of the Terraform deployment service account. Must already be able to manage project IAM bindings and Monitoring alert policies; EDPA grants a custom role limited to Logging notification rules."
  type        = string
  nullable    = false
}

variable "data_watcher_config_file_path" {
  description = "Path to the data watcher config file."
  type        = string
  nullable    = false
}

variable "data_watcher_delete_config_file_path" {
  description = "Path to the data watcher delete config file."
  type        = string
  nullable    = false
}

variable "requisition_fetcher_config_file_path" {
  description = "Path to the requisition fetcher config file."
  type        = string
  nullable    = false
}

variable "event_data_provider_configs_file_path" {
  description = "Path to the event data provider config file for the ResultsFulfiller TEE app."
  type        = string
  nullable    = false
}

variable "results_fulfiller_population_spec_file_path" {
  description = "Path to the requisition fetcher population spec file."
  type        = string
  nullable    = false
}

variable "vid_labeler_population_spec_file_path" {
  description = "Path to the VID Labeler population spec file. Describes the VID pools of the compiled model the pipeline labels with, so labeled impressions carry the demographics the model assigned rather than the ones the DataProvider declared. Resolved relative to the Terraform working directory."
  type        = string
  nullable    = false
}

variable "vid_labeler_population_spec_blob_uri" {
  description = "Cloud Storage URI of the uploaded VID Labeler population spec. Not consumed by Terraform: it is the value each model line's `population_spec_blob_uri` must carry in the deployed VidLabelingConfig, and the EDPA cloud-test workflow reads it from here so the two cannot drift."
  type        = string
  nullable    = false
}

variable "kingdom_public_api_target" {
  description = "Kingdom public api target"
  type        = string
}

variable "secure_computation_public_api_target" {
  description = "Secure Computation public api target"
  type        = string
}

variable "metadata_storage_public_api_target" {
  description = "Metadata storage public api target"
  type        = string
}

variable "image_tag" {
  description = "Tag of container images"
  type        = string
}

variable "tee_consumers_enabled" {
  description = "Whether Secure Computation WorkItem TEE consumers may run."
  type        = bool
  default     = true
}

variable "requisition_fetcher_enabled" {
  description = "Whether the RequisitionFetcher scheduler may start new invocations."
  type        = bool
  default     = true
}

variable "requisition_fetcher_scheduler_job_name" {
  description = "RequisitionFetcher scheduler job name. Uses the module's existing name when unset."
  type        = string
  default     = null
}

variable "data_watcher_env_var" {
  description = "DataWatcher extra env variables"
  type        = string
}

variable "data_watcher_secret_mapping" {
  description = "DataWatcher secret mapping"
  type        = string
}

variable "requisition_fetcher_env_var" {
  description = "RequisitionFetcher extra env variables"
  type        = string
}

variable "event_group_env_var" {
  description = "EventGroupSync extra env variables"
  type        = string
}

variable "data_availability_env_var" {
  description = "DataAvailabilitySync extra env variables"
  type        = string
}

variable "data_watcher_uber_jar_path" {
  description = "Path to DataWatcher uber jar."
  type        = string
}

variable "requisition_fetcher_uber_jar_path" {
  description = "Path to RequisitionFetcher uber jar."
  type        = string
}

variable "event_group_uber_jar_path" {
  description = "Path to EventGroupSync uber jar."
  type        = string
}

variable "data_availability_uber_jar_path" {
  description = "Path to DataAvailability uber jar."
  type        = string
}

variable "data_watcher_delete_env_var" {
  description = "DataWatcherDelete extra env variables"
  type        = string
}

variable "data_watcher_delete_secret_mapping" {
  description = "DataWatcherDelete secret mapping"
  type        = string
}


variable "data_availability_cleanup_env_var" {
  description = "DataAvailabilityCleanup extra env variables"
  type        = string
}

variable "data_availability_cleanup_secret_mapping" {
  description = "DataAvailabilityCleanup secret mapping"
  type        = string
}

variable "data_availability_cleanup_uber_jar_path" {
  description = "Path to DataAvailabilityCleanup uber jar."
  type        = string
}


variable "results_fulfiller_event_proto_descriptor_path" {
  description = "Serialized FileDescriptorSet path for EventTemplate metadata types."
  type        = string
}

variable "results_fulfiller_event_proto_descriptor_blob_uri" {
  description = "GCS blob uri of the FileDescriptorSet containing the event message descriptor."
  type        = string
}

variable "results_fulfiller_event_template_type_name" {
  description = "Fully qualified name of the event template proto message"
  type        = string
}

variable "edpa_model_line_population_spec_blob_uris" {
  description = "GCS blob uri of the population spec by model line, for each model line the Results Fulfiller should fulfill measurements for."
  type        = map(string)
}

variable "duchy_worker1_id" {
  description = "ID of duchy worker 1."
  type        = string
}

variable "duchy_worker1_target" {
  description = "Target of duchy worker 1."
  type        = string
}

variable "duchy_worker2_id" {
  description = "ID of duchy worker 2."
  type        = string
}

variable "duchy_worker2_target" {
  description = "Target of duchy worker 2."
  type        = string
}

variable "duchy_aggregator_id" {
  description = "ID of aggregator duchy."
  type        = string
}

variable "duchy_aggregator_target" {
  description = "Public API target of aggregator duchy."
  type        = string
}

variable "results_fulfiller_trusted_root_ca_collection_file_path" {
  description = "Trusted root CA used by the Results Fulfiller."
  type        = string
}

variable "duchy_aggregator_computations_service_target" {
  description = "Target of aggregator computations service."
  type        = string
}

variable "duchy_aggregator_trustee_replicas" {
  description = "Number of TrusTEE mill instances for the aggregator duchy."
  type        = number
  default     = 1
  nullable    = false

  validation {
    condition     = var.duchy_aggregator_trustee_replicas >= 1 && floor(var.duchy_aggregator_trustee_replicas) == var.duchy_aggregator_trustee_replicas
    error_message = "TrusTEE replica count must be a positive integer."
  }
}

variable "kingdom_system_api_target" {
  description = "Target of the kingdom system api"
  type        = string
}

variable "duchy_aggregator_cert_id" {
  description = "Aggregator's certificate id"
  type        = string
}

variable "edp_simulator_names" {
  description = "A list of names for the EDP simulators to create."
  type        = list(string)
  default     = []
}

variable "trusted_image_signing_fingerprint" {
  description = "The trusted signing fingerprint for images by the simulators."
  type        = string
  nullable    = false
}
variable "event_group_sync_config_file_path" {
  description = "Path to EventGroupSync config file."
  type        = string
}

variable "data_availability_sync_config_file_path" {
  description = "Path to DataAvailabilitySync config file."
  type        = string
}

variable "data_availability_monitor_config_file_path" {
  description = "Path to DataAvailabilityMonitor config file."
  type        = string
}

variable "data_availability_monitor_env_var" {
  description = "DataAvailabilityMonitor extra env variables"
  type        = string
}

variable "data_availability_monitor_uber_jar_path" {
  description = "Path to DataAvailabilityMonitor uber jar."
  type        = string
}

variable "event_group_scale_data_provider" {
  type        = string
  nullable    = false
  description = "DataProvider resource name for the EventGroupSync scale test"
}

variable "data_provider_resource_ids" {
  type        = map(string)
  nullable    = false
  description = "Map of EDP name to DataProviderResourceId"
}

variable "reporting_operators" {
  type        = list(string)
  default     = []
  nullable    = false
  description = "IAM principals granted impersonation of the Reporting internal service account, in order to run operational CLIs against the Reporting databases"
}

variable "report_trace_operators" {
  type        = list(string)
  default     = []
  nullable    = false
  description = "IAM principals allowed to impersonate the read-only report-trace operator service account"
}

variable "report_trace_operator_members" {
  type        = map(string)
  default     = {}
  nullable    = false
  sensitive   = true
  description = "Human IAM principals allowed to impersonate the read-only report-trace operator service account, keyed by opaque aliases visible in plan output"

  validation {
    condition     = alltrue([for alias in keys(var.report_trace_operator_members) : can(regex("^operator-[1-9][0-9]*$", alias))])
    error_message = "Use opaque aliases such as operator-1 for private report-trace operators. Terraform shows these keys in plan output."
  }
}

variable "cmms_operator_members" {
  type        = map(string)
  default     = {}
  nullable    = false
  sensitive   = true
  description = "Human IAM principals allowed to impersonate the shared CMMS operator service account"
}

variable "report_trace_observability_projects" {
  type        = list(string)
  default     = []
  nullable    = false
  description = "Additional projects from which the report-trace operator may read logs and traces"
}

variable "vid_labeling_trace_operators" {
  type        = list(string)
  default     = []
  nullable    = false
  description = "Users/groups allowed to impersonate the read-only VID-labeling trace operator service account"
}

variable "vid_labeling_trace_observability_projects" {
  type        = list(string)
  default     = []
  nullable    = false
  description = "Additional projects from which the VID-labeling trace operator may read logs and traces"
}

variable "dashboard_operators" {
  type        = list(string)
  nullable    = false
  description = "IAM principals granted platform access to dashboard tables and EDP SA impersonation for testing"
}

variable "dashboard_deletion_protection" {
  type        = bool
  default     = true
  description = "Enable deletion protection on dashboard BigQuery tables. Set to false for dev."
}

variable "edp_aggregator_spanner_project" {
  type        = string
  nullable    = false
  description = "GCP project containing the EDP Aggregator Spanner instance"
}

variable "edp_aggregator_spanner_instance" {
  type        = string
  nullable    = false
  description = "EDP Aggregator Spanner instance name"
}

variable "kingdom_spanner_project" {
  type        = string
  nullable    = false
  description = "GCP project containing the Kingdom Spanner instance"
}

variable "kingdom_spanner_instance" {
  type        = string
  nullable    = false
  description = "Kingdom Spanner instance name"
}

variable "reporting_spanner_project" {
  type        = string
  nullable    = false
  description = "GCP project containing the Reporting Spanner instance"
}

variable "reporting_spanner_instance" {
  type        = string
  nullable    = false
  description = "Reporting Spanner instance name"
}

variable "vid_labeling_dispatcher_env_var" {
  description = "VidLabelingDispatcher extra env variables"
  type        = string
}

variable "vid_labeling_dispatcher_secret_mapping" {
  description = "VidLabelingDispatcher secret mapping"
  type        = string
}

variable "vid_labeling_dispatcher_uber_jar_path" {
  description = "Path to VidLabelingDispatcher uber jar."
  type        = string
}

variable "vid_labeling_dispatcher_config_file_path" {
  description = "Path to VidLabelingDispatcher config file."
  type        = string
}

variable "vid_labeling_monitor_env_var" {
  description = "VidLabelingMonitor extra env variables"
  type        = string
}

variable "vid_labeling_monitor_secret_mapping" {
  description = "VidLabelingMonitor secret mapping"
  type        = string
}

variable "vid_labeling_monitor_uber_jar_path" {
  description = "Path to VidLabelingMonitor uber jar."
  type        = string
}

variable "vid_labeling_monitor_config_file_path" {
  description = "Path to VidLabelingMonitor config file."
  type        = string
}

variable "vid_labeling_healing_controller_uber_jar_path" {
  description = "Path to the VidLabelingHealingController uber jar."
  type        = string
}

variable "vid_labeling_healing_controller_env_var" {
  description = "VidLabelingHealingController extra environment variables."
  type        = string

}

variable "vid_labeling_healing_controller_secret_mapping" {
  description = "VidLabelingHealingController secret mapping."
  type        = string
}

variable "vid_labeling_healing_labeled_output_object_prefixes" {
  description = "Object prefixes under which the healing controller may delete labeled output."
  type        = list(string)
  nullable    = false

  validation {
    condition = length(var.vid_labeling_healing_labeled_output_object_prefixes) > 0 && alltrue([
      for prefix in var.vid_labeling_healing_labeled_output_object_prefixes :
      prefix != "" && !startswith(prefix, "/") && endswith(prefix, "/")
    ])
    error_message = "At least one bucket-relative labeled-output directory prefix ending in '/' is required."
  }
}

variable "edpa_operator_alert_route" {
  description = "Approved EDPA operator notification route. Null preserves legacy channel inputs during migration."
  type = object({
    owner          = string
    channels       = optional(list(string), [])
    opt_out_reason = optional(string)
  })
  default = null

  validation {
    condition = var.edpa_operator_alert_route == null ? true : try(
      trimspace(var.edpa_operator_alert_route.owner) != "" &&
      (
        var.edpa_operator_alert_route.opt_out_reason == null ?
        length(var.edpa_operator_alert_route.channels) > 0 :
        length(var.edpa_operator_alert_route.channels) == 0 && trimspace(var.edpa_operator_alert_route.opt_out_reason) != ""
      ) &&
      alltrue([
        for channel in var.edpa_operator_alert_route.channels :
        can(regex("^projects/[A-Za-z0-9._:-]+/notificationChannels/[0-9]+$", channel))
      ]) &&
      length(distinct(var.edpa_operator_alert_route.channels)) == length(var.edpa_operator_alert_route.channels),
      false,
    )
    error_message = "Set a route owner and unique Cloud Monitoring channel resource names, or an owner and an explicit opt-out reason with no channels."
  }

  validation {
    condition = var.edpa_operator_alert_route == null ? true : alltrue([
      for channel in var.edpa_operator_alert_route.channels :
      startswith(channel, "projects/${data.google_client_config.default.project}/notificationChannels/") ||
      startswith(channel, "projects/${data.google_project.project.number}/notificationChannels/")
    ])
    error_message = "EDPA operator channels must belong to the CMMS project."
  }
}

variable "vid_labeling_healing_alert_notification_channels" {
  description = "Monitoring notification channels for VID-labeling healing alerts."
  type        = list(string)
  default     = []
}

variable "dashboard_compliance_uber_jar_path" {
  description = "Path to the DashboardComplianceCheck Cloud Function uber jar. When unset, the scheduled compliance check (Cloud Function + Cloud Scheduler + alert policy) is not deployed."
  type        = string
  nullable    = true
  default     = null
}

variable "dashboard_compliance_function_source_bucket" {
  description = "Bucket for versioned Dashboard Compliance Check source archives. When set, Terraform manages the function through the Google provider."
  type        = string
  default     = null

  validation {
    condition     = var.dashboard_compliance_function_source_bucket == null || can(regex("^[a-z0-9][a-z0-9._-]+$", var.dashboard_compliance_function_source_bucket))
    error_message = "Specify a bucket name without a URI scheme or path."
  }
}

variable "import_dashboard_compliance_function" {
  description = "Adopt the existing Dashboard Compliance Check Cloud Function with its current source. Set this only for the import plan and apply."
  type        = bool
  default     = false

  validation {
    condition     = !var.import_dashboard_compliance_function || var.dashboard_compliance_function_source_bucket != null
    error_message = "Set dashboard_compliance_function_source_bucket before importing the existing function."
  }
}

variable "data_watcher_delete_work_item_config_file_path" {
  description = "Deletion watcher configuration for WorkItem routing."
  type        = string
}

variable "data_availability_cleanup_work_item_dispatch_enabled" {
  description = "Switch deletion events to WorkItems after upgrading the queue registry, cleanup worker, and deletion watcher."
  type        = bool
  default     = false
}

variable "data_availability_cleanup_max_instances" {
  description = "Maximum cleanup instances, with one request per instance."
  type        = number
  default     = 5
}

variable "data_availability_cleanup_alert_notification_channels" {
  description = "Monitoring notification channels for cleanup queue alerts."
  type        = list(string)
  default     = []
}

variable "data_availability_cleanup_max_queue_age_seconds" {
  description = "Maximum cleanup delivery age before alerting."
  type        = number
  default     = 1800
}

variable "data_watcher_delete_max_instances" {
  description = "Maximum deletion watcher instances, with one request per instance."
  type        = number
  default     = 10
}

variable "data_watcher_delete_control_plane_throttler_millis" {
  description = "Minimum interval between deletion watcher's control-plane RPCs per instance."
  type        = number
  default     = 100
  validation {
    condition     = var.data_watcher_delete_control_plane_throttler_millis >= 0 && floor(var.data_watcher_delete_control_plane_throttler_millis) == var.data_watcher_delete_control_plane_throttler_millis
    error_message = "Throttler milliseconds must be a nonnegative integer."
  }
}

variable "dashboard_alert_notification_channels" {
  description = "Cloud Monitoring notification channel IDs (Slack/PagerDuty) to notify on dashboard compliance check failures. Empty creates the policy without notifications."
  type        = list(string)
  default     = []
}

variable "event_group_sync_memory" {
  description = "EventGroupSync function memory; retain the allocation required by the input size."
  type        = string
  nullable    = true
  default     = null
}

variable "vid_labeling_availability_alert_thresholds" {
  description = "VID-labeling availability alert thresholds; ages are in seconds."
  type = object({
    pending_age_seconds     = optional(number, 86400)
    failed_executions       = optional(number, 3)
    publication_age_seconds = optional(number, 3600)
  })
  default = {}

  validation {
    condition = (
      var.vid_labeling_availability_alert_thresholds.pending_age_seconds > 0 &&
      var.vid_labeling_availability_alert_thresholds.publication_age_seconds > 0 &&
      var.vid_labeling_availability_alert_thresholds.failed_executions >= 1 &&
      floor(var.vid_labeling_availability_alert_thresholds.failed_executions) == var.vid_labeling_availability_alert_thresholds.failed_executions
    )
    error_message = "Ages must be positive and failed_executions must be a positive integer."
  }
}

variable "data_availability_publication_status_storage_roots" {
  description = "Additional GCS buckets mapped to source output-root prefixes for publication status access."
  type        = map(set(string))
  default     = {}

  validation {
    condition = alltrue([
      for bucket, prefixes in var.data_availability_publication_status_storage_roots :
      bucket != "" && length(prefixes) > 0 &&
      alltrue([for prefix in prefixes : !startswith(prefix, "/")])
    ])
    error_message = "Each bucket needs at least one bucket-relative prefix; use an empty prefix for the bucket root."
  }
}

variable "meta_impression_query_ad_account_id_metadata_key" {
  description = "Key in Meta's EventGroup entity_metadata that holds the entity's ad account, read by the Meta impression-query Cloud Function. The DataProvider defines it. Required when the function is deployed."
  type        = string
  nullable    = true
  default     = null
}

variable "meta_impression_query_uber_jar_path" {
  description = "Path to the downloaded Meta impression-query Cloud Function uber jar. terraform-cmms-v2.yml downloads the version named by META_IMPRESSION_QUERY_ARTIFACT_VERSION in the environment's cmms.json. When unset, the function is not deployed."
  type        = string
  nullable    = true
  default     = null
}

variable "impression_deletion_fixture_enabled" {
  description = "Provision the isolated synthetic impression deletion fixture."
  type        = bool
  default     = false
}

variable "impression_deletion_scale_test" {
  description = "Use the larger worker profile for the opt-in synthetic deletion benchmark."
  type        = bool
  default     = false
}

variable "edpa_fetcher_data_providers" {
  description = "Data provider resource names from the validated deployed Requisition Fetcher configuration."
  type        = set(string)
  default     = null
}

variable "edpa_fetcher_freshness_wait_minutes" {
  description = "Minutes without a completed provider pass before the Requisition Fetcher is overdue."
  type        = number
  default     = 20
  nullable    = false
}

# Job labels are the stable series identity exported to Cloud Monitoring.
variable "edpa_scheduled_job_inventory" {
  description = "Deployed EDPA schedules by stable ID. Omit retired and undeployed jobs. Leave paused unset to use the deployment epoch; set it to true before suspending and false after resuming to start a new monitoring window."
  type = map(object({
    job                   = string
    labels                = optional(map(string), {})
    enabled_since_seconds = number
    max_age_seconds       = number
    paused                = optional(bool)
  }))
  default  = {}
  nullable = false
}

variable "edpa_function_metric_policies_enabled" {
  description = "Enable EDPA function and schedule alerts that depend on verified telemetry."
  type        = bool
  default     = false
  nullable    = false
}

variable "edpa_worker_metric_policies_enabled" {
  description = "Enable EDPA worker alerts that depend on verified telemetry."
  type        = bool
  default     = false
  nullable    = false
}

variable "edpa_impression_validation_metric_policies_enabled" {
  description = "Enable Results Fulfiller impression validation alerts after validation telemetry is verified."
  type        = bool
  default     = false
  nullable    = false
}
