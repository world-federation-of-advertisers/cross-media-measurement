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

variable "tee_consumers_enabled" {
  description = "Whether Secure Computation WorkItem TEE consumers may run."
  type        = bool
  default     = true
}

variable "paused_work_item_tee_apps" {
  description = "WorkItem TEE apps to stop. Use result_fulfiller, impression_scrub, or vid_labeling/<worker key>."
  type        = set(string)
  default     = []
  nullable    = false

  validation {
    condition = alltrue([
      for app in var.paused_work_item_tee_apps :
      app == "result_fulfiller" ||
      (app == "impression_scrub" && var.impression_scrub_dev_fixture != null) ||
      contains([for name in keys(var.vid_labeling_workers) : "vid_labeling/${name}"], app)
    ])
    error_message = "Use result_fulfiller, impression_scrub if configured, or vid_labeling/<configured worker key> for each paused app."
  }
}

variable "vid_labeling_trace_operator_member" {
  description = "IAM member for the read-only VID-labeling trace operator."
  type        = string
}

variable "requisition_fulfiller_config" {
  description = "Config for a single Pub/Sub queue and its corresponding MIG worker"
  type = object({
    queue = object({
      subscription_name     = string
      topic_name            = string
      ack_deadline_seconds  = number
      max_delivery_attempts = number
      minimum_backoff       = string
      maximum_backoff       = string
    })
    worker = object({
      instance_template_name        = string
      base_instance_name            = string
      managed_instance_group_name   = string
      mig_service_account_name      = string
      single_instance_assignment    = number
      min_replicas                  = number
      max_replicas                  = number
      machine_type                  = string
      java_tool_options             = optional(string)
      max_attempt_runtime_seconds   = optional(number)
      stack_dump_interval_seconds   = optional(number)
      docker_image                  = string
      mig_distribution_policy_zones = list(string)
      app_flags                     = list(string)
    })
  })
}

variable "edpa_tee_app_tls_key" {
  description = "EDPA tls key"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "edpa_tee_app_tls_pem" {
  description = "EDPA tls pem"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "data_watcher_tls_key" {
  description = "Data Watcher tls key"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "data_watcher_tls_pem" {
  description = "Data Watcher tls pem"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "data_availability_tls_key" {
  description = "Data Availability tls key"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "data_availability_tls_pem" {
  description = "Data Availability tls pem"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "secure_computation_root_ca" {
  description = "Secure Computation root CA"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "metadata_storage_root_ca" {
  description = "Secure Computation root CA"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "trusted_root_ca_collection" {
  description = "Collection of certificates for each Duchy and the Kingdom"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "edps_certs" {
  description = "Map of EDPs and their certificates"
  type = map(object({
    cert_der = object({
      secret_id         = string
      secret_local_path = string
      is_binary_format  = bool
    })
    private_der = object({
      secret_id         = string
      secret_local_path = string
      is_binary_format  = bool
    })
    enc_private = object({
      secret_id         = string
      secret_local_path = string
      is_binary_format  = bool
    })
    tls_key = object({
      secret_id         = string
      secret_local_path = string
      is_binary_format  = bool
    })
    tls_pem = object({
      secret_id         = string
      secret_local_path = string
      is_binary_format  = bool
    })
  }))
}

variable "pubsub_iam_service_account_member" {
  description = "IAM `google_service_account` for public api to access pubsub."
  type        = string
  default     = "secure-computation-pubsub"
  nullable    = false
}

variable "data_availability_sync_work_item_queue" {
  description = "Pub/Sub queue for DataAvailabilitySync WorkItems."
  type = object({
    topic_name            = string
    subscription_name     = string
    ack_deadline_seconds  = number
    max_delivery_attempts = number
    minimum_backoff       = string
    maximum_backoff       = string
  })
}

variable "edp_aggregator_bucket_name" {
  description = "Name of the Google Cloud Storage bucket used by the Edp Aggregator."
  type        = string
  nullable    = false
}

variable "config_files_bucket_name" {
  description = "Name of the Google Cloud Storage bucket used to store configuration."
  type        = string
  nullable    = false
}

variable "vid_models_bucket_name" {
  description = "Name of the Google Cloud Storage bucket holding the compiled VID model blobs read by the VID Labeling TEE apps."
  type        = string
  nullable    = false
}

variable "data_watcher_config" {
  description = "An object containing the local path of the data watcher config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "data_watcher_delete_config" {
  description = "An object containing the local path of the data watcher delete config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "requisition_fetcher_config" {
  description = "An object containing the local path of the requisition fetcher config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "edps_config" {
  description = "An object containing the local path of the edps config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "event_group_sync_config" {
  description = "An object containing the local path of the EventGroupSync config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "data_availability_sync_config" {
  description = "An object containing the local path of the DataAvailabilitySync config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "results_fulfiller_event_descriptor" {
  description = "An object containing the local path of the results fulfiller event descriptor file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "results_fulfiller_population_spec" {
  description = "An object containing the local path of the results fulfiller population spec file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "vid_labeler_population_spec" {
  description = "An object containing the local path of the VID Labeler population spec file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "edp_aggregator_buckets_location" {
  description = "Location of the Storage buckets used by the Edp Aggregator."
  type        = string
  nullable    = false
}

variable "data_watcher_service_account_name" {
  description = "Name of the DataWatcher service account."
  type        = string
  nullable    = false
}

variable "data_watcher_trigger_service_account_name" {
  description = "The name of the service account used to trigger the Cloud Function."
  type        = string
  nullable    = false
}

variable "data_watcher_delete_service_account_name" {
  description = "Name of the DataWatcherDelete service account."
  type        = string
  nullable    = false
}

variable "data_watcher_delete_trigger_service_account_name" {
  description = "The name of the service account used to trigger the DataWatcherDelete Cloud Function."
  type        = string
  nullable    = false
}

variable "terraform_service_account" {
  description = "Email of the Terraform deployment service account."
  type        = string
  nullable    = false
}

variable "terraform_logging_notification_rules_role" {
  description = "Project custom role ID granting the Terraform deployment identity logging.notificationRules create, delete, get, list, and update permissions."
  type        = string
  nullable    = false
}

variable "requisition_fetcher_service_account_name" {
  description = "Name of the RequisitionFetcher service account."
  type        = string
  nullable    = false
}

variable "event_group_sync_service_account_name" {
  description = "Name of the EventGroupSync service account."
  type        = string
  nullable    = false
}

variable "event_group_sync_additional_secret_ids" {
  description = "Additional existing secret IDs that EventGroupSync may access."
  type        = list(string)
  default     = []
}

variable "data_availability_sync_service_account_name" {
  description = "Name of the DataAvailabilitySync service account."
  type        = string
  nullable    = false
}

variable "data_availability_cleanup_service_account_name" {
  description = "Name of the DataAvailabilityCleanup service account."
  type        = string
  nullable    = false
}

variable "event_group_sync_function_name" {
  description = "Name of the EventGroupSync cloud function."
  type        = string
  nullable    = false
}

variable "data_availability_sync_function_name" {
  description = "Name of the DataAvailabilitySync cloud function."
  type        = string
  nullable    = false
}

variable "data_availability_cleanup_function_name" {
  description = "Name of the DataAvailabilityCleanup cloud function."
  type        = string
  nullable    = false
}

variable "cloud_function_configs" {
  type = map(object({
    function_name   = string
    entry_point     = string
    extra_env_vars  = string
    secret_mappings = string
    uber_jar_path   = string
  }))
}

variable "results_fulfiller_disk_image_family" {
  description = "The boot disk image family."
  type        = string
  default     = "confidential-space"
}

variable "private_subnetwork_name" {
  description = "The name of the subnetwork for the MIG instances."
  type        = string
  default     = "private-subnet"
}

variable "private_router_name" {
  description = "The name for the Cloud Router for the private network."
  type        = string
  default     = "nat-router"
}

variable "nat_name" {
  description = "The name for the Cloud NAT gateway."
  type        = string
  default     = "nat-gateway"
}

variable "dns_managed_zone_name" {
  description = "The name for Google DNS Managed Zone."
  type        = string
  default     = "nat-gateway"
}

variable "requisition_fetcher_scheduler_config" {
  description = "Configuration for Google Cloud Scheduler to trigger the RequisitionFetcher"
  type = object({
    schedule                  = string
    time_zone                 = string
    name                      = string
    function_url              = string
    scheduler_sa_display_name = string
    scheduler_sa_description  = string
    scheduler_job_description = string
    paused                    = optional(bool, false)
  })
  nullable = false
}

variable "private_subnetwork_cidr_range" {
  description = "The range of IP addresses belonging to this subnetwork."
  type        = string
  default     = "192.168.0.0/16"
}

variable "private_subnetwork_network" {
  description = "The network this subnet belongs to"
  type        = string
  default     = "default"
}

variable "edp_aggregator_service_account_name" {
  description = "Name of the EdpAggregator service account."
  type        = string
  nullable    = false
}

variable "spanner_instance" {
  description = "`google_spanner_instance` for the system."
  type = object({
    name = string
  })
  nullable = false
}

variable "spanner_database_name" {
  description = "Name of the Spanner database for Edp Aggregator."
  type        = string
  default     = "edp-aggregator"
  nullable    = false
}

variable "requisition_fetcher_tls_key" {
  description = "Requisition Fetcher tls key"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "requisition_fetcher_tls_pem" {
  description = "Requisition Fetcher tls pem"
  type = object({
    secret_id         = string
    secret_local_path = string
    is_binary_format  = bool
  })
}

variable "edp_aggregator_api_server_ip_address" {
  description = "IP address for edp aggregator public API server"
  type        = string
  nullable    = true
  default     = null
}

variable "data_availability_cleanup_work_item_queue" {
  description = "Pub/Sub queue for storage deletion metadata cleanup WorkItems."
  type = object({
    topic_name            = string
    subscription_name     = string
    ack_deadline_seconds  = number
    max_delivery_attempts = number
    minimum_backoff       = string
    maximum_backoff       = string
  })
}

variable "data_availability_cleanup_max_instances" {
  description = "Maximum parallel cleanup deliveries; each instance handles one request."
  type        = number
  default     = 5
  validation {
    condition     = var.data_availability_cleanup_max_instances >= 1 && floor(var.data_availability_cleanup_max_instances) == var.data_availability_cleanup_max_instances
    error_message = "Cleanup maximum instances must be a positive integer."
  }
}

variable "operator_alert_notification_channels" {
  description = "Approved operator notification channels for EDPA policies. Null preserves existing per-policy channels; an explicit empty list creates incidents without notifications."
  type        = list(string)
  default     = null
}

variable "data_availability_cleanup_alert_notification_channels" {
  description = "Monitoring channels for delayed or failed cleanup WorkItems."
  type        = list(string)
  default     = []
}

variable "data_availability_cleanup_max_queue_age_seconds" {
  description = "Age of the oldest outstanding cleanup delivery before alerting."
  type        = number
  default     = 1800
}

variable "data_watcher_delete_max_instances" {
  description = "Maximum deletion watcher instances; each handles one event."
  type        = number
  default     = 10
}


variable "data_availability_monitor_service_account_name" {
  description = "Name of the DataAvailabilityMonitor service account."
  type        = string
  nullable    = false
}

variable "data_availability_monitor_config" {
  description = "An object containing the local path of the DataAvailabilityMonitor config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "data_availability_monitor_scheduler_config" {
  description = "Configuration for Google Cloud Scheduler to trigger the DataAvailabilityMonitor"
  type = object({
    schedule                  = string
    time_zone                 = string
    name                      = string
    function_url              = string
    scheduler_sa_display_name = string
    scheduler_sa_description  = string
    scheduler_job_description = string
    scheduler_job_name        = optional(string)
  })
  nullable = false
}

variable "vid_labeling_workers" {
  description = "Map of VID Labeling TEE apps (Phase 0/1/2): one Pub/Sub work queue and one Confidential Space MIG worker each."
  type = map(object({
    queue = object({
      topic_name            = string
      subscription_name     = string
      ack_deadline_seconds  = number
      max_delivery_attempts = number
      minimum_backoff       = string
      maximum_backoff       = string
    })
    worker = object({
      instance_template_name        = string
      base_instance_name            = string
      managed_instance_group_name   = string
      mig_service_account_name      = string
      single_instance_assignment    = number
      min_replicas                  = number
      max_replicas                  = number
      machine_type                  = string
      disk_type                     = optional(string, "pd-ssd")
      java_tool_options             = optional(string)
      max_attempt_runtime_seconds   = optional(number)
      stack_dump_interval_seconds   = optional(number)
      docker_image                  = string
      tee_signed_image_repo         = string
      mig_distribution_policy_zones = list(string)
      app_flags                     = list(string)
    })
  }))
  default = {}
}

variable "vid_labeling_dispatcher_service_account_name" {
  description = "Name of the VidLabelingDispatcher service account."
  type        = string
  nullable    = false
}

variable "vid_labeling_monitor_service_account_name" {
  description = "Name of the VidLabelingMonitor service account."
  type        = string
  nullable    = false
}

variable "vid_labeling_healing_controller_service_account_name" {
  description = "Name of the VidLabelingHealingController service account."
  type        = string
  nullable    = false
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

variable "vid_labeling_dispatcher_config" {
  description = "An object containing the local path of the VidLabelingDispatcher config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "vid_labeling_monitor_config" {
  description = "An object containing the local path of the VidLabelingMonitor config file and its destination path in Cloud Storage."
  type = object({
    local_path  = string
    destination = string
  })
}

variable "vid_labeling_monitor_scheduler_config" {
  description = "Configuration for Google Cloud Scheduler to trigger the VidLabelingMonitor health cadence (?mode=health)."
  type = object({
    schedule                  = string
    time_zone                 = string
    name                      = string
    function_url              = string
    scheduler_sa_display_name = string
    scheduler_sa_description  = string
    scheduler_job_description = string
    scheduler_job_name        = optional(string)
  })
  nullable = false
}

variable "vid_intermediate_cleanup" {
  description = "Optional schedule and work limits for VID intermediate cleanup. Null disables the schedule and write permissions."
  type = object({
    schedule   = string
    mode       = optional(string, "report")
    grace_days = optional(number, 7)
    page_size  = optional(number, 100)
    max_pages  = optional(number, 16)
    seconds    = optional(number, 60)
  })
  default = null

  validation {
    condition = var.vid_intermediate_cleanup == null ? true : (
      contains(["report", "delete"], var.vid_intermediate_cleanup.mode) &&
      var.vid_intermediate_cleanup.grace_days >= 7 &&
      var.vid_intermediate_cleanup.grace_days <= 365 &&
      var.vid_intermediate_cleanup.grace_days == floor(var.vid_intermediate_cleanup.grace_days) &&
      var.vid_intermediate_cleanup.page_size >= 1 &&
      var.vid_intermediate_cleanup.page_size <= 1000 &&
      var.vid_intermediate_cleanup.page_size == floor(var.vid_intermediate_cleanup.page_size) &&
      var.vid_intermediate_cleanup.max_pages >= 1 &&
      var.vid_intermediate_cleanup.max_pages <= 100 &&
      var.vid_intermediate_cleanup.max_pages == floor(var.vid_intermediate_cleanup.max_pages) &&
      var.vid_intermediate_cleanup.seconds >= 15 &&
      var.vid_intermediate_cleanup.seconds <= 90 &&
      var.vid_intermediate_cleanup.seconds == floor(var.vid_intermediate_cleanup.seconds)
    )
    error_message = "Use report or delete mode and integer limits: grace_days 7–365, page_size 1–1000, max_pages 1–100, seconds 15–90."
  }
}

variable "vid_labeling_dispatch_scheduler_config" {
  description = "Configuration for Google Cloud Scheduler to trigger the VidLabelingMonitor dispatch cadence (?mode=dispatch)."
  type = object({
    schedule                  = string
    time_zone                 = string
    name                      = string
    function_url              = string
    scheduler_sa_display_name = string
    scheduler_sa_description  = string
    scheduler_job_description = string
    scheduler_job_name        = optional(string)
  })
  nullable = false
}

variable "vid_labeling_healing_controller_scheduler_config" {
  description = "Configuration for the five-minute VID-labeling healing controller schedule."
  type = object({
    paused                    = optional(bool, false)
    schedule                  = string
    time_zone                 = string
    name                      = string
    function_url              = string
    scheduler_sa_display_name = string
    scheduler_sa_description  = string
    scheduler_job_description = string
    scheduler_job_name        = optional(string)
    attempt_deadline          = optional(string, "660s")
  })
  nullable = false
}

variable "vid_labeling_healing_alert_notification_channels" {
  description = "Monitoring notification channels for VID-labeling healing alerts."
  type        = list(string)
  default     = []
}

variable "event_group_sync_work_item_queue" {
  description = "Pub/Sub queue for EventGroupSync WorkItems."
  type = object({
    topic_name            = string
    subscription_name     = string
    ack_deadline_seconds  = number
    max_delivery_attempts = number
    minimum_backoff       = string
    maximum_backoff       = string
  })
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

variable "meta_impression_query_uber_jar_path" {
  description = "Path to the Meta impression-query Cloud Function uber jar published by edp-components. When null, the function is not deployed."
  type        = string
  nullable    = true
  default     = null
}

variable "meta_impression_query_data_provider_name" {
  description = "Resource name of Meta's DataProvider, such as dataProviders/123. The Meta impression-query Cloud Function labels its metrics with it as data_provider_name. Required when the function is deployed."
  type        = string
  nullable    = true
  default     = null

  validation {
    condition = (
      var.meta_impression_query_uber_jar_path == null ||
      var.meta_impression_query_uber_jar_path == "" ||
      can(regex("^dataProviders/[^/]+$", var.meta_impression_query_data_provider_name))
    )
    error_message = "meta_impression_query_data_provider_name must be a DataProvider resource name when the Meta impression-query Cloud Function is deployed."
  }
}

variable "meta_impression_query_edp_display_name" {
  description = "Key in edps_certs of Meta's DataProvider, whose TLS certificate the Meta impression-query Cloud Function presents when it looks up EventGroups in the Kingdom."
  type        = string
}

variable "meta_impression_query_ad_account_id_metadata_key" {
  description = "Key in Meta's EventGroup entity_metadata that holds the entity's ad account. The DataProvider defines it; the Meta impression-query Cloud Function reads it to attribute hidden entities. Required when the function is deployed."
  type        = string
  nullable    = true
  default     = null

  validation {
    condition = (
      var.meta_impression_query_uber_jar_path == null ||
      var.meta_impression_query_uber_jar_path == "" ||
      var.meta_impression_query_ad_account_id_metadata_key != null
    )
    error_message = "meta_impression_query_ad_account_id_metadata_key must be set when the Meta impression-query Cloud Function is deployed."
  }
}

variable "kingdom_public_api_target" {
  description = "Target of the Kingdom public API, which the Meta impression-query Cloud Function calls to look up EventGroups."
  type        = string
}

variable "vid_labeling_dispatch_work_item_queue" {
  description = "Optional Pub/Sub queue for durable VID dispatch. The DataWatcher configuration upload waits for it."
  type = object({
    topic_name            = string
    subscription_name     = string
    ack_deadline_seconds  = number
    max_delivery_attempts = number
    minimum_backoff       = string
    maximum_backoff       = string
  })
  default = null
}

variable "edpa_fetcher_data_providers" {
  description = "Data provider resource names from the validated deployed Requisition Fetcher configuration."
  type        = set(string)
  default     = null

  validation {
    condition     = alltrue([for name in coalesce(var.edpa_fetcher_data_providers, toset([])) : can(regex("^dataProviders/[A-Za-z0-9_-]+$", name))])
    error_message = "Fetcher provider names must be DataProvider resource names."
  }
}

variable "edpa_fetcher_freshness_wait_minutes" {
  description = "Minutes without a completed provider pass before the Requisition Fetcher is overdue."
  type        = number
  default     = 20
  nullable    = false

  validation {
    condition     = var.edpa_fetcher_freshness_wait_minutes >= 1 && var.edpa_fetcher_freshness_wait_minutes <= 1440 && floor(var.edpa_fetcher_freshness_wait_minutes) == var.edpa_fetcher_freshness_wait_minutes
    error_message = "The Fetcher freshness wait must be a whole number from 1 to 1440 minutes."
  }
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

  validation {
    condition = alltrue([
      for id, item in var.edpa_scheduled_job_inventory :
      try(trimspace(id) != "" && !startswith(id, "requisition-fetcher-") &&
        try(jsonencode(keys(item.labels)) == jsonencode(sort({
          availability           = ["data_provider_name", "edpa_data_availability_monitor_storage_root", "edpa_data_availability_monitor_model_line", "edpa_data_availability_monitor_edp_impression_path"]
          vid_dispatch           = ["data_provider_name"]
          vid_health             = ["data_provider_name"]
          vid_healing            = []
          compliance             = ["service_name"]
          recovery               = ["container_name", "edpa_data_availability_recovery_edp_impression_path"]
          event_group_activities = ["container_name", "data_provider_name"]
        }[item.job])), false) &&
        alltrue([for key, value in item.labels : try(
          trimspace(value) != "" || (
            item.job == "availability" && contains(["data_provider_name", "edpa_data_availability_monitor_edp_impression_path"], key) && value == ""
          ), false)
        ]) &&
        item.enabled_since_seconds != null && item.enabled_since_seconds > 0 &&
        item.enabled_since_seconds == floor(item.enabled_since_seconds) &&
        item.max_age_seconds != null && item.max_age_seconds >= 60 && item.max_age_seconds <= 691200 &&
      item.max_age_seconds == floor(item.max_age_seconds), false)
    ])
    error_message = "Set a supported job and ID outside the reserved requisition-fetcher- prefix with its exact identity labels (only the availability provider and root path can be empty), a positive integral deployment epoch, and an integral max age from 60 seconds through eight days."
  }

  validation {
    condition = alltrue([
      for item in values(var.edpa_scheduled_job_inventory) :
      item.job != "event_group_activities" || item.max_age_seconds == 90000
    ])
    error_message = "Event Group Activities sync must use a max age of 90000 seconds (25 hours)."
  }

  validation {
    condition = length(distinct([
      for item in values(var.edpa_scheduled_job_inventory) :
      try(jsonencode([item.job, item.labels]), null)
    ])) == length(var.edpa_scheduled_job_inventory)
    error_message = "Each scheduled job and label set can be configured only once."
  }
}

# Register the existing Fetcher histogram before Cloud Monitoring evaluates a
# configured EDP that has never reported. Keep the exporter descriptor's shape.
resource "google_monitoring_metric_descriptor" "requisition_fetcher_latency" {
  project      = local.google_project_id
  type         = "workload.googleapis.com/edpa.requisition_fetcher.fetch_latency"
  metric_kind  = "CUMULATIVE"
  value_type   = "DISTRIBUTION"
  unit         = "s"
  display_name = "edpa.requisition_fetcher.fetch_latency"
  description  = "Time to complete a Requisition Fetcher pass for one data provider"

  labels { key = "edpa_data_provider_name" }
  labels { key = "instrumentation_source" }
  labels { key = "instrumentation_version" }
  labels { key = "service_name" }

  lifecycle {
    ignore_changes  = [labels]
    prevent_destroy = true
  }
}

# Cloud Monitoring returns no alert result when a referenced metric does not
# exist. Register the existing histogram before the first CronJob run so the
# missed-run query can report an enabled job that has never completed.
resource "google_monitoring_metric_descriptor" "event_group_activity_sync_latency" {
  project      = local.google_project_id
  type         = "workload.googleapis.com/edpa.event_group_activity.sync_latency"
  metric_kind  = "CUMULATIVE"
  value_type   = "DISTRIBUTION"
  unit         = "s"
  display_name = "edpa.event_group_activity.sync_latency"
  description  = "Time to complete the EventGroup activity sync operation"

  labels { key = "data_provider_name" }
  labels { key = "instrumentation_source" }
  labels { key = "service_instance_id" }
  labels { key = "service_name" }
  labels { key = "service_namespace" }

  # Cloud Monitoring can add labels when exporters add attributes. Keep
  # that history, including when the last CronJob is suspended or removed.
  lifecycle {
    ignore_changes  = [labels]
    prevent_destroy = true
  }
}

# Register the success gauge even if no VID job has written a sample.
resource "google_monitoring_metric_descriptor" "vid_labeling_scheduled_last_success" {
  project      = local.google_project_id
  type         = "workload.googleapis.com/edpa.vid_labeling.scheduled_last_success"
  metric_kind  = "GAUGE"
  value_type   = "INT64"
  unit         = "s"
  display_name = "edpa.vid_labeling.scheduled_last_success"
  description  = "Unix time of the latest successful scheduled VID labeling execution"

  labels { key = "task" }
  labels { key = "data_provider_name" }
  labels { key = "instrumentation_source" }
  labels { key = "instrumentation_version" }
  labels { key = "service_name" }

  lifecycle {
    ignore_changes  = [labels]
    prevent_destroy = true
  }
}

# Register the existing gauge so PromQL can distinguish an expected recovery
# job that has never reported from an unknown metric on a fresh project.
resource "google_monitoring_metric_descriptor" "availability_recovery_errors" {
  project      = local.google_project_id
  type         = "workload.googleapis.com/edpa.data_availability_recovery.errors"
  metric_kind  = "GAUGE"
  value_type   = "INT64"
  unit         = "{error}"
  display_name = "edpa.data_availability_recovery.errors"
  description  = "Errors that prevented complete data availability recovery"

  labels { key = "edpa_data_availability_recovery_edp_impression_path" }
  labels { key = "instrumentation_source" }
  labels { key = "service_instance_id" }
  labels { key = "service_name" }
  labels { key = "service_namespace" }

  lifecycle {
    ignore_changes  = [labels]
    prevent_destroy = true
  }
}

# Keep the provider clocks when Scheduler pauses. The coordinated rollout
# snooze controls maintenance. A resume explicitly replaces the clocks after
# Scheduler, giving each provider a fresh window and keeping ordinary applies stable.
resource "time_static" "edpa_fetcher_provider_enabled" {
  for_each   = coalesce(var.edpa_fetcher_data_providers, toset([]))
  depends_on = [module.requisition_fetcher_cloud_scheduler]
}

# A paused entry has no resume clock. Creating the clock when monitoring is
# restored starts a fresh window that subsequent applies keep. An unset pause
# state preserves the original deployment clock for existing inventory entries.
resource "time_static" "edpa_inventory_job_resumed" {
  for_each = {
    for id, job in local.edpa_enabled_inventory_jobs : id => job
    if job.paused == false
  }
}

locals {
  # Use the same expected identities for the alert catalog and Overview. Epoch
  # gauges report the completion time directly. For the other jobs use the
  # presence of a positive completion sample or any recovery error-count sample.
  edpa_scheduled_job_sources = {
    availability     = { metric = "workload.googleapis.com/edpa.data_availability.monitor_last_success", resource = "generic_task", labels = {}, sample_condition = "" }
    vid_dispatch     = { metric = google_monitoring_metric_descriptor.vid_labeling_scheduled_last_success.type, resource = "generic_task", labels = { task = "dispatch" }, sample_condition = "" }
    vid_health       = { metric = google_monitoring_metric_descriptor.vid_labeling_scheduled_last_success.type, resource = "generic_task", labels = { task = "health" }, sample_condition = "" }
    vid_healing      = { metric = google_monitoring_metric_descriptor.vid_labeling_scheduled_last_success.type, resource = "generic_task", labels = { task = "healing" }, sample_condition = "" }
    fetcher_provider = { metric = "${google_monitoring_metric_descriptor.requisition_fetcher_latency.type}_count", resource = "generic_task", labels = {}, sample_condition = "> 0" }
    compliance       = { metric = "run.googleapis.com/request_count", resource = "cloud_run_revision", labels = { response_code_class = "2xx" }, sample_condition = "> 0" }
    recovery         = { metric = google_monitoring_metric_descriptor.availability_recovery_errors.type, resource = "k8s_container", labels = {}, sample_condition = "present" }
    # The duration histogram gets one observation when the sync reaches the end,
    # even if individual Event Groups failed or elapsed time rounded to zero.
    event_group_activities = { metric = "${google_monitoring_metric_descriptor.event_group_activity_sync_latency.type}_count", resource = "k8s_container", labels = {}, sample_condition = "> 0" }
  }

  edpa_enabled_inventory_jobs = {
    for id, job in var.edpa_scheduled_job_inventory : id => job
    if job.paused != true && (job.job != "vid_healing" || !var.vid_labeling_healing_controller_scheduler_config.paused)
  }
  edpa_enabled_scheduled_jobs = merge(
    {
      for id, job in local.edpa_enabled_inventory_jobs : id => merge(job, {
        enabled_since_seconds = job.paused == false ? max(job.enabled_since_seconds, time_static.edpa_inventory_job_resumed[id].unix) : job.enabled_since_seconds
      })
    },
    {
      for provider, enabled in time_static.edpa_fetcher_provider_enabled :
      "requisition-fetcher-${trimprefix(provider, "dataProviders/")}" => {
        job                   = "fetcher_provider"
        labels                = { edpa_data_provider_name = provider }
        enabled_since_seconds = enabled.unix
        max_age_seconds       = var.edpa_fetcher_freshness_wait_minutes * 60
      }
    },
  )
  edpa_scheduled_job_selectors = {
    for id, job in local.edpa_enabled_scheduled_jobs : id => format("{%s,%s}",
      jsonencode(local.edpa_scheduled_job_sources[job.job].metric),
      join(",", [for k, v in merge(job.labels, local.edpa_scheduled_job_sources[job.job].labels, {
        monitored_resource = local.edpa_scheduled_job_sources[job.job].resource
        project_id         = local.google_project_id
      }) : format("%s=%s", k, jsonencode(v))]),
    )
  }
  # Cloud Monitoring uses cumulative points' start times, so increase also
  # recognizes the first positive observation and a new series after a reset.
  # Evaluate in one-minute steps: flat cumulative exports are not heartbeats.
  edpa_fetcher_freshness_lookback_seconds = max(3600, var.edpa_fetcher_freshness_wait_minutes * 60 + 120)
  edpa_fetcher_last_observation = {
    for id, job in local.edpa_enabled_scheduled_jobs : id => format(
      "(max_over_time((vector(time()) and on () (max(increase(%s[1m])) > 0))[%ds:1m]) >= %d)",
      local.edpa_scheduled_job_selectors[id], local.edpa_fetcher_freshness_lookback_seconds, job.enabled_since_seconds,
    ) if job.job == "fetcher_provider"
  }
  edpa_scheduled_job_recent_success = {
    for id, job in local.edpa_enabled_scheduled_jobs : id => (
      job.job == "fetcher_provider"
      ? format("%s >= (time() - %d)", local.edpa_fetcher_last_observation[id], job.max_age_seconds)
      : local.edpa_scheduled_job_sources[job.job].sample_condition == ""
      ? format("max(max_over_time(%s[%ds])) >= (time() - %d)",
      local.edpa_scheduled_job_selectors[id], job.max_age_seconds, job.max_age_seconds)
      : local.edpa_scheduled_job_sources[job.job].sample_condition == "present"
      ? format("max(count_over_time(%s[%ds])) > 0", local.edpa_scheduled_job_selectors[id], job.max_age_seconds)
      : format("max(max_over_time(%s[%ds])) > 0", local.edpa_scheduled_job_selectors[id], job.max_age_seconds)
    )
  }
  edpa_scheduled_job_identity_labels = {
    for id, job in local.edpa_enabled_scheduled_jobs : id => merge(job.labels, {
      edpa_scheduled_job_id   = id
      edpa_scheduled_job_kind = job.job
    })
  }
  # Begin with an explicit expectation so a job can alert even if it has never
  # emitted a series. After startup grace, the lookback starts after enablement,
  # so a previous deployment cannot hide a newly enabled job.
  edpa_scheduled_job_overdue = {
    for id, job in local.edpa_enabled_scheduled_jobs : id => format("%s%s%s",
      join("", [for k in keys(local.edpa_scheduled_job_identity_labels[id]) : "label_replace("]),
      format("((vector(time() - %d) > %d) unless on () (%s))",
      job.enabled_since_seconds, job.max_age_seconds, local.edpa_scheduled_job_recent_success[id]),
      join("", [for k, v in local.edpa_scheduled_job_identity_labels[id] :
        format(",%s,%s,\"__name__\",\".*\")", jsonencode(k), jsonencode(replace(v, "$", "$$")))
      ]),
    )
  }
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

variable "operator_dashboard_templates" {
  description = "Names of the EDPA operator dashboards to deploy from the templates in this module."
  type        = set(string)
  default     = []
}

variable "operator_dashboard_project" {
  description = "Project for the operator dashboards and their queries. Null uses the EDPA module's project."
  type        = string
  default     = null
}

variable "edpa_impression_validation_metric_policies_enabled" {
  description = "Enable Results Fulfiller impression validation alerts after validation telemetry is verified."
  type        = bool
  default     = false
  nullable    = false
}
