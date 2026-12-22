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

data "google_client_config" "default" {}
data "google_project" "project" {}

resource "google_storage_bucket_iam_member" "vid_labeling_trace_operator" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = var.vid_labeling_trace_operator_member
}

locals {
  google_project_id = trimprefix(data.google_project.project.id, "projects/")

  # IP addresses for private.googleapis.com (Private Google Access default VIPs)
  # Reference: https://cloud.google.com/vpc/docs/configure-private-google-access#ip-addr-defaults
  private_googleapis_ipv4 = ["199.36.153.8", "199.36.153.9", "199.36.153.10", "199.36.153.11"]

  common_secrets_to_access = [
    {
      secret_id = var.edpa_tee_app_tls_key.secret_id
      version   = "latest"
    },
    {
      secret_id = var.edpa_tee_app_tls_pem.secret_id
      version   = "latest"
    },
    {
      secret_id = var.secure_computation_root_ca.secret_id
      version   = "latest"
    },
    {
      secret_id = var.trusted_root_ca_collection.secret_id
      version   = "latest"
    },
    {
      secret_id = var.metadata_storage_root_ca.secret_id
      version   = "latest"
    },
  ]

  labeled_upload_validator_edp_tls_secrets = flatten([
    for certs in values(var.edps_certs) : [
      { secret_id = certs.tls_key.secret_id, version = "latest" },
      { secret_id = certs.tls_pem.secret_id, version = "latest" },
    ]
  ])

  edp_secrets_to_access = flatten([
    for edp_name, certs in var.edps_certs : [
      {
        secret_id = certs.cert_der.secret_id
        version   = "latest"
      },
      {
        secret_id = certs.private_der.secret_id
        version   = "latest"
      },
      {
        secret_id = certs.enc_private.secret_id
        version   = "latest"
      },
      {
        secret_id = certs.tls_key.secret_id
        version   = "latest"
      },
      {
        secret_id = certs.tls_pem.secret_id
        version   = "latest"
      },
    ]
  ])

  result_fulfiller_secrets_to_access = concat(
    local.common_secrets_to_access,
    local.edp_secrets_to_access,
  )

  edps_secrets = merge([
    for edp_name, certs in var.edps_certs : {
      for key, value in certs : "${edp_name}_${key}" => value
    }
  ]...)

  all_secrets = merge(
    { edpa_tee_app_tls_key = var.edpa_tee_app_tls_key },
    { edpa_tee_app_tls_pem = var.edpa_tee_app_tls_pem },
    { data_watcher_tls_key = var.data_watcher_tls_key },
    { data_watcher_tls_pem = var.data_watcher_tls_pem },
    { data_availability_tls_key = var.data_availability_tls_key },
    { data_availability_tls_pem = var.data_availability_tls_pem },
    { requisition_fetcher_tls_pem = var.requisition_fetcher_tls_pem },
    { requisition_fetcher_tls_key = var.requisition_fetcher_tls_key },
    { secure_computation_root_ca = var.secure_computation_root_ca },
    { metadata_storage_root_ca = var.metadata_storage_root_ca },
    { trusted_root_ca_collection = var.trusted_root_ca_collection },
    local.edps_secrets
  )

  data_watcher_secrets_access = [
    "secure_computation_root_ca",
    "data_watcher_tls_key",
    "data_watcher_tls_pem",
  ]

  edp_tls_keys = flatten([
    for edp_name, certs in var.edps_certs : [
      "${edp_name}_tls_key",
      "${edp_name}_tls_pem",
      "${edp_name}_enc_private",
    ]
  ])

  data_availability_service_secrets_access = concat(
    [
      "metadata_storage_root_ca",
      "trusted_root_ca_collection",
      "data_availability_tls_key",
      "data_availability_tls_pem",
    ],
    local.edp_tls_keys
  )

  data_availability_sync_secrets_access = concat(
    local.data_availability_service_secrets_access,
    [
      "edpa_tee_app_tls_key",
      "edpa_tee_app_tls_pem",
    ]
  )

  # Secrets access for data_watcher_delete (same as data_watcher)
  data_watcher_delete_secrets_access = local.data_watcher_secrets_access

  data_availability_cleanup_secrets_access = concat(
    local.data_availability_sync_secrets_access, ["secure_computation_root_ca"]
  )

  requisition_fetcher_secrets_access = concat(
    [
      "trusted_root_ca_collection",
      "requisition_fetcher_tls_pem",
      "requisition_fetcher_tls_key",
      "metadata_storage_root_ca",
      "secure_computation_root_ca",
    ],
    local.edp_tls_keys
  )

  event_group_sync_secrets_access = concat(
    [
      "trusted_root_ca_collection",
      "data_watcher_tls_key",
      "data_watcher_tls_pem",
      "secure_computation_root_ca",
    ],
    local.edp_tls_keys
  )

  service_accounts = {
    "data_watcher"              = module.data_watcher_cloud_function.cloud_function_service_account.email
    "requisition_fetcher"       = module.requisition_fetcher_cloud_function.cloud_function_service_account.email
    "event_group_sync"          = module.event_group_sync_cloud_function.cloud_function_service_account.email
    "data_availability_sync"    = module.data_availability_sync_cloud_function.cloud_function_service_account.email
    "data_watcher_delete"       = module.data_watcher_delete_cloud_function.cloud_function_service_account.email
    "data_availability_cleanup" = module.data_availability_cleanup_cloud_function.cloud_function_service_account.email
    "data_availability_monitor" = module.data_availability_monitor_cloud_function.cloud_function_service_account.email
    "vid_labeling_dispatcher"   = module.vid_labeling_dispatcher_cloud_function.cloud_function_service_account.email
    "vid_labeling_monitor"      = module.vid_labeling_monitor_cloud_function.cloud_function_service_account.email
    "vid_labeling_healing"      = module.vid_labeling_healing_controller_cloud_function.cloud_function_service_account.email
  }

  otel_metadata = {
    "tee-env-OTEL_SERVICE_NAME"                     = "edpa.results_fulfiller",
    "tee-env-OTEL_METRICS_EXPORTER"                 = "google_cloud_monitoring",
    "tee-env-OTEL_TRACES_EXPORTER"                  = "google_cloud_trace",
    "tee-env-OTEL_LOGS_EXPORTER"                    = "logging",
    "tee-env-OTEL_SERVICE_NAME"                     = "edpa.results_fulfiller",
    "tee-env-OTEL_EXPORTER_GOOGLE_CLOUD_PROJECT_ID" = local.google_project_id
    "tee-env-OTEL_METRIC_EXPORT_INTERVAL"           = "60000"
  }
}

locals {
  vid_labeling_reader_config_paths = {
    data_availability_cleanup = [var.data_availability_sync_config.local_path]
    data_availability_monitor = [var.data_availability_monitor_config.local_path]
    data_availability_sync    = [var.data_availability_sync_config.local_path]
    data_watcher              = [var.data_watcher_config.local_path]
    data_watcher_delete       = [var.data_watcher_delete_config.local_path]
    vid_labeling_dispatcher   = [var.vid_labeling_dispatcher_config.local_path]
    vid_labeling_healing_controller = [
      var.vid_labeling_dispatcher_config.local_path,
      var.data_watcher_config.local_path,
    ]
    vid_labeling_monitor = [var.vid_labeling_monitor_config.local_path]
  }
  vid_labeling_reader_releases = {
    for role, config_paths in local.vid_labeling_reader_config_paths :
    role => sha256(jsonencode([
      filesha256(var.cloud_function_configs[role].uber_jar_path),
      [for config_path in config_paths : filesha256(config_path)],
    ]))
  }
  vid_labeling_active_readers = (
    var.tee_consumers_enabled && length(var.vid_labeling_workers) > 0
    ? local.vid_labeling_reader_releases : {}
  )
}

module "edp_aggregator_bucket" {
  source = "../storage-bucket"

  name     = var.edp_aggregator_bucket_name
  location = var.edp_aggregator_buckets_location

  versioning_enabled = true

  # Per-EDP lifecycle rules for impression data retention
  lifecycle_rules = [
    {
      name           = "edp7"
      prefix         = "edp/edp7/"
      retention_days = 3650 # 10 years
    },
    {
      name           = "edp_meta"
      prefix         = "edp/edp_meta/"
      retention_days = 3650 # 10 years
    },
    {
      name           = "vid_labeled_edp7"
      prefix         = "vid-labeled-impressions/edp/edp7/"
      retention_days = 3650 # 10 years
    },
    {
      name           = "vid_labeled_edpa_meta"
      prefix         = "vid-labeled-impressions/edp/edpa_meta/"
      retention_days = 3650 # 10 years
    },
  ]
}

module "config_files_bucket" {
  source = "../storage-bucket"

  name     = var.config_files_bucket_name
  location = var.edp_aggregator_buckets_location
}

module "vid_models_bucket" {
  source = "../storage-bucket"

  name     = var.vid_models_bucket_name
  location = var.edp_aggregator_buckets_location
}

resource "google_storage_bucket_object" "upload_data_watcher_config" {
  # Queued routes need the dispatcher, queue, push IAM and publisher grant first.
  depends_on = [
    module.vid_labeling_dispatch_work_item_queue,
    google_pubsub_topic_iam_member.vid_dispatch_publisher,
    google_pubsub_topic_iam_member.vid_labeling_publisher,
  ]
  name           = var.data_watcher_config.destination
  bucket         = module.config_files_bucket.storage_bucket.name
  source         = var.data_watcher_config.local_path
  source_md5hash = filemd5(var.data_watcher_config.local_path)
}

resource "google_storage_bucket_object" "upload_data_watcher_delete_config" {
  name   = var.data_watcher_delete_config.destination
  bucket = module.config_files_bucket.storage_bucket.name
  source = var.data_watcher_delete_config.local_path
}

resource "google_storage_bucket_object" "upload_requisition_fetcher_config" {
  name           = var.requisition_fetcher_config.destination
  bucket         = module.config_files_bucket.storage_bucket.name
  source         = var.requisition_fetcher_config.local_path
  source_md5hash = filemd5(var.requisition_fetcher_config.local_path)
}

resource "google_storage_bucket_object" "upload_edps_config" {
  name   = var.edps_config.destination
  bucket = module.config_files_bucket.storage_bucket.name
  source = var.edps_config.local_path
}

resource "google_storage_bucket_object" "upload_event_group_sync_config" {
  name   = var.event_group_sync_config.destination
  bucket = module.config_files_bucket.storage_bucket.name
  source = var.event_group_sync_config.local_path
}

resource "google_storage_bucket_object" "upload_model_bindings" {
  count        = var.model_bindings_json == null ? 0 : 1
  name         = "model-bindings.json"
  bucket       = module.config_files_bucket.storage_bucket.name
  content      = var.model_bindings_json
  content_type = "application/json"
}

resource "google_storage_bucket_object" "upload_data_availability_sync_config" {
  name           = var.data_availability_sync_config.destination
  bucket         = module.config_files_bucket.storage_bucket.name
  source         = var.data_availability_sync_config.local_path
  source_md5hash = filemd5(var.data_availability_sync_config.local_path)
  depends_on     = [google_storage_bucket_object.upload_model_bindings]
}

resource "google_storage_bucket_object" "upload_results_fulfiller_proto_descriptors" {
  name   = var.results_fulfiller_event_descriptor.destination
  bucket = module.config_files_bucket.storage_bucket.name
  source = var.results_fulfiller_event_descriptor.local_path
}

resource "google_storage_bucket_object" "upload_results_fulfiller_population_spec" {
  name   = var.results_fulfiller_population_spec.destination
  bucket = module.config_files_bucket.storage_bucket.name
  source = var.results_fulfiller_population_spec.local_path
}

resource "google_storage_bucket_object" "upload_vid_labeler_population_spec" {
  name           = var.vid_labeler_population_spec.destination
  bucket         = module.config_files_bucket.storage_bucket.name
  source         = var.vid_labeler_population_spec.local_path
  source_md5hash = filemd5(var.vid_labeler_population_spec.local_path)
}

resource "google_project_iam_member" "eventarc_service_agent" {
  project = data.google_project.project.id
  role    = "roles/eventarc.serviceAgent"
  member  = "serviceAccount:service-${data.google_project.project.number}@gcp-sa-eventarc.iam.gserviceaccount.com"
}

resource "google_project_iam_member" "storage_service_agent" {
  project = data.google_project.project.id
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:service-${data.google_project.project.number}@gs-project-accounts.iam.gserviceaccount.com"
}

module "secrets" {
  source           = "../secret"
  for_each         = local.all_secrets
  secret_id        = each.value.secret_id
  secret_path      = each.value.secret_local_path
  is_binary_format = each.value.is_binary_format
}

module "data_watcher_cloud_function" {
  source = "../gcs-bucket-cloud-function"

  alert_notification_channels = var.operator_alert_notification_channels == null ? [] : var.operator_alert_notification_channels

  depends_on = [module.secrets]

  cloud_function_service_account_name         = var.data_watcher_service_account_name
  cloud_function_trigger_service_account_name = var.data_watcher_trigger_service_account_name
  trigger_bucket_name                         = module.edp_aggregator_bucket.storage_bucket.name
  terraform_service_account                   = var.terraform_service_account
  function_name                               = var.cloud_function_configs.data_watcher.function_name
  entry_point                                 = var.cloud_function_configs.data_watcher.entry_point
  extra_env_vars                              = join(",", compact([var.cloud_function_configs.data_watcher.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.data_watcher}"]))
  secret_mappings                             = var.cloud_function_configs.data_watcher.secret_mappings
  uber_jar_path                               = var.cloud_function_configs.data_watcher.uber_jar_path
  secrets_to_access                           = [for key in local.data_watcher_secrets_access : local.all_secrets[key].secret_id]
  trigger_event_type                          = "finalized"
  retry_on_failure                            = true
  uploaded_config_generation                  = google_storage_bucket_object.upload_data_watcher_config.generation
  # The DataWatcher waits synchronously for the dispatcher. Event-driven gen2 functions allow at
  # most 540 seconds, so give the caller that maximum and keep the dispatcher below it.
  timeout_seconds = 540
}

module "data_watcher_delete_cloud_function" {
  source = "../gcs-bucket-cloud-function"

  alert_notification_channels = var.operator_alert_notification_channels == null ? [] : var.operator_alert_notification_channels

  depends_on = [module.secrets]

  cloud_function_service_account_name         = var.data_watcher_delete_service_account_name
  cloud_function_trigger_service_account_name = var.data_watcher_delete_trigger_service_account_name
  trigger_bucket_name                         = module.edp_aggregator_bucket.storage_bucket.name
  terraform_service_account                   = var.terraform_service_account
  function_name                               = var.cloud_function_configs.data_watcher_delete.function_name
  entry_point                                 = var.cloud_function_configs.data_watcher_delete.entry_point
  extra_env_vars                              = join(",", compact([var.cloud_function_configs.data_watcher_delete.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.data_watcher_delete}"]))
  secret_mappings                             = var.cloud_function_configs.data_watcher_delete.secret_mappings
  uber_jar_path                               = var.cloud_function_configs.data_watcher_delete.uber_jar_path
  secrets_to_access                           = [for key in local.data_watcher_delete_secrets_access : local.all_secrets[key].secret_id]
  trigger_event_type                          = "deleted"
  additional_trigger_event_types              = ["archived"]
  retry_on_failure                            = true
  uploaded_config_generation                  = google_storage_bucket_object.upload_data_watcher_delete_config.generation
  max_instances                               = var.data_watcher_delete_max_instances
  concurrency                                 = 1
}

module "requisition_fetcher_cloud_function" {
  source = "../http-cloud-function"
  memory = "4GiB"

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_requisition_fetcher_config,
  ]

  http_cloud_function_service_account_name = var.requisition_fetcher_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.requisition_fetcher.function_name
  entry_point                              = var.cloud_function_configs.requisition_fetcher.entry_point
  extra_env_vars                           = var.cloud_function_configs.requisition_fetcher.extra_env_vars
  secret_mappings                          = var.cloud_function_configs.requisition_fetcher.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.requisition_fetcher.uber_jar_path
  secrets_to_access                        = [for key in local.requisition_fetcher_secrets_access : local.all_secrets[key].secret_id]
  config_path                              = var.requisition_fetcher_config.local_path

  # A large report can require thousands of resized Kingdom pages across providers.
  # Keep this below the scheduler's attempt deadline so one scheduled invocation can
  # finish instead of timing out and leaving work running while another scan starts.
  # Cloud Run's HTTP timeout ends the response; it does not terminate application work.
  # Admission concurrency limits active HTTP requests; timed-out handlers can outlive them.
  timeout_seconds = 1740
  max_instances   = 1
  concurrency     = 1
}

module "requisition_fetcher_cloud_scheduler" {
  source                    = "../cloud-scheduler"
  terraform_service_account = var.terraform_service_account
  # Scheduler serializes this job and delays its next tick while the active scan runs.
  scheduler_config = merge(var.requisition_fetcher_scheduler_config, {
    attempt_deadline = "1800s"
  })
  depends_on = [module.requisition_fetcher_cloud_function]
}

module "event_group_sync_cloud_function" {
  memory = var.event_group_sync_memory
  source = "../http-cloud-function"

  depends_on = [module.secrets]

  http_cloud_function_service_account_name = var.event_group_sync_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.event_group_sync.function_name
  entry_point                              = var.cloud_function_configs.event_group_sync.entry_point
  extra_env_vars                           = var.cloud_function_configs.event_group_sync.extra_env_vars
  secret_mappings                          = var.cloud_function_configs.event_group_sync.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.event_group_sync.uber_jar_path
  secrets_to_access = concat(
    [for key in local.event_group_sync_secrets_access : local.all_secrets[key].secret_id],
    var.event_group_sync_additional_secret_ids,
    [var.secure_computation_root_ca.secret_id],
  )

  # The Kingdom rate limit and mapped output are shared across syncs for the same DataProvider.
  # Keep one single-request instance. Source events now enqueue WorkItems promptly; the consumer
  # renews an attempt lease during the sync and records completion before acknowledging delivery.
  timeout_seconds = 3600
  max_instances   = 1
  concurrency     = 1
}

module "data_availability_sync_cloud_function" {
  source = "../http-cloud-function"
  memory = "1GiB"

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_data_availability_sync_config,
  ]

  http_cloud_function_service_account_name = var.data_availability_sync_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.data_availability_sync.function_name
  entry_point                              = var.cloud_function_configs.data_availability_sync.entry_point
  extra_env_vars                           = join(",", compact([var.cloud_function_configs.data_availability_sync.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.data_availability_sync}"]))
  secret_mappings                          = var.cloud_function_configs.data_availability_sync.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.data_availability_sync.uber_jar_path
  config_path                              = var.data_availability_sync_config.local_path
  secrets_to_access = [
    for key in concat(local.data_availability_sync_secrets_access, ["secure_computation_root_ca"]) :
    local.all_secrets[key].secret_id
  ]
  # The RPC throttler is process-local. Bound service-wide concurrency to protect the shared
  # ImpressionMetadata service from completion-marker bursts.
  max_instances = 5
  concurrency   = 1

  # WorkItem attempts renew their leases while synchronizing, independently of source-event delivery.
  timeout_seconds = 3600
}

module "data_availability_cleanup_cloud_function" {
  source = "../http-cloud-function"

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_data_availability_sync_config,
  ]

  http_cloud_function_service_account_name = var.data_availability_cleanup_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.data_availability_cleanup.function_name
  entry_point                              = var.cloud_function_configs.data_availability_cleanup.entry_point
  extra_env_vars                           = join(",", compact([var.cloud_function_configs.data_availability_cleanup.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.data_availability_cleanup}"]))
  secret_mappings                          = var.cloud_function_configs.data_availability_cleanup.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.data_availability_cleanup.uber_jar_path
  config_path                              = var.data_availability_sync_config.local_path
  secrets_to_access                        = [for key in local.data_availability_cleanup_secrets_access : local.all_secrets[key].secret_id]
  # The metadata throttler is shared within an instance; each instance handles one delivery.
  max_instances   = var.data_availability_cleanup_max_instances
  concurrency     = 1
  timeout_seconds = 600

}

module "result_fulfiller_queue" {
  source = "../pubsub"

  topic_name            = var.requisition_fulfiller_config.queue.topic_name
  subscription_name     = var.requisition_fulfiller_config.queue.subscription_name
  ack_deadline_seconds  = var.requisition_fulfiller_config.queue.ack_deadline_seconds
  max_delivery_attempts = var.requisition_fulfiller_config.queue.max_delivery_attempts
  minimum_backoff       = var.requisition_fulfiller_config.queue.minimum_backoff
  maximum_backoff       = var.requisition_fulfiller_config.queue.maximum_backoff
}

resource "google_pubsub_topic_iam_member" "publisher" {
  topic  = module.result_fulfiller_queue.pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_topic_iam_member" "result_fulfiller_dead_letter_publisher" {
  topic  = module.result_fulfiller_queue.dead_letter_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "result_fulfiller_dead_letter_subscriber" {
  subscription = module.result_fulfiller_queue.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

module "result_fulfiller_tee_app" {
  source = "../mig"

  depends_on = [module.secrets]

  enabled                       = var.tee_consumers_enabled
  work_item_consumption_enabled = var.tee_consumers_enabled
  instance_template_name        = var.requisition_fulfiller_config.worker.instance_template_name
  base_instance_name            = var.requisition_fulfiller_config.worker.base_instance_name
  managed_instance_group_name   = var.requisition_fulfiller_config.worker.managed_instance_group_name
  subscription_id               = module.result_fulfiller_queue.pubsub_subscription.name
  mig_service_account_name      = var.requisition_fulfiller_config.worker.mig_service_account_name
  single_instance_assignment    = var.requisition_fulfiller_config.worker.single_instance_assignment
  min_replicas                  = var.requisition_fulfiller_config.worker.min_replicas
  max_replicas                  = var.requisition_fulfiller_config.worker.max_replicas
  machine_type                  = var.requisition_fulfiller_config.worker.machine_type
  java_tool_options             = var.requisition_fulfiller_config.worker.java_tool_options
  max_attempt_runtime_seconds   = var.requisition_fulfiller_config.worker.max_attempt_runtime_seconds
  stack_dump_interval_seconds   = var.requisition_fulfiller_config.worker.stack_dump_interval_seconds
  docker_image                  = var.requisition_fulfiller_config.worker.docker_image
  mig_distribution_policy_zones = var.requisition_fulfiller_config.worker.mig_distribution_policy_zones
  terraform_service_account     = var.terraform_service_account
  secrets_to_access             = local.result_fulfiller_secrets_to_access
  tee_cmd                       = var.requisition_fulfiller_config.worker.app_flags
  disk_image_family             = var.results_fulfiller_disk_image_family
  config_storage_bucket         = module.config_files_bucket.storage_bucket.name
  subnetwork_name               = google_compute_subnetwork.private_subnetwork.name
  # TODO(world-federation-of-advertisers/cross-media-measurement#2924): Rename `results_fulfiller` into `results-fulfiller`
  tee_signed_image_repo = "ghcr.io/world-federation-of-advertisers/edp-aggregator/results_fulfiller"
  extra_metadata        = local.otel_metadata
}

resource "google_storage_bucket_iam_member" "result_fulfiller_storage_viewer" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.result_fulfiller_tee_app.mig_service_account.email}"
}

resource "google_storage_bucket_iam_member" "result_fulfiller_storage_creator" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${module.result_fulfiller_tee_app.mig_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_availability_storage_object_user" {
  depends_on = [module.data_availability_sync_cloud_function]
  bucket     = module.edp_aggregator_bucket.storage_bucket.name
  role       = "roles/storage.objectUser"
  member     = "serviceAccount:${module.data_availability_sync_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_availability_cleanup_storage_viewer" {
  depends_on = [module.data_availability_cleanup_cloud_function]
  bucket     = module.edp_aggregator_bucket.storage_bucket.name
  role       = "roles/storage.objectViewer"
  member     = "serviceAccount:${module.data_availability_cleanup_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_binding" "aggregator_storage_admin" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectAdmin"
  members = [
    "serviceAccount:${module.requisition_fetcher_cloud_function.cloud_function_service_account.email}",
    "serviceAccount:${module.event_group_sync_cloud_function.cloud_function_service_account.email}",
  ]
}

resource "google_storage_bucket_iam_member" "requisition_fetcher_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.requisition_fetcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_watcher_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.data_watcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_watcher_delete_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.data_watcher_delete_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "results_fulfiller_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.result_fulfiller_tee_app.mig_service_account.email}"
}

resource "google_storage_bucket_iam_member" "event_group_sync_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.event_group_sync_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_availability_sync_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.data_availability_sync_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_availability_cleanup_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.data_availability_cleanup_cloud_function.cloud_function_service_account.email}"
}

resource "google_cloud_run_service_iam_member" "event_group_sync_invoker" {
  depends_on = [module.event_group_sync_cloud_function]
  service    = var.event_group_sync_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.data_watcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_cloud_run_service_iam_member" "data_availability_sync_invoker" {
  depends_on = [module.data_availability_sync_cloud_function]
  service    = var.data_availability_sync_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.data_watcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_cloud_run_service_iam_member" "data_availability_cleanup_invoker" {
  depends_on = [module.data_availability_cleanup_cloud_function]
  service    = var.data_availability_cleanup_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.data_watcher_delete_cloud_function.cloud_function_service_account.email}"
}

resource "google_compute_subnetwork" "private_subnetwork" {
  name                     = var.private_subnetwork_name
  region                   = data.google_client_config.default.region
  network                  = var.private_subnetwork_network
  ip_cidr_range            = var.private_subnetwork_cidr_range
  private_ip_google_access = true
}


# Cloud Router for NAT gateway
resource "google_compute_router" "nat_router" {
  name    = var.private_router_name
  region  = data.google_client_config.default.region
  network = "default"
}

# Cloud NAT configuration
resource "google_compute_router_nat" "nat_gateway" {
  name                               = var.nat_name
  router                             = google_compute_router.nat_router.name
  region                             = google_compute_router.nat_router.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.private_subnetwork.self_link
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }

  enable_endpoint_independent_mapping = true

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

# DNS configuration for storage.googleapis.com
# Configures DNS so storage.googleapis.com resolves to the private endpoint
# All GCS bucket access will automatically use this private path
resource "google_dns_managed_zone" "private_gcs" {
  name        = var.dns_managed_zone_name
  dns_name    = "googleapis.com."
  description = "Private DNS zone for Google APIs via PSC"

  visibility = "private"

  private_visibility_config {
    networks {
      network_url = "${data.google_project.project.id}/global/networks/default"
    }
  }
}

# A record points storage.googleapis.com to our PSC endpoint IP
# Instances in this VPC will resolve GCS to 10.0.0.100 instead of public IPs
resource "google_dns_record_set" "gcs_a_record" {
  name         = "private.googleapis.com."
  type         = "A"
  ttl          = 300
  managed_zone = google_dns_managed_zone.private_gcs.name
  rrdatas      = local.private_googleapis_ipv4
}

# Wildcard CNAME so any *.googleapis.com goes to the private VIPs
resource "google_dns_record_set" "googleapis_wildcard_cname" {
  name         = "*.googleapis.com."
  type         = "CNAME"
  ttl          = 300
  managed_zone = google_dns_managed_zone.private_gcs.name
  rrdatas      = ["private.googleapis.com."]
}

module "edp_aggregator_internal" {
  source = "../workload-identity-user"

  k8s_service_account_name        = "internal-edp-aggregator-server"
  iam_service_account_name        = var.edp_aggregator_service_account_name
  iam_service_account_description = "Edp Aggregator internal API server."
}

resource "google_project_iam_member" "edp_aggregator_internal_metric_writer" {
  project = data.google_project.project.id
  role    = "roles/monitoring.metricWriter"
  member  = module.edp_aggregator_internal.iam_service_account.member
}

resource "google_spanner_database" "edp_aggregator" {
  instance         = var.spanner_instance.name
  name             = var.spanner_database_name
  database_dialect = "GOOGLE_STANDARD_SQL"
}

resource "google_spanner_database_iam_member" "edp_aggregator_internal" {
  instance = google_spanner_database.edp_aggregator.instance
  database = google_spanner_database.edp_aggregator.name
  role     = "roles/spanner.databaseUser"
  member   = module.edp_aggregator_internal.iam_service_account.member

  lifecycle {
    replace_triggered_by = [google_spanner_database.edp_aggregator.id]
  }
}

module "data_availability_sync_work_item_queue" {
  source = "../pubsub"

  depends_on = [google_service_account_iam_member.data_availability_sync_work_item_token_creator]

  topic_name                 = var.data_availability_sync_work_item_queue.topic_name
  subscription_name          = var.data_availability_sync_work_item_queue.subscription_name
  ack_deadline_seconds       = var.data_availability_sync_work_item_queue.ack_deadline_seconds
  max_delivery_attempts      = var.data_availability_sync_work_item_queue.max_delivery_attempts
  minimum_backoff            = var.data_availability_sync_work_item_queue.minimum_backoff
  maximum_backoff            = var.data_availability_sync_work_item_queue.maximum_backoff
  enable_message_ordering    = true
  push_endpoint              = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.data_availability_sync_function_name}"
  push_service_account_email = module.data_availability_sync_cloud_function.cloud_function_service_account.email
  push_audience              = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.data_availability_sync_function_name}"
}

resource "google_pubsub_topic_iam_member" "data_availability_sync_work_item_publisher" {
  topic  = module.data_availability_sync_work_item_queue.pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_topic_iam_member" "data_availability_sync_work_item_dead_letter_publisher" {
  topic  = module.data_availability_sync_work_item_queue.dead_letter_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "data_availability_sync_work_item_dead_letter_subscriber" {
  subscription = module.data_availability_sync_work_item_queue.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

# Allow operator workloads using the EDPA internal identity to redeliver failed availability work.
resource "google_pubsub_topic_iam_member" "data_availability_sync_work_item_operator_publisher" {
  topic  = module.data_availability_sync_work_item_queue.pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = module.edp_aggregator_internal.iam_service_account.member
}

resource "google_pubsub_subscription_iam_member" "data_availability_sync_work_item_operator_dead_letter_subscriber" {
  subscription = module.data_availability_sync_work_item_queue.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = module.edp_aggregator_internal.iam_service_account.member
}

resource "google_service_account_iam_member" "data_availability_sync_work_item_token_creator" {
  service_account_id = module.data_availability_sync_cloud_function.cloud_function_service_account.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${data.google_project.project.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_cloud_run_service_iam_member" "data_availability_sync_work_item_invoker" {
  depends_on = [module.data_availability_sync_cloud_function]
  service    = var.data_availability_sync_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.data_availability_sync_cloud_function.cloud_function_service_account.email}"
}
module "data_availability_cleanup_work_item_queue" {
  source = "../pubsub"

  depends_on = [google_service_account_iam_member.data_availability_cleanup_work_item_token_creator]

  topic_name                 = var.data_availability_cleanup_work_item_queue.topic_name
  subscription_name          = var.data_availability_cleanup_work_item_queue.subscription_name
  ack_deadline_seconds       = var.data_availability_cleanup_work_item_queue.ack_deadline_seconds
  max_delivery_attempts      = var.data_availability_cleanup_work_item_queue.max_delivery_attempts
  minimum_backoff            = var.data_availability_cleanup_work_item_queue.minimum_backoff
  maximum_backoff            = var.data_availability_cleanup_work_item_queue.maximum_backoff
  enable_message_ordering    = false
  push_endpoint              = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.data_availability_cleanup_function_name}"
  push_service_account_email = module.data_availability_cleanup_cloud_function.cloud_function_service_account.email
  push_audience              = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.data_availability_cleanup_function_name}"
}

resource "google_pubsub_topic_iam_member" "data_availability_cleanup_work_item_publisher" {
  topic  = module.data_availability_cleanup_work_item_queue.pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_topic_iam_member" "data_availability_cleanup_work_item_dead_letter_publisher" {
  topic  = module.data_availability_cleanup_work_item_queue.dead_letter_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "data_availability_cleanup_work_item_dead_letter_subscriber" {
  subscription = module.data_availability_cleanup_work_item_queue.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

# Allow operator workloads using the EDPA internal identity to redeliver failed cleanup work.
resource "google_pubsub_topic_iam_member" "data_availability_cleanup_work_item_operator_publisher" {
  topic  = module.data_availability_cleanup_work_item_queue.pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = module.edp_aggregator_internal.iam_service_account.member
}

resource "google_pubsub_subscription_iam_member" "data_availability_cleanup_work_item_operator_dead_letter_subscriber" {
  subscription = module.data_availability_cleanup_work_item_queue.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = module.edp_aggregator_internal.iam_service_account.member
}

resource "google_service_account_iam_member" "data_availability_cleanup_work_item_token_creator" {
  service_account_id = module.data_availability_cleanup_cloud_function.cloud_function_service_account.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${data.google_project.project.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_cloud_run_service_iam_member" "data_availability_cleanup_work_item_invoker" {
  depends_on = [module.data_availability_cleanup_cloud_function]
  service    = var.data_availability_cleanup_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.data_availability_cleanup_cloud_function.cloud_function_service_account.email}"
}

resource "google_monitoring_alert_policy" "data_availability_cleanup_queue" {
  display_name          = "Metadata cleanup is delayed or has failed deliveries"
  combiner              = "OR"
  notification_channels = var.operator_alert_notification_channels == null ? var.data_availability_cleanup_alert_notification_channels : var.operator_alert_notification_channels

  conditions {
    display_name = "Oldest cleanup delivery exceeds the configured age"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age\" AND resource.labels.subscription_id = \"${module.data_availability_cleanup_work_item_queue.pubsub_subscription.name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = var.data_availability_cleanup_max_queue_age_seconds
      duration        = "300s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
  conditions {
    display_name = "Cleanup dead-letter queue contains failed deliveries"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND metric.type = \"pubsub.googleapis.com/subscription/num_undelivered_messages\" AND resource.labels.subscription_id = \"${module.data_availability_cleanup_work_item_queue.dead_letter_subscription.name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "300s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
  conditions {
    display_name = "Cleanup delivery was dead-lettered"
    condition_threshold {
      filter = join(" AND ", [
        "resource.type = \"pubsub_subscription\"",
        "metric.type = \"pubsub.googleapis.com/subscription/dead_letter_message_count\"",
        "resource.labels.subscription_id = \"${module.data_availability_cleanup_work_item_queue.pubsub_subscription.name}\"",
        "metric.labels.response_code = \"success\"",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  documentation {
    content   = "Check the oldest cleanup delivery and WorkItem failures. Increase cleanup worker capacity only within the metadata API budget. Retry failed WorkItems after repairing the cause. Storage deletion continues while cleanup waits."
    mime_type = "text/markdown"
  }
}

# Log-based alerts require Logging notification-rule permissions.
resource "google_project_iam_member" "terraform_logging_notification_rules" {
  project = data.google_project.project.id
  role    = var.terraform_logging_notification_rules_role
  member  = "serviceAccount:${var.terraform_service_account}"
}

# IAM writes can succeed before the new permission is available to Monitoring.
resource "time_sleep" "terraform_logging_notification_rules_propagation" {
  depends_on      = [google_project_iam_member.terraform_logging_notification_rules]
  create_duration = "120s"
  triggers = {
    iam_binding = google_project_iam_member.terraform_logging_notification_rules.id
  }
}

resource "google_monitoring_alert_policy" "data_availability_cleanup_failed_work_item" {
  depends_on = [time_sleep.terraform_logging_notification_rules_propagation]

  display_name          = "Metadata cleanup WorkItem requires operator retry"
  combiner              = "OR"
  notification_channels = var.operator_alert_notification_channels == null ? var.data_availability_cleanup_alert_notification_channels : var.operator_alert_notification_channels
  conditions {
    display_name = "Cleanup worker records a failed WorkItem"
    condition_matched_log {
      filter = "textPayload:\"Cleanup WorkItem requires operator retry\" OR jsonPayload.message:\"Cleanup WorkItem requires operator retry\""
    }
  }
  alert_strategy {
    notification_rate_limit {
      period = "3600s"
    }
    auto_close = "86400s"
  }
  documentation {
    content   = "Find the failed WorkItem in the cleanup worker log, repair the cause, and retry that WorkItem. Other files continue processing."
    mime_type = "text/markdown"
  }
}
resource "google_compute_address" "edp_aggregator_api_server" {
  name    = "edp-aggregator-system"
  address = var.edp_aggregator_api_server_ip_address
}

resource "google_project_iam_member" "telemetry_log_writer" {
  for_each = local.service_accounts
  project  = data.google_project.project.id
  role     = "roles/logging.logWriter"
  member   = "serviceAccount:${each.value}"
}

resource "google_project_iam_member" "telemetry_metric_writer" {
  for_each = local.service_accounts
  project  = data.google_project.project.id
  role     = "roles/monitoring.metricWriter"
  member   = "serviceAccount:${each.value}"
}

resource "google_project_iam_member" "telemetry_trace_agent" {
  for_each = local.service_accounts
  project  = data.google_project.project.id
  role     = "roles/cloudtrace.agent"
  member   = "serviceAccount:${each.value}"
}

resource "google_storage_bucket_object" "upload_data_availability_monitor_config" {
  name   = var.data_availability_monitor_config.destination
  bucket = module.config_files_bucket.storage_bucket.name
  source = var.data_availability_monitor_config.local_path
}

module "data_availability_monitor_cloud_function" {
  source = "../http-cloud-function"

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_data_availability_monitor_config,
  ]

  http_cloud_function_service_account_name = var.data_availability_monitor_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.data_availability_monitor.function_name
  entry_point                              = var.cloud_function_configs.data_availability_monitor.entry_point
  extra_env_vars                           = join(",", compact([var.cloud_function_configs.data_availability_monitor.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.data_availability_monitor}"]))
  secret_mappings                          = var.cloud_function_configs.data_availability_monitor.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.data_availability_monitor.uber_jar_path
  config_path                              = var.data_availability_monitor_config.local_path
}

module "data_availability_monitor_cloud_scheduler" {
  source                    = "../cloud-scheduler"
  terraform_service_account = var.terraform_service_account
  scheduler_config          = var.data_availability_monitor_scheduler_config
  depends_on                = [module.data_availability_monitor_cloud_function]
}

resource "google_storage_bucket_iam_member" "data_availability_monitor_storage_viewer" {
  depends_on = [module.data_availability_monitor_cloud_function]
  bucket     = module.edp_aggregator_bucket.storage_bucket.name
  role       = "roles/storage.objectViewer"
  member     = "serviceAccount:${module.data_availability_monitor_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "data_availability_monitor_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.data_availability_monitor_cloud_function.cloud_function_service_account.email}"
}

# ============================================================================
# VID Labeling pipeline (memoized VID assignment).
#
# Phase 0 (SubpoolAssigner), Phase 1 (VidRankBuilder) and Phase 2 (VidLabeler)
# run as Confidential Space TEE applications on Managed Instance Groups, each
# fed by its own Pub/Sub work queue (the pubsub module auto-creates the
# dead-letter queue). WorkItems are created through the Secure Computation
# control plane, which publishes to the queues, so the control-plane internal
# service account is granted publisher on each topic (same as result_fulfiller).
#
# The VidLabelingDispatcher (invoked by the DataWatcher on a "done" blob) and
# the scheduled VidLabelingMonitor run as HTTP Cloud Functions.
# ============================================================================

locals {
  # Cert / root-CA secrets the VID Labeling cloud functions need to open mTLS
  # gRPC channels: edpa-tee-app TLS (client identity) + the SecureComputation root
  # (control_plane_connection) + the EdpAggregator root (raw_impression_metadata_storage_connection).
  # The monitor additionally calls the VID Repository (ModelRollouts/ModelShards/ModelLines)
  # using the per-EDP TLS certs against the Kingdom root (trusted-root-ca).
  vid_labeling_function_secrets_access = concat(
    [
      "edpa_tee_app_tls_key",
      "edpa_tee_app_tls_pem",
      "secure_computation_root_ca",
      "metadata_storage_root_ca",
      "trusted_root_ca_collection",
    ],
    local.edp_tls_keys,
  )

  vid_labeling_healing_controller_secrets_access = [
    "edpa_tee_app_tls_key",
    "edpa_tee_app_tls_pem",
    "secure_computation_root_ca",
    "metadata_storage_root_ca",
  ]
}

module "vid_labeling_queue" {
  source   = "../pubsub"
  for_each = var.vid_labeling_workers

  topic_name                 = each.value.queue.topic_name
  subscription_name          = each.value.queue.subscription_name
  ack_deadline_seconds       = each.value.queue.ack_deadline_seconds
  max_delivery_attempts      = each.value.queue.max_delivery_attempts
  minimum_backoff            = each.value.queue.minimum_backoff
  maximum_backoff            = each.value.queue.maximum_backoff
  subscription_never_expires = each.key == "labeled_upload_validator"
}

resource "google_pubsub_topic_iam_member" "vid_labeling_publisher" {
  for_each = var.vid_labeling_workers

  topic  = module.vid_labeling_queue[each.key].pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_topic_iam_member" "vid_labeling_dead_letter_publisher" {
  for_each = var.vid_labeling_workers

  topic  = module.vid_labeling_queue[each.key].dead_letter_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

# Allow the Secure Computation control plane to consume each phase's dead-letter
# subscription so its dead-letter listener can mark the EDPA pipeline resources
# FAILED on Pub/Sub retry exhaustion.
resource "google_pubsub_subscription_iam_member" "vid_labeling_dead_letter_subscriber" {
  for_each = var.vid_labeling_workers

  subscription = module.vid_labeling_queue[each.key].dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

# Allow operator workloads using the EDPA internal identity to redeliver failed phase work.
resource "google_pubsub_topic_iam_member" "vid_labeling_operator_publisher" {
  for_each = var.vid_labeling_workers

  topic  = module.vid_labeling_queue[each.key].pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = module.edp_aggregator_internal.iam_service_account.member
}

resource "google_pubsub_subscription_iam_member" "vid_labeling_operator_dead_letter_subscriber" {
  for_each = var.vid_labeling_workers

  subscription = module.vid_labeling_queue[each.key].dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = module.edp_aggregator_internal.iam_service_account.member
}

# Read live state after deploying readers. A successfully submitted deployment
# or an updated template alone does not prove the expected revision is serving.
data "google_cloudfunctions2_function" "vid_labeling_reader" {
  for_each = local.vid_labeling_active_readers
  project  = data.google_project.project.project_id
  location = data.google_client_config.default.region
  name     = var.cloud_function_configs[each.key].function_name

  depends_on = [
    module.data_watcher_cloud_function,
    module.data_watcher_delete_cloud_function,
    module.data_availability_sync_cloud_function,
    module.data_availability_cleanup_cloud_function,
    module.data_availability_monitor_cloud_function,
    module.vid_labeling_dispatcher_cloud_function,
    module.vid_labeling_monitor_cloud_function,
    module.vid_labeling_healing_controller_cloud_function,
  ]

  lifecycle {
    postcondition {
      condition     = self.state == "ACTIVE" && one(self.service_config).all_traffic_on_latest_revision
      error_message = "VID reader ${self.name} is not active with traffic on its latest revision."
    }
  }
}

data "google_cloud_run_v2_service" "vid_labeling_reader" {
  for_each = data.google_cloudfunctions2_function.vid_labeling_reader
  project  = data.google_project.project.project_id
  location = data.google_client_config.default.region
  name     = basename(one(each.value.service_config).service)

  lifecycle {
    postcondition {
      condition = try(
        !self.reconciling &&
        one(self.terminal_condition).state == "CONDITION_SUCCEEDED" &&
        self.latest_ready_revision != "" &&
        self.latest_ready_revision == self.latest_created_revision &&
        sum([for status in self.traffic_statuses : coalesce(status.percent, 0)]) == 100 &&
        alltrue([
          for status in self.traffic_statuses :
          coalesce(status.percent, 0) == 0 || try(
            basename(status.revision) == basename(self.latest_ready_revision),
            false,
          )
        ]) &&
        one([
          for env in one(one(self.template).containers).env :
          env.value if env.name == "VID_LABELING_READER_RELEASE"
        ]) == local.vid_labeling_reader_releases[each.key],
        false,
      )
      error_message = "VID reader ${self.name} is not serving the expected release on its latest ready revision."
    }
  }
}

module "vid_labeling_tee_app" {
  source   = "../mig/vid-labeling"
  for_each = var.vid_labeling_workers

  depends_on = [module.secrets]

  # Only starting or updating the instance group needs to wait for the readers.
  required_reader_revisions = {
    for role, reader in data.google_cloud_run_v2_service.vid_labeling_reader :
    role => reader.latest_ready_revision
  }

  enabled                       = var.tee_consumers_enabled
  work_item_consumption_enabled = var.tee_consumers_enabled
  instance_template_name        = each.value.worker.instance_template_name
  base_instance_name            = each.value.worker.base_instance_name
  managed_instance_group_name   = each.value.worker.managed_instance_group_name
  subscription_id               = module.vid_labeling_queue[each.key].pubsub_subscription.name
  mig_service_account_name      = each.value.worker.mig_service_account_name
  single_instance_assignment    = each.value.worker.single_instance_assignment
  min_replicas                  = each.value.worker.min_replicas
  max_replicas                  = each.value.worker.max_replicas
  machine_type                  = each.value.worker.machine_type
  disk_type                     = each.value.worker.disk_type
  java_tool_options             = each.value.worker.java_tool_options
  max_attempt_runtime_seconds   = each.value.worker.max_attempt_runtime_seconds
  stack_dump_interval_seconds   = each.value.worker.stack_dump_interval_seconds
  docker_image                  = each.value.worker.docker_image
  mig_distribution_policy_zones = each.value.worker.mig_distribution_policy_zones
  terraform_service_account     = var.terraform_service_account
  secrets_to_access = concat(
    local.common_secrets_to_access,
    each.key == "labeled_upload_validator" ? local.labeled_upload_validator_edp_tls_secrets : [],
  )
  tee_cmd               = each.value.worker.app_flags
  disk_image_family     = var.results_fulfiller_disk_image_family
  config_storage_bucket = module.config_files_bucket.storage_bucket.name
  subnetwork_name       = google_compute_subnetwork.private_subnetwork.name
  tee_signed_image_repo = each.value.worker.tee_signed_image_repo
  extra_metadata = merge(
    local.otel_metadata,
    each.key == "labeled_upload_validator" ? { "tee-env-OTEL_SERVICE_NAME" = "edpa.labeled_upload_validator" } : {},
  )
}

# The VID Labeling TEE apps read raw impressions and read/write/delete their own pipeline outputs
# and intermediate blobs on this bucket: subpool-map and rank-index temp blobs are deleted after
# each merge (SubpoolFingerprintsStore/RankIndexStore.delete), and labeled outputs are overwritten
# on retry. That requires object delete in addition to create/read, so grant objectUser (create +
# read + delete + list) rather than the create+read-only objectCreator/objectViewer pair.
resource "google_storage_bucket_iam_member" "vid_labeling_storage_object_user" {
  for_each = { for name, worker in var.vid_labeling_workers : name => worker if name != "labeled_upload_validator" }

  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${module.vid_labeling_tee_app[each.key].mig_service_account.email}"
}

resource "google_storage_bucket_iam_member" "vid_labeling_config_storage_viewer" {
  for_each = var.vid_labeling_workers

  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_tee_app[each.key].mig_service_account.email}"
}

resource "google_storage_bucket_iam_member" "labeled_upload_validator_source_viewer" {
  for_each = { for name, worker in var.vid_labeling_workers : name => worker if name == "labeled_upload_validator" }

  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_tee_app[each.key].mig_service_account.email}"
}

resource "google_storage_bucket_iam_member" "labeled_upload_validator_result_creator" {
  for_each = { for name, worker in var.vid_labeling_workers : name => worker if name == "labeled_upload_validator" }

  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${module.vid_labeling_tee_app[each.key].mig_service_account.email}"

  condition {
    title      = "Create immutable labeled upload validation results"
    expression = "resource.name.startsWith('projects/_/buckets/${module.config_files_bucket.storage_bucket.name}/objects/labeled-upload-validation/')"
  }
}

resource "google_storage_bucket_iam_member" "vid_labeling_model_storage_viewer" {
  for_each = { for name, worker in var.vid_labeling_workers : name => worker if name != "labeled_upload_validator" }

  bucket = module.vid_models_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_tee_app[each.key].mig_service_account.email}"
}

# ---- VidLabelingDispatcher (HTTP Cloud Function, invoked by the DataWatcher) ----
# Preserve the previous config for function revisions that still point to it.
removed {
  from = google_storage_bucket_object.upload_vid_labeling_dispatcher_config

  lifecycle {
    destroy = false
  }
}

resource "google_storage_bucket_object" "upload_vid_labeling_dispatcher_config_version" {
  name            = var.vid_labeling_dispatcher_config.destination
  bucket          = module.config_files_bucket.storage_bucket.name
  source          = var.vid_labeling_dispatcher_config.local_path
  source_md5hash  = filemd5(var.vid_labeling_dispatcher_config.local_path)
  deletion_policy = "ABANDON"
}

module "vid_labeling_dispatcher_cloud_function" {
  source             = "../http-cloud-function"
  deployment_enabled = var.tee_consumers_enabled

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_vid_labeling_dispatcher_config_version,
  ]

  http_cloud_function_service_account_name = var.vid_labeling_dispatcher_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.vid_labeling_dispatcher.function_name
  entry_point                              = var.cloud_function_configs.vid_labeling_dispatcher.entry_point
  extra_env_vars                           = join(",", compact([var.cloud_function_configs.vid_labeling_dispatcher.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.vid_labeling_dispatcher}"]))
  secret_mappings                          = var.cloud_function_configs.vid_labeling_dispatcher.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.vid_labeling_dispatcher.uber_jar_path
  config_path                              = var.vid_labeling_dispatcher_config.local_path
  secrets_to_access                        = [for key in local.vid_labeling_function_secrets_access : local.all_secrets[key].secret_id]

  # The dispatcher and monitor authenticate to Kingdom as the same EDP. One instance of each
  # limits their combined worst-case rate to 4 QPS, below the dedicated 5-QPS VID Repository method
  # buckets. The 480-second timeout leaves one minute of caller headroom under the DataWatcher's
  # 540-second timeout.
  timeout_seconds = 480
  max_instances   = 1
  concurrency     = 1
}

# The DataWatcher invokes the dispatcher over HTTP when a "done" blob lands.
resource "google_cloud_run_service_iam_member" "vid_labeling_dispatcher_invoker" {
  depends_on = [module.vid_labeling_dispatcher_cloud_function]
  service    = var.cloud_function_configs.vid_labeling_dispatcher.function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.data_watcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "vid_labeling_dispatcher_storage_viewer" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_dispatcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "vid_labeling_dispatcher_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_dispatcher_cloud_function.cloud_function_service_account.email}"
}

# ---- VidLabelingMonitor (HTTP Cloud Function, triggered by Cloud Scheduler) ----
# Preserve the previous config for function revisions that still point to it.
removed {
  from = google_storage_bucket_object.upload_vid_labeling_monitor_config

  lifecycle {
    destroy = false
  }
}

resource "google_storage_bucket_object" "upload_vid_labeling_monitor_config_version" {
  name            = var.vid_labeling_monitor_config.destination
  bucket          = module.config_files_bucket.storage_bucket.name
  source          = var.vid_labeling_monitor_config.local_path
  source_md5hash  = filemd5(var.vid_labeling_monitor_config.local_path)
  deletion_policy = "ABANDON"
}

module "vid_labeling_monitor_cloud_function" {
  source = "../http-cloud-function"

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_vid_labeling_monitor_config_version,
  ]

  http_cloud_function_service_account_name = var.vid_labeling_monitor_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.vid_labeling_monitor.function_name
  entry_point                              = var.cloud_function_configs.vid_labeling_monitor.entry_point
  extra_env_vars = join(",", compact(concat([
    var.cloud_function_configs.vid_labeling_monitor.extra_env_vars,
    "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.vid_labeling_monitor}",
    ], var.vid_intermediate_cleanup == null ? ["VID_INTERMEDIATE_CLEANUP_MODE=disabled"] : [
    "VID_INTERMEDIATE_CLEANUP_MODE=${var.vid_intermediate_cleanup.mode}",
    "VID_INTERMEDIATE_CLEANUP_GRACE_DAYS=${var.vid_intermediate_cleanup.grace_days}",
    "VID_INTERMEDIATE_CLEANUP_PAGE_SIZE=${var.vid_intermediate_cleanup.page_size}",
    "VID_INTERMEDIATE_CLEANUP_MAX_PAGES=${var.vid_intermediate_cleanup.max_pages}",
    "VID_INTERMEDIATE_CLEANUP_SECONDS=${var.vid_intermediate_cleanup.seconds}",
  ])))
  secret_mappings   = var.cloud_function_configs.vid_labeling_monitor.secret_mappings
  uber_jar_path     = var.cloud_function_configs.vid_labeling_monitor.uber_jar_path
  config_path       = var.vid_labeling_monitor_config.local_path
  secrets_to_access = [for key in local.vid_labeling_function_secrets_access : local.all_secrets[key].secret_id]

  # Storage-first health scans may enumerate the complete retained raw-input history. Keep one
  # minute of response headroom under Cloud Scheduler's 30-minute HTTP deadline. Two GiB gives the
  # metadata indexes enough heap and allocates one vCPU for the CPU-bound object-metadata decode.
  timeout_seconds = 1740
  max_instances   = 1
  concurrency     = 1
  memory          = "2GiB"
}

module "vid_labeling_monitor_cloud_scheduler" {
  source                    = "../cloud-scheduler"
  terraform_service_account = var.terraform_service_account
  # Cloud Scheduler HTTP targets allow at most a 30-minute attempt deadline.
  scheduler_config = merge(
    var.vid_labeling_monitor_scheduler_config,
    {
      attempt_deadline = "1800s"
      retry_config = {
        retry_count          = 3
        min_backoff_duration = "300s"
        max_backoff_duration = "600s"
        max_doublings        = 2
      }
    },
  )
  depends_on = [module.vid_labeling_monitor_cloud_function]
}

module "vid_labeling_dispatch_cloud_scheduler" {
  source                    = "../cloud-scheduler"
  terraform_service_account = var.terraform_service_account
  # Dispatch mode performs no storage crawl and retains its existing 10-minute execution budget.
  scheduler_config = merge(
    var.vid_labeling_dispatch_scheduler_config,
    { attempt_deadline = "660s" },
  )
  depends_on = [module.vid_labeling_monitor_cloud_function]
}

module "vid_intermediate_cleanup_cloud_scheduler" {
  source                    = "../cloud-scheduler"
  count                     = var.vid_intermediate_cleanup == null ? 0 : 1
  terraform_service_account = var.terraform_service_account

  scheduler_config = {
    schedule                  = var.vid_intermediate_cleanup.schedule
    time_zone                 = var.vid_labeling_monitor_scheduler_config.time_zone
    name                      = "vid-intermediate-cleanup-sched"
    function_url              = "${split("?", var.vid_labeling_monitor_scheduler_config.function_url)[0]}?mode=cleanup"
    scheduler_sa_display_name = "VID Intermediate Cleanup Scheduler"
    scheduler_sa_description  = "Invokes the VID labeling monitor cleanup cadence"
    scheduler_job_description = "Reconcile intermediate files left by VID labeling workers"
    scheduler_job_name        = "vid-intermediate-cleanup"
    # The scan deadline only bounds new work; allow time for in-flight GCS requests and checkpoints.
    attempt_deadline = "300s"
  }

  depends_on = [
    module.vid_labeling_monitor_cloud_function,
    google_storage_bucket_iam_member.vid_intermediate_cleanup_cursor_writer,
    google_storage_bucket_iam_member.vid_intermediate_cleanup_deleter,
  ]
}

resource "google_storage_bucket_iam_member" "vid_intermediate_cleanup_cursor_writer" {
  count  = var.vid_intermediate_cleanup == null ? 0 : 1
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${module.vid_labeling_monitor_cloud_function.cloud_function_service_account.email}"

  condition {
    title      = "write_vid_intermediate_cleanup_checkpoints"
    expression = "resource.name.startsWith('projects/_/buckets/${module.config_files_bucket.storage_bucket.name}/objects/vid-intermediate-cleanup/')"
  }
}

resource "google_project_iam_custom_role" "vid_intermediate_cleanup_deleter" {
  count       = try(var.vid_intermediate_cleanup.mode == "delete", false) ? 1 : 0
  role_id     = "edpaVidIntermediateCleanupDeleter"
  title       = "EDPA VID Intermediate Cleanup Deleter"
  description = "Deletes derived VID intermediate objects after the cleanup ownership check."
  permissions = ["storage.objects.delete"]
}

resource "google_storage_bucket_iam_member" "vid_intermediate_cleanup_deleter" {
  count  = try(var.vid_intermediate_cleanup.mode == "delete", false) ? 1 : 0
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = google_project_iam_custom_role.vid_intermediate_cleanup_deleter[0].name
  member = "serviceAccount:${module.vid_labeling_monitor_cloud_function.cloud_function_service_account.email}"

  condition {
    title = "delete_vid_intermediate_objects"
    expression = join(" && ", [
      "(${join(" || ", [
        for prefix in [
          "upload/",
          "/upload/",
          "gs://${module.edp_aggregator_bucket.storage_bucket.name}/upload/",
        ] :
        "resource.name.startsWith('projects/_/buckets/${module.edp_aggregator_bucket.storage_bucket.name}/objects/${prefix}')"
      ])})",
      "(${join(" || ", [
        for kind in ["shard/", "merged/", "merged-complete/", "snapshot/subpoolOffset/", "dayOnly/subpoolOffset/"] :
        "resource.name.extract('/modelLine/{modelLine}/${kind}') != ''"
      ])})",
    ])
  }
}

# ---- VidLabelingHealingController (scheduled HTTP Cloud Function) ----
module "vid_labeling_healing_controller_cloud_function" {
  source             = "../http-cloud-function"
  deployment_enabled = var.tee_consumers_enabled

  depends_on = [
    module.secrets,
    google_storage_bucket_object.upload_vid_labeling_dispatcher_config_version,
    google_storage_bucket_object.upload_data_watcher_config,
  ]

  http_cloud_function_service_account_name = var.vid_labeling_healing_controller_service_account_name
  terraform_service_account                = var.terraform_service_account
  function_name                            = var.cloud_function_configs.vid_labeling_healing_controller.function_name
  entry_point                              = var.cloud_function_configs.vid_labeling_healing_controller.entry_point
  extra_env_vars                           = join(",", compact([var.cloud_function_configs.vid_labeling_healing_controller.extra_env_vars, "VID_LABELING_READER_RELEASE=${local.vid_labeling_reader_releases.vid_labeling_healing_controller}"]))
  secret_mappings                          = var.cloud_function_configs.vid_labeling_healing_controller.secret_mappings
  uber_jar_path                            = var.cloud_function_configs.vid_labeling_healing_controller.uber_jar_path
  secrets_to_access                        = [for key in local.vid_labeling_healing_controller_secrets_access : local.all_secrets[key].secret_id]
  timeout_seconds                          = 600
  max_instances                            = 1
  concurrency                              = 1
}

module "vid_labeling_healing_controller_cloud_scheduler" {
  source                    = "../cloud-scheduler"
  terraform_service_account = var.terraform_service_account
  scheduler_config          = var.vid_labeling_healing_controller_scheduler_config
  depends_on = [
    google_cloud_run_service_iam_member.vid_labeling_healing_controller_dispatcher_invoker,
    google_storage_bucket_iam_member.vid_labeling_healing_controller_config_viewer,
    google_storage_bucket_iam_member.vid_labeling_healing_controller_output_deleter,
    google_storage_bucket_iam_member.vid_labeling_healing_controller_storage_viewer,
    google_storage_bucket_iam_member.vid_labeling_healing_controller_done_writer,
  ]
}

resource "google_cloud_run_service_iam_member" "vid_labeling_healing_controller_dispatcher_invoker" {
  depends_on = [module.vid_labeling_dispatcher_cloud_function]
  service    = var.cloud_function_configs.vid_labeling_dispatcher.function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.vid_labeling_healing_controller_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "vid_labeling_healing_controller_storage_viewer" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_healing_controller_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "vid_labeling_healing_controller_done_writer" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${module.vid_labeling_healing_controller_cloud_function.cloud_function_service_account.email}"

  condition {
    title      = "write_recovery_done_markers"
    expression = "resource.name.endsWith('/done')"
  }
}

resource "google_project_iam_custom_role" "vid_labeling_healing_output_deleter" {
  role_id     = "edpaVidHealingOutputDeleter"
  title       = "EDPA VID Healing Output Deleter"
  description = "Deletes derived VID-labeled output selected by an approved healing plan."
  permissions = ["storage.objects.delete"]
}

resource "google_storage_bucket_iam_member" "vid_labeling_healing_controller_output_deleter" {
  bucket = module.edp_aggregator_bucket.storage_bucket.name
  role   = google_project_iam_custom_role.vid_labeling_healing_output_deleter.name
  member = "serviceAccount:${module.vid_labeling_healing_controller_cloud_function.cloud_function_service_account.email}"

  condition {
    title = "delete_vid_labeled_output"
    expression = join(" || ", [
      for prefix in var.vid_labeling_healing_labeled_output_object_prefixes :
      "resource.name.startsWith(\"projects/_/buckets/${module.edp_aggregator_bucket.storage_bucket.name}/objects/${prefix}\")"
    ])
  }
}

resource "google_storage_bucket_iam_member" "vid_labeling_healing_controller_config_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_healing_controller_cloud_function.cloud_function_service_account.email}"
}

resource "google_monitoring_metric_descriptor" "vid_labeling_healing" {
  for_each = toset([
    "approval_pending",
    "stalled",
    "manifest_mismatch",
    "out_of_retention",
    "needs_attention",
  ])

  type         = "workload.googleapis.com/edpa.vid_labeling.healing.${each.value}"
  metric_kind  = "CUMULATIVE"
  value_type   = "INT64"
  display_name = "edpa.vid_labeling.healing.${each.value}"
  description  = "VID-labeling healing controller ${replace(each.value, "_", " ")} events."
  labels { key = "instrumentation_source" }
  labels { key = "service_name" }
  labels { key = "instrumentation_version" }
  labels { key = "data_provider" }
}

resource "google_monitoring_alert_policy" "vid_labeling_healing" {
  for_each = toset([
    "approval_pending",
    "stalled",
    "manifest_mismatch",
    "out_of_retention",
    "needs_attention",
  ])

  depends_on            = [google_monitoring_metric_descriptor.vid_labeling_healing]
  display_name          = "EDPA VID-labeling healing ${replace(each.value, "_", " ")}"
  combiner              = "OR"
  notification_channels = var.operator_alert_notification_channels == null ? var.vid_labeling_healing_alert_notification_channels : var.operator_alert_notification_channels

  conditions {
    display_name = each.value
    condition_threshold {
      filter          = "metric.type=\"workload.googleapis.com/edpa.vid_labeling.healing.${each.value}\" AND resource.type=\"generic_task\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_DELTA"
      }
    }
  }

  alert_strategy {
    auto_close = "1800s"
  }

  documentation {
    content = {
      approval_pending  = "A VID-labeling correction plan is waiting for operator approval. Inspect it with list-correction-plans and get-correction-plan."
      stalled           = "A VID-labeling correction plan has not advanced within the configured stall timeout. Inspect the controller logs and plan state."
      manifest_mismatch = "The live raw-object manifest no longer matches the approved correction candidate. Inspect the replacement and move the plan from NEEDS_ATTENTION only after resolving the mismatch."
      out_of_retention  = "A correction candidate is older than the configured healing retention window. Inspect the plan and restore the required historical inputs before retrying."
      needs_attention   = "A VID-labeling correction plan requires operator intervention. Inspect the plan reason and controller logs before invoking retry-correction-plan."
    }[each.value]
  }
}

resource "google_storage_bucket_iam_member" "vid_labeling_monitor_storage_viewer" {
  depends_on = [module.vid_labeling_monitor_cloud_function]
  bucket     = module.edp_aggregator_bucket.storage_bucket.name
  role       = "roles/storage.objectViewer"
  member     = "serviceAccount:${module.vid_labeling_monitor_cloud_function.cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "vid_labeling_monitor_config_storage_viewer" {
  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${module.vid_labeling_monitor_cloud_function.cloud_function_service_account.email}"
}

module "event_group_sync_work_item_queue" {
  source = "../pubsub"

  depends_on = [google_service_account_iam_member.event_group_sync_work_item_token_creator]

  topic_name                 = var.event_group_sync_work_item_queue.topic_name
  subscription_name          = var.event_group_sync_work_item_queue.subscription_name
  ack_deadline_seconds       = var.event_group_sync_work_item_queue.ack_deadline_seconds
  max_delivery_attempts      = var.event_group_sync_work_item_queue.max_delivery_attempts
  minimum_backoff            = var.event_group_sync_work_item_queue.minimum_backoff
  maximum_backoff            = var.event_group_sync_work_item_queue.maximum_backoff
  enable_message_ordering    = true
  push_endpoint              = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.event_group_sync_function_name}"
  push_service_account_email = module.event_group_sync_cloud_function.cloud_function_service_account.email
  push_audience              = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.event_group_sync_function_name}"
}

resource "google_pubsub_topic_iam_member" "event_group_sync_work_item_publisher" {
  topic  = module.event_group_sync_work_item_queue.pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_topic_iam_member" "event_group_sync_work_item_dead_letter_publisher" {
  topic  = module.event_group_sync_work_item_queue.dead_letter_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "event_group_sync_work_item_dead_letter_subscriber" {
  subscription = module.event_group_sync_work_item_queue.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

resource "google_service_account_iam_member" "event_group_sync_work_item_token_creator" {
  service_account_id = module.event_group_sync_cloud_function.cloud_function_service_account.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${data.google_project.project.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_cloud_run_service_iam_member" "event_group_sync_work_item_invoker" {
  depends_on = [module.event_group_sync_cloud_function]
  service    = var.event_group_sync_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.event_group_sync_cloud_function.cloud_function_service_account.email}"
}

# TODO(world-federation-of-advertisers/cross-media-measurement#4912):
# Configure and verify operator notification routes for Halo-managed EDPA alerts.
module "vid_labeling_availability_monitoring" {
  source                = "../edp-aggregator-availability-monitoring"
  thresholds            = var.vid_labeling_availability_alert_thresholds
  notification_channels = var.operator_alert_notification_channels == null ? var.vid_labeling_healing_alert_notification_channels : var.operator_alert_notification_channels

  publication_status_storage_roots = var.data_availability_publication_status_storage_roots
  publication_status_writer_member = "serviceAccount:${module.data_availability_sync_cloud_function.cloud_function_service_account.email}"
}

# Meta's DataProviderImpressionQuery adapter, built and published by edp-components. Results
# Fulfiller calls it to compare its impression count with Meta's. The Meta credentials are created
# in Secret Manager outside Terraform, so they never pass through Terraform state.
locals {
  deploy_meta_impression_query = (
    var.meta_impression_query_uber_jar_path != null &&
    var.meta_impression_query_uber_jar_path != ""
  )
  meta_impression_query_function_name = "meta-impression-query"

  # To attribute an entity Meta hides to its ad account, the function looks up the entity's
  # EventGroup in the Kingdom as Meta's DataProvider over mutual TLS. Each secret mounted as a file
  # needs its own directory. Only resolved when the function is deployed, so an environment without
  # it needs no certificates for Meta's DataProvider.
  meta_impression_query_edp_certs = (
    local.deploy_meta_impression_query
    ? var.edps_certs[var.meta_impression_query_edp_display_name]
    : null
  )
  meta_impression_query_tls_cert_file        = "/secrets/tls-cert/tls.pem"
  meta_impression_query_tls_key_file         = "/secrets/tls-key/tls.key"
  meta_impression_query_cert_collection_file = "/secrets/ca/trusted_root_ca.pem"
}

module "meta_impression_query_cloud_function" {
  count  = local.deploy_meta_impression_query ? 1 : 0
  source = "../http-cloud-function"

  http_cloud_function_service_account_name = "meta-impression-query"
  terraform_service_account                = var.terraform_service_account
  function_name                            = local.meta_impression_query_function_name
  entry_point                              = "org.wfanet.measurement.edpcomponents.meta.MetaImpressionQueryFunction"
  extra_env_vars = join(",", [
    "DATA_PROVIDER_NAME=${var.meta_impression_query_data_provider_name}",
    "OTEL_METRICS_EXPORTER=google_cloud_monitoring",
    "OTEL_SERVICE_NAME=meta.impression_query",
    "KINGDOM_TARGET=${var.kingdom_public_api_target}",
    "TLS_CERT_FILE=${local.meta_impression_query_tls_cert_file}",
    "TLS_KEY_FILE=${local.meta_impression_query_tls_key_file}",
    "CERT_COLLECTION_FILE=${local.meta_impression_query_cert_collection_file}",
    "ENTITY_METADATA_AD_ACCOUNT_ID_KEY=${var.meta_impression_query_ad_account_id_metadata_key}",
  ])
  secret_mappings = join(",", [
    "META_ACCESS_TOKEN=meta-access-token:latest",
    "META_APP_SECRET=meta-app-secret:latest",
    "${local.meta_impression_query_tls_cert_file}=${local.meta_impression_query_edp_certs.tls_pem.secret_id}:latest",
    "${local.meta_impression_query_tls_key_file}=${local.meta_impression_query_edp_certs.tls_key.secret_id}:latest",
    "${local.meta_impression_query_cert_collection_file}=${var.trusted_root_ca_collection.secret_id}:latest",
  ])
  uber_jar_path = var.meta_impression_query_uber_jar_path
  secrets_to_access = [
    "meta-access-token",
    "meta-app-secret",
    local.meta_impression_query_edp_certs.tls_pem.secret_id,
    local.meta_impression_query_edp_certs.tls_key.secret_id,
    var.trusted_root_ca_collection.secret_id,
  ]

  # Below Results Fulfiller's 30-second deadline, so the function stops spending Meta quota once
  # the caller has stopped waiting.
  timeout_seconds = 25
}

resource "google_cloud_run_service_iam_member" "meta_impression_query_invoker" {
  count      = local.deploy_meta_impression_query ? 1 : 0
  depends_on = [module.meta_impression_query_cloud_function]
  service    = local.meta_impression_query_function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.result_fulfiller_tee_app.mig_service_account.email}"
}

resource "google_project_iam_member" "meta_impression_query_metric_writer" {
  count   = local.deploy_meta_impression_query ? 1 : 0
  project = data.google_project.project.id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${module.meta_impression_query_cloud_function[0].cloud_function_service_account.email}"
}

# One dashboard for every EDP component function. The metric names and labels come from
# edp-components' EdpComponentMetrics; change both together.
resource "google_monitoring_dashboard" "edp_component_functions" {
  count          = local.deploy_meta_impression_query ? 1 : 0
  dashboard_json = file("${path.module}/edp_component_functions_dashboard.json")
}

# Lets Update CMMS mint an ID token as the Results Fulfiller, so the post-deploy test calls the
# function with the same identity, and therefore the same invoker binding, as production.
resource "google_service_account_iam_member" "terraform_can_mint_results_fulfiller_tokens" {
  count              = local.deploy_meta_impression_query ? 1 : 0
  service_account_id = module.result_fulfiller_tee_app.mig_service_account.name
  role               = "roles/iam.serviceAccountOpenIdTokenCreator"
  member             = "serviceAccount:${var.terraform_service_account}"
}

locals {
  vid_dispatch_queues   = var.vid_labeling_dispatch_work_item_queue == null ? {} : { dispatch = var.vid_labeling_dispatch_work_item_queue }
  vid_dispatch_endpoint = "https://${data.google_client_config.default.region}-${local.google_project_id}.cloudfunctions.net/${var.cloud_function_configs.vid_labeling_dispatcher.function_name}"
}

module "vid_labeling_dispatch_work_item_queue" {
  source                     = "../pubsub"
  for_each                   = local.vid_dispatch_queues
  depends_on                 = [google_service_account_iam_member.vid_dispatch_token_creator, google_cloud_run_service_iam_member.vid_dispatch_work_item_invoker]
  topic_name                 = each.value.topic_name
  subscription_name          = each.value.subscription_name
  ack_deadline_seconds       = each.value.ack_deadline_seconds
  max_delivery_attempts      = each.value.max_delivery_attempts
  minimum_backoff            = each.value.minimum_backoff
  maximum_backoff            = each.value.maximum_backoff
  push_endpoint              = local.vid_dispatch_endpoint
  push_audience              = local.vid_dispatch_endpoint
  push_service_account_email = module.vid_labeling_dispatcher_cloud_function.cloud_function_service_account.email
}

resource "google_service_account_iam_member" "vid_dispatch_token_creator" {
  for_each           = local.vid_dispatch_queues
  service_account_id = module.vid_labeling_dispatcher_cloud_function.cloud_function_service_account.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${data.google_project.project.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_cloud_run_service_iam_member" "vid_dispatch_work_item_invoker" {
  for_each   = local.vid_dispatch_queues
  depends_on = [module.vid_labeling_dispatcher_cloud_function]
  service    = var.cloud_function_configs.vid_labeling_dispatcher.function_name
  role       = "roles/run.invoker"
  member     = "serviceAccount:${module.vid_labeling_dispatcher_cloud_function.cloud_function_service_account.email}"
}

resource "google_pubsub_topic_iam_member" "vid_dispatch_publisher" {
  for_each = module.vid_labeling_dispatch_work_item_queue
  topic    = each.value.pubsub_topic.id
  role     = "roles/pubsub.publisher"
  member   = var.pubsub_iam_service_account_member
}

resource "google_pubsub_topic_iam_member" "vid_dispatch_dlq_publisher" {
  for_each = module.vid_labeling_dispatch_work_item_queue
  topic    = each.value.dead_letter_topic.id
  role     = "roles/pubsub.publisher"
  member   = var.pubsub_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "vid_dispatch_dlq_subscriber" {
  for_each     = module.vid_labeling_dispatch_work_item_queue
  subscription = each.value.dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

# TODO(world-federation-of-advertisers/cross-media-measurement#4912):
# Configure approved notification channels and verify receipt.
module "vid_labeling_dispatch_monitoring" {
  source                      = "../edp-aggregator-dispatch-monitoring"
  for_each                    = module.vid_labeling_dispatch_work_item_queue
  project_id                  = local.google_project_id
  dead_letter_subscription_id = each.value.dead_letter_subscription.name
  notification_channels       = var.operator_alert_notification_channels == null ? var.vid_labeling_healing_alert_notification_channels : var.operator_alert_notification_channels
}
