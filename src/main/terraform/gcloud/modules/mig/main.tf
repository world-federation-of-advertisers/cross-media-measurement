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

data "google_project" "project" {}

locals {

  metadata_map = merge(
    {
      "tee-signed-image-repos" = var.tee_signed_image_repo
      "tee-image-reference"    = var.docker_image
      "tee-cmd"                = jsonencode(var.tee_cmd)

      "google-logging-enabled"     = "true"
      "google-monitoring-enabled"  = "true"
      "tee-container-log-redirect" = "true"
    },
    var.work_item_consumption_enabled == null ? {} : {
      "tee-env-WORK_ITEM_CONSUMPTION_ENABLED" = tostring(var.work_item_consumption_enabled)
    },
    var.config_storage_bucket == null ? {} : {
      "tee-env-EDPA_CONFIG_STORAGE_BUCKET" = "gs://${var.config_storage_bucket}"
    },
    var.java_tool_options == null ? {} : {
      "tee-env-JAVA_TOOL_OPTIONS" = var.java_tool_options
    },
    var.max_attempt_runtime_seconds == null ? {} : {
      "tee-env-WORK_ITEM_ATTEMPT_MAX_RUNTIME_SECONDS" = tostring(var.max_attempt_runtime_seconds)
    },
    var.stack_dump_interval_seconds == null ? {} : {
      "tee-env-TEE_STACK_DUMP_INTERVAL_SECONDS" = tostring(var.stack_dump_interval_seconds)
    },
    var.extra_metadata,
  )
}

resource "google_service_account" "mig_service_account" {
  account_id   = var.mig_service_account_name
  description  = "Service account for Managed Instance Group"
  display_name = "MIG Service Account"
}

resource "google_service_account_iam_member" "allow_terraform_to_use_mig_sa" {
  service_account_id = google_service_account.mig_service_account.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.terraform_service_account}"
}

resource "google_pubsub_subscription_iam_member" "mig_subscriber" {
  count = var.subscription_id != null ? 1 : 0

  subscription = var.subscription_id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.mig_service_account.email}"
}

resource "google_secret_manager_secret_iam_member" "mig_sa_secret_accessor" {
  for_each = { for s in var.secrets_to_access : s.secret_id => s }

  secret_id = each.value.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.mig_service_account.email}"
}

resource "google_project_iam_member" "mig_sa_user" {
  project = data.google_project.project.id
  role    = "roles/iam.serviceAccountUser"
  member  = "serviceAccount:${google_service_account.mig_service_account.email}"
}

resource "google_project_iam_member" "confidential_workload_user" {
  project = data.google_project.project.id
  role    = "roles/confidentialcomputing.workloadUser"
  member  = "serviceAccount:${google_service_account.mig_service_account.email}"
}

resource "google_project_iam_member" "mig_log_writer" {
  project = data.google_project.project.id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.mig_service_account.email}"
}

resource "google_project_iam_member" "mig_metric_writer" {
  project = data.google_project.project.id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.mig_service_account.email}"
}

resource "google_project_iam_member" "mig_trace_agent" {
  project = data.google_project.project.id
  role    = "roles/cloudtrace.agent"
  member  = "serviceAccount:${google_service_account.mig_service_account.email}"
}

data "google_compute_image" "confidential_space" {
  family  = var.disk_image_family
  project = "confidential-space-images"
}

resource "google_compute_instance_template" "confidential_vm_template" {
  machine_type = var.machine_type

  confidential_instance_config {
    enable_confidential_compute = true
    confidential_instance_type  = "SEV"
  }

  scheduling {
    on_host_maintenance = "TERMINATE"
  }

  name_prefix = "${var.instance_template_name}-"
  lifecycle {
    create_before_destroy = true
  }

  disk {
    boot         = true
    source_image = data.google_compute_image.confidential_space.self_link
    disk_type    = var.disk_type
    # provisioned_iops/throughput are only valid for hyperdisk-* disk types; other
    # types (e.g. pd-balanced, required by machine families without hyperdisk support
    # such as N2D) reject them, so they must be omitted (null) unless using hyperdisk.
    provisioned_iops       = var.disk_type == "hyperdisk-balanced" ? 5000 : null
    provisioned_throughput = var.disk_type == "hyperdisk-balanced" ? 1250 : null
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  network_interface {
    subnetwork = var.subnetwork_name
  }

  metadata = local.metadata_map

  service_account {
    email = google_service_account.mig_service_account.email
    scopes = [
      "https://www.googleapis.com/auth/cloud-platform",
      "https://www.googleapis.com/auth/pubsub"
    ]
  }
}

resource "google_compute_region_instance_group_manager" "mig" {
  name               = var.managed_instance_group_name
  base_instance_name = var.base_instance_name
  target_size        = var.enabled ? null : 0
  version {
    instance_template = google_compute_instance_template.confidential_vm_template.id
  }
  distribution_policy_zones = var.mig_distribution_policy_zones
  # ANY picks whichever listed zone has capacity (or an unused reservation) at
  # insert time, instead of trying to keep VM counts even across zones. Matches
  # the availability-first intent of widening distribution_policy_zones.
  distribution_policy_target_shape = "ANY"
  # Keep create-before-destroy on the template. Setting it on the manager
  # propagates it through reader readiness dependencies and can create an apply cycle.
  lifecycle {
    precondition {
      condition = alltrue([
        for revision in var.required_reader_revisions : revision != null && revision != ""
      ])
      error_message = "All required reader services must have ready revisions before updating the instance group."
    }
  }
  update_policy {
    type           = "PROACTIVE"
    minimal_action = "REPLACE"
    # PROACTIVE rolling updates on a regional MIG require max_surge >= zone count so the
    # replacement pool can honor distribution_policy_zones during the roll. Trade-off vs
    # a fixed max_surge=1: rolls now briefly run up to zone-count extra instances instead
    # of one (extra surge cost and a transient per-zone capacity claim during the roll).
    max_surge_fixed       = length(var.mig_distribution_policy_zones)
    max_unavailable_fixed = 0
  }
}

resource "google_compute_region_autoscaler" "mig_autoscaler" {
  count = var.enabled ? 1 : 0

  name   = "autoscaler-for-${google_compute_region_instance_group_manager.mig.name}"
  target = google_compute_region_instance_group_manager.mig.id

  autoscaling_policy {
    max_replicas = var.max_replicas
    min_replicas = var.min_replicas

    dynamic "metric" {
      for_each = var.single_instance_assignment != null ? [1] : []
      content {
        name                       = "pubsub.googleapis.com/subscription/num_undelivered_messages"
        filter                     = "resource.type = pubsub_subscription AND resource.labels.subscription_id = \"${var.subscription_id}\""
        single_instance_assignment = var.single_instance_assignment
      }
    }
  }
}
