# Copyright 2026 The Cross-Media Measurement Authors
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

variable "impression_scrub_dev_fixture" {
  description = "Enable the isolated synthetic scrub WorkItem lane in dev."
  type        = object({ metadata_target = string, secure_computation_target = string })
  default     = null
}

locals {
  impression_scrub_fixture_enabled    = var.impression_scrub_dev_fixture == null ? toset([]) : toset(["fixture"])
  impression_scrub_fixture_provider   = "edpa-scrub-cloud-fixture"
  impression_scrub_fixture_model_line = "modelProviders/scrub-fixture/modelSuites/scrub-fixture/modelLines/scrub-target"
  impression_scrub_fixture_bucket     = "${data.google_project.project.project_id}-edpa-scrub-fixture"
  impression_scrub_image              = "ghcr.io/world-federation-of-advertisers/edp-aggregator/impression_scrub"
}

module "impression_scrub_queue" {
  for_each = local.impression_scrub_fixture_enabled
  source   = "../pubsub"

  topic_name            = "impression-scrub-queue"
  subscription_name     = "impression-scrub-subscription"
  ack_deadline_seconds  = 600
  max_delivery_attempts = 5
  minimum_backoff       = "10s"
  maximum_backoff       = "600s"
}

resource "google_pubsub_topic_iam_member" "impression_scrub_publisher" {
  for_each = local.impression_scrub_fixture_enabled

  topic  = module.impression_scrub_queue[each.key].pubsub_topic.id
  role   = "roles/pubsub.publisher"
  member = var.pubsub_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "impression_scrub_dlq_subscriber" {
  for_each = local.impression_scrub_fixture_enabled

  subscription = module.impression_scrub_queue[each.key].dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = var.pubsub_iam_service_account_member
}

resource "google_storage_bucket" "impression_scrub_fixture" {
  for_each = local.impression_scrub_fixture_enabled

  name                        = local.impression_scrub_fixture_bucket
  location                    = var.edp_aggregator_buckets_location
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  labels                      = { edpa-scrub-fixture = "true" }

  versioning {
    enabled = true
  }

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  # Requests are only needed through retries. Leave impression and publication generations alone.
  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      age            = 14
      matches_prefix = ["requests/"]
    }
  }
}

resource "google_kms_key_ring" "impression_scrub_fixture" {
  for_each = local.impression_scrub_fixture_enabled

  name     = "edpa-scrub-fixture"
  location = "global"
}

resource "google_kms_crypto_key" "impression_scrub_fixture" {
  for_each = local.impression_scrub_fixture_enabled

  name            = "impressions"
  key_ring        = google_kms_key_ring.impression_scrub_fixture[each.key].id
  rotation_period = "7776000s"

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_storage_bucket_object" "impression_scrub_population_spec" {
  for_each = local.impression_scrub_fixture_enabled

  name         = "impression-scrub-fixture-population.textproto"
  bucket       = module.config_files_bucket.storage_bucket.name
  content_type = "text/plain"
  content      = <<-EOT
    subpopulations {
      vid_ranges { start_vid: 1 end_vid_inclusive: 4611686018427387904 }
    }
    subpopulations {
      vid_ranges { start_vid: 4611686018427387905 end_vid_inclusive: 9223372036854775807 }
    }
  EOT
}

resource "google_storage_bucket_object" "impression_scrub_config" {
  for_each = local.impression_scrub_fixture_enabled

  name         = "impression-scrub-fixture.properties"
  bucket       = module.config_files_bucket.storage_bucket.name
  content_type = "text/plain"
  content      = <<-EOT
    providers=${local.impression_scrub_fixture_provider}
    input-prefix=gs://${local.impression_scrub_fixture_bucket}/requests
    verified-no-soft-delete-buckets=${local.impression_scrub_fixture_bucket}
    ${local.impression_scrub_fixture_provider}.private-stage=gs://${local.impression_scrub_fixture_bucket}/private-stage
    ${local.impression_scrub_fixture_provider}.raw-prefix=gs://${local.impression_scrub_fixture_bucket}/raw
    ${local.impression_scrub_fixture_provider}.event-id-columns=event_id
    ${local.impression_scrub_fixture_provider}.labeled-prefix=gs://${local.impression_scrub_fixture_bucket}/labeled
    ${local.impression_scrub_fixture_provider}.model-lines=${local.impression_scrub_fixture_model_line}
    ${local.impression_scrub_fixture_provider}.${local.impression_scrub_fixture_model_line}.population-spec=gs://${google_storage_bucket_object.impression_scrub_population_spec[each.key].bucket}/${google_storage_bucket_object.impression_scrub_population_spec[each.key].name}
    synthetic-fixture-kms-key=gcp-kms://${google_kms_crypto_key.impression_scrub_fixture[each.key].id}
  EOT
}

module "impression_scrub_tee" {
  for_each = local.impression_scrub_fixture_enabled
  source   = "../mig"

  depends_on = [module.secrets, google_storage_bucket_object.impression_scrub_config]

  enabled                       = var.tee_consumers_enabled
  work_item_consumption_enabled = var.tee_consumers_enabled
  instance_template_name        = "impression-scrub-template"
  base_instance_name            = "impression-scrub"
  managed_instance_group_name   = "impression-scrub-mig"
  subscription_id               = module.impression_scrub_queue[each.key].pubsub_subscription.name
  mig_service_account_name      = "impression-scrub-sa"
  single_instance_assignment    = 1
  min_replicas                  = 0
  max_replicas                  = 1
  machine_type                  = "n2d-standard-4"
  java_tool_options             = "-Xmx8G -Djdk.util.jar.enableMultiRelease=false"
  docker_image                  = "${local.impression_scrub_image}:${var.impression_scrub_image_tag}"
  tee_signed_image_repo         = local.impression_scrub_image
  mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
  terraform_service_account     = var.terraform_service_account
  disk_image_family             = var.results_fulfiller_disk_image_family
  subnetwork_name               = google_compute_subnetwork.private_subnetwork.name
  extra_metadata                = local.otel_metadata
  secrets_to_access = [
    for id in [
      "edpa-tee-app-tls-pem", "edpa-tee-app-tls-key", "securecomputation-root-ca", "edpaggregator-root-ca",
      "edpa-scrub-metadata-tls-pem", "edpa-scrub-metadata-tls-key",
    ] : { secret_id = id, version = "latest" }
  ]
  tee_cmd = [
    "--edpa-tls-cert-secret-id", "edpa-tee-app-tls-pem",
    "--edpa-tls-cert-file-path", "/tmp/edpa_certs/tee.pem",
    "--edpa-tls-key-secret-id", "edpa-tee-app-tls-key",
    "--edpa-tls-key-file-path", "/tmp/edpa_certs/tee.key",
    "--secure-computation-cert-collection-secret-id", "securecomputation-root-ca",
    "--secure-computation-cert-collection-file-path", "/tmp/edpa_certs/secure-computation.pem",
    "--metadata-storage-cert-collection-secret-id", "edpaggregator-root-ca",
    "--metadata-storage-cert-collection-file-path", "/tmp/edpa_certs/edpa-root.pem",
    "--scrub-metadata-client-cert-secret-id", "edpa-scrub-metadata-tls-pem",
    "--scrub-metadata-client-key-secret-id", "edpa-scrub-metadata-tls-key",
    "--secure-computation-public-api-target", var.impression_scrub_dev_fixture.secure_computation_target,
    "--metadata-storage-public-api-target", var.impression_scrub_dev_fixture.metadata_target,
    "--metadata-storage-internal-api-target", var.impression_scrub_dev_fixture.metadata_target,
    "--subscription-id", module.impression_scrub_queue[each.key].pubsub_subscription.name,
    "--google-project-id", data.google_project.project.project_id,
    "--scrub-storage-config", "gs://${google_storage_bucket_object.impression_scrub_config[each.key].bucket}/${google_storage_bucket_object.impression_scrub_config[each.key].name}",
  ]
}

variable "impression_scrub_image_tag" {
  description = "Signed image tag for the dev scrub TEE."
  type        = string
  default     = null
}

resource "google_storage_bucket_iam_member" "impression_scrub_fixture_access" {
  for_each = local.impression_scrub_fixture_enabled

  bucket = google_storage_bucket.impression_scrub_fixture[each.key].name
  role   = "roles/storage.objectUser"
  member = module.impression_scrub_tee[each.key].mig_service_account.member
}

resource "google_storage_bucket_iam_member" "impression_scrub_fixture_metadata" {
  for_each = local.impression_scrub_fixture_enabled

  bucket = google_storage_bucket.impression_scrub_fixture[each.key].name
  role   = "roles/storage.bucketViewer"
  member = module.impression_scrub_tee[each.key].mig_service_account.member
}

resource "google_storage_bucket_iam_member" "impression_scrub_config_access" {
  for_each = local.impression_scrub_fixture_enabled

  bucket = module.config_files_bucket.storage_bucket.name
  role   = "roles/storage.objectViewer"
  member = module.impression_scrub_tee[each.key].mig_service_account.member

  condition {
    title = "Read the scrub fixture configuration only"
    expression = join(" || ", [
      for object in [
        google_storage_bucket_object.impression_scrub_config[each.key],
        google_storage_bucket_object.impression_scrub_population_spec[each.key],
      ] : "resource.name == 'projects/_/buckets/${object.bucket}/objects/${object.name}'"
    ])
  }
}

resource "google_kms_crypto_key_iam_member" "impression_scrub_fixture_access" {
  for_each = local.impression_scrub_fixture_enabled

  crypto_key_id = google_kms_crypto_key.impression_scrub_fixture[each.key].id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = module.impression_scrub_tee[each.key].mig_service_account.member
}

# A KMS administrator can manage keys but cannot encrypt or decrypt fixture payloads.
resource "google_kms_crypto_key_iam_member" "impression_scrub_fixture_test_access" {
  for_each = local.impression_scrub_fixture_enabled

  crypto_key_id = google_kms_crypto_key.impression_scrub_fixture[each.key].id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${var.terraform_service_account}"
}
