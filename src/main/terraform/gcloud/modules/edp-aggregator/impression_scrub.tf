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

variable "impression_deletion_fixture" {
  description = "Enable the isolated synthetic impression deletion fixture."
  type = object({
    metadata_target           = string
    secure_computation_target = string
    scale_test                = optional(bool, false)
  })
  default = null
}

locals {
  impression_scrub_fixture_enabled  = var.impression_deletion_fixture == null ? {} : { fixture = var.impression_deletion_fixture }
  impression_scrub_fixture_provider = "edpa-scrub-cloud-fixture"
  impression_scrub_fixture_bucket   = "${data.google_project.project.project_id}-edpa-scrub-fixture"
  impression_scrub_image            = "ghcr.io/world-federation-of-advertisers/edp-aggregator/impression_scrub"
}

module "impression_scrub_queue" {
  for_each = local.impression_scrub_fixture_enabled
  source   = "../pubsub"

  topic_name                 = "impression-deletion-queue"
  subscription_name          = "impression-deletion-subscription"
  subscription_never_expires = true
  ack_deadline_seconds       = 600
  max_delivery_attempts      = 5
  minimum_backoff            = "10s"
  maximum_backoff            = "600s"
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

  name     = "edpa-impression-deletion-fixture"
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

resource "google_storage_bucket_object" "impression_scrub_fixture_vid_labeling_config" {
  for_each = local.impression_scrub_fixture_enabled

  name         = "impression-scrub-fixture-vid-labeling.textproto"
  bucket       = module.config_files_bucket.storage_bucket.name
  content_type = "text/plain"
  content      = <<-EOT
    configs {
      data_provider: "dataProviders/${local.impression_scrub_fixture_provider}"
      model_line_configs {
        key: "modelProviders/scrub-fixture/modelSuites/scrub-fixture/modelLines/scrub-target"
        value {
          labeler_input_field_mapping {
            field_path: "event_id.id"
            scalar { column: "event_id" }
          }
          labeler_input_field_mapping {
            field_path: "profile_info.phone_user_info.user_id"
            scalar { column: "rank_user_id" }
          }
          labeler_input_field_mapping {
            field_path: "profile_info.proprietary_id_space_1_user_info.user_id_fingerprint"
            scalar { column: "reference_bucket" }
          }
        }
      }
      model_line_configs {
        key: "modelProviders/scrub-fixture/modelSuites/scrub-fixture/modelLines/scrub-other"
        value {
          labeler_input_field_mapping {
            field_path: "event_id.id"
            scalar { column: "event_id" }
          }
          labeler_input_field_mapping {
            field_path: "profile_info.phone_user_info.user_id"
            scalar { column: "rank_user_id" }
          }
          labeler_input_field_mapping {
            field_path: "profile_info.proprietary_id_space_1_user_info.user_id_fingerprint"
            scalar { column: "reference_bucket" }
          }
        }
      }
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
    vid-labeling-config=gs://${google_storage_bucket_object.impression_scrub_fixture_vid_labeling_config[each.key].bucket}/${google_storage_bucket_object.impression_scrub_fixture_vid_labeling_config[each.key].name}
    input-prefix=gs://${local.impression_scrub_fixture_bucket}/requests
    max-files-per-batch=${each.value.scale_test ? 50 : 1}
    max-files-in-parallel=${each.value.scale_test ? 20 : 10}
    ${each.value.scale_test ? "max-finalization-files-in-parallel=8" : ""}
    ${local.impression_scrub_fixture_provider}.private-stage=gs://${local.impression_scrub_fixture_bucket}/private-stage
    ${local.impression_scrub_fixture_provider}.raw-prefix=gs://${local.impression_scrub_fixture_bucket}/raw
    ${local.impression_scrub_fixture_provider}.event-id-columns=event_id
    ${local.impression_scrub_fixture_provider}.rank-prefix=gs://${local.impression_scrub_fixture_bucket}/ranks
    ${local.impression_scrub_fixture_provider}.synthetic-fixture-kms-key=gcp-kms://${google_kms_crypto_key.impression_scrub_fixture[each.key].id}
  EOT
}

module "impression_scrub_tee" {
  for_each = local.impression_scrub_fixture_enabled
  source   = "../mig"

  depends_on = [module.secrets, google_storage_bucket_object.impression_scrub_config]

  enabled                       = var.tee_consumers_enabled
  work_item_consumption_enabled = var.tee_consumers_enabled
  instance_template_name        = "impression-scrub-template"
  base_instance_name            = local.impression_scrub_worker_base_name
  managed_instance_group_name   = "impression-scrub-mig"
  subscription_id               = module.impression_scrub_queue[each.key].pubsub_subscription.name
  mig_service_account_name      = "impression-scrub-sa"
  single_instance_assignment    = 1
  min_replicas                  = 0
  max_replicas                  = each.value.scale_test ? 10 : 1
  autoscaler_mode               = each.value.scale_test ? "ONLY_SCALE_OUT" : "ON"
  machine_type                  = each.value.scale_test ? "n2d-highmem-8" : "n2d-standard-4"
  java_tool_options             = "-Xmx${each.value.scale_test ? "44G" : "8G"} -Djdk.util.jar.enableMultiRelease=false"
  docker_image                  = "${local.impression_scrub_image}:${var.impression_scrub_image_tag}"
  tee_signed_image_repo         = local.impression_scrub_image
  mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
  terraform_service_account     = var.terraform_service_account
  disk_image_family             = var.results_fulfiller_disk_image_family
  subnetwork_name               = google_compute_subnetwork.private_subnetwork.name
  extra_metadata = merge(local.otel_metadata, each.value.scale_test ? {
    enable-guest-attributes = "TRUE"
  } : {})
  secrets_to_access = [
    for id in [
      "edpa-tee-app-tls-pem", "edpa-tee-app-tls-key", "securecomputation-root-ca", "edpaggregator-root-ca",
    ] : { secret_id = id, version = "latest" }
  ]
  tee_cmd = concat([
    "--edpa-tls-cert-secret-id", "edpa-tee-app-tls-pem",
    "--edpa-tls-cert-file-path", "/tmp/edpa_certs/tee.pem",
    "--edpa-tls-key-secret-id", "edpa-tee-app-tls-key",
    "--edpa-tls-key-file-path", "/tmp/edpa_certs/tee.key",
    "--secure-computation-cert-collection-secret-id", "securecomputation-root-ca",
    "--secure-computation-cert-collection-file-path", "/tmp/edpa_certs/secure-computation.pem",
    "--metadata-storage-cert-collection-secret-id", "edpaggregator-root-ca",
    "--metadata-storage-cert-collection-file-path", "/tmp/edpa_certs/edpa-root.pem",
    "--secure-computation-public-api-target", each.value.secure_computation_target,
    "--metadata-storage-public-api-target", each.value.metadata_target,
    "--subscription-id", module.impression_scrub_queue[each.key].pubsub_subscription.name,
    "--google-project-id", data.google_project.project.project_id,
    "--scrub-storage-config", "gs://${google_storage_bucket_object.impression_scrub_config[each.key].bucket}/${google_storage_bucket_object.impression_scrub_config[each.key].name}",
    ], each.value.scale_test ? ["--coordinated-scale-in"] : []
  )
}

variable "impression_scrub_image_tag" {
  description = "Signed image tag for the impression deletion worker."
  type        = string
  default     = null
}

resource "google_storage_bucket_iam_member" "impression_scrub_fixture_access" {
  for_each = local.impression_scrub_fixture_enabled

  bucket = google_storage_bucket.impression_scrub_fixture[each.key].name
  role   = "roles/storage.objectUser"
  member = module.impression_scrub_tee[each.key].mig_service_account.member

  condition {
    title = "Use only the impression scrub fixture paths"
    # Cloud Storage authorizes object listing on the bucket, not on a prefix.
    expression = join(" || ", concat(
      ["resource.name == 'projects/_/buckets/${local.impression_scrub_fixture_bucket}'"],
      [for prefix in ["requests", "private-stage", "raw", "ranks", "archive"] :
        "resource.name.startsWith('projects/_/buckets/${local.impression_scrub_fixture_bucket}/objects/${prefix}/')"
      ],
    ))
  }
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
    expression = "resource.name in ${jsonencode([
      "projects/_/buckets/${google_storage_bucket_object.impression_scrub_config[each.key].bucket}/objects/${google_storage_bucket_object.impression_scrub_config[each.key].name}",
      "projects/_/buckets/${google_storage_bucket_object.impression_scrub_fixture_vid_labeling_config[each.key].bucket}/objects/${google_storage_bucket_object.impression_scrub_fixture_vid_labeling_config[each.key].name}",
    ])}"
  }
}

resource "google_kms_crypto_key_iam_member" "impression_scrub_fixture_access" {
  for_each = local.impression_scrub_fixture_enabled

  crypto_key_id = google_kms_crypto_key.impression_scrub_fixture[each.key].id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = module.impression_scrub_tee[each.key].mig_service_account.member
}

# The dev acceptance job runs as the Terraform service account. It encrypts the
# synthetic inputs and decrypts the rewritten files using this fixture key.
resource "google_kms_crypto_key_iam_member" "impression_scrub_fixture_test_access" {
  for_each = local.impression_scrub_fixture_enabled

  crypto_key_id = google_kms_crypto_key.impression_scrub_fixture[each.key].id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${var.terraform_service_account}"
}
