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
data "google_client_config" "default" {}

resource "google_service_account" "http_cloud_function_service_account" {
  account_id   = var.http_cloud_function_service_account_name
  display_name = "Service account for Cloud Function"
}

resource "google_service_account_iam_member" "allow_terraform_to_use_cloud_function_service_account" {
  service_account_id = google_service_account.http_cloud_function_service_account.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.terraform_service_account}"
}

resource "google_secret_manager_secret_iam_member" "secret_accessor" {
  for_each  = toset(var.secrets_to_access)
  secret_id = each.value
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.http_cloud_function_service_account.email}"
}

resource "google_storage_bucket_iam_member" "config_storage_viewer" {
  count  = var.config_bucket == null ? 0 : 1
  bucket = var.config_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.http_cloud_function_service_account.email}"
}

resource "terraform_data" "deploy_http_cloud_function" {

  depends_on = [
    google_service_account.http_cloud_function_service_account,
    google_service_account_iam_member.allow_terraform_to_use_cloud_function_service_account,
    google_secret_manager_secret_iam_member.secret_accessor,
    google_storage_bucket_iam_member.config_storage_viewer,
  ]

  triggers_replace = [
    var.deployment_enabled,
    var.uber_jar_path,
    var.extra_env_vars,
    var.secret_mappings,
    var.config_path != null ? filesha256(var.config_path) : "",
    var.timeout_seconds,
    var.max_instances,
    var.concurrency,
    var.memory,
  ]

  provisioner "local-exec" {
    interpreter = ["/bin/bash", "-c"]
    environment = {
      DEPLOYMENT_ENABLED  = tostring(var.deployment_enabled)
      FUNCTION_NAME       = var.function_name
      ENTRY_POINT         = var.entry_point
      CLOUD_REGION        = data.google_client_config.default.region
      RUN_SERVICE_ACCOUNT = google_service_account.http_cloud_function_service_account.email
      EXTRA_ENV_VARS      = var.extra_env_vars
      SECRET_MAPPINGS     = var.secret_mappings
      UBER_JAR_DIRECTORY  = dirname(var.uber_jar_path)
      FUNCTION_MEMORY     = var.memory
      TIMEOUT_SECONDS     = var.timeout_seconds == null ? "" : tostring(var.timeout_seconds)
      MAX_INSTANCES       = var.max_instances == null ? "" : tostring(var.max_instances)
      CONCURRENCY         = var.concurrency == null ? "" : tostring(var.concurrency)
    }
    command = <<-EOT
      #!/bin/bash
      set -euo pipefail
      if [[ "$DEPLOYMENT_ENABLED" != "true" ]]; then
        exit 0
      fi

      args=(
        "functions" "deploy" "$FUNCTION_NAME"
        "--gen2"
        "--runtime=java17"
        "--entry-point=$ENTRY_POINT"
        # Size memory per workload. The requisition-fetcher buffers report requisitions;
        # raise MAX_TOTAL_BUFFERED_BYTES consistently with any memory increase.
        "--memory=$FUNCTION_MEMORY"
        "--region=$CLOUD_REGION"
        "--run-service-account=$RUN_SERVICE_ACCOUNT"
        "--source=$UBER_JAR_DIRECTORY"
        "--trigger-http"
        "--no-allow-unauthenticated"
      )

      if [[ -n "$EXTRA_ENV_VARS" ]]; then
        args+=("--set-env-vars=$EXTRA_ENV_VARS")
      fi

      if [[ -n "$SECRET_MAPPINGS" ]]; then
        args+=("--set-secrets=$SECRET_MAPPINGS")
      fi

      if [[ -n "$TIMEOUT_SECONDS" ]]; then
        args+=("--timeout=$TIMEOUT_SECONDS")
      fi

      if [[ -n "$MAX_INSTANCES" ]]; then
        args+=("--max-instances=$MAX_INSTANCES")
      fi

      if [[ -n "$CONCURRENCY" ]]; then
        args+=("--concurrency=$CONCURRENCY")
      fi

      bash "${path.module}/deploy_with_retry.sh" "$${args[@]}"
    EOT
  }
}

# Stop tracking the old lifecycle marker without deleting the deployed function.
removed {
  from = terraform_data.cloud_function_lifecycle

  lifecycle {
    destroy = false
  }
}
