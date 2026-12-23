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

locals {
  dashboard_compliance_import = (
    local.dashboard_compliance_native && var.import_dashboard_compliance_function
  )
  dashboard_compliance_archive = (
    local.dashboard_compliance_native && !var.import_dashboard_compliance_function
  )
}

data "google_cloudfunctions2_function" "dashboard_compliance_existing" {
  count    = local.dashboard_compliance_import ? 1 : 0
  name     = local.dashboard_compliance_function_name
  project  = data.google_client_config.default.project
  location = data.google_client_config.default.region
}

data "archive_file" "dashboard_compliance" {
  count            = local.dashboard_compliance_archive ? 1 : 0
  type             = "zip"
  source_file      = var.dashboard_compliance_uber_jar_path
  output_path      = "${path.root}/.terraform/dashboard-compliance-source.zip"
  output_file_mode = "0644"
}

resource "google_storage_bucket_object" "dashboard_compliance_archive" {
  count           = local.dashboard_compliance_archive ? 1 : 0
  bucket          = var.dashboard_compliance_function_source_bucket
  name            = "dashboard-compliance-check/${data.archive_file.dashboard_compliance[0].output_sha256}.zip"
  source          = data.archive_file.dashboard_compliance[0].output_path
  content_type    = "application/zip"
  deletion_policy = "ABANDON"

  lifecycle {
    create_before_destroy = true
  }
}

locals {
  imported_dashboard_compliance_source = local.dashboard_compliance_import ? (
    data.google_cloudfunctions2_function.dashboard_compliance_existing[0].build_config[0].source[0].storage_source[0]
  ) : null
}

import {
  for_each = local.dashboard_compliance_import ? { existing = data.google_cloudfunctions2_function.dashboard_compliance_existing[0].id } : {}
  to       = google_cloudfunctions2_function.dashboard_compliance[0]
  id       = each.value
}

resource "google_cloudfunctions2_function" "dashboard_compliance" {
  count    = local.dashboard_compliance_native ? 1 : 0
  name     = local.dashboard_compliance_function_name
  project  = data.google_client_config.default.project
  location = data.google_client_config.default.region

  build_config {
    runtime     = "java17"
    entry_point = "org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.tools.DashboardComplianceCheckFunction"

    automatic_update_policy {}

    source {
      storage_source {
        bucket = local.dashboard_compliance_import ? (
          local.imported_dashboard_compliance_source.bucket
        ) : google_storage_bucket_object.dashboard_compliance_archive[0].bucket
        object = local.dashboard_compliance_import ? (
          local.imported_dashboard_compliance_source.object
        ) : google_storage_bucket_object.dashboard_compliance_archive[0].name
        generation = local.dashboard_compliance_import ? (
          local.imported_dashboard_compliance_source.generation
        ) : google_storage_bucket_object.dashboard_compliance_archive[0].generation
      }
    }
  }

  service_config {
    available_memory                 = "512M"
    available_cpu                    = "0.3333"
    ingress_settings                 = "ALLOW_ALL"
    max_instance_count               = 1
    max_instance_request_concurrency = 1
    timeout_seconds                  = 600
    all_traffic_on_latest_revision   = true
    service_account_email            = module.dashboard_compliance_cloud_function[0].cloud_function_service_account.email
    environment_variables = merge(
      { for env in local.dashboard_compliance_function_env : env.name => env.value },
      { LOG_EXECUTION_ID = "true" },
    )
  }

  # The deployment identity needs the module's serviceAccountUser grant.
  depends_on = [module.dashboard_compliance_cloud_function]

  lifecycle {
    prevent_destroy = true
    # The existing deployment tool sets its own informational label.
    ignore_changes = [labels["deployment-tool"]]
  }
}
