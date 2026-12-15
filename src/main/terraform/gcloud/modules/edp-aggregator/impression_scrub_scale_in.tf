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

# The scaled dev fixture opts in to idle-only scale-in. The autoscaler still adds capacity.
locals {
  impression_scrub_worker_base_name = "impression-scrub"

  impression_scrub_idle_scale_in = {
    for key, fixture in local.impression_scrub_fixture_enabled : key => fixture
    if fixture.scale_test
  }
}

resource "google_service_account" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  account_id = "impression-scrub-scale-in"
}

resource "google_project_iam_custom_role" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  project = data.google_project.project.project_id
  role_id = "impressionScrubScaleIn"
  title   = "Impression deletion worker scale-in"
  permissions = [
    "compute.autoscalers.get",
    "compute.instanceGroupManagers.get",
    "compute.instanceGroupManagers.update",
  ]
}

resource "google_project_iam_member" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  project = data.google_project.project.project_id
  role    = google_project_iam_custom_role.impression_scrub_scale_in[each.key].name
  member  = google_service_account.impression_scrub_scale_in[each.key].member
}

resource "google_project_iam_custom_role" "impression_scrub_drain_request" {
  for_each = local.impression_scrub_idle_scale_in

  project = data.google_project.project.project_id
  role_id = "impressionScrubDrainRequest"
  title   = "Impression deletion worker drain request"
  permissions = [
    "compute.instances.get",
    "compute.instances.getGuestAttributes",
    "compute.instances.setMetadata",
  ]
}

resource "google_project_iam_member" "impression_scrub_drain_request" {
  for_each = local.impression_scrub_idle_scale_in

  project = data.google_project.project.project_id
  role    = google_project_iam_custom_role.impression_scrub_drain_request[each.key].name
  member  = google_service_account.impression_scrub_scale_in[each.key].member

  condition {
    title = "Deletion benchmark workers"
    expression = join(" && ", [
      "resource.type == 'compute.googleapis.com/Instance'",
      "resource.name.startsWith('projects/${data.google_project.project.project_id}/zones/${data.google_client_config.default.region}-')",
      "resource.name.extract('/instances/{instance}').startsWith('${local.impression_scrub_worker_base_name}-')",
    ])
  }
}

resource "google_service_account_iam_member" "terraform_impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  service_account_id = google_service_account.impression_scrub_scale_in[each.key].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.terraform_service_account}"
}

data "archive_file" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  type        = "zip"
  excludes    = ["BUILD.bazel", "main_test.py", "__pycache__"]
  source_dir  = "${path.module}/impression_scrub_scale_in"
  output_path = "${path.root}/.terraform/impression-scrub-scale-in.zip"
}

resource "google_storage_bucket_object" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  name   = "impression-scrub-scale-in/${data.archive_file.impression_scrub_scale_in[each.key].output_sha256}.zip"
  bucket = module.config_files_bucket.storage_bucket.name
  source = data.archive_file.impression_scrub_scale_in[each.key].output_path
}

resource "google_cloudfunctions2_function" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  name     = "impression-scrub-scale-in"
  location = data.google_client_config.default.region

  build_config {
    runtime     = "python312"
    entry_point = "scale_in_idle_workers"

    source {
      storage_source {
        bucket     = google_storage_bucket_object.impression_scrub_scale_in[each.key].bucket
        object     = google_storage_bucket_object.impression_scrub_scale_in[each.key].name
        generation = google_storage_bucket_object.impression_scrub_scale_in[each.key].generation
      }
    }
  }

  service_config {
    available_memory                 = "256Mi"
    max_instance_count               = 1
    max_instance_request_concurrency = 1
    timeout_seconds                  = 50
    service_account_email            = google_service_account.impression_scrub_scale_in[each.key].email

    environment_variables = {
      COMPUTE_PROJECT = data.google_project.project.project_id
      COMPUTE_REGION  = data.google_client_config.default.region
      WORKER_GROUP    = module.impression_scrub_tee[each.key].managed_instance_group_name
    }
  }

  depends_on = [google_service_account_iam_member.terraform_impression_scrub_scale_in]
}

resource "google_service_account" "impression_scrub_scale_in_scheduler" {
  for_each = local.impression_scrub_idle_scale_in

  account_id = "impression-scrub-scale-sched"
}

resource "google_service_account_iam_member" "terraform_impression_scrub_scale_in_scheduler" {
  for_each = local.impression_scrub_idle_scale_in

  service_account_id = google_service_account.impression_scrub_scale_in_scheduler[each.key].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.terraform_service_account}"
}

resource "google_cloud_run_v2_service_iam_member" "impression_scrub_scale_in_invoker" {
  for_each = local.impression_scrub_idle_scale_in

  project  = data.google_project.project.project_id
  location = google_cloudfunctions2_function.impression_scrub_scale_in[each.key].location
  name     = google_cloudfunctions2_function.impression_scrub_scale_in[each.key].name
  role     = "roles/run.invoker"
  member   = google_service_account.impression_scrub_scale_in_scheduler[each.key].member
}

resource "google_cloud_scheduler_job" "impression_scrub_scale_in" {
  for_each = local.impression_scrub_idle_scale_in

  name             = "impression-scrub-scale-in"
  region           = data.google_client_config.default.region
  schedule         = "* * * * *"
  time_zone        = "Etc/UTC"
  attempt_deadline = "55s"

  http_target {
    http_method = "POST"
    uri         = google_cloudfunctions2_function.impression_scrub_scale_in[each.key].service_config[0].uri

    oidc_token {
      service_account_email = google_service_account.impression_scrub_scale_in_scheduler[each.key].email
    }
  }

  depends_on = [
    google_service_account_iam_member.terraform_impression_scrub_scale_in_scheduler,
    google_cloud_run_v2_service_iam_member.impression_scrub_scale_in_invoker,
  ]
}
