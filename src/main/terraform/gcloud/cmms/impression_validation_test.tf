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

# The cloud integration checker reads the Results Fulfiller outcome events after each test phase.
resource "google_logging_log_view" "impression_validation_test" {
  parent      = "projects/${data.google_client_config.default.project}"
  location    = "global"
  bucket      = "_Default"
  name        = "impression-validation-test"
  description = "Results Fulfiller application logs for the impression validation cloud test."
  filter      = "resource.type = \"gce_instance\" AND LOG_ID(\"edpa.results_fulfiller\")"
}

resource "google_project_iam_member" "impression_validation_test_log_reader" {
  project = data.google_client_config.default.project
  role    = "roles/logging.viewAccessor"
  member  = "serviceAccount:${var.terraform_service_account}"

  condition {
    title       = "impression_validation_test_logs"
    description = "Restrict the integration test to the Results Fulfiller view."
    expression  = "resource.name == \"${google_logging_log_view.impression_validation_test.id}\""
  }
}
