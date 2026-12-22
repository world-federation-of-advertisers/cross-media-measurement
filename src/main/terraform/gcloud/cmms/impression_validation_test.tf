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
  # Match a complete outcome message, either raw or with the Results Fulfiller's JUL header.
  # An entity ID or diagnostic that happens to contain the marker must not be routed.
  impression_validation_outcome_pattern = trimspace(<<-EOT
    ^([^\r\n]*\.RequisitionImpressionValidator logOutcome\r?\nINFO: |INFO: )?EDPA_IMPRESSION_VALIDATION_OUTCOME [{][^\r\n]*[}]\r?\n?$
  EOT
  )
}

# Route only outcome events into the bucket visible to the cloud integration checker.
# Log views cannot filter the contents of a log entry.
resource "google_logging_project_bucket_config" "impression_validation_outcomes" {
  project        = data.google_client_config.default.project
  location       = "global"
  bucket_id      = "impression-validation-outcomes"
  retention_days = 7
}

resource "google_logging_project_sink" "impression_validation_outcomes" {
  project     = data.google_client_config.default.project
  name        = "impression-validation-outcomes"
  destination = "logging.googleapis.com/${google_logging_project_bucket_config.impression_validation_outcomes.id}"
  filter      = <<-EOT
    resource.type = "gce_instance"
    AND LOG_ID("edpa.results_fulfiller")
    AND textPayload =~ ${jsonencode(local.impression_validation_outcome_pattern)}
  EOT
}

resource "google_logging_log_view" "impression_validation_test" {
  parent      = "projects/${data.google_client_config.default.project}"
  location    = google_logging_project_bucket_config.impression_validation_outcomes.location
  bucket      = google_logging_project_bucket_config.impression_validation_outcomes.bucket_id
  name        = "impression-validation-test"
  description = "Results Fulfiller outcome events for the impression validation cloud test."
  filter      = "resource.type = \"gce_instance\" AND LOG_ID(\"edpa.results_fulfiller\")"
}

resource "google_project_iam_member" "impression_validation_test_log_reader" {
  project = data.google_client_config.default.project
  role    = "roles/logging.viewAccessor"
  member  = "serviceAccount:${var.terraform_service_account}"

  condition {
    title       = "impression_validation_test_logs"
    description = "Restrict the integration test to the validation outcome log view."
    expression  = "resource.name == \"${google_logging_log_view.impression_validation_test.id}\""
  }
}
