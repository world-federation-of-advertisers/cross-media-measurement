# Copyright 2024 The Cross-Media Measurement Authors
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

module "reporting_v2_cluster" {
  source = "../modules/cluster"

  name            = local.reporting_v2_cluster_name
  location        = local.cluster_location
  release_channel = var.cluster_release_channel
  secret_key      = module.common.cluster_secret_key
}

module "reporting_v2_default_node_pool" {
  source = "../modules/node-pool"

  # Leave room for API replacements while report-processing jobs are active.
  name            = "default"
  cluster         = module.reporting_v2_cluster.cluster
  service_account = module.common.cluster_service_account
  machine_type    = "e2-custom-2-4096"
  max_node_count  = 7
}

module "reporting_v2" {
  source = "../modules/reporting"

  iam_service_account_name                  = "reporting-v2-internal"
  postgres_instance                         = google_sql_database_instance.postgres
  postgres_database_name                    = "reporting-v2"
  spanner_instance                          = google_spanner_instance.spanner_instance
  reporting_operators                       = var.reporting_operators
  report_trace_operators                    = var.report_trace_operators
  report_trace_observability_projects       = var.report_trace_observability_projects
  vid_labeling_trace_operators              = var.vid_labeling_trace_operators
  vid_labeling_trace_observability_projects = var.vid_labeling_trace_observability_projects
}

locals {
  report_trace_operator_principals = {
    for source, members in {
      configured = var.report_trace_operators
      private    = values(var.report_trace_operator_members)
      } : source => [
      for member in members : (
        can(regex("(?i)^(user|group|serviceAccount|domain):", member)) ? lower(member) : member
      )
    ]
  }
}

resource "google_service_account_iam_member" "report_trace_operator_token_creator" {
  for_each = nonsensitive(toset(keys(var.report_trace_operator_members)))

  service_account_id = "projects/${data.google_client_config.default.project}/serviceAccounts/${module.reporting_v2.report_trace_operator_service_account_email}"
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = var.report_trace_operator_members[each.value]

  lifecycle {
    precondition {
      condition = (
        length(distinct(local.report_trace_operator_principals.private)) == length(var.report_trace_operator_members)
        && length(setintersection(
          local.report_trace_operator_principals.private,
          local.report_trace_operator_principals.configured,
        )) == 0
      )
      error_message = "Each private report-trace principal must appear once and must not also appear in report_trace_operators."
    }
  }
}

resource "google_compute_address" "reporting_v2alpha" {
  name = "reporting-v2alpha"
}

# Global static IP for the Reporting MCP server's GKE Ingress (Option B). The
# address is pre-created per environment (so DNS resolves before the first
# deploy, letting the managed certificate provision); the import block adopts
# the pre-created address rather than failing with "already exists". The import
# block is a no-op on subsequent applies and can optionally be removed after the
# first apply in each environment.
import {
  to = google_compute_global_address.reporting_mcp
  id = "reporting-mcp"
}

resource "google_compute_global_address" "reporting_mcp" {
  name = "reporting-mcp"
}
