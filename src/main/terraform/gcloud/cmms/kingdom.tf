# Copyright 2023 The Cross-Media Measurement Authors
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

module "kingdom_cluster" {
  source = "../modules/cluster"

  name            = local.kingdom_cluster_name
  location        = local.cluster_location
  release_channel = var.cluster_release_channel
  secret_key      = module.common.cluster_secret_key
}

module "kingdom_default_node_pool" {
  source = "../modules/node-pool"

  name            = "default"
  cluster         = module.kingdom_cluster.cluster
  service_account = module.common.cluster_service_account
  # Large requisition batches need CPU headroom on each internal API replica.
  machine_type = "e2-custom-4-6144"
  # Reserve room for both public API replicas and a rolling-update surge replica.
  max_node_count = 7
}

module "kingdom" {
  source = "../modules/kingdom"

  spanner_instance              = google_spanner_instance.spanner_instance
  schema_reader_service_account = var.kingdom_schema_reader_service_account
}
