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
