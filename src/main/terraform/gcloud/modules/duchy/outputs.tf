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

output "v2alpha_api_address" {
  description = "`google_compute_address` for v2alpha public API"
  value       = google_compute_address.v2alpha
}
output "system_v1alpha_api_address" {
  description = "`google_compute_address` for v1alpha system API"
  value       = google_compute_address.system_v1alpha
}

output "trustee_mig_name" {
  description = "Name of the signed TrusTEE mill MIG, if configured."
  value       = one(module.trustee_mill[*].managed_instance_group_name)
}
