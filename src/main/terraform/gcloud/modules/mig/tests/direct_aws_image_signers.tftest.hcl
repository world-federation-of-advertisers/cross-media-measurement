# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

mock_provider "google" {}

variables {
  base_instance_name            = "test-worker"
  disk_image_family             = "confidential-space"
  docker_image                  = "example.com/test/worker:v1"
  instance_template_name        = "test-worker"
  machine_type                  = "n2d-standard-2"
  managed_instance_group_name   = "test-worker-mig"
  max_replicas                  = 1
  mig_distribution_policy_zones = ["us-central1-a"]
  mig_service_account_name      = "test-worker"
  min_replicas                  = 1
  subnetwork_name               = "test-subnet"
  tee_cmd                       = ["--test"]
  tee_signed_image_repo         = "example.com/test/worker"
  terraform_service_account     = "terraform@example.iam.gserviceaccount.com"
}

run "signer_discovery_remains_the_default" {
  command = plan

  assert {
    condition     = google_compute_instance_template.confidential_vm_template.metadata["tee-cmd"] == jsonencode(var.tee_cmd)
    error_message = "Without explicit signer IDs the workload command should be unchanged."
  }
}

run "roles_can_request_different_signer_ids" {
  command = plan

  variables {
    direct_aws_image_signer_ids = {
      "arn:aws:iam::123456789012:role/early" = ["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
      "arn:aws:iam::123456789012:role/late"  = ["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"]
    }
  }

  assert {
    condition = jsondecode(google_compute_instance_template.confidential_vm_template.metadata["tee-cmd"])[1] == "--direct-aws-image-signer-ids" && (
      jsondecode(google_compute_instance_template.confidential_vm_template.metadata["tee-cmd"])[2] == jsonencode(var.direct_aws_image_signer_ids)
    )
    error_message = "The worker must receive separate signer selections for each role."
  }
}

run "rejects_signer_set_too_long_for_an_aws_tag" {
  command = plan

  variables {
    direct_aws_image_signer_ids = {
      "arn:aws:iam::123456789012:role/early" = [
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
      ]
    }
  }

  expect_failures = [var.direct_aws_image_signer_ids]
}
