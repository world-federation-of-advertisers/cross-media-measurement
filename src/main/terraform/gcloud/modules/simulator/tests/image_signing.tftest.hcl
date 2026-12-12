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
  simulator_name                  = "edp-test"
  key_ring_location               = "us"
  tee_image_signature_fingerprint = "ECDSA_P256_SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
}

run "existing_single_signer" {
  command = plan

  assert {
    condition     = strcontains(google_iam_workload_identity_pool_provider.oidc_provider.attribute_condition, var.tee_image_signature_fingerprint)
    error_message = "The existing simulator configuration must keep trusting the configured signer."
  }
}

run "rotation_overlap" {
  command = plan

  variables {
    tee_image_signature_fingerprints = [
      "ECDSA_P256_SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "RSASSA_PSS_SHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    ]
  }

  assert {
    condition = alltrue([
      for signer in var.tee_image_signature_fingerprints :
      strcontains(google_iam_workload_identity_pool_provider.oidc_provider.attribute_condition, signer)
    ])
    error_message = "Both explicitly trusted signer fingerprints must be in the policy during rollover."
  }
}

run "cutover_removes_old_signer" {
  command = plan

  variables {
    tee_image_signature_fingerprints = [
      "RSASSA_PSS_SHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    ]
  }

  assert {
    condition     = !strcontains(google_iam_workload_identity_pool_provider.oidc_provider.attribute_condition, var.tee_image_signature_fingerprint)
    error_message = "An explicit new signer must replace, rather than supplement, the old fallback."
  }
}

run "missing_signers_fails_closed" {
  command = plan

  variables {
    tee_image_signature_fingerprint = null
  }

  expect_failures = [google_iam_workload_identity_pool_provider.oidc_provider]
}

run "malformed_signer_fails_closed" {
  command = plan

  variables {
    tee_image_signature_fingerprints = ["RSASSA_PSS_SHA256:invalid"]
  }

  expect_failures = [google_iam_workload_identity_pool_provider.oidc_provider]
}
