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


module "secure_computation" {
  source = "../modules/secure-computation"

  spanner_instance = google_spanner_instance.spanner_instance
}

module "trustee_work_item_queue" {
  count  = var.trustee_work_item_queue_provisioned ? 1 : 0
  source = "../modules/pubsub"

  topic_name                 = "trus-tee-v1-queue"
  subscription_name          = "trus-tee-v1-queue-sub"
  ack_deadline_seconds       = 60
  subscription_never_expires = true
  max_delivery_attempts      = 100
  minimum_backoff            = "10s"
  maximum_backoff            = "60s"
}

resource "google_pubsub_topic_iam_member" "trustee_work_item_publisher" {
  count = var.trustee_work_item_queue_provisioned ? 1 : 0

  topic  = module.trustee_work_item_queue[count.index].pubsub_topic.name
  role   = "roles/pubsub.publisher"
  member = module.secure_computation.secure_computation_internal_iam_service_account_member
}

resource "google_pubsub_subscription_iam_member" "trustee_work_item_dead_letter_reader" {
  count = var.trustee_work_item_queue_provisioned ? 1 : 0

  subscription = module.trustee_work_item_queue[count.index].dead_letter_subscription.name
  role         = "roles/pubsub.subscriber"
  member       = module.secure_computation.secure_computation_internal_iam_service_account_member
}
