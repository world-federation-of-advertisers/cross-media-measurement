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
  edpa_monitored_queues = merge({
    results_fulfiller = {
      queue        = module.result_fulfiller_queue
      max_age      = 10800
      instructions = "Check Results Fulfiller workers, instance group capacity and WorkItem progress before replaying a failed WorkItem."
    }
    availability_sync = {
      queue        = module.data_availability_sync_work_item_queue
      max_age      = 3600
      instructions = "Check Data Availability Sync delivery errors and availability publishing before replaying a failed WorkItem."
    }
    event_group_sync = {
      queue        = module.event_group_sync_work_item_queue
      max_age      = 3600
      instructions = "Check Event Group Sync delivery errors and Kingdom RPCs before replaying a failed WorkItem."
    }
    }, {
    for phase, queue in module.vid_labeling_queue : "vid_labeling_${phase}" => {
      queue        = queue
      max_age      = 14400
      instructions = "Check VID labelling worker capacity and WorkItem progress for this phase before replaying a failed WorkItem."
    }
    }, {
    for key, queue in module.vid_labeling_dispatch_work_item_queue : "vid_${key}" => {
      queue        = queue
      max_age      = 3600
      instructions = "Check VID dispatch delivery errors and WorkItem progress. Use the existing VID dispatch failure and retry-exhaustion alerts to identify affected WorkItems."
    }
  })

  edpa_queue_conditions = {
    backlog = {
      display_name = "Oldest unacknowledged delivery exceeds the queue target"
      metric       = "oldest_unacked_message_age"
      on_dlq       = false
      alignment    = "60s"
      aligner      = "ALIGN_MAX"
      duration     = "300s"
    }
    arrivals = {
      display_name = "Delivery exhausted retries and was dead-lettered"
      metric       = "dead_letter_message_count"
      on_dlq       = false
      alignment    = "300s"
      aligner      = "ALIGN_SUM"
      duration     = "0s"
    }
    depth = {
      display_name = "Dead-letter subscription still contains failed deliveries"
      metric       = "num_undelivered_messages"
      on_dlq       = true
      alignment    = "60s"
      aligner      = "ALIGN_MAX"
      duration     = "1800s"
    }
  }
}

# Cleanup already has its own queue policy. For queued VID dispatch, use the
# existing retry-exhausted policy to alert on failed WorkItems. An obsolete
# delivery may be forwarded and drained without needing operator action.
# The Overview dashboard shows broker arrivals separately from WorkItem failure.
resource "google_monitoring_alert_policy" "edpa_work_queue" {
  for_each     = local.edpa_monitored_queues
  project      = local.google_project_id
  display_name = "EDPA work queue: ${each.value.queue.pubsub_subscription.name}"
  combiner     = "OR"
  # A missing operator route keeps new policies inactive. An explicit opt-out
  # is represented by an empty list and is distinct from a missing route.
  enabled               = var.operator_alert_notification_channels != null
  notification_channels = coalesce(var.operator_alert_notification_channels, [])

  dynamic "conditions" {
    for_each = { for key, signal in local.edpa_queue_conditions : key => signal if each.key != "vid_dispatch" || key != "arrivals" }

    content {
      display_name = conditions.value.display_name
      condition_threshold {
        filter = join(" AND ", concat([
          "resource.type = \"pubsub_subscription\"",
          "resource.labels.project_id = ${jsonencode(local.google_project_id)}",
          "metric.type = \"pubsub.googleapis.com/subscription/${conditions.value.metric}\"",
          "resource.labels.subscription_id = ${jsonencode(conditions.value.on_dlq ? each.value.queue.dead_letter_subscription.name : each.value.queue.pubsub_subscription.name)}",
        ], conditions.key == "arrivals" ? ["metric.labels.response_code = \"success\""] : []))
        comparison              = "COMPARISON_GT"
        threshold_value         = conditions.key == "backlog" ? each.value.max_age : 0
        duration                = conditions.value.duration
        evaluation_missing_data = conditions.value.duration == "0s" ? null : "EVALUATION_MISSING_DATA_INACTIVE"
        aggregations {
          alignment_period   = conditions.value.alignment
          per_series_aligner = conditions.value.aligner
        }
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "${each.value.instructions} Dead-letter arrivals mean retries were exhausted, even if the listener immediately drains the queue. Persistent DLQ depth means the listener is not draining. Operator notification delivery is tracked in world-federation-of-advertisers/cross-media-measurement#4912."
  }
}
