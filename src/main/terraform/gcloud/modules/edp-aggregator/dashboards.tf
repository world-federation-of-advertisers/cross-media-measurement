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

locals {
  edpa_dashboard_project = coalesce(var.operator_dashboard_project, local.google_project_id)

  edpa_dashboard_main_subscriptions = concat([
    module.result_fulfiller_queue.pubsub_subscription.name,
    module.data_availability_sync_work_item_queue.pubsub_subscription.name,
    module.data_availability_cleanup_work_item_queue.pubsub_subscription.name,
    module.event_group_sync_work_item_queue.pubsub_subscription.name,
    ], [for queue in module.vid_labeling_queue : queue.pubsub_subscription.name],
    [for queue in module.vid_labeling_dispatch_work_item_queue : queue.pubsub_subscription.name],
  )
  edpa_dashboard_dead_letter_subscriptions = concat([
    module.result_fulfiller_queue.dead_letter_subscription.name,
    module.data_availability_sync_work_item_queue.dead_letter_subscription.name,
    module.data_availability_cleanup_work_item_queue.dead_letter_subscription.name,
    module.event_group_sync_work_item_queue.dead_letter_subscription.name,
    module.data_watcher_cloud_function.dead_letter_subscription.name,
    module.data_watcher_delete_cloud_function.dead_letter_subscription.name,
    ], [for queue in module.vid_labeling_queue : queue.dead_letter_subscription.name],
    [for queue in module.vid_labeling_dispatch_work_item_queue : queue.dead_letter_subscription.name],
  )
  edpa_dashboard_services = sort(concat([
    for config in var.cloud_function_configs : config.function_name
  ], ["dashboard-compliance-check"]))
}

resource "google_monitoring_dashboard" "edpa" {
  for_each = var.operator_dashboard_templates
  project  = local.edpa_dashboard_project
  dashboard_json = templatefile("${path.module}/${each.key}.json.tmpl", {
    project                   = local.edpa_dashboard_project
    main_subscriptions        = replace(join(", ", [for name in local.edpa_dashboard_main_subscriptions : jsonencode(name)]), "\"", "\\\"")
    dead_letter_subscriptions = replace(join(", ", [for name in local.edpa_dashboard_dead_letter_subscriptions : jsonencode(name)]), "\"", "\\\"")
    vid_subscriptions         = replace(join(", ", [for queue in module.vid_labeling_queue : jsonencode(queue.pubsub_subscription.name)]), "\"", "\\\"")
    vid_dlq_subscriptions     = replace(join(", ", [for queue in module.vid_labeling_queue : jsonencode(queue.dead_letter_subscription.name)]), "\"", "\\\"")
    fulfiller_subscription    = module.result_fulfiller_queue.pubsub_subscription.name
    fulfiller_queue           = var.requisition_fulfiller_config.queue.topic_name
    fetcher_service           = var.cloud_function_configs.requisition_fetcher.function_name
    scheduled_job_count       = length(local.edpa_scheduled_job_overdue)
    scheduled_job_overdue = jsonencode(
      length(local.edpa_scheduled_job_overdue) == 0
      ? "vector(0) > 0"
      # The alert selector uses the deployment project. Match the dashboard's
      # configured query project here, as the other dashboard tiles do.
      : format("(%s) / 3600", join(" or ", [
        for query in values(local.edpa_scheduled_job_overdue) : replace(
          query,
          format("project_id=%s", jsonencode(local.google_project_id)),
          format("project_id=%s", jsonencode(local.edpa_dashboard_project)),
        )
      ]))
    )
    fulfiller_dlq_subscription   = module.result_fulfiller_queue.dead_letter_subscription.name
    event_group_subscription     = module.event_group_sync_work_item_queue.pubsub_subscription.name
    event_group_dlq_subscription = module.event_group_sync_work_item_queue.dead_letter_subscription.name
    edpa_services                = replace(join(", ", [for name in local.edpa_dashboard_services : jsonencode(name)]), "\"", "\\\"")
    data_watcher_services = replace(join(", ", [
      jsonencode(var.cloud_function_configs.data_watcher.function_name),
      jsonencode(var.cloud_function_configs.data_watcher_delete.function_name),
    ]), "\"", "\\\"")
    event_group_service = var.event_group_sync_function_name
    fulfiller_mig       = var.requisition_fulfiller_config.worker.managed_instance_group_name
    fulfiller_max       = var.requisition_fulfiller_config.worker.max_replicas
    spanner_instance    = var.spanner_instance.name
    metadata_database   = var.spanner_database_name
  })
}
