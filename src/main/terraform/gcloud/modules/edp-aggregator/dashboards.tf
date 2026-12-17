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
  # Keep the windows and outcome selector in step with the Fulfilment alert.
  edpa_fulfilment_dashboard_outcomes = "\"workload.googleapis.com/edpa.results_fulfiller.requisitions_processed_by_provider\",project_id=${jsonencode(local.edpa_dashboard_project)},monitored_resource=\"gce_instance\",edpa_data_provider_name!=\"\", $${fulfilment_provider}"
  edpa_fulfilment_dashboard_failures = "${local.edpa_fulfilment_dashboard_outcomes},edpa_results_fulfiller_status=\"failure\""
  edpa_fulfilment_dashboard_total    = "sum by (edpa_data_provider_name) (increase({${local.edpa_fulfilment_dashboard_outcomes}}[1h]))"
  # No failure series can mean success. Use zero only for providers with an observed total.
  edpa_fulfilment_dashboard_failed = "(sum by (edpa_data_provider_name) (increase({${local.edpa_fulfilment_dashboard_failures}}[1h])) or on (edpa_data_provider_name) (0 * ${local.edpa_fulfilment_dashboard_total}))"
  edpa_fulfilment_dashboard_persistent = join(" and on (edpa_data_provider_name) ", [
    for offset in ["", " offset 5m", " offset 10m"] :
    "(sum by (edpa_data_provider_name) (increase({${local.edpa_fulfilment_dashboard_failures}}[5m]${offset})) > 0)"
  ])
}

locals {
  # Let the dashboard's pinned provider filter supply the provider matcher.
  edpa_vid_hygiene_provider = "edpa_vid_labeling_monitor_data_provider"
  edpa_vid_hygiene_scope    = "project_id=${jsonencode(local.edpa_dashboard_project)},monitored_resource=\"generic_task\""
  edpa_vid_hygiene_time     = "\"workload.googleapis.com/edpa.vid_labeling_monitor.upload_hygiene_check_time\",${local.edpa_vid_hygiene_scope}"

  # Compare the reported crawl times, not the times when exporters sent their samples.
  # Expire an observation by its reported time even if a warm exporter keeps resending it.
  edpa_vid_hygiene_latest_result_query = "(max_over_time({${local.edpa_vid_hygiene_time},check_result=%s}[7d]%s) == on (${local.edpa_vid_hygiene_provider}) group_left max by (${local.edpa_vid_hygiene_provider}) (max_over_time({${local.edpa_vid_hygiene_time}}[7d]%s)) > (%s * 1000 - 604800000))"
  edpa_vid_hygiene_latest_result = {
    for result in ["findings", "clean", "failed"] : result => format(
      local.edpa_vid_hygiene_latest_result_query, jsonencode(result), "", "", "time()",
    )
  }

  # A failed result wins a timestamp tie. A clean result takes precedence over findings.
  edpa_vid_hygiene_clean = "(${local.edpa_vid_hygiene_latest_result.clean} unless on (${local.edpa_vid_hygiene_provider}) ${local.edpa_vid_hygiene_latest_result.failed})"
  edpa_vid_hygiene_findings = format("(%s unless on (%s) (%s or %s))",
    local.edpa_vid_hygiene_latest_result.findings,
    local.edpa_vid_hygiene_provider,
    local.edpa_vid_hygiene_latest_result.clean,
    local.edpa_vid_hygiene_latest_result.failed,
  )

  edpa_vid_hygiene_reason = {
    for metric in ["missing_done_blobs", "late_arriving_files", "unregistered_done_blobs", "ambiguous_done_marker_layouts", "zero_impression_dates"] :
    metric => "{\"workload.googleapis.com/edpa.vid_labeling_monitor.${metric}\",${local.edpa_vid_hygiene_scope}}"
  }

  # Keep the winning source, then require a count sample at or after that crawl.
  # The subquery retains the sample time between scheduled crawls; timestamp()
  # on the current instant also covers samples newer than the last subquery step.
  # Only a confirmed clean crawl contributes zero.
  edpa_vid_hygiene_counts = {
    for metric, selector in local.edpa_vid_hygiene_reason : metric => jsonencode(format(
      "max by (%s) (last_over_time(%s[7d]) and (round((timestamp(%s) or max_over_time(timestamp(%s)[7d:5m])) * 1000) >= ignoring (check_result) %s)) or on (%s) (0 * max by (%s) (%s))",
      local.edpa_vid_hygiene_provider,
      selector,
      selector,
      selector,
      local.edpa_vid_hygiene_findings,
      local.edpa_vid_hygiene_provider,
      local.edpa_vid_hygiene_provider,
      local.edpa_vid_hygiene_clean,
    ))
  }
  edpa_vid_hygiene_failed = jsonencode(format(
    "label_replace(max by (%s) (%s) > bool 0, \"crawl_status\", \"Crawl failed\", \"%s\", \".+\")",
    local.edpa_vid_hygiene_provider,
    # A table takes the most recent point for each series over the whole range.
    # Use the range end so a recovered EDP cannot leave a historical failure row.
    format(
      local.edpa_vid_hygiene_latest_result_query,
      jsonencode("failed"),
      " @ end()",
      " @ end()",
      # The subquery rounds down to a second. Use its upper bound to avoid reviving an old result.
      "(scalar(max_over_time(vector(time())[1s:1s] @ end())) + 1)",
    ),
    local.edpa_vid_hygiene_provider,
  ))
}

resource "google_monitoring_dashboard" "edpa" {
  for_each = var.operator_dashboard_templates
  project  = local.edpa_dashboard_project

  lifecycle {
    precondition {
      condition     = each.key != "edpa_overview" || var.edpa_fetcher_data_providers != null
      error_message = "Set edpa_fetcher_data_providers from the validated Requisition Fetcher config before enabling EDPA Overview."
    }
  }

  dashboard_json = templatefile("${path.module}/${each.key}.json.tmpl", {
    project                   = local.edpa_dashboard_project
    main_subscriptions        = replace(join(", ", [for name in local.edpa_dashboard_main_subscriptions : jsonencode(name)]), "\"", "\\\"")
    dead_letter_subscriptions = replace(join(", ", [for name in local.edpa_dashboard_dead_letter_subscriptions : jsonencode(name)]), "\"", "\\\"")
    vid_subscriptions         = replace(join(", ", [for queue in module.vid_labeling_queue : jsonencode(queue.pubsub_subscription.name)]), "\"", "\\\"")
    vid_dlq_subscriptions     = replace(join(", ", [for queue in module.vid_labeling_queue : jsonencode(queue.dead_letter_subscription.name)]), "\"", "\\\"")
    fulfiller_subscription    = module.result_fulfiller_queue.pubsub_subscription.name
    fulfiller_queue           = var.requisition_fulfiller_config.queue.topic_name
    fulfiller_work_item_age = jsonencode(replace(
      local.edpa_work_item_age_latest.fulfilment,
      format("project_id=%s", jsonencode(local.google_project_id)),
      format("project_id=%s", jsonencode(local.edpa_dashboard_project)),
    ))
    fetcher_wait_minutes = var.edpa_fetcher_freshness_wait_minutes
    fetcher_freshness = jsonencode(
      length(local.edpa_fetcher_last_observation) == 0 ? "vector(0) > 0" : format(
        # Filter the returned EDP labels, including the fallback for a configured
        # provider that has never emitted. A selector on raw samples alone is insufficient.
        "max by (edpa_data_provider_name) (label_replace((%s),\"fetcher_provider_selected\",\"true\",\"edpa_data_provider_name\",\"$${fetcher_provider.value}\") and on (fetcher_provider_selected) label_replace(vector(1),\"fetcher_provider_selected\",\"true\",\"__name__\",\".*\"))",
        join(" or ", [
          for id, last_observation in local.edpa_fetcher_last_observation : format(
            "label_replace(((time() - %s) or ((vector(time() - %d) > %d) * 0 + %d)) / 60,\"edpa_data_provider_name\",%s,\"__name__\",\".*\")",
            replace(last_observation,
              format("project_id=%s", jsonencode(local.google_project_id)),
              format("project_id=%s", jsonencode(local.edpa_dashboard_project)),
            ),
            local.edpa_enabled_scheduled_jobs[id].enabled_since_seconds,
            local.edpa_enabled_scheduled_jobs[id].max_age_seconds,
            local.edpa_fetcher_freshness_lookback_seconds,
            jsonencode(replace(local.edpa_enabled_scheduled_jobs[id].labels.edpa_data_provider_name, "$", "$$")),
          )
        ]),
      )
    )
    fetcher_fleet_overdue = jsonencode(
      length(local.edpa_fetcher_last_observation) == 0 ? "vector(0) > 0" : format(
        "count(%s) or vector(0)", join(" or ", [
          for id in keys(local.edpa_fetcher_last_observation) : replace(
            local.edpa_scheduled_job_overdue[id],
            format("project_id=%s", jsonencode(local.google_project_id)),
            format("project_id=%s", jsonencode(local.edpa_dashboard_project)),
          )
        ]),
      )
    )
    fulfilment_dashboard_queries = {
      ratio      = jsonencode("100 * ${local.edpa_fulfilment_dashboard_failed} / (${local.edpa_fulfilment_dashboard_total} > 0)")
      failed     = jsonencode(local.edpa_fulfilment_dashboard_failed)
      total      = jsonencode(local.edpa_fulfilment_dashboard_total)
      persistent = jsonencode("((${local.edpa_fulfilment_dashboard_persistent}) > bool 0) or on (edpa_data_provider_name) (0 * ${local.edpa_fulfilment_dashboard_total})")
    }
    vid_hygiene_counts  = local.edpa_vid_hygiene_counts
    vid_hygiene_failed  = local.edpa_vid_hygiene_failed
    scheduled_job_count = length(local.edpa_scheduled_job_overdue)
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
