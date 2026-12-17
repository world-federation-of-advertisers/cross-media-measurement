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
  edpa_work_item_queue_groups = {
    fulfilment = [var.requisition_fulfiller_config.queue.topic_name]
    vid        = [for worker in var.vid_labeling_workers : worker.queue.topic_name]
    cleanup    = [var.data_availability_cleanup_work_item_queue.topic_name]
    other = concat(
      [var.data_availability_sync_work_item_queue.topic_name, var.event_group_sync_work_item_queue.topic_name],
      [for queue in local.vid_dispatch_queues : queue.topic_name],
    )
  }
  # QueueMapping uses the same queue IDs as the CMMS topic configuration. Use
  # exact matchers so punctuation in an ID is not interpreted as a regex.
  edpa_work_item_age_scope = {
    for group, queues in local.edpa_work_item_queue_groups : group => length(queues) == 0 ? "vector(0)" : join(" or ", [
      for queue in distinct(queues) :
      "{\"workload.googleapis.com/edpa.secure_computation.oldest_active_work_item_age\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\",edpa_secure_computation_queue=${jsonencode(queue)}}"
    ])
  }
  edpa_fulfilment_outcomes = "\"workload.googleapis.com/edpa.results_fulfiller.requisitions_processed_by_provider\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\",edpa_data_provider_name!=\"\""
  edpa_fulfilment_failures = "${local.edpa_fulfilment_outcomes},edpa_results_fulfiller_status=\"failure\""
  # All three consecutive, nonoverlapping five-minute windows must have a failure.
  edpa_fulfilment_persistent_failure = join(" and on (edpa_data_provider_name) ", [
    for offset in ["", " offset 5m", " offset 10m"] :
    "(sum by (edpa_data_provider_name) (increase({${local.edpa_fulfilment_failures}}[5m]${offset})) > 0)"
  ])

  edpa_worker_alert_rules = {
    fulfilment_failure_ratio = {
      name     = "Fulfilment failure ratio above 5 percent or persistent failures"
      query    = "(sum by (edpa_data_provider_name) (increase({${local.edpa_fulfilment_failures}}[1h])) / (sum by (edpa_data_provider_name) (increase({${local.edpa_fulfilment_outcomes}}[1h])) > 0) > 0.05) or on (edpa_data_provider_name) (${local.edpa_fulfilment_persistent_failure})"
      duration = "120s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    fulfilment_report_latency = {
      name     = "Fulfilment report p95 above three hours"
      query    = "histogram_quantile(0.95, sum by (le,edpa_data_provider_name) (rate({\"workload.googleapis.com/edpa.results_fulfiller.report_fulfillment_latency_by_provider_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\",edpa_data_provider_name!=\"\"}[1h]))) > 10800"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    fulfilment_requisition_latency = {
      name     = "Fulfilment requisition p95 above three hours"
      query    = "histogram_quantile(0.95, sum by (le,edpa_data_provider_name) (rate({\"workload.googleapis.com/edpa.results_fulfiller.requisition_fulfillment_latency_by_provider_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\",edpa_data_provider_name!=\"\"}[1h]))) > 10800"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    results_fulfiller_empty_metadata_retries = {
      name     = "Fulfilment retries for missing metadata persist"
      query    = "sum by (project_id) (increase({\"workload.googleapis.com/edpa.results_fulfiller.empty_metadata_retries\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m])) > 0"
      duration = "3600s"
      action   = "Check the Fetcher and Fulfilment dashboards for recurring missing metadata across groups. Use the exhausted-delivery alert for a single WorkItem that runs out of retries."
    }
    subpool_assigner_events_unrouted = {
      name     = "VID Phase 0 events cannot be routed"
      query    = "increase({\"workload.googleapis.com/edpa.subpool_assigner.events_unrouted\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m]) > 0"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_rank_builder_overflow_fingerprints = {
      name     = "VID Phase 1 overflows fingerprints"
      query    = "increase({\"workload.googleapis.com/edpa.vid_rank_builder.overflow_fingerprints\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m]) > 0"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_rank_builder_backfill_rank_collisions = {
      name     = "VID Phase 1 backfill rank collisions"
      query    = "increase({\"workload.googleapis.com/edpa.vid_rank_builder.backfill_rank_collisions\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m]) > 0"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_rank_builder_out_of_retention_backfill = {
      name     = "VID Phase 1 backfill is outside retention"
      query    = "increase({\"workload.googleapis.com/edpa.vid_rank_builder.out_of_retention_backfill\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m]) > 0"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_labeler_app_mark_succeeded_failures = {
      name     = "VID Phase 2 marking WorkItems succeeded fails repeatedly"
      query    = "sum by (edpa_vid_labeler_app_data_provider) (increase({\"workload.googleapis.com/edpa.vid_labeler_app.mark_succeeded_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m])) > 0"
      duration = "1800s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    # Keep the policy address stable while switching to the transition-specific counter.
    vid_labeler_app_mark_completed_failures = {
      name     = "VID Phase 2 marking uploads availability syncing fails repeatedly"
      query    = "sum by (edpa_vid_labeler_app_data_provider,edpa_vid_labeler_app_model_line) (increase({\"workload.googleapis.com/edpa.vid_labeler_app.mark_availability_syncing_failures\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m])) > 0"
      duration = "1800s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_labeler_labeling_errors = {
      name     = "VID Phase 2 labels failed"
      query    = "increase({\"workload.googleapis.com/edpa.vid_labeler.labeling_errors\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[5m]) > 0"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    # Enable after the VID workers export the versioned histogram. The legacy buckets are incompatible.
    vid_work_item_latency = {
      name     = "VID Phase 2 WorkItem p95 above four hours"
      query    = "histogram_quantile(0.95, sum by (le,edpa_vid_labeler_app_data_provider,edpa_vid_labeler_app_model_line) (rate({\"workload.googleapis.com/edpa.vid_labeler_app.work_item_duration_v2_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[1h]))) > 14400"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    subpool_assigner_drop_ratio = {
      name     = "Subpool assigner drops above 1 percent"
      query    = "sum by (project_id) (increase({\"workload.googleapis.com/edpa.subpool_assigner.events_dropped_outside_window\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])) / ((sum by (project_id) (increase({\"workload.googleapis.com/edpa.subpool_assigner.events_dropped_outside_window\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])) + (sum by (project_id) (increase({\"workload.googleapis.com/edpa.subpool_assigner.events_labeled\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])) or 0 * sum by (project_id) (increase({\"workload.googleapis.com/edpa.subpool_assigner.events_dropped_outside_window\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])))) > 0) > 0.01"
      duration = "120s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_labeler_drop_ratio = {
      name     = "Vid labeler drops above 1 percent"
      query    = "sum by (edpa_vid_labeler_data_provider,edpa_vid_labeler_model_line) (increase({\"workload.googleapis.com/edpa.vid_labeler.impressions_dropped\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])) / ((sum by (edpa_vid_labeler_data_provider,edpa_vid_labeler_model_line) (increase({\"workload.googleapis.com/edpa.vid_labeler.impressions_dropped\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])) + (sum by (edpa_vid_labeler_data_provider,edpa_vid_labeler_model_line) (increase({\"workload.googleapis.com/edpa.vid_labeler.impressions_labeled\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])) or 0 * sum by (edpa_vid_labeler_data_provider,edpa_vid_labeler_model_line) (increase({\"workload.googleapis.com/edpa.vid_labeler.impressions_dropped\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"}[24h])))) > 0) > 0.01"
      duration = "120s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    vid_rank_capacity = {
      severity = "WARNING"
      name     = "VID memoized index uses over 90 percent of ranks"
      query    = "max by (edpa_vid_labeler_memoized_index_data_provider,edpa_vid_labeler_memoized_index_model_line,edpa_vid_labeler_memoized_index_pool_offset) ({\"workload.googleapis.com/edpa.vid_labeler.memoized_index.entry_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"} / ({\"workload.googleapis.com/edpa.vid_labeler.memoized_index.ranked_size\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\"} > 0)) > 0.9"
      duration = "120s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    fulfilment_mig_capacity = {
      severity = "WARNING"
      name     = "Fulfilment MIG is at its configured maximum"
      query    = "max by (instance_group_name) ({\"compute.googleapis.com/instance_group/size\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"instance_group\",instance_group_name=${jsonencode(var.requisition_fulfiller_config.worker.managed_instance_group_name)}}) >= ${var.requisition_fulfiller_config.worker.max_replicas}"
      duration = "1800s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    work_item_abandoned_replacement = {
      name     = "Secure Computation replaces abandoned attempts"
      query    = "sum by (edpa_secure_computation_queue) (increase({\"workload.googleapis.com/edpa.secure_computation.work_item_attempts_replaced\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\"}[1h])) >= 3"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    oldest_active_fulfilment = {
      name     = "Oldest active fulfilment WorkItem exceeds its queue target"
      query    = "max by (edpa_secure_computation_queue) ((${local.edpa_work_item_age_scope.fulfilment}) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) (topk by (edpa_secure_computation_queue) (1, {\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_time\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} > (time() * 1000000 - 600000000)) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) ({\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_valid\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} == 1))) > 10800"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    oldest_active_vid = {
      name     = "Oldest active vid WorkItem exceeds its queue target"
      query    = "max by (edpa_secure_computation_queue) ((${local.edpa_work_item_age_scope.vid}) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) (topk by (edpa_secure_computation_queue) (1, {\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_time\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} > (time() * 1000000 - 600000000)) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) ({\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_valid\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} == 1))) > 14400"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    oldest_active_cleanup = {
      name     = "Oldest active cleanup WorkItem exceeds its queue target"
      query    = "max by (edpa_secure_computation_queue) ((${local.edpa_work_item_age_scope.cleanup}) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) (topk by (edpa_secure_computation_queue) (1, {\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_time\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} > (time() * 1000000 - 600000000)) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) ({\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_valid\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} == 1))) > ${var.data_availability_cleanup_max_queue_age_seconds}"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
    oldest_active_other = {
      name     = "Oldest active other WorkItem exceeds its queue target"
      query    = "max by (edpa_secure_computation_queue) ((${local.edpa_work_item_age_scope.other}) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) (topk by (edpa_secure_computation_queue) (1, {\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_time\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} > (time() * 1000000 - 600000000)) and on (edpa_secure_computation_queue, project_id, location, cluster_name, namespace_name, pod_name, container_name) ({\"workload.googleapis.com/edpa.secure_computation.work_item_age_snapshot_valid\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"} == 1))) > 3600"
      duration = "0s"
      action   = "Open EDPA Fulfilment or VID labelling. Confirm queue age, WorkItem state, and worker capacity before retrying work."
    }
  }
}

locals {
  edpa_worker_telemetry_dependent = toset([
    "fulfilment_failure_ratio",
    "fulfilment_report_latency", "fulfilment_requisition_latency",
    "oldest_active_cleanup", "oldest_active_fulfilment", "oldest_active_other",
    "oldest_active_vid", "vid_work_item_latency", "work_item_abandoned_replacement",
  ])
  edpa_vid_capacity_alert_rules = {
    for phase, config in var.vid_labeling_workers : "vid_mig_capacity_${phase}" => {
      name     = "VID ${replace(phase, "_", " ")} MIG is at its configured maximum"
      severity = "WARNING"
      query = format(
        "max by (instance_group_name) ({%s,project_id=%s,monitored_resource=%s,instance_group_name=%s}) >= %d",
        jsonencode("compute.googleapis.com/instance_group/size"),
        jsonencode(local.google_project_id),
        jsonencode("instance_group"),
        jsonencode(config.worker.managed_instance_group_name),
        config.worker.max_replicas,
      )
      duration = "3600s"
      action   = "Open EDPA VID labelling. Confirm queued work and check worker boot and scaling logs."
    } if var.tee_consumers_enabled
  }
}

resource "google_monitoring_alert_policy" "edpa_worker_and_infrastructure" {
  for_each = merge(
    local.edpa_worker_alert_rules,
    local.edpa_vid_capacity_alert_rules,
    local.edpa_infrastructure_alert_rules,
  )

  project      = local.google_project_id
  display_name = "EDPA: ${each.value.name}"
  combiner     = "OR"
  enabled = var.operator_alert_notification_channels != null && (
    var.edpa_worker_metric_policies_enabled || !contains(local.edpa_worker_telemetry_dependent, each.key)
  )
  notification_channels = coalesce(var.operator_alert_notification_channels, [])
  severity              = try(each.value.severity, "ERROR")

  conditions {
    display_name = each.value.name
    condition_prometheus_query_language {
      query                     = each.value.query
      duration                  = each.value.duration
      evaluation_interval       = "60s"
      rule_group                = "edpa_workers_and_infrastructure"
      alert_rule                = each.key
      disable_metric_validation = true
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = each.value.action
  }
}
