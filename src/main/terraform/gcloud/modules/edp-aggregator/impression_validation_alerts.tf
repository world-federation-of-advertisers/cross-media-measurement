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

# Results Fulfiller impression validation alerts. The metrics are exported by
# EdpValidationMetrics through the Google Cloud OpenTelemetry exporter, which
# replaces dots in attribute keys with underscores. A metric exists in Cloud
# Monitoring only after its first point, so the conditions skip metric
# validation.
locals {
  edp_validation_metric_scope = "project_id=${jsonencode(local.google_project_id)},monitored_resource=\"gce_instance\""
  edp_validation_runbook      = "https://github.com/world-federation-of-advertisers/cross-media-measurement/blob/main/docs/edpaggregator/deployment-guide.md#impression-validation"
  edp_validation_stateful_note = join(" ", [
    "Every mismatch counts toward this alert, but Cloud Monitoring notifies once per open incident,",
    "so further mismatches for the same DataProvider while it is open do not send new notifications.",
    "The incident closes after an hour without new events and re-notifies daily while it stays open.",
  ])

  edp_validation_alert_rules = {
    impression_validation_failure = {
      name     = "Impression validation refused a requisition"
      severity = "ERROR"
      query    = "sum by (edp_validation_data_provider, edp_validation_verdict) (increase({\"workload.googleapis.com/edp_validation.queries_total\",${local.edp_validation_metric_scope},edp_validation_verdict=\"FAIL\"}[1h])) > 0"
      action   = "The EDP's impression count deviated beyond its failure band, so Results Fulfiller refused the requisition as UNFULFILLABLE. Compare the counts in the Results Fulfiller logs for this DataProvider, then work with the EDP to find the source of the difference."
    }
    impression_validation_warning = {
      name     = "Impression validation deviation exceeded the warning band"
      severity = "WARNING"
      query    = "sum by (edp_validation_data_provider, edp_validation_verdict) (increase({\"workload.googleapis.com/edp_validation.queries_total\",${local.edp_validation_metric_scope},edp_validation_verdict=\"WARNING\"}[1h])) > 0"
      action   = "The EDP's impression count deviated beyond its warning band. The requisition was fulfilled. Check the deviation_fraction metric and the Results Fulfiller logs for this DataProvider to see whether the deviation is growing."
    }
    impression_validation_request_errors = {
      name     = "Impression validation requests are failing"
      severity = "WARNING"
      query    = "sum by (edp_validation_data_provider, edp_validation_error_type) (increase({\"workload.googleapis.com/edp_validation.cf_errors\",${local.edp_validation_metric_scope}}[1h])) > 0"
      action   = "Results Fulfiller could not complete a call to the EDP's impression query endpoint, so requisitions were fulfilled without validation. Check the error type, then the endpoint's availability, its invoker permission for the Results Fulfiller service account, and its credentials."
    }
    impression_validation_errors = {
      name     = "Impression validation failed unexpectedly"
      severity = "ERROR"
      query    = "sum by (edp_validation_data_provider, edp_validation_skip_reason) (increase({\"workload.googleapis.com/edp_validation.skipped_queries\",${local.edp_validation_metric_scope},edp_validation_skip_reason=\"validation_error\"}[1h])) > 0"
      action   = "Results Fulfiller hit an unexpected error while validating, so requisitions were fulfilled without validation. Find the exception in the Results Fulfiller logs for this DataProvider; it usually indicates a bug in validation."
    }
  }
}

resource "google_monitoring_alert_policy" "impression_validation" {
  for_each = local.edp_validation_alert_rules

  project               = local.google_project_id
  display_name          = "EDPA: ${each.value.name}"
  combiner              = "OR"
  enabled               = var.operator_alert_notification_channels != null && var.edpa_impression_validation_metric_policies_enabled
  notification_channels = coalesce(var.operator_alert_notification_channels, [])
  severity              = each.value.severity

  conditions {
    display_name = each.value.name
    condition_prometheus_query_language {
      query                     = each.value.query
      duration                  = "0s"
      evaluation_interval       = "60s"
      rule_group                = "edpa_impression_validation"
      alert_rule                = each.key
      disable_metric_validation = true
    }
  }

  alert_strategy {
    auto_close = "3600s"
    dynamic "notification_channel_strategy" {
      for_each = length(coalesce(var.operator_alert_notification_channels, [])) > 0 ? [1] : []
      content {
        notification_channel_names = var.operator_alert_notification_channels
        renotify_interval          = "86400s"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "${each.value.action} ${local.edp_validation_stateful_note} See [Impression validation](${local.edp_validation_runbook})."
  }
}
