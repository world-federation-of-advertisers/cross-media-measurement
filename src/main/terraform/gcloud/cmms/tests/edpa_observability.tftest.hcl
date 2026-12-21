# Copyright 2023 The Cross-Media Measurement Authors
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


mock_provider "google" {
  mock_resource "google_service_account" {
    defaults = {
      name  = "projects/halo-cmm-dev/serviceAccounts/fixture-test@halo-cmm-dev.iam.gserviceaccount.com"
      id    = "projects/halo-cmm-dev/serviceAccounts/fixture-test@halo-cmm-dev.iam.gserviceaccount.com"
      email = "fixture-test@halo-cmm-dev.iam.gserviceaccount.com"
    }
  }
  mock_data "google_client_config" {
    defaults = {
      project = "halo-cmm-dev"
      region  = "us-central1"
      zone    = "us-central1-a"
    }
  }
  mock_data "google_project" {
    # Project-qualified PromQL must be concrete in the saved test plan.
    override_during = plan
    defaults = {
      project_id = "halo-cmm-dev"
      id         = "projects/halo-cmm-dev"
      number     = "123456789012"
    }
  }
}
mock_provider "time" {}
mock_provider "postgresql" {}
variables {
  data_availability_cleanup_alert_notification_channels  = ["projects/halo-cmm-dev/notificationChannels/2345"]
  vid_labeling_healing_alert_notification_channels       = ["projects/halo-cmm-dev/notificationChannels/3456"]
  dashboard_alert_notification_channels                  = ["projects/halo-cmm-dev/notificationChannels/4567"]
  spanner_instance_name                                  = "fixture-spanner"
  storage_bucket_name                                    = "fixture-bucket"
  terraform_service_account                              = "terraform@halo-cmm-dev.iam.gserviceaccount.com"
  kingdom_schema_reader_service_account                  = "reader@halo-cmm-dev.iam.gserviceaccount.com"
  postgres_instance_name                                 = "fixture-postgres"
  postgres_password                                      = "fixture-not-a-secret"
  kingdom_public_api_target                              = "kingdom.example.test:8443"
  secure_computation_public_api_target                   = "secure-computation.example.test:8443"
  metadata_storage_public_api_target                     = "metadata.example.test:8443"
  duchy_worker1_target                                   = "worker1.example.test:8443"
  duchy_worker2_target                                   = "worker2.example.test:8443"
  duchy_aggregator_target                                = "aggregator.example.test:8443"
  kingdom_system_api_target                              = "system.example.test:8443"
  duchy_aggregator_cert_id                               = "AQ"
  data_watcher_uber_jar_path                             = "versions.tf"
  requisition_fetcher_uber_jar_path                      = "versions.tf"
  event_group_uber_jar_path                              = "versions.tf"
  data_availability_uber_jar_path                        = "versions.tf"
  data_availability_cleanup_uber_jar_path                = "versions.tf"
  data_availability_monitor_uber_jar_path                = "versions.tf"
  vid_labeling_dispatcher_uber_jar_path                  = "versions.tf"
  vid_labeling_monitor_uber_jar_path                     = "versions.tf"
  vid_labeling_healing_controller_uber_jar_path          = "versions.tf"
  dashboard_compliance_uber_jar_path                     = "versions.tf"
  results_fulfiller_event_proto_descriptor_path          = "versions.tf"
  results_fulfiller_trusted_root_ca_collection_file_path = "versions.tf"
  image_tag                                              = "test-fixture"
  dashboard_operators                                    = []
  data_provider_resource_ids                             = { fixture = "fixture-id" }
  edp_aggregator_spanner_project                         = "halo-cmm-dev"
  edp_aggregator_spanner_instance                        = "fixture-spanner"
  kingdom_spanner_project                                = "halo-cmm-dev"
  kingdom_spanner_instance                               = "fixture-spanner"
  reporting_spanner_project                              = "halo-cmm-dev"
  reporting_spanner_instance                             = "fixture-spanner"
  trusted_image_signing_fingerprint                      = "asset-fixture"
}

# All providers are mocked. These runs plan changes and do not invoke deploy steps.
run "legacy" {
  command = plan
  plan_options {
    target = [
      module.edp_aggregator.module.data_watcher_cloud_function.google_monitoring_alert_policy.dlq_alert,
      module.edp_aggregator.module.data_watcher_delete_cloud_function.google_monitoring_alert_policy.dlq_alert,
      module.edp_aggregator.google_monitoring_alert_policy.data_availability_cleanup_queue,
      module.edp_aggregator.google_monitoring_alert_policy.data_availability_cleanup_failed_work_item,
      module.edp_aggregator.google_monitoring_alert_policy.vid_labeling_healing,
      module.edp_aggregator.module.vid_labeling_availability_monitoring.google_monitoring_alert_policy.availability,
      module.edp_aggregator.module.vid_labeling_dispatch_monitoring,
      google_monitoring_alert_policy.dashboard_compliance_failures
    ]
  }
  variables {
    edpa_operator_alert_route = null
  }

  assert {
    condition     = tolist(google_monitoring_alert_policy.dashboard_compliance_failures[0].notification_channels) == tolist(["projects/halo-cmm-dev/notificationChannels/4567"])
    error_message = "The existing Dashboard Compliance policy must use the effective route."
  }
}

run "routed" {
  command = plan
  plan_options {
    target = [
      module.edp_aggregator.module.data_watcher_cloud_function.google_monitoring_alert_policy.dlq_alert,
      module.edp_aggregator.module.data_watcher_delete_cloud_function.google_monitoring_alert_policy.dlq_alert,
      module.edp_aggregator.google_monitoring_alert_policy.data_availability_cleanup_queue,
      module.edp_aggregator.google_monitoring_alert_policy.data_availability_cleanup_failed_work_item,
      module.edp_aggregator.google_monitoring_alert_policy.vid_labeling_healing,
      module.edp_aggregator.module.vid_labeling_availability_monitoring.google_monitoring_alert_policy.availability,
      module.edp_aggregator.module.vid_labeling_dispatch_monitoring,
      google_monitoring_alert_policy.dashboard_compliance_failures
    ]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
  }

  assert {
    condition     = tolist(google_monitoring_alert_policy.dashboard_compliance_failures[0].notification_channels) == tolist(["projects/halo-cmm-dev/notificationChannels/1234"])
    error_message = "The existing Dashboard Compliance policy must use the effective route."
  }
}

run "opt_out" {
  command = plan
  plan_options {
    target = [
      module.edp_aggregator.module.data_watcher_cloud_function.google_monitoring_alert_policy.dlq_alert,
      module.edp_aggregator.module.data_watcher_delete_cloud_function.google_monitoring_alert_policy.dlq_alert,
      module.edp_aggregator.google_monitoring_alert_policy.data_availability_cleanup_queue,
      module.edp_aggregator.google_monitoring_alert_policy.data_availability_cleanup_failed_work_item,
      module.edp_aggregator.google_monitoring_alert_policy.vid_labeling_healing,
      module.edp_aggregator.module.vid_labeling_availability_monitoring.google_monitoring_alert_policy.availability,
      module.edp_aggregator.module.vid_labeling_dispatch_monitoring,
      google_monitoring_alert_policy.dashboard_compliance_failures
    ]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", opt_out_reason = "Fixture opt-out" }
  }

  assert {
    condition     = length(coalesce(google_monitoring_alert_policy.dashboard_compliance_failures[0].notification_channels, [])) == 0
    error_message = "The existing Dashboard Compliance policy must use the effective route."
  }
}

run "reject_blank_owner" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = " ", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "reject_empty_route" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator" }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "reject_blank_opt_out" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", opt_out_reason = " " }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "reject_mixed" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", opt_out_reason = "Fixture", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "reject_invalid_name" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/not-numeric"] }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "reject_duplicates" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234", "projects/halo-cmm-dev/notificationChannels/1234"] }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "reject_foreign_project" {
  command = plan
  plan_options {
    target = [google_monitoring_alert_policy.dashboard_compliance_failures]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-head/notificationChannels/1234"] }
  }
  expect_failures = [var.edpa_operator_alert_route]
}

run "function_policies_default" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_function_and_job["availability_spurious_deletions"]]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
  }
}

run "function_policies_enabled" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_function_and_job["availability_spurious_deletions"]]
  }
  variables {
    edpa_operator_alert_route             = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
    edpa_function_metric_policies_enabled = true
  }
}

# Seed only the mocked IAM dependency: a pending create otherwise defers the
# EDPA module's project lookup and leaves the planned alert queries unknown.
run "seed_worker_policy_dependency" {
  command = apply
  plan_options {
    target = [google_project_iam_member.terraform_metric_writer]
  }
}

run "worker_policies_default" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_worker_and_infrastructure]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
  }
}

run "worker_policies_enabled" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_worker_and_infrastructure]
  }
  variables {
    edpa_operator_alert_route           = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
    edpa_worker_metric_policies_enabled = true
  }
}

run "worker_policies_unset" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_worker_and_infrastructure]
  }
  variables {
    edpa_operator_alert_route           = null
    edpa_worker_metric_policies_enabled = true
  }
}

run "worker_policies_opt_out" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_worker_and_infrastructure]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", opt_out_reason = "Alerts are monitored without notifications" }
  }
}

run "worker_policies_opt_out_enabled" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.edpa_worker_and_infrastructure]
  }
  variables {
    edpa_operator_alert_route           = { owner = "Fixture Operator", opt_out_reason = "Alerts are monitored without notifications" }
    edpa_worker_metric_policies_enabled = true
  }
}

run "dashboard_panels" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_dashboard.edpa]
  }
  variables {
    edpa_operator_dashboards_enabled = true
    edpa_fetcher_data_providers      = []
  }
}

# Check that each combination of route and flag plans for the impression validation alerts.
# Review the policies in the saved CMMS plan before applying.
run "impression_validation_alerts" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.impression_validation]
  }
  variables {
    edpa_operator_alert_route                          = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
    edpa_impression_validation_metric_policies_enabled = true
  }
}

run "impression_validation_alerts_off_by_default" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.impression_validation]
  }
  variables {
    edpa_operator_alert_route = { owner = "Fixture Operator", channels = ["projects/halo-cmm-dev/notificationChannels/1234"] }
  }
}

run "impression_validation_alerts_off_without_route" {
  command = plan
  plan_options {
    target = [module.edp_aggregator.google_monitoring_alert_policy.impression_validation]
  }
  variables {
    edpa_operator_alert_route                          = null
    edpa_impression_validation_metric_policies_enabled = true
  }
}

run "impression_validation_outcome_logs" {
  command = plan
  plan_options {
    target = [
      google_logging_project_sink.impression_validation_outcomes,
      google_project_iam_member.impression_validation_test_log_reader,
    ]
  }

  override_resource {
    target          = google_logging_project_bucket_config.impression_validation_outcomes
    override_during = plan
    values = {
      id = "projects/halo-cmm-dev/locations/global/buckets/impression-validation-outcomes"
    }
  }

  override_resource {
    target          = google_logging_log_view.impression_validation_test
    override_during = plan
    values = {
      id = "projects/halo-cmm-dev/locations/global/buckets/impression-validation-outcomes/views/impression-validation-test"
    }
  }

  assert {
    condition = (
      google_logging_project_bucket_config.impression_validation_outcomes.bucket_id == "impression-validation-outcomes" &&
      google_logging_project_sink.impression_validation_outcomes.destination == "logging.googleapis.com/projects/halo-cmm-dev/locations/global/buckets/impression-validation-outcomes" &&
      strcontains(google_logging_project_sink.impression_validation_outcomes.filter, "AND LOG_ID(\"edpa.results_fulfiller\")") &&
      strcontains(google_logging_project_sink.impression_validation_outcomes.filter, "AND textPayload =~ ${jsonencode(local.impression_validation_outcome_pattern)}")
    )
    error_message = "Only marked Results Fulfiller outcome events must be routed into the outcome bucket."
  }

  assert {
    condition = (
      can(regex(local.impression_validation_outcome_pattern, <<-EOT
        Dec 21, 2026 5:53:10 PM org.wfanet.measurement.edpaggregator.resultsfulfiller.RequisitionImpressionValidator logOutcome
        INFO: EDPA_IMPRESSION_VALIDATION_OUTCOME {"requisition":"dataProviders/meta/requisitions/this-test","data_provider":"dataProviders/meta","verdict":"PASS"}
      EOT
      )) &&
      can(regex(local.impression_validation_outcome_pattern, "EDPA_IMPRESSION_VALIDATION_OUTCOME {}")) &&
      !can(regex(local.impression_validation_outcome_pattern, <<-EOT
        Dec 21, 2026 5:53:10 PM org.wfanet.measurement.edpaggregator.validation.EdpValidationPostProcessor validateDataProvider
        WARNING: Validation warning for entity EDPA_IMPRESSION_VALIDATION_OUTCOME
        INFO: EDPA_IMPRESSION_VALIDATION_OUTCOME {}
      EOT
      ))
    )
    error_message = "Accept the outcome payload even with its JUL header and exclude diagnostic entries that mention the marker."
  }

  assert {
    condition = (
      google_logging_log_view.impression_validation_test.bucket == "impression-validation-outcomes" &&
      google_project_iam_member.impression_validation_test_log_reader.role == "roles/logging.viewAccessor" &&
      google_project_iam_member.impression_validation_test_log_reader.member == "serviceAccount:terraform@halo-cmm-dev.iam.gserviceaccount.com" &&
      google_project_iam_member.impression_validation_test_log_reader.condition[0].expression == "resource.name == \"projects/halo-cmm-dev/locations/global/buckets/impression-validation-outcomes/views/impression-validation-test\""
    )
    error_message = "The CI account must only be granted access to the outcome bucket view."
  }
}
