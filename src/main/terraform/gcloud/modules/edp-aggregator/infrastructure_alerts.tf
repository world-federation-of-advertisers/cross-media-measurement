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
  edpa_infrastructure_alert_rules = {
    edpa_internal_rpc_errors = {
      name     = "edp-aggregator-internal-api-server server error ratio above 5 percent"
      query    = "sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-internal-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\",rpc_grpc_status_code=~\"1|2|4|13|14\"}[5m])) / (sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-internal-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m])) > 0) > 0.05"
      duration = "600s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_internal_rpc_p95 = {
      severity = "WARNING"
      name     = "edp-aggregator-internal-api-server RPC p95 above two seconds"
      query    = "histogram_quantile(0.95, sum by (le,container_name, rpc_service, rpc_method) (rate({\"workload.googleapis.com/rpc.server.duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-internal-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m]))) > 2000"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_internal_memory = {
      severity = "WARNING"
      name     = "edp-aggregator-internal-api-server container memory above 90 percent"
      query    = "sum by (container_name,pod_name,namespace_name,cluster_name,location) ({\"kubernetes.io/container/memory/limit_utilization\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-internal-api-server-container\"}) > 0.9"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_internal_container_restarts = {
      name     = "edp-aggregator-internal-api-server container restarted"
      query    = "sum by (container_name, pod_name) (increase({\"kubernetes.io/container/restart_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-internal-api-server-container\"}[15m])) > 0"
      duration = "0s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_system_rpc_errors = {
      name     = "edp-aggregator-system-api-server server error ratio above 5 percent"
      query    = "sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-system-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\",rpc_grpc_status_code=~\"1|2|4|13|14\"}[5m])) / (sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-system-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m])) > 0) > 0.05"
      duration = "600s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_system_rpc_p95 = {
      severity = "WARNING"
      name     = "edp-aggregator-system-api-server RPC p95 above two seconds"
      query    = "histogram_quantile(0.95, sum by (le,container_name, rpc_service, rpc_method) (rate({\"workload.googleapis.com/rpc.server.duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-system-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m]))) > 2000"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_system_memory = {
      severity = "WARNING"
      name     = "edp-aggregator-system-api-server container memory above 90 percent"
      query    = "sum by (container_name,pod_name,namespace_name,cluster_name,location) ({\"kubernetes.io/container/memory/limit_utilization\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-system-api-server-container\"}) > 0.9"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    edpa_system_container_restarts = {
      name     = "edp-aggregator-system-api-server container restarted"
      query    = "sum by (container_name, pod_name) (increase({\"kubernetes.io/container/restart_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"edp-aggregator-system-api-server-container\"}[15m])) > 0"
      duration = "0s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_public_rpc_errors = {
      name     = "secure-computation-public-api-server server error ratio above 5 percent"
      query    = "sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-public-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\",rpc_grpc_status_code=~\"2|4|13|14\"}[5m])) / (sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-public-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m])) > 0) > 0.05"
      duration = "600s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_public_rpc_p95 = {
      severity = "WARNING"
      name     = "secure-computation-public-api-server RPC p95 above two seconds"
      query    = "histogram_quantile(0.95, sum by (le,container_name, rpc_service, rpc_method) (rate({\"workload.googleapis.com/rpc.server.duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-public-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m]))) > 2000"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_public_memory = {
      severity = "WARNING"
      name     = "secure-computation-public-api-server container memory above 90 percent"
      query    = "sum by (container_name,pod_name,namespace_name,cluster_name,location) ({\"kubernetes.io/container/memory/limit_utilization\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-public-api-server-container\"}) > 0.9"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_public_container_restarts = {
      name     = "secure-computation-public-api-server container restarted"
      query    = "sum by (container_name, pod_name) (increase({\"kubernetes.io/container/restart_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-public-api-server-container\"}[15m])) > 0"
      duration = "0s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_internal_rpc_errors = {
      name     = "secure-computation-internal-api-server server error ratio above 5 percent"
      query    = "sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\",rpc_grpc_status_code=~\"2|4|13|14\"}[5m])) / (sum by (container_name, rpc_service, rpc_method) (increase({\"workload.googleapis.com/rpc.server.duration_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m])) > 0) > 0.05"
      duration = "600s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_internal_rpc_p95 = {
      severity = "WARNING"
      name     = "secure-computation-internal-api-server RPC p95 above two seconds"
      query    = "histogram_quantile(0.95, sum by (le,container_name, rpc_service, rpc_method) (rate({\"workload.googleapis.com/rpc.server.duration_bucket\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\",rpc_service!~\"grpc[.]health[.]v1[.]Health|grpc[.]reflection[.].*\"}[5m]))) > 2000"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_internal_memory = {
      severity = "WARNING"
      name     = "secure-computation-internal-api-server container memory above 90 percent"
      query    = "sum by (container_name,pod_name,namespace_name,cluster_name,location) ({\"kubernetes.io/container/memory/limit_utilization\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"}) > 0.9"
      duration = "900s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    secure_internal_container_restarts = {
      name     = "secure-computation-internal-api-server container restarted"
      query    = "sum by (container_name, pod_name) (increase({\"kubernetes.io/container/restart_count\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"k8s_container\",container_name=\"secure-computation-internal-api-server-container\"}[15m])) > 0"
      duration = "0s"
      action   = "Open EDPA Infrastructure, filter to the affected service and RPC method, and inspect pod logs and the dependencies for that request."
    }
    spanner_high_priority_cpu = {
      severity = "WARNING"
      name     = "Spanner high-priority CPU above 65 percent"
      query    = "sum by (instance_id) ({\"spanner.googleapis.com/instance/cpu/utilization_by_priority\",project_id=${jsonencode(local.google_project_id)},monitored_resource=\"spanner_instance\",priority=\"high\",instance_id=${jsonencode(var.spanner_instance.name)}}) > 0.65"
      duration = "900s"
      action   = "Open the EDPA Infrastructure dashboard and inspect Spanner CPU and high priority workloads for the affected instance."
    }
  }
}
