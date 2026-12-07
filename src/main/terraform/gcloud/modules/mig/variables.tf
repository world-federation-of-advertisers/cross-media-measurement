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

variable "enabled" {
  description = "Whether this Managed Instance Group may run instances."
  type        = bool
  default     = true
}

variable "work_item_consumption_enabled" {
  description = "Whether a WorkItem TEE application may consume Pub/Sub deliveries. Null for non-WorkItem applications."
  type        = bool
  default     = null
}

variable "instance_template_name" {
  description = "The name of the instance template."
  type        = string
  default     = null
}

variable "base_instance_name" {
  description = "The base instance name to use for instances in this group."
  type        = string
  nullable    = false
}

variable "single_instance_assignment" {
  description = "The amount of undelivered messages a single instance can handle. Used by the autoscaler to determine the number of instances needed based on the total number of undelivered messages."
  type        = number
  default     = null
}

variable "mig_service_account_name" {
  description = "IAM `google_service_account.name`."
  type        = string
  nullable    = false
}

variable "mig_distribution_policy_zones" {
  description = "Availability zones for MIG"
  type        = list(string)
}

variable "secrets_to_access" {
  description = "List of secrets to access from the VM"
  type = list(object({
    secret_id = string
    version   = string
  }))
  default = []
}

variable "subscription_id" {
  description = "The ID of the Pub/Sub subscription to which the service account will be granted access."
  type        = string
  default     = null
}

variable "managed_instance_group_name" {
  description = "The name of the Managed Instance Group."
  type        = string
  nullable    = false
}

variable "max_replicas" {
  description = "The maximum number of instances that can be deployed in this Managed Instance Group (MIG). This defines the upper limit for autoscaling."
  type        = number
  nullable    = false
}

variable "min_replicas" {
  description = "The minimum number of instances that must always be running in this Managed Instance Group (MIG), even during low-load periods."
  type        = number
  nullable    = false
}

variable "machine_type" {
  description = "The machine type to create."
  type        = string
  nullable    = false
}

variable "disk_type" {
  description = "The boot disk type. Defaults to pd-ssd (n2d-compatible, used fleet-wide since the n2d migration). Override with a hyperdisk-* type only for machine families that support it, or pd-balanced for others."
  type        = string
  default     = "pd-ssd"
  nullable    = false
}

variable "docker_image" {
  description = "The docker image to be deployed."
  type        = string
  nullable    = false
}

variable "terraform_service_account" {
  description = "Service account used by terraform that needs to attach the MIG service account to the VM."
  type        = string
  nullable    = false
}

variable "tee_cmd" {
  description = "The list of flags and values for the TEE application"
  type        = list(string)
}

variable "disk_image_family" {
  description = "The boot disk image family."
  type        = string
  nullable    = false
}

variable "config_storage_bucket" {
  description = "Configuration storage bucket."
  type        = string
  default     = null
}

variable "subnetwork_name" {
  description = "The name of the subnetwork for the MIG instances."
  type        = string
  nullable    = false
}

variable "tee_signed_image_repo" {
  description = "Trusted container image repository for Confidential Space attestation."
  type        = string
}

variable "java_tool_options" {
  description = "Java tool options to be passed to the TEE container via JAVA_TOOL_OPTIONS environment variable (e.g., '-Xmx96G' for heap size based on machine type)."
  type        = string
  default     = null
}

variable "max_attempt_runtime_seconds" {
  description = "Maximum WorkItemAttempt runtime in whole seconds, after which the TEE application fails the attempt for retry and, if its work does not stop, restarts. Null disables the limit."
  type        = number
  default     = null

  validation {
    condition = (
      var.max_attempt_runtime_seconds == null ? true :
      var.max_attempt_runtime_seconds == floor(var.max_attempt_runtime_seconds) &&
      var.max_attempt_runtime_seconds > 0 &&
      var.max_attempt_runtime_seconds <= 9223372036854775
    )
    error_message = "max_attempt_runtime_seconds must be null or a positive whole number of seconds no greater than 9223372036854775."
  }
}

variable "stack_dump_interval_seconds" {
  description = "If set, the TEE application logs all thread stacks at this interval in seconds, for diagnosing stuck workers. Null disables dumps."
  type        = number
  default     = null

  validation {
    condition = (
      var.stack_dump_interval_seconds == null ? true :
      var.stack_dump_interval_seconds == floor(var.stack_dump_interval_seconds) &&
      var.stack_dump_interval_seconds > 0 &&
      var.stack_dump_interval_seconds <= 9223372036854775
    )
    error_message = "stack_dump_interval_seconds must be null or a positive whole number of seconds no greater than 9223372036854775."
  }
}

variable "direct_aws_image_signer_ids" {
  description = "Map of direct AWS IAM role ARNs to the image signer IDs to request from Confidential Space. An empty map leaves signer discovery enabled."
  type        = map(list(string))
  default     = {}
  nullable    = false

  validation {
    condition = alltrue([
      for role, ids in var.direct_aws_image_signer_ids : try(
        can(regex("^arn:[^:]+:iam::[0-9]{12}:role/[^[:space:]]+$", role)) &&
        length(ids) >= 1 && length(ids) <= 3 && length(distinct(ids)) == length(ids) &&
        alltrue([for id in ids : can(regex("^[0-9a-f]{64}$", id))]),
        false,
      )
    ])
    error_message = "Each direct AWS IAM role ARN must map to one to three distinct lowercase SHA-256 fingerprints."
  }
}

variable "extra_metadata" {
  description = "Extra metadata for the instance template."
  type        = map(string)
  default     = {}
}
