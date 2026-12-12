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

variable "http_cloud_function_service_account_name" {
  description = "The name of the service account assigned to the Cloud Function (`google_service_account.name`)."
  type        = string
  nullable    = false
}

variable "terraform_service_account" {
  description = "Service account used by terraform that needs to attach the MIG service account to the VM."
  type        = string
  nullable    = false
}

variable "function_name" {
  description = "The function name to be deployed."
  type        = string
  nullable    = false
}

variable "entry_point" {
  description = "The entry point of the main class prefixed with its package."
  type        = string
  nullable    = false
}

variable "extra_env_vars" {
  description = "Additional environment variables to be provided to the Cloud Function."
  type        = string
  nullable    = false
}

variable "secret_mappings" {
  description = "Mapping of local file system paths to Google Secret Manager secrets and versions."
  type        = string
  nullable    = false
}

variable "uber_jar_path" {
  description = "The path to the uber jar."
  type        = string
  nullable    = false
}

variable "memory" {
  description = "Memory allocated to each function instance."
  type        = string
  nullable    = false
  default     = "512MB"

  validation {
    condition     = contains(["128MB", "256MB", "512MB", "1GiB", "2GiB", "4GiB", "8GiB", "16GiB", "32GiB"], var.memory)
    error_message = "Use a supported gen2 Cloud Function memory allocation."
  }
}

variable "secrets_to_access" {
  description = "List of secret IDs that the Cloud Function service account should have access to."
  type        = list(string)
  default     = []
}

variable "config_path" {
  description = "The path to the config file the Cloud Function uses."
  type        = string
  nullable    = true
  default     = null
}

variable "config_bucket" {
  description = "Bucket the function must be able to read before deployment."
  type        = object({ name = string })
  default     = null
}

variable "timeout_seconds" {
  description = "Function HTTP request timeout in seconds. The response ends after this, but application work may continue. Null uses the gcloud default (60s for gen2)."
  type        = number
  nullable    = true
  default     = null
}

variable "max_instances" {
  description = "Maximum number of function instances. Null uses the gcloud default."
  type        = number
  nullable    = true
  default     = null
}

variable "concurrency" {
  description = "Maximum number of concurrent requests per function instance. Null uses the gcloud default."
  type        = number
  nullable    = true
  default     = null
}

variable "deployment_enabled" {
  description = "Whether to deploy the function revision. The service account and IAM remain provisioned when false."
  type        = bool
  default     = true
}
